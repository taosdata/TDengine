/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "cJSON.h"
#include "cmdnodes.h"
#include "decimal.h"
#include "nodes.h"
#include "nodesUtil.h"
#include "plannodes.h"
#include "query.h"
#include "querynodes.h"
#include "taoserror.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "ttime.h"
#include "tjson.h"
#include "tmsg.h"

static int32_t nodeToJson(const void* pObj, SJson* pJson);
static int32_t epSetToJson(const void* pObj, SJson* pJson);
static int32_t jsonToEpSet(const SJson* pJson, void* pObj);
static int32_t jsonToNode(const SJson* pJson, void* pObj);
static int32_t jsonToNodeObject(const SJson* pJson, const char* pName, SNode** pNode);
static int32_t makeNodeByJson(const SJson* pJson, SNode** pNode);

static int32_t jsonGetLastScanType(const SJson* pJson, const char* name,
                                   ELastScanType* pType) {
  const char* value = tjsonGetStringPointer(pJson, name);
  if (value == NULL || *value == '\0') return TSDB_CODE_INVALID_JSON_FORMAT;
  const char* digit = value;
  if (*digit == '-') ++digit;
  if (*digit == '\0') return TSDB_CODE_INVALID_JSON_FORMAT;
  for (; *digit != '\0'; ++digit) {
    if (*digit < '0' || *digit > '9') return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  *pType = LAST_SCAN_NONE;
  if (strcmp(value, "1") == 0) *pType = LAST_SCAN_LAST_ONLY;
  if (strcmp(value, "2") == 0) *pType = LAST_SCAN_LAST_ROW_ONLY;
  if (strcmp(value, "3") == 0) *pType = LAST_SCAN_MIXED;
  return TSDB_CODE_SUCCESS;
}

static bool isPhysiOperatorType(ENodeType type) {
  return type >= QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN && type <= QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK &&
         type != QUERY_NODE_PHYSICAL_SUBPLAN && type != QUERY_NODE_PHYSICAL_PLAN &&
         type != QUERY_NODE_PHYSICAL_PLAN_DISPATCH && type != QUERY_NODE_PHYSICAL_PLAN_SHARDER &&
         type != QUERY_NODE_PHYSICAL_PLAN_INSERT && type != QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT &&
         type != QUERY_NODE_PHYSICAL_PLAN_DELETE;
}

static bool isPhysiSinkType(ENodeType type) {
  return type == QUERY_NODE_PHYSICAL_PLAN_DISPATCH || type == QUERY_NODE_PHYSICAL_PLAN_SHARDER ||
         type == QUERY_NODE_PHYSICAL_PLAN_INSERT || type == QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT ||
         type == QUERY_NODE_PHYSICAL_PLAN_DELETE;
}

static bool isPhysiExpr(const SNode* pNode) {
  return NULL != pNode && nodesIsExprNode(pNode) && nodeType(pNode) != QUERY_NODE_SELECT_STMT &&
         nodeType(pNode) != QUERY_NODE_SET_OPERATOR;
}

static bool isValidScanTargets(const SNodeList* pList, bool requireColumn) {
  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    if (nodeType(pNode) != QUERY_NODE_TARGET) return false;
    SNode* pExpr = ((STargetNode*)pNode)->pExpr;
    if (requireColumn ? (NULL == pExpr || nodeType(pExpr) != QUERY_NODE_COLUMN) : !isPhysiExpr(pExpr)) return false;
  }
  return true;
}
static int32_t correlationJsonList(const SJson* pJson, const char* pName, SNodeList** pList, ENodeType elementType);
static int32_t correlationJsonObject(const SJson* pJson);
static int32_t nameToJson(const void* pObj, SJson* pJson);
static int32_t jsonToName(const SJson* pJson, void* pObj);

const char* nodesNodeName(ENodeType type) {
  switch (type) {
    case QUERY_NODE_CQ_WINDOW_PARAM:
      return "CqWindowParam";
    case QUERY_NODE_OUTER_REF:
      return "OuterRef";
    case QUERY_NODE_CORRELATION_PARAM:
      return "CorrelationParam";
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
      return "CorrelationParamBinding";
    case QUERY_NODE_CORRELATED_SUBQUERY:
      return "CorrelatedSubquery";
    case QUERY_NODE_CORRELATION_TEMPLATE:
      return "CorrelationTemplate";
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      return "CorrelationTimeRangeInit";
    case QUERY_NODE_COLUMN:
      return "Column";
    case QUERY_NODE_VALUE:
      return "Value";
    case QUERY_NODE_OPERATOR:
      return "Operator";
    case QUERY_NODE_LOGIC_CONDITION:
      return "LogicCondition";
    case QUERY_NODE_FUNCTION:
      return "Function";
    case QUERY_NODE_REAL_TABLE:
      return "RealTable";
    case QUERY_NODE_VIRTUAL_TABLE:
      return "VirtualTable";
    case QUERY_NODE_PLACE_HOLDER_TABLE:
      return "PlaceHolderTable";
    case QUERY_NODE_SLIDING_WINDOW:
      return "SlidingWindow";
    case QUERY_NODE_PERIOD_WINDOW:
      return "PeriodWindow";
    case QUERY_NODE_STREAM_TRIGGER:
      return "StreamTrigger";
    case QUERY_NODE_STREAM:
      return "Stream";
    case QUERY_NODE_STREAM_TAG_DEF:
      return "StreamTagDef";
    case QUERY_NODE_EXTERNAL_WINDOW:
      return "ExternalWindow";
    case QUERY_NODE_TSMA_OPTIONS:
      return "TSMAOptions";
    case QUERY_NODE_TEMP_TABLE:
      return "TempTable";
    case QUERY_NODE_JOIN_TABLE:
      return "JoinTable";
    case QUERY_NODE_GROUPING_SET:
      return "GroupingSet";
    case QUERY_NODE_ORDER_BY_EXPR:
      return "OrderByExpr";
    case QUERY_NODE_LIMIT:
      return "Limit";
    case QUERY_NODE_STATE_WINDOW:
      return "StateWindow";
    case QUERY_NODE_SESSION_WINDOW:
      return "SessionWinow";
    case QUERY_NODE_INTERVAL_WINDOW:
      return "IntervalWindow";
    case QUERY_NODE_NODE_LIST:
      return "NodeList";
    case QUERY_NODE_FILL:
      return "Fill";
    case QUERY_NODE_RAW_EXPR:
      return "RawExpr";
    case QUERY_NODE_TARGET:
      return "Target";
    case QUERY_NODE_DATABLOCK_DESC:
      return "DataBlockDesc";
    case QUERY_NODE_SLOT_DESC:
      return "SlotDesc";
    case QUERY_NODE_COLUMN_DEF:
      return "ColumnDef";
    case QUERY_NODE_DOWNSTREAM_SOURCE:
      return "DownstreamSource";
    case QUERY_NODE_DATABASE_OPTIONS:
      return "DatabaseOptions";
    case QUERY_NODE_TABLE_OPTIONS:
      return "TableOptions";
    case QUERY_NODE_COLUMN_OPTIONS:
      return "ColumnOptions";
    case QUERY_NODE_INDEX_OPTIONS:
      return "IndexOptions";
    case QUERY_NODE_EXPLAIN_OPTIONS:
      return "ExplainOptions";
    case QUERY_NODE_STREAM_TRIGGER_OPTIONS:
      return "StreamTriggerOptions";
    case QUERY_NODE_STREAM_WINDOW_PLAN:
      return "StreamWindowPlan";
    case QUERY_NODE_STREAM_WINDOW_LAYER:
      return "StreamWindowLayer";
    case QUERY_NODE_LEFT_VALUE:
      return "LeftValue";
    case QUERY_NODE_TAG_REF_COLUMN:
      return "TagRefColumn";
    case QUERY_NODE_COLUMN_REF:
      return "ColumnReference";
    case QUERY_NODE_WHEN_THEN:
      return "WhenThen";
    case QUERY_NODE_CASE_WHEN:
      return "CaseWhen";
    case QUERY_NODE_EVENT_WINDOW:
      return "EventWindow";
    case QUERY_NODE_EVENT_START_LEAF:
      return "EventStartLeaf";
    case QUERY_NODE_WINDOW_OFFSET:
      return "WindowOffset";
    case QUERY_NODE_SQL_WINDOW_SPEC:
      return "SqlWindowSpec";
    case QUERY_NODE_SQL_WINDOW_FRAME:
      return "SqlWindowFrame";
    case QUERY_NODE_SQL_NAMED_WINDOW:
      return "SqlNamedWindow";
    case QUERY_NODE_COUNT_WINDOW:
      return "CountWindow";
    case QUERY_NODE_ANOMALY_WINDOW:
      return "AnomalyWindow";
    case QUERY_NODE_STREAM_NOTIFY_OPTIONS:
      return "StreamNotifyOptions";
    case QUERY_NODE_TIME_RANGE:
      return "TimeRange";
    case QUERY_NODE_REMOTE_VALUE:
      return "RemoteValue";
    case QUERY_NODE_REMOTE_VALUE_LIST:
      return "RemoteValueList";
    case QUERY_NODE_REMOTE_ROW:
      return "RemoteRow";
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      return "RemoteZeroRows";
    case QUERY_NODE_REMOTE_TABLE:
      return "RemoteTable";
    case QUERY_NODE_UPDATE_TAG_VALUE:
      return "UpdateTagValue";
    case QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE:
      return "AlterTableUpdateTagValClause";
    case QUERY_NODE_TRUE_FOR:
      return "TrueFor";
    case QUERY_NODE_SET_OPERATOR:
      return "SetOperator";
    case QUERY_NODE_SELECT_STMT:
      return "SelectStmt";
    case QUERY_NODE_VNODE_MODIFY_STMT:
      return "VnodeModifStmt";
    case QUERY_NODE_CREATE_DATABASE_STMT:
      return "CreateDatabaseStmt";
    case QUERY_NODE_DROP_DATABASE_STMT:
      return "DropDatabaseStmt";
    case QUERY_NODE_ALTER_DATABASE_STMT:
      return "AlterDatabaseStmt";
    case QUERY_NODE_FLUSH_DATABASE_STMT:
      return "FlushDatabaseStmt";
    case QUERY_NODE_TRIM_DATABASE_STMT:
      return "TrimDatabaseStmt";
    case QUERY_NODE_SSMIGRATE_DATABASE_STMT:
      return "SsMigrateDatabaseStmt";
    case QUERY_NODE_CREATE_TABLE_STMT:
      return "CreateTableStmt";
    case QUERY_NODE_CREATE_SUBTABLE_CLAUSE:
      return "CreateSubtableClause";
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
      return "CreateVirtualtableStmt";
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
      return "CreateVirtualsubtableStmt";
    case QUERY_NODE_REFERENCE_DECL:
      return "ReferenceDecl";
    case QUERY_NODE_SERIES_DECL:
      return "SeriesDecl";
    case QUERY_NODE_SERIES_TAG_ASSIGN:
      return "SeriesTagAssign";
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
      return "CreateMultiTableStmt";
    case QUERY_NODE_DROP_TABLE_CLAUSE:
      return "DropTableClause";
    case QUERY_NODE_DROP_TABLE_STMT:
      return "DropTableStmt";
    case QUERY_NODE_DROP_SUPER_TABLE_STMT:
      return "DropSuperTableStmt";
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      return "DropVirtualTableStmt";
    case QUERY_NODE_ALTER_TABLE_STMT:
      return "AlterTableStmt";
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
      return "AlterSuperTableStmt";
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT:
      return "AlterVirtualTableStmt";
    case QUERY_NODE_CREATE_USER_STMT:
      return "CreateUserStmt";
    case QUERY_NODE_CREATE_ENCRYPT_ALGORITHMS_STMT:
      return "CreateEncryptAlgrStmt";
    case QUERY_NODE_DROP_ENCRYPT_ALGR_STMT:
      return "DropEncryptAlgrStmt";
    case QUERY_NODE_ALTER_USER_STMT:
      return "AlterUserStmt";
    case QUERY_NODE_DROP_USER_STMT:
      return "DropUserStmt";
    case QUERY_NODE_BEGIN_TRANS_STMT:
      return "BeginTransStmt";
    case QUERY_NODE_COMMIT_TRANS_STMT:
      return "CommitTransStmt";
    case QUERY_NODE_ROLLBACK_TRANS_STMT:
      return "RollbackTransStmt";
    case QUERY_NODE_CREATE_ROLE_STMT:
      return "CreateRoleStmt";
    case QUERY_NODE_DROP_ROLE_STMT:
      return "DropRoleStmt";
    case QUERY_NODE_ALTER_ROLE_STMT:
      return "AlterRoleStmt";
    case QUERY_NODE_USE_DATABASE_STMT:
      return "UseDatabaseStmt";
    case QUERY_NODE_CREATE_DNODE_STMT:
      return "CreateDnodeStmt";
    case QUERY_NODE_DROP_DNODE_STMT:
      return "DropDnodeStmt";
    case QUERY_NODE_ALTER_DNODE_STMT:
      return "AlterDnodeStmt";
    case QUERY_NODE_ALTER_DNODES_RELOAD_TLS_STMT:
      return "AlterDnodesReloadTLSStmt";
    case QUERY_NODE_ALTER_ENCRYPT_KEY_STMT:
      return "AlterEncryptKeyStmt";
    case QUERY_NODE_ALTER_KEY_EXPIRATION_STMT:
      return "AlterKeyExpirationStmt";
    case QUERY_NODE_CREATE_INDEX_STMT:
      return "CreateIndexStmt";
    case QUERY_NODE_DROP_INDEX_STMT:
      return "DropIndexStmt";
    case QUERY_NODE_CREATE_QNODE_STMT:
      return "CreateQnodeStmt";
    case QUERY_NODE_DROP_QNODE_STMT:
      return "DropQnodeStmt";
    case QUERY_NODE_CREATE_ANODE_STMT:
      return "CreateAnodeStmt";
    case QUERY_NODE_DROP_ANODE_STMT:
      return "DropAnodeStmt";
    case QUERY_NODE_UPDATE_ANODE_STMT:
      return "UpdateAnodeStmt";
    case QUERY_NODE_CREATE_BNODE_STMT:
      return "CreateBnodeStmt";
    case QUERY_NODE_DROP_BNODE_STMT:
      return "DropBnodeStmt";
    case QUERY_NODE_CREATE_SNODE_STMT:
      return "CreateSnodeStmt";
    case QUERY_NODE_DROP_SNODE_STMT:
      return "DropSnodeStmt";
    case QUERY_NODE_CREATE_MNODE_STMT:
      return "CreateMnodeStmt";
    case QUERY_NODE_DROP_MNODE_STMT:
      return "DropMnodeStmt";
    case QUERY_NODE_CREATE_TOPIC_STMT:
      return "CreateTopicStmt";
    case QUERY_NODE_DROP_TOPIC_STMT:
      return "DropTopicStmt";
    case QUERY_NODE_SEEK_TOPIC_STMT:
      return "SeekTopicStmt";
    case QUERY_NODE_DROP_CGROUP_STMT:
      return "DropConsumerGroupStmt";
    case QUERY_NODE_ALTER_LOCAL_STMT:
      return "AlterLocalStmt";
    case QUERY_NODE_SET_TIMEZONE_STMT:
      return "SetTimezoneStmt";
    case QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT:
      return "SetFirstDayOfWeekStmt";
    case QUERY_NODE_EXPLAIN_STMT:
      return "ExplainStmt";
    case QUERY_NODE_DESCRIBE_STMT:
      return "DescribeStmt";
    case QUERY_NODE_COMPACT_DATABASE_STMT:
      return "CompactDatabaseStmt";
    case QUERY_NODE_CREATE_BACKUP_STMT:
      return "CreateBackupStmt";
    case QUERY_NODE_KILL_BACKUP_STMT:
      return "KillBackupStmt";
    case QUERY_NODE_ROLLUP_DATABASE_STMT:
      return "RollupDatabaseStmt";
    case QUERY_NODE_SCAN_DATABASE_STMT:
      return "ScanDatabaseStmt";
    case QUERY_NODE_COMPACT_VGROUPS_STMT:
      return "CompactVgroupsStmt";
    case QUERY_NODE_ROLLUP_VGROUPS_STMT:
      return "RollupVgroupsStmt";
    case QUERY_NODE_SCAN_VGROUPS_STMT:
      return "ScanVgroupsStmt";
    case QUERY_NODE_DESCRIBE_STREAM_STMT:
      return "DescribeStreamStmt";
    case QUERY_NODE_CREATE_STREAM_STMT:
      return "CreateStreamStmt";
    case QUERY_NODE_DROP_STREAM_STMT:
      return "DropStreamStmt";
    case QUERY_NODE_CREATE_FUNCTION_STMT:
      return "CreateFunctionStmt";
    case QUERY_NODE_DROP_FUNCTION_STMT:
      return "DropFunctionStmt";
    case QUERY_NODE_RELOAD_STREAM_STMT:
      return "ReloadStreamStmt";
    case QUERY_NODE_PAUSE_STREAM_STMT:
      return "PauseStreamStmt";
    case QUERY_NODE_RESUME_STREAM_STMT:
      return "ResumeStreamStmt";
    case QUERY_NODE_RECALCULATE_STREAM_STMT:
      return "RecalcStreamStmt";
    case QUERY_NODE_CREATE_TSMA_STMT:
      return "CreateTSMAStmt";
    case QUERY_NODE_DROP_TSMA_STMT:
      return "DropTSMAStmt";
    case QUERY_NODE_BALANCE_VGROUP_STMT:
      return "BalanceVgroupStmt";
    case QUERY_NODE_ASSIGN_LEADER_STMT:
      return "AssignLeaderStmt";
    case QUERY_NODE_BALANCE_VGROUP_LEADER_STMT:
    case QUERY_NODE_BALANCE_VGROUP_LEADER_DATABASE_STMT:
      return "BalanceVgroupLeaderStmt";
    case QUERY_NODE_SET_VGROUP_KEEP_VERSION_STMT:
      return "SetVgroupKeepVersionStmt";
    case QUERY_NODE_TRIM_DATABASE_WAL_STMT:
      return "TrimDbWalStmt";
    case QUERY_NODE_CREATE_TOKEN_STMT:
      return "CreateTokenStmt";
    case QUERY_NODE_ALTER_TOKEN_STMT:
      return "AlterTokenStmt";
    case QUERY_NODE_DROP_TOKEN_STMT:
      return "DropTokenStmt";
    case QUERY_NODE_MERGE_VGROUP_STMT:
      return "MergeVgroupStmt";
    case QUERY_NODE_SHOW_DB_ALIVE_STMT:
      return "ShowDbAliveStmt";
    case QUERY_NODE_SHOW_CLUSTER_ALIVE_STMT:
      return "ShowClusterAliveStmt";
    case QUERY_NODE_REDISTRIBUTE_VGROUP_STMT:
      return "RedistributeVgroupStmt";
    case QUERY_NODE_SPLIT_VGROUP_STMT:
      return "SplitVgroupStmt";
    case QUERY_NODE_CLOSE_VNODE_STMT:
      return "CloseVnodeStmt";
    case QUERY_NODE_OPEN_VNODE_STMT:
      return "OpenVnodeStmt";
    case QUERY_NODE_GRANT_STMT:
      return "GrantStmt";
    case QUERY_NODE_REVOKE_STMT:
      return "RevokeStmt";
    case QUERY_NODE_ALTER_CLUSTER_STMT:
      return "AlterClusterStmt";
    case QUERY_NODE_SHOW_DNODES_STMT:
      return "ShowDnodesStmt";
    case QUERY_NODE_SHOW_MNODES_STMT:
      return "ShowMnodesStmt";
    case QUERY_NODE_SHOW_MODULES_STMT:
      return "ShowModulesStmt";
    case QUERY_NODE_SHOW_QNODES_STMT:
      return "ShowQnodesStmt";
    case QUERY_NODE_SHOW_ANODES_STMT:
      return "ShowAnodesStmt";
    case QUERY_NODE_SHOW_ANODES_FULL_STMT:
      return "ShowAnodesFullStmt";
    case QUERY_NODE_SHOW_XNODES_STMT:
      return "ShowXnodesStmt";
    case QUERY_NODE_SHOW_XNODE_TASKS_STMT:
      return "ShowXnodeTasksStmt";
    case QUERY_NODE_SHOW_XNODE_AGENTS_STMT:
      return "ShowXnodeAgentsStmt";
    case QUERY_NODE_SHOW_SNODES_STMT:
      return "ShowSnodesStmt";
    case QUERY_NODE_SHOW_BACKUP_NODES_STMT:
      return "ShowBackupNodesStmt";
    case QUERY_NODE_SHOW_ARBGROUPS_STMT:
      return "ShowArbGroupsStmt";
    case QUERY_NODE_SHOW_CLUSTER_STMT:
      return "ShowClusterStmt";
    case QUERY_NODE_SHOW_SECURITY_POLICIES_STMT:
      return "ShowSecurityPoliciesStmt";
    case QUERY_NODE_SHOW_DATABASES_STMT:
      return "ShowDatabaseStmt";
    case QUERY_NODE_SHOW_FUNCTIONS_STMT:
      return "ShowFunctionsStmt";
    case QUERY_NODE_SHOW_INDEXES_STMT:
      return "ShowIndexesStmt";
    case QUERY_NODE_SHOW_STABLES_STMT:
      return "ShowStablesStmt";
    case QUERY_NODE_SHOW_STREAMS_STMT:
      return "ShowStreamsStmt";
    case QUERY_NODE_SHOW_TABLES_STMT:
      return "ShowTablesStmt";
    case QUERY_NODE_SHOW_VTABLES_STMT:
      return "ShowVtablesStmt";
    case QUERY_NODE_SHOW_TAGS_STMT:
      return "ShowTagsStmt";
    case QUERY_NODE_SHOW_USERS_STMT:
    case QUERY_NODE_SHOW_USERS_FULL_STMT:
      return "ShowUsersStmt";
    case QUERY_NODE_SHOW_ROLES_STMT:
      return "ShowRolesStmt";
    case QUERY_NODE_SHOW_LICENCES_STMT:
      return "ShowGrantsStmt";
    case QUERY_NODE_SHOW_VGROUPS_STMT:
      return "ShowVgroupsStmt";
    case QUERY_NODE_SHOW_TOPICS_STMT:
      return "ShowTopicsStmt";
    case QUERY_NODE_SHOW_CONSUMERS_STMT:
      return "ShowConsumersStmt";
    case QUERY_NODE_SHOW_QUERIES_STMT:
      return "ShowQueriesStmt";
    case QUERY_NODE_SHOW_VARIABLES_STMT:
      return "ShowVariablesStmt";
    case QUERY_NODE_SHOW_DNODE_VARIABLES_STMT:
      return "ShowDnodeVariablesStmt";
    case QUERY_NODE_SHOW_TRANSACTIONS_STMT:
      return "ShowTransactionsStmt";
    case QUERY_NODE_SHOW_TRANSACTION_LOGS_STMT:
      return "ShowTransactionLogsStmt";
    case QUERY_NODE_SHOW_TRANSACTION_ORPHANS_STMT:
      return "ShowTransactionOrphansStmt";
    case QUERY_NODE_SHOW_SUBSCRIPTIONS_STMT:
      return "ShowSubscriptionsStmt";
    case QUERY_NODE_SHOW_VNODES_STMT:
      return "ShowVnodeStmt";
    case QUERY_NODE_SHOW_USER_PRIVILEGES_STMT:
      return "ShowUserPrivilegesStmt";
    case QUERY_NODE_SHOW_ROLE_PRIVILEGES_STMT:
      return "ShowRolePrivilegesStmt";
    case QUERY_NODE_SHOW_ROLE_COL_PRIVILEGES_STMT:
      return "ShowRoleColPrivilegesStmt";
    case QUERY_NODE_SHOW_CREATE_DATABASE_STMT:
      return "ShowCreateDatabasesStmt";
    case QUERY_NODE_SHOW_CREATE_TABLE_STMT:
      return "ShowCreateTablesStmt";
    case QUERY_NODE_SHOW_CREATE_VTABLE_STMT:
      return "ShowCreateVtablesstmt";
    case QUERY_NODE_SHOW_CREATE_STABLE_STMT:
      return "ShowCreateStablesStmt";
    case QUERY_NODE_SHOW_CREATE_VIEW_STMT:
      return "ShowCreateViewStmt";
    case QUERY_NODE_SHOW_CREATE_RSMA_STMT:
      return "ShowCreateRsmaStmt";
    case QUERY_NODE_SHOW_CREATE_STREAM_STMT:
      return "ShowCreateStreamStmt";
    case QUERY_NODE_SHOW_TABLE_DISTRIBUTED_STMT:
      return "ShowTableDistributedStmt";
    case QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT:
      return "ShowLocalVariablesStmt";
    case QUERY_NODE_SHOW_TABLE_TAGS_STMT:
      return "ShowTableTagsStmt";
    case QUERY_NODE_SHOW_COMPACTS_STMT:
      return "ShowCompactsStmt";
    case QUERY_NODE_SHOW_REBUILDS_STMT:
      return "ShowRebuildsStmt";
    case QUERY_NODE_SHOW_REBUILD_DETAILS_STMT:
      return "ShowRebuildDetailsStmt";
    case QUERY_NODE_REBUILD_LAST_CACHE_STMT:
      return "RebuildLastCacheStmt";
    case QUERY_NODE_SHOW_BACKUPS_STMT:
      return "ShowBackupsStmt";
    case QUERY_NODE_SHOW_SCANS_STMT:
      return "ShowScansStmt";
    case QUERY_NODE_SHOW_COMPACT_DETAILS_STMT:
      return "ShowCompactDetailsStmt";
    case QUERY_NODE_SHOW_SCAN_DETAILS_STMT:
      return "ShowScanDetailsStmt";
    case QUERY_NODE_SHOW_TRANSACTION_DETAILS_STMT:
      return "ShowTransactionDetailsStmt";
    case QUERY_NODE_SHOW_GRANTS_FULL_STMT:
      return "ShowGrantsFullStmt";
    case QUERY_NODE_SHOW_GRANTS_LOGS_STMT:
      return "ShowGrantsLogsStmt";
    case QUERY_NODE_SHOW_CLUSTER_MACHINES_STMT:
      return "ShowClusterMachinesStmt";
    case QUERY_NODE_SHOW_ENCRYPTIONS_STMT:
      return "ShowEncryptionsStmt";
    case QUERY_NODE_SHOW_USAGE_STMT:
      return "ShowUsageStmt";
    case QUERY_NODE_SHOW_MOUNTS_STMT:
      return "ShowMountsStmt";
    case QUERY_NODE_SHOW_SSMIGRATES_STMT:
      return "ShowSSMigratesStmt";
    case QUERY_NODE_SHOW_TOKENS_STMT:
      return "ShowTokensStmt";
    case QUERY_NODE_SHOW_RSMAS_STMT:
      return "ShowRsmasStmt";
    case QUERY_NODE_SHOW_RETENTIONS_STMT:
      return "ShowRetentionsStmt";
    case QUERY_NODE_SHOW_INSTANCES_STMT:
      return "ShowInstancesStmt";
    case QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT:
      return "ShowValidateVirtualTableStmt";
    case QUERY_NODE_SHOW_VSTABLE_INHERITS_STMT:
      return "ShowVstableInheritsStmt";
    case QUERY_NODE_SHOW_RETENTION_DETAILS_STMT:
      return "ShowRetentionDetailsStmt";
    case QUERY_NODE_SHOW_ENCRYPT_ALGORITHMS_STMT:
      return "ShowEncryptAlgorithmsStmt";
    case QUERY_NODE_SHOW_ENCRYPT_STATUS_STMT:
      return "ShowEncryptStatusStmt";
    case QUERY_NODE_DELETE_STMT:
      return "DeleteStmt";
    case QUERY_NODE_INSERT_STMT:
      return "InsertStmt";
    case QUERY_NODE_RESTORE_DNODE_STMT:
      return "RestoreDnodeStmt";
    case QUERY_NODE_RESTORE_QNODE_STMT:
      return "RestoreQnodeStmt";
    case QUERY_NODE_RESTORE_MNODE_STMT:
      return "RestoreMnodeStmt";
    case QUERY_NODE_RESTORE_VNODE_STMT:
      return "RestoreVnodeStmt";
    case QUERY_NODE_CREATE_VIEW_STMT:
      return "CreateViewStmt";
    case QUERY_NODE_DROP_VIEW_STMT:
      return "DropViewStmt";
    case QUERY_NODE_CREATE_MOUNT_STMT:
      return "CreateMountStmt";
    case QUERY_NODE_DROP_MOUNT_STMT:
      return "DropMountStmt";
    case QUERY_NODE_CREATE_RSMA_STMT:
      return "CreateRsmaStmt";
    case QUERY_NODE_DROP_RSMA_STMT:
      return "DropRsmaStmt";
    case QUERY_NODE_ALTER_RSMA_STMT:
      return "AlterRsmaStmt";
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      return "LogicScan";
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      return "LogicJoin";
    case QUERY_NODE_LOGIC_PLAN_AGG:
      return "LogicAgg";
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
      return "LogicScalarCheck";
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      return "LogicProject";
    case QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY:
      return "LogicVnodeModify";
    case QUERY_NODE_LOGIC_PLAN_EXCHANGE:
      return "LogicExchange";
    case QUERY_NODE_LOGIC_PLAN_MERGE:
      return "LogicMerge";
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      return "LogicWindow";
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC:
      return "WindowFunc";
    case QUERY_NODE_LOGIC_PLAN_FILL:
      return "LogicFill";
    case QUERY_NODE_LOGIC_PLAN_SORT:
      return "LogicSort";
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      return "LogicPartition";
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      return "LogicIndefRowsFunc";
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
      return "LogicInterpFunc";
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC:
      return "LogicForecastFunc";
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC:
      return "LogicImputationFunc";
    case QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE:
      return "LogicRowsetSource";
    case QUERY_NODE_LOGIC_PLAN_GROUP_CACHE:
      return "LogicGroupCache";
    case QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL:
      return "LogicDynamicQueryCtrl";
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN:
      return "LogicVirtualTableScan";
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE:
      return "LogicTagRefSource";
    case QUERY_NODE_LOGIC_SUBPLAN:
      return "LogicSubplan";
    case QUERY_NODE_LOGIC_PLAN:
      return "LogicPlan";
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      return "PhysiTagScan";
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
      return "PhysiTableScan";
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
      return "PhysiTableSeqScan";
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
      return "PhysiTableMergeScan";
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      return "PhysiSreamScan";
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      return "PhysiSystemTableScan";
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      return "PhysiBlockDistScan";
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
      return "PhysiLastRowScan";
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
      return "PhysiTableCountScan";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
      return "PhysiMergeEventWindow";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
      return "PhysiMergeCountWindow";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
      return "PhysiMergeAnomalyWindow";
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
      return "PhysicalScalarCheck";
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      return "PhysiProject";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      return "PhysiMergeJoin";
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
      return "PhysiHashJoin";
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
      return "PhysiThetaJoin";
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      return "PhysiAgg";
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      return "PhysiExchange";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      return "PhysiMerge";
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
      return "PhysiSort";
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      return "PhysiGroupSort";
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER:
      return "PhysiDistinctFilter";
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
      return "PhysiHashInterval";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      return "PhysiMergeAlignedInterval";
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      return "PhysiFill";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      return "PhysiSessionWindow";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      return "PhysiStateWindow";
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      return "PhysiPartition";
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
      return "PhysiIndefRowsFunc";
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      return "PhysiInterpFunc";
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
      return "PhysiForecastFunc";
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
      return "PhysiImputationFunc";
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
      return "PhysiRowsetSource";
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      return "PhysiDispatch";
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
      return "PhysiSharder";
    case QUERY_NODE_PHYSICAL_PLAN_INSERT:
      return "PhysiInsert";
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
      return "PhysiQueryInsert";
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
      return "PhysiDelete";
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      return "PhysiGroupCache";
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      return "PhysiDynamicQueryCtrl";
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      return "PhysiVirtualTableScan";
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      return "PhysiTagRefSource";
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      return "PhysiFederatedScan";
    case QUERY_NODE_EXTERNAL_TABLE:
      return "ExternalTable";
    case QUERY_NODE_CREATE_EXT_SOURCE_STMT:
      return "CreateExtSourceStmt";
    case QUERY_NODE_ALTER_EXT_SOURCE_STMT:
      return "AlterExtSourceStmt";
    case QUERY_NODE_DROP_EXT_SOURCE_STMT:
      return "DropExtSourceStmt";
    case QUERY_NODE_REFRESH_EXT_SOURCE_STMT:
      return "RefreshExtSourceStmt";
    case QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT:
      return "ShowExtSourceCapabilityStmt";
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      return "PhysiSubplan";
    case QUERY_NODE_PHYSICAL_PLAN:
      return "PhysiPlan";
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
      return "PhysiExternalWindow";
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
      return "WindowFunc";
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      return "PhysiMergeAlignedExternalWindow";

    case QUERY_NODE_CREATE_XNODE_STMT:
      return "CreateXnodeStmt";
    case QUERY_NODE_DROP_XNODE_STMT:
      return "DropXnodeStmt";
    case QUERY_NODE_ALTER_XNODE_STMT:
      return "AlterXnodeStmt";
    case QUERY_NODE_SHOW_XNODE_JOBS_STMT:
      return "ShowXnodeJobsStmt";
    case QUERY_NODE_TIME_ALIGN_TABLE:
      return "TimeAlignTable";
    default:
      break;
  }
  nodesWarn("nodesNodeName unknown node = %d", type);
  return "UnknownNode";
}

static int32_t nodeListToJson(SJson* pJson, const char* pName, const SNodeList* pList) {
  if (LIST_LENGTH(pList) > 0) {
    SJson* jList = tjsonAddArrayToObject(pJson, pName);
    if (NULL == jList) {
      return terrno;
    }
    SNode* pNode;
    FOREACH(pNode, pList) {
      int32_t code = tjsonAddItem(jList, nodeToJson, pNode);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t jsonToNodeListImpl(const SJson* pJsonArray, SNodeList** pList) {
  int32_t size = (NULL == pJsonArray ? 0 : tjsonGetArraySize(pJsonArray));
  if (size > 0) {
    int32_t code = nodesMakeList(pList);
    if (NULL == *pList) {
      return code;
    }
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < size; ++i) {
    SJson* pJsonItem = tjsonGetArrayItem(pJsonArray, i);
    SNode* pNode = NULL;
    code = makeNodeByJson(pJsonItem, &pNode);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListAppend(*pList, pNode);
      if (TSDB_CODE_SUCCESS != code) {
        nodesDestroyNode(pNode);
      }
    }
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  return code;
}

static int32_t jsonToNodeList(const SJson* pJson, const char* pName, SNodeList** pList) {
  return jsonToNodeListImpl(tjsonGetObjectItem(pJson, pName), pList);
}

// common definitions
static const char* jkStmtIgnoreExists = "IgnoreExists";
static const char* jkStmtIgnoreNotExists = "IgnoreNotExists";

static const char* jkTableComInfoNumOfTags = "NumOfTags";
static const char* jkTableComInfoPrecision = "Precision";
static const char* jkTableComInfoNumOfColumns = "NumOfColumns";
static const char* jkTableComInfoRowSize = "RowSize";

static int32_t tableComInfoToJson(const void* pObj, SJson* pJson) {
  const STableComInfo* pNode = (const STableComInfo*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkTableComInfoNumOfTags, pNode->numOfTags);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableComInfoPrecision, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableComInfoNumOfColumns, pNode->numOfColumns);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableComInfoRowSize, pNode->rowSize);
  }

  return code;
}

static int32_t jsonToTableComInfo(const SJson* pJson, void* pObj) {
  STableComInfo* pNode = (STableComInfo*)pObj;

  int32_t code;
  tjsonGetNumberValue(pJson, jkTableComInfoNumOfTags, pNode->numOfTags, code);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableComInfoPrecision, pNode->precision, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableComInfoNumOfColumns, pNode->numOfColumns, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableComInfoRowSize, pNode->rowSize, code);
  }

  return code;
}

static const char* jkSchemaType = "Type";
static const char* jkSchemaColId = "ColId";
static const char* jkSchemaBytes = "bytes";
static const char* jkSchemaName = "Name";
static const char* jkSchemaFlags = "Flags";

static int32_t schemaToJson(const void* pObj, SJson* pJson) {
  const SSchema* pNode = (const SSchema*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkSchemaType, pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSchemaColId, pNode->colId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSchemaBytes, pNode->bytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkSchemaName, pNode->name);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSchemaFlags, pNode->flags);
  }

  return code;
}

static int32_t jsonToSchema(const SJson* pJson, void* pObj) {
  SSchema* pNode = (SSchema*)pObj;

  int32_t code;
  tjsonGetNumberValue(pJson, jkSchemaType, pNode->type, code);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkSchemaColId, pNode->colId, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkSchemaBytes, pNode->bytes, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkSchemaName, pNode->name, sizeof(pNode->name));
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkSchemaFlags, pNode->flags, code);
  }

  return code;
}

static const char* jkRefColHasRef = "HasRef";
static const char* jkRefColColId = "ColId";
static const char* jkRefColDbName = "DbName";
static const char* jkRefColTableName = "TableName";
static const char* jkRefColColName = "ColName";
static const char* jkSchemaExtColId = "ColId";
static const char* jkSchemaExtCompress = "Compress";
static const char* jkSchemaExtTypeMod = "TypeMod";

static int32_t refColToJson(const void* pObj, SJson* pJson) {
  const SColRef* pCol = (const SColRef*)pObj;

  int32_t code = tjsonAddBoolToObject(pJson, jkRefColHasRef, pCol->hasRef);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRefColColId, pCol->id);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkRefColDbName, pCol->refDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkRefColTableName, pCol->refTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkRefColColName, pCol->refColName);
  }

  return code;
}

static int32_t jsonToRefCol(const SJson* pJson, void* pObj) {
  SColRef* pCol = (SColRef*)pObj;

  int32_t code = tjsonGetBoolValue(pJson, jkRefColHasRef, &pCol->hasRef);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkRefColColId, &pCol->id);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkRefColDbName, pCol->refDbName, sizeof(pCol->refDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkRefColTableName, pCol->refTableName, sizeof(pCol->refTableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkRefColColName, pCol->refColName, sizeof(pCol->refColName));
  }

  return code;
}

static int32_t schemaExtToJson(const void* pObj, SJson* pJson) {
  const SSchemaExt* pSchemaExt = (const SSchemaExt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkSchemaExtColId, pSchemaExt->colId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSchemaExtCompress, pSchemaExt->compress);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSchemaExtTypeMod, pSchemaExt->typeMod);
  }

  return code;
}

static int32_t jsonToSchemaExt(const SJson* pJson, void* pObj) {
  SSchemaExt* pSchemaExt = (SSchemaExt*)pObj;

  int32_t code = tjsonGetSmallIntValue(pJson, jkSchemaExtColId, &pSchemaExt->colId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUIntValue(pJson, jkSchemaExtCompress, &pSchemaExt->compress);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSchemaExtTypeMod, &pSchemaExt->typeMod);
  }

  return code;
}

static const char* jkTableMetaVgId = "VgId";
static const char* jkTableMetaTableType = "TableType";
static const char* jkTableMetaUid = "Uid";
static const char* jkTableMetaSuid = "Suid";
static const char* jkTableMetaColRefNum = "ColRefNum";
static const char* jkTableMetaRefCols = "RefCols";
static const char* jkTableMetaSchemaExts = "SchemaExts";
static const char* jkTableMetaSversion = "Sversion";
static const char* jkTableMetaTversion = "Tversion";
static const char* jkTableMetaRversion = "Rversion";
static const char* jkTableMetaComInfo = "ComInfo";
static const char* jkTableMetaColSchemas = "ColSchemas";

static int32_t tableMetaToJson(const void* pObj, SJson* pJson) {
  const STableMeta* pNode = (const STableMeta*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkTableMetaVgId, pNode->vgId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableMetaTableType, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableMetaUid, pNode->uid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableMetaSuid, pNode->suid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableMetaColRefNum, pNode->colRef ? pNode->numOfColRefs : 0);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numOfColRefs > 0 && pNode->colRef) {
    code = tjsonAddArray(pJson, jkTableMetaRefCols, refColToJson, pNode->colRef, sizeof(SColRef), pNode->numOfColRefs);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->schemaExt) {
    code = tjsonAddArray(pJson, jkTableMetaSchemaExts, schemaExtToJson, pNode->schemaExt, sizeof(SSchemaExt),
                         pNode->tableInfo.numOfColumns);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableMetaSversion, pNode->sversion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableMetaTversion, pNode->tversion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableMetaRversion, pNode->rversion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTableMetaComInfo, tableComInfoToJson, &pNode->tableInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddArray(pJson, jkTableMetaColSchemas, schemaToJson, pNode->schema, sizeof(SSchema),
                         TABLE_TOTAL_COL_NUM(pNode));
  }

  return code;
}

static int32_t jsonToTableMeta(const SJson* pJson, void* pObj) {
  STableMeta* pNode = (STableMeta*)pObj;
  SJson*      pJsonSchemaExt = tjsonGetObjectItem(pJson, jkTableMetaSchemaExts);
  SJson*      pJsonRefCols = tjsonGetObjectItem(pJson, jkTableMetaRefCols);
  int32_t     schemaExtNum = (NULL == pJsonSchemaExt) ? 0 : tjsonGetArraySize(pJsonSchemaExt);
  int32_t     colRefNum = (NULL == pJsonRefCols) ? 0 : tjsonGetArraySize(pJsonRefCols);

  int32_t code;
  tjsonGetNumberValue(pJson, jkTableMetaVgId, pNode->vgId, code);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableMetaTableType, pNode->tableType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableMetaUid, pNode->uid, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableMetaSuid, pNode->suid, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableMetaColRefNum, pNode->numOfColRefs, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableMetaSversion, pNode->sversion, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableMetaTversion, pNode->tversion, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkTableMetaRversion, pNode->rversion, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkTableMetaComInfo, jsonToTableComInfo, &pNode->tableInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToArray(pJson, jkTableMetaColSchemas, jsonToSchema, pNode->schema, sizeof(SSchema));
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->schemaExt = schemaExtNum > 0 ? (SSchemaExt *)((char *)pNode + TABLE_META_BASE_SIZE(pNode)) : NULL;
    if (NULL != pNode->schemaExt) {
      code = tjsonToArray(pJson, jkTableMetaSchemaExts, jsonToSchemaExt, pNode->schemaExt, sizeof(SSchemaExt));
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->colRef = colRefNum > 0
                        ? (SColRef *)((char *)pNode + TABLE_META_BASE_SIZE(pNode) + TABLE_META_SCHEMA_EXT_SIZE(pNode))
                        : NULL;
    if (NULL != pNode->colRef) {
      code = tjsonToArray(pJson, jkTableMetaRefCols, jsonToRefCol, pNode->colRef, sizeof(SColRef));
    }
  }
  pNode->tagRef = NULL;
  pNode->numOfTagRefs = 0;

  return code;
}

// Stored MetaSize can come from another binary version. Allocate for the validated
// schema counts in this binary's layout instead of trusting that wire size.
static int32_t tableMetaJsonBufSize(const SJson* pJson, const char* pName) {
  const SJson* pMeta = tjsonGetObjectItem(pJson, pName);
  if (NULL == pMeta) return 0;

  const SJson* pComInfo = tjsonGetObjectItem(pMeta, jkTableMetaComInfo);
  int32_t nCols = 0, nTags = 0, nRefs = 0, tableType = 0;
  if (NULL == pComInfo || TSDB_CODE_SUCCESS != tjsonGetIntValue(pComInfo, jkTableComInfoNumOfColumns, &nCols) ||
      TSDB_CODE_SUCCESS != tjsonGetIntValue(pComInfo, jkTableComInfoNumOfTags, &nTags) ||
      TSDB_CODE_SUCCESS != tjsonGetIntValue(pMeta, jkTableMetaColRefNum, &nRefs) ||
      TSDB_CODE_SUCCESS != tjsonGetIntValue(pMeta, jkTableMetaTableType, &tableType)) {
    nodesError("invalid %s table metadata fields", pName);
    return -1;
  }
  if (nCols < 0 || nCols > TSDB_MAX_COLUMNS || nTags < 0 || nTags > TSDB_MAX_TAGS ||
      nRefs < 0 || nRefs > TSDB_MAX_COLUMNS) {
    nodesError("invalid %s table metadata counts, columns:%d, tags:%d, refs:%d", pName, nCols, nTags, nRefs);
    return -1;
  }
  const SJson* pSchemas = tjsonGetObjectItem(pMeta, jkTableMetaColSchemas);
  const SJson* pExts = tjsonGetObjectItem(pMeta, jkTableMetaSchemaExts);
  const SJson* pRefs = tjsonGetObjectItem(pMeta, jkTableMetaRefCols);
  int32_t nExts = NULL == pExts ? 0 : tjsonGetArraySize(pExts);
  if ((NULL == pSchemas ? 0 : tjsonGetArraySize(pSchemas)) != nCols + nTags ||
      (nExts != 0 && (nExts != nCols || !withExtSchema(tableType))) ||
      (NULL == pRefs ? 0 : tjsonGetArraySize(pRefs)) != nRefs ||
      (nRefs > 0 && !hasColRef(tableType))) {
    nodesError("invalid %s table metadata array lengths, columns:%d, tags:%d, exts:%d, refs:%d", pName, nCols,
               nTags, nExts, nRefs);
    return -1;
  }

  int64_t need = sizeof(STableMeta) + (int64_t)(nCols + nTags) * sizeof(SSchema) +
                 (int64_t)nExts * sizeof(SSchemaExt) + (int64_t)nRefs * sizeof(SColRef);
  if (need > INT32_MAX) {
    nodesError("invalid %s table metadata size:%" PRId64, pName, need);
    return -1;
  }
  return (int32_t)need;
}

static const char* jkLogicPlanTargets = "Targets";
static const char* jkLogicPlanConditions = "Conditions";
static const char* jkLogicPlanChildren = "Children";
static const char* jkLogicPlanLimit = "Limit";
static const char* jkLogicPlanSlimit = "SLimit";
static const char* jkLogicPlanRequireDataOrder = "RequireDataOrder";
static const char* jkLogicPlanResultDataOrder = "ResultDataOrder";
static const char* jkLogicPlanGroupAction = "GroupAction";
static const char* jkLogicPlanPreserveGroupId = "PreserveGroupId";

static int32_t logicPlanNodeToJson(const void* pObj, SJson* pJson) {
  const SLogicNode* pNode = (const SLogicNode*)pObj;

  int32_t code = nodeListToJson(pJson, jkLogicPlanTargets, pNode->pTargets);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkLogicPlanConditions, nodeToJson, pNode->pConditions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkLogicPlanChildren, pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkLogicPlanLimit, nodeToJson, pNode->pLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkLogicPlanSlimit, nodeToJson, pNode->pSlimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicPlanRequireDataOrder, pNode->requireDataOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicPlanResultDataOrder, pNode->resultDataOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicPlanGroupAction, pNode->groupAction);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->preserveGroupId) {
    code = tjsonAddBoolToObject(pJson, jkLogicPlanPreserveGroupId, true);
  }

  return code;
}

static int32_t jsonToLogicPlanNode(const SJson* pJson, void* pObj) {
  SLogicNode* pNode = (SLogicNode*)pObj;

  int32_t code = jsonToNodeList(pJson, jkLogicPlanTargets, &pNode->pTargets);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkLogicPlanConditions, &pNode->pConditions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkLogicPlanChildren, &pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkLogicPlanLimit, &pNode->pLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkLogicPlanSlimit, &pNode->pSlimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkLogicPlanRequireDataOrder, pNode->requireDataOrder, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkLogicPlanResultDataOrder, pNode->resultDataOrder, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkLogicPlanGroupAction, pNode->groupAction, code);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkLogicPlanPreserveGroupId) != NULL) {
    code = tjsonGetBoolValue(pJson, jkLogicPlanPreserveGroupId, &pNode->preserveGroupId);
  }

  return code;
}

static const char* jkScanLogicPlanScanCols = "ScanCols";
static const char* jkScanLogicPlanScanPseudoCols = "ScanPseudoCols";
static const char* jkScanLogicPlanTableType = "TableType";
static const char* jkScanLogicPlanTableId = "TableId";
static const char* jkScanLogicPlanStableId = "StableId";
static const char* jkScanLogicPlanScanType = "ScanType";
static const char* jkScanLogicPlanXnodeDsnOutputMode = "XnodeDsnOutputMode";
static const char* jkScanLogicPlanScanCount = "ScanCount";
static const char* jkScanLogicPlanReverseScanCount = "ReverseScanCount";
static const char* jkScanLogicPlanInterpMode = "InterpMode";
static const char* jkScanLogicPlanDynamicScanFuncs = "DynamicScanFuncs";
static const char* jkScanLogicPlanDataRequired = "DataRequired";
static const char* jkScanLogicPlanLastScanType = "LastScanType";
static const char* jkScanLogicPlanIntervalLimit = "IntervalLimit";
static const char* jkScanLogicPlanTagCond = "TagCond";
static const char* jkScanLogicPlanGroupTags = "GroupTags";
static const char* jkEmptyGroupTags = "EmptyGroupTags";
static const char* jkScanLogicPlanOnlyMetaCtbIdx = "OnlyMetaCtbIdx";
static const char* jkScanLogicPlanFilesetDelimited = "FilesetDelimited";
static const char* jkScanLogicPlanTemporalCarry = "TemporalCarry";
static const char* jkScanLogicPlanTemporalWinExpand = "TemporalWinExpand";
static const char* jkScanLogicPlanTemporalWinBeginOffset = "TemporalWinBeginOffset";
static const char* jkScanLogicPlanTemporalWinEndOffset = "TemporalWinEndOffset";
static const char* jkScanLogicPlanParaTablesSort = "ParaTablesSort";
static const char* jkScanLogicPlanSmallDataTsSort = "SmallDataTsSort";
// FQ (federated query) external-scan extension fields.
static const char* jkScanLogicPlanExtTableNode = "ExtTableNode";
static const char* jkScanLogicPlanRemoteLogicPlan = "RemoteLogicPlan";
static const char* jkScanLogicPlanFastInterval = "FastInterval";
static const char* jkScanLogicPlanRangeStart = "ScanRangeStart";
static const char* jkScanLogicPlanRangeEnd = "ScanRangeEnd";
static const char* jkScanLogicPlanRangePrecision = "ScanRangePrecision";

static int32_t alignSeedColToJson(const void* pObj, SJson* pJson) {
  return tjsonAddIntegerToObject(pJson, "ColId", *(const col_id_t*)pObj);
}

static int32_t jsonToAlignSeedCol(const SJson* pJson, void* pObj) {
  return tjsonGetSmallIntValue(pJson, "ColId", (col_id_t*)pObj);
}

static int32_t alignSeedToJson(SJson* pJson, uint8_t mode, const SArray* prev,
                               const SArray* next) {
  if (mode == ALIGN_SEED_NONE) return TSDB_CODE_SUCCESS;
  int32_t code = tjsonAddIntegerToObject(pJson, "AlignSeedMode", mode);
  if (code == TSDB_CODE_SUCCESS && taosArrayGetSize(prev) > 0) {
    code = tjsonAddTArray(pJson, "AlignSeedPrevCols", alignSeedColToJson, prev);
  }
  if (code == TSDB_CODE_SUCCESS && taosArrayGetSize(next) > 0) {
    code = tjsonAddTArray(pJson, "AlignSeedNextCols", alignSeedColToJson, next);
  }
  return code;
}

static int32_t jsonToAlignSeed(const SJson* pJson, uint8_t* mode, SArray** prev,
                               SArray** next) {
  if (!tjsonGetObjectItem(pJson, "AlignSeedMode")) return TSDB_CODE_SUCCESS;
  int32_t code = tjsonGetUTinyIntValue(pJson, "AlignSeedMode", mode);
  if (code == TSDB_CODE_SUCCESS) {
    code = tjsonToTArray(pJson, "AlignSeedPrevCols", jsonToAlignSeedCol, prev, sizeof(col_id_t));
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = tjsonToTArray(pJson, "AlignSeedNextCols", jsonToAlignSeedCol, next, sizeof(col_id_t));
  }
  return code;
}

static int32_t logicScanNodeToJson(const void* pObj, SJson* pJson) {
  const SScanLogicNode* pNode = (const SScanLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkScanLogicPlanScanCols, pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkScanLogicPlanScanPseudoCols, pNode->pScanPseudoCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanTableType, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanTableId, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanStableId, pNode->stableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanScanType, pNode->scanType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanXnodeDsnOutputMode, pNode->xnodeDsnOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanScanCount, pNode->scanSeq[0]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanReverseScanCount, pNode->scanSeq[1]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanInterpMode,
                                   pNode->interpMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkScanLogicPlanDynamicScanFuncs, nodeToJson, pNode->pDynamicScanFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanDataRequired, pNode->dataRequired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanLastScanType,
                                   pNode->lastScanType);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->alignSourceRange) {
    code = tjsonAddBoolToObject(pJson, "AlignSourceRange", true);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = alignSeedToJson(pJson, pNode->alignSeedMode, pNode->pAlignSeedPrevCols,
                           pNode->pAlignSeedNextCols);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->intervalLimit > 0) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanIntervalLimit,
                                   pNode->intervalLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkScanLogicPlanTagCond, nodeToJson, pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkScanLogicPlanGroupTags, pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkEmptyGroupTags, pNode->pEmptyGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanLogicPlanOnlyMetaCtbIdx, pNode->onlyMetaCtbIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanLogicPlanFilesetDelimited, pNode->filesetDelimited);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanLogicPlanTemporalCarry, pNode->temporalCarry);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanLogicPlanTemporalWinExpand, pNode->temporalWinExpand);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanTemporalWinBeginOffset, pNode->temporalWinBeginOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanTemporalWinEndOffset, pNode->temporalWinEndOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanLogicPlanParaTablesSort, pNode->paraTablesSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanLogicPlanSmallDataTsSort, pNode->paraTablesSort);
  }
  // FQ external-scan extension: serialize so queryPlannerTrace shows the full
  // remote plan (pRemoteLogicPlan) attached to a federated scan.
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkScanLogicPlanExtTableNode, nodeToJson, pNode->pExtTableNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkScanLogicPlanRemoteLogicPlan, nodeToJson, pNode->pRemoteLogicPlan);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->fastInterval) {
    code = tjsonAddBoolToObject(pJson, jkScanLogicPlanFastInterval, true);
  }
  if (NULL != pNode->pExtTableNode &&
      EXT_SQL_DIALECT_INFLUXDB_1_8 == ((const SExtTableNode*)pNode->pExtTableNode)->capability.dialect) {
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanRangeStart, pNode->scanRange.skey);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanRangeEnd, pNode->scanRange.ekey);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkScanLogicPlanRangePrecision, pNode->node.precision);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceKind", pNode->bindingKind);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "ReferenceAlias", pNode->referenceAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "ReferenceTime", pNode->timeColumn);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceUid", pNode->referenceUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceVersion", pNode->expectedRversion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "ReferenceFilter", nodeToJson, pNode->pReferenceFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceVgroup", pNode->referenceVgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "ReferenceEndpoints", epSetToJson, &pNode->referenceEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "ReferenceDatabase", pNode->referenceDbFName);
  }
  return code;
}

static int32_t jsonToLogicScanNode(const SJson* pJson, void* pObj) {
  SScanLogicNode* pNode = (SScanLogicNode*)pObj;

  int32_t objSize = 0;
  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  pNode->lastScanType = LAST_SCAN_NONE;
  pNode->scanRange = TSWINDOW_INITIALIZER;
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkScanLogicPlanScanCols, &pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkScanLogicPlanScanPseudoCols, &pNode->pScanPseudoCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkScanLogicPlanTableType, &pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkScanLogicPlanTableId, &pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkScanLogicPlanStableId, &pNode->stableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkScanLogicPlanScanType, pNode->scanType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkScanLogicPlanXnodeDsnOutputMode, &pNode->xnodeDsnOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkScanLogicPlanScanCount, &pNode->scanSeq[0]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkScanLogicPlanReverseScanCount, &pNode->scanSeq[1]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson, jkScanLogicPlanInterpMode)) {
      code = tjsonGetTinyIntValue(pJson, jkScanLogicPlanInterpMode,
                                  &pNode->interpMode);
    } else {
      pNode->interpMode = INTERP_MODE_LEGACY;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkScanLogicPlanDynamicScanFuncs, &pNode->pDynamicScanFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkScanLogicPlanDataRequired, &pNode->dataRequired);
  }
  if (TSDB_CODE_SUCCESS == code &&
      tjsonGetObjectItem(pJson, jkScanLogicPlanLastScanType) != NULL) {
    code = jsonGetLastScanType(pJson, jkScanLogicPlanLastScanType,
                               &pNode->lastScanType);
  }
  if (code == TSDB_CODE_SUCCESS && tjsonGetObjectItem(pJson, "AlignSourceRange")) {
    code = tjsonGetBoolValue(pJson, "AlignSourceRange", &pNode->alignSourceRange);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = jsonToAlignSeed(pJson, &pNode->alignSeedMode, &pNode->pAlignSeedPrevCols,
                           &pNode->pAlignSeedNextCols);
  }
  pNode->intervalLimit = 0;
  if (TSDB_CODE_SUCCESS == code &&
      tjsonGetObjectItem(pJson, jkScanLogicPlanIntervalLimit) != NULL) {
    code = tjsonGetBigIntValue(pJson, jkScanLogicPlanIntervalLimit,
                               &pNode->intervalLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkScanLogicPlanTagCond, &pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkScanLogicPlanGroupTags, &pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkEmptyGroupTags, &pNode->pEmptyGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanLogicPlanOnlyMetaCtbIdx, &pNode->onlyMetaCtbIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanLogicPlanFilesetDelimited, &pNode->filesetDelimited);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanLogicPlanTemporalCarry, &pNode->temporalCarry);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanLogicPlanTemporalWinExpand, &pNode->temporalWinExpand);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkScanLogicPlanTemporalWinBeginOffset, &pNode->temporalWinBeginOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkScanLogicPlanTemporalWinEndOffset, &pNode->temporalWinEndOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanLogicPlanParaTablesSort, &pNode->smallDataTsSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanLogicPlanSmallDataTsSort, &pNode->smallDataTsSort);
  }
  // FQ external-scan extension fields (round-trip with logicScanNodeToJson).
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkScanLogicPlanExtTableNode, &pNode->pExtTableNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkScanLogicPlanRemoteLogicPlan, &pNode->pRemoteLogicPlan);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkScanLogicPlanFastInterval) != NULL) {
    code = tjsonGetBoolValue(pJson, jkScanLogicPlanFastInterval, &pNode->fastInterval);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkScanLogicPlanRangeStart) != NULL) {
    code = tjsonGetBigIntValue(pJson, jkScanLogicPlanRangeStart, &pNode->scanRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkScanLogicPlanRangeEnd) != NULL) {
    code = tjsonGetBigIntValue(pJson, jkScanLogicPlanRangeEnd, &pNode->scanRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkScanLogicPlanRangePrecision) != NULL) {
    code = tjsonGetUTinyIntValue(pJson, jkScanLogicPlanRangePrecision, &pNode->node.precision);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceKind")) {
    code = tjsonGetTinyIntValue(pJson, "ReferenceKind", &pNode->bindingKind);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceAlias")) {
    code = tjsonGetStringValue1(pJson, "ReferenceAlias", pNode->referenceAlias, sizeof(pNode->referenceAlias));
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceTime")) {
    code = tjsonGetStringValue1(pJson, "ReferenceTime", pNode->timeColumn, sizeof(pNode->timeColumn));
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceUid")) {
    code = tjsonGetUBigIntValue(pJson, "ReferenceUid", &pNode->referenceUid);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceVersion")) {
    code = tjsonGetIntValue(pJson, "ReferenceVersion", &pNode->expectedRversion);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceFilter")) {
    code = jsonToNodeObject(pJson, "ReferenceFilter", &pNode->pReferenceFilter);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceVgroup")) {
    code = tjsonGetIntValue(pJson, "ReferenceVgroup", &pNode->referenceVgId);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceEndpoints")) {
    code = tjsonToObject(pJson, "ReferenceEndpoints", jsonToEpSet, &pNode->referenceEpSet);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceDatabase")) {
    code = tjsonGetStringValue1(pJson, "ReferenceDatabase", pNode->referenceDbFName, sizeof(pNode->referenceDbFName));
  }
  return code;
}

static const char* jkProjectLogicPlanProjections = "Projections";
static const char* jkProjectLogicPlanIgnoreGroupId = "IgnoreGroupId";
static const char* jkProjectLogicPlanInputIgnoreGroup = "InputIgnoreGroup";
static const char* jkProjectLogicPlanTimeAlignProject = "TimeAlignProject";
static const char* jkProjectLogicPlanTimeAlignOutputOrder = "TimeAlignOutputOrder";

static int32_t logicProjectNodeToJson(const void* pObj, SJson* pJson) {
  const SProjectLogicNode* pNode = (const SProjectLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkProjectLogicPlanProjections, pNode->pProjections);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkProjectLogicPlanIgnoreGroupId, pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkProjectLogicPlanInputIgnoreGroup, pNode->inputIgnoreGroup);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeAlignProject) {
    code = tjsonAddBoolToObject(pJson, jkProjectLogicPlanTimeAlignProject, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeAlignOutputOrder) {
    code = tjsonAddBoolToObject(pJson, jkProjectLogicPlanTimeAlignOutputOrder, true);
  }

  return code;
}

static int32_t jsonToLogicProjectNode(const SJson* pJson, void* pObj) {
  SProjectLogicNode* pNode = (SProjectLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkProjectLogicPlanProjections, &pNode->pProjections);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkProjectLogicPlanIgnoreGroupId, &pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkProjectLogicPlanInputIgnoreGroup, &pNode->inputIgnoreGroup);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkProjectLogicPlanTimeAlignProject) != NULL) {
    code = tjsonGetBoolValue(pJson, jkProjectLogicPlanTimeAlignProject, &pNode->timeAlignProject);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkProjectLogicPlanTimeAlignOutputOrder) != NULL) {
    code = tjsonGetBoolValue(pJson, jkProjectLogicPlanTimeAlignOutputOrder, &pNode->timeAlignOutputOrder);
  }
  return code;
}

static const char* jkVnodeModifyLogicPlanModifyType = "ModifyType";
static const char* jkVnodeModifyLogicPlanMsgType = "MsgType";
static const char* jkVnodeModifyLogicPlanAffectedRows = "AffectedRows";

static int32_t logicVnodeModifyNodeToJson(const void* pObj, SJson* pJson) {
  const SVnodeModifyLogicNode* pNode = (const SVnodeModifyLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVnodeModifyLogicPlanModifyType, pNode->modifyType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVnodeModifyLogicPlanMsgType, pNode->msgType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkVnodeModifyLogicPlanAffectedRows, nodeToJson, pNode->pAffectedRows);
  }

  return code;
}

static int32_t jsonToLogicVnodeModifyNode(const SJson* pJson, void* pObj) {
  SVnodeModifyLogicNode* pNode = (SVnodeModifyLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkVnodeModifyLogicPlanModifyType, pNode->modifyType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkVnodeModifyLogicPlanMsgType, &pNode->msgType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkVnodeModifyLogicPlanAffectedRows, &pNode->pAffectedRows);
  }

  return code;
}

static const char* jkExchangeLogicPlanSrcStartGroupId = "SrcStartGroupId";
static const char* jkExchangeLogicPlanSrcEndGroupId = "SrcEndGroupId";
static const char* jkExchangeLogicPlanFastInterval = "FastInterval";
static const char* jkExchangeLogicPlanLocalBlockExchange = "LocalBlockExchange";
static const char* jkExchangeLogicPlanBroadcastSources = "BroadcastSources";

static int32_t logicExchangeNodeToJson(const void* pObj, SJson* pJson) {
  const SExchangeLogicNode* pNode = (const SExchangeLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangeLogicPlanSrcStartGroupId, pNode->srcStartGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangeLogicPlanSrcEndGroupId, pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->fastInterval) {
    code = tjsonAddBoolToObject(pJson, jkExchangeLogicPlanFastInterval, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->localBlockExchange) {
    code = tjsonAddBoolToObject(pJson, jkExchangeLogicPlanLocalBlockExchange, pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->broadcastSources) {
    code = tjsonAddBoolToObject(pJson, jkExchangeLogicPlanBroadcastSources, true);
  }

  return code;
}

static int32_t jsonToLogicExchangeNode(const SJson* pJson, void* pObj) {
  SExchangeLogicNode* pNode = (SExchangeLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkExchangeLogicPlanSrcStartGroupId, &pNode->srcStartGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkExchangeLogicPlanSrcEndGroupId, &pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExchangeLogicPlanFastInterval) != NULL) {
    code = tjsonGetBoolValue(pJson, jkExchangeLogicPlanFastInterval, &pNode->fastInterval);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExchangeLogicPlanLocalBlockExchange) != NULL) {
    code = tjsonGetBoolValue(pJson, jkExchangeLogicPlanLocalBlockExchange, &pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExchangeLogicPlanBroadcastSources) != NULL) {
    code = tjsonGetBoolValue(pJson, jkExchangeLogicPlanBroadcastSources, &pNode->broadcastSources);
  }

  return code;
}

static const char* jkMergeLogicPlanMergeKeys = "MergeKeys";
static const char* jkMergeLogicPlanInputs = "Inputs";
static const char* jkMergeLogicPlanNumOfChannels = "NumOfChannels";
static const char* jkMergeLogicPlanSrcGroupId = "SrcGroupId";
static const char* jkMergeLogicPlanSrcEndGroupId = "SrcEndGroupId";
static const char* jkMergeLogicPlanLocalBlockExchange = "LocalBlockExchange";

static int32_t logicMergeNodeToJson(const void* pObj, SJson* pJson) {
  const SMergeLogicNode* pNode = (const SMergeLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkMergeLogicPlanMergeKeys, pNode->pMergeKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkMergeLogicPlanInputs, pNode->pInputs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergeLogicPlanNumOfChannels, pNode->numOfChannels);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergeLogicPlanSrcGroupId, pNode->srcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergeLogicPlanSrcEndGroupId, pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->localBlockExchange) {
    code = tjsonAddBoolToObject(pJson, jkMergeLogicPlanLocalBlockExchange, pNode->localBlockExchange);
  }
  return code;
}

static int32_t jsonToLogicMergeNode(const SJson* pJson, void* pObj) {
  SMergeLogicNode* pNode = (SMergeLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkMergeLogicPlanMergeKeys, &pNode->pMergeKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkMergeLogicPlanInputs, &pNode->pInputs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergeLogicPlanNumOfChannels, &pNode->numOfChannels);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergeLogicPlanSrcGroupId, &pNode->srcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergeLogicPlanSrcEndGroupId, &pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkMergeLogicPlanLocalBlockExchange)) {
    code = tjsonGetBoolValue(pJson, jkMergeLogicPlanLocalBlockExchange, &pNode->localBlockExchange);
  }
  return code;
}

static const char* jkWindowLogicPlanWinType = "WinType";
static const char* jkWindowLogicPlanIntervalLimitHint = "IntervalLimitHint";
static const char* jkWindowLogicPlanFuncs = "Funcs";
static const char* jkWindowLogicPlanInterval = "Interval";
static const char* jkWindowLogicPlanOffset = "Offset";
static const char* jkWindowLogicPlanSliding = "Sliding";
static const char* jkWindowLogicPlanIntervalUnit = "IntervalUnit";
static const char* jkWindowLogicPlanSlidingUnit = "SlidingUnit";
static const char* jkWindowLogicPlanStartTime = "StartTime";
static const char* jkWindowLogicPlanEndTime = "EndTime";
static const char* jkWindowLogicPlanSessionGap = "SessionGap";
static const char* jkWindowLogicPlanTspk = "Tspk";
static const char* jkWindowLogicPlanStateExprs = "StateExprs";
static const char* jkWindowLogicPlanStateExprCompat = "StateExpr";
static const char* jkWindowLogicPlanIndefRowsFunc = "IndefRowsFunc";
static const char* jkWindowLogicPlanTimeRangeExpr = "TimeRangeExpr";
static const char* jkWindowLogicPlanExtFillMode = "ExtFillMode";
static const char* jkWindowLogicPlanExtFillExprs = "ExtFillExprs";
static const char* jkWindowLogicPlanExtFillValues = "ExtFillValues";
static const char* jkExtWinInputMode = "ExtWinInputMode";
static const char* jkWindowConditions = "WindowConditions";
static const char* jkMultiGroupJoin = "MultiGroupJoin";

static int32_t logicWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SWindowLogicNode* pNode = (const SWindowLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanWinType, pNode->winType);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->intervalLimitHint) {
    code = tjsonAddBoolToObject(pJson, jkWindowLogicPlanIntervalLimitHint, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowLogicPlanFuncs, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanInterval, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanOffset, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanSliding, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanIntervalUnit, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanSlidingUnit, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowLogicPlanTimeRangeExpr, nodeToJson, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanSessionGap, pNode->sessionGap);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowLogicPlanTspk, nodeToJson, pNode->pTspk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowLogicPlanStateExprs, pNode->pStateExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, "StateZeroths", pNode->pStateZeroths);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanIndefRowsFunc, pNode->indefRowsFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowLogicPlanExtFillMode, pNode->extFill.mode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowLogicPlanExtFillExprs, pNode->extFill.pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowLogicPlanExtFillValues, nodeToJson, pNode->extFill.pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExtWinInputMode, pNode->extWinInputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowConditions, nodeToJson, pNode->pWindowConditions);
  }

  return code;
}

static int32_t jsonToLogicWindowNode(const SJson* pJson, void* pObj) {
  SWindowLogicNode* pNode = (SWindowLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkWindowLogicPlanWinType, pNode->winType, code);
  }
  pNode->intervalLimitHint = false;
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkWindowLogicPlanIntervalLimitHint) != NULL) {
    code = tjsonGetBoolValue(pJson, jkWindowLogicPlanIntervalLimitHint, &pNode->intervalLimitHint);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowLogicPlanFuncs, &pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowLogicPlanInterval, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowLogicPlanOffset, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowLogicPlanSliding, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkWindowLogicPlanIntervalUnit, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkWindowLogicPlanSlidingUnit, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowLogicPlanStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowLogicPlanEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowLogicPlanTimeRangeExpr, &pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowLogicPlanSessionGap, &pNode->sessionGap);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowLogicPlanTspk, &pNode->pTspk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowLogicPlanStateExprs, &pNode->pStateExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, "StateZeroths", &pNode->pStateZeroths);
  }
  /* V1 compat: old format uses single "StateExpr" object */
  if (TSDB_CODE_SUCCESS == code && NULL == pNode->pStateExprs) {
    SNode* pExpr = NULL;
    code = jsonToNodeObject(pJson, jkWindowLogicPlanStateExprCompat, &pExpr);
    if (TSDB_CODE_SUCCESS == code && pExpr != NULL) {
      code = nodesListMakeStrictAppend(&pNode->pStateExprs, pExpr);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkWindowLogicPlanIndefRowsFunc, &pNode->indefRowsFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkWindowLogicPlanExtFillMode, pNode->extFill.mode, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowLogicPlanExtFillExprs, &pNode->extFill.pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowLogicPlanExtFillValues, &pNode->extFill.pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkExtWinInputMode, pNode->extWinInputMode, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowConditions, &pNode->pWindowConditions);
  }

  return code;
}

static const char* jkFillLogicPlanMode = "Mode";
static const char* jkFillLogicPlanWStartTs = "WStartTs";
static const char* jkFillLogicPlanValues = "Values";
static const char* jkFillLogicPlanInterval = "Interval";
static const char* jkFillLogicPlanOffset = "Offset";
static const char* jkFillLogicPlanSliding = "Sliding";
static const char* jkFillLogicPlanIntervalUnit = "IntervalUnit";
static const char* jkFillLogicPlanSlidingUnit = "SlidingUnit";
static const char* jkFillLogicPlanFirstDayOfWeek = "FirstDayOfWeek";
static const char* jkFillLogicPlanTimezoneName = "TimezoneName";
static const char* jkFillLogicPlanStartTime = "StartTime";
static const char* jkFillLogicPlanEndTime = "EndTime";
static const char* jkFillLogicPlanSurroundingTime = "SurroundingTime";

static int32_t logicFillNodeToJson(const void* pObj, SJson* pJson) {
  const SFillLogicNode* pNode = (const SFillLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanMode, pNode->mode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillLogicPlanWStartTs, nodeToJson, pNode->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillLogicPlanValues, nodeToJson, pNode->pValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanInterval, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanOffset, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanSliding, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanIntervalUnit, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanSlidingUnit, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanFirstDayOfWeek, pNode->firstDayOfWeek);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkFillLogicPlanTimezoneName, pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillLogicPlanEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillLogicPlanSurroundingTime, nodeToJson,
                          pNode->pSurroundingTime);
  }

  return code;
}

static int32_t jsonToLogicFillNode(const SJson* pJson, void* pObj) {
  SFillLogicNode* pNode = (SFillLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkFillLogicPlanMode, pNode->mode, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillLogicPlanWStartTs, &pNode->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillLogicPlanValues, &pNode->pValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillLogicPlanInterval, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillLogicPlanOffset, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillLogicPlanSliding, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkFillLogicPlanIntervalUnit, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkFillLogicPlanSlidingUnit, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
    if (tjsonGetObjectItem(pJson, jkFillLogicPlanFirstDayOfWeek) != NULL) {
      code = tjsonGetTinyIntValue(pJson, jkFillLogicPlanFirstDayOfWeek, &pNode->firstDayOfWeek);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkFillLogicPlanTimezoneName) != NULL) {
      code = tjsonGetStringValue1(pJson, jkFillLogicPlanTimezoneName, pNode->timezoneName, sizeof(pNode->timezoneName));
    }
    if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
      code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName, &pNode->timezone, &pNode->ownsTimezone);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillLogicPlanStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillLogicPlanEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillLogicPlanSurroundingTime,
                            &pNode->pSurroundingTime);
  }

  return code;
}

static const char* jkSortLogicPlanSortKeys = "SortKeys";
static const char* jkSortLogicPlanJoinInputSort = "JoinInputSort";

static int32_t logicSortNodeToJson(const void* pObj, SJson* pJson) {
  const SSortLogicNode* pNode = (const SSortLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSortLogicPlanSortKeys, pNode->pSortKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSortLogicPlanJoinInputSort,
                                pNode->joinInputSort);
  }

  return code;
}

static int32_t jsonToLogicSortNode(const SJson* pJson, void* pObj) {
  SSortLogicNode* pNode = (SSortLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSortLogicPlanSortKeys, &pNode->pSortKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSortLogicPlanJoinInputSort,
                             &pNode->joinInputSort);
  }

  return code;
}

static const char* jkWindowFuncPlanPartitionKeys = "PartitionKeys";
static const char* jkWindowFuncPlanOrderKeys = "OrderKeys";
static const char* jkWindowFuncPlanFuncs = "Funcs";
static const char* jkWindowFuncPlanFrame = "Frame";
static const char* jkWindowFuncPlanExprs = "Exprs";
static const char* jkWindowFuncNumValuePartitionKeys = "NumValuePartitionKeys";

static int32_t logicWindowFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SWindowFuncLogicNode* pNode = (const SWindowFuncLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowFuncNumValuePartitionKeys, pNode->numValuePartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowFuncPlanPartitionKeys, pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowFuncPlanOrderKeys, pNode->pOrderKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowFuncPlanFuncs, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowFuncPlanFrame, nodeToJson, pNode->pFrame);
  }

  return code;
}

static int32_t jsonToLogicWindowFuncNode(const SJson* pJson, void* pObj) {
  SWindowFuncLogicNode* pNode = (SWindowFuncLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkWindowFuncNumValuePartitionKeys, &pNode->numValuePartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowFuncPlanPartitionKeys, &pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowFuncPlanOrderKeys, &pNode->pOrderKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowFuncPlanFuncs, &pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowFuncPlanFrame, &pNode->pFrame);
  }

  return code;
}

static const char* jkPartitionLogicPlanPartitionKeys = "PartitionKeys";
static const char* jkPartitionLogicPlanPartitionFirstAgg = "PartitionFirstAgg";
static const char* jkPartitionLogicPlanPhasedMode = "PhasedMode";
static const char* jkPartitionLogicPlanExtWinGroupBatch = "ExtWinGroupBatch";

static int32_t logicPartitionNodeToJson(const void* pObj, SJson* pJson) {
  const SPartitionLogicNode* pNode = (const SPartitionLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkPartitionLogicPlanPartitionKeys, pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPartitionLogicPlanPhasedMode,
                                pNode->phasedMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPartitionLogicPlanExtWinGroupBatch,
                                pNode->extWinGroupBatch);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->partitionFirstAgg) {
    code = tjsonAddBoolToObject(pJson, jkPartitionLogicPlanPartitionFirstAgg,
                                pNode->partitionFirstAgg);
  }

  return code;
}

static int32_t jsonToLogicPartitionNode(const SJson* pJson, void* pObj) {
  SPartitionLogicNode* pNode = (SPartitionLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkPartitionLogicPlanPartitionKeys, &pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPartitionLogicPlanPhasedMode,
                             &pNode->phasedMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPartitionLogicPlanExtWinGroupBatch,
                             &pNode->extWinGroupBatch);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPartitionLogicPlanPartitionFirstAgg,
                             &pNode->partitionFirstAgg);
  }

  return code;
}

static const char* jkIndefRowsFuncLogicPlanFuncs = "Funcs";

static int32_t logicIndefRowsFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SIndefRowsFuncLogicNode* pNode = (const SIndefRowsFuncLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkIndefRowsFuncLogicPlanFuncs, pNode->pFuncs);
  }

  return code;
}

static int32_t jsonToLogicIndefRowsFuncNode(const SJson* pJson, void* pObj) {
  SIndefRowsFuncLogicNode* pNode = (SIndefRowsFuncLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkIndefRowsFuncLogicPlanFuncs, &pNode->pFuncs);
  }

  return code;
}

static const char* jkInterpFuncLogicPlanFuncs = "Funcs";
static const char* jkInterpFuncLogicPlanStartTime = "StartTime";
static const char* jkInterpFuncLogicPlanEndTime = "EndTime";
static const char* jkInterpFuncLogicPlanInterval = "Interval";
static const char* jkInterpFuncLogicPlanIntervalUnit = "IntervalUnit";
static const char* jkInterpFuncLogicPlanPrecision = "Precision";
static const char* jkInterpFuncLogicPlanFillMode = "fillMode";
static const char* jkInterpFuncLogicPlanFillValues = "FillValues";
static const char* jkInterpFuncLogicPlanTimeSeries = "TimeSeries";
static const char* jkInterpFuncLogicPlanTimelineSource = "TimelineSource";
static const char* jkInterpFuncLogicPlanInterpMode = "InterpMode";
static const char* jkInterpFuncLogicPlanRequireMainMembership =
    "RequireMainMembership";
static const char* jkInterpFuncLogicPlanSurroundingTime = "SurroundingTime";

static int32_t logicInterpFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SInterpFuncLogicNode* pNode = (const SInterpFuncLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkInterpFuncLogicPlanFuncs, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanInterval, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanIntervalUnit, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanPrecision, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanFillMode, pNode->fillMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkInterpFuncLogicPlanFillValues, nodeToJson, pNode->pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkInterpFuncLogicPlanTimeSeries, nodeToJson, pNode->pTimeSeries);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanTimelineSource, pNode->timelineSource);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson,
                                   jkInterpFuncLogicPlanInterpMode,
                                   pNode->interpMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(
        pJson, jkInterpFuncLogicPlanRequireMainMembership,
        pNode->requireMainMembership);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncLogicPlanSurroundingTime, pNode->surroundingTime);
  }

  return code;
}

static int32_t jsonToLogicInterpFuncNode(const SJson* pJson, void* pObj) {
  SInterpFuncLogicNode* pNode = (SInterpFuncLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkInterpFuncLogicPlanFuncs, &pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncLogicPlanStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncLogicPlanEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncLogicPlanInterval, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkInterpFuncLogicPlanIntervalUnit, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkInterpFuncLogicPlanPrecision, &pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkInterpFuncLogicPlanFillMode, (int8_t*)&pNode->fillMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkInterpFuncLogicPlanFillValues, &pNode->pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkInterpFuncLogicPlanTimeSeries, &pNode->pTimeSeries);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson, jkInterpFuncLogicPlanTimelineSource)) {
      code = tjsonGetTinyIntValue(pJson, jkInterpFuncLogicPlanTimelineSource, &pNode->timelineSource);
    } else {
      pNode->timelineSource = TIME_LINE_SOURCE_UNSPECIFIED;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson,
                                   jkInterpFuncLogicPlanInterpMode)) {
      code = tjsonGetTinyIntValue(pJson,
                                  jkInterpFuncLogicPlanInterpMode,
                                  &pNode->interpMode);
    } else {
      pNode->interpMode = INTERP_MODE_LEGACY;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->requireMainMembership = false;
    if (NULL != tjsonGetObjectItem(
                    pJson,
                    jkInterpFuncLogicPlanRequireMainMembership)) {
      code = tjsonGetBoolValue(
          pJson, jkInterpFuncLogicPlanRequireMainMembership,
          &pNode->requireMainMembership);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncLogicPlanSurroundingTime, &pNode->surroundingTime);
  }

  return code;
}

static const char* jkForecastFuncLogicPlanFuncs = "Funcs";
static const char* jkImputationFuncLogicPlanFuncs = "Funcs";

static int32_t logicForecastFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SForecastFuncLogicNode* pNode = (const SForecastFuncLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkForecastFuncLogicPlanFuncs, pNode->pFuncs);
  }

  return code;
}

static int32_t jsonToLogicForecastFuncNode(const SJson* pJson, void* pObj) {
  SForecastFuncLogicNode* pNode = (SForecastFuncLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkForecastFuncLogicPlanFuncs, &pNode->pFuncs);
  }

  return code;
}

static int32_t logicImputationFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SGenericAnalysisLogicNode* pNode = (const SGenericAnalysisLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkImputationFuncLogicPlanFuncs, pNode->pFuncs);
  }

  return code;
}

static int32_t jsonToLogicImputationFuncNode(const SJson* pJson, void* pObj) {
  SGenericAnalysisLogicNode* pNode = (SGenericAnalysisLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkImputationFuncLogicPlanFuncs, &pNode->pFuncs);
  }

  return code;
}

static const char* jkRowsetSourceLogicPlanNumBlocks   = "NumBlocks";
static const char* jkRowsetSourceLogicPlanTotalRows   = "TotalRows";
static const char* jkRowsetSourceLogicPlanHasPrimaryTs = "HasPrimaryTs";
static const char* jkRowsetSourceLogicPlanIsSortedByTs = "IsSortedByTs";
static const char* jkRowsetSourceLogicPlanPrimaryTsSlot = "PrimaryTsSlot";
static const char* jkRowsetSourceLogicPlanBlockBufLen = "BlockBufLen";
static const char* jkRowsetSourceLogicPlanBlockBuf    = "BlockBuf";

static int32_t logicRowsetSourceNodeToJson(const void* pObj, SJson* pJson) {
  const SRowsetSourceLogicNode* pNode = (const SRowsetSourceLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourceLogicPlanNumBlocks, pNode->numBlocks);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourceLogicPlanTotalRows, pNode->totalRows);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRowsetSourceLogicPlanHasPrimaryTs, pNode->hasPrimaryTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRowsetSourceLogicPlanIsSortedByTs, pNode->isSortedByTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourceLogicPlanPrimaryTsSlot, pNode->primaryTsSlot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourceLogicPlanBlockBufLen, pNode->blockBufLen);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pBlockBuf != NULL && pNode->blockBufLen > 0) {
    int64_t hexLen = (int64_t)pNode->blockBufLen * 2 + 1;
    char*   pHex = taosMemoryCalloc(hexLen, 1);
    if (NULL == pHex) return terrno;
    code = taosHexEncode(pNode->pBlockBuf, pHex, pNode->blockBufLen, hexLen);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddStringToObject(pJson, jkRowsetSourceLogicPlanBlockBuf, pHex);
    }
    taosMemoryFree(pHex);
  }
  return code;
}

static int32_t jsonToLogicRowsetSourceNode(const SJson* pJson, void* pObj) {
  SRowsetSourceLogicNode* pNode = (SRowsetSourceLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourceLogicPlanNumBlocks, pNode->numBlocks, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourceLogicPlanTotalRows, pNode->totalRows, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRowsetSourceLogicPlanHasPrimaryTs, &pNode->hasPrimaryTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRowsetSourceLogicPlanIsSortedByTs, &pNode->isSortedByTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourceLogicPlanPrimaryTsSlot, pNode->primaryTsSlot, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourceLogicPlanBlockBufLen, pNode->blockBufLen, code);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->blockBufLen > 0) {
    int64_t hexLen = (int64_t)pNode->blockBufLen * 2 + 1;
    char*   pHex = taosMemoryCalloc((size_t)hexLen, 1);
    if (NULL == pHex) return terrno;
    code = tjsonGetStringValue1(pJson, jkRowsetSourceLogicPlanBlockBuf, pHex, (size_t)hexLen);
    if (TSDB_CODE_SUCCESS == code) {
      pNode->pBlockBuf = taosMemoryCalloc(pNode->blockBufLen, 1);
      if (NULL == pNode->pBlockBuf) {
        taosMemoryFree(pHex);
        return terrno;
      }
      code = taosHexDecode(pHex, (char*)pNode->pBlockBuf, pNode->blockBufLen);
    }
    taosMemoryFree(pHex);
  }
  return code;
}

static const char* jkGroupCacheLogicPlanGrpColsMayBeNull = "GroupColsMayBeNull";
static const char* jkGroupCacheLogicPlanGroupByUid = "GroupByUid";
static const char* jkGroupCacheLogicPlanGlobalGroup = "GlobalGroup";
static const char* jkGroupCacheLogicPlanGroupCols = "GroupCols";
static const char* jkGroupCacheLogicPlanTwoPassMode = "TwoPassMode";

static int32_t logicGroupCacheNodeToJson(const void* pObj, SJson* pJson) {
  const SGroupCacheLogicNode* pNode = (const SGroupCacheLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCacheLogicPlanGrpColsMayBeNull, pNode->grpColsMayBeNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCacheLogicPlanGroupByUid, pNode->grpByUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCacheLogicPlanGlobalGroup, pNode->globalGrp);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCacheLogicPlanTwoPassMode, pNode->twoPassMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkGroupCacheLogicPlanGroupCols, pNode->pGroupCols);
  }

  return code;
}

static int32_t jsonToLogicGroupCacheNode(const SJson* pJson, void* pObj) {
  SGroupCacheLogicNode* pNode = (SGroupCacheLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCacheLogicPlanGrpColsMayBeNull, &pNode->grpColsMayBeNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCacheLogicPlanGroupByUid, &pNode->grpByUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCacheLogicPlanGlobalGroup, &pNode->globalGrp);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCacheLogicPlanTwoPassMode, &pNode->twoPassMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkGroupCacheLogicPlanGroupCols, &pNode->pGroupCols);
  }

  return code;
}

static const char* jkDynQueryCtrlLogicPlanQueryType = "QueryType";
static const char* jkDynQueryCtrlLogicPlanStbJoinBatchFetch = "BatchFetch";
static const char* jkDynQueryCtrlLogicPlanStbJoinVgList = "VgroupList";
static const char* jkDynQueryCtrlLogicPlanStbJoinUidList = "UidList";
static const char* jkDynQueryCtrlLogicPlanDynTbname = "DynTbname";

static int32_t logicDynQueryCtrlNodeToJson(const void* pObj, SJson* pJson) {
  const SDynQueryCtrlLogicNode* pNode = (const SDynQueryCtrlLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlLogicPlanQueryType, pNode->qType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlLogicPlanStbJoinBatchFetch, pNode->stbJoin.batchFetch);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDynQueryCtrlLogicPlanStbJoinVgList, pNode->stbJoin.pVgList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDynQueryCtrlLogicPlanStbJoinUidList, pNode->stbJoin.pUidList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlLogicPlanDynTbname, pNode->dynTbname);
  }

  return code;
}

static int32_t jsonToLogicDynQueryCtrlNode(const SJson* pJson, void* pObj) {
  SDynQueryCtrlLogicNode* pNode = (SDynQueryCtrlLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkDynQueryCtrlLogicPlanQueryType, pNode->qType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDynQueryCtrlLogicPlanStbJoinBatchFetch, &pNode->stbJoin.batchFetch);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDynQueryCtrlLogicPlanStbJoinVgList, &pNode->stbJoin.pVgList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDynQueryCtrlLogicPlanStbJoinUidList, &pNode->stbJoin.pUidList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDynQueryCtrlLogicPlanDynTbname, &pNode->dynTbname);
  }

  return code;
}

static const char* jkSubplanIdQueryId = "QueryId";
static const char* jkSubplanIdGroupId = "GroupId";
static const char* jkSubplanIdSubplanId = "SubplanId";

static int32_t subplanIdToJson(const void* pObj, SJson* pJson) {
  const SSubplanId* pNode = (const SSubplanId*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkSubplanIdQueryId, pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanIdGroupId, pNode->groupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanIdSubplanId, pNode->subplanId);
  }

  return code;
}

static int32_t jsonToSubplanId(const SJson* pJson, void* pObj) {
  SSubplanId* pNode = (SSubplanId*)pObj;

  int32_t code = tjsonGetUBigIntValue(pJson, jkSubplanIdQueryId, &pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSubplanIdGroupId, &pNode->groupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSubplanIdSubplanId, &pNode->subplanId);
  }

  return code;
}

static const char* jkEndPointFqdn = "Fqdn";
static const char* jkEndPointPort = "Port";

static int32_t epToJson(const void* pObj, SJson* pJson) {
  const SEp* pNode = (const SEp*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkEndPointFqdn, pNode->fqdn);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkEndPointPort, pNode->port);
  }

  return code;
}

static int32_t jsonToEp(const SJson* pJson, void* pObj) {
  SEp* pNode = (SEp*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkEndPointFqdn, pNode->fqdn, sizeof(pNode->fqdn));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkEndPointPort, &pNode->port);
  }

  return code;
}

static const char* jkEpSetInUse = "InUse";
static const char* jkEpSetNumOfEps = "NumOfEps";
static const char* jkEpSetEps = "Eps";

static int32_t epSetToJson(const void* pObj, SJson* pJson) {
  const SEpSet* pNode = (const SEpSet*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkEpSetInUse, pNode->inUse);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkEpSetNumOfEps, pNode->numOfEps);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddArray(pJson, jkEpSetEps, epToJson, pNode->eps, sizeof(SEp), pNode->numOfEps);
  }

  return code;
}

static int32_t jsonToEpSet(const SJson* pJson, void* pObj) {
  SEpSet* pNode = (SEpSet*)pObj;

  int32_t code = tjsonGetTinyIntValue(pJson, jkEpSetInUse, &pNode->inUse);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkEpSetNumOfEps, &pNode->numOfEps);
  }
  if (TSDB_CODE_SUCCESS == code &&
      (pNode->numOfEps < 0 || pNode->numOfEps > TSDB_MAX_REPLICA ||
       tjsonGetArraySize(tjsonGetObjectItem(pJson, jkEpSetEps)) != pNode->numOfEps)) {
    nodesError("invalid endpoint set count:%d", pNode->numOfEps);
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToArray(pJson, jkEpSetEps, jsonToEp, pNode->eps, sizeof(SEp));
  }

  return code;
}

static const char* jkVgroupInfoVgId = "VgId";
static const char* jkVgroupInfoHashBegin = "HashBegin";
static const char* jkVgroupInfoHashEnd = "HashEnd";
static const char* jkVgroupInfoEpSet = "EpSet";
static const char* jkVgroupInfoNumOfTable = "NumOfTable";

static int32_t vgroupInfoToJson(const void* pObj, SJson* pJson) {
  const SVgroupInfo* pNode = (const SVgroupInfo*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkVgroupInfoVgId, pNode->vgId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVgroupInfoHashBegin, pNode->hashBegin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVgroupInfoHashEnd, pNode->hashEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkVgroupInfoEpSet, epSetToJson, &pNode->epSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVgroupInfoNumOfTable, pNode->numOfTable);
  }

  return code;
}

static int32_t jsonToVgroupInfo(const SJson* pJson, void* pObj) {
  SVgroupInfo* pNode = (SVgroupInfo*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkVgroupInfoVgId, &pNode->vgId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUIntValue(pJson, jkVgroupInfoHashBegin, &pNode->hashBegin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUIntValue(pJson, jkVgroupInfoHashEnd, &pNode->hashEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkVgroupInfoEpSet, jsonToEpSet, &pNode->epSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkVgroupInfoNumOfTable, &pNode->numOfTable);
  }

  return code;
}

static const char* jkVgroupsInfoNum = "Num";
static const char* jkVgroupsInfoVgroups = "Vgroups";

static int32_t vgroupsInfoToJson(const void* pObj, SJson* pJson) {
  const SVgroupsInfo* pNode = (const SVgroupsInfo*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkVgroupsInfoNum, pNode->numOfVgroups);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddArray(pJson, jkVgroupsInfoVgroups, vgroupInfoToJson, pNode->vgroups, sizeof(SVgroupInfo),
                         pNode->numOfVgroups);
  }

  return code;
}

static int32_t jsonToVgroupsInfo(const SJson* pJson, void* pObj) {
  SVgroupsInfo* pNode = (SVgroupsInfo*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkVgroupsInfoNum, &pNode->numOfVgroups);
  if (TSDB_CODE_SUCCESS == code &&
      (pNode->numOfVgroups < 0 ||
       tjsonGetArraySize(tjsonGetObjectItem(pJson, jkVgroupsInfoVgroups)) != pNode->numOfVgroups)) {
    nodesError("invalid vgroup count:%d", pNode->numOfVgroups);
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToArray(pJson, jkVgroupsInfoVgroups, jsonToVgroupInfo, pNode->vgroups, sizeof(SVgroupInfo));
  }

  return code;
}

static int32_t jsonToVgroupsInfoObject(const SJson* pJson, const char* pName, void** pObj) {
  const SJson* pInfo = tjsonGetObjectItem(pJson, pName);
  if (NULL == pInfo) return TSDB_CODE_SUCCESS;
  int32_t num = 0;
  if (TSDB_CODE_SUCCESS != tjsonGetIntValue(pInfo, jkVgroupsInfoNum, &num) || num < 0 ||
      tjsonGetArraySize(tjsonGetObjectItem(pInfo, jkVgroupsInfoVgroups)) != num) {
    nodesError("invalid %s vgroup count:%d", pName, num);
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  int64_t size = sizeof(SVgroupsInfo) + (int64_t)num * sizeof(SVgroupInfo);
  if (size > INT32_MAX) {
    nodesError("invalid %s vgroup allocation size:%" PRId64, pName, size);
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  int32_t code = tjsonMakeObject(pJson, pName, jsonToVgroupsInfo, pObj, (int32_t)size);
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("failed to decode %s vgroup information: %s", pName, tstrerror(code));
  }
  return code;
}

static const char* jkLogicSubplanId = "Id";
static const char* jkLogicSubplanChildren = "Children";
static const char* jkLogicSubplanRootNode = "RootNode";
static const char* jkLogicSubplanType = "SubplanType";
static const char* jkLogicSubplanVgroupsSize = "VgroupsSize";
static const char* jkLogicSubplanVgroups = "Vgroups";
static const char* jkLogicSubplanLevel = "Level";
static const char* jkLogicSubplanSplitFlag = "SplitFlag";
static const char* jkLogicSubplanNumOfComputeNodes = "NumOfComputeNodes";
static const char* jkLogicSubplanPushedDown = "PushedDown";
static const char* jkLogicSubplanExecOnChildNode = "ExecOnChildNode";

static int32_t logicSubplanToJson(const void* pObj, SJson* pJson) {
  const SLogicSubplan* pNode = (const SLogicSubplan*)pObj;

  int32_t code = tjsonAddObject(pJson, jkLogicSubplanId, subplanIdToJson, &pNode->id);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkLogicSubplanChildren, pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkLogicSubplanRootNode, nodeToJson, pNode->pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicSubplanType, pNode->subplanType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicSubplanVgroupsSize, VGROUPS_INFO_SIZE(pNode->pVgroupList));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkLogicSubplanVgroups, vgroupsInfoToJson, pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicSubplanLevel, pNode->level);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicSubplanSplitFlag, pNode->splitFlag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicSubplanNumOfComputeNodes, pNode->numOfComputeNodes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkLogicSubplanPushedDown, pNode->pushedDown);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->execOnChildNode) {
    code = tjsonAddBoolToObject(pJson, jkLogicSubplanExecOnChildNode, pNode->execOnChildNode);
  }

  return code;
}

static int32_t jsonToLogicSubplan(const SJson* pJson, void* pObj) {
  SLogicSubplan* pNode = (SLogicSubplan*)pObj;

  int32_t code = tjsonToObject(pJson, jkLogicSubplanId, jsonToSubplanId, &pNode->id);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkLogicSubplanChildren, &pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkLogicSubplanRootNode, (SNode**)&pNode->pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkLogicSubplanType, pNode->subplanType, code);
  }
  int32_t objSize = 0;
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkLogicSubplanVgroupsSize, &objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToVgroupsInfoObject(pJson, jkLogicSubplanVgroups, (void**)&pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkLogicSubplanLevel, &pNode->level);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkLogicSubplanSplitFlag, &pNode->splitFlag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkLogicSubplanNumOfComputeNodes, &pNode->numOfComputeNodes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkLogicSubplanPushedDown, &pNode->pushedDown);
    if (TSDB_CODE_NOT_FOUND == code) {
      code = TSDB_CODE_SUCCESS;
      pNode->pushedDown = false;
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkLogicSubplanExecOnChildNode)) {
    code = tjsonGetBoolValue(pJson, jkLogicSubplanExecOnChildNode, &pNode->execOnChildNode);
  }

  return code;
}

static const char* jkLogicPlanSubplans = "Subplans";

static int32_t logicPlanToJson(const void* pObj, SJson* pJson) {
  const SQueryLogicPlan* pNode = (const SQueryLogicPlan*)pObj;
  return tjsonAddObject(pJson, jkLogicPlanSubplans, nodeToJson, nodesListGetNode(pNode->pTopSubplans, 0));
}

static int32_t jsonToLogicPlan(const SJson* pJson, void* pObj) {
  SQueryLogicPlan* pNode = (SQueryLogicPlan*)pObj;
  SNode*           pChild = NULL;
  int32_t          code = jsonToNodeObject(pJson, jkLogicPlanSubplans, &pChild);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pNode->pTopSubplans, pChild);
  }
  return code;
}

static const char* jkJoinLogicPlanJoinType = "JoinType";
static const char* jkJoinLogicPlanJoinAlgo = "JoinAlgo";
static const char* jkJoinLogicPlanOnConditions = "OtherOnCond";
static const char* jkJoinLogicPlanPrimKeyEqCondition = "PrimKeyEqCond";
static const char* jkJoinLogicPlanColEqCondition = "ColumnEqCond";
static const char* jkJoinLogicPlanTagEqCondition = "TagEqCond";
static const char* jkJoinLogicPlanIsCrossJoin = "IsCrossJoin";
static const char* jkJoinLogicPlanScalarSubqueryJoin = "ScalarSubqueryJoin";

static int32_t logicJoinNodeToJson(const void* pObj, SJson* pJson) {
  const SJoinLogicNode* pNode = (const SJoinLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinLogicPlanJoinType, pNode->joinType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinLogicPlanJoinAlgo, pNode->joinAlgo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinLogicPlanPrimKeyEqCondition, nodeToJson, pNode->pPrimKeyEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinLogicPlanColEqCondition, nodeToJson, pNode->pColEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinLogicPlanTagEqCondition, nodeToJson, pNode->pTagEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinLogicPlanOnConditions, nodeToJson, pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkMultiGroupJoin, pNode->multiGroupJoin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinLogicPlanIsCrossJoin, pNode->isCrossJoin);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->scalarSubqueryJoin) {
    code = tjsonAddBoolToObject(pJson, jkJoinLogicPlanScalarSubqueryJoin, true);
  }
  return code;
}

static int32_t jsonToLogicJoinNode(const SJson* pJson, void* pObj) {
  SJoinLogicNode* pNode = (SJoinLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinLogicPlanJoinType, pNode->joinType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinLogicPlanJoinAlgo, pNode->joinAlgo, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinLogicPlanPrimKeyEqCondition, &pNode->pPrimKeyEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinLogicPlanColEqCondition, &pNode->pColEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinLogicPlanTagEqCondition, &pNode->pTagEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinLogicPlanOnConditions, &pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkMultiGroupJoin, &pNode->multiGroupJoin);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinLogicPlanIsCrossJoin)) {
    code = tjsonGetBoolValue(pJson, jkJoinLogicPlanIsCrossJoin, &pNode->isCrossJoin);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinLogicPlanScalarSubqueryJoin)) {
    code = tjsonGetBoolValue(pJson, jkJoinLogicPlanScalarSubqueryJoin, &pNode->scalarSubqueryJoin);
  }

  return code;
}

static const char* jkVirtualTableScanLogicPlanScanCols = "ScanCols";
static const char* jkVirtualTableScanLogicPlanScanPseudoCols = "ScanPseudoCols";
static const char* jkVirtualTableScanLogicPlanTableType = "TableType";
static const char* jkVirtualTableScanLogicPlanTableId = "TableId";
static const char* jkVirtualTableScanLogicPlanStableId = "StableId";
static const char* jkVirtualTableScanLogicPlanScanType = "ScanType";
static const char* jkVirtualTableScanLogicPlanscanAllCols = "scanAllCols";
static const char* jkVirtualTableScanLogicPlanPrunedDataScan = "prunedDataScan";
static const char* jkVirtualTableScanLogicPlanTagRefSources = "TagRefSources";
static const char* jkVirtualTableScanLogicPlanLocalTags = "LocalTags";
static const char* jkVirtualTableScanLogicPlanRefTagCols = "RefTagCols";
static const char* jkVirtualTableScanLogicPlanTagFilterCond = "TagFilterCond";
static const char* jkVirtualTableScanLogicPlanHasTagRef = "HasTagRef";
static const char* jkVirtualTableScanLogicPlanHasLocalTag = "HasLocalTag";
static const char* jkVirtualTableScanLogicPlanHasFilterCond = "HasFilterCond";
static const char* jkVirtualTableScanLogicPlanHasConstRefTag = "HasConstRefTag";
static const char* jkTagRefSourceLogicPlanSourceTableName = "SourceTableName";
static const char* jkTagRefSourceLogicPlanSourceSuid = "SourceSuid";
static const char* jkTagRefSourceLogicPlanSourceId = "SourceId";
static const char* jkTagRefSourceLogicPlanRefCols = "RefCols";
static const char* jkTagRefSourceLogicPlanVgroups = "Vgroups";
static const char* jkTagRefSourceLogicPlanUsedInFilter = "UsedInFilter";
static const char* jkTagRefSourceLogicPlanUsedInProjection = "UsedInProjection";

static int32_t logicVirtualTableScanNodeToJson(const void* pObj, SJson* pJson) {
  const SVirtualScanLogicNode* pNode = (const SVirtualScanLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanLogicPlanscanAllCols, pNode->scanAllCols);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->prunedDataScan) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanLogicPlanPrunedDataScan, pNode->prunedDataScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanLogicPlanScanCols, pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanLogicPlanScanPseudoCols, pNode->pScanPseudoCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTableScanLogicPlanTableType, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTableScanLogicPlanTableId, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTableScanLogicPlanStableId, pNode->stableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTableScanLogicPlanScanType, pNode->scanType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanLogicPlanTagRefSources, pNode->pTagRefSources);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanLogicPlanLocalTags, pNode->pLocalTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanLogicPlanRefTagCols, pNode->pRefTagCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkVirtualTableScanLogicPlanTagFilterCond, nodeToJson, pNode->pTagFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanLogicPlanHasTagRef, pNode->hasTagRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanLogicPlanHasLocalTag, pNode->hasLocalTag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanLogicPlanHasFilterCond, pNode->hasFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "HasReferenceBinding", pNode->hasReferenceBinding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanLogicPlanHasConstRefTag, pNode->hasConstRefTag);
  }
  return code;
}

static int32_t jsonToLogicVirtualTableScanNode(const SJson* pJson, void* pObj) {
  SVirtualScanLogicNode* pNode = (SVirtualScanLogicNode*)pObj;

  int32_t objSize = 0;
  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanLogicPlanscanAllCols, &pNode->scanAllCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkVirtualTableScanLogicPlanPrunedDataScan) != NULL) {
      code = tjsonGetBoolValue(pJson, jkVirtualTableScanLogicPlanPrunedDataScan, &pNode->prunedDataScan);
    } else {
      // Logic plans serialized before this flag existed keep full-layout.
      pNode->prunedDataScan = false;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanLogicPlanScanCols, &pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanLogicPlanScanPseudoCols, &pNode->pScanPseudoCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkVirtualTableScanLogicPlanTableType, &pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkVirtualTableScanLogicPlanTableId, &pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkVirtualTableScanLogicPlanStableId, &pNode->stableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkVirtualTableScanLogicPlanScanType, pNode->scanType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanLogicPlanTagRefSources, &pNode->pTagRefSources);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanLogicPlanLocalTags, &pNode->pLocalTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanLogicPlanRefTagCols, &pNode->pRefTagCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkVirtualTableScanLogicPlanTagFilterCond, &pNode->pTagFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanLogicPlanHasTagRef, &pNode->hasTagRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanLogicPlanHasLocalTag, &pNode->hasLocalTag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanLogicPlanHasFilterCond, &pNode->hasFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "HasReferenceBinding")) {
    code = tjsonGetBoolValue(pJson, "HasReferenceBinding", &pNode->hasReferenceBinding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanLogicPlanHasConstRefTag, &pNode->hasConstRefTag);
  }
  return code;
}

static int32_t logicTagRefSourceNodeToJson(const void* pObj, SJson* pJson) {
  const STagRefSourceLogicNode* pNode = (const STagRefSourceLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTagRefSourceLogicPlanSourceTableName, nameToJson, &pNode->sourceTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTagRefSourceLogicPlanSourceSuid, pNode->sourceSuid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTagRefSourceLogicPlanSourceId, pNode->sourceId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTagRefSourceLogicPlanRefCols, pNode->pRefCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTagRefSourceLogicPlanVgroups, vgroupsInfoToJson, pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTagRefSourceLogicPlanUsedInFilter, pNode->isUsedInFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTagRefSourceLogicPlanUsedInProjection, pNode->isUsedInProjection);
  }
  return code;
}

static int32_t jsonToLogicTagRefSourceNode(const SJson* pJson, void* pObj) {
  STagRefSourceLogicNode* pNode = (STagRefSourceLogicNode*)pObj;
  int32_t                 objSize = 0;
  int32_t                 code = jsonToLogicPlanNode(pJson, pObj);

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkTagRefSourceLogicPlanSourceTableName, jsonToName, &pNode->sourceTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkTagRefSourceLogicPlanSourceSuid, &pNode->sourceSuid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkTagRefSourceLogicPlanSourceId, &pNode->sourceId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTagRefSourceLogicPlanRefCols, &pNode->pRefCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToVgroupsInfoObject(pJson, jkTagRefSourceLogicPlanVgroups, (void**)&pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTagRefSourceLogicPlanUsedInFilter, &pNode->isUsedInFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTagRefSourceLogicPlanUsedInProjection, &pNode->isUsedInProjection);
  }
  return code;
}

static const char* jkPhysiPlanOutputDataBlockDesc = "OutputDataBlockDesc";
static const char* jkPhysiPlanConditions = "Conditions";
static const char* jkPhysiPlanChildren = "Children";
static const char* jkPhysiPlanLimit = "Limit";
static const char* jkPhysiPlanSlimit = "SLimit";
static const char* jkPhysiPlanInputTsOrder = "InputOrder";
static const char* jkPhysiPlanOutputTsOrder = "OutputOrder";
static const char* jkPhysiPlanRequireDataOrder = "RequireDataOrder";
static const char* jkPhysiPlanResultDataOrder = "ResultDataOrder";
static const char* jkPhysiPlanDynamicOp = "DynamicOp";
static const char* jkPhysiPlanForceCreateNonBlockingOptr = "ForceCreateNonBlockingOptr";
static const char* jkPhysiPlanBlockHandoff = "BlockHandoff";
static const char* jkPhysiPlanParaOrdinal = "ParaOrdinal";
static const char* jkPhysiPlanParaOrdinalAssigned = "ParaOrdinalAssigned";
static const char* jkPhysiPlanParaEnabled = "ParaEnabled";
static const char* jkPhysiPlanParaForce = "ParaForce";
static const char* jkPhysiPlanParaInputType = "ParaInputType";
static const char* jkPhysiPlanParaInputMethod = "ParaInputMethod";
static const char* jkPhysiPlanParaMaxCount = "ParaMaxCount";
static const char* jkPhysiPlanParaServerSelectDimension = "ParaServerSelectDimension";
static const char* jkPhysiPlanParaServerSelectOutputMode = "ParaServerSelectOutputMode";
static const char* jkPhysiPlanParaAllowAdjust = "ParaAllowAdjust";
static const char* jkPhysiPlanParaForceDownstreamSameNode = "ParaForceDownstreamSameNode";
static const char* jkPhysiPlanParaOutputMode = "ParaOutputMode";
static const char* jkPhysiPlanParaSelfOutputValid = "ParaSelfOutputValid";
static const char* jkPhysiPlanParaSelfOutputMode = "ParaSelfOutputMode";
static const char* jkPhysiPlanParaSelfOutputShardCount = "ParaSelfOutputShardCount";
static const char* jkPhysiPlanParaDurationDimension = "ParaDurationDimension";
static const char* jkPhysiPlanParaFileSetDimension = "ParaFileSetDimension";
static const char* jkPhysiPlanParaFileDurationMs = "ParaFileDurationMs";
static const char* jkPhysiPlanParaOutputDimValid = "ParaOutputDimValid";
static const char* jkPhysiPlanParaOutputDimType = "ParaOutputDimType";
static const char* jkPhysiPlanParaOutputDimColumns = "ParaOutputDimColumns";
static const char* jkPhysiPlanParaParentSuggestValid = "ParaParentSuggestValid";
static const char* jkPhysiPlanParaParentSuggestType = "ParaParentSuggestType";
static const char* jkPhysiPlanParaParentSuggestColumns = "ParaParentSuggestColumns";
static const char* jkPhysiPlanParaIsRoot = "ParaIsRoot";


static const char* jkPhysiPlanParaFetchMode = "ParaFetchMode";
static const char* jkPhysiPlanLocalMergeScope = "LocalMergeScope";
static const char* jkPhysiPlanLocalMergeRole = "LocalMergeRole";
static const char* jkPhysiPlanLocalMergeFunctionId = "LocalMergeFunctionId";
static const char* jkPhysiPlanLocalMergeReducerId = "LocalMergeReducerId";
static const char* jkPhysiPlanLocalMergeRangeType = "LocalMergeRangeType";
static const char* jkPhysiPlanLocalMergeRangeVersion = "LocalMergeRangeVersion";
static const char* jkPhysiPlanLocalMergeRangeBegin = "LocalMergeRangeBegin";
static const char* jkPhysiPlanLocalMergeRangeEnd = "LocalMergeRangeEnd";

static void    paraOutputDimColumnsToStr(const SOutputDimSuggest* pDim, char* buf, size_t cap);
static int32_t paraOutputDimFromStr(const char* str, SOutputDimSuggest* pDim);

static int32_t physicPlanNodeToJson(const void* pObj, SJson* pJson) {
  const SPhysiNode* pNode = (const SPhysiNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkPhysiPlanOutputDataBlockDesc, nodeToJson, pNode->pOutputDataBlockDesc);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkPhysiPlanConditions, nodeToJson, pNode->pConditions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkPhysiPlanChildren, pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkPhysiPlanLimit, nodeToJson, pNode->pLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkPhysiPlanSlimit, nodeToJson, pNode->pSlimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanInputTsOrder, pNode->inputTsOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanOutputTsOrder, pNode->outputTsOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanRequireDataOrder, pNode->requireDataOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanResultDataOrder, pNode->resultDataOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanDynamicOp, pNode->dynamicOp);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanForceCreateNonBlockingOptr, pNode->forceCreateNonBlockingOptr);
  }
  // Written unconditionally so a plan serialised to JSON and read back keeps the exact mode,
  // including UNSET (which the plan validator treats as an error rather than a default).
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanBlockHandoff, pNode->blockHandoff);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaOrdinal, pNode->paraPlan.operatorIdentity.ordinal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaOrdinalAssigned, pNode->paraPlan.operatorIdentity.assigned);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaEnabled, pNode->paraPlan.para.enabled);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaForce, pNode->paraPlan.para.force);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaInputType, pNode->paraPlan.para.inputType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaInputMethod, pNode->paraPlan.para.inputMethod);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaMaxCount, pNode->paraPlan.para.maxParaCount);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.serverSelectDimension) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaServerSelectDimension,
                                pNode->paraPlan.para.serverSelectDimension);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.serverSelectOutputMode) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaServerSelectOutputMode,
                                pNode->paraPlan.para.serverSelectOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaAllowAdjust, pNode->paraPlan.para.allowAdjust);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.forceDownstreamSameNode) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaForceDownstreamSameNode,
                                pNode->paraPlan.para.forceDownstreamSameNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaOutputMode, pNode->paraPlan.para.outputMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.selfOutputValid) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaSelfOutputValid, pNode->paraPlan.para.selfOutputValid);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaSelfOutputMode, pNode->paraPlan.para.selfOutputMode);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaSelfOutputShardCount,
                                     pNode->paraPlan.para.selfOutputShardCount);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.durationDimension) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaDurationDimension, pNode->paraPlan.para.durationDimension);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaFileDurationMs,
                                     pNode->paraPlan.para.fileDurationMs);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.fileSetDimension) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaFileSetDimension, pNode->paraPlan.para.fileSetDimension);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaFetchMode, pNode->paraPlan.para.fetchMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeScope, pNode->paraPlan.para.localMergeScope);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeRole, pNode->paraPlan.para.localMergeRole);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeFunctionId, pNode->paraPlan.para.localMergeFunctionId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeReducerId, pNode->paraPlan.para.localMergeReducerId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeRangeType, pNode->paraPlan.para.localMergeRange.type);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeRangeVersion,
                                   pNode->paraPlan.para.localMergeRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeRangeBegin,
                                     pNode->paraPlan.para.localMergeRange.range.timeRange.begin);
    } else {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeRangeBegin,
                                     pNode->paraPlan.para.localMergeRange.range.ordinal.begin);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeRangeEnd,
                                     pNode->paraPlan.para.localMergeRange.range.timeRange.endExclusive);
    } else {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanLocalMergeRangeEnd,
                                     pNode->paraPlan.para.localMergeRange.range.ordinal.end);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.outputDimValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimColumnsToStr(&pNode->paraPlan.para.outputDim, cols, sizeof(cols));
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaOutputDimValid, true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaOutputDimType,
                                     pNode->paraPlan.para.outputDim.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddStringToObject(pJson, jkPhysiPlanParaOutputDimColumns, cols);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.parentParaSuggestValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimColumnsToStr(&pNode->paraPlan.para.parentParaSuggest, cols, sizeof(cols));
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaParentSuggestValid, true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkPhysiPlanParaParentSuggestType,
                                     pNode->paraPlan.para.parentParaSuggest.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddStringToObject(pJson, jkPhysiPlanParaParentSuggestColumns, cols);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.isRoot) {
    code = tjsonAddBoolToObject(pJson, jkPhysiPlanParaIsRoot, true);
  }

  return code;
}

static int32_t jsonToPhysicPlanNode(const SJson* pJson, void* pObj) {
  SPhysiNode* pNode = (SPhysiNode*)pObj;
  pNode->requireDataOrder = DATA_ORDER_LEVEL_NONE;
  pNode->resultDataOrder = DATA_ORDER_LEVEL_NONE;

  int32_t code = jsonToNodeObject(pJson, jkPhysiPlanOutputDataBlockDesc, (SNode**)&pNode->pOutputDataBlockDesc);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkPhysiPlanConditions, &pNode->pConditions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkPhysiPlanChildren, &pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkPhysiPlanLimit, &pNode->pLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkPhysiPlanSlimit, &pNode->pSlimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkPhysiPlanInputTsOrder, pNode->inputTsOrder, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkPhysiPlanOutputTsOrder, pNode->outputTsOrder, code);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiPlanRequireDataOrder)) {
    tjsonGetNumberValue(pJson, jkPhysiPlanRequireDataOrder, pNode->requireDataOrder, code);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiPlanResultDataOrder)) {
    tjsonGetNumberValue(pJson, jkPhysiPlanResultDataOrder, pNode->resultDataOrder, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPhysiPlanDynamicOp, &pNode->dynamicOp);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPhysiPlanForceCreateNonBlockingOptr, &pNode->forceCreateNonBlockingOptr);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiPlanBlockHandoff)) {
    code = tjsonGetIntValue(pJson, jkPhysiPlanBlockHandoff, (int32_t*)&pNode->blockHandoff);
  } else if (TSDB_CODE_SUCCESS == code) {
    // No value on the wire means the plan was serialized before this field existed. Such plans
    // were executed with every block copied, so restore that mode instead of leaving the node
    // UNSET: a persisted plan can outlive its writer (e.g. a TMQ topic plan created by an older
    // release and replayed by a newer server after a cold upgrade) and would otherwise fail
    // execution as an undecided plan. An explicit UNSET still travels as "BlockHandoff": 0 and
    // stays undecided, so the plan validator keeps rejecting it.
    pNode->blockHandoff = BLOCK_HANDOFF_COPY;
  }
#define TJSON_GET_OPTIONAL(_key, _expr) \
  do { \
    if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, (_key))) { \
      code = (_expr); \
    } \
  } while (0)
  TJSON_GET_OPTIONAL(jkPhysiPlanParaOrdinal,
                     tjsonGetIntValue(pJson, jkPhysiPlanParaOrdinal, &pNode->paraPlan.operatorIdentity.ordinal));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaOrdinalAssigned,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaOrdinalAssigned, &pNode->paraPlan.operatorIdentity.assigned));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaEnabled,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaEnabled, &pNode->paraPlan.para.enabled));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaForce,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaForce, &pNode->paraPlan.para.force));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaInputType,
                     tjsonGetIntValue(pJson, jkPhysiPlanParaInputType, (int32_t*)&pNode->paraPlan.para.inputType));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaInputMethod,
                     tjsonGetIntValue(pJson, jkPhysiPlanParaInputMethod, (int32_t*)&pNode->paraPlan.para.inputMethod));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaMaxCount,
                     tjsonGetIntValue(pJson, jkPhysiPlanParaMaxCount, &pNode->paraPlan.para.maxParaCount));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaServerSelectDimension,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaServerSelectDimension,
                                       &pNode->paraPlan.para.serverSelectDimension));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaServerSelectOutputMode,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaServerSelectOutputMode,
                                       &pNode->paraPlan.para.serverSelectOutputMode));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaAllowAdjust,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaAllowAdjust, &pNode->paraPlan.para.allowAdjust));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaForceDownstreamSameNode,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaForceDownstreamSameNode,
                                       &pNode->paraPlan.para.forceDownstreamSameNode));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaOutputMode,
                     tjsonGetIntValue(pJson, jkPhysiPlanParaOutputMode, (int32_t*)&pNode->paraPlan.para.outputMode));
  if (NULL != tjsonGetObjectItem(pJson, jkPhysiPlanParaSelfOutputValid)) {
    TJSON_GET_OPTIONAL(jkPhysiPlanParaSelfOutputValid,
                       tjsonGetBoolValue(pJson, jkPhysiPlanParaSelfOutputValid,
                                         &pNode->paraPlan.para.selfOutputValid));
    TJSON_GET_OPTIONAL(jkPhysiPlanParaSelfOutputMode,
                       tjsonGetIntValue(pJson, jkPhysiPlanParaSelfOutputMode,
                                        (int32_t*)&pNode->paraPlan.para.selfOutputMode));
    TJSON_GET_OPTIONAL(jkPhysiPlanParaSelfOutputShardCount,
                       tjsonGetIntValue(pJson, jkPhysiPlanParaSelfOutputShardCount,
                                        &pNode->paraPlan.para.selfOutputShardCount));
  }
  if (NULL != tjsonGetObjectItem(pJson, jkPhysiPlanParaDurationDimension)) {
    TJSON_GET_OPTIONAL(jkPhysiPlanParaDurationDimension,
                       tjsonGetBoolValue(pJson, jkPhysiPlanParaDurationDimension,
                                         &pNode->paraPlan.para.durationDimension));
    TJSON_GET_OPTIONAL(jkPhysiPlanParaFileDurationMs,
                       tjsonGetBigIntValue(pJson, jkPhysiPlanParaFileDurationMs,
                                           &pNode->paraPlan.para.fileDurationMs));
  }
  TJSON_GET_OPTIONAL(jkPhysiPlanParaFileSetDimension,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaFileSetDimension,
                                       &pNode->paraPlan.para.fileSetDimension));
  TJSON_GET_OPTIONAL(jkPhysiPlanParaFetchMode,
                     tjsonGetIntValue(pJson, jkPhysiPlanParaFetchMode, (int32_t*)&pNode->paraPlan.para.fetchMode));
  TJSON_GET_OPTIONAL(jkPhysiPlanLocalMergeScope,
                     tjsonGetIntValue(pJson, jkPhysiPlanLocalMergeScope, (int32_t*)&pNode->paraPlan.para.localMergeScope));
  TJSON_GET_OPTIONAL(jkPhysiPlanLocalMergeRole,
                     tjsonGetIntValue(pJson, jkPhysiPlanLocalMergeRole, (int32_t*)&pNode->paraPlan.para.localMergeRole));
  TJSON_GET_OPTIONAL(jkPhysiPlanLocalMergeFunctionId,
                     tjsonGetIntValue(pJson, jkPhysiPlanLocalMergeFunctionId, &pNode->paraPlan.para.localMergeFunctionId));
  TJSON_GET_OPTIONAL(jkPhysiPlanLocalMergeReducerId,
                     tjsonGetIntValue(pJson, jkPhysiPlanLocalMergeReducerId, &pNode->paraPlan.para.localMergeReducerId));
  TJSON_GET_OPTIONAL(jkPhysiPlanLocalMergeRangeType,
                     tjsonGetIntValue(pJson, jkPhysiPlanLocalMergeRangeType,
                                      (int32_t*)&pNode->paraPlan.para.localMergeRange.type));
  TJSON_GET_OPTIONAL(jkPhysiPlanLocalMergeRangeVersion,
                     tjsonGetUBigIntValue(pJson, jkPhysiPlanLocalMergeRangeVersion,
                                          &pNode->paraPlan.para.localMergeRange.tableListVersion));
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiPlanLocalMergeRangeBegin)) {
    if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
      code = tjsonGetBigIntValue(pJson, jkPhysiPlanLocalMergeRangeBegin,
                                 &pNode->paraPlan.para.localMergeRange.range.timeRange.begin);
    } else {
      code = tjsonGetIntValue(pJson, jkPhysiPlanLocalMergeRangeBegin,
                              &pNode->paraPlan.para.localMergeRange.range.ordinal.begin);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiPlanLocalMergeRangeEnd)) {
    if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
      code = tjsonGetBigIntValue(pJson, jkPhysiPlanLocalMergeRangeEnd,
                                 &pNode->paraPlan.para.localMergeRange.range.timeRange.endExclusive);
    } else {
      code = tjsonGetIntValue(pJson, jkPhysiPlanLocalMergeRangeEnd,
                              &pNode->paraPlan.para.localMergeRange.range.ordinal.end);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiPlanParaOutputDimValid)) {
    code = tjsonGetBoolValue(pJson, jkPhysiPlanParaOutputDimValid, &pNode->paraPlan.para.outputDimValid);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonGetIntValue(pJson, jkPhysiPlanParaOutputDimType,
                              (int32_t*)&pNode->paraPlan.para.outputDim.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
      code = tjsonGetStringValue1(pJson, jkPhysiPlanParaOutputDimColumns, cols, sizeof(cols));
      if (TSDB_CODE_SUCCESS == code) {
        code = paraOutputDimFromStr(cols, &pNode->paraPlan.para.outputDim);
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiPlanParaParentSuggestValid)) {
    code = tjsonGetBoolValue(pJson, jkPhysiPlanParaParentSuggestValid,
                             &pNode->paraPlan.para.parentParaSuggestValid);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonGetIntValue(pJson, jkPhysiPlanParaParentSuggestType,
                              (int32_t*)&pNode->paraPlan.para.parentParaSuggest.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
      code = tjsonGetStringValue1(pJson, jkPhysiPlanParaParentSuggestColumns, cols, sizeof(cols));
      if (TSDB_CODE_SUCCESS == code) {
        code = paraOutputDimFromStr(cols, &pNode->paraPlan.para.parentParaSuggest);
      }
    }
  }
  TJSON_GET_OPTIONAL(jkPhysiPlanParaIsRoot,
                     tjsonGetBoolValue(pJson, jkPhysiPlanParaIsRoot, &pNode->paraPlan.para.isRoot));
#undef TJSON_GET_OPTIONAL

  if (TSDB_CODE_SUCCESS == code &&
      ((pNode->pOutputDataBlockDesc &&
        nodeType((SNode*)pNode->pOutputDataBlockDesc) != QUERY_NODE_DATABLOCK_DESC) ||
       (pNode->pConditions && !isPhysiExpr(pNode->pConditions)) ||
       (pNode->pLimit && nodeType(pNode->pLimit) != QUERY_NODE_LIMIT) ||
       (pNode->pSlimit && nodeType(pNode->pSlimit) != QUERY_NODE_LIMIT))) {
    nodesError("invalid physical plan output descriptor, condition, or limit node");
    code = TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pChild = NULL;
    FOREACH(pChild, pNode->pChildren) {
      if (!isPhysiOperatorType(nodeType(pChild))) {
        nodesError("invalid physical plan child node type:%d", nodeType(pChild));
        return TSDB_CODE_INVALID_JSON_FORMAT;
      }
    }
  }
  return code;
}

static const char* jkNameType = "NameType";
static const char* jkNameAcctId = "AcctId";
static const char* jkNameDbName = "DbName";
static const char* jkNameTableName = "TableName";

static int32_t nameToJson(const void* pObj, SJson* pJson) {
  const SName* pNode = (const SName*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkNameType, pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkNameAcctId, pNode->acctId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkNameDbName, pNode->dbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkNameTableName, pNode->tname);
  }

  return code;
}

static int32_t jsonToName(const SJson* pJson, void* pObj) {
  SName* pNode = (SName*)pObj;

  int32_t code = tjsonGetUTinyIntValue(pJson, jkNameType, &pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkNameAcctId, &pNode->acctId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkNameDbName, pNode->dbname, sizeof(pNode->dbname));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkNameTableName, pNode->tname, sizeof(pNode->tname));
  }

  return code;
}

static const char* jkScanPhysiPlanScanCols = "ScanCols";
static const char* jkScanPhysiPlanScanPseudoCols = "ScanPseudoCols";
static const char* jkScanPhysiPlanTableId = "TableId";
static const char* jkScanPhysiPlanSTableId = "STableId";
static const char* jkScanPhysiPlanTableType = "TableType";
static const char* jkScanPhysiPlanTableName = "TableName";
static const char* jkScanPhysiPlanGroupOrderScan = "GroupOrderScan";
static const char* jkScanPhysiPlanVirtualStableScan = "VirtualStableScan";
static const char* jkScanPhysiPlanOutputTsPrecision = "OutputTsPrecision";
static const char* jkScanPhysiPlanUseTriggerTableList = "UseTriggerTableList";
static const char* jkScanPhysiPlanTagCond = "TagCond";
static const char* jkScanPhysiPlanTagIndexCond = "TagIndexCond";
static const char* jkScanPhysiPlanTagCondOnScans = "TagCondOnScans";

static int32_t physiScanNodeToJson(const void* pObj, SJson* pJson) {
  const SScanPhysiNode* pNode = (const SScanPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkScanPhysiPlanScanCols, pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkScanPhysiPlanScanPseudoCols, pNode->pScanPseudoCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanPhysiPlanTableId, pNode->uid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanPhysiPlanSTableId, pNode->suid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanPhysiPlanTableType, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkScanPhysiPlanTableName, nameToJson, &pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanPhysiPlanGroupOrderScan, pNode->groupOrderScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkScanPhysiPlanVirtualStableScan, pNode->virtualStableScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkScanPhysiPlanOutputTsPrecision, pNode->outputTsPrecision);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->useTriggerTableList) {
    code = tjsonAddBoolToObject(pJson, jkScanPhysiPlanUseTriggerTableList, pNode->useTriggerTableList);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tagCondOnScans) {
    code = tjsonAddBoolToObject(pJson, jkScanPhysiPlanTagCondOnScans, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tagCondOnScans && NULL != pNode->pTagCond) {
    code = tjsonAddObject(pJson, jkScanPhysiPlanTagCond, nodeToJson, pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tagCondOnScans && NULL != pNode->pTagIndexCond) {
    code = tjsonAddObject(pJson, jkScanPhysiPlanTagIndexCond, nodeToJson, pNode->pTagIndexCond);
  }

  return code;
}

static int32_t jsonToPhysiScanNode(const SJson* pJson, void* pObj) {
  SScanPhysiNode* pNode = (SScanPhysiNode*)pObj;
  pNode->outputTsPrecision = UINT8_MAX;  // default when absent (old/explain payloads)

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkScanPhysiPlanScanCols, &pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkScanPhysiPlanScanPseudoCols, &pNode->pScanPseudoCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkScanPhysiPlanTableId, &pNode->uid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkScanPhysiPlanSTableId, &pNode->suid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkScanPhysiPlanTableType, &pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkScanPhysiPlanTableName, jsonToName, &pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanPhysiPlanGroupOrderScan, &pNode->groupOrderScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkScanPhysiPlanVirtualStableScan, &pNode->virtualStableScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    // optional field; keep UINT8_MAX default when absent
    uint64_t outPrec = UINT8_MAX;
    if (tjsonGetUBigIntValue(pJson, jkScanPhysiPlanOutputTsPrecision, &outPrec) == TSDB_CODE_SUCCESS) {
      pNode->outputTsPrecision = (uint8_t)outPrec;
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkScanPhysiPlanUseTriggerTableList)) {
    code = tjsonGetBoolValue(pJson, jkScanPhysiPlanUseTriggerTableList, &pNode->useTriggerTableList);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkScanPhysiPlanTagCondOnScans)) {
    code = tjsonGetBoolValue(pJson, jkScanPhysiPlanTagCondOnScans, &pNode->tagCondOnScans);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkScanPhysiPlanTagCond)) {
    code = jsonToNodeObject(pJson, jkScanPhysiPlanTagCond, (SNode**)&pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkScanPhysiPlanTagIndexCond)) {
    code = jsonToNodeObject(pJson, jkScanPhysiPlanTagIndexCond, (SNode**)&pNode->pTagIndexCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pCol = NULL;
    FOREACH(pCol, pNode->pScanCols) {
      if (nodeType(pCol) == QUERY_NODE_COLUMN) {
        STargetNode* pTarget = NULL;
        code = nodesMakeNode(QUERY_NODE_TARGET, (SNode**)&pTarget);
        if (TSDB_CODE_SUCCESS != code) {
          nodesError("failed to create scan target node: %s", tstrerror(code));
          return code;
        }
        pTarget->dataBlockId = ((SColumnNode*)pCol)->dataBlockId;
        pTarget->slotId = ((SColumnNode*)pCol)->slotId;
        pTarget->pExpr = pCol;
        REPLACE_NODE(pTarget);
      }
    }
  }

  if (TSDB_CODE_SUCCESS == code &&
      (!isValidScanTargets(pNode->pScanCols, true) || !isValidScanTargets(pNode->pScanPseudoCols, false) ||
       (pNode->pTagCond && !isPhysiExpr(pNode->pTagCond)) ||
       (pNode->pTagIndexCond && !isPhysiExpr(pNode->pTagIndexCond)))) {
    nodesError("invalid scan column, pseudo-column, or tag condition node");
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  return code;
}

static const char* jkTagScanPhysiOnlyMetaCtbIdx = "OnlyMetaCtbIdx";

static int32_t physiTagScanNodeToJson(const void* pObj, SJson* pJson) {
  const STagScanPhysiNode* pNode = (const STagScanPhysiNode*)pObj;

  int32_t code = physiScanNodeToJson(pObj, pJson);

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTagScanPhysiOnlyMetaCtbIdx, pNode->onlyMetaCtbIdx);
  }
  return code;
}

static int32_t jsonToPhysiTagScanNode(const SJson* pJson, void* pObj) {
  STagScanPhysiNode* pNode = (STagScanPhysiNode*)pObj;

  int32_t code = jsonToPhysiScanNode(pJson, pObj);

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTagScanPhysiOnlyMetaCtbIdx, &pNode->onlyMetaCtbIdx);
  }
  return code;
}

static const char* jkLastRowScanPhysiPlanGroupTags = "GroupTags";
static const char* jkLastRowScanPhysiPlanGroupSort = "GroupSort";
static const char* jkLastRowScanPhysiPlanTargets = "Targets";
static const char* jkLastRowScanPhysiPlanFuncType = "FuncType";
static const char* jkLastRowScanPhysiPlanFuncTypes = "FuncTypes";
static const char* jkLastRowScanPhysiPlanIgnoreNull = "IgnoreNull";
static const char* jkLastRowScanPhysiPlanBatchMultiTableRead = "BatchMultiTableRead";
static const char* jkLastRowScanPhysiPlanTbCountType = "TbCountType";

static int32_t funcTypeToJson(const void* pObj, SJson* pJson) {
  const int32_t* pNode = (const int32_t*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkLastRowScanPhysiPlanFuncType, *pNode);
  return code;
}

static int32_t jsonToFuncType(const SJson* pJson, void* pObj) {
  int32_t* pNode = (int32_t*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkLastRowScanPhysiPlanFuncType, pNode);
  return code;
}

static int32_t physiLastRowScanNodeToJson(const void* pObj, SJson* pJson) {
  const SLastRowScanPhysiNode* pNode = (const SLastRowScanPhysiNode*)pObj;

  int32_t code = physiScanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkLastRowScanPhysiPlanGroupTags, pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkLastRowScanPhysiPlanGroupSort, pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkLastRowScanPhysiPlanTargets, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddTArray(pJson, jkLastRowScanPhysiPlanFuncTypes, funcTypeToJson, pNode->pFuncTypes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkLastRowScanPhysiPlanIgnoreNull, pNode->ignoreNull);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->batchMultiTableRead) {
    code = tjsonAddBoolToObject(pJson, jkLastRowScanPhysiPlanBatchMultiTableRead, pNode->batchMultiTableRead);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLastRowScanPhysiPlanTbCountType, pNode->tbCountType);
  }

  return code;
}

static int32_t jsonToPhysiLastRowScanNode(const SJson* pJson, void* pObj) {
  SLastRowScanPhysiNode* pNode = (SLastRowScanPhysiNode*)pObj;

  pNode->batchMultiTableRead = false;
  int32_t code = jsonToPhysiScanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkLastRowScanPhysiPlanGroupTags, &pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkLastRowScanPhysiPlanGroupSort, &pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkLastRowScanPhysiPlanTargets, &pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToTArray(pJson, jkLastRowScanPhysiPlanFuncTypes, jsonToFuncType, &pNode->pFuncTypes, sizeof(int32_t));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkLastRowScanPhysiPlanIgnoreNull, &pNode->ignoreNull);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkLastRowScanPhysiPlanBatchMultiTableRead) != NULL) {
    code = tjsonGetBoolValue(pJson, jkLastRowScanPhysiPlanBatchMultiTableRead, &pNode->batchMultiTableRead);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkLastRowScanPhysiPlanTbCountType, &pNode->tbCountType);
  }

  return code;
}

static const char* jkTableScanPhysiPlanScanCount = "ScanCount";
static const char* jkTableScanPhysiPlanReverseScanCount = "ReverseScanCount";
static const char* jkTableScanPhysiPlanStartKey = "StartKey";
static const char* jkTableScanPhysiPlanEndKey = "EndKey";
static const char* jkTableScanPhysiPlanExtStartKey = "ExtStartKey";
static const char* jkTableScanPhysiPlanExtEndKey = "ExtEndKey";
static const char* jkTableScanPhysiPlanInterpMode = "InterpMode";
static const char* jkTableScanPhysiPlanInterpFillMode = "InterpFillMode";
static const char* jkTableScanPhysiPlanTimeRangeExpr = "TimeRangeExpr";
static const char* jkTableScanPhysiPlanExtTimeRangeExpr = "ExtTimeRangeExpr";
static const char* jkTableScanPhysiPlanPrimCondExpr = "PrimCondExpr";
static const char* jkTableScanPhysiPlanRatio = "Ratio";
static const char* jkTableScanPhysiPlanDataRequired = "DataRequired";
static const char* jkTableScanPhysiPlanLastScanType = "LastScanType";
static const char* jkTableScanPhysiPlanIntervalLimit = "IntervalLimit";
static const char* jkTableScanPhysiPlanDynamicScanFuncs = "DynamicScanFuncs";
static const char* jkTableScanPhysiPlanInterval = "Interval";
static const char* jkTableScanPhysiPlanOffset = "Offset";
static const char* jkTableScanPhysiPlanSliding = "Sliding";
static const char* jkTableScanPhysiPlanIntervalUnit = "IntervalUnit";
static const char* jkTableScanPhysiPlanSlidingUnit = "SlidingUnit";
static const char* jkTableScanPhysiPlanTriggerType = "TriggerType";
static const char* jkTableScanPhysiPlanWatermark = "Watermark";
static const char* jkTableScanPhysiPlanIgnoreExpired = "IgnoreExpired";
static const char* jkTableScanPhysiPlanGroupTags = "GroupTags";
static const char* jkTableScanPhysiPlanGroupSort = "GroupSort";
static const char* jkTableScanPhysiPlanTags = "Tags";
static const char* jkTableScanPhysiPlanSubtable = "Subtable";
static const char* jkTableScanPhysiPlanAssignBlockUid = "AssignBlockUid";
static const char* jkTableScanPhysiPlanIgnoreUpdate = "IgnoreUpdate";
static const char* jkTableScanPhysiPlanFilesetDelimited = "FilesetDelimited";
static const char* jkTableScanPhysiPlanTemporalCarry = "TemporalCarry";
static const char* jkTableScanPhysiPlanTemporalWinExpand = "TemporalWinExpand";
static const char* jkTableScanPhysiPlanTemporalWinBeginOffset = "TemporalWinBeginOffset";
static const char* jkTableScanPhysiPlanTemporalWinEndOffset = "TemporalWinEndOffset";
static const char* jkTableScanPhysiPlanNeedCountEmptyTable = "NeedCountEmptyTable";
static const char* jkTableScanPhysiPlanParaTablesSort = "ParaTablesSort";
static const char* jkTableScanPhysiPlanSmallDataTsSort = "SmallDataTsSort";
static const char* jkTableScanPhysiPlanAlignCols = "AlignCols";
static const char* jkTableScanPhysiPlanFirstDayOfWeek = "FirstDayOfWeek";
static const char* jkTableScanPhysiPlanTimezoneName = "TimezoneName";
static const char* jkTableScanPhysiPlanFastInterval = "FastInterval";
static const char* jkTableScanPhysiPlanExInterval = "ExInterval";

static int32_t physiTableScanNodeToJson(const void* pObj, SJson* pJson) {
  const STableScanPhysiNode* pNode = (const STableScanPhysiNode*)pObj;

  STimeWindow legacyRange = nodesLegacyAlignScanRange(pNode);
  int32_t code = physiScanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanScanCount, pNode->scanSeq[0]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanReverseScanCount, pNode->scanSeq[1]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanStartKey, legacyRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanEndKey, legacyRange.ekey);
  }
  if (code == TSDB_CODE_SUCCESS && (pNode->alignSourceRange || pNode->alignSeedMode)) {
    code = tjsonAddIntegerToObject(pJson, "AlignRangeStart", pNode->scanRange.skey);
    if (code == TSDB_CODE_SUCCESS) {
      code = tjsonAddIntegerToObject(pJson, "AlignRangeEnd", pNode->scanRange.ekey);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pExtScanRange) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanExtStartKey, pNode->pExtScanRange->skey);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pExtScanRange) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanExtEndKey, pNode->pExtScanRange->ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanInterpMode,
                                   pNode->interpMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanInterpFillMode, pNode->interpFillMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTableScanPhysiPlanTimeRangeExpr, nodeToJson, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTableScanPhysiPlanExtTimeRangeExpr, nodeToJson, pNode->pExtTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTableScanPhysiPlanPrimCondExpr, nodeToJson, pNode->pPrimaryCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddDoubleToObject(pJson, jkTableScanPhysiPlanRatio, pNode->ratio);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanDataRequired, pNode->dataRequired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanLastScanType,
                                   pNode->lastScanType);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->alignSourceRange) {
    code = tjsonAddBoolToObject(pJson, "AlignSourceRange", true);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = alignSeedToJson(pJson, pNode->alignSeedMode, pNode->pAlignSeedPrevCols,
                           pNode->pAlignSeedNextCols);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->intervalLimit > 0) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanIntervalLimit,
                                   pNode->intervalLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableScanPhysiPlanDynamicScanFuncs, pNode->pDynamicScanFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanInterval, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanOffset, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanSliding, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanIntervalUnit, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanSlidingUnit, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->fastInterval) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanFastInterval, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->exInterval) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanExInterval, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanTriggerType, pNode->triggerType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanWatermark, pNode->watermark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanIgnoreExpired, pNode->igExpired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableScanPhysiPlanGroupTags, pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkEmptyGroupTags, pNode->pEmptyGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanGroupSort, pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableScanPhysiPlanTags, pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTableScanPhysiPlanSubtable, nodeToJson, pNode->pSubtable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanAssignBlockUid, pNode->assignBlockUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanIgnoreUpdate, pNode->igCheckUpdate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanFilesetDelimited, pNode->filesetDelimited);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanTemporalCarry, pNode->temporalCarry);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanTemporalWinExpand, pNode->temporalWinExpand);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanTemporalWinBeginOffset, pNode->temporalWinBeginOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanTemporalWinEndOffset, pNode->temporalWinEndOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanNeedCountEmptyTable, pNode->needCountEmptyTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanParaTablesSort, pNode->paraTablesSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTableScanPhysiPlanSmallDataTsSort, pNode->smallDataTsSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableScanPhysiPlanFirstDayOfWeek, pNode->firstDayOfWeek);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, jkTableScanPhysiPlanTimezoneName, pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableScanPhysiPlanAlignCols, pNode->pAlignCols);
  }
  return code;
}

static int32_t jsonToExtTimeWindow(const SJson* pJson, STimeWindow** pWin) {
  int64_t skey = 0;
  if (NULL == tjsonGetObjectItem(pJson, jkTableScanPhysiPlanExtStartKey)) {
    return TSDB_CODE_SUCCESS;
  }
  *pWin = taosMemoryMalloc(sizeof(**pWin));
  if (NULL == *pWin) {
    return terrno;
  }
  int32_t code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanExtStartKey, &(*pWin)->skey);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanExtEndKey, &(*pWin)->ekey);
  }
  return code;
}

static int32_t jsonToPhysiTableScanNode(const SJson* pJson, void* pObj) {
  STableScanPhysiNode* pNode = (STableScanPhysiNode*)pObj;

  int32_t code = jsonToPhysiScanNode(pJson, pObj);
  pNode->lastScanType = LAST_SCAN_NONE;
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkTableScanPhysiPlanScanCount, &pNode->scanSeq[0]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkTableScanPhysiPlanReverseScanCount, &pNode->scanSeq[1]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanStartKey, &pNode->scanRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanEndKey, &pNode->scanRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToExtTimeWindow(pJson, &pNode->pExtScanRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson,
                                   jkTableScanPhysiPlanInterpMode)) {
      code = tjsonGetTinyIntValue(pJson,
                                  jkTableScanPhysiPlanInterpMode,
                                  &pNode->interpMode);
    } else {
      pNode->interpMode = INTERP_MODE_LEGACY;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkTableScanPhysiPlanInterpFillMode, &pNode->interpFillMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTableScanPhysiPlanTimeRangeExpr, &pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTableScanPhysiPlanExtTimeRangeExpr, &pNode->pExtTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTableScanPhysiPlanPrimCondExpr, &pNode->pPrimaryCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetDoubleValue(pJson, jkTableScanPhysiPlanRatio, &pNode->ratio);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkTableScanPhysiPlanDataRequired, &pNode->dataRequired);
  }
  if (TSDB_CODE_SUCCESS == code &&
      tjsonGetObjectItem(pJson, jkTableScanPhysiPlanLastScanType) != NULL) {
    code = jsonGetLastScanType(pJson, jkTableScanPhysiPlanLastScanType,
                               &pNode->lastScanType);
  }
  if (code == TSDB_CODE_SUCCESS && tjsonGetObjectItem(pJson, "AlignSourceRange")) {
    code = tjsonGetBoolValue(pJson, "AlignSourceRange", &pNode->alignSourceRange);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = jsonToAlignSeed(pJson, &pNode->alignSeedMode, &pNode->pAlignSeedPrevCols,
                           &pNode->pAlignSeedNextCols);
  }
  pNode->intervalLimit = 0;
  if (TSDB_CODE_SUCCESS == code &&
      tjsonGetObjectItem(pJson, jkTableScanPhysiPlanIntervalLimit) != NULL) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanIntervalLimit,
                               &pNode->intervalLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableScanPhysiPlanDynamicScanFuncs, &pNode->pDynamicScanFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableScanPhysiPlanAlignCols, &pNode->pAlignCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanInterval, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanOffset, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanSliding, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkTableScanPhysiPlanIntervalUnit, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkTableScanPhysiPlanSlidingUnit, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->fastInterval = false;
    pNode->exInterval = false;
    if (tjsonGetObjectItem(pJson, jkTableScanPhysiPlanFastInterval) != NULL) {
      code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanFastInterval, &pNode->fastInterval);
    }
    if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkTableScanPhysiPlanExInterval) != NULL) {
      code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanExInterval, &pNode->exInterval);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkTableScanPhysiPlanTriggerType, &pNode->triggerType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanWatermark, &pNode->watermark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkTableScanPhysiPlanIgnoreExpired, &pNode->igExpired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableScanPhysiPlanGroupTags, &pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkEmptyGroupTags, &pNode->pEmptyGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanGroupSort, &pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableScanPhysiPlanTags, &pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTableScanPhysiPlanSubtable, &pNode->pSubtable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanAssignBlockUid, &pNode->assignBlockUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkTableScanPhysiPlanIgnoreUpdate, &pNode->igCheckUpdate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanFilesetDelimited, &pNode->filesetDelimited);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanTemporalCarry, &pNode->temporalCarry);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanTemporalWinExpand, &pNode->temporalWinExpand);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanTemporalWinBeginOffset, &pNode->temporalWinBeginOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkTableScanPhysiPlanTemporalWinEndOffset, &pNode->temporalWinEndOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanNeedCountEmptyTable, &pNode->needCountEmptyTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanParaTablesSort, &pNode->paraTablesSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTableScanPhysiPlanSmallDataTsSort, &pNode->smallDataTsSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
    if (tjsonGetObjectItem(pJson, jkTableScanPhysiPlanFirstDayOfWeek) != NULL) {
      code = tjsonGetTinyIntValue(pJson, jkTableScanPhysiPlanFirstDayOfWeek, &pNode->firstDayOfWeek);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkTableScanPhysiPlanTimezoneName) != NULL) {
      code = tjsonGetStringValue1(pJson, jkTableScanPhysiPlanTimezoneName,
                                  pNode->timezoneName, sizeof(pNode->timezoneName));
    }
    if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
      code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                            &pNode->timezone,
                                            &pNode->ownsTimezone);
    }
  }
  if (code == TSDB_CODE_SUCCESS && tjsonGetObjectItem(pJson, "AlignRangeStart")) {
    code = tjsonGetBigIntValue(pJson, "AlignRangeStart", &pNode->scanRange.skey);
    if (code == TSDB_CODE_SUCCESS) {
      code = tjsonGetBigIntValue(pJson, "AlignRangeEnd", &pNode->scanRange.ekey);
    }
  } else if (code == TSDB_CODE_SUCCESS && pNode->pAlignCols != NULL) {
    pNode->scanRange = TSWINDOW_INITIALIZER;
  }

  return code;
}
static const char* jkVirtualTableScanPhysiPlanAlignCols = "AlignCols";
static const char* jkVirtualTableScanPhysiPlanAlignTimezoneName = "AlignTimezoneName";
static const char* jkVirtualTableScanPhysiPlanGroupTags = "GroupTags";
static const char* jkVirtualTableScanPhysiPlanGroupSort = "GroupSort";
static const char* jkVirtualTableScanPhysiPlanscanAllCols = "scanAllCols";
static const char* jkVirtualTableScanPhysiPlanPrunedDataScan = "prunedDataScan";
static const char* jkVirtualTableScanPhysiPlanTargets = "Targets";
static const char* jkVirtualTableScanPhysiPlanTags = "Tags";
static const char* jkVirtualTableScanPhysiPlanSubtable = "Subtable";
static const char* jkVirtualTableScanPhysiPlanIgExpired = "IgExpired";
static const char* jkVirtualTableScanPhysiPlanIgCheckUpdate = "IgCheckUpdate";
static const char* jkVirtualTableScanPhysiPlanTagRefSources = "TagRefSources";
static const char* jkVirtualTableScanPhysiPlanLocalTags = "LocalTags";
static const char* jkVirtualTableScanPhysiPlanRefTagCols = "RefTagCols";
static const char* jkVirtualTableScanPhysiPlanTagFilterCond = "TagFilterCond";
static const char* jkVirtualTableScanPhysiPlanHasTagRef = "HasTagRef";
static const char* jkVirtualTableScanPhysiPlanHasLocalTag = "HasLocalTag";
static const char* jkTagRefSourcePhysiPlanSourceTableName = "SourceTableName";
static const char* jkTagRefSourcePhysiPlanSourceSuid = "SourceSuid";
static const char* jkTagRefSourcePhysiPlanSourceId = "SourceId";
static const char* jkTagRefSourcePhysiPlanRefCols = "RefCols";
static const char* jkTagRefSourcePhysiPlanVgroups = "Vgroups";
static const char* jkTagRefSourcePhysiPlanScanCols = "ScanCols";
static const char* jkTagRefSourcePhysiPlanUsedInFilter = "UsedInFilter";
static const char* jkTagRefSourcePhysiPlanUsedInProjection = "UsedInProjection";

static int32_t physiVirtualTableScanNodeToJson(const void* pObj, SJson* pJson) {
  const SVirtualScanPhysiNode* pNode = (const SVirtualScanPhysiNode*)pObj;

  int32_t code = physiScanNodeToJson(pObj, pJson);

  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanPhysiPlanAlignCols, pNode->pAlignCols);
  }

  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, jkVirtualTableScanPhysiPlanAlignTimezoneName, pNode->timezoneName);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanPhysiPlanGroupTags, pNode->pGroupTags);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanPhysiPlanGroupSort, pNode->groupSort);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanPhysiPlanscanAllCols, pNode->scanAllCols);
  }

  if (TSDB_CODE_SUCCESS == code && pNode->prunedDataScan) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanPhysiPlanPrunedDataScan, pNode->prunedDataScan);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanPhysiPlanTargets, pNode->pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanPhysiPlanTags, pNode->pTags);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkVirtualTableScanPhysiPlanSubtable, nodeToJson, pNode->pSubtable);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTableScanPhysiPlanIgExpired, pNode->igExpired);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTableScanPhysiPlanIgCheckUpdate, pNode->igCheckUpdate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanPhysiPlanTagRefSources, pNode->pTagRefSources);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanPhysiPlanLocalTags, pNode->pLocalTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtualTableScanPhysiPlanRefTagCols, pNode->pRefTagCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkVirtualTableScanPhysiPlanTagFilterCond, nodeToJson, pNode->pTagFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanPhysiPlanHasTagRef, pNode->hasTagRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableScanPhysiPlanHasLocalTag, pNode->hasLocalTag);
  }

  return code;
}

static int32_t jsonToPhysiVirtualTableScanNode(const SJson* pJson, void* pObj) {
  SVirtualScanPhysiNode* pNode = (SVirtualScanPhysiNode*)pObj;

  int32_t code = jsonToPhysiScanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanPhysiPlanAlignCols, &pNode->pAlignCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkVirtualTableScanPhysiPlanAlignTimezoneName) != NULL) {
      code = tjsonGetStringValue1(pJson, jkVirtualTableScanPhysiPlanAlignTimezoneName, pNode->timezoneName,
                                  sizeof(pNode->timezoneName));
    } else {
      pNode->timezoneName[0] = '\0';
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanPhysiPlanGroupTags, &pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanPhysiPlanGroupSort, &pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanPhysiPlanscanAllCols, &pNode->scanAllCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkVirtualTableScanPhysiPlanPrunedDataScan) != NULL) {
      code = tjsonGetBoolValue(pJson, jkVirtualTableScanPhysiPlanPrunedDataScan, &pNode->prunedDataScan);
    } else {
      // Plans serialized before this flag existed keep the full-layout behavior.
      pNode->prunedDataScan = false;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanPhysiPlanTargets, &pNode->pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanPhysiPlanTags, &pNode->pTags);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkVirtualTableScanPhysiPlanSubtable, &pNode->pSubtable);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkVirtualTableScanPhysiPlanIgExpired, &pNode->igExpired);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkVirtualTableScanPhysiPlanIgCheckUpdate, &pNode->igCheckUpdate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanPhysiPlanTagRefSources, &pNode->pTagRefSources);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanPhysiPlanLocalTags, &pNode->pLocalTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtualTableScanPhysiPlanRefTagCols, &pNode->pRefTagCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkVirtualTableScanPhysiPlanTagFilterCond, &pNode->pTagFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanPhysiPlanHasTagRef, &pNode->hasTagRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableScanPhysiPlanHasLocalTag, &pNode->hasLocalTag);
  }

  return code;
}

// ---------------------------------------------------------------------------
// SFederatedScanPhysiNode JSON encode/decode
// ---------------------------------------------------------------------------
// Forward declarations for dataTypeToJson/jsonToDataType (defined later).
static int32_t dataTypeToJson(const void* pObj, SJson* pJson);
static int32_t jsonToDataType(const SJson* pJson, void* pObj);

static int32_t extColTypeMappingToJson(const void* pObj, SJson* pJson) {
  const SExtColTypeMapping* pM = (const SExtColTypeMapping*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, "extTypeName", pM->extTypeName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "tdType", dataTypeToJson, &pM->tdType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "tsPrecision", pM->tsPrecision);
  }
  if (TSDB_CODE_SUCCESS == code && pM->colName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, "colName", pM->colName);
  }
  return code;
}

static int32_t jsonToExtColTypeMapping(const SJson* pJson, void* pObj) {
  SExtColTypeMapping* pM = (SExtColTypeMapping*)pObj;
  int32_t code = tjsonGetStringValue1(pJson, "extTypeName", pM->extTypeName, sizeof(pM->extTypeName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, "tdType", jsonToDataType, &pM->tdType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t tsPrecision = 0;
    code = tjsonGetIntValue(pJson, "tsPrecision", &tsPrecision);
    if (TSDB_CODE_SUCCESS == code) {
      pM->tsPrecision = (int8_t)tsPrecision;
    } else {
      pM->tsPrecision = 0;
      code = TSDB_CODE_SUCCESS;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "colName", pM->colName, sizeof(pM->colName));
  }
  return code;
}

static int32_t extTimestampTypeHintToJson(const void* pObj, SJson* pJson) {
  const SExtTimestampTypeHint* pHint = (const SExtTimestampTypeHint*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, "colName", pHint->colName);
  if (TSDB_CODE_SUCCESS == code && pHint->extTypeName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, "extTypeName", pHint->extTypeName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "tzClass", pHint->tzClass);
  }
  return code;
}

static int32_t jsonToExtTimestampTypeHint(const SJson* pJson, void* pObj) {
  SExtTimestampTypeHint* pHint = (SExtTimestampTypeHint*)pObj;
  int32_t code = tjsonGetStringValue1(pJson, "colName", pHint->colName, sizeof(pHint->colName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "extTypeName", pHint->extTypeName, sizeof(pHint->extTypeName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t tzClass = 0;
    code = tjsonGetIntValue(pJson, "tzClass", &tzClass);
    if (TSDB_CODE_SUCCESS == code) {
      pHint->tzClass = (int8_t)tzClass;
    }
  }
  return code;
}

static int32_t extColumnRenderHintToJson(const void* pObj, SJson* pJson) {
  const SExtColumnRenderHint* pHint = (const SExtColumnRenderHint*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, "colName", pHint->colName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "rewrite", pHint->rewrite);
  }
  return code;
}

static int32_t jsonToExtColumnRenderHint(const SJson* pJson, void* pObj) {
  SExtColumnRenderHint* pHint = (SExtColumnRenderHint*)pObj;
  int32_t code = tjsonGetStringValue1(pJson, "colName", pHint->colName, sizeof(pHint->colName));
  if (TSDB_CODE_SUCCESS == code) {
    int32_t rewrite = 0;
    code = tjsonGetIntValue(pJson, "rewrite", &rewrite);
    if (TSDB_CODE_SUCCESS == code) {
      pHint->rewrite = (int8_t)rewrite;
    }
  }
  return code;
}

static int32_t federatedScanPhysiNodeToJson(const void* pObj, SJson* pJson) {
  const SFederatedScanPhysiNode* pNode = (const SFederatedScanPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "ExtTable", nodeToJson, pNode->pExtTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, "ScanCols", pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "RemotePlan", nodeToJson, pNode->pRemotePlan);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pTimeRange != NULL) {
    code = tjsonAddObject(pJson, "TimeRange", nodeToJson, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "PushdownFlags", pNode->pushdownFlags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "SourceType", pNode->sourceType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcHost", pNode->srcHost);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "SrcPort", pNode->srcPort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcUser", pNode->srcUser);
  }
  if (TSDB_CODE_SUCCESS == code) {
    // Password is omitted from JSON/EXPLAIN output for security
    code = tjsonAddStringToObject(pJson, "SrcPassword", "******");
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcDatabase", pNode->srcDatabase);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcSchema", pNode->srcSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcOptions", pNode->srcOptions);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numColTypeMappings > 0 && pNode->pColTypeMappings) {
    code = tjsonAddArray(pJson, "ColTypeMappings", extColTypeMappingToJson,
                         pNode->pColTypeMappings, sizeof(SExtColTypeMapping),
                         pNode->numColTypeMappings);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numTimestampTypeHints > 0 && pNode->pTimestampTypeHints) {
    code = tjsonAddArray(pJson, "TimestampTypeHints", extTimestampTypeHintToJson,
                         pNode->pTimestampTypeHints, sizeof(SExtTimestampTypeHint),
                         pNode->numTimestampTypeHints);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numColumnRenderHints > 0 && pNode->pColumnRenderHints) {
    code = tjsonAddArray(pJson, "ColumnRenderHints", extColumnRenderHintToJson,
                         pNode->pColumnRenderHints, sizeof(SExtColumnRenderHint),
                         pNode->numColumnRenderHints);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "TwoPassMode", pNode->twoPassMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezone[0] != '\0') {
    code = tjsonAddStringToObject(pJson, "Timezone", pNode->timezone);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "MetaVersion", pNode->metaVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "UnderVTableScan", pNode->underVTableScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceKind", pNode->bindingKind);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "ReferenceAlias", pNode->referenceAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "ReferenceTime", pNode->timeColumn);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceUid", pNode->referenceUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceVersion", pNode->expectedRversion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "ReferenceFilter", nodeToJson, pNode->pReferenceFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ReferenceVgroup", pNode->referenceVgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "ReferenceEndpoints", epSetToJson, &pNode->referenceEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "ReferenceDatabase", pNode->referenceDbFName);
  }
  return code;
}

static int32_t jsonToFederatedScanPhysiNode(const SJson* pJson, void* pObj) {
  SFederatedScanPhysiNode* pNode = (SFederatedScanPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "ExtTable", &pNode->pExtTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, "ScanCols", &pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "RemotePlan", &pNode->pRemotePlan);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, "TimeRange") != NULL) {
    code = jsonToNodeObject(pJson, "TimeRange", &pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    uint32_t flags = 0;
    code = tjsonGetUIntValue(pJson, "PushdownFlags", &flags);
    pNode->pushdownFlags = flags;
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t srcType = 0;
    code = tjsonGetIntValue(pJson, "SourceType", &srcType);
    pNode->sourceType = (int8_t)srcType;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcHost", pNode->srcHost, sizeof(pNode->srcHost));
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetIntValue(pJson, "SrcPort", &pNode->srcPort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcUser", pNode->srcUser, sizeof(pNode->srcUser));
  }
  // SrcPassword: not stored in JSON for security (******); leave srcPassword zeroed
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcDatabase", pNode->srcDatabase, sizeof(pNode->srcDatabase));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcSchema", pNode->srcSchema, sizeof(pNode->srcSchema));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcOptions", pNode->srcOptions, sizeof(pNode->srcOptions));
  }
  if (TSDB_CODE_SUCCESS == code) {
    const SJson* pArr = tjsonGetObjectItem(pJson, "ColTypeMappings");
    int32_t      n    = (pArr ? tjsonGetArraySize(pArr) : 0);
    if (n > 0) {
      pNode->pColTypeMappings =
          (SExtColTypeMapping*)taosMemoryCalloc(n, sizeof(SExtColTypeMapping));
      if (!pNode->pColTypeMappings) {
        code = terrno;
      } else {
        code = tjsonToArray(pJson, "ColTypeMappings", jsonToExtColTypeMapping,
                            pNode->pColTypeMappings, sizeof(SExtColTypeMapping));
        if (TSDB_CODE_SUCCESS == code) {
          pNode->numColTypeMappings = n;
        }
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    const SJson* pArr = tjsonGetObjectItem(pJson, "TimestampTypeHints");
    int32_t      n    = (pArr ? tjsonGetArraySize(pArr) : 0);
    if (n > 0) {
      pNode->pTimestampTypeHints =
          (SExtTimestampTypeHint*)taosMemoryCalloc(n, sizeof(SExtTimestampTypeHint));
      if (!pNode->pTimestampTypeHints) {
        code = terrno;
      } else {
        code = tjsonToArray(pJson, "TimestampTypeHints", jsonToExtTimestampTypeHint,
                            pNode->pTimestampTypeHints, sizeof(SExtTimestampTypeHint));
        if (TSDB_CODE_SUCCESS == code) {
          pNode->numTimestampTypeHints = n;
        }
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    const SJson* pArr = tjsonGetObjectItem(pJson, "ColumnRenderHints");
    int32_t      n    = (pArr ? tjsonGetArraySize(pArr) : 0);
    if (n > 0) {
      pNode->pColumnRenderHints =
          (SExtColumnRenderHint*)taosMemoryCalloc(n, sizeof(SExtColumnRenderHint));
      if (!pNode->pColumnRenderHints) {
        code = terrno;
      } else {
        code = tjsonToArray(pJson, "ColumnRenderHints", jsonToExtColumnRenderHint,
                            pNode->pColumnRenderHints, sizeof(SExtColumnRenderHint));
        if (TSDB_CODE_SUCCESS == code) {
          pNode->numColumnRenderHints = n;
        }
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    // TwoPassMode: optional field (absent in older plans = false)
    code = tjsonGetBoolValue(pJson, "TwoPassMode", &pNode->twoPassMode);
    if (TSDB_CODE_SUCCESS != code) {
      pNode->twoPassMode = false;
      code = TSDB_CODE_SUCCESS;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "Timezone", pNode->timezone, sizeof(pNode->timezone));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, "MetaVersion", &pNode->metaVersion);
    if (TSDB_CODE_SUCCESS != code) {
      pNode->metaVersion = 0;
      code = TSDB_CODE_SUCCESS;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    // UnderVTableScan: optional field (absent in older plans = false)
    code = tjsonGetBoolValue(pJson, "UnderVTableScan", &pNode->underVTableScan);
    if (TSDB_CODE_SUCCESS != code) {
      pNode->underVTableScan = false;
      code = TSDB_CODE_SUCCESS;
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceKind")) {
    code = tjsonGetTinyIntValue(pJson, "ReferenceKind", &pNode->bindingKind);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceAlias")) {
    code = tjsonGetStringValue1(pJson, "ReferenceAlias", pNode->referenceAlias, sizeof(pNode->referenceAlias));
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceTime")) {
    code = tjsonGetStringValue1(pJson, "ReferenceTime", pNode->timeColumn, sizeof(pNode->timeColumn));
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceUid")) {
    code = tjsonGetUBigIntValue(pJson, "ReferenceUid", &pNode->referenceUid);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceVersion")) {
    code = tjsonGetIntValue(pJson, "ReferenceVersion", &pNode->expectedRversion);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceFilter")) {
    code = jsonToNodeObject(pJson, "ReferenceFilter", &pNode->pReferenceFilter);
  }
  taosPrintLog("FQ-DIAG-DECODE ", DEBUG_ERROR, 255,
               "jsonToFederatedScanPhysiNode: decoded twoPassMode=%d code=%d",
               (int)pNode->twoPassMode, code);
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceVgroup")) {
    code = tjsonGetIntValue(pJson, "ReferenceVgroup", &pNode->referenceVgId);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceEndpoints")) {
    code = tjsonToObject(pJson, "ReferenceEndpoints", jsonToEpSet, &pNode->referenceEpSet);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "ReferenceDatabase")) {
    code = tjsonGetStringValue1(pJson, "ReferenceDatabase", pNode->referenceDbFName, sizeof(pNode->referenceDbFName));
  }
  return code;
}

// ---------------------------------------------------------------------------
// SExtTableNode JSON encode/decode
// ---------------------------------------------------------------------------
static int32_t extTableNodeToJson(const void* pObj, SJson* pJson) {
  const SExtTableNode* pNode = (const SExtTableNode*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, "DbName", pNode->table.dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "TableName", pNode->table.tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SourceName", pNode->sourceName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SchemaName", pNode->schemaName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "SourceType", pNode->sourceType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcHost", pNode->srcHost);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "SrcPort", pNode->srcPort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcUser", pNode->srcUser);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcPassword", "******");
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcDatabase", pNode->srcDatabase);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcSchema", pNode->srcSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "SrcOptions", pNode->srcOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "RemoteTableName", pNode->remoteTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "SrcNameFromPath", pNode->srcNameFromPath);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "NsFromPathOnly", pNode->nsFromPathOnly);
  }
  // pExtMeta is not serialized (runtime only)
  if (TSDB_CODE_SUCCESS == code && pNode->pSeriesCondition != NULL) {
    code = tjsonAddObject(pJson, "SeriesCondition", nodeToJson, pNode->pSeriesCondition);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->pInfluxSchema != NULL) {
    code = nodeListToJson(pJson, "InfluxSchema", pNode->pInfluxSchema);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->influxRp[0] != '\0') {
    code = tjsonAddStringToObject(pJson, "InfluxRp", pNode->influxRp);
  }
  return code;
}

static int32_t jsonToExtTableNode(const SJson* pJson, void* pObj) {
  SExtTableNode* pNode = (SExtTableNode*)pObj;
  pNode->pExtMeta = NULL;

  int32_t code = tjsonGetStringValue1(pJson, "DbName", pNode->table.dbName, sizeof(pNode->table.dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "TableName", pNode->table.tableName, sizeof(pNode->table.tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SourceName", pNode->sourceName, sizeof(pNode->sourceName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SchemaName", pNode->schemaName, sizeof(pNode->schemaName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t srcType = 0;
    code = tjsonGetIntValue(pJson, "SourceType", &srcType);
    if (TSDB_CODE_SUCCESS == code) {
      pNode->sourceType = (int8_t)srcType;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcHost", pNode->srcHost, sizeof(pNode->srcHost));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, "SrcPort", &pNode->srcPort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcUser", pNode->srcUser, sizeof(pNode->srcUser));
  }
  // SrcPassword: not restored from JSON for security
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcDatabase", pNode->srcDatabase, sizeof(pNode->srcDatabase));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcSchema", pNode->srcSchema, sizeof(pNode->srcSchema));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "SrcOptions", pNode->srcOptions, sizeof(pNode->srcOptions));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "RemoteTableName", pNode->remoteTableName, sizeof(pNode->remoteTableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, "SrcNameFromPath", &pNode->srcNameFromPath);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, "NsFromPathOnly", &pNode->nsFromPathOnly);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "SeriesCondition", &pNode->pSeriesCondition);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, "InfluxSchema", &pNode->pInfluxSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "InfluxRp", pNode->influxRp, sizeof(pNode->influxRp));
  }
  return code;
}

// ---------------------------------------------------------------------------
// DDL statement JSON serialization (debug / EXPLAIN)
// ---------------------------------------------------------------------------
static int32_t createExtSourceStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateExtSourceStmt* pNode = (const SCreateExtSourceStmt*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, "SourceName", pNode->sourceName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "SourceType", pNode->sourceType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "Host", pNode->host);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "Port", pNode->port);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "User", pNode->user);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "Database", pNode->database);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "IfNotExists", pNode->ignoreExists);
  }
  return code;
}

static int32_t alterExtSourceStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterExtSourceStmt* pNode = (const SAlterExtSourceStmt*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, "SourceName", pNode->sourceName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "CapAction", pNode->capAction);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "CapKind", pNode->capKind);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "CapValue", pNode->capValue);
  }
  return code;
}

static int32_t dropExtSourceStmtToJson(const void* pObj, SJson* pJson) {
  const SDropExtSourceStmt* pNode = (const SDropExtSourceStmt*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, "SourceName", pNode->sourceName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "IfExists", pNode->ignoreNotExists);
  }
  return code;
}

static int32_t refreshExtSourceStmtToJson(const void* pObj, SJson* pJson) {
  const SRefreshExtSourceStmt* pNode = (const SRefreshExtSourceStmt*)pObj;
  return tjsonAddStringToObject(pJson, "SourceName", pNode->sourceName);
}

static int32_t showExtSourceCapabilityStmtToJson(const void* pObj, SJson* pJson) {
  const SShowExtSourceCapabilityStmt* pNode = (const SShowExtSourceCapabilityStmt*)pObj;
  return tjsonAddStringToObject(pJson, "SourceName", pNode->sourceName);
}
static const char* jkSysTableScanPhysiPlanMnodeEpSet = "MnodeEpSet";
static const char* jkSysTableScanPhysiPlanShowRewrite = "ShowRewrite";
static const char* jkSysTableScanPhysiPlanXnodeDsnOutputMode = "XnodeDsnOutputMode";
static const char* jkSysTableScanPhysiPlanAccountId = "AccountId";
static const char* jkSysTableScanPhysiPlanSysInfo = "SysInfo";
static const char* jkSysTableScanPhysiPlanPrivInfo = "PrivInfo";
static const char* jkSysTableScanPhysiPlanCharsetName = "CharsetName";
static const char* jkSysTableScanPhysiPlanTxnStbSchemasLen = "TxnStbSchemasLen";
static const char* jkSysTableScanPhysiPlanTxnStbSchemas = "TxnStbSchemas";

static int32_t physiSysTableScanNodeToJson(const void* pObj, SJson* pJson) {
  const SSystemTableScanPhysiNode* pNode = (const SSystemTableScanPhysiNode*)pObj;

  int32_t code = physiScanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSysTableScanPhysiPlanMnodeEpSet, epSetToJson, &pNode->mgmtEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSysTableScanPhysiPlanShowRewrite, pNode->showRewrite);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSysTableScanPhysiPlanXnodeDsnOutputMode, pNode->xnodeDsnOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSysTableScanPhysiPlanAccountId, pNode->accountId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSysTableScanPhysiPlanSysInfo, pNode->sysInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSysTableScanPhysiPlanPrivInfo, pNode->privInfo);
  }
  // Unconditional (empty string = server default charset).
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkSysTableScanPhysiPlanCharsetName,
                                  pNode->charsetName);
  }
  // Batch meta txn only (see SSystemTableScanPhysiNode.pTxnStbSchemas); omitted otherwise. Hex-encoded.
  if (TSDB_CODE_SUCCESS == code && pNode->pTxnStbSchemas != NULL && pNode->txnStbSchemasLen > 0) {
    code = tjsonAddIntegerToObject(pJson, jkSysTableScanPhysiPlanTxnStbSchemasLen, pNode->txnStbSchemasLen);
    if (TSDB_CODE_SUCCESS == code) {
      int64_t hexLen = (int64_t)pNode->txnStbSchemasLen * 2 + 1;
      char*   pHex = taosMemoryCalloc(hexLen, 1);
      if (NULL == pHex) return terrno;
      code = taosHexEncode((const unsigned char*)pNode->pTxnStbSchemas, pHex, pNode->txnStbSchemasLen, hexLen);
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddStringToObject(pJson, jkSysTableScanPhysiPlanTxnStbSchemas, pHex);
      }
      taosMemoryFree(pHex);
    }
  }

  return code;
}

static int32_t jsonToPhysiSysTableScanNode(const SJson* pJson, void* pObj) {
  SSystemTableScanPhysiNode* pNode = (SSystemTableScanPhysiNode*)pObj;

  int32_t code = jsonToPhysiScanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkSysTableScanPhysiPlanMnodeEpSet, jsonToEpSet, &pNode->mgmtEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSysTableScanPhysiPlanShowRewrite, &pNode->showRewrite);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkSysTableScanPhysiPlanXnodeDsnOutputMode, &pNode->xnodeDsnOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkSysTableScanPhysiPlanAccountId, pNode->accountId, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSysTableScanPhysiPlanSysInfo, &pNode->sysInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUSmallIntValue(pJson, jkSysTableScanPhysiPlanPrivInfo, &pNode->privInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkSysTableScanPhysiPlanCharsetName,
                                pNode->charsetName,
                                sizeof(pNode->charsetName));
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSysTableScanPhysiPlanTxnStbSchemasLen)) {
    // The plan arrives over the network: trust neither the declared length nor the hex string.
    taosMemoryFreeClear(pNode->pTxnStbSchemas);
    pNode->txnStbSchemasLen = 0;
    int32_t declared = 0;
    tjsonGetNumberValue(pJson, jkSysTableScanPhysiPlanTxnStbSchemasLen, declared, code);
    if (TSDB_CODE_SUCCESS == code && declared < 0) code = TSDB_CODE_INVALID_MSG;
    if (TSDB_CODE_SUCCESS == code && declared > TXN_STB_SCHEMAS_MAX_LEN) code = TSDB_CODE_INVALID_MSG;
    if (TSDB_CODE_SUCCESS == code && declared > 0) {
      const char* pStr = cJSON_GetStringValue(tjsonGetObjectItem(pJson, jkSysTableScanPhysiPlanTxnStbSchemas));
      // Hex is two characters per byte. taosHexDecode trusts the length it is given and never looks for the
      // terminator, so a shorter string would be read past its end: reject it here. (declared is capped above,
      // so declared * 2 cannot overflow.)
      if (NULL == pStr || strlen(pStr) != (size_t)declared * 2) {
        code = TSDB_CODE_INVALID_MSG;
      } else {
        pNode->pTxnStbSchemas = taosMemoryCalloc((size_t)declared, 1);
        if (NULL == pNode->pTxnStbSchemas) return terrno;
        code = taosHexDecode(pStr, pNode->pTxnStbSchemas, declared);
        if (TSDB_CODE_SUCCESS == code) {
          pNode->txnStbSchemasLen = declared;
        } else {
          taosMemoryFreeClear(pNode->pTxnStbSchemas);
        }
      }
    }
  }

  return code;
}

static int32_t physiTagRefSourceNodeToJson(const void* pObj, SJson* pJson) {
  const STagRefSourcePhysiNode* pNode = (const STagRefSourcePhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTagRefSourcePhysiPlanSourceTableName, nameToJson, &pNode->sourceTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTagRefSourcePhysiPlanSourceSuid, pNode->sourceSuid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTagRefSourcePhysiPlanSourceId, pNode->sourceId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTagRefSourcePhysiPlanRefCols, pNode->pRefCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTagRefSourcePhysiPlanVgroups, vgroupsInfoToJson, pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTagRefSourcePhysiPlanScanCols, pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTagRefSourcePhysiPlanUsedInFilter, pNode->isUsedInFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTagRefSourcePhysiPlanUsedInProjection, pNode->isUsedInProjection);
  }
  return code;
}

static int32_t jsonToPhysiTagRefSourceNode(const SJson* pJson, void* pObj) {
  STagRefSourcePhysiNode* pNode = (STagRefSourcePhysiNode*)pObj;
  int32_t                 objSize = 0;
  int32_t                 code = jsonToPhysicPlanNode(pJson, pObj);

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkTagRefSourcePhysiPlanSourceTableName, jsonToName, &pNode->sourceTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkTagRefSourcePhysiPlanSourceSuid, &pNode->sourceSuid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkTagRefSourcePhysiPlanSourceId, &pNode->sourceId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTagRefSourcePhysiPlanRefCols, &pNode->pRefCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToVgroupsInfoObject(pJson, jkTagRefSourcePhysiPlanVgroups, (void**)&pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTagRefSourcePhysiPlanScanCols, &pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTagRefSourcePhysiPlanUsedInFilter, &pNode->isUsedInFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTagRefSourcePhysiPlanUsedInProjection, &pNode->isUsedInProjection);
  }
  return code;
}

static const char* jkProjectPhysiPlanProjections = "Projections";
static const char* jkProjectPhysiPlanMergeDataBlock = "MergeDataBlock";
static const char* jkProjectPhysiPlanIgnoreGroupId = "IgnoreGroupId";
static const char* jkProjectPhysiPlanInputIgnoreGroup = "InputIgnoreGroup";
static const char* jkProjectPhysiPlanTimeAlignProject = "TimeAlignProject";
static const char* jkProjectPhysiPlanTimeAlignOutputOrder = "TimeAlignOutputOrder";

static int32_t physiProjectNodeToJson(const void* pObj, SJson* pJson) {
  const SProjectPhysiNode* pNode = (const SProjectPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkProjectPhysiPlanProjections, pNode->pProjections);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkProjectPhysiPlanMergeDataBlock, pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkProjectPhysiPlanIgnoreGroupId, pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkProjectPhysiPlanInputIgnoreGroup, pNode->inputIgnoreGroup);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeAlignProject) {
    code = tjsonAddBoolToObject(pJson, jkProjectPhysiPlanTimeAlignProject, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeAlignOutputOrder) {
    code = tjsonAddBoolToObject(pJson, jkProjectPhysiPlanTimeAlignOutputOrder, true);
  }
  return code;
}

static int32_t jsonToPhysiProjectNode(const SJson* pJson, void* pObj) {
  SProjectPhysiNode* pNode = (SProjectPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkProjectPhysiPlanProjections, &pNode->pProjections);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkProjectPhysiPlanMergeDataBlock, &pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkProjectPhysiPlanIgnoreGroupId, &pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkProjectPhysiPlanInputIgnoreGroup, &pNode->inputIgnoreGroup);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkProjectPhysiPlanTimeAlignProject) != NULL) {
    code = tjsonGetBoolValue(pJson, jkProjectPhysiPlanTimeAlignProject, &pNode->timeAlignProject);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkProjectPhysiPlanTimeAlignOutputOrder) != NULL) {
    code = tjsonGetBoolValue(pJson, jkProjectPhysiPlanTimeAlignOutputOrder, &pNode->timeAlignOutputOrder);
  }
  return code;
}

static const char* jkJoinPhysiPlanJoinType = "JoinType";
static const char* jkJoinPhysiPlanSubType = "SubType";
static const char* jkJoinPhysiPlanWinOffset = "WindowOffset";
static const char* jkJoinPhysiPlanJoinLimit = "JoinLimit";
static const char* jkJoinPhysiPlanAsofOp = "AsofOp";
static const char* jkJoinPhysiPlanLeftPrimExpr = "LeftPrimExpr";
static const char* jkJoinPhysiPlanRightPrimExpr = "RightPrimExpr";
static const char* jkJoinPhysiPlanLeftPrimSlotId = "LeftPrimSlotId";
static const char* jkJoinPhysiPlanRightPrimSlotId = "RightPrimSlotId";
static const char* jkJoinPhysiPlanLeftEqCols = "LeftEqCols";
static const char* jkJoinPhysiPlanRightEqCols = "RightEqCols";
static const char* jkJoinPhysiPlanInputTsOrder = "InputTsOrder";
static const char* jkJoinPhysiPlanOnLeftCols = "OnLeftColumns";
static const char* jkJoinPhysiPlanOnRightCols = "OnRightColumns";
static const char* jkJoinPhysiPlanPrimKeyCondition = "PrimKeyCondition";
static const char* jkJoinPhysiPlanOnConditions = "OnConditions";
static const char* jkJoinPhysiPlanTargets = "Targets";
static const char* jkJoinPhysiPlanColOnConditions = "ColumnOnConditions";
static const char* jkJoinPhysiPlanLeftInputRowNum = "LeftInputRowNum";
static const char* jkJoinPhysiPlanRightInputRowNum = "RightInputRowNum";
static const char* jkJoinPhysiPlanLeftInputRowSize = "LeftInputRowSize";
static const char* jkJoinPhysiPlanRightInputRowSize = "RightInputRowSize";
static const char* jkJoinPhysiPlanSeqWinGroup = "SeqWinGroup";
static const char* jkJoinPhysiPlanGroupJoin = "GroupJoin";
static const char* jkJoinPhysiPlanLeftOnCond = "LeftOnCond";
static const char* jkJoinPhysiPlanRightOnCond = "RightOnCond";
static const char* jkJoinPhysiPlanTimeRangeSKey = "TimeRangeSKey";
static const char* jkJoinPhysiPlanTimeRangeEKey = "TimeRangeEKey";
static const char* jkJoinPhysiPlanTimeRangeTarget = "TimeRangeTarget";
static const char* jkJoinPhysiPlanCountOnly = "CountOnly";
static const char* jkJoinPhysiPlanCountSlotId = "CountSlotId";
static const char* jkJoinPhysiPlanCountTsSet = "CountTsSet";
static const char* jkJoinPhysiPlanCountTsCounted = "CountTsCounted";

static int32_t physiMergeJoinNodeToJson(const void* pObj, SJson* pJson) {
  const SSortMergeJoinPhysiNode* pNode = (const SSortMergeJoinPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanJoinType, pNode->joinType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanSubType, pNode->subType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanWinOffset, nodeToJson, pNode->pWindowOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanJoinLimit, nodeToJson, pNode->pJLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanAsofOp, pNode->asofOpType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanLeftPrimExpr, nodeToJson, pNode->leftPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanRightPrimExpr, nodeToJson, pNode->rightPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanLeftPrimSlotId, pNode->leftPrimSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanRightPrimSlotId, pNode->rightPrimSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkJoinPhysiPlanLeftEqCols, pNode->pEqLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkJoinPhysiPlanRightEqCols, pNode->pEqRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanOnConditions, nodeToJson, pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkJoinPhysiPlanTargets, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanColOnConditions, nodeToJson, pNode->pColOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanLeftInputRowNum, pNode->inputStat[0].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanLeftInputRowSize, pNode->inputStat[0].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanRightInputRowNum, pNode->inputStat[1].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanRightInputRowSize, pNode->inputStat[1].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinPhysiPlanSeqWinGroup, pNode->seqWinGroup);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinPhysiPlanGroupJoin, pNode->grpJoin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinPhysiPlanCountOnly, pNode->countOnly);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanCountSlotId, pNode->countSlotId);
  }

  return code;
}

static int32_t jsonToPhysiMergeJoinNode(const SJson* pJson, void* pObj) {
  SSortMergeJoinPhysiNode* pNode = (SSortMergeJoinPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanJoinType, pNode->joinType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanSubType, pNode->subType, code);
  }
  if (TSDB_CODE_SUCCESS == code && !nodesIsValidPhysiJoin(nodeType(pNode), pNode->joinType, pNode->subType)) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanWinOffset, &pNode->pWindowOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanJoinLimit, &pNode->pJLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanAsofOp, pNode->asofOpType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanLeftPrimExpr, &pNode->leftPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanRightPrimExpr, &pNode->rightPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanLeftPrimSlotId, pNode->leftPrimSlotId, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanRightPrimSlotId, pNode->rightPrimSlotId, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkJoinPhysiPlanLeftEqCols, &pNode->pEqLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkJoinPhysiPlanRightEqCols, &pNode->pEqRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanOnConditions, &pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkJoinPhysiPlanTargets, &pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanColOnConditions, &pNode->pColOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanLeftInputRowNum, pNode->inputStat[0].inputRowNum, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanLeftInputRowSize, pNode->inputStat[0].inputRowSize, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanRightInputRowNum, pNode->inputStat[1].inputRowNum, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanRightInputRowSize, pNode->inputStat[1].inputRowSize, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkJoinPhysiPlanSeqWinGroup, &pNode->seqWinGroup);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkJoinPhysiPlanGroupJoin, &pNode->grpJoin);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinPhysiPlanCountOnly)) {
    code = tjsonGetBoolValue(pJson, jkJoinPhysiPlanCountOnly, &pNode->countOnly);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinPhysiPlanCountSlotId)) {
    int64_t countSlotId = 0;
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanCountSlotId, countSlotId, code);
    pNode->countSlotId = (int16_t)countSlotId;
  }

  return code;
}

static int32_t physiHashJoinNodeToJson(const void* pObj, SJson* pJson) {
  const SHashJoinPhysiNode* pNode = (const SHashJoinPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanJoinType, pNode->joinType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanSubType, pNode->subType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkJoinPhysiPlanOnLeftCols, pNode->pOnLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkJoinPhysiPlanOnRightCols, pNode->pOnRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanLeftPrimExpr, nodeToJson, pNode->leftPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanRightPrimExpr, nodeToJson, pNode->rightPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanLeftPrimSlotId, pNode->leftPrimSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanRightPrimSlotId, pNode->rightPrimSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanOnConditions, nodeToJson, pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkJoinPhysiPlanTargets, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanLeftInputRowNum, pNode->inputStat[0].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanLeftInputRowSize, pNode->inputStat[0].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanRightInputRowNum, pNode->inputStat[1].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanRightInputRowSize, pNode->inputStat[1].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanLeftOnCond, nodeToJson, pNode->pLeftOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinPhysiPlanRightOnCond, nodeToJson, pNode->pRightOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanTimeRangeTarget, pNode->timeRangeTarget);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanTimeRangeSKey, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanTimeRangeEKey, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkMultiGroupJoin, pNode->multiGroupJoin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinPhysiPlanCountOnly, pNode->countOnly);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinPhysiPlanCountSlotId, pNode->countSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinPhysiPlanCountTsSet, pNode->countOnlyTsSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinPhysiPlanCountTsCounted, pNode->countOnlyTsCounted);
  }

  return code;
}

static int32_t jsonToPhysiHashJoinNode(const SJson* pJson, void* pObj) {
  SHashJoinPhysiNode* pNode = (SHashJoinPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanJoinType, pNode->joinType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanSubType, pNode->subType, code);
  }
  if (TSDB_CODE_SUCCESS == code && !nodesIsValidPhysiJoin(nodeType(pNode), pNode->joinType, pNode->subType)) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkJoinPhysiPlanOnLeftCols, &pNode->pOnLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkJoinPhysiPlanOnRightCols, &pNode->pOnRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanLeftPrimExpr, &pNode->leftPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanRightPrimExpr, &pNode->rightPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanLeftPrimSlotId, pNode->leftPrimSlotId, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanRightPrimSlotId, pNode->rightPrimSlotId, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanOnConditions, &pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkJoinPhysiPlanTargets, &pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanLeftInputRowNum, pNode->inputStat[0].inputRowNum, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanLeftInputRowSize, pNode->inputStat[0].inputRowSize, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanRightInputRowNum, pNode->inputStat[1].inputRowNum, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanRightInputRowSize, pNode->inputStat[1].inputRowSize, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanLeftOnCond, &pNode->pLeftOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinPhysiPlanRightOnCond, &pNode->pRightOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanTimeRangeTarget, pNode->timeRangeTarget, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkJoinPhysiPlanTimeRangeSKey, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkJoinPhysiPlanTimeRangeEKey, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkMultiGroupJoin, &pNode->multiGroupJoin);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinPhysiPlanCountOnly)) {
    code = tjsonGetBoolValue(pJson, jkJoinPhysiPlanCountOnly, &pNode->countOnly);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinPhysiPlanCountSlotId)) {
    int64_t countSlotId = 0;
    tjsonGetNumberValue(pJson, jkJoinPhysiPlanCountSlotId, countSlotId, code);
    pNode->countSlotId = (int16_t)countSlotId;
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinPhysiPlanCountTsSet)) {
    code = tjsonGetBoolValue(pJson, jkJoinPhysiPlanCountTsSet, &pNode->countOnlyTsSet);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinPhysiPlanCountTsCounted)) {
    code = tjsonGetBoolValue(pJson, jkJoinPhysiPlanCountTsCounted, &pNode->countOnlyTsCounted);
  }

  return code;
}

static const char* jkAggPhysiPlanExprs = "Exprs";
static const char* jkAggPhysiPlanGroupKeys = "GroupKeys";
static const char* jkAggPhysiPlanAggFuncs = "AggFuncs";
static const char* jkAggPhysiPlanMergeDataBlock = "MergeDataBlock";
static const char* jkAggPhysiPlanGroupKeyOptimized = "GroupKeyOptimized";
static const char* jkAggPhysiPlanHasCountLikeFunc = "HasCountFunc";
static const char* jkAggPhysiPlanPartialAgg = "PartialAgg";

static int32_t physiAggNodeToJson(const void* pObj, SJson* pJson) {
  const SAggPhysiNode* pNode = (const SAggPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAggPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAggPhysiPlanGroupKeys, pNode->pGroupKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAggPhysiPlanAggFuncs, pNode->pAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkAggPhysiPlanMergeDataBlock, pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkAggPhysiPlanGroupKeyOptimized, pNode->groupKeyOptimized);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkAggPhysiPlanHasCountLikeFunc, pNode->hasCountLikeFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkAggPhysiPlanPartialAgg, pNode->partialAgg);
  }

  return code;
}

static int32_t jsonToPhysiAggNode(const SJson* pJson, void* pObj) {
  SAggPhysiNode* pNode = (SAggPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAggPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAggPhysiPlanGroupKeys, &pNode->pGroupKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAggPhysiPlanAggFuncs, &pNode->pAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkAggPhysiPlanMergeDataBlock, &pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkAggPhysiPlanGroupKeyOptimized, &pNode->groupKeyOptimized);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkAggPhysiPlanHasCountLikeFunc, &pNode->hasCountLikeFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkAggPhysiPlanPartialAgg, &pNode->partialAgg);
  }

  return code;
}

static const char* jkExchangePhysiPlanSrcStartGroupId = "SrcStartGroupId";
static const char* jkExchangePhysiPlanSrcEndGroupId = "SrcEndGroupId";
static const char* jkExchangePhysiPlanSrcEndPoints = "SrcEndPoints";
static const char* jkExchangePhysiPlanChildrenVgIds = "ChildrenVgIds";
static const char* jkExchangePhysiPlanChildrenVgId = "ChildVgId";
static const char* jkExchangePhysiPlanSeqRecvData = "SeqRecvData";
static const char* jkExchangePhysiPlanDynTbname = "DynTbname";
static const char* jkExchangePhysiPlanSingleChannel = "GrpSingleChannel";
static const char* jkExchangePhysiPlanSingleSrc = "SingleSource";
static const char* jkExchangePhysiPlanFastInterval = "FastInterval";
static const char* jkExchangePhysiPlanParaEnabled = "ParaContractEnabled";
static const char* jkExchangePhysiPlanParaForce = "ParaContractForce";
static const char* jkExchangePhysiPlanParaInputType = "ParaContractInputType";
static const char* jkExchangePhysiPlanParaInputMethod = "ParaContractInputMethod";
static const char* jkExchangePhysiPlanParaMaxCount = "ParaContractMaxCount";
static const char* jkExchangePhysiPlanParaAllowAdjust = "ParaContractAllowAdjust";
static const char* jkExchangePhysiPlanParaForceDownstreamSameNode = "ParaContractForceDownstreamSameNode";
static const char* jkExchangePhysiPlanParaOutputMode = "ParaContractOutputMode";
static const char* jkExchangePhysiPlanParaFetchMode = "ParaContractFetchMode";
static const char* jkExchangePhysiPlanOutputShardRequired = "OutputShardRequired";
static const char* jkExchangePhysiPlanOutputShardCanKeepInput = "OutputShardCanKeepInput";
static const char* jkExchangePhysiPlanOutputShardCanStaticRoute = "OutputShardCanStaticRoute";
static const char* jkExchangePhysiPlanDynamicAdjustAllowed = "DynamicAdjustAllowed";
static const char* jkExchangePhysiPlanFetchConcurrent = "ExchangeFetchConcurrent";
static const char* jkExchangePhysiPlanFetchOrdered = "ExchangeFetchOrdered";
static const char* jkExchangePhysiPlanLocalBlockExchange = "LocalBlockExchange";
static const char* jkExchangePhysiPlanBroadcastSources = "BroadcastSources";

static int32_t vgIdToJson(const void* pObj, SJson* pJson) {
  return tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanChildrenVgId, *(const int32_t*)pObj);
}

static int32_t jsonToVgId(const SJson* pJson, void* pObj) {
  return tjsonGetIntValue(pJson, jkExchangePhysiPlanChildrenVgId, (int32_t*)pObj);
}

static int32_t physiExchangeNodeToJson(const void* pObj, SJson* pJson) {
  const SExchangePhysiNode* pNode = (const SExchangePhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanSrcStartGroupId, pNode->srcStartGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanSrcEndGroupId, pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkExchangePhysiPlanSrcEndPoints, pNode->pSrcEndPoints);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->childrenVgIds) {
    code = tjsonAddTArray(pJson, jkExchangePhysiPlanChildrenVgIds, vgIdToJson, pNode->childrenVgIds);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanSeqRecvData, pNode->seqRecvData);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanDynTbname, pNode->dynTbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanSingleChannel, pNode->grpSingleChannel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanSingleSrc, pNode->singleSrc);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->fastInterval) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanFastInterval, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanParaEnabled, pNode->paraContract.para.enabled);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanParaForce, pNode->paraContract.para.force);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanParaInputType, pNode->paraContract.para.inputType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanParaInputMethod, pNode->paraContract.para.inputMethod);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanParaMaxCount, pNode->paraContract.para.maxParaCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanParaAllowAdjust, pNode->paraContract.para.allowAdjust);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraContract.para.forceDownstreamSameNode) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanParaForceDownstreamSameNode,
                                pNode->paraContract.para.forceDownstreamSameNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanParaOutputMode, pNode->paraContract.para.outputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExchangePhysiPlanParaFetchMode, pNode->paraContract.para.fetchMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanOutputShardRequired, pNode->paraContract.outputShardRequired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanOutputShardCanKeepInput,
                                pNode->paraContract.outputShardCanKeepInput);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanOutputShardCanStaticRoute,
                                pNode->paraContract.outputShardCanStaticRoute);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanDynamicAdjustAllowed,
                                pNode->paraContract.dynamicAdjustAllowed);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanFetchConcurrent,
                                pNode->paraContract.exchangeFetchConcurrent);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanFetchOrdered, pNode->paraContract.exchangeFetchOrdered);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->localBlockExchange) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanLocalBlockExchange, pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->broadcastSources) {
    code = tjsonAddBoolToObject(pJson, jkExchangePhysiPlanBroadcastSources, true);
  }

  return code;
}

static int32_t jsonToPhysiExchangeNode(const SJson* pJson, void* pObj) {
  SExchangePhysiNode* pNode = (SExchangePhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkExchangePhysiPlanSrcStartGroupId, &pNode->srcStartGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkExchangePhysiPlanSrcEndGroupId, &pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkExchangePhysiPlanSrcEndPoints, &pNode->pSrcEndPoints);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToTArray(pJson, jkExchangePhysiPlanChildrenVgIds, jsonToVgId,
                         &pNode->childrenVgIds, sizeof(int32_t));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExchangePhysiPlanSeqRecvData, &pNode->seqRecvData);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExchangePhysiPlanDynTbname, &pNode->dynTbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExchangePhysiPlanSingleChannel, &pNode->grpSingleChannel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExchangePhysiPlanSingleSrc, &pNode->singleSrc);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExchangePhysiPlanFastInterval) != NULL) {
    code = tjsonGetBoolValue(pJson, jkExchangePhysiPlanFastInterval, &pNode->fastInterval);
  }
#define TJSON_GET_EXCHANGE_OPTIONAL(_key, _expr) \
  do { \
    if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, (_key))) { \
      code = (_expr); \
    } \
  } while (0)
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaEnabled,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanParaEnabled, &pNode->paraContract.para.enabled));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaForce,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanParaForce, &pNode->paraContract.para.force));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaInputType,
                              tjsonGetIntValue(pJson, jkExchangePhysiPlanParaInputType,
                                               (int32_t*)&pNode->paraContract.para.inputType));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaInputMethod,
                              tjsonGetIntValue(pJson, jkExchangePhysiPlanParaInputMethod,
                                               (int32_t*)&pNode->paraContract.para.inputMethod));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaMaxCount,
                              tjsonGetIntValue(pJson, jkExchangePhysiPlanParaMaxCount,
                                               &pNode->paraContract.para.maxParaCount));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaAllowAdjust,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanParaAllowAdjust,
                                                &pNode->paraContract.para.allowAdjust));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaForceDownstreamSameNode,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanParaForceDownstreamSameNode,
                                                &pNode->paraContract.para.forceDownstreamSameNode));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaOutputMode,
                              tjsonGetIntValue(pJson, jkExchangePhysiPlanParaOutputMode,
                                               (int32_t*)&pNode->paraContract.para.outputMode));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanParaFetchMode,
                              tjsonGetIntValue(pJson, jkExchangePhysiPlanParaFetchMode,
                                               (int32_t*)&pNode->paraContract.para.fetchMode));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanOutputShardRequired,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanOutputShardRequired,
                                                &pNode->paraContract.outputShardRequired));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanOutputShardCanKeepInput,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanOutputShardCanKeepInput,
                                                &pNode->paraContract.outputShardCanKeepInput));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanOutputShardCanStaticRoute,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanOutputShardCanStaticRoute,
                                                &pNode->paraContract.outputShardCanStaticRoute));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanDynamicAdjustAllowed,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanDynamicAdjustAllowed,
                                                &pNode->paraContract.dynamicAdjustAllowed));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanFetchConcurrent,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanFetchConcurrent,
                                                &pNode->paraContract.exchangeFetchConcurrent));
  TJSON_GET_EXCHANGE_OPTIONAL(jkExchangePhysiPlanFetchOrdered,
                              tjsonGetBoolValue(pJson, jkExchangePhysiPlanFetchOrdered,
                                                &pNode->paraContract.exchangeFetchOrdered));
#undef TJSON_GET_EXCHANGE_OPTIONAL
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExchangePhysiPlanLocalBlockExchange) != NULL) {
    code = tjsonGetBoolValue(pJson, jkExchangePhysiPlanLocalBlockExchange, &pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkExchangePhysiPlanBroadcastSources)) {
    code = tjsonGetBoolValue(pJson, jkExchangePhysiPlanBroadcastSources, &pNode->broadcastSources);
  }

  return code;
}

static const char* jkMergePhysiPlanMergeKeys = "MergeKeys";
static const char* jkMergePhysiPlanTargets = "Targets";
static const char* jkMergePhysiPlanNumOfChannels = "NumOfChannels";
static const char* jkMergePhysiPlanSrcGroupId = "SrcGroupId";
static const char* jkMergePhysiPlanSrcEndGroupId = "SrcEndGroupId";
static const char* jkMergePhysiPlanGroupSort = "GroupSort";
static const char* jkMergePhysiPlanIgnoreGroupID = "IgnoreGroupID";
static const char* jkMergePhysiPlanInputWithGroupId = "InputWithGroupId";
static const char* jkMergePhysiPlanOuterGroupPhaseMode =
    "OuterGroupPhaseMode";
static const char* jkMergePhysiPlanType = "Type";
static const char* jkMergePhysiPlanLocalBlockExchange = "LocalBlockExchange";

static int32_t physiMergeNodeToJson(const void* pObj, SJson* pJson) {
  const SMergePhysiNode* pNode = (const SMergePhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkMergePhysiPlanMergeKeys, pNode->pMergeKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkMergePhysiPlanTargets, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergePhysiPlanNumOfChannels, pNode->numOfChannels);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergePhysiPlanSrcGroupId, pNode->srcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergePhysiPlanSrcEndGroupId, pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkMergePhysiPlanGroupSort, pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkMergePhysiPlanIgnoreGroupID, pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkMergePhysiPlanInputWithGroupId, pNode->inputWithGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(
        pJson, jkMergePhysiPlanOuterGroupPhaseMode,
        pNode->outerGroupPhaseMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergePhysiPlanType, pNode->type);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->localBlockExchange) {
    code = tjsonAddBoolToObject(pJson, jkMergePhysiPlanLocalBlockExchange, pNode->localBlockExchange);
  }

  return code;
}

static int32_t jsonToPhysiMergeNode(const SJson* pJson, void* pObj) {
  SMergePhysiNode* pNode = (SMergePhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkMergePhysiPlanMergeKeys, &pNode->pMergeKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkMergePhysiPlanTargets, &pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergePhysiPlanNumOfChannels, &pNode->numOfChannels);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergePhysiPlanSrcGroupId, &pNode->srcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergePhysiPlanSrcEndGroupId, &pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkMergePhysiPlanGroupSort, &pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkMergePhysiPlanIgnoreGroupID, &pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(
        pJson, jkMergePhysiPlanInputWithGroupId,
        &pNode->inputWithGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(
        pJson, jkMergePhysiPlanOuterGroupPhaseMode,
        &pNode->outerGroupPhaseMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergePhysiPlanType, (int32_t*)&pNode->type);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkMergePhysiPlanLocalBlockExchange)) {
    code = tjsonGetBoolValue(pJson, jkMergePhysiPlanLocalBlockExchange, &pNode->localBlockExchange);
  }

  return code;
}

static const char* jkSortPhysiPlanExprs = "Exprs";
static const char* jkSortPhysiPlanSortKeys = "SortKeys";
static const char* jkSortPhysiPlanTargets = "Targets";
static const char* jkSortPhysiPlanCalcGroupIds = "CalcGroupIds";
static const char* jkSortPhysiPlanExcludePKCol = "ExcludePKCol";
static const char* jkSortPhysiPlanNumOfGroupKeys = "NumOfGroupKeys";
static const char* jkSortPhysiPlanInputOrdered = "InputOrderedBySortKeys";

static int32_t physiSortNodeToJson(const void* pObj, SJson* pJson) {
  const SSortPhysiNode* pNode = (const SSortPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSortPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSortPhysiPlanSortKeys, pNode->pSortKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSortPhysiPlanTargets, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSortPhysiPlanCalcGroupIds, pNode->calcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSortPhysiPlanExcludePKCol, pNode->excludePkCol);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSortPhysiPlanNumOfGroupKeys, pNode->numOfGroupKeys);
  }
  // Emit only when set: a missing key decodes to false, and keeping the common
  // false case absent preserves the existing plan-text goldens (parser tests
  // compare the serialized plan byte for byte).
  if (TSDB_CODE_SUCCESS == code && pNode->inputOrderedBySortKeys) {
    code = tjsonAddBoolToObject(pJson, jkSortPhysiPlanInputOrdered, pNode->inputOrderedBySortKeys);
  }

  return code;
}

static int32_t jsonToPhysiSortNode(const SJson* pJson, void* pObj) {
  SSortPhysiNode* pNode = (SSortPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSortPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSortPhysiPlanSortKeys, &pNode->pSortKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSortPhysiPlanTargets, &pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSortPhysiPlanCalcGroupIds, &pNode->calcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSortPhysiPlanExcludePKCol, &pNode->excludePkCol);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSortPhysiPlanNumOfGroupKeys, &pNode->numOfGroupKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    // A missing field must mean "not proven ordered" even if pNode was reused
    // or cloned with a stale value, matching the encoder that omits false.
    pNode->inputOrderedBySortKeys = false;
    code = tjsonGetBoolValue(pJson, jkSortPhysiPlanInputOrdered, &pNode->inputOrderedBySortKeys);
  }

  return code;
}

static int32_t physiWindowFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SWindowFuncPhysiNode* pNode = (const SWindowFuncPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowFuncPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numValuePartitionKeys) {
    code = tjsonAddIntegerToObject(pJson, jkWindowFuncNumValuePartitionKeys, pNode->numValuePartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowFuncPlanPartitionKeys, pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowFuncPlanOrderKeys, pNode->pOrderKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowFuncPlanFuncs, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowFuncPlanFrame, nodeToJson, pNode->pFrame);
  }

  return code;
}

static int32_t jsonToPhysiWindowFuncNode(const SJson* pJson, void* pObj) {
  SWindowFuncPhysiNode* pNode = (SWindowFuncPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowFuncPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkWindowFuncNumValuePartitionKeys, &pNode->numValuePartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowFuncPlanPartitionKeys, &pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowFuncPlanOrderKeys, &pNode->pOrderKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowFuncPlanFuncs, &pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowFuncPlanFrame, &pNode->pFrame);
  }

  return code;
}

static const char* jkDistinctFilterPhysiPlanExprs = "Exprs";
static const char* jkDistinctFilterPhysiPlanTargets = "Targets";
static const char* jkDistinctFilterPhysiPlanSlotId = "DistinctColSlotId";
static const char* jkDistinctFilterPhysiPlanColType = "ColType";
static const char* jkDistinctFilterPhysiPlanColBytes = "ColBytes";
static const char* jkDistinctFilterPhysiPlanNumGroupCols = "NumGroupCols";
static const char* jkDistinctFilterPhysiPlanHasInterval = "HasInterval";
static const char* jkDistinctFilterPhysiPlanTsSlotId = "TsSlotId";
static const char* jkDistinctFilterPhysiPlanInterval = "Interval";
static const char* jkDistinctFilterPhysiPlanOffset = "Offset";
static const char* jkDistinctFilterPhysiPlanSliding = "Sliding";
static const char* jkDistinctFilterPhysiPlanIntervalUnit = "IntervalUnit";
static const char* jkDistinctFilterPhysiPlanSlidingUnit = "SlidingUnit";
static const char* jkDistinctFilterPhysiPlanPrecision = "Precision";
static const char* jkDistinctFilterPhysiPlanFirstDayOfWeek = "FirstDayOfWeek";
static const char* jkDistinctFilterPhysiPlanTimezoneName = "TimezoneName";

static int32_t physiDistinctFilterNodeToJson(const void* pObj, SJson* pJson) {
  const SDistinctFilterPhysiNode* pNode = (const SDistinctFilterPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDistinctFilterPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDistinctFilterPhysiPlanTargets, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanSlotId, pNode->distinctColSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanColType, pNode->colType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanColBytes, pNode->colBytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanNumGroupCols, pNode->numGroupCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDistinctFilterPhysiPlanHasInterval, pNode->hasInterval);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->hasInterval) {
    code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanTsSlotId, pNode->tsSlotId);
    if (TSDB_CODE_SUCCESS == code)
      code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanInterval, pNode->interval);
    if (TSDB_CODE_SUCCESS == code)
      code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanOffset, pNode->offset);
    if (TSDB_CODE_SUCCESS == code)
      code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanSliding, pNode->sliding);
    if (TSDB_CODE_SUCCESS == code)
      code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanIntervalUnit, pNode->intervalUnit);
    if (TSDB_CODE_SUCCESS == code)
      code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanSlidingUnit, pNode->slidingUnit);
    if (TSDB_CODE_SUCCESS == code)
      code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanPrecision, pNode->precision);
    if (TSDB_CODE_SUCCESS == code)
      code = tjsonAddIntegerToObject(pJson, jkDistinctFilterPhysiPlanFirstDayOfWeek, pNode->firstDayOfWeek);
    if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0')
      code = tjsonAddStringToObject(pJson, jkDistinctFilterPhysiPlanTimezoneName, pNode->timezoneName);
  }

  return code;
}

static int32_t jsonToPhysiDistinctFilterNode(const SJson* pJson, void* pObj) {
  SDistinctFilterPhysiNode* pNode = (SDistinctFilterPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDistinctFilterPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDistinctFilterPhysiPlanTargets, &pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanSlotId, pNode->distinctColSlotId, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanColType, pNode->colType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanColBytes, pNode->colBytes, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanNumGroupCols, pNode->numGroupCols, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDistinctFilterPhysiPlanHasInterval, &pNode->hasInterval);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->hasInterval) {
    tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanTsSlotId, pNode->tsSlotId, code);
    if (TSDB_CODE_SUCCESS == code)
      tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanInterval, pNode->interval, code);
    if (TSDB_CODE_SUCCESS == code)
      tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanOffset, pNode->offset, code);
    if (TSDB_CODE_SUCCESS == code)
      tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanSliding, pNode->sliding, code);
    if (TSDB_CODE_SUCCESS == code)
      tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanIntervalUnit, pNode->intervalUnit, code);
    if (TSDB_CODE_SUCCESS == code)
      tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanSlidingUnit, pNode->slidingUnit, code);
    if (TSDB_CODE_SUCCESS == code)
      tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanPrecision, pNode->precision, code);
    if (TSDB_CODE_SUCCESS == code)
      tjsonGetNumberValue(pJson, jkDistinctFilterPhysiPlanFirstDayOfWeek, pNode->firstDayOfWeek, code);
    if (TSDB_CODE_SUCCESS == code) {
      char tzBuf[TD_TIMEZONE_LEN] = {0};
      if (tjsonGetObjectItem(pJson, jkDistinctFilterPhysiPlanTimezoneName) != NULL) {
        code = tjsonGetStringValue1(pJson, jkDistinctFilterPhysiPlanTimezoneName, tzBuf, sizeof(tzBuf));
      }
      if (TSDB_CODE_SUCCESS == code && tzBuf[0] != '\0') {
        code = nodesDecodeTimezoneName(tzBuf, pNode->timezoneName, sizeof(pNode->timezoneName), &pNode->timezone,
                                       &pNode->ownsTimezone);
      }
    }
  }

  return code;
}

static const char* jkWindowPhysiPlanExprs = "Exprs";
static const char* jkWindowPhysiPlanFuncs = "Funcs";
static const char* jkWindowPhysiPlanProjs = "Projs";
static const char* jkWindowPhysiPlanTsPk = "TsPk";
static const char* jkWindowPhysiPlanTsEnd = "TsEnd";
static const char* jkWindowPhysiPlanTriggerType = "TriggerType";
static const char* jkWindowPhysiPlanWatermark = "Watermark";
static const char* jkWindowPhysiPlanDeleteMark = "DeleteMark";
static const char* jkWindowPhysiPlanIgnoreExpired = "IgnoreExpired";
static const char* jkWindowPhysiPlanInputTsOrder = "InputTsOrder";
static const char* jkWindowPhysiPlanMergeDataBlock = "MergeDataBlock";
static const char* jkWindowPhysiPlanDestHasPrimaryKey = "DestHasPrimaryKey";
static const char* jkWindowPhysiPlanRecalculateInterval = "RecalculateInterval";
static const char* jkWindowPhysiPlanIndefRowsFunc = "IndefRowsFunc";
static const char* jkWindowPhysiPlanPreserveGroupId = "PreserveGroupId";

static int32_t physiWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SWindowPhysiNode* pNode = (const SWindowPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowPhysiPlanFuncs, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkWindowPhysiPlanProjs, pNode->pProjs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowPhysiPlanTsPk, nodeToJson, pNode->pTspk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowPhysiPlanTsEnd, nodeToJson, pNode->pTsEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowPhysiPlanTriggerType, pNode->unusedParam1);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowPhysiPlanWatermark, pNode->unusedParam2);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowPhysiPlanDeleteMark, pNode->unusedParam3);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowPhysiPlanIgnoreExpired, pNode->unusedParam4);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowPhysiPlanIndefRowsFunc, pNode->indefRowsFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkWindowPhysiPlanMergeDataBlock, pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->preserveGroupId) {
    code = tjsonAddBoolToObject(pJson, jkWindowPhysiPlanPreserveGroupId, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkWindowPhysiPlanRecalculateInterval, pNode->unusedParam5);
  }

  return code;
}

static int32_t jsonToPhysiWindowNode(const SJson* pJson, void* pObj) {
  SWindowPhysiNode* pNode = (SWindowPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowPhysiPlanFuncs, &pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkWindowPhysiPlanProjs, &pNode->pProjs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowPhysiPlanTsPk, (SNode**)&pNode->pTspk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowPhysiPlanTsEnd, (SNode**)&pNode->pTsEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkWindowPhysiPlanTriggerType, &pNode->unusedParam1);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowPhysiPlanWatermark, &pNode->unusedParam2);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowPhysiPlanDeleteMark, &pNode->unusedParam3);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkWindowPhysiPlanIgnoreExpired, &pNode->unusedParam4);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkWindowPhysiPlanIndefRowsFunc, &pNode->indefRowsFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkWindowPhysiPlanMergeDataBlock, &pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkWindowPhysiPlanPreserveGroupId) != NULL) {
    code = tjsonGetBoolValue(pJson, jkWindowPhysiPlanPreserveGroupId, &pNode->preserveGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkWindowPhysiPlanRecalculateInterval, &pNode->unusedParam5);
  }

  return code;
}

static const char* jkIntervalPhysiPlanInterval = "Interval";
static const char* jkIntervalPhysiPlanOffset = "Offset";
static const char* jkIntervalPhysiPlanSliding = "Sliding";
static const char* jkIntervalPhysiPlanIntervalUnit = "intervalUnit";
static const char* jkIntervalPhysiPlanSlidingUnit = "slidingUnit";
static const char* jkIntervalPhysiPlanFirstDayOfWeek = "firstDayOfWeek";
static const char* jkIntervalPhysiPlanTimezoneName = "timezoneName";
static const char* jkIntervalPhysiPlanFastInterval = "FastInterval";
static const char* jkIntervalPhysiPlanExInterval = "ExInterval";
static const char* jkIntervalPhysiPlanStartTime = "StartTime";
static const char* jkIntervalPhysiPlanEndTime = "EndTime";

static int32_t physiIntervalNodeToJson(const void* pObj, SJson* pJson) {
  const SIntervalPhysiNode* pNode = (const SIntervalPhysiNode*)pObj;

  int32_t code = physiWindowNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanInterval, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanOffset, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanSliding, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanIntervalUnit, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanSlidingUnit, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanFirstDayOfWeek, pNode->firstDayOfWeek);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, jkIntervalPhysiPlanTimezoneName, pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->fastInterval) {
    code = tjsonAddBoolToObject(pJson, jkIntervalPhysiPlanFastInterval, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->exInterval) {
    code = tjsonAddBoolToObject(pJson, jkIntervalPhysiPlanExInterval, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalPhysiPlanEndTime, pNode->timeRange.ekey);
  }

  return code;
}

static int32_t jsonToPhysiIntervalNode(const SJson* pJson, void* pObj) {
  SIntervalPhysiNode* pNode = (SIntervalPhysiNode*)pObj;

  int32_t code = jsonToPhysiWindowNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkIntervalPhysiPlanInterval, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkIntervalPhysiPlanOffset, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkIntervalPhysiPlanSliding, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkIntervalPhysiPlanIntervalUnit, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkIntervalPhysiPlanSlidingUnit, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    /* field added in this branch; default to epoch alignment when absent */
    pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
    if (tjsonGetObjectItem(pJson, jkIntervalPhysiPlanFirstDayOfWeek) != NULL) {
      code = tjsonGetTinyIntValue(pJson, jkIntervalPhysiPlanFirstDayOfWeek, &pNode->firstDayOfWeek);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkIntervalPhysiPlanTimezoneName) != NULL) {
      code = tjsonGetStringValue1(pJson, jkIntervalPhysiPlanTimezoneName,
                                 pNode->timezoneName, sizeof(pNode->timezoneName));
    }
    if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
      code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                            &pNode->timezone,
                                            &pNode->ownsTimezone);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->fastInterval = false;
    pNode->exInterval = false;
    if (tjsonGetObjectItem(pJson, jkIntervalPhysiPlanFastInterval) != NULL) {
      code = tjsonGetBoolValue(pJson, jkIntervalPhysiPlanFastInterval, &pNode->fastInterval);
    }
    if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkIntervalPhysiPlanExInterval) != NULL) {
      code = tjsonGetBoolValue(pJson, jkIntervalPhysiPlanExInterval, &pNode->exInterval);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkIntervalPhysiPlanStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkIntervalPhysiPlanEndTime, &pNode->timeRange.ekey);
  }

  return code;
}

static const char* jkExternalPhysiPlanStartTime = "StartTime";
static const char* jkExternalPhysiPlanEndTime = "EndTime";
static const char* jkExternalPhysiPlanTimeRangeExpr = "TimeRangeExpr";
static const char* jkExternalPhysiPlanIsSingleTable = "IsSingleTable";
static const char* jkExternalPhysiPlanInputHasOrder = "InputHasOrder";
static const char* jkExternalPhysiPlanOrgTableUid = "OrgTableUid";
static const char* jkExternalPhysiPlanOrgTableVgId = "OrgTableVgId";
static const char* jkExternalPhysiPlanNeedGroupSort = "NeedGroupSort";
static const char* jkExternalPhysiPlanCalcWithPartition = "CalcWithPartition";
static const char* jkExternalPhysiPlanExtWinSplit = "ExtWinSplit";
static const char* jkExternalPhysiPlanFillMode = "FillMode";
static const char* jkExternalPhysiPlanFillExprs = "FillExprs";
static const char* jkExternalPhysiPlanFillValues = "FillValues";
static const char* jkExternalPhysiPlanBroadcastInputReusable = "BroadcastInputReusable";
static const char* jkExternalPhysiPlanBroadcastReaderBatch = "BroadcastReaderBatch";
static const char* jkExternalPhysiPlanTimeRangePushDownTarget = "TimeRangePushDownTarget";

static int32_t physiExternalNodeToJson(const void* pObj, SJson* pJson) {
  const SExternalWindowPhysiNode* pNode = (const SExternalWindowPhysiNode*)pObj;

  int32_t code = physiWindowNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExternalPhysiPlanStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExternalPhysiPlanEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkExternalPhysiPlanTimeRangeExpr, nodeToJson, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExternalPhysiPlanIsSingleTable, pNode->isSingleTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExternalPhysiPlanInputHasOrder, pNode->inputHasOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExternalPhysiPlanOrgTableUid, pNode->orgTableUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExternalPhysiPlanOrgTableVgId, pNode->orgTableVgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExternalPhysiPlanNeedGroupSort, pNode->needGroupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExternalPhysiPlanCalcWithPartition, pNode->calcWithPartition);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExternalPhysiPlanExtWinSplit, pNode->extWinSplit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExternalPhysiPlanFillMode, pNode->extFill.mode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkExternalPhysiPlanFillExprs, pNode->extFill.pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkExternalPhysiPlanFillValues, nodeToJson, pNode->extFill.pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExtWinInputMode, pNode->extWinInputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowConditions, nodeToJson, pNode->pWindowConditions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExternalPhysiPlanBroadcastInputReusable, pNode->broadcastInputReusable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExternalPhysiPlanBroadcastReaderBatch, pNode->broadcastReaderBatch);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeRangePushDownTarget != 0) {
    code = tjsonAddIntegerToObject(pJson, jkExternalPhysiPlanTimeRangePushDownTarget, pNode->timeRangePushDownTarget);
  }
  return code;
}

static int32_t jsonToPhysiExternalNode(const SJson* pJson, void* pObj) {
  SExternalWindowPhysiNode* pNode = (SExternalWindowPhysiNode*)pObj;

  int32_t code = jsonToPhysiWindowNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkExternalPhysiPlanStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkExternalPhysiPlanEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkExternalPhysiPlanTimeRangeExpr, &pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExternalPhysiPlanIsSingleTable, &pNode->isSingleTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExternalPhysiPlanInputHasOrder, &pNode->inputHasOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkExternalPhysiPlanOrgTableUid, &pNode->orgTableUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkExternalPhysiPlanOrgTableVgId, &pNode->orgTableVgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExternalPhysiPlanNeedGroupSort, &pNode->needGroupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExternalPhysiPlanCalcWithPartition, &pNode->calcWithPartition);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExternalPhysiPlanExtWinSplit, &pNode->extWinSplit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkExternalPhysiPlanFillMode, pNode->extFill.mode, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkExternalPhysiPlanFillExprs, &pNode->extFill.pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkExternalPhysiPlanFillValues, &pNode->extFill.pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkExtWinInputMode, pNode->extWinInputMode, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowConditions, &pNode->pWindowConditions);
  }

  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExternalPhysiPlanBroadcastInputReusable) != NULL) {
    code = tjsonGetBoolValue(pJson, jkExternalPhysiPlanBroadcastInputReusable, &pNode->broadcastInputReusable);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExternalPhysiPlanBroadcastReaderBatch) != NULL) {
    code = tjsonGetBoolValue(pJson, jkExternalPhysiPlanBroadcastReaderBatch, &pNode->broadcastReaderBatch);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkExternalPhysiPlanTimeRangePushDownTarget) != NULL) {
    code = tjsonGetIntValue(pJson, jkExternalPhysiPlanTimeRangePushDownTarget, &pNode->timeRangePushDownTarget);
  }
  return code;
}

static const char* jkFillPhysiPlanMode = "Mode";
static const char* jkFillPhysiPlanFillExprs = "FillExprs";
static const char* jkFillPhysiPlanNotFillExprs = "NotFillExprs";
static const char* jkFillPhysiPlanWStartTs = "WStartTs";
static const char* jkFillPhysiPlanValues = "Values";
static const char* jkFillPhysiPlanInterval = "Interval";
static const char* jkFillPhysiPlanOffset = "Offset";
static const char* jkFillPhysiPlanSliding = "Sliding";
static const char* jkFillPhysiPlanIntervalUnit = "IntervalUnit";
static const char* jkFillPhysiPlanSlidingUnit = "SlidingUnit";
static const char* jkFillPhysiPlanFirstDayOfWeek = "FirstDayOfWeek";
static const char* jkFillPhysiPlanTimezoneName = "TimezoneName";
static const char* jkFillPhysiPlanStartTime = "StartTime";
static const char* jkFillPhysiPlanEndTime = "EndTime";
static const char* jkFillPhysiPlanFillNullExprs = "FillNullExprs";
static const char* jkFillPhysiPlanFillTimeRangeExpr = "TimeRangeExpr";
static const char* jkFillPhysiPlanSurroundingTime = "SurroundingTime";
static const char* jkFillPhysiPlanIndefRowsMode = "IndefRowsMode";

static int32_t physiFillNodeToJson(const void* pObj, SJson* pJson) {
  const SFillPhysiNode* pNode = (const SFillPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanMode, pNode->mode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkFillPhysiPlanFillExprs, pNode->pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkFillPhysiPlanNotFillExprs, pNode->pNotFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillPhysiPlanWStartTs, nodeToJson, pNode->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillPhysiPlanValues, nodeToJson, pNode->pValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanInterval, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanOffset, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanSliding, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanIntervalUnit, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanSlidingUnit, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanFirstDayOfWeek, pNode->firstDayOfWeek);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkFillPhysiPlanTimezoneName, pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillPhysiPlanEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkFillPhysiPlanFillNullExprs, pNode->pFillNullExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillPhysiPlanFillTimeRangeExpr, nodeToJson, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillPhysiPlanSurroundingTime, nodeToJson,
                          pNode->pSurroundingTime);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkFillPhysiPlanIndefRowsMode, pNode->indefRowsMode);
  }

  return code;
}

static int32_t jsonToPhysiFillNode(const SJson* pJson, void* pObj) {
  SFillPhysiNode* pNode = (SFillPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkFillPhysiPlanMode, pNode->mode, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkFillPhysiPlanFillExprs, &pNode->pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkFillPhysiPlanNotFillExprs, &pNode->pNotFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillPhysiPlanWStartTs, &pNode->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillPhysiPlanValues, &pNode->pValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillPhysiPlanInterval, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillPhysiPlanOffset, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillPhysiPlanSliding, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkFillPhysiPlanIntervalUnit, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkFillPhysiPlanSlidingUnit, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
    if (tjsonGetObjectItem(pJson, jkFillPhysiPlanFirstDayOfWeek) != NULL) {
      code = tjsonGetTinyIntValue(pJson, jkFillPhysiPlanFirstDayOfWeek, &pNode->firstDayOfWeek);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkFillPhysiPlanTimezoneName) != NULL) {
      code = tjsonGetStringValue1(pJson, jkFillPhysiPlanTimezoneName, pNode->timezoneName, sizeof(pNode->timezoneName));
    }
    if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
      code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName, &pNode->timezone, &pNode->ownsTimezone);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillPhysiPlanStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillPhysiPlanEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkFillPhysiPlanFillNullExprs, &pNode->pFillNullExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillPhysiPlanFillTimeRangeExpr, &pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillPhysiPlanSurroundingTime,
                            &pNode->pSurroundingTime);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkFillPhysiPlanIndefRowsMode, &pNode->indefRowsMode);
  }

  return code;
}

static const char* jkSessionWindowPhysiPlanGap = "Gap";

static int32_t physiSessionWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SSessionWinodwPhysiNode* pNode = (const SSessionWinodwPhysiNode*)pObj;

  int32_t code = physiWindowNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSessionWindowPhysiPlanGap, pNode->gap);
  }

  return code;
}

static int32_t jsonToPhysiSessionWindowNode(const SJson* pJson, void* pObj) {
  SSessionWinodwPhysiNode* pNode = (SSessionWinodwPhysiNode*)pObj;

  int32_t code = jsonToPhysiWindowNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkSessionWindowPhysiPlanGap, pNode->gap, code);
  }

  return code;
}

static const char* jkStateWindowPhysiPlanStateKeys = "StateKeys";
static const char* jkStateWindowPhysiPlanStateKeyCompat = "StateKey";
static const char* jkStateWindowPhysiPlanTrueForType = "TrueForType";
static const char* jkStateWindowPhysiPlanTrueForCount = "TrueForCount";
static const char* jkStateWindowPhysiPlanTrueForDuration = "TrueForLimit";
static const char* jkStateWindowPhysiPlanStartTrueForType = "StartTrueForType";
static const char* jkStateWindowPhysiPlanStartTrueForCount = "StartTrueForCount";
static const char* jkStateWindowPhysiPlanStartTrueForDuration = "StartTrueForDuration";
static const char* jkStateWindowPhysiPlanEndTrueForType = "EndTrueForType";
static const char* jkStateWindowPhysiPlanEndTrueForCount = "EndTrueForCount";
static const char* jkStateWindowPhysiPlanEndTrueForDuration = "EndTrueForDuration";
static const char* jkStateWindowPhysiPlanExtendOption = "ExtendOption";

static int32_t physiStateWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SStateWindowPhysiNode* pNode = (const SStateWindowPhysiNode*)pObj;

  int32_t code = physiWindowNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkStateWindowPhysiPlanStateKeys, pNode->pStateKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, "StateZeroths", pNode->pStateZeroths);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanTrueForType, pNode->trueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanTrueForCount, pNode->trueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanTrueForDuration, pNode->trueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanStartTrueForType, pNode->startTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanStartTrueForCount, pNode->startTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanStartTrueForDuration, pNode->startTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanEndTrueForType, pNode->endTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanEndTrueForCount, pNode->endTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanEndTrueForDuration, pNode->endTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkStateWindowPhysiPlanExtendOption, pNode->extendOption);
  }

  return code;
}

static int32_t jsonToPhysiStateWindowNode(const SJson* pJson, void* pObj) {
  SStateWindowPhysiNode* pNode = (SStateWindowPhysiNode*)pObj;

  int32_t code = jsonToPhysiWindowNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkStateWindowPhysiPlanStateKeys, &pNode->pStateKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, "StateZeroths", &pNode->pStateZeroths);
  }
  /* V1 compat: old format uses single "StateKey" object */
  if (TSDB_CODE_SUCCESS == code && NULL == pNode->pStateKeys) {
    SNode* pKey = NULL;
    code = jsonToNodeObject(pJson, jkStateWindowPhysiPlanStateKeyCompat, &pKey);
    if (TSDB_CODE_SUCCESS == code && pKey != NULL) {
      code = nodesListMakeStrictAppend(&pNode->pStateKeys, pKey);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkStateWindowPhysiPlanTrueForType, (int32_t*)&pNode->trueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkStateWindowPhysiPlanTrueForCount, &pNode->trueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkStateWindowPhysiPlanTrueForDuration, &pNode->trueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkStateWindowPhysiPlanStartTrueForType, (int32_t*)&pNode->startTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkStateWindowPhysiPlanStartTrueForCount, &pNode->startTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkStateWindowPhysiPlanStartTrueForDuration, &pNode->startTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkStateWindowPhysiPlanEndTrueForType, (int32_t*)&pNode->endTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkStateWindowPhysiPlanEndTrueForCount, &pNode->endTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkStateWindowPhysiPlanEndTrueForDuration, &pNode->endTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkStateWindowPhysiPlanExtendOption, (int32_t*)&pNode->extendOption);
  }

  return code;
}

static const char* jkEventWindowPhysiPlanStartCond = "StartCond";
static const char* jkEventWindowPhysiPlanEndCond = "EndCond";
static const char* jkEventWindowPhysiPlanTrueForType = "TrueForType";
static const char* jkEventWindowPhysiPlanTrueForCount = "TrueForCount";
static const char* jkEventWindowPhysiPlanTrueForDuration = "TrueForLimit";

static int32_t physiEventWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SEventWinodwPhysiNode* pNode = (const SEventWinodwPhysiNode*)pObj;

  int32_t code = physiWindowNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkEventWindowPhysiPlanStartCond, nodeToJson, pNode->pStartCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkEventWindowPhysiPlanEndCond, nodeToJson, pNode->pEndCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkEventWindowPhysiPlanTrueForType, pNode->trueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkEventWindowPhysiPlanTrueForCount, pNode->trueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkEventWindowPhysiPlanTrueForDuration, pNode->trueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "StartTrueForType", pNode->startTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "StartTrueForCount", pNode->startTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "StartTrueForDuration", pNode->startTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "EndTrueForType", pNode->endTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "EndTrueForCount", pNode->endTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "EndTrueForDuration", pNode->endTrueForDuration);
  }

  return code;
}

static int32_t jsonToPhysiEventWindowNode(const SJson* pJson, void* pObj) {
  SEventWinodwPhysiNode* pNode = (SEventWinodwPhysiNode*)pObj;

  int32_t code = jsonToPhysiWindowNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkEventWindowPhysiPlanStartCond, &pNode->pStartCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkEventWindowPhysiPlanEndCond, &pNode->pEndCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkEventWindowPhysiPlanTrueForType, (int32_t *)&pNode->trueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkEventWindowPhysiPlanTrueForCount, &pNode->trueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkEventWindowPhysiPlanTrueForDuration, &pNode->trueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, "StartTrueForType", (int32_t*)&pNode->startTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, "StartTrueForCount", &pNode->startTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, "StartTrueForDuration", &pNode->startTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, "EndTrueForType", (int32_t*)&pNode->endTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, "EndTrueForCount", &pNode->endTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, "EndTrueForDuration", &pNode->endTrueForDuration);
  }

  return code;
}

static const char* jkCountWindowPhysiPlanWindowCount = "WindowCount";
static const char* jkCountWindowPhysiPlanWindowSliding = "WindowSliding";

static int32_t physiCountWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SCountWindowPhysiNode* pNode = (const SCountWindowPhysiNode*)pObj;

  int32_t code = physiWindowNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCountWindowPhysiPlanWindowCount, pNode->windowCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCountWindowPhysiPlanWindowSliding, pNode->windowSliding);
  }
  return code;
}

static int32_t jsonToPhysiCountWindowNode(const SJson* pJson, void* pObj) {
  SCountWindowPhysiNode* pNode = (SCountWindowPhysiNode*)pObj;

  int32_t code = jsonToPhysiWindowNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkCountWindowPhysiPlanWindowCount, &pNode->windowCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkCountWindowPhysiPlanWindowSliding, &pNode->windowSliding);
  }

  return code;
}

static const char* jkAnomalyWindowPhysiPlanAnomalyKey = "AnomalyKey";
static const char* jkAnomalyWindowPhysiPlanAnomalyOption = "AnomalyOpt";

static int32_t physiAnomalyWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SAnomalyWindowPhysiNode* pNode = (const SAnomalyWindowPhysiNode*)pObj;

  int32_t code = physiWindowNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAnomalyWindowPhysiPlanAnomalyKey, pNode->pAnomalyKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAnomalyWindowPhysiPlanAnomalyOption, pNode->anomalyOpt);
  }
  return code;
}

static int32_t jsonToPhysiAnomalyWindowNode(const SJson* pJson, void* pObj) {
  SAnomalyWindowPhysiNode* pNode = (SAnomalyWindowPhysiNode*)pObj;

  int32_t code = jsonToPhysiWindowNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAnomalyWindowPhysiPlanAnomalyKey, &pNode->pAnomalyKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAnomalyWindowPhysiPlanAnomalyOption, pNode->anomalyOpt,
                                sizeof(pNode->anomalyOpt));
  }

  return code;
}

static const char* jkPartitionPhysiPlanExprs = "Exprs";
static const char* jkPartitionPhysiPlanPartitionKeys = "PartitionKeys";
static const char* jkPartitionPhysiPlanTargets = "Targets";
static const char* jkPartitionPhysiPlanNeedBlockOutputTsOrder = "NeedBlockOutputTsOrder";
static const char* jkPartitionPhysiPlanTsSlotId = "tsSlotId";
static const char* jkPartitionPhysiPlanPhasedMode = "PhasedMode";
static const char* jkPartitionPhysiPlanExtWinGroupBatch = "ExtWinGroupBatch";

static int32_t physiPartitionNodeToJson(const void* pObj, SJson* pJson) {
  const SPartitionPhysiNode* pNode = (const SPartitionPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkPartitionPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkPartitionPhysiPlanPartitionKeys, pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkPartitionPhysiPlanTargets, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPartitionPhysiPlanPhasedMode,
                                pNode->phasedMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPartitionPhysiPlanExtWinGroupBatch,
                                pNode->extWinGroupBatch);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPartitionPhysiPlanNeedBlockOutputTsOrder, pNode->needBlockOutputTsOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPartitionPhysiPlanTsSlotId, pNode->tsSlotId);
  }

  return code;
}

static int32_t jsonToPhysiPartitionNode(const SJson* pJson, void* pObj) {
  SPartitionPhysiNode* pNode = (SPartitionPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkPartitionPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkPartitionPhysiPlanPartitionKeys, &pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkPartitionPhysiPlanTargets, &pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPartitionPhysiPlanPhasedMode,
                             &pNode->phasedMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPartitionPhysiPlanExtWinGroupBatch,
                             &pNode->extWinGroupBatch);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkPartitionPhysiPlanNeedBlockOutputTsOrder, &pNode->needBlockOutputTsOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkPartitionPhysiPlanTsSlotId, &pNode->tsSlotId);
  }

  return code;
}

static const char* jkIndefRowsFuncPhysiPlanExprs = "Exprs";
static const char* jkIndefRowsFuncPhysiPlanFuncs = "Funcs";

static int32_t physiIndefRowsFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SIndefRowsFuncPhysiNode* pNode = (const SIndefRowsFuncPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkIndefRowsFuncPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkIndefRowsFuncPhysiPlanFuncs, pNode->pFuncs);
  }

  return code;
}

static int32_t jsonToPhysiIndefRowsFuncNode(const SJson* pJson, void* pObj) {
  SIndefRowsFuncPhysiNode* pNode = (SIndefRowsFuncPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkIndefRowsFuncPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkIndefRowsFuncPhysiPlanFuncs, &pNode->pFuncs);
  }

  return code;
}

static const char* jkInterpFuncPhysiPlanExprs = "Exprs";
static const char* jkInterpFuncPhysiPlanFuncs = "Funcs";
static const char* jkInterpFuncPhysiPlanStartTime = "StartTime";
static const char* jkInterpFuncPhysiPlanEndTime = "EndTime";
static const char* jkInterpFuncPhysiPlanRangeExpr = "RangeExpr";
static const char* jkInterpFuncPhysiPlanInterval = "Interval";
static const char* jkInterpFuncPhysiPlanIntervalUnit = "intervalUnit";
static const char* jkInterpFuncPhysiPlanPrecision = "precision";
static const char* jkInterpFuncPhysiPlanFillMode = "FillMode";
static const char* jkInterpFuncPhysiPlanFillValues = "FillValues";
static const char* jkInterpFuncPhysiPlanTimeSeries = "TimeSeries";
static const char* jkInterpFuncPhysiPlanTimelineSource = "TimelineSource";
static const char* jkInterpFuncPhysiPlanInterpMode = "InterpMode";
static const char* jkInterpFuncPhysiPlanRequireMainMembership =
    "RequireMainMembership";
static const char* jkInterpFuncPhysiPlanSurroundingTime = "SurroundingTime";
static const char* jkInterpFuncPhysiPlanMergeDataBlock = "MergeDataBlock";

static int32_t physiInterpFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SInterpFuncPhysiNode* pNode = (const SInterpFuncPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkInterpFuncPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkInterpFuncPhysiPlanFuncs, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkInterpFuncPhysiPlanRangeExpr, nodeToJson, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanInterval, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanIntervalUnit, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanPrecision, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanFillMode, pNode->fillMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkInterpFuncPhysiPlanFillValues, nodeToJson, pNode->pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkInterpFuncPhysiPlanTimeSeries, nodeToJson, pNode->pTimeSeries);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanTimelineSource, pNode->timelineSource);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson,
                                   jkInterpFuncPhysiPlanInterpMode,
                                   pNode->interpMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(
        pJson, jkInterpFuncPhysiPlanRequireMainMembership,
        pNode->requireMainMembership);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInterpFuncPhysiPlanSurroundingTime, pNode->surroundingTime);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkInterpFuncPhysiPlanMergeDataBlock,
                                pNode->mergeDataBlock);
  }

  return code;
}

static int32_t jsonToPhysiInterpFuncNode(const SJson* pJson, void* pObj) {
  SInterpFuncPhysiNode* pNode = (SInterpFuncPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkInterpFuncPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkInterpFuncPhysiPlanFuncs, &pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncPhysiPlanStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncPhysiPlanEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkInterpFuncPhysiPlanRangeExpr, &pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncPhysiPlanInterval, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkInterpFuncPhysiPlanIntervalUnit, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkInterpFuncPhysiPlanPrecision, &pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkInterpFuncPhysiPlanFillMode, pNode->fillMode, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkInterpFuncPhysiPlanFillValues, &pNode->pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkInterpFuncPhysiPlanTimeSeries, &pNode->pTimeSeries);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson, jkInterpFuncPhysiPlanTimelineSource)) {
      code = tjsonGetTinyIntValue(pJson, jkInterpFuncPhysiPlanTimelineSource, &pNode->timelineSource);
    } else {
      pNode->timelineSource = TIME_LINE_SOURCE_UNSPECIFIED;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson,
                                   jkInterpFuncPhysiPlanInterpMode)) {
      code = tjsonGetTinyIntValue(pJson,
                                  jkInterpFuncPhysiPlanInterpMode,
                                  &pNode->interpMode);
    } else {
      pNode->interpMode = INTERP_MODE_LEGACY;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->requireMainMembership = false;
    if (NULL != tjsonGetObjectItem(
                    pJson,
                    jkInterpFuncPhysiPlanRequireMainMembership)) {
      code = tjsonGetBoolValue(
          pJson, jkInterpFuncPhysiPlanRequireMainMembership,
          &pNode->requireMainMembership);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkInterpFuncPhysiPlanSurroundingTime, &pNode->surroundingTime);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkInterpFuncPhysiPlanMergeDataBlock,
                             &pNode->mergeDataBlock);
  }

  return code;
}

static const char* jkForecastFuncPhysiPlanExprs = "Exprs";
static const char* jkForecastFuncPhysiPlanFuncs = "Funcs";

static int32_t physiForecastFuncNodeToJson(const void* pObj, SJson* pJson) {
  const SForecastFuncPhysiNode* pNode = (const SForecastFuncPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkForecastFuncPhysiPlanExprs, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkForecastFuncPhysiPlanFuncs, pNode->pFuncs);
  }

  return code;
}

static int32_t jsonToPhysiForecastFuncNode(const SJson* pJson, void* pObj) {
  SForecastFuncPhysiNode* pNode = (SForecastFuncPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkForecastFuncPhysiPlanExprs, &pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkForecastFuncPhysiPlanFuncs, &pNode->pFuncs);
  }

  return code;
}

static const char* jkRowsetSourcePhysiPlanNumBlocks    = "NumBlocks";
static const char* jkRowsetSourcePhysiPlanTotalRows    = "TotalRows";
static const char* jkRowsetSourcePhysiPlanHasPrimaryTs = "HasPrimaryTs";
static const char* jkRowsetSourcePhysiPlanIsSortedByTs = "IsSortedByTs";
static const char* jkRowsetSourcePhysiPlanPrimaryTsSlot = "PrimaryTsSlot";
static const char* jkRowsetSourcePhysiPlanBlockBufLen  = "BlockBufLen";
static const char* jkRowsetSourcePhysiPlanBlockBuf     = "BlockBuf";

static int32_t physiRowsetSourceNodeToJson(const void* pObj, SJson* pJson) {
  const SRowsetSourcePhysiNode* pNode = (const SRowsetSourcePhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourcePhysiPlanNumBlocks, pNode->numBlocks);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourcePhysiPlanTotalRows, pNode->totalRows);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRowsetSourcePhysiPlanHasPrimaryTs, pNode->hasPrimaryTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRowsetSourcePhysiPlanIsSortedByTs, pNode->isSortedByTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourcePhysiPlanPrimaryTsSlot, pNode->primaryTsSlot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRowsetSourcePhysiPlanBlockBufLen, pNode->blockBufLen);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pBlockBuf != NULL && pNode->blockBufLen > 0) {
    int64_t hexLen = (int64_t)pNode->blockBufLen * 2 + 1;
    char*   pHex = taosMemoryCalloc(hexLen, 1);
    if (NULL == pHex) return terrno;
    code = taosHexEncode(pNode->pBlockBuf, pHex, pNode->blockBufLen, hexLen);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddStringToObject(pJson, jkRowsetSourcePhysiPlanBlockBuf, pHex);
    }
    taosMemoryFree(pHex);
  }
  return code;
}

static int32_t jsonToPhysiRowsetSourceNode(const SJson* pJson, void* pObj) {
  SRowsetSourcePhysiNode* pNode = (SRowsetSourcePhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourcePhysiPlanNumBlocks, pNode->numBlocks, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourcePhysiPlanTotalRows, pNode->totalRows, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRowsetSourcePhysiPlanHasPrimaryTs, &pNode->hasPrimaryTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRowsetSourcePhysiPlanIsSortedByTs, &pNode->isSortedByTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourcePhysiPlanPrimaryTsSlot, pNode->primaryTsSlot, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkRowsetSourcePhysiPlanBlockBufLen, pNode->blockBufLen, code);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->blockBufLen > 0) {
    int64_t hexLen = (int64_t)pNode->blockBufLen * 2 + 1;
    char*   pHex = taosMemoryCalloc((size_t)hexLen, 1);
    if (NULL == pHex) return terrno;
    code = tjsonGetStringValue1(pJson, jkRowsetSourcePhysiPlanBlockBuf, pHex, (size_t)hexLen);
    if (TSDB_CODE_SUCCESS == code) {
      pNode->pBlockBuf = taosMemoryCalloc(pNode->blockBufLen, 1);
      if (NULL == pNode->pBlockBuf) {
        taosMemoryFree(pHex);
        return terrno;
      }
      code = taosHexDecode(pHex, (char*)pNode->pBlockBuf, pNode->blockBufLen);
    }
    taosMemoryFree(pHex);
  }
  return code;
}

static const char* jkDataSinkInputDataBlockDesc = "InputDataBlockDesc";
static const char* jkPhysiDispatchLocalBlockExchange = "LocalBlockExchange";

static int32_t physicDataSinkNodeToJson(const void* pObj, SJson* pJson) {
  const SDataSinkNode* pNode = (const SDataSinkNode*)pObj;
  return tjsonAddObject(pJson, jkDataSinkInputDataBlockDesc, nodeToJson, pNode->pInputDataBlockDesc);
}

static int32_t jsonToPhysicDataSinkNode(const SJson* pJson, void* pObj) {
  SDataSinkNode* pNode = (SDataSinkNode*)pObj;
  int32_t code = jsonToNodeObject(pJson, jkDataSinkInputDataBlockDesc, (SNode**)&pNode->pInputDataBlockDesc);
  if (TSDB_CODE_SUCCESS == code && pNode->pInputDataBlockDesc &&
      nodeType((SNode*)pNode->pInputDataBlockDesc) != QUERY_NODE_DATABLOCK_DESC) {
    nodesError("invalid data sink input descriptor node type:%d", nodeType((SNode*)pNode->pInputDataBlockDesc));
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  return code;
}

static int32_t physiDispatchNodeToJson(const void* pObj, SJson* pJson) {
  const SDataDispatcherNode* pNode = (const SDataDispatcherNode*)pObj;

  int32_t code = physicDataSinkNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code && pNode->localBlockExchange) {
    code = tjsonAddBoolToObject(pJson, jkPhysiDispatchLocalBlockExchange, pNode->localBlockExchange);
  }
  return code;
}

static int32_t jsonToPhysiDispatchNode(const SJson* pJson, void* pObj) {
  SDataDispatcherNode* pNode = (SDataDispatcherNode*)pObj;

  int32_t code = jsonToPhysicDataSinkNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiDispatchLocalBlockExchange)) {
    code = tjsonGetBoolValue(pJson, jkPhysiDispatchLocalBlockExchange, &pNode->localBlockExchange);
  }
  return code;
}

static const char* jkPhysiSharderLocalBlockExchange = "LocalBlockExchange";
static const char* jkPhysiSharderReplayOutput = "ReplayOutput";
static const char* jkPhysiSharderDynamicSchema = "DynamicSchema";
static const char* jkPhysiSharderOutputMode = "OutputMode";
static const char* jkPhysiSharderOutputShardCount = "OutputShardCount";
static const char* jkPhysiSharderInputShardCount = "InputShardCount";
static const char* jkPhysiSharderGroupKeySlots = "GroupKeySlots";

static int32_t physiSharderGroupKeySlotToJson(const void* pObj, SJson* pJson) {
  return tjsonAddIntegerToObject(pJson, "SlotId", *(const int16_t*)pObj);
}

static int32_t jsonToPhysiSharderGroupKeySlot(const SJson* pJson, void* pObj) {
  return tjsonGetSmallIntValue(pJson, "SlotId", pObj);
}

static int32_t physiSharderNodeToJson(const void* pObj, SJson* pJson) {
  const SDataSharderNode* pNode = (const SDataSharderNode*)pObj;

  int32_t code = physicDataSinkNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiSharderLocalBlockExchange, pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->replayOutput) {
    code = tjsonAddBoolToObject(pJson, jkPhysiSharderReplayOutput, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkPhysiSharderDynamicSchema, pNode->dynamicSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiSharderOutputMode, pNode->outputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiSharderOutputShardCount, pNode->outputShardCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPhysiSharderInputShardCount, pNode->inputShardCount);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pGroupKeySlots) {
    code = tjsonAddTArray(pJson, jkPhysiSharderGroupKeySlots, physiSharderGroupKeySlotToJson,
                          pNode->pGroupKeySlots);
  }
  return code;
}

static int32_t jsonToPhysiSharderNode(const SJson* pJson, void* pObj) {
  SDataSharderNode* pNode = (SDataSharderNode*)pObj;

  int32_t code = jsonToPhysicDataSinkNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiSharderLocalBlockExchange)) {
    code = tjsonGetBoolValue(pJson, jkPhysiSharderLocalBlockExchange, &pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiSharderReplayOutput)) {
    code = tjsonGetBoolValue(pJson, jkPhysiSharderReplayOutput, &pNode->replayOutput);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiSharderDynamicSchema)) {
    code = tjsonGetBoolValue(pJson, jkPhysiSharderDynamicSchema, &pNode->dynamicSchema);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiSharderOutputMode)) {
    int32_t mode = OUTPUT_SHARD_NONE;
    code = tjsonGetIntValue(pJson, jkPhysiSharderOutputMode, &mode);
    if (TSDB_CODE_SUCCESS == code && (mode < OUTPUT_SHARD_NONE || mode > OUTPUT_SHARD_ROUND_ROBIN)) {
      nodesError("invalid sharder output mode:%d", mode);
      code = TSDB_CODE_INVALID_JSON_FORMAT;
    }
    if (TSDB_CODE_SUCCESS == code) {
      pNode->outputMode = (EOutputShardMode)mode;
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiSharderOutputShardCount)) {
    code = tjsonGetIntValue(pJson, jkPhysiSharderOutputShardCount, &pNode->outputShardCount);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiSharderInputShardCount)) {
    code = tjsonGetIntValue(pJson, jkPhysiSharderInputShardCount, &pNode->inputShardCount);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPhysiSharderGroupKeySlots)) {
    code = tjsonToTArray(pJson, jkPhysiSharderGroupKeySlots, jsonToPhysiSharderGroupKeySlot,
                         &pNode->pGroupKeySlots, sizeof(int16_t));
  }
  return code;
}

static const char* jkQueryInsertPhysiPlanInsertCols = "InsertCols";
static const char* jkQueryInsertPhysiPlanStableId = "StableId";
static const char* jkQueryInsertPhysiPlanTableId = "TableId";
static const char* jkQueryInsertPhysiPlanTableType = "TableType";
static const char* jkQueryInsertPhysiPlanTableFName = "TableFName";
static const char* jkQueryInsertPhysiPlanVgId = "VgId";
static const char* jkQueryInsertPhysiPlanEpSet = "EpSet";
static const char* jkQueryInsertPhysiPlanExplain = "Explain";
static const char* jkQueryInsertPhysiPlanArchive = "Archive";

static int32_t physiQueryInsertNodeToJson(const void* pObj, SJson* pJson) {
  const SQueryInserterNode* pNode = (const SQueryInserterNode*)pObj;

  int32_t code = physicDataSinkNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkQueryInsertPhysiPlanInsertCols, pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkQueryInsertPhysiPlanStableId, pNode->stableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkQueryInsertPhysiPlanTableId, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkQueryInsertPhysiPlanTableType, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkQueryInsertPhysiPlanTableFName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkQueryInsertPhysiPlanVgId, pNode->vgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkQueryInsertPhysiPlanEpSet, epSetToJson, &pNode->epSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkQueryInsertPhysiPlanExplain, pNode->explain);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkQueryInsertPhysiPlanArchive, pNode->archive);
  }

  return code;
}

static int32_t jsonToPhysiQueryInsertNode(const SJson* pJson, void* pObj) {
  SQueryInserterNode* pNode = (SQueryInserterNode*)pObj;

  int32_t code = jsonToPhysicDataSinkNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkQueryInsertPhysiPlanInsertCols, &pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkQueryInsertPhysiPlanStableId, &pNode->stableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkQueryInsertPhysiPlanTableId, &pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkQueryInsertPhysiPlanTableType, &pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkQueryInsertPhysiPlanTableFName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkQueryInsertPhysiPlanVgId, &pNode->vgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkQueryInsertPhysiPlanEpSet, jsonToEpSet, &pNode->epSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkQueryInsertPhysiPlanExplain, &pNode->explain);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkQueryInsertPhysiPlanArchive, &pNode->archive);
  }

  return code;
}

static const char* jkDeletePhysiPlanTableId = "TableId";
static const char* jkDeletePhysiPlanTableType = "TableType";
static const char* jkDeletePhysiPlanTableFName = "TableFName";
static const char* jkDeletePhysiPlanTsColName = "TsColName";
static const char* jkDeletePhysiPlanDeleteTimeRangeStartKey = "DeleteTimeRangeStartKey";
static const char* jkDeletePhysiPlanDeleteTimeRangeEndKey = "DeleteTimeRangeEndKey";
static const char* jkDeletePhysiPlanAffectedRows = "AffectedRows";
static const char* jkDeletePhysiPlanStartTs = "StartTs";
static const char* jkDeletePhysiPlanEndTs = "EndTs";
static const char* jkDeletePhysiPlanSecureDelete = "SecureDelete";

static int32_t physiDeleteNodeToJson(const void* pObj, SJson* pJson) {
  const SDataDeleterNode* pNode = (const SDataDeleterNode*)pObj;

  int32_t code = physicDataSinkNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeletePhysiPlanTableId, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeletePhysiPlanTableType, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDeletePhysiPlanTableFName, pNode->tableFName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDeletePhysiPlanTsColName, pNode->tsColName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeletePhysiPlanDeleteTimeRangeStartKey, pNode->deleteTimeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeletePhysiPlanDeleteTimeRangeEndKey, pNode->deleteTimeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDeletePhysiPlanAffectedRows, nodeToJson, pNode->pAffectedRows);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDeletePhysiPlanStartTs, nodeToJson, pNode->pStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDeletePhysiPlanEndTs, nodeToJson, pNode->pEndTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeletePhysiPlanSecureDelete, pNode->secureDelete);
  }

  return code;
}

static int32_t jsonToPhysiDeleteNode(const SJson* pJson, void* pObj) {
  SDataDeleterNode* pNode = (SDataDeleterNode*)pObj;

  int32_t code = jsonToPhysicDataSinkNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkDeletePhysiPlanTableId, &pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDeletePhysiPlanTableType, &pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDeletePhysiPlanTableFName, pNode->tableFName, sizeof(pNode->tableFName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDeletePhysiPlanTsColName, pNode->tsColName, sizeof(pNode->tsColName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkDeletePhysiPlanDeleteTimeRangeStartKey, &pNode->deleteTimeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkDeletePhysiPlanDeleteTimeRangeEndKey, &pNode->deleteTimeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDeletePhysiPlanAffectedRows, &pNode->pAffectedRows);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDeletePhysiPlanStartTs, &pNode->pStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDeletePhysiPlanEndTs, &pNode->pEndTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDeletePhysiPlanSecureDelete, &pNode->secureDelete);
  }

  return code;
}

static const char* jkGroupCachePhysiPlanGroupCols = "GroupColumns";
static const char* jkGroupCachePhysiPlanGrpColsMayBeNull = "GroupColumnsMayBeNull";
static const char* jkGroupCachePhysiPlanGroupByUid = "GroupByUid";
static const char* jkGroupCachePhysiPlanGlobalGroup = "GlobalGroup";
static const char* jkGroupCachePhysiPlanBatchFetch = "BatchFetch";
static const char* jkGroupCachePhysiPlanTwoPassMode = "TwoPassMode";

static int32_t physiGroupCacheNodeToJson(const void* pObj, SJson* pJson) {
  const SGroupCachePhysiNode* pNode = (const SGroupCachePhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCachePhysiPlanGrpColsMayBeNull, pNode->grpColsMayBeNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCachePhysiPlanGroupByUid, pNode->grpByUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCachePhysiPlanGlobalGroup, pNode->globalGrp);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCachePhysiPlanBatchFetch, pNode->batchFetch);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkGroupCachePhysiPlanTwoPassMode, pNode->twoPassMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkGroupCachePhysiPlanGroupCols, pNode->pGroupCols);
  }
  return code;
}

static int32_t jsonToPhysiGroupCacheNode(const SJson* pJson, void* pObj) {
  SGroupCachePhysiNode* pNode = (SGroupCachePhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCachePhysiPlanGrpColsMayBeNull, &pNode->grpColsMayBeNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCachePhysiPlanGroupByUid, &pNode->grpByUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCachePhysiPlanGlobalGroup, &pNode->globalGrp);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCachePhysiPlanBatchFetch, &pNode->batchFetch);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkGroupCachePhysiPlanTwoPassMode, &pNode->twoPassMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkGroupCachePhysiPlanGroupCols, &pNode->pGroupCols);
  }
  return code;
}

static const char* jkDynQueryCtrlPhysiPlanQueryType = "QueryType";
static const char* jkDynQueryCtrlPhysiPlanBatchFetch = "BatchFetch";
static const char* jkDynQueryCtrlPhysiPlanVgSlot0 = "VgSlot[0]";
static const char* jkDynQueryCtrlPhysiPlanVgSlot1 = "VgSlot[1]";
static const char* jkDynQueryCtrlPhysiPlanUidSlot0 = "UidSlot[0]";
static const char* jkDynQueryCtrlPhysiPlanUidSlot1 = "UidSlot[1]";
static const char* jkDynQueryCtrlPhysiPlanSrcScan0 = "SrcScan[0]";
static const char* jkDynQueryCtrlPhysiPlanSrcScan1 = "SrcScan[1]";
static const char* jkDynQueryCtrlPhysiPlanDynTbname = "DynTbname";
static const char* jkDynQueryCtrlPhysiPlanBatchProcessChild = "BatchProcessChild";
static const char* jkDynQueryCtrlPhysiPlanHasPartition = "HasPartition";
static const char* jkDynQueryCtrlPhysiPlanScanAllCols = "ScanAllCols";
static const char* jkDynQueryCtrlPhysiPlanIsSuperTable = "IsSuperTable";
static const char* jkDynQueryCtrlPhysiPlanHasLocalTag = "HasLocalTag";
static const char* jkDynQueryCtrlPhysiPlanDbName= "DbName";
static const char* jkDynQueryCtrlPhysiPlanStbName= "StbName";
static const char* jkDynQueryCtrlPhysiPlanSuid= "Suid";
static const char* jkDynQueryCtrlPhysiPlanUid= "Uid";
static const char* jkDynQueryCtrlPhysiPlanAccountId= "AccountId";
static const char* jkDynQueryCtrlPhysiPlanEpSet = "EpSet";
static const char* jkDynQueryCtrlPhysiPlanScanCols = "ScanCols";
static const char* jkDynQueryCtrlPhysiPlanRVersion = "RVersion";
static const char* jkDynQueryCtrlPhysiPlanOrgVgIds = "OrgVgIds";
static const char* jkDynQueryCtrlPhysiPlanWstartSlotId = "WstartSlotId";
static const char* jkDynQueryCtrlPhysiPlanWendSlotId = "WendSlotId";
static const char* jkDynQueryCtrlPhysiPlanWdurationSlotId = "WdurationSlotId";
static const char* jkDynQueryCtrlPhysiPlanTargets = "Targets";
static const char* jkDynQueryCtrlPhysiPlanIsVstb = "IsVstb";
static const char* jkDynQueryCtrlPhysiPlanStateExtendOption = "StateExtendOption";
static const char* jkDynQueryCtrlPhysiPlanTagFilterCond = "TagFilterCond";
static const char* jkDynQueryCtrlPhysiPlanRefTagCols = "RefTagCols";
static const char* jkDynQueryCtrlPhysiPlanTagRefSourceSuid = "TagRefSourceSuid";
static const char* jkDynQueryCtrlPhysiPlanTagRefSourceColId = "TagRefSourceColId";
static const char* jkDynQueryCtrlPhysiPlanTagRefSourceColType = "TagRefSourceColType";
static const char* jkDynQueryCtrlPhysiPlanTagRefTerminalColName = "TagRefTerminalColName";


static int32_t physiDynQueryCtrlNodeToJson(const void* pObj, SJson* pJson) {
  const SDynQueryCtrlPhysiNode* pNode = (const SDynQueryCtrlPhysiNode*)pObj;

  int32_t code = physicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanQueryType, pNode->qType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    switch (pNode->qType) {
      case DYN_QTYPE_STB_HASH: {
        code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanBatchFetch, pNode->stbJoin.batchFetch);
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanVgSlot0, pNode->stbJoin.vgSlot[0]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanVgSlot1, pNode->stbJoin.vgSlot[1]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanUidSlot0, pNode->stbJoin.uidSlot[0]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanUidSlot1, pNode->stbJoin.uidSlot[1]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanSrcScan0, pNode->stbJoin.srcScan[0]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanSrcScan1, pNode->stbJoin.srcScan[1]);
        }
        break;
      }
      case DYN_QTYPE_VTB_WINDOW: {
        code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanWstartSlotId, pNode->vtbWindow.wstartSlotId);
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanWendSlotId, pNode->vtbWindow.wendSlotId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanWdurationSlotId, pNode->vtbWindow.wdurationSlotId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = nodeListToJson(pJson, jkDynQueryCtrlPhysiPlanTargets, pNode->vtbWindow.pTargets);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanIsVstb, pNode->vtbWindow.isVstb);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanStateExtendOption, pNode->vtbWindow.extendOption);
        }
        // do not break
      }
      case DYN_QTYPE_VTB_TS_SCAN:
      case DYN_QTYPE_VTB_INTERVAL:
      case DYN_QTYPE_VTB_AGG:
      case DYN_QTYPE_VTB_SCAN: {
        code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanBatchProcessChild, pNode->vtbScan.batchProcessChild);
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanScanAllCols, pNode->vtbScan.scanAllCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanIsSuperTable, pNode->vtbScan.isSuperTable);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanHasLocalTag, pNode->vtbScan.hasLocalTag);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddStringToObject(pJson, jkDynQueryCtrlPhysiPlanDbName, pNode->vtbScan.dbName);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddStringToObject(pJson, jkDynQueryCtrlPhysiPlanStbName, pNode->vtbScan.tbName);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanSuid, pNode->vtbScan.suid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanUid, pNode->vtbScan.uid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanRVersion, pNode->vtbScan.rversion);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanAccountId, pNode->vtbScan.accountId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddObject(pJson, jkDynQueryCtrlPhysiPlanEpSet, epSetToJson, &pNode->vtbScan.mgmtEpSet);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = nodeListToJson(pJson, jkDynQueryCtrlPhysiPlanScanCols, pNode->vtbScan.pScanCols);
        }
        if (code == TSDB_CODE_SUCCESS && pNode->vtbScan.numValueCols) {
          code = tjsonAddIntegerToObject(pJson, "NumValueCols", pNode->vtbScan.numValueCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = nodeListToJson(pJson, jkDynQueryCtrlPhysiPlanOrgVgIds, pNode->vtbScan.pOrgVgIds);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanHasPartition, pNode->vtbScan.hasPartition);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddObject(pJson, jkDynQueryCtrlPhysiPlanTagFilterCond, nodeToJson, pNode->vtbScan.pTagFilterCond);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = nodeListToJson(pJson, jkDynQueryCtrlPhysiPlanRefTagCols, pNode->vtbScan.pRefTagCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanTagRefSourceSuid, pNode->vtbScan.tagRefSourceSuid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanTagRefSourceColId, pNode->vtbScan.tagRefSourceColId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddIntegerToObject(pJson, jkDynQueryCtrlPhysiPlanTagRefSourceColType, pNode->vtbScan.tagRefSourceColType);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddStringToObject(pJson, jkDynQueryCtrlPhysiPlanTagRefTerminalColName, pNode->vtbScan.tagRefTerminalColName);
        }
        break;
      }
      default:
        return TSDB_CODE_INVALID_PARA;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDynQueryCtrlPhysiPlanDynTbname, pNode->dynTbname);
  }
  return code;
}

static int32_t jsonToPhysiDynQueryCtrlNode(const SJson* pJson, void* pObj) {
  SDynQueryCtrlPhysiNode* pNode = (SDynQueryCtrlPhysiNode*)pObj;

  int32_t code = jsonToPhysicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanQueryType, pNode->qType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    switch (pNode->qType) {
      case DYN_QTYPE_STB_HASH: {
        tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanQueryType, pNode->qType, code);
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanBatchFetch, &pNode->stbJoin.batchFetch);
        }
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanVgSlot0, pNode->stbJoin.vgSlot[0], code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanVgSlot1, pNode->stbJoin.vgSlot[1], code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanUidSlot0, pNode->stbJoin.uidSlot[0], code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanUidSlot1, pNode->stbJoin.uidSlot[1], code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanSrcScan0, &pNode->stbJoin.srcScan[0]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanSrcScan1, &pNode->stbJoin.srcScan[1]);
        }
        break;
      }
      case DYN_QTYPE_VTB_WINDOW: {
        tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanWstartSlotId, pNode->vtbWindow.wstartSlotId, code);
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanWendSlotId, pNode->vtbWindow.wendSlotId, code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanWdurationSlotId, pNode->vtbWindow.wdurationSlotId, code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = jsonToNodeList(pJson, jkDynQueryCtrlPhysiPlanTargets, &pNode->vtbWindow.pTargets);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanIsVstb, &pNode->vtbWindow.isVstb);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetIntValue(pJson, jkDynQueryCtrlPhysiPlanStateExtendOption, (int32_t*)&pNode->vtbWindow.extendOption);
        }
        // do not break
      }
      case DYN_QTYPE_VTB_TS_SCAN:
      case DYN_QTYPE_VTB_INTERVAL:
      case DYN_QTYPE_VTB_AGG:
      case DYN_QTYPE_VTB_SCAN: {
        code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanBatchProcessChild, &pNode->vtbScan.batchProcessChild);
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanScanAllCols, &pNode->vtbScan.scanAllCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanIsSuperTable, &pNode->vtbScan.isSuperTable);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanHasLocalTag, &pNode->vtbScan.hasLocalTag);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetStringValue1(pJson, jkDynQueryCtrlPhysiPlanDbName, pNode->vtbScan.dbName,
                                      sizeof(pNode->vtbScan.dbName));
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetStringValue1(pJson, jkDynQueryCtrlPhysiPlanStbName, pNode->vtbScan.tbName,
                                      sizeof(pNode->vtbScan.tbName));
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetUBigIntValue(pJson, jkDynQueryCtrlPhysiPlanSuid, &pNode->vtbScan.suid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetUBigIntValue(pJson, jkDynQueryCtrlPhysiPlanUid, &pNode->vtbScan.uid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetIntValue(pJson, jkDynQueryCtrlPhysiPlanRVersion, &pNode->vtbScan.rversion);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetIntValue(pJson, jkDynQueryCtrlPhysiPlanAccountId, &pNode->vtbScan.accountId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonToObject(pJson, jkDynQueryCtrlPhysiPlanEpSet, jsonToEpSet, &pNode->vtbScan.mgmtEpSet);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = jsonToNodeList(pJson, jkDynQueryCtrlPhysiPlanScanCols, &pNode->vtbScan.pScanCols);
        }
        if (code == TSDB_CODE_SUCCESS) {
          code = tjsonGetIntValue(pJson, "NumValueCols", &pNode->vtbScan.numValueCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = jsonToNodeList(pJson, jkDynQueryCtrlPhysiPlanOrgVgIds, &pNode->vtbScan.pOrgVgIds);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanHasPartition, &pNode->vtbScan.hasPartition);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = jsonToNodeObject(pJson, jkDynQueryCtrlPhysiPlanTagFilterCond, &pNode->vtbScan.pTagFilterCond);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = jsonToNodeList(pJson, jkDynQueryCtrlPhysiPlanRefTagCols, &pNode->vtbScan.pRefTagCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetUBigIntValue(pJson, jkDynQueryCtrlPhysiPlanTagRefSourceSuid, &pNode->vtbScan.tagRefSourceSuid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanTagRefSourceColId, pNode->vtbScan.tagRefSourceColId, code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          tjsonGetNumberValue(pJson, jkDynQueryCtrlPhysiPlanTagRefSourceColType, pNode->vtbScan.tagRefSourceColType, code);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonGetStringValue2(pJson, jkDynQueryCtrlPhysiPlanTagRefTerminalColName, pNode->vtbScan.tagRefTerminalColName, sizeof(pNode->vtbScan.tagRefTerminalColName));
        }
        break;
      }
      default:
        return TSDB_CODE_INVALID_PARA;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDynQueryCtrlPhysiPlanDynTbname, &pNode->dynTbname);
  }
  return code;
}

static const char* jkQueryNodeAddrId = "Id";
static const char* jkQueryNodeAddrInUse = "InUse";
static const char* jkQueryNodeAddrNumOfEps = "NumOfEps";
static const char* jkQueryNodeAddrEps = "Eps";

static int32_t queryNodeAddrToJson(const void* pObj, SJson* pJson) {
  const SQueryNodeAddr* pNode = (const SQueryNodeAddr*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkQueryNodeAddrId, pNode->nodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkQueryNodeAddrInUse, pNode->epSet.inUse);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkQueryNodeAddrNumOfEps, pNode->epSet.numOfEps);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddArray(pJson, jkQueryNodeAddrEps, epToJson, pNode->epSet.eps, sizeof(SEp), pNode->epSet.numOfEps);
  }

  return code;
}

static int32_t jsonToQueryNodeAddr(const SJson* pJson, void* pObj) {
  SQueryNodeAddr* pNode = (SQueryNodeAddr*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkQueryNodeAddrId, &pNode->nodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkQueryNodeAddrInUse, &pNode->epSet.inUse);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkQueryNodeAddrNumOfEps, &pNode->epSet.numOfEps);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToArray(pJson, jkQueryNodeAddrEps, jsonToEp, pNode->epSet.eps, sizeof(SEp));
  }

  return code;
}

static const char* jkColOtableName = "colOtableName";
static const char* jkColVtableId = "colVtableId";
static int32_t     colIdNameToJson(const void* pObj, SJson* pJson) {
  const SColIdName* pCol = (const SColIdName*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkColVtableId, pCol->colId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColOtableName, pCol->colName);
  }

  return code;
}

static const char* jkOtableHashSize = "otbHashSize";
static const char* jkOtableHashKV = "otbHashKeyValue";
static const char* jkOtableHashName = "otbHashName";
static const char* jkOtableHashValue = "otbHashValue";
static int32_t     oTableHashToJson(const void* pObj, SJson* pJson) {
  const SSHashObj* pHash = (const SSHashObj*)pObj;
  int32_t          code = tjsonAddIntegerToObject(pJson, jkOtableHashSize, tSimpleHashGetSize(pHash));
  if (code) {
    return code;
  }

  SJson* pJsonArray = tjsonAddArrayToObject(pJson, jkOtableHashKV);
  if (NULL == pJsonArray) {
    return terrno;
  }

  int32_t  iter = 0;
  SArray** pCols = NULL;
  char*    pKey = NULL;
  void*    p = NULL;
  while (NULL != (p = tSimpleHashIterate(pHash, p, &iter))) {
    pKey = (char*)tSimpleHashGetKey(p, NULL);
    pCols = (SArray**)p;
    SJson* pJobj = tjsonCreateObject();
    if (pJobj == NULL) {
      return terrno;
    }
    code = tjsonAddStringToObject(pJobj, jkOtableHashName, pKey);
    if (code) {
      return code;
    }
    code = tjsonAddArray(pJobj, jkOtableHashValue, colIdNameToJson, TARRAY_GET_ELEM(*pCols, 0), sizeof(SColIdName),
                             taosArrayGetSize(*pCols));
    if (code) {
      return code;
    }
    code = tjsonAddItemToArray(pJsonArray, pJobj);
    if (code) {
      return code;
    }
  }

  return code;
}

static const char* jkVtablesHashSize = "vtbHashSize";
static const char* jkVtablesHashKV = "vtbHashKeyValue";
static const char* jkVtablesVuid = "vtbHashVuid";
static const char* jkVtablesVValue = "vtbHashVValue";
static int32_t     vtablesHashToJson(const void* pObj, SJson* pJson) {
  const SSHashObj* pHash = (const SSHashObj*)pObj;
  int32_t          code = tjsonAddIntegerToObject(pJson, jkVtablesHashSize, tSimpleHashGetSize(pHash));
  if (code) {
    return code;
  }

  SJson* pJsonArray = tjsonAddArrayToObject(pJson, jkVtablesHashKV);
  if (NULL == pJsonArray) {
    return terrno;
  }

  int32_t     iter = 0;
  SSHashObj** pOtable = NULL;
  char*       pKey = NULL;
  void*       p = NULL;
  while (NULL != (p = tSimpleHashIterate(pHash, p, &iter))) {
    pKey = (char*)tSimpleHashGetKey(p, NULL);
    pOtable = (SSHashObj**)p;
    SJson* pJobj = tjsonCreateObject();
    if (pJobj == NULL) {
      return terrno;
    }
    code = tjsonAddIntegerToObject(pJobj, jkVtablesVuid, *(uint64_t*)((int32_t*)pKey + 1));
    if (code) {
      return code;
    }
    code = tjsonAddObject(pJobj, jkVtablesVValue, oTableHashToJson, *pOtable);
    if (code) {
      return code;
    }
    code = tjsonAddItemToArray(pJsonArray, pJobj);
    if (code) {
      return code;
    }
  }

  return code;
}

static const char* jkSubplanId = "Id";
static const char* jkSubplanType = "SubplanType";
static const char* jkSubplanMsgType = "MsgType";
static const char* jkSubplanLevel = "Level";
static const char* jkSubplanDbFName = "DbFName";
static const char* jkSubplanParent = "Parent";
static const char* jkSubplanChildren = "Child";
static const char* jkSubplanUser = "User";
static const char* jkSubplanNodeAddr = "NodeAddr";
static const char* jkSubplanExecNodeTableNum = "ExecNodeTableNum";
static const char* jkSubplanRootNode = "RootNode";
static const char* jkSubplanDataSink = "DataSink";
static const char* jkSubplanSubQ = "SubQ";
static const char* jkSubplanTagCond = "TagCond";
static const char* jkSubplanTagIndexCond = "TagIndexCond";
static const char* jkSubplanVTables = "VTables";
static const char* jkSubplanShowRewrite = "ShowRewrite";
static const char* jkSubplanRowsThreshold = "RowThreshold";
static const char* jkSubplanDynamicRowsThreshold = "DyRowThreshold";
static const char* jkSubplanIsView = "IsView";
static const char* jkSubplanIsAudit = "IsAudit";
static const char* jkSubplanDynTbname = "DynTbname";
static const char* jkSubplanProcessOneBlock = "ProcessOneBlock";
static const char* jkSubplanStreamSubquery = "StreamSubquery";
static const char* jkSubplanStreamRunnerDeploys = "StreamRunnerDeploys";
static const char* jkSubplanStreamRunnerReplicas = "StreamRunnerReplicas";
static const char* jkSubplanStreamScalarSubquery = "StreamScalarSubquery";
static const char* jkSubplanDelayFreeTask = "DelayFreeTask";
static const char* jkSubplanRequiresAncestorContext = "RequiresAncestorContext";
static const char* jkSubplanInheritedMultiGroupJoin = "InheritedMultiGroupJoin";
static const char* jkSubplanLocalBlockExchange = "LocalBlockExchange";
static const char* jkSubplanExecOnChildNode = "ExecOnChildNode";
static const char* jkSubplanUserAppId = "UserAppId";
static const char* jkSubplanParaExec = "ParaExecution";
static const char* jkSubplanParaEnabled = "Enabled";
static const char* jkSubplanParaForce = "Force";
static const char* jkSubplanParaInputType = "InputType";
static const char* jkSubplanParaInputMethod = "InputMethod";
static const char* jkSubplanParaMaxCount = "MaxCount";
static const char* jkSubplanParaServerSelectDimension = "ServerSelectDimension";
static const char* jkSubplanParaServerSelectOutputMode = "ServerSelectOutputMode";
static const char* jkSubplanParaAllowAdjust = "AllowAdjust";
static const char* jkSubplanParaForceDownstreamSameNode = "ForceDownstreamSameNode";
static const char* jkSubplanParaOutputMode = "OutputMode";
static const char* jkSubplanParaFetchMode = "FetchMode";
static const char* jkSubplanParaLocalMergeScope = "LocalMergeScope";
static const char* jkSubplanParaLocalMergeRole = "LocalMergeRole";
static const char* jkSubplanParaLocalMergeFunctionId = "LocalMergeFunctionId";
static const char* jkSubplanParaLocalMergeReducerId = "LocalMergeReducerId";
static const char* jkSubplanParaLocalMergeRangeType = "LocalMergeRangeType";
static const char* jkSubplanParaLocalMergeRangeVersion = "LocalMergeRangeVersion";
static const char* jkSubplanParaLocalMergeRangeBegin = "LocalMergeRangeBegin";
static const char* jkSubplanParaLocalMergeRangeEnd = "LocalMergeRangeEnd";
static const char* jkSubplanParaGroupKeySlots = "GroupKeySlots";
static const char* jkSubplanParaSelfOutputValid = "SelfOutputValid";
static const char* jkSubplanParaSelfOutputMode = "SelfOutputMode";
static const char* jkSubplanParaSelfOutputShardCount = "SelfOutputShardCount";
static const char* jkSubplanParaDurationDimension = "DurationDimension";
static const char* jkSubplanParaFileSetDimension = "FileSetDimension";
static const char* jkSubplanParaFileDurationMs = "FileDurationMs";
static const char* jkSubplanParaOutputDimValid = "OutputDimValid";
static const char* jkSubplanParaOutputDimType = "OutputDimType";
static const char* jkSubplanParaOutputDimColumns = "OutputDimColumns";
static const char* jkSubplanParaParentSuggestValid = "ParentSuggestValid";
static const char* jkSubplanParaParentSuggestType = "ParentSuggestType";
static const char* jkSubplanParaParentSuggestColumns = "ParentSuggestColumns";
static const char* jkSubplanParaIsRoot = "IsRoot";
static const char* jkSubplanParaReplayOutput = "ReplayOutput";
static const char* jkSubplanParaDurationTimeSplit = "DurationTimeSplit";



static int32_t paraGroupKeySlotToJson(const void* pObj, SJson* pJson) {
  const int16_t* pSlotId = pObj;
  return tjsonAddIntegerToObject(pJson, "SlotId", *pSlotId);
}

static int32_t jsonToParaGroupKeySlot(const SJson* pJson, void* pObj) {
  return tjsonGetSmallIntValue(pJson, "SlotId", pObj);
}

static void paraOutputDimColumnsToStr(const SOutputDimSuggest* pDim, char* buf, size_t cap) {
  size_t off = 0;
  if (buf == NULL || cap == 0) return;
  buf[0] = '\0';
  for (int32_t i = 0; i < pDim->numColumns && i < PARA_OUTPUT_DIM_MAX_COLUMNS; ++i) {
    int32_t n = snprintf(buf + off, cap - off, i == 0 ? "%d" : ",%d", (int)pDim->columns[i]);
    if (n < 0 || (size_t)n >= cap - off) {
      buf[cap - 1] = '\0';
      return;
    }
    off += (size_t)n;
  }
}

static int32_t paraOutputDimFromStr(const char* str, SOutputDimSuggest* pDim) {
  pDim->numColumns = 0;
  if (str == NULL || str[0] == '\0') return TSDB_CODE_SUCCESS;
  const char* p = str;
  while (*p != '\0' && pDim->numColumns < PARA_OUTPUT_DIM_MAX_COLUMNS) {
    char* end = NULL;
    int64_t v = taosStr2Int64(p, &end, 10);
    if (end == p) return TSDB_CODE_INVALID_PARA;
    pDim->columns[pDim->numColumns++] = (int16_t)v;
    if (*end == ',') {
      p = end + 1;
    } else if (*end == '\0') {
      break;
    } else {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t paraExecDescToJson(const void* pObj, SJson* pJson) {
  const SParaExecDesc* pPara = (const SParaExecDesc*)pObj;
  int32_t code = tjsonAddBoolToObject(pJson, jkSubplanParaEnabled, pPara->enabled);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddBoolToObject(pJson, jkSubplanParaForce, pPara->force);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaInputType, pPara->inputType);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaInputMethod, pPara->inputMethod);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaMaxCount, pPara->maxParaCount);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaServerSelectDimension, pPara->serverSelectDimension);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaServerSelectOutputMode, pPara->serverSelectOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddBoolToObject(pJson, jkSubplanParaAllowAdjust, pPara->allowAdjust);
  if (TSDB_CODE_SUCCESS == code && pPara->forceDownstreamSameNode) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaForceDownstreamSameNode, pPara->forceDownstreamSameNode);
  }
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaOutputMode, pPara->outputMode);
  if (TSDB_CODE_SUCCESS == code && pPara->selfOutputValid) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaSelfOutputValid, pPara->selfOutputValid);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkSubplanParaSelfOutputMode, pPara->selfOutputMode);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkSubplanParaSelfOutputShardCount, pPara->selfOutputShardCount);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pPara->durationDimension) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaDurationDimension, pPara->durationDimension);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddIntegerToObject(pJson, jkSubplanParaFileDurationMs, pPara->fileDurationMs);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pPara->fileSetDimension) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaFileSetDimension, pPara->fileSetDimension);
  }
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaFetchMode, pPara->fetchMode);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeScope, pPara->localMergeScope);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeRole, pPara->localMergeRole);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeFunctionId, pPara->localMergeFunctionId);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeReducerId, pPara->localMergeReducerId);
  if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeRangeType, pPara->localMergeRange.type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeRangeVersion, pPara->localMergeRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeRangeBegin,
                                     pPara->localMergeRange.range.timeRange.begin);
    } else {
      code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeRangeBegin,
                                     pPara->localMergeRange.range.ordinal.begin);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeRangeEnd,
                                     pPara->localMergeRange.range.timeRange.endExclusive);
    } else {
      code = tjsonAddIntegerToObject(pJson, jkSubplanParaLocalMergeRangeEnd,
                                     pPara->localMergeRange.range.ordinal.end);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pPara->pGroupKeySlots) {
    code = tjsonAddTArray(pJson, jkSubplanParaGroupKeySlots, paraGroupKeySlotToJson, pPara->pGroupKeySlots);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->outputDimValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimColumnsToStr(&pPara->outputDim, cols, sizeof(cols));
    code = tjsonAddBoolToObject(pJson, jkSubplanParaOutputDimValid, true);
    if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaOutputDimType, pPara->outputDim.type);
    if (TSDB_CODE_SUCCESS == code) code = tjsonAddStringToObject(pJson, jkSubplanParaOutputDimColumns, cols);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->parentParaSuggestValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimColumnsToStr(&pPara->parentParaSuggest, cols, sizeof(cols));
    code = tjsonAddBoolToObject(pJson, jkSubplanParaParentSuggestValid, true);
    if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, jkSubplanParaParentSuggestType, pPara->parentParaSuggest.type);
    if (TSDB_CODE_SUCCESS == code) code = tjsonAddStringToObject(pJson, jkSubplanParaParentSuggestColumns, cols);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->isRoot) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaIsRoot, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->replayOutput) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaReplayOutput, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->durationTimeSplit) {
    code = tjsonAddBoolToObject(pJson, jkSubplanParaDurationTimeSplit, true);
  }
  return code;
}

static int32_t jsonToParaExecDesc(const SJson* pJson, void* pObj) {
  SParaExecDesc* pPara = (SParaExecDesc*)pObj;
  int32_t code = tjsonGetBoolValue(pJson, jkSubplanParaEnabled, &pPara->enabled);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetBoolValue(pJson, jkSubplanParaForce, &pPara->force);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaInputType, (int32_t*)&pPara->inputType);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaInputMethod, (int32_t*)&pPara->inputMethod);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaMaxCount, &pPara->maxParaCount);
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaServerSelectDimension)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaServerSelectDimension, &pPara->serverSelectDimension);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaServerSelectOutputMode)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaServerSelectOutputMode, &pPara->serverSelectOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetBoolValue(pJson, jkSubplanParaAllowAdjust, &pPara->allowAdjust);
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaForceDownstreamSameNode)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaForceDownstreamSameNode, &pPara->forceDownstreamSameNode);
  }
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaOutputMode, (int32_t*)&pPara->outputMode);
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaSelfOutputValid)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaSelfOutputValid, &pPara->selfOutputValid);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonGetIntValue(pJson, jkSubplanParaSelfOutputMode, (int32_t*)&pPara->selfOutputMode);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonGetIntValue(pJson, jkSubplanParaSelfOutputShardCount, &pPara->selfOutputShardCount);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaDurationDimension)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaDurationDimension, &pPara->durationDimension);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonGetBigIntValue(pJson, jkSubplanParaFileDurationMs, &pPara->fileDurationMs);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaFileSetDimension)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaFileSetDimension, &pPara->fileSetDimension);
  }
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaFetchMode, (int32_t*)&pPara->fetchMode);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaLocalMergeScope, (int32_t*)&pPara->localMergeScope);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaLocalMergeRole, (int32_t*)&pPara->localMergeRole);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaLocalMergeFunctionId, &pPara->localMergeFunctionId);
  if (TSDB_CODE_SUCCESS == code) code = tjsonGetIntValue(pJson, jkSubplanParaLocalMergeReducerId, &pPara->localMergeReducerId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSubplanParaLocalMergeRangeType, (int32_t*)&pPara->localMergeRange.type);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkSubplanParaLocalMergeRangeVersion, &pPara->localMergeRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tjsonGetBigIntValue(pJson, jkSubplanParaLocalMergeRangeBegin,
                                 &pPara->localMergeRange.range.timeRange.begin);
    } else {
      code = tjsonGetIntValue(pJson, jkSubplanParaLocalMergeRangeBegin,
                              &pPara->localMergeRange.range.ordinal.begin);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tjsonGetBigIntValue(pJson, jkSubplanParaLocalMergeRangeEnd,
                                 &pPara->localMergeRange.range.timeRange.endExclusive);
    } else {
      code = tjsonGetIntValue(pJson, jkSubplanParaLocalMergeRangeEnd,
                              &pPara->localMergeRange.range.ordinal.end);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaGroupKeySlots)) {
    code = tjsonToTArray(pJson, jkSubplanParaGroupKeySlots, jsonToParaGroupKeySlot, &pPara->pGroupKeySlots,
                         sizeof(int16_t));
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaOutputDimValid)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaOutputDimValid, &pPara->outputDimValid);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonGetIntValue(pJson, jkSubplanParaOutputDimType, (int32_t*)&pPara->outputDim.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
      code = tjsonGetStringValue1(pJson, jkSubplanParaOutputDimColumns, cols, sizeof(cols));
      if (TSDB_CODE_SUCCESS == code) code = paraOutputDimFromStr(cols, &pPara->outputDim);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaParentSuggestValid)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaParentSuggestValid, &pPara->parentParaSuggestValid);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonGetIntValue(pJson, jkSubplanParaParentSuggestType, (int32_t*)&pPara->parentParaSuggest.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
      code = tjsonGetStringValue1(pJson, jkSubplanParaParentSuggestColumns, cols, sizeof(cols));
      if (TSDB_CODE_SUCCESS == code) code = paraOutputDimFromStr(cols, &pPara->parentParaSuggest);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaIsRoot)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaIsRoot, &pPara->isRoot);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaReplayOutput)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaReplayOutput, &pPara->replayOutput);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaDurationTimeSplit)) {
    code = tjsonGetBoolValue(pJson, jkSubplanParaDurationTimeSplit, &pPara->durationTimeSplit);
  }
  return code;
}

static int32_t subqueryDependencyToJson(const void* pObj, SJson* pJson) {
  return tjsonAddIntegerToObject(pJson, "SubqueryId", *(const int32_t*)pObj);
}

static int32_t jsonToSubqueryDependency(const SJson* pJson, void* pObj) {
  return tjsonGetIntValue(pJson, "SubqueryId", (int32_t*)pObj);
}

static int32_t subplanToJson(const void* pObj, SJson* pJson) {
  const SSubplan* pNode = (const SSubplan*)pObj;

  int32_t code = tjsonAddObject(pJson, jkSubplanId, subplanIdToJson, &pNode->id);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanType, pNode->subplanType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanMsgType, pNode->msgType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanLevel, pNode->level);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkSubplanDbFName, pNode->dbFName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkSubplanUser, pNode->user);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSubplanNodeAddr, queryNodeAddrToJson, &pNode->execNode);
  }
  if (TSDB_CODE_SUCCESS == code && 0 != pNode->execNodeStat.tableNum) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanExecNodeTableNum, pNode->execNodeStat.tableNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSubplanChildren, pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSubplanRootNode, nodeToJson, pNode->pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSubplanDataSink, nodeToJson, pNode->pDataSink);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSubplanSubQ, pNode->pSubQ);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSubplanTagCond, nodeToJson, pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSubplanTagIndexCond, nodeToJson, pNode->pTagIndexCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSubplanParaExec, paraExecDescToJson, &pNode->para);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSubplanVTables, vtablesHashToJson, pNode->pVTables);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanShowRewrite, pNode->showRewrite);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanIsView, pNode->isView);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanIsAudit, pNode->isAudit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanRowsThreshold, pNode->rowsThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanDynamicRowsThreshold, pNode->dynamicRowThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanDynTbname, pNode->dynTbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSubplanProcessOneBlock, pNode->processOneBlock);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamRunnerDeploys > 0) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanStreamRunnerDeploys, pNode->streamRunnerDeploys);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamRunnerReplicas > 0) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanStreamRunnerReplicas, pNode->streamRunnerReplicas);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamSubquery) {
    code = tjsonAddBoolToObject(pJson, jkSubplanStreamSubquery, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamScalarSubquery) {
    code = tjsonAddBoolToObject(pJson, jkSubplanStreamScalarSubquery, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->delayFreeTask) {
    code = tjsonAddBoolToObject(pJson, jkSubplanDelayFreeTask, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->requiresAncestorContext) {
    code = tjsonAddBoolToObject(pJson, jkSubplanRequiresAncestorContext, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->inheritedMultiGroupJoin) {
    code = tjsonAddBoolToObject(pJson, jkSubplanInheritedMultiGroupJoin, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->localBlockExchange) {
    code = tjsonAddBoolToObject(pJson, jkSubplanLocalBlockExchange, pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->execOnChildNode) {
    code = tjsonAddBoolToObject(pJson, jkSubplanExecOnChildNode, pNode->execOnChildNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkSubplanUserAppId, pNode->userAppId);
  }

  if (TSDB_CODE_SUCCESS == code && pNode->subqueryDepsKnown) {
    code = tjsonAddBoolToObject(pJson, "SubqueryDepsKnown", true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddTArray(pJson, "SubqueryDependencies", subqueryDependencyToJson, pNode->pSubqueryDeps);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "CharsetName", pNode->charsetName);
  }
  return code;
}

static int32_t jsonToOtableCols(const SJson* pJson, void* pObj) {
  SArray**   pCols = (SArray**)pObj;
  SColIdName col;
  char       colName[TSDB_COL_NAME_LEN];
  int32_t    code = 0;
  int32_t    colNum = tjsonGetArraySize(pJson);
  *pCols = taosArrayInit(colNum, sizeof(SColIdName));
  if (NULL == *pCols) {
    return terrno;
  }
  for (int32_t i = 0; i < colNum; ++i) {
    SJson* pCol = tjsonGetArrayItem(pJson, i);
    code = tjsonGetSmallIntValue(pCol, jkColVtableId, &col.colId);
    if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
    code = tjsonGetStringValue1(pCol, jkColOtableName, colName, sizeof(colName));
    if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
    col.colName = taosStrdup(colName);
    if (NULL == col.colName) {
      return terrno;
    }
    if (NULL == taosArrayPush(*pCols, &col)) {
      return terrno;
    }
  }

  return code;
}

static int32_t jsonToOtableHash(const SJson* pJson, void* pObj) {
  SSHashObj** pHash = (SSHashObj**)pObj;
  int32_t     hashSize = 0;
  int32_t     code = tjsonGetIntValue(pJson, jkOtableHashSize, &hashSize);
  if (TSDB_CODE_SUCCESS == code && hashSize > 0) {
    *pHash = tSimpleHashInit(hashSize, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    if (NULL == *pHash) {
      return terrno;
    }
    tSimpleHashSetFreeFp(*pHash, tFreeStreamVtbOtbInfo);

    SJson *ovalues = tjsonGetObjectItem(pJson, jkOtableHashKV);
    if (ovalues == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
    char    tbName[TSDB_TABLE_NAME_LEN];
    SArray* pCols = NULL;
    for (int32_t d = 0; d < hashSize; ++d) {
      SJson* okeyValue = tjsonGetArrayItem(ovalues, d);
      if (okeyValue == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;

      code = tjsonGetStringValue1(okeyValue, jkOtableHashName, tbName, sizeof(tbName));
      if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
      SJson* ovalue = tjsonGetObjectItem(okeyValue, jkOtableHashValue);
      code = jsonToOtableCols(ovalue, &pCols);
      if (code < 0) return code;
      code = tSimpleHashPut(*pHash, tbName, strlen(tbName) + 1, &pCols, POINTER_BYTES);
      if (code < 0) return code;
    }
  }

  return code;
}

static int32_t jsonToVtablesHash(const SJson* pJson, void* pObj) {
  SSHashObj** pHash = (SSHashObj**)pObj;
  int32_t     hashSize = 0;
  int32_t     code = tjsonGetIntValue(pJson, jkVtablesHashSize, &hashSize);
  if (TSDB_CODE_SUCCESS == code && hashSize > 0) {
    *pHash = tSimpleHashInit(hashSize, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    if (NULL == *pHash) {
      return terrno;
    }
    tSimpleHashSetFreeFp(*pHash, tFreeStreamVtbVtbInfo);
    SJson* vvalues = tjsonGetObjectItem(pJson, jkVtablesHashKV);
    if (vvalues == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
    uint64_t   vuid = 0;
    SSHashObj* pOtable = NULL;
    for (int32_t d = 0; d < hashSize; ++d) {
      SJson* vkeyValue = tjsonGetArrayItem(vvalues, d);
      if (vkeyValue == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;

      code = tjsonGetUBigIntValue(vkeyValue, jkVtablesVuid, &vuid);
      if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
      SJson* vvalue = tjsonGetObjectItem(vkeyValue, jkVtablesVValue);
      code = jsonToOtableHash(vvalue, &pOtable);
      if (code < 0) return code;
      code = tSimpleHashPut(*pHash, &vuid, sizeof(vuid), &pOtable, POINTER_BYTES);
      if (code < 0) return code;
    }
  }

  return code;
}

static int32_t jsonToSubplan(const SJson* pJson, void* pObj) {
  if (tjsonGetObjectItem(pJson, "CharsetName") != NULL) {
    TAOS_CHECK_RETURN(tjsonGetStringValue1(pJson, "CharsetName", ((SSubplan*)pObj)->charsetName, sizeof(((SSubplan*)pObj)->charsetName)));
  }
  SSubplan* pNode = (SSubplan*)pObj;

  int32_t code = tjsonToObject(pJson, jkSubplanId, jsonToSubplanId, &pNode->id);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkSubplanType, pNode->subplanType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSubplanMsgType, &pNode->msgType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSubplanLevel, &pNode->level);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkSubplanDbFName, pNode->dbFName, sizeof(pNode->dbFName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkSubplanUser, pNode->user, sizeof(pNode->user));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkSubplanNodeAddr, jsonToQueryNodeAddr, &pNode->execNode);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanExecNodeTableNum)) {
    code = tjsonGetIntValue(pJson, jkSubplanExecNodeTableNum, &pNode->execNodeStat.tableNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSubplanChildren, &pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSubplanRootNode, (SNode**)&pNode->pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSubplanDataSink, (SNode**)&pNode->pDataSink);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSubplanSubQ, &pNode->pSubQ);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSubplanTagCond, (SNode**)&pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSubplanTagIndexCond, (SNode**)&pNode->pTagIndexCond);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanParaExec)) {
    code = tjsonToObject(pJson, jkSubplanParaExec, jsonToParaExecDesc, &pNode->para);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkSubplanVTables, jsonToVtablesHash, &pNode->pVTables);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSubplanShowRewrite, &pNode->showRewrite);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSubplanIsView, &pNode->isView);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSubplanIsAudit, &pNode->isAudit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkSubplanRowsThreshold, &pNode->rowsThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSubplanDynamicRowsThreshold, &pNode->dynamicRowThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pChild = NULL;
    FOREACH(pChild, pNode->pChildren) {
      if (nodeType(pChild) == QUERY_NODE_PHYSICAL_SUBPLAN) {
        SSubplan* pSubplan = (SSubplan*)pChild;
        code = nodesListMakeAppend(&pSubplan->pParents, (SNode*)pNode);
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSubplanDynTbname, &pNode->dynTbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSubplanProcessOneBlock, &pNode->processOneBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->delayFreeTask = false;
    if (NULL != tjsonGetObjectItem(pJson, jkSubplanDelayFreeTask)) {
      code = tjsonGetBoolValue(pJson, jkSubplanDelayFreeTask, &pNode->delayFreeTask);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->requiresAncestorContext = false;
    if (NULL != tjsonGetObjectItem(pJson, jkSubplanRequiresAncestorContext)) {
      code = tjsonGetBoolValue(pJson, jkSubplanRequiresAncestorContext, &pNode->requiresAncestorContext);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->inheritedMultiGroupJoin = false;
    if (NULL != tjsonGetObjectItem(pJson, jkSubplanInheritedMultiGroupJoin)) {
      code = tjsonGetBoolValue(pJson, jkSubplanInheritedMultiGroupJoin, &pNode->inheritedMultiGroupJoin);
    }
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkSubplanStreamRunnerDeploys) != NULL) {
    code = tjsonGetIntValue(pJson, jkSubplanStreamRunnerDeploys, &pNode->streamRunnerDeploys);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkSubplanStreamRunnerReplicas) != NULL) {
    code = tjsonGetIntValue(pJson, jkSubplanStreamRunnerReplicas, &pNode->streamRunnerReplicas);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkSubplanStreamSubquery) != NULL) {
    code = tjsonGetBoolValue(pJson, jkSubplanStreamSubquery, &pNode->streamSubquery);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkSubplanStreamScalarSubquery) != NULL) {
    code = tjsonGetBoolValue(pJson, jkSubplanStreamScalarSubquery, &pNode->streamScalarSubquery);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanLocalBlockExchange)) {
    code = tjsonGetBoolValue(pJson, jkSubplanLocalBlockExchange, &pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkSubplanExecOnChildNode)) {
    code = tjsonGetBoolValue(pJson, jkSubplanExecOnChildNode, &pNode->execOnChildNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkSubplanUserAppId, &pNode->userAppId);
  }

  if (TSDB_CODE_SUCCESS == code &&
      ((pNode->pNode && !isPhysiOperatorType(nodeType((SNode*)pNode->pNode))) ||
       (pNode->pDataSink && !isPhysiSinkType(nodeType((SNode*)pNode->pDataSink))) ||
       (pNode->pTagCond && !isPhysiExpr(pNode->pTagCond)) ||
       (pNode->pTagIndexCond && !isPhysiExpr(pNode->pTagIndexCond)))) {
    nodesError("invalid subplan operator, data sink, or tag condition node");
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pChild = NULL;
    FOREACH(pChild, pNode->pChildren) {
      if (nodeType(pChild) == QUERY_NODE_VALUE) {
        SValueNode* pRef = (SValueNode*)pChild;
        if (pRef->node.resType.type != TSDB_DATA_TYPE_BIGINT || !pRef->translate || pRef->isNull ||
            IS_VAL_UNSET(pRef->flag)) {
          nodesError("invalid subplan child reference value");
          return TSDB_CODE_INVALID_JSON_FORMAT;
        }
      } else if (nodeType(pChild) != QUERY_NODE_PHYSICAL_SUBPLAN) {
        nodesError("invalid subplan child node type:%d", nodeType(pChild));
        return TSDB_CODE_INVALID_JSON_FORMAT;
      }
    }
    FOREACH(pChild, pNode->pSubQ) {
      if (nodeType(pChild) != QUERY_NODE_DOWNSTREAM_SOURCE) {
        nodesError("invalid subquery source node type:%d", nodeType(pChild));
        return TSDB_CODE_INVALID_JSON_FORMAT;
      }
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, "SubqueryDepsKnown", &pNode->subqueryDepsKnown);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->subqueryDepsKnown) {
    code = tjsonToTArray(pJson, "SubqueryDependencies", jsonToSubqueryDependency,
                         &pNode->pSubqueryDeps, sizeof(int32_t));
  }
  return code;
}

static const char* jkPlanQueryId = "QueryId";
static const char* jkPlanNumOfSubplans = "NumOfSubplans";
static const char* jkPlanCountIncludesSubqueries = "CountIncludesSubqueries";
static const char* jkPlanSubplans = "Subplans";
static const char* jkPlanSubplanLevels = "SubplanLevels";
static const char* jkPlanSubplanLinks = "SubplanLinks";
static const char* jkPlanSubplanLinkParent = "Parent";
static const char* jkPlanSubplanLinkChild = "Child";
static const char* jkPlanSubQueriesNum = "SubQueriesNum";
static const char* jkPlanSubQueries = "SubQueries";
static const char* jkPlanSubQType = "SubQType";
static const char* jkPlanSubSql = "SubSql";
static const char* jkPlanExplainMode = "ExplainMode";
static const char* jkPlanExplainVerbose = "ExplainVerbose";
static const char* jkPlanExplainRatio = "ExplainRatio";
static const char* jkPlanHasFederatedScan = "HasFederatedScan";
static const char* jkPlanHasScan = "HasScan";
static const char* jkPlanParaExecution = "ParaExecution";

static int32_t subplanLevelsToJson(const SQueryPlan* pPlan, SJson* pJson) {
  SJson* pJsonLevels = tjsonAddArrayToObject(pJson, jkPlanSubplanLevels);
  if (NULL == pJsonLevels) {
    return terrno;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pLevelNode = NULL;
  FOREACH(pLevelNode, pPlan->pSubplans) {
    if (QUERY_NODE_NODE_LIST != nodeType(pLevelNode)) {
      nodesError("invalid subplan level node type %d", nodeType(pLevelNode));
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }

    SNodeList* pSubplans = ((SNodeListNode*)pLevelNode)->pNodeList;
    int32_t    subplanNum = LIST_LENGTH(pSubplans);
    SSubplan*  pShallowSubplans = NULL;
    SNodeList* pShallowList = NULL;

    if (subplanNum > 0) {
      pShallowSubplans = taosMemoryCalloc(subplanNum, sizeof(SSubplan));
      if (NULL == pShallowSubplans) {
        return terrno;
      }
      code = nodesMakeList(&pShallowList);
      if (TSDB_CODE_SUCCESS != code) {
        taosMemoryFree(pShallowSubplans);
        return code;
      }
    }

    int32_t index = 0;
    SNode*  pSubplanNode = NULL;
    FOREACH(pSubplanNode, pSubplans) {
      if (QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pSubplanNode)) {
        nodesError("invalid subplan node type %d", nodeType(pSubplanNode));
        code = TSDB_CODE_PLAN_INTERNAL_ERROR;
        break;
      }

      pShallowSubplans[index] = *(SSubplan*)pSubplanNode;
      pShallowSubplans[index].pChildren = NULL;
      pShallowSubplans[index].pParents = NULL;
      SNode* pChildNode = NULL;
      FOREACH(pChildNode, ((SSubplan*)pSubplanNode)->pChildren) {
        if (QUERY_NODE_PHYSICAL_SUBPLAN == nodeType(pChildNode)) {
          continue;
        }
        code = nodesListMakeAppend(&pShallowSubplans[index].pChildren, pChildNode);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
      }
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
      code = nodesListAppend(pShallowList, (SNode*)&pShallowSubplans[index]);
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
      ++index;
    }

    if (TSDB_CODE_SUCCESS == code) {
      SNodeListNode shallowLevel = {0};
      shallowLevel.node.type = QUERY_NODE_NODE_LIST;
      shallowLevel.pNodeList = pShallowList;
      code = tjsonAddItem(pJsonLevels, nodeToJson, (SNode*)&shallowLevel);
    }

    nodesClearList(pShallowList);
    for (int32_t i = 0; i < subplanNum; ++i) {
      nodesClearList(pShallowSubplans[i].pChildren);
    }
    taosMemoryFree(pShallowSubplans);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t subplanLinksToJson(const SQueryPlan* pPlan, SJson* pJson) {
  SJson* pJsonLinks = tjsonAddArrayToObject(pJson, jkPlanSubplanLinks);
  if (NULL == pJsonLinks) {
    return terrno;
  }

  SNode* pLevelNode = NULL;
  FOREACH(pLevelNode, pPlan->pSubplans) {
    SNode* pSubplanNode = NULL;
    FOREACH(pSubplanNode, ((SNodeListNode*)pLevelNode)->pNodeList) {
      SSubplan* pParent = (SSubplan*)pSubplanNode;
      SNode*    pChildNode = NULL;
      FOREACH(pChildNode, pParent->pChildren) {
        if (QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pChildNode)) {
          continue;
        }

        SJson* pJsonLink = tjsonCreateObject();
        if (NULL == pJsonLink) {
          return terrno;
        }
        int32_t code = tjsonAddObject(pJsonLink, jkPlanSubplanLinkParent, subplanIdToJson, &pParent->id);
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddObject(pJsonLink, jkPlanSubplanLinkChild, subplanIdToJson, &((SSubplan*)pChildNode)->id);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tjsonAddItemToArray(pJsonLinks, pJsonLink);
        }
        if (TSDB_CODE_SUCCESS != code) {
          tjsonDelete(pJsonLink);
          return code;
        }
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t extendedPlanToJson(const SQueryPlan* pPlan, SJson* pJson) {
  int32_t code = TSDB_CODE_SUCCESS;

  NODES_ERR_JRET(tjsonAddIntegerToObject(pJson, jkPlanSubQType, pPlan->subQType));
  NODES_ERR_JRET(tjsonAddIntegerToObject(pJson, jkPlanExplainMode, pPlan->explainInfo.mode));
  NODES_ERR_JRET(tjsonAddBoolToObject(pJson, jkPlanExplainVerbose, pPlan->explainInfo.verbose));
  NODES_ERR_JRET(tjsonAddDoubleToObject(pJson, jkPlanExplainRatio, pPlan->explainInfo.ratio));
  NODES_ERR_JRET(tjsonAddBoolToObject(pJson, jkPlanHasFederatedScan, pPlan->hasFederatedScan));
  NODES_ERR_JRET(tjsonAddBoolToObject(pJson, jkPlanHasScan, pPlan->hasScan));
  if (pPlan->paraExecution) {
    NODES_ERR_JRET(tjsonAddBoolToObject(pJson, jkPlanParaExecution, true));
  }
  NODES_ERR_JRET(subplanLevelsToJson(pPlan, pJson));
  NODES_ERR_JRET(subplanLinksToJson(pPlan, pJson));

_return:
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("%s failed since %s", __func__, tstrerror(code));
  }
  return code;
}

static int32_t planToJsonImpl(const void* pObj, SJson* pJson) {
  const SQueryPlan* pNode = (const SQueryPlan*)pObj;
  bool extended = NULL != pNode->pCorrelationTemplates || LIST_LENGTH(pNode->pSubplans) > 1;
  char tmpBuf[64] = {0};
  SNode* pTmp = NULL;
  int32_t i = 0;

  int32_t code = tjsonAddIntegerToObject(pJson, jkPlanQueryId, pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPlanNumOfSubplans, pNode->numOfSubplans);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->subSql) {
    code = tjsonAddStringToObject(pJson, jkPlanSubSql, pNode->subSql);
  }
  if (TSDB_CODE_SUCCESS == code && extended) {
    code = extendedPlanToJson(pNode, pJson);
  }
  // Keep the legacy single-level structure while preserving a specialized membership producer mode.
  if (TSDB_CODE_SUCCESS == code && !extended && pNode->subQType >= E_SUB_QUERY_COLUMN_DEDUP_SAT &&
      subqueryCanPreprocessColumn(pNode->subQType)) {
    code = tjsonAddIntegerToObject(pJson, jkPlanSubQType, pNode->subQType);
  }
  if (TSDB_CODE_SUCCESS == code && !extended) {
    code = tjsonAddObject(pJson, jkPlanSubplans, nodeToJson, nodesListGetNode(pNode->pSubplans, 0));
  }
  /* Written only when set: an existing serial plan keeps its exact legacy JSON shape. */
  if (TSDB_CODE_SUCCESS == code && !extended && pNode->paraExecution) {
    code = tjsonAddBoolToObject(pJson, jkPlanParaExecution, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pChildren) {
    code = tjsonAddIntegerToObject(pJson, jkPlanSubQueriesNum, pNode->pChildren->length);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pChildren) {
    i = 0;
    FOREACH(pTmp, pNode->pChildren) {
      snprintf(tmpBuf, sizeof(tmpBuf), "%s%d", jkPlanSubQueries, i);
      code = tjsonAddObject(pJson, tmpBuf, nodeToJson, pTmp);
      if (TSDB_CODE_SUCCESS != code) break;
      ++i;
    }
  }
  
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesValidateCorrelationNode((const SNode*)pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, "CorrelationTemplates", pNode->pCorrelationTemplates);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->subqueryDepsKnown) {
    code = tjsonAddBoolToObject(pJson, "SubqueryDepsKnown", true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddTArray(pJson, "SubqueryDependencies", subqueryDependencyToJson, pNode->pSubqueryDeps);
    }
  }
  return code;
}

static int32_t planToJson(const void* pObj, SJson* pJson) {
  const SQueryPlan* plan = (const SQueryPlan*)pObj;
  SPlanExportView view = {0};
  int32_t code = nodesBuildPlanExportView(plan, &view);
  if (code == TSDB_CODE_SUCCESS) code = planToJsonImpl(&view.plan, pJson);
  if (code == TSDB_CODE_SUCCESS && view.plan.numOfSubplans != plan->numOfSubplans) {
    code = tjsonAddBoolToObject(pJson, jkPlanCountIncludesSubqueries, true);
  }
  nodesClearPlanExportView(&view);
  return code;
}

#if defined(BUILD_TEST)
static threadlocal int32_t g_nodesTestSubplanAppendFailAfter = -1;
void nodesTestSetSubplanAppendFailAfter(int32_t count) { g_nodesTestSubplanAppendFailAfter = count; }
#endif

static int32_t pushSubplan(SNode* pSubplan, int32_t level, SNodeList* pSubplans) {
  if (level < 0 || level > LIST_LENGTH(pSubplans)) {
    nodesError("invalid subplan level:%d, existing levels:%d", level, LIST_LENGTH(pSubplans));
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  SNodeListNode* pGroup = NULL;
  if (level >= LIST_LENGTH(pSubplans)) {
    pGroup = NULL;
    int32_t code = nodesMakeNode(QUERY_NODE_NODE_LIST, (SNode**)&pGroup);
    if (NULL == pGroup) {
      return code;
    }
    if (TSDB_CODE_SUCCESS != nodesListStrictAppend(pSubplans, (SNode*)pGroup)) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  } else {
    pGroup = (SNodeListNode*)nodesListGetNode(pSubplans, level);
  }
  if (NULL == pGroup->pNodeList) {
    int32_t code = nodesMakeList(&pGroup->pNodeList);
    if (NULL == pGroup->pNodeList) {
      return code;
    }
  }
#if defined(BUILD_TEST)
  if (0 == g_nodesTestSubplanAppendFailAfter) {
    g_nodesTestSubplanAppendFailAfter = -1;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (g_nodesTestSubplanAppendFailAfter > 0) --g_nodesTestSubplanAppendFailAfter;
#endif
  return nodesListAppend(pGroup->pNodeList, (SNode*)pSubplan);
}

static int32_t buildSubplan(SSubplan* pSubplan, SQueryPlan* pQueryPlan) {
  int32_t code = pushSubplan((SNode*)pSubplan, pSubplan->level, pQueryPlan->pSubplans);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  ++(pQueryPlan->numOfSubplans);

  if (TSDB_CODE_SUCCESS == code) {
    SNode* pChild = NULL;
    FOREACH(pChild, pSubplan->pChildren) {
      if (nodeType(pChild) == QUERY_NODE_PHYSICAL_SUBPLAN) {
        code = buildSubplan((SSubplan*)pChild, pQueryPlan);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
      }
    }
  }
  return code;
}

static void destroyDecodedSubplanTree(SSubplan* pSubplan) {
  SNodeList* pChildren = pSubplan->pChildren;
  pSubplan->pChildren = NULL;

  SNode* pChild = NULL;
  FOREACH(pChild, pChildren) {
    if (QUERY_NODE_PHYSICAL_SUBPLAN == nodeType(pChild)) {
      destroyDecodedSubplanTree((SSubplan*)pChild);
    } else {
      nodesDestroyNode(pChild);
    }
  }
  nodesClearList(pChildren);
  nodesDestroyNode((SNode*)pSubplan);
}

static int32_t rebuildSubplanRelations(SQueryPlan* pQueryPlan) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   subplanNum = 0;
  SHashObj* pSubplanMap = NULL;
  SNode*    pLevelNode = NULL;

  FOREACH(pLevelNode, pQueryPlan->pSubplans) {
    if (QUERY_NODE_NODE_LIST != nodeType(pLevelNode)) {
      nodesError("invalid subplan level node type %d", nodeType(pLevelNode));
      return TSDB_CODE_INVALID_JSON_FORMAT;
    }
    subplanNum += LIST_LENGTH(((SNodeListNode*)pLevelNode)->pNodeList);
  }

  pSubplanMap = taosHashInit(subplanNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pSubplanMap) {
    return terrno;
  }

  FOREACH(pLevelNode, pQueryPlan->pSubplans) {
    SNode* pSubplanNode = NULL;
    FOREACH(pSubplanNode, ((SNodeListNode*)pLevelNode)->pNodeList) {
      if (QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pSubplanNode)) {
        nodesError("invalid subplan node type %d", nodeType(pSubplanNode));
        code = TSDB_CODE_INVALID_JSON_FORMAT;
        goto _exit;
      }

      SSubplan* pSubplan = (SSubplan*)pSubplanNode;
      if (NULL != taosHashGet(pSubplanMap, &pSubplan->id, sizeof(pSubplan->id))) {
        nodesError("duplicated subplan id, queryId:%" PRIu64 ", groupId:%d, subplanId:%d", pSubplan->id.queryId,
                   pSubplan->id.groupId, pSubplan->id.subplanId);
        code = TSDB_CODE_INVALID_JSON_FORMAT;
        goto _exit;
      }
      if (TSDB_CODE_SUCCESS != (code = taosHashPut(pSubplanMap, &pSubplan->id, sizeof(pSubplan->id), &pSubplan,
                                                   POINTER_BYTES))) {
        goto _exit;
      }
    }
  }

  FOREACH(pLevelNode, pQueryPlan->pSubplans) {
    SNode* pSubplanNode = NULL;
    FOREACH(pSubplanNode, ((SNodeListNode*)pLevelNode)->pNodeList) {
      SSubplan* pParent = (SSubplan*)pSubplanNode;
      SNode*    pChildNode = NULL;
      FOREACH(pChildNode, pParent->pChildren) {
        if (QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pChildNode)) {
          continue;
        }

        SSubplan*  pDecodedChild = (SSubplan*)pChildNode;
        SSubplan** ppChild = taosHashGet(pSubplanMap, &pDecodedChild->id, sizeof(pDecodedChild->id));
        if (NULL == ppChild) {
          nodesError("subplan child not found, queryId:%" PRIu64 ", groupId:%d, subplanId:%d", pDecodedChild->id.queryId,
                     pDecodedChild->id.groupId, pDecodedChild->id.subplanId);
          code = TSDB_CODE_INVALID_JSON_FORMAT;
          goto _exit;
        }
        if (TSDB_CODE_SUCCESS != (code = nodesListMakeAppend(&(*ppChild)->pParents, (SNode*)pParent))) {
          goto _exit;
        }

        REPLACE_NODE(*ppChild);
        destroyDecodedSubplanTree(pDecodedChild);
      }
    }
  }

_exit:
  taosHashCleanup(pSubplanMap);
  return code;
}

static int32_t restoreSubplanLinks(const SJson* pJson, SQueryPlan* pQueryPlan) {
  SJson* pJsonLinks = tjsonGetObjectItem(pJson, jkPlanSubplanLinks);
  if (NULL == pJsonLinks) {
    return TSDB_CODE_NOT_FOUND;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t linkNum = tjsonGetArraySize(pJsonLinks);
  if (linkNum < 0) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  SArray* pLinks = taosArrayInit(linkNum, sizeof(SSubplanLink));
  if (NULL == pLinks) {
    return terrno;
  }

  for (int32_t i = 0; i < linkNum; ++i) {
    SJson* pJsonLink = tjsonGetArrayItem(pJsonLinks, i);
    if (NULL == pJsonLink) {
      code = TSDB_CODE_INVALID_JSON_FORMAT;
      goto _exit;
    }
    SSubplanLink link = {0};
    code = tjsonToObject(pJsonLink, jkPlanSubplanLinkParent, jsonToSubplanId, &link.parentId);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    code = tjsonToObject(pJsonLink, jkPlanSubplanLinkChild, jsonToSubplanId, &link.childId);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    if (NULL == taosArrayPush(pLinks, &link)) {
      code = terrno;
      goto _exit;
    }
  }
  code = nodesRestoreSubplanDag(pQueryPlan, pLinks);

_exit:
  taosArrayDestroy(pLinks);
  return code;
}

static int32_t jsonToPlan(const SJson* pJson, void* pObj) {
  SQueryPlan* pNode = (SQueryPlan*)pObj;

  int32_t code = tjsonGetUBigIntValue(pJson, jkPlanQueryId, &pNode->queryId);
  int32_t numOfSubplan = 0;
  bool    hasSubplanLevels = false;
  bool    hasSubplanLinks = false;
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkPlanNumOfSubplans, &numOfSubplan);
    pNode->numOfSubplans = numOfSubplan;
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPlanSubQType)) {
    code = tjsonGetIntValue(pJson, jkPlanSubQType, (int32_t*)&pNode->subQType);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPlanExplainMode)) {
    code = tjsonGetIntValue(pJson, jkPlanExplainMode, (int32_t*)&pNode->explainInfo.mode);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPlanExplainVerbose)) {
    code = tjsonGetBoolValue(pJson, jkPlanExplainVerbose, &pNode->explainInfo.verbose);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPlanExplainRatio)) {
    code = tjsonGetDoubleValue(pJson, jkPlanExplainRatio, &pNode->explainInfo.ratio);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPlanHasFederatedScan)) {
    code = tjsonGetBoolValue(pJson, jkPlanHasFederatedScan, &pNode->hasFederatedScan);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPlanHasScan)) {
    code = tjsonGetBoolValue(pJson, jkPlanHasScan, &pNode->hasScan);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkPlanParaExecution)) {
    code = tjsonGetBoolValue(pJson, jkPlanParaExecution, &pNode->paraExecution);
  }
  if (TSDB_CODE_SUCCESS == code) {
    const char* pSql = tjsonGetStringPointer(pJson, jkPlanSubSql);
    if (NULL != pSql) {
      pNode->subSql = taosStrdup(pSql);
      if (NULL == pNode->subSql) {
        code = terrno;
      } else {
        pNode->ownsSubSql = true;
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    hasSubplanLevels = (NULL != tjsonGetObjectItem(pJson, jkPlanSubplanLevels));
  }
  if (TSDB_CODE_SUCCESS == code) {
    hasSubplanLinks = (NULL != tjsonGetObjectItem(pJson, jkPlanSubplanLinks));
  }
  SNodeListNode* pTopSubplan = NULL;
  if (TSDB_CODE_SUCCESS == code && hasSubplanLevels) {
    code = jsonToNodeList(pJson, jkPlanSubplanLevels, &pNode->pSubplans);
  }
  if (TSDB_CODE_SUCCESS == code && hasSubplanLevels) {
    code = nodesGetLocalSubplanNum(pNode, &pNode->numOfSubplans);
  }
  if (TSDB_CODE_SUCCESS == code && hasSubplanLevels) {
    code = hasSubplanLinks ? restoreSubplanLinks(pJson, pNode) : rebuildSubplanRelations(pNode);
  }
  if (TSDB_CODE_SUCCESS == code && !hasSubplanLevels) {
    pNode->numOfSubplans = 0;
    code = jsonToNodeObject(pJson, jkPlanSubplans, (SNode**)&pTopSubplan);
  }
  if (!hasSubplanLevels &&
      ((TSDB_CODE_SUCCESS == code && NULL == pTopSubplan && numOfSubplan != 0) ||
       (NULL != pTopSubplan && nodeType(pTopSubplan) != QUERY_NODE_NODE_LIST))) {
    nodesError("invalid plan subplan list, expected count:%d, node type:%d", numOfSubplan,
               NULL == pTopSubplan ? -1 : nodeType(pTopSubplan));
    nodesDestroyNode((SNode*)pTopSubplan);
    pTopSubplan = NULL;
    if (TSDB_CODE_SUCCESS == code) code = TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code && !hasSubplanLevels && NULL != pTopSubplan) {
    SNode* pGroupItem = NULL;
    FOREACH(pGroupItem, pTopSubplan->pNodeList) {
      if (nodeType(pGroupItem) != QUERY_NODE_PHYSICAL_SUBPLAN) {
        nodesError("invalid plan subplan node type:%d", nodeType(pGroupItem));
        SNode* pOwnedItem = NULL;
        FOREACH(pOwnedItem, pTopSubplan->pNodeList) {
          if (nodeType(pOwnedItem) == QUERY_NODE_PHYSICAL_SUBPLAN) {
            destroyDecodedSubplanTree((SSubplan*)pOwnedItem);
          } else {
            nodesDestroyNode(pOwnedItem);
          }
        }
        nodesClearList(pTopSubplan->pNodeList);
        pTopSubplan->pNodeList = NULL;
        nodesDestroyNode((SNode*)pTopSubplan);
        pTopSubplan = NULL;
        code = TSDB_CODE_INVALID_JSON_FORMAT;
        break;
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code && !hasSubplanLevels) {
    code = nodesMakeList(&pNode->pSubplans);
  }
  if (TSDB_CODE_SUCCESS == code && !hasSubplanLevels && pTopSubplan) {
    SNode* pGroupItem = NULL;
    FOREACH(pGroupItem, pTopSubplan->pNodeList) {
      if (nodeType(pGroupItem) == QUERY_NODE_PHYSICAL_SUBPLAN) {
        code = buildSubplan((SSubplan*)pGroupItem, pNode);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
      }
    }
  }
  if (pTopSubplan) {
    if (TSDB_CODE_SUCCESS != code) {
      // The decoded tree still owns every subplan until flattening succeeds.
      SNode* pLevel = NULL;
      FOREACH(pLevel, pNode->pSubplans) {
        SNodeListNode* pGroup = (SNodeListNode*)pLevel;
        nodesClearList(pGroup->pNodeList);
        pGroup->pNodeList = NULL;
      }
      nodesDestroyList(pNode->pSubplans);
      pNode->pSubplans = NULL;
      SNode* pTop = NULL;
      FOREACH(pTop, pTopSubplan->pNodeList) {
        if (QUERY_NODE_PHYSICAL_SUBPLAN == nodeType(pTop)) {
          destroyDecodedSubplanTree((SSubplan*)pTop);
        } else {
          nodesDestroyNode(pTop);
        }
      }
    }
    nodesClearList(pTopSubplan->pNodeList);
    pTopSubplan->pNodeList = NULL;
    nodesDestroyNode((SNode*)pTopSubplan);
  }
  int32_t numOfSubQueries = 0;
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkPlanSubQueriesNum, &numOfSubQueries);
  }
  if (TSDB_CODE_SUCCESS == code && numOfSubQueries < 0) {
    nodesError("invalid plan subquery count:%d", numOfSubQueries);
    code = TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code && numOfSubQueries > 0) {
    char tmpBuf[64] = {0};
    for (int32_t i = 0; i < numOfSubQueries; ++i) {
      SNode* pPlan = NULL;
      snprintf(tmpBuf, sizeof(tmpBuf), "%s%d", jkPlanSubQueries, i);
      code = jsonToNodeObject(pJson, tmpBuf, &pPlan);
      if (code) {
        break;
      }
      if (NULL == pPlan || nodeType(pPlan) != QUERY_NODE_PHYSICAL_PLAN) {
        nodesError("invalid plan subquery node type:%d", NULL == pPlan ? -1 : nodeType(pPlan));
        nodesDestroyNode(pPlan);
        code = TSDB_CODE_INVALID_JSON_FORMAT;
        break;
      }
      code = nodesListMakeStrictAppend(&pNode->pChildren, pPlan);
      if (code) {
        break;
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t localNumOfSubplans = pNode->numOfSubplans;
    int32_t actualNumOfSubplans = 0;
    code = nodesGetTotalSubplanNum(pNode, &actualNumOfSubplans);
    if (TSDB_CODE_SUCCESS == code) {
      pNode->numOfSubplans = numOfSubplan;
      if (numOfSubplan != localNumOfSubplans && numOfSubplan != actualNumOfSubplans) {
        code = TSDB_CODE_PLAN_INTERNAL_ERROR;
        nodesError("%s toNode error numOfSubplan %d != local %d or total %d",
                   nodesNodeName(pNode->type), numOfSubplan, localNumOfSubplans,
                   actualNumOfSubplans);
      }
    }
  }
  
  bool countIncludesSubqueries = false;
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkPlanCountIncludesSubqueries)) {
    code = tjsonGetBoolValue(pJson, jkPlanCountIncludesSubqueries, &countIncludesSubqueries);
  }
  if (TSDB_CODE_SUCCESS == code && countIncludesSubqueries) {
    code = nodesCountPlanAndSubqueries(pNode, pNode->numOfSubplans, &pNode->numOfSubplans);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonList(pJson, "CorrelationTemplates", &pNode->pCorrelationTemplates, QUERY_NODE_CORRELATION_TEMPLATE);
  }
  if (TSDB_CODE_SUCCESS == code) code = nodesValidateCorrelationNode((const SNode*)pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, "SubqueryDepsKnown", &pNode->subqueryDepsKnown);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToTArray(pJson, "SubqueryDependencies", jsonToSubqueryDependency,
                        &pNode->pSubqueryDeps, sizeof(int32_t));
  }
  return code;
}

static const char* jkAggLogicPlanGroupKeys = "GroupKeys";
static const char* jkAggLogicPlanAggFuncs = "AggFuncs";
static const char* jkAggLogicPlanConcurrentLastScan = "ConcurrentLastScan";

static int32_t logicAggNodeToJson(const void* pObj, SJson* pJson) {
  const SAggLogicNode* pNode = (const SAggLogicNode*)pObj;

  int32_t code = logicPlanNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAggLogicPlanGroupKeys, pNode->pGroupKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAggLogicPlanAggFuncs, pNode->pAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->concurrentLastScan) {
    code = tjsonAddBoolToObject(pJson, jkAggLogicPlanConcurrentLastScan, true);
  }

  return code;
}

static int32_t jsonToLogicAggNode(const SJson* pJson, void* pObj) {
  SAggLogicNode* pNode = (SAggLogicNode*)pObj;

  int32_t code = jsonToLogicPlanNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAggLogicPlanGroupKeys, &pNode->pGroupKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAggLogicPlanAggFuncs, &pNode->pAggFuncs);
  }
  pNode->concurrentLastScan = false;
  if (TSDB_CODE_SUCCESS == code &&
      NULL != tjsonGetObjectItem(pJson, jkAggLogicPlanConcurrentLastScan)) {
    code = tjsonGetBoolValue(pJson, jkAggLogicPlanConcurrentLastScan,
                            &pNode->concurrentLastScan);
  }

  return code;
}

static const char* jkDataTypeType = "Type";
static const char* jkDataTypePrecision = "Precision";
static const char* jkDataTypeScale = "Scale";
static const char* jkDataTypeDataBytes = "Bytes";

static int32_t dataTypeToJson(const void* pObj, SJson* pJson) {
  const SDataType* pNode = (const SDataType*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkDataTypeType, pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDataTypePrecision, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDataTypeScale, pNode->scale);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDataTypeDataBytes, pNode->bytes);
  }

  return code;
}

static int32_t jsonToDataType(const SJson* pJson, void* pObj) {
  SDataType* pNode = (SDataType*)pObj;

  int32_t code = tjsonGetUTinyIntValue(pJson, jkDataTypeType, &pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkDataTypePrecision, &pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkDataTypeScale, &pNode->scale);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDataTypeDataBytes, &pNode->bytes);
  }

  return TSDB_CODE_SUCCESS;
}

static const char* jkExprDataType = "DataType";
static const char* jkExprAliasName = "AliasName";
static const char* jkExprUserAlias = "UserAlias";
static const char* jkExprRelateTo = "RelatedTo";
static const char* jkExprBindExprID = "BindExprID";
static const char* jkExprHasNull = "HasNull";

static int32_t exprNodeToJson(const void* pObj, SJson* pJson) {
  const SExprNode* pNode = (const SExprNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkExprDataType, dataTypeToJson, &pNode->resType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkExprAliasName, pNode->aliasName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkExprUserAlias, pNode->userAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkExprHasNull, pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExprRelateTo, pNode->relatedTo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExprBindExprID, pNode->bindExprID);
  }

  return code;
}

static int32_t jsonToExprNode(const SJson* pJson, void* pObj) {
  SExprNode* pNode = (SExprNode*)pObj;

  int32_t code = tjsonToObject(pJson, jkExprDataType, jsonToDataType, &pNode->resType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkExprAliasName, pNode->aliasName, sizeof(pNode->aliasName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkExprUserAlias, pNode->userAlias, sizeof(pNode->userAlias));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkExprHasNull, &pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkExprRelateTo, &pNode->relatedTo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkExprBindExprID, &pNode->bindExprID);
  }

  return code;
}

static const char* jkCqWindowParamKind = "Kind";
static const char* jkCqWindowParamAsAlias = "AsAlias";

static int32_t cqWindowParamToJson(const void* pObj, SJson* pJson) {
  const SCqWindowParamNode* pNode = pObj;
  int32_t code = exprNodeToJson(&pNode->node, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCqWindowParamKind, pNode->kind);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCqWindowParamAsAlias, pNode->node.asAlias);
  }
  return code;
}

static int32_t jsonToCqWindowParam(const SJson* pJson, void* pObj) {
  SCqWindowParamNode* pNode = pObj;
  int32_t kind = 0;
  int32_t code = tjsonGetIntValue(pJson, jkCqWindowParamKind, &kind);
  if (TSDB_CODE_SUCCESS == code && CQ_WINDOW_PARAM_START != kind && CQ_WINDOW_PARAM_END != kind) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->kind = kind;
    code = jsonToExprNode(pJson, &pNode->node);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCqWindowParamAsAlias, &pNode->node.asAlias);
  }
  return code;
}

static const char* jkColumnTableId = "TableId";
static const char* jkColumnTableType = "TableType";
static const char* jkColumnColId = "ColId";
static const char* jkColumnColType = "ColType";
static const char* jkColumnProjId = "ProjId";
static const char* jkColumnDbName = "DbName";
static const char* jkColumnTableName = "TableName";
static const char* jkColumnTableAlias = "TableAlias";
static const char* jkColumnColName = "ColName";
static const char* jkColumnDataBlockId = "DataBlockId";
static const char* jkColumnSlotId = "SlotId";
static const char* jkColumnTableHasPk = "TableHasPk";
static const char* jkColumnIsPk = "IsPk";
static const char* jkColumnNumOfPKs = "NumOfPKs";
static const char* jkColumnHasRef = "HasRef";
static const char* jkColumnHasDep = "HasDep";
static const char* jkColumnRefSource = "RefSource";
static const char* jkColumnRefSchema = "RefSchema";
static const char* jkColumnRefDb = "RefDb";
static const char* jkColumnRefTable = "RefTable";
static const char* jkColumnRefCol = "RefCol";
static const char* jkColumnIsPrimTs = "IsPrimTs";
static const char* jkColumnFlags = "Flags";
static const char* jkColumnAlignSpanValue = "AlignSpanValue";
static const char* jkColumnAlignSpanUnit = "AlignSpanUnit";

static int32_t columnNodeToJson(const void* pObj, SJson* pJson) {
  const SColumnNode* pNode = (const SColumnNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnTableId, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnTableType, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnColId, pNode->colId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnProjId, pNode->projIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnColType, pNode->colType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnDbName, pNode->dbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnTableAlias, pNode->tableAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnColName, pNode->colName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnDataBlockId, pNode->dataBlockId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnSlotId, pNode->slotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkColumnTableHasPk, pNode->tableHasPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkColumnIsPk, pNode->isPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkColumnNumOfPKs, pNode->numOfPKs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkColumnHasDep, pNode->hasDep);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRefColHasRef, pNode->hasRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnRefSource, pNode->refSourceName);
  }
  // Optional field: emitted only when set, so plans without a schema segment
  // keep byte-identical JSON (DS 9.6.2: an absent key means the default).
  if (TSDB_CODE_SUCCESS == code && pNode->refSchemaName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, jkColumnRefSchema, pNode->refSchemaName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnRefDb, pNode->refDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnRefTable, pNode->refTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnRefCol, pNode->refColName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkColumnIsPrimTs, pNode->isPrimTs);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->flags != 0) {
    code = tjsonAddIntegerToObject(pJson, jkColumnFlags, pNode->flags);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isAlignOut && pNode->alignHasSpan) {
    code = tjsonAddIntegerToObject(pJson, jkColumnAlignSpanValue, pNode->alignSpanValue);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isAlignOut && pNode->alignHasSpan) {
    code = tjsonAddIntegerToObject(pJson, jkColumnAlignSpanUnit, pNode->alignSpanUnit);
  }
  return code;
}

static int32_t jsonToColumnNode(const SJson* pJson, void* pObj) {
  SColumnNode* pNode = (SColumnNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkColumnTableId, &pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkColumnTableType, &pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkColumnColId, &pNode->colId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkColumnProjId, &pNode->projIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkColumnColType, pNode->colType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnDbName, pNode->dbName, sizeof(pNode->dbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnTableAlias, pNode->tableAlias, sizeof(pNode->tableAlias));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnColName, pNode->colName, sizeof(pNode->colName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkColumnDataBlockId, &pNode->dataBlockId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkColumnSlotId, &pNode->slotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkColumnTableHasPk, &pNode->tableHasPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkColumnIsPk, &pNode->isPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkColumnNumOfPKs, &pNode->numOfPKs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkColumnHasDep, &pNode->hasDep);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkColumnHasRef, &pNode->hasRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnRefSource, pNode->refSourceName, sizeof(pNode->refSourceName));
  }
  // Optional field: old plans have no RefSchema key -> keep it empty.
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson, jkColumnRefSchema)) {
      code = tjsonGetStringValue1(pJson, jkColumnRefSchema, pNode->refSchemaName, sizeof(pNode->refSchemaName));
    } else {
      pNode->refSchemaName[0] = '\0';
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnRefDb, pNode->refDbName, sizeof(pNode->refDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnRefTable, pNode->refTableName, sizeof(pNode->refTableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnRefCol, pNode->refColName, sizeof(pNode->refColName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkColumnIsPrimTs, &pNode->isPrimTs);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkColumnFlags) != NULL) {
    uint32_t flags = 0;
    code = tjsonGetUIntValue(pJson, jkColumnFlags, &flags);
    if (TSDB_CODE_SUCCESS == code) {
      pNode->flags = (uint8_t)flags;
    }
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkColumnAlignSpanValue) != NULL) {
    code = tjsonGetBigIntValue(pJson, jkColumnAlignSpanValue, &pNode->alignSpanValue);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, jkColumnAlignSpanUnit) != NULL) {
    int32_t unit = 0;
    code = tjsonGetIntValue(pJson, jkColumnAlignSpanUnit, &unit);
    if (TSDB_CODE_SUCCESS == code) {
      pNode->alignSpanUnit = (int8_t)unit;
    }
  }
  return code;
}

// See nodesGetCharsetName/nodesDecodeCharsetName for fallback and error
// semantics.
static int32_t charsetCxtToJson(SJson* pJson, const char* pKey,
                                const void* pCharsetCxt) {
  return tjsonAddStringToObject(pJson, pKey, nodesGetCharsetName(pCharsetCxt));
}

static int32_t jsonToCharsetCxt(const SJson* pJson, const char* pKey,
                                void** pCharsetCxt) {
  // Absent key (older peer) leaves the buffer empty, which decodes as a no-op.
  char    name[TD_CHARSET_LEN] = {0};
  int32_t code = tjsonGetStringValue1(pJson, pKey, name, sizeof(name));
  if (TSDB_CODE_OUT_OF_MEMORY == code) {
    // tjsonGetStringValue1 uses OUT_OF_MEMORY for a destination buffer that is
    // too small; at the codec boundary this is an invalid encoded length.
    code = TSDB_CODE_INVALID_MSG_LEN;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesDecodeCharsetName(name, pCharsetCxt);
  }
  return code;
}

static const char* jkValueLiteralSize = "LiteralSize";
static const char* jkValueLiteral = "Literal";
static const char* jkValueFlag = "Flag";
static const char* jkValueTranslate = "Translate";
static const char* jkValueNotReserved = "NotReserved";
static const char* jkValueIsNull = "IsNull";
static const char* jkValueUnit = "Unit";
static const char* jkValueDatum = "Datum";
static const char* jkValueCharsetName = "CharsetName";

static int32_t binaryDatumToJson(const SValueNode* pNode, SJson* pJson) {
  bool blob = IS_STR_DATA_BLOB(pNode->node.resType.type);
  int32_t header = blob ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
  int32_t limit = blob ? TSDB_MAX_BLOB_LEN : TSDB_MAX_BINARY_LEN;
  int32_t capacity = pNode->node.resType.bytes;
  if (pNode->datum.p == NULL || capacity < header || capacity > limit || IS_VAL_UNSET(pNode->flag)) {
    return TSDB_CODE_INVALID_PARA;
  }
  uint32_t len = blob ? blobDataLen(pNode->datum.p) : varDataLen(pNode->datum.p);
  if (len > (uint32_t)(capacity - header) ||
      (pNode->node.resType.type == TSDB_DATA_TYPE_NCHAR && len % TSDB_NCHAR_SIZE != 0)) {
    return TSDB_CODE_INVALID_PARA;
  }
  char* hex = taosMemoryCalloc(1, (size_t)len * 2 + 1);
  if (hex == NULL) return terrno;
  const unsigned char* data = (const unsigned char*)(blob ? blobDataVal(pNode->datum.p)
                                                            : varDataVal(pNode->datum.p));
  int32_t code = taosHexEncode(data, hex, len, len * 2 + 1);
  if (code == TSDB_CODE_SUCCESS) code = tjsonAddStringToObject(pJson, jkValueDatum, hex);
  taosMemoryFree(hex);
  return code;
}

static int32_t jsonToBinaryDatum(const SJson* pJson, SValueNode* pNode) {
  if (!nodesIsBinaryLiteralDatum(pNode) || IS_VAL_UNSET(pNode->flag)) return TSDB_CODE_INVALID_JSON_FORMAT;
  bool blob = IS_STR_DATA_BLOB(pNode->node.resType.type);
  int32_t header = blob ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
  int32_t limit = blob ? TSDB_MAX_BLOB_LEN : TSDB_MAX_BINARY_LEN;
  int32_t capacity = pNode->node.resType.bytes;
  const char* hex = tjsonGetStringPointer(pJson, jkValueDatum);
  if (capacity < header || capacity > limit || hex == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
  size_t hexLen = strlen(hex);
  if ((hexLen & 1) != 0 || hexLen / 2 > (size_t)(capacity - header) ||
      (pNode->node.resType.type == TSDB_DATA_TYPE_NCHAR && (hexLen / 2) % TSDB_NCHAR_SIZE != 0)) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  for (size_t i = 0; i < hexLen; ++i) {
    if (!((hex[i] >= '0' && hex[i] <= '9') || (hex[i] >= 'a' && hex[i] <= 'f'))) {
      return TSDB_CODE_INVALID_JSON_FORMAT;
    }
  }
  int32_t len = hexLen / 2;
  pNode->datum.p = taosMemoryCalloc(1, (size_t)capacity + 1);
  if (pNode->datum.p == NULL) return terrno;
  if (blob) {
    blobDataSetLen(pNode->datum.p, len);
  } else {
    varDataSetLen(pNode->datum.p, len);
  }
  if (len == 0) return TSDB_CODE_SUCCESS;
  return taosHexDecode(hex, blob ? blobDataVal(pNode->datum.p) : varDataVal(pNode->datum.p), len);
}

static int32_t decimalLiteralDatumToJson(const SValueNode* pNode, SJson* pJson) {
  int8_t type = pNode->node.resType.type;
  int32_t len = type == TSDB_DATA_TYPE_DECIMAL64 ? DECIMAL64_BYTES : DECIMAL128_BYTES;
  if (pNode->node.resType.bytes != len || IS_VAL_UNSET(pNode->flag) ||
      (type == TSDB_DATA_TYPE_DECIMAL && pNode->datum.p == NULL)) {
    return TSDB_CODE_INVALID_PARA;
  }
  Decimal128 encoded = {0};
  const void* value = type == TSDB_DATA_TYPE_DECIMAL64 ? (const void*)&pNode->datum.i : (const void*)pNode->datum.p;
  encodeDecimal(value, type, &encoded);
  char hex[DECIMAL128_BYTES * 2 + 1] = {0};
  int32_t code = taosHexEncode((const unsigned char*)&encoded, hex, len, sizeof(hex));
  return code == TSDB_CODE_SUCCESS ? tjsonAddStringToObject(pJson, jkValueDatum, hex) : code;
}

static int32_t jsonToDecimalLiteralDatum(const SJson* pJson, SValueNode* pNode) {
  int8_t type = pNode->node.resType.type;
  int32_t len = type == TSDB_DATA_TYPE_DECIMAL64 ? DECIMAL64_BYTES : DECIMAL128_BYTES;
  const char* hex = tjsonGetStringPointer(pJson, jkValueDatum);
  if (!nodesIsBinaryLiteralDecimal(pNode) || IS_VAL_UNSET(pNode->flag) ||
      pNode->node.resType.bytes != len || hex == NULL || strlen(hex) != (size_t)len * 2) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  for (int32_t i = 0; i < len * 2; ++i) {
    if (!((hex[i] >= '0' && hex[i] <= '9') || (hex[i] >= 'a' && hex[i] <= 'f'))) {
      return TSDB_CODE_INVALID_JSON_FORMAT;
    }
  }
  Decimal128 encoded = {0};
  int32_t code = taosHexDecode(hex, (char*)&encoded, len);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (type == TSDB_DATA_TYPE_DECIMAL64) {
    decodeDecimal(&encoded, type, &pNode->datum.i);
    pNode->typeData = pNode->datum.i;
  } else {
    pNode->datum.p = taosMemoryCalloc(1, len);
    if (pNode->datum.p == NULL) return terrno;
    decodeDecimal(&encoded, type, pNode->datum.p);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t datumToJson(const void* pObj, SJson* pJson) {
  const SValueNode* pNode = (const SValueNode*)pObj;

  if (nodesIsBinaryLiteralDatum(pNode)) return binaryDatumToJson(pNode, pJson);
  if (nodesIsBinaryLiteralDecimal(pNode)) return decimalLiteralDatumToJson(pNode, pJson);
  int32_t code = TSDB_CODE_SUCCESS;
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      break;
    case TSDB_DATA_TYPE_BOOL:
      code = tjsonAddBoolToObject(pJson, jkValueDatum, pNode->datum.b);
      break;
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      code = tjsonAddIntegerToObject(pJson, jkValueDatum, pNode->datum.i);
      break;
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      code = tjsonAddIntegerToObject(pJson, jkValueDatum, pNode->datum.u);
      break;
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
      code = tjsonAddDoubleToObject(pJson, jkValueDatum, pNode->datum.d);
      break;
    case TSDB_DATA_TYPE_NCHAR: {
      // cJSON only support utf-8 encoding. Convert memory content to hex string.
      int32_t bufSize = varDataLen(pNode->datum.p) * 2 + 1;

      char*   buf = taosMemoryCalloc(bufSize, sizeof(char));
      if (!buf) return terrno;
      code = taosHexEncode(varDataVal(pNode->datum.p), buf, varDataLen(pNode->datum.p), bufSize);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(buf);
        return TSDB_CODE_TSC_INVALID_VALUE;
      }
      code = tjsonAddStringToObject(pJson, jkValueDatum, buf);
      taosMemoryFree(buf);
      break;
    }
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY:
      code = tjsonAddStringToObject(pJson, jkValueDatum, varDataVal(pNode->datum.p));
      break;
    case TSDB_DATA_TYPE_JSON: {
      int32_t len = getJsonValueLen(pNode->datum.p);
      int32_t bufSize = len * 2 + 1;
      char*   buf = taosMemoryCalloc(bufSize, sizeof(char));
      if (!buf) return terrno;

      code = taosHexEncode(pNode->datum.p, buf, len, bufSize);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(buf);
        return TSDB_CODE_TSC_INVALID_VALUE;
      }
      code = tjsonAddStringToObject(pJson, jkValueDatum, buf);
      taosMemoryFree(buf);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL:
      break;
    case TSDB_DATA_TYPE_BLOB:
      code = tjsonAddStringToObject(pJson, jkValueDatum, blobDataVal(pNode->datum.p));
      // todo
    default:
      break;
  }

  return code;
}

static int32_t valueNodeToJson(const void* pObj, SJson* pJson) {
  const SValueNode* pNode = (const SValueNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkValueLiteralSize, NULL != pNode->literal ? strlen(pNode->literal) : 0);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->literal) {
    code = tjsonAddStringToObject(pJson, jkValueLiteral, pNode->literal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkValueFlag, pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkValueTranslate, pNode->translate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkValueNotReserved, pNode->notReserved);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkValueIsNull, pNode->isNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkValueUnit, pNode->unit);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->translate && !pNode->isNull) {
    code = datumToJson(pNode, pJson);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToJson(pJson, jkValueCharsetName, pNode->charsetCxt);
  }

  return code;
}


static int32_t jsonToDatum(const SJson* pJson, void* pObj) {
  SValueNode* pNode = (SValueNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      break;
    case TSDB_DATA_TYPE_BOOL:
      code = tjsonGetBoolValue(pJson, jkValueDatum, &pNode->datum.b);
      *(bool*)&pNode->typeData = pNode->datum.b;
      break;
    case TSDB_DATA_TYPE_TINYINT:
      code = tjsonGetBigIntValue(pJson, jkValueDatum, &pNode->datum.i);
      *(int8_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      code = tjsonGetBigIntValue(pJson, jkValueDatum, &pNode->datum.i);
      *(int16_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_INT:
      code = tjsonGetBigIntValue(pJson, jkValueDatum, &pNode->datum.i);
      *(int32_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_BIGINT:
      code = tjsonGetBigIntValue(pJson, jkValueDatum, &pNode->datum.i);
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_TIMESTAMP:
      code = tjsonGetBigIntValue(pJson, jkValueDatum, &pNode->datum.i);
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      code = tjsonGetUBigIntValue(pJson, jkValueDatum, &pNode->datum.u);
      *(uint8_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      code = tjsonGetUBigIntValue(pJson, jkValueDatum, &pNode->datum.u);
      *(uint16_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UINT:
      code = tjsonGetUBigIntValue(pJson, jkValueDatum, &pNode->datum.u);
      *(uint32_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      code = tjsonGetUBigIntValue(pJson, jkValueDatum, &pNode->datum.u);
      *(uint64_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      code = tjsonGetDoubleValue(pJson, jkValueDatum, &pNode->datum.d);
      *(float*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      code = tjsonGetDoubleValue(pJson, jkValueDatum, &pNode->datum.d);
      *(double*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY: {
      pNode->datum.p = taosMemoryCalloc(1, pNode->node.resType.bytes + 1);
      if (NULL == pNode->datum.p) {
        code = terrno;
        break;
      }
      varDataSetLen(pNode->datum.p, pNode->node.resType.bytes - VARSTR_HEADER_SIZE);
      if (TSDB_DATA_TYPE_NCHAR == pNode->node.resType.type) {
        char* buf = taosMemoryCalloc(1, pNode->node.resType.bytes * 2 + VARSTR_HEADER_SIZE + 1);
        if (NULL == buf) {
          code = terrno;
          break;
        }
        code = tjsonGetStringValue1(pJson, jkValueDatum, buf, pNode->node.resType.bytes * 2 + VARSTR_HEADER_SIZE + 1);
        if (code != TSDB_CODE_SUCCESS) {
          taosMemoryFree(buf);
          break;
        }
        if (pNode->node.resType.bytes > VARSTR_HEADER_SIZE) {
          code = taosHexDecode(buf, varDataVal(pNode->datum.p), pNode->node.resType.bytes - VARSTR_HEADER_SIZE);
        }
        if (code != TSDB_CODE_SUCCESS) {
          taosMemoryFree(buf);
          break;
        }
        taosMemoryFree(buf);
      } else {
        code = tjsonGetStringValue1(pJson, jkValueDatum, varDataVal(pNode->datum.p),
                                    pNode->node.resType.bytes + 1 - VARSTR_HEADER_SIZE);
        if (code != TSDB_CODE_SUCCESS) {
          break;
        }
        int32_t actualLen = strnlen(varDataVal(pNode->datum.p), pNode->node.resType.bytes - VARSTR_HEADER_SIZE);
        varDataSetLen(pNode->datum.p, actualLen);
      }
      break;
    }
    case TSDB_DATA_TYPE_JSON: {
      pNode->datum.p = taosMemoryCalloc(1, pNode->node.resType.bytes);
      if (NULL == pNode->datum.p) {
        code = terrno;
        break;
      }
      char* buf = taosMemoryCalloc(1, pNode->node.resType.bytes * 2 + 1);
      if (NULL == buf) {
        code = terrno;
        break;
      }
      code = tjsonGetStringValue1(pJson, jkValueDatum, buf, pNode->node.resType.bytes * 2 + 1);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(buf);
        break;
      }
      code = taosHexDecode(buf, pNode->datum.p, pNode->node.resType.bytes);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(buf);
        break;
      }
      taosMemoryFree(buf);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL:
      break;
    case TSDB_DATA_TYPE_BLOB: {
      pNode->datum.p = taosMemoryCalloc(1, pNode->node.resType.bytes + 1);
      if (NULL == pNode->datum.p) {
        code = terrno;
        break;
      }
      blobDataSetLen(pNode->datum.p, pNode->node.resType.bytes - BLOBSTR_HEADER_SIZE);
      code = tjsonGetStringValue1(pJson, jkValueDatum, blobDataVal(pNode->datum.p),
                                  pNode->node.resType.bytes + 1 - BLOBSTR_HEADER_SIZE);
      break;
    }
      // todo
    default:
      break;
  }

  return code;
}

static int32_t jsonToValueNodeImpl(const SJson* pJson, void* pObj, bool binaryDatum) {
  SValueNode* pNode = (SValueNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  int32_t literalSize = 0;
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkValueLiteralSize, &literalSize);
  }
  if (TSDB_CODE_SUCCESS == code && literalSize > 0) {
    code = tjsonDupStringValue(pJson, jkValueLiteral, &pNode->literal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkValueFlag, &pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkValueTranslate, &pNode->translate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkValueNotReserved, &pNode->notReserved);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkValueIsNull, &pNode->isNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkValueUnit, &pNode->unit);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->translate && !pNode->isNull) {
    code = binaryDatum ? (nodesIsBinaryLiteralDecimal(pNode) ? jsonToDecimalLiteralDatum(pJson, pNode)
                                                              : jsonToBinaryDatum(pJson, pNode))
                       : jsonToDatum(pJson, pNode);
  } else if (TSDB_CODE_SUCCESS == code && binaryDatum) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToCharsetCxt(pJson, jkValueCharsetName, &pNode->charsetCxt);
  }

  return code;
}

static int32_t jsonToValueNode(const SJson* pJson, void* pObj) {
  return jsonToValueNodeImpl(pJson, pObj, false);
}



static const char* jkRemoteValueValSet = "valSet";
static const char* jkRemoteValueSubQIdx = "subQIdx";
// v2 pushdown: shared JSON keys for all REMOTE_* nodes.
static const char* jkRemoteRenderMode = "RenderMode";
static const char* jkRemoteSubPlan = "SubPlan";

static int32_t remoteValueToJson(const void* pObj, SJson* pJson) {
  const SRemoteValueNode* pNode = (const SRemoteValueNode*)pObj;

  int32_t code = valueNodeToJson(pObj, pJson);
/*
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRemoteValueValSet, pNode->valSet);
  }
*/
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteValueSubQIdx, pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteRenderMode, (int)pNode->renderMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pRemotePlan) {
    code = tjsonAddObject(pJson, jkRemoteSubPlan, nodeToJson, pNode->pRemotePlan);
  }

  return code;
}


static int32_t jsonToRemoteValue(const SJson* pJson, void* pObj) {
  SRemoteValueNode* pNode = (SRemoteValueNode*)pObj;

  int32_t code = jsonToValueNode(pJson, pObj);
/*
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRemoteValueValSet, &pNode->valSet);
  }
*/
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRemoteValueSubQIdx, &pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t rm = 0;
    if (TSDB_CODE_SUCCESS == tjsonGetIntValue(pJson, jkRemoteRenderMode, &rm)) {
      pNode->renderMode = (EFqSubqRenderMode)rm;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkRemoteSubPlan, &pNode->pRemotePlan);
  }

  return code;
}



static const char* jkRemoteValueListFlag = "flag";
static const char* jkRemoteValueListSubQIdx = "subQIdx";

static int32_t remoteValueListToJson(const void* pObj, SJson* pJson) {
  const SRemoteValueListNode* pNode = (const SRemoteValueListNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteValueListFlag, pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteValueListSubQIdx, pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteRenderMode, (int)pNode->renderMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pRemotePlan) {
    code = tjsonAddObject(pJson, jkRemoteSubPlan, nodeToJson, pNode->pRemotePlan);
  }

  return code;
}



static int32_t jsonToRemoteValueList(const SJson* pJson, void* pObj) {
  SRemoteValueListNode* pNode = (SRemoteValueListNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRemoteValueListFlag, &pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRemoteValueListSubQIdx, &pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t rm = 0;
    if (TSDB_CODE_SUCCESS == tjsonGetIntValue(pJson, jkRemoteRenderMode, &rm)) {
      pNode->renderMode = (EFqSubqRenderMode)rm;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkRemoteSubPlan, &pNode->pRemotePlan);
  }

  return code;
}

static const char* jkTagValueTagName = "TagName";
static const char* jkTagValueVal = "Val";
static const char* jkTagValueRegexp = "Regexp";
static const char* jkTagValueReplacement = "Replacement";

static int32_t updateTagValueNodeToJson(const void* pObj, SJson* pJson) {
  const SUpdateTagValueNode* pNode = (const SUpdateTagValueNode*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkTagValueTagName, pNode->tagName);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (pNode->pVal != NULL) {
    code = tjsonAddObject(pJson, jkTagValueVal, nodeToJson, pNode->pVal);
  } else {
    code = tjsonAddStringToObject(pJson, jkTagValueRegexp, pNode->regexp);
    if (TSDB_CODE_SUCCESS == code) {
      code = tjsonAddStringToObject(pJson, jkTagValueReplacement, pNode->replacement);
    }
  }

  return code;
}

static int32_t jsonToUpdateTagValueNode(const SJson* pJson, void* pObj) {
  SUpdateTagValueNode* pNode = (SUpdateTagValueNode*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkTagValueTagName, pNode->tagName, sizeof(pNode->tagName));
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  if (tjsonGetObjectItem(pJson, jkTagValueVal) != NULL) {
    code = jsonToNodeObject(pJson, jkTagValueVal, (SNode**)&pNode->pVal);
  } else {
    code = tjsonDupStringValue(pJson, jkTagValueRegexp, &pNode->regexp);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    code = tjsonDupStringValue(pJson, jkTagValueReplacement, &pNode->replacement);
  }

  return code;
}

static const char* jkRemoteRowIsMinVal = "isMinVal";
static const char* jkRemoteRowValSet = "valueSet";
static const char* jkRemoteRowHasValue = "hasValue";
static const char* jkRemoteRowHasNull = "hasNull";
static const char* jkRemoteRowSubQIdx = "subQIdx";

static int32_t remoteRowToJson(const void* pObj, SJson* pJson) {
  const SRemoteRowNode* pNode = (const SRemoteRowNode*)pObj;

  int32_t code = valueNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRemoteRowIsMinVal, pNode->isMinVal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRemoteRowValSet, pNode->valSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRemoteRowHasValue, pNode->hasValue);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkRemoteRowHasNull, pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteRowSubQIdx, pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteRenderMode, (int)pNode->renderMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pRemotePlan) {
    code = tjsonAddObject(pJson, jkRemoteSubPlan, nodeToJson, pNode->pRemotePlan);
  }

  return code;
}

static int32_t jsonToRemoteRow(const SJson* pJson, void* pObj) {
  SRemoteRowNode* pNode = (SRemoteRowNode*)pObj;

  int32_t code = jsonToValueNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRemoteRowIsMinVal, &pNode->isMinVal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRemoteRowValSet, &pNode->valSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRemoteRowHasValue, &pNode->hasValue);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkRemoteRowHasNull, &pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRemoteRowSubQIdx, &pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t rm = 0;
    if (TSDB_CODE_SUCCESS == tjsonGetIntValue(pJson, jkRemoteRenderMode, &rm)) {
      pNode->renderMode = (EFqSubqRenderMode)rm;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkRemoteSubPlan, &pNode->pRemotePlan);
  }

  return code;
}


static int32_t remoteZeroRowsToJson(const void* pObj, SJson* pJson) {
  return remoteValueToJson(pObj, pJson);
}

static int32_t jsonToRemoteZeroRows(const SJson* pJson, void* pObj) {
  return jsonToRemoteValue(pJson, pObj);
}
static const char* jkAlterTableUpdateTagValClauseDbName = "DbName";
static const char* jkAlterTableUpdateTagValClauseTableName = "TableName";
static const char* jkAlterTableUpdateTagValClauseList = "Tags";

static int32_t alterTableUpdateTagValClauseToJson(const void* pObj, SJson* pJson) {
  const SAlterTableUpdateTagValClause* pNode = (const SAlterTableUpdateTagValClause*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkAlterTableUpdateTagValClauseDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterTableUpdateTagValClauseTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAlterTableUpdateTagValClauseList, pNode->pTagList);
  }

  return code;
}

static int32_t jsonToAlterTableUpdateTagValClause(const SJson* pJson, void* pObj) {
  SAlterTableUpdateTagValClause* pNode = (SAlterTableUpdateTagValClause*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkAlterTableUpdateTagValClauseDbName, pNode->dbName,
                                      sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterTableUpdateTagValClauseTableName, pNode->tableName,
                                sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAlterTableUpdateTagValClauseList, &pNode->pTagList);
  }

  return code;
}

static const char* jkRemoteTableFlag = "flag";
static const char* jkRemoteTableResCols = "resCols";
static const char* jkRemoteTableSubQIdx = "subQIdx";

static int32_t remoteTableToJson(const void* pObj, SJson* pJson) {
  const SRemoteTableNode* pNode = (const SRemoteTableNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkRemoteTableFlag, pNode->flag);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteTableResCols, pNode->resCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRemoteTableSubQIdx, pNode->subQIdx);
  }

  return code;
}

static int32_t jsonToRemoteTable(const SJson* pJson, void* pObj) {
  SRemoteTableNode* pNode = (SRemoteTableNode*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkRemoteTableFlag, &pNode->flag);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRemoteTableResCols, &pNode->resCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRemoteTableSubQIdx, &pNode->subQIdx);
  }

  return code;
}


static const char* jkOperatorType = "OpType";
static const char* jkOperatorFlag = "OpFlag";
static const char* jkOperatorLeft = "Left";
static const char* jkOperatorRight = "Right";
static const char* jkOperatorTimezoneName = "TimezoneName";
static const char* jkOperatorCharsetName = "CharsetName";

static int32_t operatorNodeToJson(const void* pObj, SJson* pJson) {
  const SOperatorNode* pNode = (const SOperatorNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkOperatorType, pNode->opType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkOperatorFlag, pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkOperatorLeft, nodeToJson, pNode->pLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkOperatorRight, nodeToJson, pNode->pRight);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, jkOperatorTimezoneName,
                                  pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToJson(pJson, jkOperatorCharsetName, pNode->charsetCxt);
  }

  return code;
}

static int32_t jsonToOperatorNode(const SJson* pJson, void* pObj) {
  SOperatorNode* pNode = (SOperatorNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkOperatorType, pNode->opType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkOperatorFlag, pNode->flag, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkOperatorLeft, &pNode->pLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkOperatorRight, &pNode->pRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkOperatorTimezoneName) != NULL) {
      code = tjsonGetStringValue1(pJson, jkOperatorTimezoneName,
                                 pNode->timezoneName, sizeof(pNode->timezoneName));
    }
    if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
      code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                            (void**)&pNode->tz,
                                            &pNode->ownsTimezone);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToCharsetCxt(pJson, jkOperatorCharsetName, &pNode->charsetCxt);
  }

  return code;
}

static const char* jkLogicCondType = "CondType";
static const char* jkLogicCondParameters = "Parameters";

static int32_t logicConditionNodeToJson(const void* pObj, SJson* pJson) {
  const SLogicConditionNode* pNode = (const SLogicConditionNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkLogicCondType, pNode->condType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkLogicCondParameters, pNode->pParameterList);
  }

  return code;
}

static int32_t jsonToLogicConditionNode(const SJson* pJson, void* pObj) {
  SLogicConditionNode* pNode = (SLogicConditionNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkLogicCondType, pNode->condType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkLogicCondParameters, &pNode->pParameterList);
  }

  return code;
}

static const char* jkFunctionName = "Name";
static const char* jkFunctionId = "Id";
static const char* jkFunctionType = "Type";
static const char* jkFunctionParameter = "Parameters";
static const char* jkFunctionOver = "Over";
static const char* jkFunctionUdfBufSize = "UdfBufSize";
static const char* jkFunctionHasPk = "HasPk";
static const char* jkFunctionPkBytes = "PkBytes";
static const char* jkFunctionIsMergeFunc = "IsMergeFunc";
static const char* jkFunctionMergeFuncOf = "MergeFuncOf";
static const char* jkFunctionTrimType = "TrimType";
static const char* jkFunctionSrcFuncInputDT = "SrcFuncInputDataType";
static const char* jkFunctionIsDistinct = "IsDistinct";
static const char* jkSampleParamIdx = "SampleParamIdx";
static const char* jkFunctionIgnoreResultRowCount = "IgnoreResultRowCount";
static const char* jkFunctionTzName = "TzName";
static const char* jkFunctionCharsetName = "CharsetName";

static int32_t functionNodeToJson(const void* pObj, SJson* pJson) {
  const SFunctionNode* pNode = (const SFunctionNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkFunctionName, pNode->functionName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFunctionId, pNode->funcId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFunctionType, pNode->funcType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkFunctionParameter, pNode->pParameterList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFunctionOver, nodeToJson, pNode->pOver);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFunctionUdfBufSize, pNode->udfBufSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkFunctionHasPk, pNode->hasPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFunctionPkBytes, pNode->pkBytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkFunctionIsMergeFunc, pNode->hasOriginalFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFunctionMergeFuncOf, pNode->originalFuncId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFunctionTrimType, pNode->trimType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFunctionSrcFuncInputDT, dataTypeToJson, &pNode->srcFuncInputType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkFunctionIsDistinct, pNode->isDistinct);
  }
  if (!code && pNode->sampleParamIdx) {
    code = tjsonAddIntegerToObject(pJson, jkSampleParamIdx,
                                   pNode->sampleParamIdx);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->ignoreResultRowCount) {
    code = tjsonAddBoolToObject(pJson, jkFunctionIgnoreResultRowCount, pNode->ignoreResultRowCount);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tzName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, jkFunctionTzName, pNode->tzName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToJson(pJson, jkFunctionCharsetName, pNode->charsetCxt);
  }
  return code;
}

static int32_t jsonToFunctionNode(const SJson* pJson, void* pObj) {
  SFunctionNode* pNode = (SFunctionNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkFunctionName, pNode->functionName, sizeof(pNode->functionName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkFunctionId, &pNode->funcId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkFunctionType, &pNode->funcType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkFunctionParameter, &pNode->pParameterList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFunctionOver, &pNode->pOver);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkFunctionUdfBufSize, &pNode->udfBufSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkFunctionHasPk, &pNode->hasPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkFunctionPkBytes, &pNode->pkBytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkFunctionIsMergeFunc, &pNode->hasOriginalFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkFunctionMergeFuncOf, &pNode->originalFuncId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkFunctionTrimType, pNode->trimType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkFunctionSrcFuncInputDT, jsonToDataType, &pNode->srcFuncInputType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkFunctionIsDistinct, &pNode->isDistinct);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkFunctionIgnoreResultRowCount, &pNode->ignoreResultRowCount);
  }
  if (!code) {
    code = tjsonGetIntValue(pJson, jkSampleParamIdx, &pNode->sampleParamIdx);
  }
  // tzName is optional (absent for non-timezone functions or old plans)
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkFunctionTzName, pNode->tzName, sizeof(pNode->tzName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToCharsetCxt(pJson, jkFunctionCharsetName, &pNode->charsetCxt);
  }

  return code;
}

static const char* jkTableDbName = "DbName";
static const char* jkTableTableName = "tableName";
static const char* jkTableTableAlias = "tableAlias";

static int32_t tableNodeToJson(const void* pObj, SJson* pJson) {
  const STableNode* pNode = (const STableNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkTableDbName, pNode->dbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkTableTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkTableTableAlias, pNode->tableAlias);
  }

  return code;
}

static int32_t jsonToTableNode(const SJson* pJson, void* pObj) {
  STableNode* pNode = (STableNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkTableDbName, pNode->dbName, sizeof(pNode->dbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkTableTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkTableTableAlias, pNode->tableAlias, sizeof(pNode->tableAlias));
  }

  return code;
}

static int32_t timeAlignTableNodeToJson(const void* pObj, SJson* pJson) {
  const STimeAlignTableNode* pNode = pObj;
  TAOS_CHECK_RETURN(tableNodeToJson(pObj, pJson));
  TAOS_CHECK_RETURN(tjsonAddStringToObject(pJson, "InputDb", pNode->dbName));
  TAOS_CHECK_RETURN(tjsonAddStringToObject(pJson, "InputTable", pNode->tbName));
  TAOS_CHECK_RETURN(tjsonAddBoolToObject(pJson, "OutputRaw", pNode->outputRaw));
  if (pNode->columnList != NULL) TAOS_CHECK_RETURN(tjsonAddStringToObject(pJson, "Columns", pNode->columnList));
  return tjsonAddObject(pJson, "Input", nodeToJson, pNode->pRealTableNode);
}

static int32_t jsonToTimeAlignTableNode(const SJson* pJson, void* pObj) {
  STimeAlignTableNode* pNode = pObj;
  TAOS_CHECK_RETURN(jsonToTableNode(pJson, pObj));
  TAOS_CHECK_RETURN(tjsonGetStringValue1(pJson, "InputDb", pNode->dbName, sizeof(pNode->dbName)));
  TAOS_CHECK_RETURN(tjsonGetStringValue1(pJson, "InputTable", pNode->tbName, sizeof(pNode->tbName)));
  TAOS_CHECK_RETURN(tjsonGetBoolValue(pJson, "OutputRaw", &pNode->outputRaw));
  TAOS_CHECK_RETURN(tjsonDupStringValue(pJson, "Columns", &pNode->columnList));
  return jsonToNodeObject(pJson, "Input", &pNode->pRealTableNode);
}

static const char* jkRealTableMetaSize = "MetaSize";
static const char* jkRealTableMeta = "Meta";
static const char* jkRealTableVgroupsInfoSize = "VgroupsInfoSize";
static const char* jkRealTableVgroupsInfo = "VgroupsInfo";

static int32_t realTableNodeToJson(const void* pObj, SJson* pJson) {
  const SRealTableNode* pNode = (const SRealTableNode*)pObj;

  int32_t code = tableNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code && pNode->cqBindingId != 0) {
    code = tjsonAddIntegerToObject(pJson, "CqBindingId", pNode->cqBindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRealTableMetaSize, TABLE_META_FULL_SIZE(pNode->pMeta));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkRealTableMeta, tableMetaToJson, pNode->pMeta);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRealTableVgroupsInfoSize, VGROUPS_INFO_SIZE(pNode->pVgroupList));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkRealTableVgroupsInfo, vgroupsInfoToJson, pNode->pVgroupList);
  }
  return code;
}

static int32_t jsonToRealTableNode(const SJson* pJson, void* pObj) {
  SRealTableNode* pNode = (SRealTableNode*)pObj;

  int32_t objSize = 0;
  int32_t code = jsonToTableNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, "CqBindingId", &pNode->cqBindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRealTableMetaSize, &objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    objSize = tableMetaJsonBufSize(pJson, jkRealTableMeta);
    code = objSize < 0 ? TSDB_CODE_INVALID_JSON_FORMAT
                       : tjsonMakeObject(pJson, jkRealTableMeta, jsonToTableMeta, (void**)&pNode->pMeta, objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRealTableVgroupsInfoSize, &objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToVgroupsInfoObject(pJson, jkRealTableVgroupsInfo, (void**)&pNode->pVgroupList);
  }
  return code;
}

static const char* jkTempTableSubquery = "Subquery";
static const char* jkTempTableHasExplicitAlias = "HasExplicitAlias";
static const char* jkTempTableFromVstExpansion = "FromVstExpansion";

static int32_t tempTableNodeToJson(const void* pObj, SJson* pJson) {
  const STempTableNode* pNode = (const STempTableNode*)pObj;

  int32_t code = tableNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTempTableSubquery, nodeToJson, pNode->pSubquery);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->hasExplicitAlias) {
    code = tjsonAddBoolToObject(pJson, jkTempTableHasExplicitAlias, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->fromVstExpansion) {
    code = tjsonAddBoolToObject(pJson, jkTempTableFromVstExpansion, true);
  }

  return code;
}

static int32_t jsonToTempTableNode(const SJson* pJson, void* pObj) {
  STempTableNode* pNode = (STempTableNode*)pObj;

  int32_t code = jsonToTableNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTempTableSubquery, &pNode->pSubquery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->hasExplicitAlias = false;
    if (NULL != tjsonGetObjectItem(pJson, jkTempTableHasExplicitAlias)) {
      code = tjsonGetBoolValue(pJson, jkTempTableHasExplicitAlias, &pNode->hasExplicitAlias);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->fromVstExpansion = false;
    if (NULL != tjsonGetObjectItem(pJson, jkTempTableFromVstExpansion)) {
      code = tjsonGetBoolValue(pJson, jkTempTableFromVstExpansion, &pNode->fromVstExpansion);
    }
  }

  return code;
}

static const char* jkJoinTableJoinType = "JoinType";
static const char* jkJoinTableSubType = "SubType";
static const char* jkJoinTableLeft = "Left";
static const char* jkJoinTableRight = "Right";
static const char* jkJoinTableOnCond = "OnCond";
static const char* jkJoinTableIsCrossJoin = "IsCrossJoin";

static int32_t joinTableNodeToJson(const void* pObj, SJson* pJson) {
  const SJoinTableNode* pNode = (const SJoinTableNode*)pObj;

  int32_t code = tableNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinTableJoinType, pNode->joinType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkJoinTableSubType, pNode->subType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinTableLeft, nodeToJson, pNode->pLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinTableRight, nodeToJson, pNode->pRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkJoinTableOnCond, nodeToJson, pNode->pOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkJoinTableIsCrossJoin, pNode->isCrossJoin);
  }

  return code;
}

static int32_t jsonToJoinTableNode(const SJson* pJson, void* pObj) {
  SJoinTableNode* pNode = (SJoinTableNode*)pObj;

  int32_t code = jsonToTableNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinTableJoinType, pNode->joinType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkJoinTableSubType, pNode->subType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinTableLeft, &pNode->pLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinTableRight, &pNode->pRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkJoinTableOnCond, &pNode->pOnCond);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkJoinTableIsCrossJoin)) {
    code = tjsonGetBoolValue(pJson, jkJoinTableIsCrossJoin, &pNode->isCrossJoin);
  }

  return code;
}

static const char* jkVirtualTableMetaSize = "MetaSize";
static const char* jkVirtuaTableMeta = "Meta";
static const char* jkVirtuaTableVgroupsInfoSize = "VgroupsInfoSize";
static const char* jkVirtuaTableVgroupsInfo = "VgroupsInfo";
static const char* jkVirtuaTableRefTables = "RefTables";
static const char* jkVirtualTableHasFilterCond = "HasFilterCond";
static const char* jkVirtualTablePlaceholderType = "PlaceHolderType";

static int32_t virtualTableNodeToJson(const void* pObj, SJson* pJson) {
  const SVirtualTableNode* pNode = (const SVirtualTableNode*)pObj;

  int32_t code = tableNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code && pNode->cqBindingId != 0) {
    code = tjsonAddIntegerToObject(pJson, "CqBindingId", pNode->cqBindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTableMetaSize, TABLE_META_FULL_SIZE(pNode->pMeta));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkVirtuaTableMeta, tableMetaToJson, pNode->pMeta);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVirtuaTableVgroupsInfoSize, VGROUPS_INFO_SIZE(pNode->pVgroupList));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkVirtuaTableVgroupsInfo, vgroupsInfoToJson, pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkVirtuaTableRefTables, pNode->refTables);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkVirtualTableHasFilterCond, pNode->hasFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code && SP_NONE != pNode->placeholderType) {
    code = tjsonAddIntegerToObject(pJson, jkVirtualTablePlaceholderType, pNode->placeholderType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "HasReferenceBinding", pNode->hasReferenceBinding);
  }

  return code;
}

static int32_t jsonToVirtualTableNode(const SJson* pJson, void* pObj) {
  SVirtualTableNode* pNode = (SVirtualTableNode*)pObj;

  int32_t objSize = 0;
  int32_t code = jsonToTableNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "CqBindingId")) {
    code = tjsonGetIntValue(pJson, "CqBindingId", &pNode->cqBindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkVirtualTableMetaSize, &objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    objSize = tableMetaJsonBufSize(pJson, jkVirtuaTableMeta);
    code = objSize < 0 ? TSDB_CODE_INVALID_JSON_FORMAT
                       : tjsonMakeObject(pJson, jkVirtuaTableMeta, jsonToTableMeta, (void**)&pNode->pMeta, objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkVirtuaTableVgroupsInfoSize, &objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToVgroupsInfoObject(pJson, jkVirtuaTableVgroupsInfo, (void**)&pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkVirtuaTableRefTables, &pNode->refTables);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkVirtualTableHasFilterCond, &pNode->hasFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkVirtualTablePlaceholderType)) {
    tjsonGetNumberValue(pJson, jkVirtualTablePlaceholderType, pNode->placeholderType, code);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, "HasReferenceBinding")) {
    code = tjsonGetBoolValue(pJson, "HasReferenceBinding", &pNode->hasReferenceBinding);
  }

  return code;
}

static const char* jkPlaceHolderTableMetaSize = "MetaSize";
static const char* jkPlaceHolderTableMeta = "Meta";
static const char* jkPlaceHolderTableVgroupsInfoSize = "VgroupsInfoSize";
static const char* jkPlaceHolderTableVgroupsInfo = "VgroupsInfo";
static const char* jkPlaceHolderTablePlaceholderType = "PlaceHolderType";

static int32_t placeHolderTableNodeToJson(const void* pObj, SJson* pJson) {
  const SPlaceHolderTableNode* pNode = (const SPlaceHolderTableNode*)pObj;

  int32_t code = tableNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPlaceHolderTableMetaSize, TABLE_META_FULL_SIZE(pNode->pMeta));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkPlaceHolderTableMeta, tableMetaToJson, pNode->pMeta);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPlaceHolderTableVgroupsInfoSize, VGROUPS_INFO_SIZE(pNode->pVgroupList));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkPlaceHolderTableVgroupsInfo, vgroupsInfoToJson, pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkPlaceHolderTablePlaceholderType, pNode->placeholderType);
  }
  return code;
}

static int32_t jsonToPlaceHolderTableNode(const SJson* pJson, void* pObj) {
  SPlaceHolderTableNode* pNode = (SPlaceHolderTableNode*)pObj;
  int32_t                code = jsonToTableNode(pJson, pObj);
  int32_t                objSize = 0;
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkPlaceHolderTableMetaSize, &objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    objSize = tableMetaJsonBufSize(pJson, jkPlaceHolderTableMeta);
    code = objSize < 0 ? TSDB_CODE_INVALID_JSON_FORMAT
                       : tjsonMakeObject(pJson, jkPlaceHolderTableMeta, jsonToTableMeta, (void**)&pNode->pMeta, objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkPlaceHolderTableVgroupsInfoSize, &objSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToVgroupsInfoObject(pJson, jkPlaceHolderTableVgroupsInfo, (void**)&pNode->pVgroupList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkPlaceHolderTablePlaceholderType, pNode->placeholderType, code);
  }
  return code;
}

static const char* jkSlidingWindowOffset = "Offset";
static const char* jkSlidingWindowSlidingVal = "SlidingVal";

static int32_t slidingWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SSlidingWindowNode* pNode = (const SSlidingWindowNode*)pObj;
  int32_t                   code = tjsonAddObject(pJson, jkSlidingWindowOffset, nodeToJson, pNode->pOffset);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSlidingWindowSlidingVal, nodeToJson, pNode->pSlidingVal);
  }
  return code;
}

static int32_t jsonToSlidingWindowNode(const SJson* pJson, void* pObj) {
  SSlidingWindowNode* pNode = (SSlidingWindowNode*)pObj;
  int32_t             code = jsonToNodeObject(pJson, jkSlidingWindowOffset, (SNode**)&pNode->pOffset);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSlidingWindowSlidingVal, (SNode**)&pNode->pSlidingVal);
  }

  return code;
}

static const char* jkPeriodWindowOffset = "Offset";
static const char* jkPeriodWindowPeriod = "Period";

static int32_t periodWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SPeriodWindowNode* pNode = (const SPeriodWindowNode*)pObj;
  int32_t                  code = tjsonAddObject(pJson, jkPeriodWindowPeriod, nodeToJson, pNode->pPeroid);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkPeriodWindowOffset, nodeToJson, pNode->pOffset);
  }
  return code;
}

static int32_t jsonToPeriodWindowNode(const SJson* pJson, void* pObj) {
  SPeriodWindowNode* pNode = (SPeriodWindowNode*)pObj;
  int32_t            code = jsonToNodeObject(pJson, jkPeriodWindowPeriod, (SNode**)&pNode->pPeroid);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkPeriodWindowOffset, (SNode**)&pNode->pOffset);
  }

  return code;
}

static const char* jkStreamWindowPlanLayers = "Layers";

static int32_t streamWindowPlanNodeToJson(const void* pObj, SJson* pJson) {
  const SStreamWindowPlanNode* pNode = (const SStreamWindowPlanNode*)pObj;
  return nodeListToJson(pJson, jkStreamWindowPlanLayers, pNode->pLayers);
}

static int32_t jsonToStreamWindowPlanNode(const SJson* pJson, void* pObj) {
  SStreamWindowPlanNode* pNode = (SStreamWindowPlanNode*)pObj;
  return jsonToNodeList(pJson, jkStreamWindowPlanLayers, &pNode->pLayers);
}

static const char* jkStreamWindowLayerName = "Name";
static const char* jkStreamWindowLayerWindow = "Window";

static int32_t streamWindowLayerNodeToJson(const void* pObj, SJson* pJson) {
  const SStreamWindowLayerNode* pNode = (const SStreamWindowLayerNode*)pObj;
  int32_t                       code = tjsonAddStringToObject(pJson, jkStreamWindowLayerName, pNode->name);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStreamWindowLayerWindow, nodeToJson, pNode->pWindow);
  }
  return code;
}

static int32_t jsonToStreamWindowLayerNode(const SJson* pJson, void* pObj) {
  SStreamWindowLayerNode* pNode = (SStreamWindowLayerNode*)pObj;
  int32_t                 code = tjsonGetStringValue1(pJson, jkStreamWindowLayerName, pNode->name, sizeof(pNode->name));
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkStreamWindowLayerWindow, &pNode->pWindow);
  }
  return code;
}

static const char* jkStreamTriggerTriggerWindow = "TriggerWindow";
static const char* jkStreamTriggerTriggerTable = "TriggerTable";
static const char* jkStreamTriggerOptions = "Options";
static const char* jkStreamTriggerNotify = "Notify";
static const char* jkStreamTriggerPartitionList = "PartitionList";
static const char* jkStreamTriggerRollupTagList = "RollupTagList";

static int32_t streamTriggerNodeToJson(const void* pObj, SJson* pJson) {
  const SStreamTriggerNode* pNode = (const SStreamTriggerNode*)pObj;
  int32_t code = tjsonAddObject(pJson, jkStreamTriggerTriggerWindow, nodeToJson, pNode->pTriggerWindow);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStreamTriggerTriggerTable, nodeToJson, pNode->pTrigerTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStreamTriggerOptions, nodeToJson, pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStreamTriggerNotify, nodeToJson, pNode->pNotify);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkStreamTriggerPartitionList, pNode->pPartitionList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkStreamTriggerRollupTagList, pNode->pRollupTagList);
  }
  return code;
}

static int32_t jsonToStreamTriggerNode(const SJson* pJson, void* pObj) {
  SStreamTriggerNode* pNode = (SStreamTriggerNode*)pObj;
  int32_t             code = jsonToNodeObject(pJson, jkStreamTriggerTriggerWindow, (SNode**)&pNode->pTriggerWindow);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkStreamTriggerTriggerTable, (SNode**)&pNode->pTrigerTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkStreamTriggerOptions, (SNode**)&pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkStreamTriggerNotify, (SNode**)&pNode->pNotify);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkStreamTriggerPartitionList, &pNode->pPartitionList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkStreamTriggerRollupTagList, &pNode->pRollupTagList);
  }
  return code;
}

static const char* jkStreamDbName = "DbName";
static const char* jkStreamStreamName = "StreamName";

static int32_t streamNodeToJson(const void* pObj, SJson* pJson) {
  const SStreamNode* pNode = (const SStreamNode*)pObj;
  int32_t            code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkStreamDbName, pNode->dbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkStreamStreamName, pNode->streamName);
  }
  return code;
}

static int32_t jsonToStreamNode(const SJson* pJson, void* pObj) {
  SStreamNode* pNode = (SStreamNode*)pObj;
  int32_t      code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkStreamDbName, pNode->dbName, sizeof(pNode->dbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkStreamStreamName, pNode->streamName, sizeof(pNode->streamName));
  }
  return code;
}

static const char* jkStreamTagDefTagName = "TagName";
static const char* jkStreamTagDefDataType = "DataType";
static const char* jkStreamTagDefTagExpr = "TagExpr";
static const char* jkStreamTagDefComment = "Comment";

static int32_t streamTagDefNodeToJson(const void* pObj, SJson* pJson) {
  const SStreamTagDefNode* pNode = (const SStreamTagDefNode*)pObj;
  int32_t                  code = tjsonAddStringToObject(pJson, jkStreamTagDefTagName, pNode->tagName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStreamTagDefDataType, dataTypeToJson, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStreamTagDefTagExpr, nodeToJson, pNode->pTagExpr);
  }
  return code;
}

static int32_t jsonToStreamTagDefNode(const SJson* pJson, void* pObj) {
  SStreamTagDefNode* pNode = (SStreamTagDefNode*)pObj;
  int32_t            code = tjsonGetStringValue1(pJson, jkStreamTagDefTagName, pNode->tagName, sizeof(pNode->tagName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkStreamTagDefDataType, jsonToDataType, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkStreamTagDefTagExpr, &pNode->pTagExpr);
  }
  return code;
}

static const char* jkExternalWindowProjectionList = "ProjectionList";
static const char* jkExternalWindowAggFuncList = "AggFuncList";
static const char* jkExternalWindowStartTime = "StartTime";
static const char* jkExternalWindowEndTime = "EndTime";
static const char* jkExternalWindowCol = "Col";

static int32_t externalWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SExternalWindowNode* pNode = (const SExternalWindowNode*)pObj;
  int32_t                    code = nodeListToJson(pJson, jkExternalWindowProjectionList, pNode->pProjectionList);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkExternalWindowAggFuncList, pNode->pAggFuncList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExternalWindowStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkExternalWindowEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkExternalWindowCol, nodeToJson, pNode->pCol);
  }
  return code;
}

static int32_t jsonToExternalWindowNode(const SJson* pJson, void* pObj) {
  SExternalWindowNode* pNode = (SExternalWindowNode*)pObj;
  int32_t              code = jsonToNodeList(pJson, jkExternalWindowProjectionList, &pNode->pProjectionList);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkExternalWindowAggFuncList, &pNode->pAggFuncList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkExternalWindowStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkExternalWindowEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkExternalWindowCol, (SNode**)&pNode->pCol);
  }
  return code;
}

static const char* jkGroupingSetType = "GroupingSetType";
static const char* jkGroupingSetParameter = "Parameters";

static int32_t groupingSetNodeToJson(const void* pObj, SJson* pJson) {
  const SGroupingSetNode* pNode = (const SGroupingSetNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkGroupingSetType, pNode->groupingSetType);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkGroupingSetParameter, pNode->pParameterList);
  }

  return code;
}

static int32_t jsonToGroupingSetNode(const SJson* pJson, void* pObj) {
  SGroupingSetNode* pNode = (SGroupingSetNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  tjsonGetNumberValue(pJson, jkGroupingSetType, pNode->groupingSetType, code);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkGroupingSetParameter, &pNode->pParameterList);
  }

  return code;
}

static const char* jkOrderByExprExpr = "Expr";
static const char* jkOrderByExprOrder = "Order";
static const char* jkOrderByExprNullOrder = "NullOrder";
static const char* jkOrderByExprWindowKey = "IsWindowKey";
static const char* jkOrderByExprQueryPartitionKey = "IsQueryPartitionKey";

static int32_t orderByExprNodeToJson(const void* pObj, SJson* pJson) {
  const SOrderByExprNode* pNode = (const SOrderByExprNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkOrderByExprExpr, nodeToJson, pNode->pExpr);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkOrderByExprOrder, pNode->order);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkOrderByExprNullOrder, pNode->nullOrder);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isWindowKey) {
    code = tjsonAddBoolToObject(pJson, jkOrderByExprWindowKey, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isQueryPartitionKey) {
    code = tjsonAddBoolToObject(pJson, jkOrderByExprQueryPartitionKey, true);
  }

  return code;
}

static int32_t jsonToOrderByExprNode(const SJson* pJson, void* pObj) {
  SOrderByExprNode* pNode = (SOrderByExprNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkOrderByExprExpr, &pNode->pExpr);
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkOrderByExprOrder, pNode->order, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkOrderByExprNullOrder, pNode->nullOrder, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkOrderByExprWindowKey, &pNode->isWindowKey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkOrderByExprQueryPartitionKey, &pNode->isQueryPartitionKey);
  }

  return code;
}

static const char* jkLimitLimit = "Limit";
static const char* jkLimitOffset = "Offset";

static int32_t limitNodeToJson(const void* pObj, SJson* pJson) {
  const SLimitNode* pNode = (const SLimitNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkLimitLimit, nodeToJson, pNode->limit);
  if (TSDB_CODE_SUCCESS == code && pNode->offset) {
    code = tjsonAddObject(pJson, jkLimitOffset, nodeToJson, pNode->offset);
  }

  return code;
}

static int32_t jsonToLimitNode(const SJson* pJson, void* pObj) {
  SLimitNode* pNode = (SLimitNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkLimitLimit, (SNode**)&pNode->limit);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkLimitOffset, (SNode**)&pNode->offset);
  }

  return code;
}

static const char* jkStateWindowCol = "StateWindowCol";
static const char* jkStateWindowExprList = "StateWindowExprList";
static const char* jkStateWindowExprCompat = "StateWindowExpr";
static const char* jkStateWindowTrueForLimit = "TrueForLimit";
static const char* jkStateWindowExtend = "Extend";
static const char* jkStateWindowZerothList = "ZerothList";
static const char* jkStateWindowZerothCompat = "Zeroth";

static int32_t stateWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SStateWindowNode* pNode = (const SStateWindowNode*)pObj;
  int32_t                 code = tjsonAddObject(pJson, jkStateWindowCol, nodeToJson, pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkStateWindowExprList, pNode->pExprList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStateWindowTrueForLimit, nodeToJson, pNode->pTrueForLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkStateWindowExtend, nodeToJson, pNode->pExtend);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkStateWindowZerothList, pNode->pZerothList);
  }
  return code;
}

static int32_t jsonToStateWindowNode(const SJson* pJson, void* pObj) {
  SStateWindowNode* pNode = (SStateWindowNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkStateWindowCol, (SNode**)&pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkStateWindowExprList, &pNode->pExprList);
  }
  /* V1 compat: old "StateWindowExpr" single object */
  if (TSDB_CODE_SUCCESS == code && NULL == pNode->pExprList) {
    SNode* pExpr = NULL;
    code = jsonToNodeObject(pJson, jkStateWindowExprCompat, &pExpr);
    if (TSDB_CODE_SUCCESS == code && pExpr != NULL) {
      code = nodesListMakeStrictAppend(&pNode->pExprList, pExpr);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkStateWindowTrueForLimit, (SNode**)&pNode->pTrueForLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkStateWindowExtend, (SNode**)&pNode->pExtend);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkStateWindowZerothList, &pNode->pZerothList);
  }
  /* V1 compat: old "Zeroth" single object */
  if (TSDB_CODE_SUCCESS == code && NULL == pNode->pZerothList) {
    SNode* pZeroth = NULL;
    code = jsonToNodeObject(pJson, jkStateWindowZerothCompat, &pZeroth);
    if (TSDB_CODE_SUCCESS == code && pZeroth != NULL) {
      code = nodesListMakeStrictAppend(&pNode->pZerothList, pZeroth);
    }
  }
  return code;
}

static const char* jkSessionWindowTsPrimaryKey = "TsPrimaryKey";
static const char* jkSessionWindowGap = "Gap";

static int32_t sessionWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SSessionWindowNode* pNode = (const SSessionWindowNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkSessionWindowTsPrimaryKey, nodeToJson, pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSessionWindowGap, nodeToJson, pNode->pGap);
  }
  return code;
}

static int32_t jsonToSessionWindowNode(const SJson* pJson, void* pObj) {
  SSessionWindowNode* pNode = (SSessionWindowNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkSessionWindowTsPrimaryKey, (SNode**)&pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSessionWindowGap, (SNode**)&pNode->pGap);
  }
  return code;
}

static const char* jkEventWindowTsPrimaryKey = "TsPrimaryKey";
static const char* jkEventWindowStartCond = "StartCond";
static const char* jkEventWindowEndCond = "EndCond";
static const char* jkEventWindowTrueForLimit = "TrueForLimit";

static int32_t eventWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SEventWindowNode* pNode = (const SEventWindowNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkEventWindowTsPrimaryKey, nodeToJson, pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkEventWindowStartCond, nodeToJson, pNode->pStartCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkEventWindowEndCond, nodeToJson, pNode->pEndCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkEventWindowTrueForLimit, nodeToJson, pNode->pTrueForLimit);
  }
  return code;
}

static int32_t jsonToEventWindowNode(const SJson* pJson, void* pObj) {
  SEventWindowNode* pNode = (SEventWindowNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkEventWindowTsPrimaryKey, &pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkEventWindowStartCond, &pNode->pStartCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkEventWindowEndCond, &pNode->pEndCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkEventWindowTrueForLimit, &pNode->pTrueForLimit);
  }
  return code;
}

static const char* jkEventStartLeafCond = "Cond";
static const char* jkEventStartLeafTrueFor = "TrueFor";

static int32_t eventStartLeafNodeToJson(const void* pObj, SJson* pJson) {
  const SEventStartLeafNode* pNode = (const SEventStartLeafNode*)pObj;
  int32_t                    code = tjsonAddObject(pJson, jkEventStartLeafCond, nodeToJson, pNode->pCond);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkEventStartLeafTrueFor, nodeToJson, pNode->pTrueFor);
  }
  return code;
}

static int32_t jsonToEventStartLeafNode(const SJson* pJson, void* pObj) {
  SEventStartLeafNode* pNode = (SEventStartLeafNode*)pObj;
  int32_t              code = jsonToNodeObject(pJson, jkEventStartLeafCond, &pNode->pCond);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkEventStartLeafTrueFor, &pNode->pTrueFor);
  }
  return code;
}

static const char* jkCountWindowTsPrimaryKey = "CountTsPrimaryKey";
static const char* jkCountWindowCount = "CountWindowCount";
static const char* jkCountWindowSliding = "CountWindowSliding";

static int32_t countWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SCountWindowNode* pNode = (const SCountWindowNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkCountWindowTsPrimaryKey, nodeToJson, pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCountWindowCount, pNode->windowCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCountWindowSliding, pNode->windowSliding);
  }
  return code;
}

static int32_t jsonToCountWindowNode(const SJson* pJson, void* pObj) {
  SCountWindowNode* pNode = (SCountWindowNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkCountWindowTsPrimaryKey, &pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkCountWindowCount, &pNode->windowCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkCountWindowSliding, &pNode->windowSliding);
  }
  return code;
}

static const char* jkAnomalyWindowTsPrimaryKey = "AnomalyTsPrimaryKey";
static const char* jkAnomalyWindowExpr = "AnomalyWindowExpr";
static const char* jkAnomalyWindowOption = "AnomalyWindowOpt";

static int32_t anomalyWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SAnomalyWindowNode* pNode = (const SAnomalyWindowNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkAnomalyWindowTsPrimaryKey, nodeToJson, pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkAnomalyWindowExpr, pNode->pExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAnomalyWindowOption, pNode->anomalyOpt);
  }
  return code;
}

static int32_t jsonToAnomalyWindowNode(const SJson* pJson, void* pObj) {
  SAnomalyWindowNode* pNode = (SAnomalyWindowNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkAnomalyWindowTsPrimaryKey, &pNode->pCol);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkAnomalyWindowExpr, &pNode->pExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAnomalyWindowOption, pNode->anomalyOpt, sizeof(pNode->anomalyOpt));
  }
  return code;
}

static const char* jkTrueForType = "TrueForType";
static const char* jkTrueForDuration = "Duration";
static const char* jkTrueForCount = "Count";

static int32_t trueForNodeToJson(const void* pObj, SJson* pJson) {
  const STrueForNode* pNode = (const STrueForNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkTrueForType, pNode->trueForType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTrueForDuration, nodeToJson, pNode->pDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTrueForCount, pNode->count);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pCount != NULL) {
    code = tjsonAddObject(pJson, "CountTag", nodeToJson, pNode->pCount);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pStartLimit != NULL) {
    code = tjsonAddObject(pJson, "StartLimit", nodeToJson, pNode->pStartLimit);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pEndLimit != NULL) {
    code = tjsonAddObject(pJson, "EndLimit", nodeToJson, pNode->pEndLimit);
  }
  return code;
}

static int32_t jsonToTrueForNode(const SJson* pJson, void* pObj) {
  STrueForNode* pNode = (STrueForNode*)pObj;

  int32_t trueForType = 0;
  int32_t code = tjsonGetIntValue(pJson, jkTrueForType, &trueForType);
  if (TSDB_CODE_SUCCESS == code) {
    pNode->trueForType = (ETrueForType)trueForType;
    code = jsonToNodeObject(pJson, jkTrueForDuration, &pNode->pDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkTrueForCount, &pNode->count);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "CountTag", &pNode->pCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "StartLimit", &pNode->pStartLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "EndLimit", &pNode->pEndLimit);
  }
  return code;
}

static const char* jkIntervalWindowInterval = "Interval";
static const char* jkIntervalWindowOffset = "Offset";
static const char* jkIntervalWindowSliding = "Sliding";
static const char* jkIntervalWindowSlidingOffset = "SlidingOffset";
static const char* jkIntervalWindowFill = "Fill";
static const char* jkIntervalWindowTsPk = "TsPk";
static const char* jkIntervalStartTime = "StartTime";
static const char* jkIntervalEndTime = "EndTime";

static int32_t intervalWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SIntervalWindowNode* pNode = (const SIntervalWindowNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkIntervalWindowInterval, nodeToJson, pNode->pInterval);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIntervalWindowOffset, nodeToJson, pNode->pOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIntervalWindowSliding, nodeToJson, pNode->pSliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIntervalWindowSlidingOffset, nodeToJson, pNode->pSOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, "SourceCols", pNode->pSourceCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIntervalWindowFill, nodeToJson, pNode->pFill);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIntervalWindowTsPk, nodeToJson, pNode->pCol);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkIntervalEndTime, pNode->timeRange.ekey);
  }

  return code;
}

static int32_t jsonToIntervalWindowNode(const SJson* pJson, void* pObj) {
  SIntervalWindowNode* pNode = (SIntervalWindowNode*)pObj;
  pNode->pSourceCols = NULL;

  int32_t code = jsonToNodeObject(pJson, jkIntervalWindowInterval, &pNode->pInterval);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIntervalWindowOffset, &pNode->pOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIntervalWindowSliding, &pNode->pSliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIntervalWindowSlidingOffset, &pNode->pSOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, "SourceCols", &pNode->pSourceCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIntervalWindowFill, &pNode->pFill);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIntervalWindowTsPk, &pNode->pCol);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkIntervalStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkIntervalEndTime, &pNode->timeRange.ekey);
  }

  return code;
}

static const char* jkNodeListDataType = "DataType";
static const char* jkNodeListNodeList = "NodeList";

static int32_t nodeListNodeToJson(const void* pObj, SJson* pJson) {
  const SNodeListNode* pNode = (const SNodeListNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkNodeListNodeList, pNode->pNodeList);
  }

  return code;
}

static int32_t jsonToNodeListNode(const SJson* pJson, void* pObj) {
  SNodeListNode* pNode = (SNodeListNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkNodeListNodeList, &pNode->pNodeList);
  }

  return code;
}

static const char* jkFillMode = "Mode";
static const char* jkFillValues = "Values";
static const char* jkFillWStartTs = "WStartTs";
static const char* jkFillStartTime = "StartTime";
static const char* jkFillEndTime = "EndTime";
static const char* jkFillSurroundingTime = "SurroundingTime";

static int32_t fillNodeToJson(const void* pObj, SJson* pJson) {
  const SFillNode* pNode = (const SFillNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkFillMode, pNode->mode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillValues, nodeToJson, pNode->pValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillWStartTs, nodeToJson, pNode->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillStartTime, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkFillEndTime, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkFillSurroundingTime, nodeToJson,
                          pNode->pSurroundingTime);
  }

  return code;
}

static int32_t jsonToFillNode(const SJson* pJson, void* pObj) {
  SFillNode* pNode = (SFillNode*)pObj;

  int32_t code;
  tjsonGetNumberValue(pJson, jkFillMode, pNode->mode, code);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillValues, &pNode->pValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillWStartTs, &pNode->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillStartTime, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkFillEndTime, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkFillSurroundingTime,
                            &pNode->pSurroundingTime);
  }

  return code;
}

static const char* jkTargetDataBlockId = "DataBlockId";
static const char* jkTargetSlotId = "SlotId";
static const char* jkTargetExpr = "Expr";

static int32_t targetNodeToJson(const void* pObj, SJson* pJson) {
  const STargetNode* pNode = (const STargetNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkTargetDataBlockId, pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTargetSlotId, pNode->slotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTargetExpr, nodeToJson, pNode->pExpr);
  }

  return code;
}

static int32_t jsonToTargetNode(const SJson* pJson, void* pObj) {
  STargetNode* pNode = (STargetNode*)pObj;

  int32_t code = tjsonGetBigIntValue(pJson, jkTargetDataBlockId, &pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkTargetSlotId, &pNode->slotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTargetExpr, &pNode->pExpr);
  }

  return code;
}

static const char* jkSlotDescSlotId = "SlotId";
static const char* jkSlotDescDataType = "DataType";
static const char* jkSlotDescReserve = "Reserve";
static const char* jkSlotDescOutput = "Output";
static const char* jkSlotDescName = "Name";
static const char* jkSlotTag = "Tag";

static int32_t slotDescNodeToJson(const void* pObj, SJson* pJson) {
  const SSlotDescNode* pNode = (const SSlotDescNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkSlotDescSlotId, pNode->slotId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSlotDescDataType, dataTypeToJson, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSlotDescReserve, pNode->reserve);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSlotDescOutput, pNode->output);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkSlotDescName, pNode->name);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSlotTag, pNode->tag);
  }

  return code;
}

static int32_t jsonToSlotDescNode(const SJson* pJson, void* pObj) {
  SSlotDescNode* pNode = (SSlotDescNode*)pObj;

  int32_t code = tjsonGetSmallIntValue(pJson, jkSlotDescSlotId, &pNode->slotId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkSlotDescDataType, jsonToDataType, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSlotDescReserve, &pNode->reserve);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSlotDescOutput, &pNode->output);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkSlotDescName, pNode->name, sizeof(pNode->name));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSlotTag, &pNode->tag);
  }

  return code;
}

static const char* jkColumnDefColName = "ColName";
static const char* jkColumnDefDataType = "DataType";
static const char* jkColumnDefComments = "Comments";
static const char* jkColumnDefSma = "Sma";
static const char* jkColumnDefOptions = "ColumnOptions";
static const char* jkColumnDefTagVal = "TagVal";

static int32_t columnDefNodeToJson(const void* pObj, SJson* pJson) {
  const SColumnDefNode* pNode = (const SColumnDefNode*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkColumnDefColName, pNode->colName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkColumnDefDataType, dataTypeToJson, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkColumnDefSma, pNode->sma);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkColumnDefOptions, nodeToJson, pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkColumnDefTagVal, nodeToJson, pNode->pTagVal);
  }

  return code;
}

static int32_t jsonToColumnDefNode(const SJson* pJson, void* pObj) {
  SColumnDefNode* pNode = (SColumnDefNode*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkColumnDefColName, pNode->colName, sizeof(pNode->colName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkColumnDefDataType, jsonToDataType, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkColumnDefSma, &pNode->sma);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkColumnDefOptions, (SNode**)&pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkColumnDefTagVal, (SNode**)&pNode->pTagVal);
  }
  return code;
}

static const char* jkDownstreamSourceAddr = "Addr";
static const char* jkDownstreamSourceClientId = "ClientId";
static const char* jkDownstreamSourceTaskId = "TaskId";
static const char* jkDownstreamSourceSeriousId = "SeriousId";
static const char* jkDownstreamSourceExecId = "ExecId";
static const char* jkDownstreamSourceFetchMsgType = "FetchMsgType";
static const char* jkDownstreamSourceProducerQueryId = "ProducerQueryId";
static const char* jkDownstreamSourceOutputShardId = "OutputShardId";
static const char* jkDownstreamSourceExchangeId = "ExchangeId";
static const char* jkDownstreamSourceOutputShardVersion = "OutputShardVersion";
static const char* jkDownstreamSourceRouteId = "RouteId";
static const char* jkDownstreamSourceRouteVersion = "RouteVersion";
static const char* jkDownstreamSourceRangeType = "SourceRangeType";
static const char* jkDownstreamSourceRangeTableListVersion = "SourceRangeTableListVersion";
static const char* jkDownstreamSourceRangeOrdinalBegin = "SourceRangeOrdinalBegin";
static const char* jkDownstreamSourceRangeOrdinalEnd = "SourceRangeOrdinalEnd";
static const char* jkDownstreamSourceRangeTimeBegin = "SourceRangeTimeBegin";
static const char* jkDownstreamSourceRangeTimeEnd = "SourceRangeTimeEnd";
static const char* jkDownstreamSourceLocalExec = "LocalExec";
static const char* jkDownstreamSourceFollowerRead = "AllowFollowerRead";
static const char* jkDownstreamSourceBlockHandoff = "BlockHandoff";

static int32_t downstreamSourceNodeToJson(const void* pObj, SJson* pJson) {
  const SDownstreamSourceNode* pNode = (const SDownstreamSourceNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkDownstreamSourceAddr, queryNodeAddrToJson, &pNode->addr);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceClientId, pNode->clientId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceTaskId, pNode->taskId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceSeriousId, pNode->sId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceExecId, pNode->execId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceFetchMsgType, pNode->fetchMsgType);
  }
  if (TSDB_CODE_SUCCESS == code && 0 != pNode->producerQueryId) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceProducerQueryId, pNode->producerQueryId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceOutputShardId, pNode->outputShardId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceExchangeId, pNode->exchangeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceOutputShardVersion, pNode->outputShardVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRouteId, pNode->routeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRouteVersion, pNode->routeVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRangeType, pNode->sourceRange.type);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRangeTableListVersion,
                                   pNode->sourceRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code &&
      (pNode->sourceRange.type == PARA_EXEC_TABLE || pNode->sourceRange.type == PARA_EXEC_GROUP)) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRangeOrdinalBegin,
                                   pNode->sourceRange.range.ordinal.begin);
  }
  if (TSDB_CODE_SUCCESS == code &&
      (pNode->sourceRange.type == PARA_EXEC_TABLE || pNode->sourceRange.type == PARA_EXEC_GROUP)) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRangeOrdinalEnd,
                                   pNode->sourceRange.range.ordinal.end);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->sourceRange.type == PARA_EXEC_TIME_RANGE) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRangeTimeBegin,
                                   pNode->sourceRange.range.timeRange.begin);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->sourceRange.type == PARA_EXEC_TIME_RANGE) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceRangeTimeEnd,
                                   pNode->sourceRange.range.timeRange.endExclusive);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDownstreamSourceLocalExec, pNode->localExec);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDownstreamSourceFollowerRead, pNode->allowFollowerRead);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDownstreamSourceBlockHandoff, pNode->blockHandoff);
  }

  return code;
}

static int32_t jsonToDownstreamSourceNode(const SJson* pJson, void* pObj) {
  SDownstreamSourceNode* pNode = (SDownstreamSourceNode*)pObj;
  int32_t                rangeType = 0;

  int32_t code = tjsonToObject(pJson, jkDownstreamSourceAddr, jsonToQueryNodeAddr, &pNode->addr);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkDownstreamSourceClientId, &pNode->clientId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkDownstreamSourceTaskId, &pNode->taskId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUBigIntValue(pJson, jkDownstreamSourceSeriousId, &pNode->sId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDownstreamSourceExecId, &pNode->execId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDownstreamSourceFetchMsgType, &pNode->fetchMsgType);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkDownstreamSourceProducerQueryId)) {
    code = tjsonGetUBigIntValue(pJson, jkDownstreamSourceProducerQueryId, &pNode->producerQueryId);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetIntValue(pJson, jkDownstreamSourceOutputShardId, &pNode->outputShardId) !=
                                       TSDB_CODE_SUCCESS) {
    pNode->outputShardId = 0;
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkDownstreamSourceExchangeId)) {
    code = tjsonGetUBigIntValue(pJson, jkDownstreamSourceExchangeId, &pNode->exchangeId);
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetUBigIntValue(pJson, jkDownstreamSourceOutputShardVersion,
                                                         &pNode->outputShardVersion) != TSDB_CODE_SUCCESS) {
    pNode->outputShardVersion = 0;
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetIntValue(pJson, jkDownstreamSourceRouteId, &pNode->routeId) !=
                                      TSDB_CODE_SUCCESS) {
    pNode->routeId = 0;
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetUBigIntValue(pJson, jkDownstreamSourceRouteVersion,
                                                         &pNode->routeVersion) != TSDB_CODE_SUCCESS) {
    pNode->routeVersion = 0;
  }
  if (TSDB_CODE_SUCCESS == code && tjsonGetIntValue(pJson, jkDownstreamSourceRangeType, &rangeType) ==
                                      TSDB_CODE_SUCCESS) {
    pNode->sourceRange.type = rangeType;
    code = tjsonGetUBigIntValue(pJson, jkDownstreamSourceRangeTableListVersion,
                                &pNode->sourceRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code &&
      (pNode->sourceRange.type == PARA_EXEC_TABLE || pNode->sourceRange.type == PARA_EXEC_GROUP)) {
    code = tjsonGetIntValue(pJson, jkDownstreamSourceRangeOrdinalBegin, &pNode->sourceRange.range.ordinal.begin);
  }
  if (TSDB_CODE_SUCCESS == code &&
      (pNode->sourceRange.type == PARA_EXEC_TABLE || pNode->sourceRange.type == PARA_EXEC_GROUP)) {
    code = tjsonGetIntValue(pJson, jkDownstreamSourceRangeOrdinalEnd, &pNode->sourceRange.range.ordinal.end);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->sourceRange.type == PARA_EXEC_TIME_RANGE) {
    code = tjsonGetBigIntValue(pJson, jkDownstreamSourceRangeTimeBegin,
                               &pNode->sourceRange.range.timeRange.begin);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->sourceRange.type == PARA_EXEC_TIME_RANGE) {
    code = tjsonGetBigIntValue(pJson, jkDownstreamSourceRangeTimeEnd,
                               &pNode->sourceRange.range.timeRange.endExclusive);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkDownstreamSourceLocalExec)) {
    code = tjsonGetBoolValue(pJson, jkDownstreamSourceLocalExec, &pNode->localExec);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkDownstreamSourceFollowerRead)) {
    code = tjsonGetBoolValue(pJson, jkDownstreamSourceFollowerRead, &pNode->allowFollowerRead);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkDownstreamSourceBlockHandoff)) {
    code = tjsonGetIntValue(pJson, jkDownstreamSourceBlockHandoff, (int32_t*)&pNode->blockHandoff);
  } else if (TSDB_CODE_SUCCESS == code) {
    // Same backward compatibility as the physical node decoder above: a source serialized by a
    // release that predates block handoff was always consumed by copying the block.
    pNode->blockHandoff = BLOCK_HANDOFF_COPY;
  }
  return code;
}

static const char* jkWindowOffsetStartOffset = "StartOffset";
static const char* jkWindowOffsetEndOffset = "EndOffset";
static int32_t     windowOffsetNodeToJson(const void* pObj, SJson* pJson) {
  const SWindowOffsetNode* pNode = (const SWindowOffsetNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkWindowOffsetStartOffset, nodeToJson, pNode->pStartOffset);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWindowOffsetEndOffset, nodeToJson, pNode->pEndOffset);
  }
  return code;
}

static int32_t jsonToWindowOffsetNode(const SJson* pJson, void* pObj) {
  SWindowOffsetNode* pNode = (SWindowOffsetNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkWindowOffsetStartOffset, &pNode->pStartOffset);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWindowOffsetEndOffset, &pNode->pEndOffset);
  }
  return code;
}

static const char* jkSqlWindowBoundType = "BoundType";
static const char* jkSqlWindowBoundOffset = "Offset";

static int32_t sqlWindowBoundToJson(const void* pObj, SJson* pJson) {
  const SSqlWindowBound* pNode = (const SSqlWindowBound*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkSqlWindowBoundType, pNode->boundType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSqlWindowBoundOffset, nodeToJson, pNode->pOffset);
  }
  return code;
}

static int32_t jsonToSqlWindowBound(const SJson* pJson, void* pObj) {
  SSqlWindowBound* pNode = (SSqlWindowBound*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  tjsonGetNumberValue(pJson, jkSqlWindowBoundType, pNode->boundType, code);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSqlWindowBoundOffset, &pNode->pOffset);
  }
  return code;
}

static const char* jkSqlWindowFrameUnit = "FrameUnit";
static const char* jkSqlWindowFrameStart = "Start";
static const char* jkSqlWindowFrameEnd = "End";
static const char* jkSqlWindowFrameExplicit = "ExplicitFrame";

static int32_t sqlWindowFrameNodeToJson(const void* pObj, SJson* pJson) {
  const SWindowFrameNode* pNode = (const SWindowFrameNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkSqlWindowFrameUnit, pNode->frameUnit);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSqlWindowFrameStart, sqlWindowBoundToJson, &pNode->start);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSqlWindowFrameEnd, sqlWindowBoundToJson, &pNode->end);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSqlWindowFrameExplicit, pNode->explicitFrame);
  }
  return code;
}

static int32_t jsonToSqlWindowFrameNode(const SJson* pJson, void* pObj) {
  SWindowFrameNode* pNode = (SWindowFrameNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  tjsonGetNumberValue(pJson, jkSqlWindowFrameUnit, pNode->frameUnit, code);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkSqlWindowFrameStart, jsonToSqlWindowBound, &pNode->start);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkSqlWindowFrameEnd, jsonToSqlWindowBound, &pNode->end);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSqlWindowFrameExplicit, &pNode->explicitFrame);
  }
  return code;
}

static const char* jkSqlWindowSpecRefName = "RefWindowName";
static const char* jkSqlWindowSpecPartitionBy = "PartitionBy";
static const char* jkSqlWindowSpecOrderBy = "OrderBy";
static const char* jkSqlWindowSpecFrame = "Frame";

static int32_t sqlWindowSpecNodeToJson(const void* pObj, SJson* pJson) {
  const SWindowSpecNode* pNode = (const SWindowSpecNode*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkSqlWindowSpecRefName, pNode->refWindowName);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSqlWindowSpecPartitionBy, pNode->pPartitionByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSqlWindowSpecOrderBy, pNode->pOrderByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSqlWindowSpecFrame, nodeToJson, pNode->pFrame);
  }
  return code;
}

static int32_t jsonToSqlWindowSpecNode(const SJson* pJson, void* pObj) {
  SWindowSpecNode* pNode = (SWindowSpecNode*)pObj;

  int32_t code =
      tjsonGetStringValue1(pJson, jkSqlWindowSpecRefName, pNode->refWindowName, sizeof(pNode->refWindowName));
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSqlWindowSpecPartitionBy, &pNode->pPartitionByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSqlWindowSpecOrderBy, &pNode->pOrderByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSqlWindowSpecFrame, (SNode**)&pNode->pFrame);
  }
  return code;
}

static const char* jkSqlNamedWindowName = "WindowName";
static const char* jkSqlNamedWindowSpec = "Spec";

static int32_t sqlNamedWindowNodeToJson(const void* pObj, SJson* pJson) {
  const SNamedWindowNode* pNode = (const SNamedWindowNode*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkSqlNamedWindowName, pNode->windowName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSqlNamedWindowSpec, nodeToJson, pNode->pSpec);
  }
  return code;
}

static int32_t jsonToSqlNamedWindowNode(const SJson* pJson, void* pObj) {
  SNamedWindowNode* pNode = (SNamedWindowNode*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkSqlNamedWindowName, pNode->windowName, sizeof(pNode->windowName));
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSqlNamedWindowSpec, &pNode->pSpec);
  }
  return code;
}

static const char* jkDatabaseOptionsBuffer = "Buffer";
static const char* jkDatabaseOptionsCacheModel = "CacheModel";
static const char* jkDatabaseOptionsCompressionLevel = "CompressionLevel";
static const char* jkDatabaseOptionsDaysPerFileNode = "DaysPerFileNode";
static const char* jkDatabaseOptionsDaysPerFile = "DaysPerFile";
static const char* jkDatabaseOptionsFsyncPeriod = "FsyncPeriod";
static const char* jkDatabaseOptionsMaxRowsPerBlock = "MaxRowsPerBlock";
static const char* jkDatabaseOptionsMinRowsPerBlock = "MinRowsPerBlock";
static const char* jkDatabaseOptionsKeep = "Keep";
static const char* jkDatabaseOptionsPages = "Pages";
static const char* jkDatabaseOptionsPagesize = "Pagesize";
static const char* jkDatabaseOptionsPrecision = "Precision";
static const char* jkDatabaseOptionsReplica = "Replica";
static const char* jkDatabaseOptionsStrict = "Strict";
static const char* jkDatabaseOptionsWalLevel = "WalLevel";
static const char* jkDatabaseOptionsNumOfVgroups = "NumOfVgroups";
static const char* jkDatabaseOptionsSingleStable = "SingleStable";
static const char* jkDatabaseOptionsRetentions = "Retentions";
static const char* jkDatabaseOptionsSchemaless = "Schemaless";

// shared storage options, the 'S3' ones are for backward compatibility.
static const char* jkDatabaseOptionsSsChunkSize = "SsChunkSize";
static const char* jkDatabaseOptionsSsKeepLocalNode = "SsKeepLocalNode";
static const char* jkDatabaseOptionsSsKeepLocal = "SsKeepLocal";
static const char* jkDatabaseOptionsSsCompact = "SsCompact";
static const char* jkDatabaseOptionsS3ChunkSize = "S3ChunkSize";
static const char* jkDatabaseOptionsS3KeepLocalNode = "S3KeepLocalNode";
static const char* jkDatabaseOptionsS3KeepLocal = "S3KeepLocal";
static const char* jkDatabaseOptionsS3Compact = "S3Compact";

static const char* jkDatabaseOptionsCompactIntervalNode = "compactIntervalNode";
static const char* jkDatabaseOptionsCompactTimeRange = "compactTimeRange";
static const char* jkDatabaseOptionsCompactTimeOffsetNode = "compactTimeOffsetNode";

static int32_t databaseOptionsToJson(const void* pObj, SJson* pJson) {
  const SDatabaseOptions* pNode = (const SDatabaseOptions*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsBuffer, pNode->buffer);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsCacheModel, pNode->cacheModel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsCompressionLevel, pNode->compressionLevel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDatabaseOptionsDaysPerFileNode, nodeToJson, pNode->pDaysPerFile);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsDaysPerFile, pNode->daysPerFile);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsFsyncPeriod, pNode->fsyncPeriod);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsMaxRowsPerBlock, pNode->maxRowsPerBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsMinRowsPerBlock, pNode->minRowsPerBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDatabaseOptionsKeep, pNode->pKeep);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsPages, pNode->pages);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsPagesize, pNode->pagesize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDatabaseOptionsPrecision, pNode->precisionStr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsReplica, pNode->replica);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsStrict, pNode->strict);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsWalLevel, pNode->walLevel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsNumOfVgroups, pNode->numOfVgroups);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsSingleStable, pNode->singleStable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDatabaseOptionsRetentions, pNode->pRetentions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsSchemaless, pNode->schemaless);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsSsChunkSize, pNode->ssChunkSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDatabaseOptionsSsKeepLocalNode, nodeToJson, pNode->ssKeepLocalStr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsSsKeepLocal, pNode->ssKeepLocal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDatabaseOptionsSsCompact, pNode->ssCompact);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDatabaseOptionsCompactIntervalNode, nodeToJson, pNode->pCompactIntervalNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDatabaseOptionsCompactTimeRange, pNode->pCompactTimeRangeList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDatabaseOptionsCompactTimeOffsetNode, nodeToJson, pNode->pCompactTimeOffsetNode);
  }

  return code;
}

static int32_t jsonToDatabaseOptions(const SJson* pJson, void* pObj) {
  SDatabaseOptions* pNode = (SDatabaseOptions*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkDatabaseOptionsBuffer, &pNode->buffer);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsCacheModel, &pNode->cacheModel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsCompressionLevel, &pNode->compressionLevel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDatabaseOptionsDaysPerFileNode, (SNode**)&pNode->pDaysPerFile);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDatabaseOptionsDaysPerFile, &pNode->daysPerFile);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDatabaseOptionsFsyncPeriod, &pNode->fsyncPeriod);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDatabaseOptionsMaxRowsPerBlock, &pNode->maxRowsPerBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDatabaseOptionsMinRowsPerBlock, &pNode->minRowsPerBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDatabaseOptionsKeep, &pNode->pKeep);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDatabaseOptionsPages, &pNode->pages);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDatabaseOptionsPagesize, &pNode->pagesize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDatabaseOptionsPrecision, pNode->precisionStr, sizeof(pNode->precisionStr));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsReplica, &pNode->replica);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsStrict, &pNode->strict);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsWalLevel, &pNode->walLevel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDatabaseOptionsNumOfVgroups, &pNode->numOfVgroups);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsSingleStable, &pNode->singleStable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDatabaseOptionsRetentions, &pNode->pRetentions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsSchemaless, &pNode->schemaless);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkDatabaseOptionsSsChunkSize) != NULL) {
      code = tjsonGetIntValue(pJson, jkDatabaseOptionsSsChunkSize, &pNode->ssChunkSize);
    } else {
      code = tjsonGetIntValue(pJson, jkDatabaseOptionsS3ChunkSize, &pNode->ssChunkSize);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkDatabaseOptionsSsKeepLocalNode) != NULL) {
      code = jsonToNodeObject(pJson, jkDatabaseOptionsSsKeepLocalNode, (SNode**)&pNode->ssKeepLocalStr);
    } else {
      code = jsonToNodeObject(pJson, jkDatabaseOptionsSsKeepLocalNode, (SNode**)&pNode->ssKeepLocalStr);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkDatabaseOptionsSsKeepLocal) != NULL) {
      code = tjsonGetIntValue(pJson, jkDatabaseOptionsSsKeepLocal, &pNode->ssKeepLocal);
    } else {
      code = tjsonGetIntValue(pJson, jkDatabaseOptionsS3KeepLocal, &pNode->ssKeepLocal);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (tjsonGetObjectItem(pJson, jkDatabaseOptionsSsCompact) != NULL) {
      code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsSsCompact, &pNode->ssCompact);
    } else {
      code = tjsonGetTinyIntValue(pJson, jkDatabaseOptionsS3Compact, &pNode->ssCompact);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDatabaseOptionsCompactIntervalNode, (SNode**)&pNode->pCompactIntervalNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDatabaseOptionsCompactTimeRange, &pNode->pCompactTimeRangeList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDatabaseOptionsCompactTimeOffsetNode, (SNode**)&pNode->pCompactTimeOffsetNode);
  }

  return code;
}

static const char* jkTableOptionsComment = "Comment";
static const char* jkTableOptionsMaxDelay = "MaxDelay";
static const char* jkTableOptionsWatermark = "Watermark";
static const char* jkTableOptionsDeleteMark = "DeleteMark";
static const char* jkTableOptionsRollupFuncs = "RollupFuncs";
static const char* jkTableOptionsTtl = "Ttl";
static const char* jkTableOptionsSma = "Sma";

static int32_t tableOptionsToJson(const void* pObj, SJson* pJson) {
  const STableOptions* pNode = (const STableOptions*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkTableOptionsComment, pNode->comment);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableOptionsMaxDelay, pNode->pMaxDelay);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableOptionsWatermark, pNode->pWatermark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableOptionsDeleteMark, pNode->pDeleteMark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableOptionsRollupFuncs, pNode->pRollupFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTableOptionsTtl, pNode->ttl);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkTableOptionsSma, pNode->pSma);
  }

  return code;
}

static int32_t jsonToTableOptions(const SJson* pJson, void* pObj) {
  STableOptions* pNode = (STableOptions*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkTableOptionsComment, pNode->comment, sizeof(pNode->comment));
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableOptionsMaxDelay, &pNode->pMaxDelay);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableOptionsWatermark, &pNode->pWatermark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableOptionsDeleteMark, &pNode->pDeleteMark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableOptionsRollupFuncs, &pNode->pRollupFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkTableOptionsTtl, &pNode->ttl);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkTableOptionsSma, &pNode->pSma);
  }

  return code;
}

static const char* jkColumnOptionsEncode = "encode";
static const char* jkColumnOptionsCompress = "compress";
static const char* jkColumnOptionsLevel = "level";
static const char* jkColumnOptionsFilterCond = "FilterCond";
static int32_t     columnOptionsToJson(const void* pObj, SJson* pJson) {
  const SColumnOptions* pNode = (const SColumnOptions*)pObj;
  int32_t               code = tjsonAddStringToObject(pJson, jkColumnOptionsEncode, pNode->encode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnOptionsCompress, pNode->compress);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnOptionsLevel, pNode->compressLevel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkColumnOptionsFilterCond, nodeToJson, pNode->pFilterCond);
  }
  return code;
}

static int32_t jsonToColumnOptions(const SJson* pJson, void* pObj) {
  SColumnOptions* pNode = (SColumnOptions*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkColumnOptionsEncode, pNode->encode, sizeof(pNode->encode));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnOptionsCompress, pNode->compress, sizeof(pNode->compress));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnOptionsLevel, pNode->compressLevel, sizeof(pNode->compressLevel));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkColumnOptionsFilterCond, &pNode->pFilterCond);
  }
  return code;
}

static const char* jkIndexOptionsFuncs = "Funcs";
static const char* jkIndexOptionsInterval = "Interval";
static const char* jkIndexOptionsOffset = "Offset";
static const char* jkIndexOptionsSliding = "Sliding";
static const char* jkIndexOptionsStreamOptions = "StreamOptions";

static int32_t indexOptionsToJson(const void* pObj, SJson* pJson) {
  const SIndexOptions* pNode = (const SIndexOptions*)pObj;

  int32_t code = nodeListToJson(pJson, jkIndexOptionsFuncs, pNode->pFuncs);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIndexOptionsInterval, nodeToJson, pNode->pInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIndexOptionsOffset, nodeToJson, pNode->pOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIndexOptionsSliding, nodeToJson, pNode->pSliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkIndexOptionsStreamOptions, nodeToJson, pNode->pStreamOptions);
  }

  return code;
}

static int32_t jsonToIndexOptions(const SJson* pJson, void* pObj) {
  SIndexOptions* pNode = (SIndexOptions*)pObj;

  int32_t code = jsonToNodeList(pJson, jkIndexOptionsFuncs, &pNode->pFuncs);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIndexOptionsInterval, &pNode->pInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIndexOptionsOffset, &pNode->pOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIndexOptionsSliding, &pNode->pSliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkIndexOptionsStreamOptions, &pNode->pStreamOptions);
  }

  return code;
}

static const char* jkExplainOptionsVerbose = "Verbose";
static const char* jkExplainOptionsRatio = "Ratio";

static int32_t explainOptionsToJson(const void* pObj, SJson* pJson) {
  const SExplainOptions* pNode = (const SExplainOptions*)pObj;

  int32_t code = tjsonAddBoolToObject(pJson, jkExplainOptionsVerbose, pNode->verbose);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddDoubleToObject(pJson, jkExplainOptionsRatio, pNode->ratio);
  }

  return code;
}

static int32_t jsonToExplainOptions(const SJson* pJson, void* pObj) {
  SExplainOptions* pNode = (SExplainOptions*)pObj;

  int32_t code = tjsonGetBoolValue(pJson, jkExplainOptionsVerbose, &pNode->verbose);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetDoubleValue(pJson, jkExplainOptionsRatio, &pNode->ratio);
  }

  return code;
}

static const char* jkStreamOptionsTriggerType = "TriggerType";
static const char* jkStreamOptionsDelay = "Delay";
static const char* jkStreamOptionsWatermark = "Watermark";
static const char* jkStreamOptionsDeleteMark = "DeleteMark";
static const char* jkStreamOptionsFillHistory = "FillHistory";
static const char* jkStreamOptionsIgnoreExpired = "IgnoreExpired";
static const char* jkStreamOptionsRecInterval = "RecInterval";

static int32_t streamOptionsToJson(const void* pObj, SJson* pJson) {
  const SStreamTriggerOptions* pNode = (const SStreamTriggerOptions*)pObj;

  return 0;
}

static int32_t jsonToStreamOptions(const SJson* pJson, void* pObj) {
  SStreamTriggerOptions* pNode = (SStreamTriggerOptions*)pObj;

  return 0;
}

static const char* jkStreamNotifyOptionsAddrUrls = "AddrUrls";
static const char* jkStreamNotifyOptionsEventType = "EventType";
static const char* jkStreamNotifyOptionsErrorHandle = "ErrorHandle";
static const char* jkStreamNotifyOptionsNotifyHistory = "NotifyHistory";
static const char* jkStreamNotifyOptionsNotifyPersist = "NotifyPersist";
static const char* jkStreamNotifyOptionsNotifyDbPresent = "NotifyDbPresent";
static const char* jkStreamNotifyOptionsNotifyDb = "NotifyDb";

static int32_t streamNotifyOptionsToJson(const void* pObj, SJson* pJson) {
  const SStreamNotifyOptions* pNotifyOption = (const SStreamNotifyOptions*)pObj;
  int32_t                     code = nodeListToJson(pJson, jkStreamNotifyOptionsAddrUrls, pNotifyOption->pAddrUrls);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = tjsonAddBoolToObject(pJson, jkStreamNotifyOptionsNotifyPersist, pNotifyOption->hasNotifyPersist);
  if (code != TSDB_CODE_SUCCESS || !pNotifyOption->hasNotifyPersist) {
    return code;
  }
  code = tjsonAddBoolToObject(pJson, jkStreamNotifyOptionsNotifyDbPresent, pNotifyOption->hasNotifyDb);
  if (code != TSDB_CODE_SUCCESS || !pNotifyOption->hasNotifyDb) {
    return code;
  }
  return tjsonAddStringToObject(pJson, jkStreamNotifyOptionsNotifyDb, pNotifyOption->notifyDb);
}

static int32_t jsonToStreamNotifyOptions(const SJson* pJson, void* pObj) {
  SStreamNotifyOptions* pNotifyOption = (SStreamNotifyOptions*)pObj;
  int32_t               code = jsonToNodeList(pJson, jkStreamNotifyOptionsAddrUrls, &pNotifyOption->pAddrUrls);
  int32_t               val = 0;

  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = tjsonGetBoolValue(pJson, jkStreamNotifyOptionsNotifyPersist, &pNotifyOption->hasNotifyPersist);
  if (code != TSDB_CODE_SUCCESS || !pNotifyOption->hasNotifyPersist) {
    return code;
  }
  code = tjsonGetBoolValue(pJson, jkStreamNotifyOptionsNotifyDbPresent, &pNotifyOption->hasNotifyDb);
  if (code != TSDB_CODE_SUCCESS || !pNotifyOption->hasNotifyDb) {
    return code;
  }
  return tjsonGetStringValue1(pJson, jkStreamNotifyOptionsNotifyDb, pNotifyOption->notifyDb,
                              sizeof(pNotifyOption->notifyDb));
}

static const char* jkColumnReferenceColumnName = "ColumnName";
static const char* jkColumnReferenceRefDbName = "RefDbName";
static const char* jkColumnReferenceRefTableName = "RefTableName";
static const char* jkColumnReferenceRefSchemaName = "RefSchemaName";
static const char* jkColumnReferenceRefColumnName = "RefColumnName";
static const char* jkColumnReferenceFilterCond = "FilterCond";
static int32_t     columnReferenceToJson(const void* pObj, SJson* pJson) {
  const SColumnRefNode* pNode = (const SColumnRefNode*)pObj;
  int32_t               code = tjsonAddStringToObject(pJson, jkColumnReferenceColumnName, pNode->colName);
  // Optional field: emitted only when set, so plans without a schema segment
  // keep byte-identical JSON (DS 9.6.2: an absent key means the default).
  if (TSDB_CODE_SUCCESS == code && pNode->refSchemaName[0] != '\0') {
    code = tjsonAddStringToObject(pJson, jkColumnReferenceRefSchemaName, pNode->refSchemaName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnReferenceRefDbName, pNode->refDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnReferenceRefTableName, pNode->refTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkColumnReferenceRefColumnName, pNode->refColName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkColumnReferenceFilterCond, nodeToJson, pNode->pFilterCond);
  }
  return code;
}

static int32_t jsonToColumnReference(const SJson* pJson, void* pObj) {
  SColumnRefNode* pNode = (SColumnRefNode*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkColumnReferenceColumnName, pNode->colName, sizeof(pNode->colName));
  // Optional field: old plans have no RefSchemaName key -> keep it empty.
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != tjsonGetObjectItem(pJson, jkColumnReferenceRefSchemaName)) {
      code = tjsonGetStringValue1(pJson, jkColumnReferenceRefSchemaName, pNode->refSchemaName,
                                  sizeof(pNode->refSchemaName));
    } else {
      pNode->refSchemaName[0] = '\0';
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnReferenceRefDbName, pNode->refDbName, sizeof(pNode->refDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnReferenceRefTableName, pNode->refTableName, sizeof(pNode->refTableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkColumnReferenceRefColumnName, pNode->refColName, sizeof(pNode->refColName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkColumnReferenceFilterCond, &pNode->pFilterCond);
  }
  return code;
}

static const char* jkTagRefColumnColId = "ColId";
static const char* jkTagRefColumnSourceColId = "SourceColId";
static const char* jkTagRefColumnColName = "ColName";
static const char* jkTagRefColumnSourceColName = "SourceColName";
static const char* jkTagRefColumnBytes = "Bytes";
static const char* jkTagRefColumnDataType = "DataType";

static int32_t tagRefColumnToJson(const void* pObj, SJson* pJson) {
  const STagRefColumn* pNode = (const STagRefColumn*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkTagRefColumnColId, pNode->colId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTagRefColumnSourceColId, pNode->sourceColId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkTagRefColumnColName, pNode->colName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkTagRefColumnSourceColName, pNode->sourceColName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTagRefColumnBytes, pNode->bytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTagRefColumnDataType, pNode->dataType);
  }
  return code;
}

static int32_t jsonToTagRefColumn(const SJson* pJson, void* pObj) {
  STagRefColumn* pNode = (STagRefColumn*)pObj;

  int32_t code = tjsonGetSmallIntValue(pJson, jkTagRefColumnColId, &pNode->colId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetSmallIntValue(pJson, jkTagRefColumnSourceColId, &pNode->sourceColId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkTagRefColumnColName, pNode->colName, sizeof(pNode->colName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code =
        tjsonGetStringValue1(pJson, jkTagRefColumnSourceColName, pNode->sourceColName, sizeof(pNode->sourceColName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkTagRefColumnBytes, &pNode->bytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkTagRefColumnDataType, &pNode->dataType);
  }
  return code;
}

static const char* jkWhenThenWhen = "When";
static const char* jkWhenThenThen = "Then";

static int32_t whenThenNodeToJson(const void* pObj, SJson* pJson) {
  const SWhenThenNode* pNode = (const SWhenThenNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWhenThenWhen, nodeToJson, pNode->pWhen);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkWhenThenThen, nodeToJson, pNode->pThen);
  }

  return code;
}

static int32_t jsonToWhenThenNode(const SJson* pJson, void* pObj) {
  SWhenThenNode* pNode = (SWhenThenNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWhenThenWhen, &pNode->pWhen);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkWhenThenThen, &pNode->pThen);
  }

  return code;
}

static const char* jkCaseWhenCase = "Case";
static const char* jkCaseWhenWhenThenList = "WhenThenList";
static const char* jkCaseWhenElse = "Else";

static const char* jkCaseWhenCharsetName = "CharsetName";

static int32_t caseWhenNodeToJson(const void* pObj, SJson* pJson) {
  const SCaseWhenNode* pNode = (const SCaseWhenNode*)pObj;

  int32_t code = exprNodeToJson(pObj, pJson);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCaseWhenCase, nodeToJson, pNode->pCase);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCaseWhenWhenThenList, pNode->pWhenThenList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCaseWhenElse, nodeToJson, pNode->pElse);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToJson(pJson, jkCaseWhenCharsetName, pNode->charsetCxt);
  }

  return code;
}

static int32_t jsonToCaseWhenNode(const SJson* pJson, void* pObj) {
  SCaseWhenNode* pNode = (SCaseWhenNode*)pObj;

  int32_t code = jsonToExprNode(pJson, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCaseWhenCase, &pNode->pCase);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCaseWhenWhenThenList, &pNode->pWhenThenList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCaseWhenElse, &pNode->pElse);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToCharsetCxt(pJson, jkCaseWhenCharsetName, &pNode->charsetCxt);
  }

  return code;
}

static const char* jkDataBlockDescDataBlockId = "DataBlockId";
static const char* jkDataBlockDescSlots = "Slots";
static const char* jkDataBlockTotalRowSize = "TotalRowSize";
static const char* jkDataBlockOutputRowSize = "OutputRowSize";
static const char* jkDataBlockPrecision = "Precision";

static int32_t dataBlockDescNodeToJson(const void* pObj, SJson* pJson) {
  const SDataBlockDescNode* pNode = (const SDataBlockDescNode*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkDataBlockDescDataBlockId, pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDataBlockTotalRowSize, pNode->totalRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDataBlockOutputRowSize, pNode->outputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDataBlockDescSlots, pNode->pSlots);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDataBlockPrecision, pNode->precision);
  }

  return code;
}

static int32_t jsonToDataBlockDescNode(const SJson* pJson, void* pObj) {
  SDataBlockDescNode* pNode = (SDataBlockDescNode*)pObj;

  int32_t code = tjsonGetBigIntValue(pJson, jkDataBlockDescDataBlockId, &pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDataBlockTotalRowSize, &pNode->totalRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDataBlockOutputRowSize, &pNode->outputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDataBlockDescSlots, &pNode->pSlots);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkDataBlockPrecision, &pNode->precision);
  }

  return code;
}

static const char* jkSetOperatorOpType = "OpType";
static const char* jkSetOperatorProjections = "Projections";
static const char* jkSetOperatorOperands = "Operands";
static const char* jkSetOperatorLeft = "Left";
static const char* jkSetOperatorRight = "Right";
static const char* jkSetOperatorOrderByList = "OrderByList";
static const char* jkSetOperatorLimit = "Limit";

static int32_t setOperatorToJson(const void* pObj, SJson* pJson) {
  const SSetOperator* pNode = (const SSetOperator*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkSetOperatorOpType, pNode->opType);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSetOperatorProjections, pNode->pProjectionList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSetOperatorOperands, pNode->pOperands);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSetOperatorLeft, nodeToJson, pNode->pLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSetOperatorRight, nodeToJson, pNode->pRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSetOperatorOrderByList, pNode->pOrderByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSetOperatorLimit, nodeToJson, pNode->pLimit);
  }

  return code;
}

static int32_t jsonToSetOperator(const SJson* pJson, void* pObj) {
  SSetOperator* pNode = (SSetOperator*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  tjsonGetNumberValue(pJson, jkSetOperatorOpType, pNode->opType, code);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSetOperatorProjections, &pNode->pProjectionList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSetOperatorOperands, &pNode->pOperands);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSetOperatorLeft, &pNode->pLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSetOperatorRight, &pNode->pRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSetOperatorOrderByList, &pNode->pOrderByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSetOperatorLimit, &pNode->pLimit);
  }

  return code;
}

static const char* jkTimeRangeStart = "start";
static const char* jkTimeRangeEnd = "end";
static const char* jkTimeRangeNeedCalc = "NeedCalc";
static const char* jkTimeRangeAlignCols = "AlignRangeCols";

static int32_t timeRangeNodeToJson(const void* pObj, SJson* pJson) {
  const STimeRangeNode* pNode = (const STimeRangeNode*)pObj;

  int32_t code = tjsonAddObject(pJson, jkTimeRangeStart, nodeToJson, pNode->pStart);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTimeRangeEnd, nodeToJson, pNode->pEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkTimeRangeNeedCalc, pNode->needCalc);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->pAlignRangeCols) {
    code = nodeListToJson(pJson, jkTimeRangeAlignCols, pNode->pAlignRangeCols);
  }
  return code;
}

static int32_t jsonToTimeRangeNode(const SJson* pJson, void* pObj) {
  STimeRangeNode* pNode = (STimeRangeNode*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkTimeRangeStart, &pNode->pStart);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTimeRangeEnd, &pNode->pEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkTimeRangeNeedCalc, &pNode->needCalc);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = jsonToNodeList(pJson, jkTimeRangeAlignCols, &pNode->pAlignRangeCols);
  }
  return code;
}

static const char* jkSelectStmtDistinct = "Distinct";
static const char* jkSelectStmtProjections = "Projections";
static const char* jkSelectStmtProjectionsBind = "ProjectionsBind";
static const char* jkSelectStmtFrom = "From";
static const char* jkSelectStmtWhere = "Where";
static const char* jkSelectStmtPartitionBy = "PartitionBy";
static const char* jkSelectStmtTags = "Tags";
static const char* jkSelectStmtSubtable = "Subtable";
static const char* jkSelectStmtWindow = "Window";
static const char* jkSelectStmtWindowList = "WindowList";
static const char* jkSelectStmtGroupBy = "GroupBy";
static const char* jkSelectStmtHaving = "Having";
static const char* jkSelectStmtOrderBy = "OrderBy";
static const char* jkSelectStmtLimit = "Limit";
static const char* jkSelectStmtSlimit = "Slimit";
static const char* jkSelectStmtStmtName = "StmtName";
static const char* jkSelectStmtImplicitPartitionHaving =
    "ImplicitPartitionHaving";
static const char* jkSelectStmtHasAggFuncs = "HasAggFuncs";
static const char* jkSelectStmtInterpFuncs = "HasInterpFuncs";
static const char* jkSelectStmtInterpFill = "InterpFill";
static const char* jkSelectStmtInterpEvery = "InterpEvery";
static const char* jkSelectStmtTwaOrElapsedFuncs = "HasTwaOrElapsedFuncs";
static const char* jkSelectStmtHasWhereCond = "HasWhereCond";

static int32_t selectStmtToJson(const void* pObj, SJson* pJson) {
  const SSelectStmt* pNode = (const SSelectStmt*)pObj;

  int32_t code = tjsonAddBoolToObject(pJson, jkSelectStmtDistinct, pNode->isDistinct);
  if (TSDB_CODE_SUCCESS == code && pNode->windowMode != WINDOW_MODE_NONE) {
    code = tjsonAddIntegerToObject(pJson, "WindowMode", pNode->windowMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSelectStmtProjections, pNode->pProjectionList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSelectStmtProjectionsBind, pNode->pProjectionBindList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtFrom, nodeToJson, pNode->pFromTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtWhere, nodeToJson, pNode->pWhere);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSelectStmtPartitionBy, pNode->pPartitionByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtWindow, nodeToJson, pNode->pWindow);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSelectStmtWindowList, pNode->pWindowList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSelectStmtGroupBy, pNode->pGroupByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtHaving, nodeToJson, pNode->pHaving);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkSelectStmtOrderBy, pNode->pOrderByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtLimit, nodeToJson, pNode->pLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtSlimit, nodeToJson, pNode->pSlimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkSelectStmtStmtName, pNode->stmtName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson,
                                jkSelectStmtImplicitPartitionHaving,
                                pNode->implicitPartitionHaving);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSelectStmtHasAggFuncs, pNode->hasAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSelectStmtInterpFuncs, pNode->hasInterpFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSelectStmtTwaOrElapsedFuncs, pNode->hasTwaOrElapsedFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtInterpFill, nodeToJson, pNode->pFill);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkSelectStmtInterpEvery, nodeToJson, pNode->pEvery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSelectStmtHasWhereCond, pNode->hasWhereCond);
  }
  return code;
}

static int32_t jsonToSelectStmt(const SJson* pJson, void* pObj) {
  SSelectStmt* pNode = (SSelectStmt*)pObj;

  int32_t code = tjsonGetBoolValue(pJson, jkSelectStmtDistinct, &pNode->isDistinct);
  pNode->windowMode = WINDOW_MODE_NONE;
  if (TSDB_CODE_SUCCESS == code && tjsonGetObjectItem(pJson, "WindowMode") != NULL) {
    code = tjsonGetIntValue(pJson, "WindowMode", (int32_t*)&pNode->windowMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSelectStmtProjections, &pNode->pProjectionList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSelectStmtProjectionsBind, &pNode->pProjectionBindList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtFrom, &pNode->pFromTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtWhere, &pNode->pWhere);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSelectStmtPartitionBy, &pNode->pPartitionByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtWindow, &pNode->pWindow);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSelectStmtWindowList, &pNode->pWindowList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSelectStmtGroupBy, &pNode->pGroupByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtHaving, &pNode->pHaving);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkSelectStmtOrderBy, &pNode->pOrderByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtLimit, (SNode**)&pNode->pLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtSlimit, (SNode**)&pNode->pSlimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkSelectStmtStmtName, pNode->stmtName, sizeof(pNode->stmtName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson,
                             jkSelectStmtImplicitPartitionHaving,
                             &pNode->implicitPartitionHaving);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSelectStmtHasAggFuncs, &pNode->hasAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSelectStmtInterpFuncs, &pNode->hasInterpFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSelectStmtTwaOrElapsedFuncs, &pNode->hasTwaOrElapsedFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtInterpFill, &pNode->pFill);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSelectStmtInterpEvery, &pNode->pEvery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSelectStmtHasWhereCond, &pNode->hasWhereCond);
  }

  return code;
}

static const char* jkVnodeModifyOpStmtSqlNodeType = "SqlNodeType";
static const char* jkVnodeModifyOpStmtTotalRowsNum = "TotalRowsNum";
static const char* jkVnodeModifyOpStmtTotalTbNum = "TotalTbNum";

static int32_t vnodeModifyStmtToJson(const void* pObj, SJson* pJson) {
  const SVnodeModifyOpStmt* pNode = (const SVnodeModifyOpStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkVnodeModifyOpStmtSqlNodeType, pNode->sqlNodeType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVnodeModifyOpStmtTotalRowsNum, pNode->totalRowsNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkVnodeModifyOpStmtTotalTbNum, pNode->totalTbNum);
  }

  return code;
}

static int32_t jsonToVnodeModifyStmt(const SJson* pJson, void* pObj) {
  SVnodeModifyOpStmt* pNode = (SVnodeModifyOpStmt*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  tjsonGetNumberValue(pJson, jkVnodeModifyOpStmtSqlNodeType, pNode->sqlNodeType, code);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkVnodeModifyOpStmtTotalRowsNum, &pNode->totalRowsNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkVnodeModifyOpStmtTotalTbNum, &pNode->totalTbNum);
  }

  return code;
}

static const char* jkCreateDatabaseStmtDbName = "DbName";
static const char* jkCreateDatabaseStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateDatabaseStmtOptions = "Options";

static int32_t createDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateDatabaseStmt* pNode = (const SCreateDatabaseStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateDatabaseStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateDatabaseStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateDatabaseStmtOptions, nodeToJson, pNode->pOptions);
  }

  return code;
}

static int32_t jsonToCreateDatabaseStmt(const SJson* pJson, void* pObj) {
  SCreateDatabaseStmt* pNode = (SCreateDatabaseStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateDatabaseStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateDatabaseStmtOptions, (SNode**)&pNode->pOptions);
  }

  return code;
}

static const char* jkAlterDatabaseStmtDbName = "DbName";
static const char* jkAlterDatabaseStmtOptions = "Options";

static int32_t alterDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterDatabaseStmt* pNode = (const SAlterDatabaseStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkAlterDatabaseStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkAlterDatabaseStmtOptions, nodeToJson, pNode->pOptions);
  }

  return code;
}

static int32_t jsonToAlterDatabaseStmt(const SJson* pJson, void* pObj) {
  SAlterDatabaseStmt* pNode = (SAlterDatabaseStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkAlterDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkAlterDatabaseStmtOptions, (SNode**)&pNode->pOptions);
  }

  return code;
}

static const char* jkTrimDatabaseStmtDbName = "DbName";
static const char* jkTrimDatabaseStmtMaxSpeed = "MaxSpeed";

static int32_t trimDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const STrimDatabaseStmt* pNode = (const STrimDatabaseStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkTrimDatabaseStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTrimDatabaseStmtMaxSpeed, pNode->maxSpeed);
  }

  return code;
}

static int32_t jsonToTrimDatabaseStmt(const SJson* pJson, void* pObj) {
  STrimDatabaseStmt* pNode = (STrimDatabaseStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkTrimDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkTrimDatabaseStmtMaxSpeed, &pNode->maxSpeed);
  }

  return code;
}

static const char* jkSsMigrateDatabaseStmtDbName = "DbName";

static int32_t ssMigrateDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SSsMigrateDatabaseStmt* pNode = (const SSsMigrateDatabaseStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkSsMigrateDatabaseStmtDbName, pNode->dbName);

  return code;
}

static int32_t jsonToSsMigrateDatabaseStmt(const SJson* pJson, void* pObj) {
  SSsMigrateDatabaseStmt* pNode = (SSsMigrateDatabaseStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkSsMigrateDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));

  return code;
}

static const char* jkMountStmtMountName = "MountName";
static const char* jkMountStmtIgnoreExists = "IgnoreExists";
static const char* jkMountStmtIgnoreNotExists = "IgnoreNotExists";
static const char* jkMountStmtDnode = "Dnode";
static const char* jkMountStmtMountPath = "MountPath";

static int32_t createMountStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateMountStmt* pNode = (const SCreateMountStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkMountStmtMountName, pNode->mountName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkMountStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMountStmtDnode, pNode->dnodeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkMountStmtMountPath, pNode->mountPath);
  }

  return code;
}

static int32_t jsonToCreateMountStmt(const SJson* pJson, void* pObj) {
  SCreateMountStmt* pNode = (SCreateMountStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkMountStmtMountName, pNode->mountName, sizeof(pNode->mountName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkMountStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMountStmtDnode, &pNode->dnodeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkMountStmtMountPath, pNode->mountPath, sizeof(pNode->mountPath));
  }

  return code;
}

static int32_t dropMountStmtToJson(const void* pObj, SJson* pJson) {
  const SDropMountStmt* pNode = (const SDropMountStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkMountStmtMountName, pNode->mountName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkMountStmtIgnoreNotExists, pNode->ignoreNotExists);
  }
  return code;
}

static int32_t jsonToDropMountStmt(const SJson* pJson, void* pObj) {
  SDropMountStmt* pNode = (SDropMountStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkMountStmtMountName, pNode->mountName, sizeof(pNode->mountName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkMountStmtIgnoreNotExists, &pNode->ignoreNotExists);
  }
  return code;
}

static const char* jkCreateTableStmtDbName = "DbName";
static const char* jkCreateTableStmtTableName = "TableName";
static const char* jkCreateTableStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateTableStmtStableKeyword = "StableKeyword";
static const char* jkCreateTableStmtCols = "Cols";
static const char* jkCreateTableStmtTags = "Tags";
static const char* jkCreateTableStmtOptions = "Options";
static const char* jkCreateTableStmtBaseOnList = "BaseOnList";

static int32_t createTableStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateTableStmt* pNode = (const SCreateTableStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateTableStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateTableStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateTableStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateTableStmtStableKeyword, pNode->stableKeyword);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateTableStmtCols, pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateTableStmtTags, pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateTableStmtOptions, nodeToJson, pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateTableStmtBaseOnList, pNode->pBaseOnList);
  }

  return code;
}

static int32_t jsonToCreateTableStmt(const SJson* pJson, void* pObj) {
  SCreateTableStmt* pNode = (SCreateTableStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateTableStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateTableStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateTableStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateTableStmtStableKeyword, &pNode->stableKeyword);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateTableStmtCols, &pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateTableStmtTags, &pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateTableStmtOptions, (SNode**)&pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateTableStmtBaseOnList, &pNode->pBaseOnList);
  }

  return code;
}

static const char* jkCreateSubTableClauseDbName = "DbName";
static const char* jkCreateSubTableClauseTableName = "TableName";
static const char* jkCreateSubTableClauseUseDbName = "UseDbName";
static const char* jkCreateSubTableClauseUseTableName = "UseTableName";
static const char* jkCreateSubTableClauseIgnoreExists = "IgnoreExists";
static const char* jkCreateSubTableClauseSpecificTags = "SpecificTags";
static const char* jkCreateSubTableClauseValsOfTags = "ValsOfTags";
static const char* jkCreateSubTableClauseOptions = "Options";

static int32_t createSubTableClauseToJson(const void* pObj, SJson* pJson) {
  const SCreateSubTableClause* pNode = (const SCreateSubTableClause*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateSubTableClauseDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateSubTableClauseTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateSubTableClauseUseDbName, pNode->useDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateSubTableClauseUseTableName, pNode->useTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateSubTableClauseIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateSubTableClauseSpecificTags, pNode->pSpecificTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateSubTableClauseValsOfTags, pNode->pValsOfTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateSubTableClauseOptions, nodeToJson, pNode->pOptions);
  }

  return code;
}

static int32_t jsonToCreateSubTableClause(const SJson* pJson, void* pObj) {
  SCreateSubTableClause* pNode = (SCreateSubTableClause*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateSubTableClauseDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateSubTableClauseTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateSubTableClauseUseDbName, pNode->useDbName, sizeof(pNode->useDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateSubTableClauseUseTableName, pNode->useTableName,
                                sizeof(pNode->useTableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateSubTableClauseIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateSubTableClauseSpecificTags, &pNode->pSpecificTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateSubTableClauseValsOfTags, &pNode->pValsOfTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateSubTableClauseOptions, (SNode**)&pNode->pOptions);
  }

  return code;
}

static const char* jkCreateMultiTablesStmtSubTables = "SubTables";

static int32_t createMultiTablesStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateMultiTablesStmt* pNode = (const SCreateMultiTablesStmt*)pObj;
  return nodeListToJson(pJson, jkCreateMultiTablesStmtSubTables, pNode->pSubTables);
}

static int32_t jsonToCreateMultiTablesStmt(const SJson* pJson, void* pObj) {
  SCreateMultiTablesStmt* pNode = (SCreateMultiTablesStmt*)pObj;
  return jsonToNodeList(pJson, jkCreateMultiTablesStmtSubTables, &pNode->pSubTables);
}

static int32_t referenceDeclToJson(const void* pObj, SJson* pJson) {
  const SReferenceEntry* pEntry = &((const SReferenceDeclNode*)pObj)->entry;
  int32_t code = tjsonAddStringToObject(pJson, "Alias", pEntry->alias);
  if (code == TSDB_CODE_SUCCESS) code = tjsonAddIntegerToObject(pJson, "SourceType", pEntry->sourceType);
  if (code == TSDB_CODE_SUCCESS) code = tjsonAddStringToObject(pJson, "SourceName", pEntry->sourceName);
  if (code == TSDB_CODE_SUCCESS) code = tjsonAddStringToObject(pJson, "DbName", pEntry->dbName);
  if (code == TSDB_CODE_SUCCESS) code = tjsonAddStringToObject(pJson, "SchemaName", pEntry->schemaName);
  if (code == TSDB_CODE_SUCCESS) code = tjsonAddStringToObject(pJson, "ObjectName", pEntry->objectName);
  if (code == TSDB_CODE_SUCCESS) code = tjsonAddStringToObject(pJson, "TimeColumn", pEntry->timeColumn);
  return code;
}

static int32_t jsonToReferenceDecl(const SJson* pJson, void* pObj) {
  SReferenceEntry* pEntry = &((SReferenceDeclNode*)pObj)->entry;
  int32_t code = tjsonGetStringValue1(pJson, "Alias", pEntry->alias, sizeof(pEntry->alias));
  if (code == TSDB_CODE_SUCCESS) tjsonGetNumberValue(pJson, "SourceType", pEntry->sourceType, code);
  if (code == TSDB_CODE_SUCCESS) code = tjsonGetStringValue1(pJson, "SourceName", pEntry->sourceName, sizeof(pEntry->sourceName));
  if (code == TSDB_CODE_SUCCESS) code = tjsonGetStringValue1(pJson, "DbName", pEntry->dbName, sizeof(pEntry->dbName));
  if (code == TSDB_CODE_SUCCESS) code = tjsonGetStringValue1(pJson, "SchemaName", pEntry->schemaName, sizeof(pEntry->schemaName));
  if (code == TSDB_CODE_SUCCESS) code = tjsonGetStringValue1(pJson, "ObjectName", pEntry->objectName, sizeof(pEntry->objectName));
  if (code == TSDB_CODE_SUCCESS) code = tjsonGetStringValue1(pJson, "TimeColumn", pEntry->timeColumn, sizeof(pEntry->timeColumn));
  return code;
}

static const char* jkCreateVTableStmtDbName = "DbName";
static const char* jkCreateVTableStmtTableName = "TableName";
static const char* jkCreateVTableStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateVTableStmtCols = "Cols";
static const char* jkCreateVTableStmtTags = "Tags";

static int32_t createVTableStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateVTableStmt* pNode = (const SCreateVTableStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateVTableStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateVTableStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateVTableStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVTableStmtCols, pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVTableStmtTags, pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) code = nodeListToJson(pJson, "BindingDeclarations", pNode->pSeriesList);
  return code;
}

static int32_t jsonToCreateVTableStmt(const SJson* pJson, void* pObj) {
  SCreateVTableStmt* pNode = (SCreateVTableStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateTableStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateTableStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateTableStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateTableStmtCols, &pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateVTableStmtTags, &pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) code = jsonToNodeList(pJson, "BindingDeclarations", &pNode->pSeriesList);
  return code;
}

static const char* jkCreateVSubTableStmtDbName = "DbName";
static const char* jkCreateVSubTableStmtTableName = "TableName";
static const char* jkCreateVSubTableStmtUseDbName = "UseDbName";
static const char* jkCreateVSubTableStmtUseTableName = "UseTableName";
static const char* jkCreateVSubTableStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateVSubTableStmtSpecificTags = "SpecificTags";
static const char* jkCreateVSubTableStmtValsOfTags = "ValsOfTags";
static const char* jkCreateVSubTableStmtSpecificColRefs = "SpecificColRefs";
static const char* jkCreateVSubTableStmtValsOfColRefs = "ValsOfColRefs";
static const char* jkCreateVSubTableStmtSpecificTagRefs = "SpecificTagRefs";
static const char* jkCreateVSubTableStmtTagRefs = "TagRefs";

static int32_t createVSubTableStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateVSubTableStmt* pNode = (const SCreateVSubTableStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateVSubTableStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateVSubTableStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateVSubTableStmtUseDbName, pNode->useDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateVSubTableStmtUseTableName, pNode->useTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateVSubTableStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVSubTableStmtSpecificTags, pNode->pSpecificTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVSubTableStmtValsOfTags, pNode->pValsOfTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVSubTableStmtSpecificColRefs, pNode->pSpecificColRefs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVSubTableStmtValsOfColRefs, pNode->pColRefs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVSubTableStmtSpecificTagRefs, pNode->pSpecificTagRefs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateVSubTableStmtTagRefs, pNode->pTagRefs);
  }
  if (TSDB_CODE_SUCCESS == code) code = nodeListToJson(pJson, "BindingDeclarations", pNode->pSeriesList);
  return code;
}

static int32_t jsonToCreateVSubTableStmt(const SJson* pJson, void* pObj) {
  SCreateVSubTableStmt* pNode = (SCreateVSubTableStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateVSubTableStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateVSubTableStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateVSubTableStmtUseDbName, pNode->useDbName, sizeof(pNode->useDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateVSubTableStmtUseTableName, pNode->useTableName,
                                sizeof(pNode->useTableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateVSubTableStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateVSubTableStmtSpecificTags, &pNode->pSpecificTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateVSubTableStmtValsOfTags, &pNode->pValsOfTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateVSubTableStmtSpecificColRefs, &pNode->pSpecificColRefs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateVSubTableStmtValsOfColRefs, &pNode->pColRefs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateVSubTableStmtSpecificTagRefs, &pNode->pSpecificTagRefs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateVSubTableStmtTagRefs, &pNode->pTagRefs);
  }

  if (TSDB_CODE_SUCCESS == code) code = jsonToNodeList(pJson, "BindingDeclarations", &pNode->pSeriesList);
  return code;
}

static const char* jkDropTableClauseDbName = "DbName";
static const char* jkDropTableClauseTableName = "TableName";
static const char* jkDropTableClauseIgnoreNotExists = "IgnoreNotExists";

static int32_t dropTableClauseToJson(const void* pObj, SJson* pJson) {
  const SDropTableClause* pNode = (const SDropTableClause*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkDropTableClauseDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropTableClauseTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropTableClauseIgnoreNotExists, pNode->ignoreNotExists);
  }

  return code;
}

static int32_t jsonToDropTableClause(const SJson* pJson, void* pObj) {
  SDropTableClause* pNode = (SDropTableClause*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkDropTableClauseDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropTableClauseTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropTableClauseIgnoreNotExists, &pNode->ignoreNotExists);
  }

  return code;
}

static const char* jkDropTableStmtTables = "Tables";

static int32_t dropTableStmtToJson(const void* pObj, SJson* pJson) {
  const SDropTableStmt* pNode = (const SDropTableStmt*)pObj;
  return nodeListToJson(pJson, jkDropTableStmtTables, pNode->pTables);
}

static int32_t jsonToDropTableStmt(const SJson* pJson, void* pObj) {
  SDropTableStmt* pNode = (SDropTableStmt*)pObj;
  return jsonToNodeList(pJson, jkDropTableStmtTables, &pNode->pTables);
}

static const char* jkDropSuperTableStmtDbName = "DbName";
static const char* jkDropSuperTableStmtTableName = "TableName";
static const char* jkDropSuperTableStmtIgnoreNotExists = "IgnoreNotExists";
static const char* jkDropSuperTableStmtwithOpt = "withOpt";

static int32_t dropStableStmtToJson(const void* pObj, SJson* pJson) {
  const SDropSuperTableStmt* pNode = (const SDropSuperTableStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkDropSuperTableStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropSuperTableStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropSuperTableStmtIgnoreNotExists, pNode->ignoreNotExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropSuperTableStmtwithOpt, pNode->withOpt);
  }

  return code;
}

static int32_t jsonToDropStableStmt(const SJson* pJson, void* pObj) {
  SDropSuperTableStmt* pNode = (SDropSuperTableStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkDropSuperTableStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropSuperTableStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropSuperTableStmtIgnoreNotExists, &pNode->ignoreNotExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropSuperTableStmtwithOpt, &pNode->withOpt);
  }

  return code;
}

static const char* jkDropVirtualTableStmtTables = "Tables";
static const char* jkDropVirtualTableStmtwithOpt = "withOpt";

static int32_t dropVtableStmtToJson(const void* pObj, SJson* pJson) {
  const SDropVirtualTableStmt* pNode = (const SDropVirtualTableStmt*)pObj;

  int32_t code = nodeListToJson(pJson, jkDropVirtualTableStmtTables, pNode->pTables);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropVirtualTableStmtwithOpt, pNode->withOpt);
  }

  return code;
}

static int32_t jsonToDropVtableStmt(const SJson* pJson, void* pObj) {
  SDropVirtualTableStmt* pNode = (SDropVirtualTableStmt*)pObj;

  int32_t code = jsonToNodeList(pJson, jkDropVirtualTableStmtTables, &pNode->pTables);
  if (TSDB_CODE_SUCCESS == code && NULL == pNode->pTables) {
    code = TSDB_CODE_PAR_SYNTAX_ERROR;  // reject malformed stmt: at least one table is required
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropVirtualTableStmtwithOpt, &pNode->withOpt);
  }

  return code;
}

static const char* jkAlterTableStmtDbName = "DbName";
static const char* jkAlterTableStmtTableName = "TableName";
static const char* jkAlterTableStmtAlterType = "AlterType";
static const char* jkAlterTableStmtColName = "ColName";
static const char* jkAlterTableStmtNewColName = "NewColName";
static const char* jkAlterTableStmtOptions = "Options";
static const char* jkAlterTableStmtNewDataType = "NewDataType";
static const char* jkAlterTableStmtNewTagVal = "NewTagVal";
static const char* jkAlterTableStmtFilterCond = "FilterCond";

static int32_t alterTableStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterTableStmt* pNode = (const SAlterTableStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkAlterTableStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterTableStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkAlterTableStmtAlterType, pNode->alterType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterTableStmtColName, pNode->colName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterTableStmtNewColName, pNode->newColName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkAlterTableStmtOptions, nodeToJson, pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkAlterTableStmtNewDataType, dataTypeToJson, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkAlterTableStmtOptions, nodeToJson, pNode->pVal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkAlterTableStmtFilterCond, nodeToJson, pNode->pFilterCond);
  }

  return code;
}

static int32_t jsonToAlterTableStmt(const SJson* pJson, void* pObj) {
  SAlterTableStmt* pNode = (SAlterTableStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkAlterTableStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterTableStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkAlterTableStmtAlterType, &pNode->alterType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterTableStmtColName, pNode->colName, sizeof(pNode->colName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterTableStmtNewColName, pNode->newColName, sizeof(pNode->newColName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkAlterTableStmtOptions, (SNode**)&pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkAlterTableStmtNewDataType, jsonToDataType, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkAlterTableStmtOptions, (SNode**)&pNode->pVal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkAlterTableStmtFilterCond, &pNode->pFilterCond);
  }

  return code;
}

static int32_t alterStableStmtToJson(const void* pObj, SJson* pJson) { return alterTableStmtToJson(pObj, pJson); }

static int32_t jsonToAlterStableStmt(const SJson* pJson, void* pObj) { return jsonToAlterTableStmt(pJson, pObj); }

static const char* jkCreateUserStmtUserName = "UserName";
static const char* jkCreateUserStmtPassword = "Password";
static const char* jkCreateUserStmtSysinfo = "Sysinfo";

static int32_t createUserStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateUserStmt* pNode = (const SCreateUserStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateUserStmtUserName, pNode->userName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateUserStmtPassword, pNode->password);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCreateUserStmtSysinfo, pNode->sysinfo);
  }

  return code;
}

static int32_t createEncryptAlgrStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateEncryptAlgrStmt* pNode = (const SCreateEncryptAlgrStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, "algorithm_id", pNode->algorithmId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "name", pNode->name);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "desc", pNode->desc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "type", pNode->algrType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, "ossl_algr_name", pNode->osslAlgrName);
  }

  return code;
}

static int32_t jsonToCreateUserStmt(const SJson* pJson, void* pObj) {
  SCreateUserStmt* pNode = (SCreateUserStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateUserStmtUserName, pNode->userName, sizeof(pNode->userName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateUserStmtPassword, pNode->password, sizeof(pNode->password));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkCreateUserStmtSysinfo, &pNode->sysinfo);
  }

  return code;
}

static int32_t jsonToCreateEncryptAlgrStmt(const SJson* pJson, void* pObj) {
  SCreateEncryptAlgrStmt* pNode = (SCreateEncryptAlgrStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, "algorithm_id", pNode->algorithmId, sizeof(pNode->algorithmId));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "name", pNode->name, sizeof(pNode->name));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "desc", pNode->desc, sizeof(pNode->desc));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "type", pNode->algrType, sizeof(pNode->algrType));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, "ossl_algr_name", pNode->osslAlgrName, sizeof(pNode->osslAlgrName));
  }

  return code;
}

static const char* jkAlterUserStmtUserName = "UserName";
static const char* jkAlterUserStmtAlterType = "AlterType";
static const char* jkAlterUserStmtPassword = "Password";
static const char* jkAlterUserStmtEnable = "Enable";
static const char* jkAlterUserStmtSysinfo = "Sysinfo";
static const char* jkAlterUserStmtCreatedb = "Createdb";

static int32_t alterUserStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterUserStmt* pNode = (const SAlterUserStmt*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, jkAlterUserStmtUserName, pNode->userName);
#if 0
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkAlterUserStmtAlterType, pNode->alterType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterUserStmtPassword, pNode->password);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkAlterUserStmtEnable, pNode->enable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkAlterUserStmtSysinfo, pNode->sysinfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkAlterUserStmtCreatedb, pNode->createdb);
  }
#endif
  return code;
}

static int32_t jsonToAlterUserStmt(const SJson* pJson, void* pObj) {
  SAlterUserStmt* pNode = (SAlterUserStmt*)pObj;
  int32_t         code = tjsonGetStringValue1(pJson, jkAlterUserStmtUserName, pNode->userName, sizeof(pNode->userName));
#if 0
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkAlterUserStmtAlterType, &pNode->alterType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterUserStmtPassword, pNode->password, sizeof(pNode->password));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkAlterUserStmtEnable, &pNode->enable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkAlterUserStmtSysinfo, &pNode->sysinfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkAlterUserStmtCreatedb, &pNode->createdb);
  }
#endif
  return code;
}

static const char* jkDropUserStmtUserName = "UserName";

static int32_t dropUserStmtToJson(const void* pObj, SJson* pJson) {
  const SDropUserStmt* pNode = (const SDropUserStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkDropUserStmtUserName, pNode->userName);
}

static int32_t jsonToDropUserStmt(const SJson* pJson, void* pObj) {
  SDropUserStmt* pNode = (SDropUserStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkDropUserStmtUserName, pNode->userName, sizeof(pNode->userName));
}

static const char* jkRoleStmtRoleName = "RoleName";

static int32_t createRoleStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateRoleStmt* pNode = (const SCreateRoleStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkRoleStmtRoleName, pNode->name);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkStmtIgnoreExists, pNode->ignoreExists);
  }
  return code;
}

static int32_t jsonToCreateRoleStmt(const SJson* pJson, void* pObj) {
  SCreateRoleStmt* pNode = (SCreateRoleStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkRoleStmtRoleName, pNode->name, sizeof(pNode->name));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkStmtIgnoreExists, &pNode->ignoreExists);
  }
  return code;
}

static int32_t dropRoleStmtToJson(const void* pObj, SJson* pJson) {
  const SDropRoleStmt* pNode = (const SDropRoleStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkRoleStmtRoleName, pNode->name);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkStmtIgnoreNotExists, pNode->ignoreNotExists);
  }
  return code;
}

static int32_t jsonToDropRoleStmt(const SJson* pJson, void* pObj) {
  SDropRoleStmt* pNode = (SDropRoleStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkRoleStmtRoleName, pNode->name, sizeof(pNode->name));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkStmtIgnoreNotExists, &pNode->ignoreNotExists);
  }
  return code;
}

static int32_t alterRoleStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterRoleStmt* pNode = (const SAlterRoleStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkRoleStmtRoleName, pNode->name);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkValueFlag, pNode->flag);
  }
  return code;
}

static int32_t jsonToAlterRoleStmt(const SJson* pJson, void* pObj) {
  SAlterRoleStmt* pNode = (SAlterRoleStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkRoleStmtRoleName, pNode->name, sizeof(pNode->name));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkValueFlag, &pNode->flag);
  }
  return code;
}

static const char* jkDropEncryptAlgrStmtUserName = "algorithm_id";

static int32_t dropEncryptAlgrStmtToJson(const void* pObj, SJson* pJson) {
  const SDropEncryptAlgrStmt* pNode = (const SDropEncryptAlgrStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkDropEncryptAlgrStmtUserName, pNode->algorithmId);
}

static int32_t jsonToDropEncryptAlgrStmt(const SJson* pJson, void* pObj) {
  SDropEncryptAlgrStmt* pNode = (SDropEncryptAlgrStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkDropEncryptAlgrStmtUserName, pNode->algorithmId, sizeof(pNode->algorithmId));
}

static const char* jkUseDatabaseStmtDbName = "DbName";

static int32_t useDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SUseDatabaseStmt* pNode = (const SUseDatabaseStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkUseDatabaseStmtDbName, pNode->dbName);
}

static int32_t jsonToUseDatabaseStmt(const SJson* pJson, void* pObj) {
  SUseDatabaseStmt* pNode = (SUseDatabaseStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkUseDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
}

static const char* jkCreateDnodeStmtFqdn = "Fqdn";
static const char* jkCreateDnodeStmtPort = "Port";

static int32_t createDnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateDnodeStmt* pNode = (const SCreateDnodeStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateDnodeStmtFqdn, pNode->fqdn);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCreateDnodeStmtPort, pNode->port);
  }

  return code;
}

static int32_t jsonToCreateDnodeStmt(const SJson* pJson, void* pObj) {
  SCreateDnodeStmt* pNode = (SCreateDnodeStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateDnodeStmtFqdn, pNode->fqdn, sizeof(pNode->fqdn));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkCreateDnodeStmtPort, &pNode->port);
  }

  return code;
}

static const char* jkAlterDnodeStmtDnodeId = "DnodeId";
static const char* jkAlterDnodeStmtConfig = "Config";
static const char* jkAlterDnodeStmtValue = "Value";

static int32_t alterDnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterDnodeStmt* pNode = (const SAlterDnodeStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkAlterDnodeStmtDnodeId, pNode->dnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterDnodeStmtConfig, pNode->config);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterDnodeStmtValue, pNode->value);
  }

  return code;
}

static int32_t jsonToAlterDnodeStmt(const SJson* pJson, void* pObj) {
  SAlterDnodeStmt* pNode = (SAlterDnodeStmt*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkAlterDnodeStmtDnodeId, &pNode->dnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterDnodeStmtConfig, pNode->config, sizeof(pNode->config));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterDnodeStmtValue, pNode->value, sizeof(pNode->value));
  }

  return code;
}

static const char* jkCreateIndexStmtIndexType = "IndexType";
static const char* jkCreateIndexStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateIndexStmtIndexDbName = "IndexDbName";
static const char* jkCreateIndexStmtIndexName = "indexName";
static const char* jkCreateIndexStmtDbName = "DbName";
static const char* jkCreateIndexStmtTableName = "TableName";
static const char* jkCreateIndexStmtCols = "Cols";
static const char* jkCreateIndexStmtOptions = "Options";

static int32_t createIndexStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateIndexStmt* pNode = (const SCreateIndexStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkCreateIndexStmtIndexType, pNode->indexType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateIndexStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateIndexStmtIndexDbName, pNode->indexDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateIndexStmtIndexName, pNode->indexName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateIndexStmtDbName, pNode->dbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateIndexStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateIndexStmtCols, pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateIndexStmtOptions, nodeToJson, pNode->pOptions);
  }

  return code;
}

static int32_t jsonToCreateIndexStmt(const SJson* pJson, void* pObj) {
  SCreateIndexStmt* pNode = (SCreateIndexStmt*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  tjsonGetNumberValue(pJson, jkCreateIndexStmtIndexType, pNode->indexType, code);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateIndexStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateIndexStmtIndexDbName, pNode->indexDbName, sizeof(pNode->indexDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateIndexStmtIndexName, pNode->indexName, sizeof(pNode->indexName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateIndexStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateIndexStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateIndexStmtCols, &pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateIndexStmtOptions, (SNode**)&pNode->pOptions);
  }

  return code;
}

static const char* jkDropIndexStmtIgnoreNotExists = "IgnoreNotExists";
static const char* jkDropIndexStmtIndexDbName = "IndexDbName";
static const char* jkDropIndexStmtIndexName = "IndexName";

static int32_t dropIndexStmtToJson(const void* pObj, SJson* pJson) {
  const SDropIndexStmt* pNode = (const SDropIndexStmt*)pObj;

  int32_t code = tjsonAddBoolToObject(pJson, jkDropIndexStmtIgnoreNotExists, pNode->ignoreNotExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropIndexStmtIndexDbName, pNode->indexDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropIndexStmtIndexName, pNode->indexName);
  }

  return code;
}

static int32_t jsonToDropIndexStmt(const SJson* pJson, void* pObj) {
  SDropIndexStmt* pNode = (SDropIndexStmt*)pObj;

  int32_t code = tjsonGetBoolValue(pJson, jkDropIndexStmtIgnoreNotExists, &pNode->ignoreNotExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropIndexStmtIndexDbName, pNode->indexDbName, sizeof(pNode->indexDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropIndexStmtIndexName, pNode->indexName, sizeof(pNode->indexName));
  }

  return code;
}

static const char* jkCreateComponentNodeStmtDnodeId = "DnodeId";

static int32_t createComponentNodeStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateComponentNodeStmt* pNode = (const SCreateComponentNodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkCreateComponentNodeStmtDnodeId, pNode->dnodeId);
}

static int32_t jsonToCreateComponentNodeStmt(const SJson* pJson, void* pObj) {
  SCreateComponentNodeStmt* pNode = (SCreateComponentNodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkCreateComponentNodeStmtDnodeId, &pNode->dnodeId);
}

static const char* jkDropComponentNodeStmtDnodeId = "DnodeId";

static int32_t dropComponentNodeStmtToJson(const void* pObj, SJson* pJson) {
  const SDropComponentNodeStmt* pNode = (const SDropComponentNodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkDropComponentNodeStmtDnodeId, pNode->dnodeId);
}

static int32_t jsonToDropComponentNodeStmt(const SJson* pJson, void* pObj) {
  SDropComponentNodeStmt* pNode = (SDropComponentNodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkDropComponentNodeStmtDnodeId, &pNode->dnodeId);
}

static int32_t createQnodeStmtToJson(const void* pObj, SJson* pJson) {
  return createComponentNodeStmtToJson(pObj, pJson);
}

static int32_t jsonToCreateQnodeStmt(const SJson* pJson, void* pObj) {
  return jsonToCreateComponentNodeStmt(pJson, pObj);
}

static int32_t dropQnodeStmtToJson(const void* pObj, SJson* pJson) { return dropComponentNodeStmtToJson(pObj, pJson); }

static int32_t jsonToDropQnodeStmt(const SJson* pJson, void* pObj) { return jsonToDropComponentNodeStmt(pJson, pObj); }

static const char* jkCreateAnodeStmtUrl = "Url";
static const char* jkUpdateDropANodeStmtId = "AnodeId";

static int32_t createAnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateAnodeStmt* pNode = (const SCreateAnodeStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkCreateAnodeStmtUrl, pNode->url);
}

static int32_t jsonToCreateAnodeStmt(const SJson* pJson, void* pObj) {
  SCreateAnodeStmt* pNode = (SCreateAnodeStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkCreateAnodeStmtUrl, pNode->url, sizeof(pNode->url));
}

static int32_t updateAnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SUpdateAnodeStmt* pNode = (const SUpdateAnodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkUpdateDropANodeStmtId, pNode->anodeId);
}

static int32_t jsonToUpdateAnodeStmt(const SJson* pJson, void* pObj) {
  SUpdateAnodeStmt* pNode = (SUpdateAnodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkUpdateDropANodeStmtId, &pNode->anodeId);
}

static int32_t dropAnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SDropAnodeStmt* pNode = (const SDropAnodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkUpdateDropANodeStmtId, pNode->anodeId);
}

static int32_t jsonToDropAnodeStmt(const SJson* pJson, void* pObj) {
  SDropAnodeStmt* pNode = (SDropAnodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkUpdateDropANodeStmtId, &pNode->anodeId);
}

static const char* jkCreateXnodeStmtUrl = "Url";
static const char* jkUpdateDropXNodeStmtId = "XnodeId";

static int32_t createXnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateXnodeStmt* pNode = (const SCreateXnodeStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkCreateXnodeStmtUrl, pNode->url);
}

static const char* jkCreateXnodeTaskStmtName = "name";
static int32_t createXnodeTaskStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateXnodeTaskStmt* pNode = (const SCreateXnodeTaskStmt*)pObj;
  // Encode options.
  return tjsonAddStringToObject(pJson, jkCreateXnodeTaskStmtName, pNode->name);
}

static int32_t jsonToCreateXnodeTaskStmt(const SJson* pJson, void* pObj) {
  SCreateXnodeTaskStmt* pNode = (SCreateXnodeTaskStmt*)pObj;
  // Decode options.
  return tjsonGetStringValue1(pJson, jkCreateXnodeTaskStmtName, pNode->name, sizeof(pNode->name));
}

static int32_t dropXnodeTaskStmtToJson(const void* pObj, SJson* pJson) {
  const SDropXnodeTaskStmt* pNode = (const SDropXnodeTaskStmt*)pObj;
  // Encode options.
  return tjsonAddStringToObject(pJson, jkCreateXnodeTaskStmtName, pNode->name);
}
static int32_t jsonToDropXnodeTaskStmt(const SJson* pJson, void* pObj) {
  SDropXnodeTaskStmt* pNode = (SDropXnodeTaskStmt*)pObj;
  // Decode options.
  return tjsonGetStringValue1(pJson, jkCreateXnodeTaskStmtName, pNode->name, sizeof(pNode->name));
}

static const char* jkCreateXnodeJobStmtTid = "tid";

static int32_t createXnodeJobStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateXnodeJobStmt* pNode = (const SCreateXnodeJobStmt*)pObj;
  // Encode options.
  return tjsonAddIntegerToObject(pJson, jkCreateXnodeJobStmtTid, pNode->tid);
}

static int32_t jsonToCreateXnodeJobStmt(const SJson* pJson, void* pObj) {
  SCreateXnodeJobStmt* pNode = (SCreateXnodeJobStmt*)pObj;
  // Decode options.
  return tjsonGetIntValue(pJson, jkCreateXnodeJobStmtTid, &pNode->tid);
}

static int32_t dropXnodeJobStmtToJson(const void* pObj, SJson* pJson) {
  const SDropXnodeJobStmt* pNode = (const SDropXnodeJobStmt*)pObj;
  // Encode options.
  return tjsonAddIntegerToObject(pJson, jkCreateXnodeJobStmtTid, pNode->tid);
}
static int32_t jsonToDropXnodeJobStmt(const SJson* pJson, void* pObj) {
  SDropXnodeJobStmt* pNode = (SDropXnodeJobStmt*)pObj;
  // Decode options.
  return tjsonGetIntValue(pJson, jkCreateXnodeJobStmtTid, &pNode->tid);
}

static int32_t jsonToCreateXnodeStmt(const SJson* pJson, void* pObj) {
  SCreateXnodeStmt* pNode = (SCreateXnodeStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkCreateXnodeStmtUrl, pNode->url, sizeof(pNode->url));
}

static int32_t alterXnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterXnodeStmt* pNode = (const SAlterXnodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkUpdateDropXNodeStmtId, pNode->id);
}

static int32_t jsonToUpdateXnodeStmt(const SJson* pJson, void* pObj) {
  SAlterXnodeStmt* pNode = (SAlterXnodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkUpdateDropXNodeStmtId, &pNode->id);
}

static int32_t dropXnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SDropXnodeStmt* pNode = (const SDropXnodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkUpdateDropXNodeStmtId, pNode->xnodeId);
}

static int32_t jsonToDropXnodeStmt(const SJson* pJson, void* pObj) {
  SDropXnodeStmt* pNode = (SDropXnodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkUpdateDropXNodeStmtId, &pNode->xnodeId);
}

static const char* jkUpdateDropBNodeStmtId = "DnodeId";

static int32_t createBnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateBnodeStmt* pNode = (const SCreateBnodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkCreateComponentNodeStmtDnodeId, pNode->dnodeId);
}

static int32_t jsonToCreateBnodeStmt(const SJson* pJson, void* pObj) {
  SCreateBnodeStmt* pNode = (SCreateBnodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkCreateComponentNodeStmtDnodeId, &pNode->dnodeId);
}

static int32_t dropBnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SDropBnodeStmt* pNode = (const SDropBnodeStmt*)pObj;
  return tjsonAddIntegerToObject(pJson, jkUpdateDropBNodeStmtId, pNode->dnodeId);
}

static int32_t jsonToDropBnodeStmt(const SJson* pJson, void* pObj) {
  SDropBnodeStmt* pNode = (SDropBnodeStmt*)pObj;
  return tjsonGetIntValue(pJson, jkUpdateDropBNodeStmtId, &pNode->dnodeId);
}

static int32_t createSnodeStmtToJson(const void* pObj, SJson* pJson) {
  return createComponentNodeStmtToJson(pObj, pJson);
}

static int32_t jsonToCreateSnodeStmt(const SJson* pJson, void* pObj) {
  return jsonToCreateComponentNodeStmt(pJson, pObj);
}

static int32_t dropSnodeStmtToJson(const void* pObj, SJson* pJson) { return dropComponentNodeStmtToJson(pObj, pJson); }

static int32_t jsonToDropSnodeStmt(const SJson* pJson, void* pObj) { return jsonToDropComponentNodeStmt(pJson, pObj); }

static int32_t createMnodeStmtToJson(const void* pObj, SJson* pJson) {
  return createComponentNodeStmtToJson(pObj, pJson);
}

static int32_t jsonToCreateMnodeStmt(const SJson* pJson, void* pObj) {
  return jsonToCreateComponentNodeStmt(pJson, pObj);
}

static int32_t dropMnodeStmtToJson(const void* pObj, SJson* pJson) { return dropComponentNodeStmtToJson(pObj, pJson); }

static int32_t jsonToDropMnodeStmt(const SJson* pJson, void* pObj) { return jsonToDropComponentNodeStmt(pJson, pObj); }

static const char* jkDropDnodeStmtDnodeId = "DnodeId";
static const char* jkDropDnodeStmtFqdn = "Fqdn";
static const char* jkDropDnodeStmtPort = "Port";
static const char* jkDropDnodeStmtForce = "Force";
static const char* jkDropDnodeStmtUnsafe = "Unsafe";

static int32_t dropDnodeStmtToJson(const void* pObj, SJson* pJson) {
  const SDropDnodeStmt* pNode = (const SDropDnodeStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkDropDnodeStmtDnodeId, pNode->dnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropDnodeStmtFqdn, pNode->fqdn);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDropDnodeStmtPort, pNode->port);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropDnodeStmtForce, pNode->force);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropDnodeStmtUnsafe, pNode->unsafe);
  }

  return code;
}

static int32_t jsonToDropDnodeStmt(const SJson* pJson, void* pObj) {
  SDropDnodeStmt* pNode = (SDropDnodeStmt*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkDropDnodeStmtDnodeId, &pNode->dnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropDnodeStmtFqdn, pNode->fqdn, sizeof(pNode->fqdn));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkDropDnodeStmtPort, &pNode->port);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropDnodeStmtForce, &pNode->force);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropDnodeStmtUnsafe, &pNode->unsafe);
  }

  return code;
}

static const char* jkRestoreComponentNodeStmtDnodeId = "DnodeId";
static const char* jkRestoreComponentNodeStmtVgId = "VgId";
static const char* jkRestoreComponentNodeStmtParallel = "Parallel";

static int32_t restoreComponentNodeStmtToJson(const void* pObj, SJson* pJson) {
  const SRestoreComponentNodeStmt* pNode = (const SRestoreComponentNodeStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkRestoreComponentNodeStmtDnodeId, pNode->dnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRestoreComponentNodeStmtVgId, pNode->vgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    // parallel: upper limit on the number of vnodes restored in parallel, 0 means no limit
    code = tjsonAddIntegerToObject(pJson, jkRestoreComponentNodeStmtParallel, pNode->parallel);
  }
  return code;
}

static int32_t jsonToRestoreComponentNodeStmt(const SJson* pJson, void* pObj) {
  SRestoreComponentNodeStmt* pNode = (SRestoreComponentNodeStmt*)pObj;

  // vgId is an optional extension, default to 0 if not present in JSON
  pNode->vgId = 0;
  // parallel is an optional extension, default to 0 if not present in JSON
  pNode->parallel = 0;
  int32_t code = tjsonGetIntValue(pJson, jkRestoreComponentNodeStmtDnodeId, &pNode->dnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    const SJson* pVgIdJson = tjsonGetObjectItem(pJson, jkRestoreComponentNodeStmtVgId);
    if (pVgIdJson != NULL) {
      code = tjsonGetIntValue(pJson, jkRestoreComponentNodeStmtVgId, &pNode->vgId);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    const SJson* pParallelJson = tjsonGetObjectItem(pJson, jkRestoreComponentNodeStmtParallel);
    if (pParallelJson != NULL) {
      code = tjsonGetIntValue(pJson, jkRestoreComponentNodeStmtParallel, &pNode->parallel);
    }
  }
  return code;
}

static int32_t jsonToRestoreDnodeStmt(const SJson* pJson, void* pObj) {
  return jsonToRestoreComponentNodeStmt(pJson, pObj);
}
static int32_t jsonToRestoreQnodeStmt(const SJson* pJson, void* pObj) {
  return jsonToRestoreComponentNodeStmt(pJson, pObj);
}
static int32_t jsonToRestoreMnodeStmt(const SJson* pJson, void* pObj) {
  return jsonToRestoreComponentNodeStmt(pJson, pObj);
}
static int32_t jsonToRestoreVnodeStmt(const SJson* pJson, void* pObj) {
  return jsonToRestoreComponentNodeStmt(pJson, pObj);
}

static const char* jkCreateTopicStmtTopicName = "TopicName";
static const char* jkCreateTopicStmtSubscribeDbName = "SubscribeDbName";
static const char* jkCreateTopicStmtSubscribeStbName = "SubscribeStbName";
static const char* jkCreateTopicStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateTopicStmtQuery = "Query";
static const char* jkCreateTopicStmtWhere = "Where";
static const char* jkCreateTopicStmtWithMeta = "WithMeta";
static const char* jkCreateTopicStmtReload = "Reload";
static const char* jkCreateTopicStmtCqOptions = "CqOptions";
static const char* jkCreateTopicStmtQuerySql = "QuerySql";

static int32_t cqTopicOptionsToJson(const void* pObj, SJson* pJson) {
  const SCqTopicOptions* pOptions = pObj;
  int32_t code = tjsonAddObject(pJson, "Type", nodeToJson, pOptions->pType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "Start", nodeToJson, pOptions->pStart);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "End", nodeToJson, pOptions->pEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "Interval", nodeToJson, pOptions->pInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "Delay", nodeToJson, pOptions->pDelay);
  }
  return code;
}

static int32_t jsonToCqTopicOptions(const SJson* pJson, void* pObj) {
  SCqTopicOptions* pOptions = pObj;
  int32_t code = jsonToNodeObject(pJson, "Type", &pOptions->pType);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "Start", &pOptions->pStart);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "End", &pOptions->pEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "Interval", &pOptions->pInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, "Delay", &pOptions->pDelay);
  }
  if (TSDB_CODE_SUCCESS == code &&
      (NULL == pOptions->pType || NULL == pOptions->pStart || NULL == pOptions->pInterval || NULL == pOptions->pDelay ||
       QUERY_NODE_VALUE != nodeType(pOptions->pType) || QUERY_NODE_VALUE != nodeType(pOptions->pStart) ||
       (NULL != pOptions->pEnd && QUERY_NODE_VALUE != nodeType(pOptions->pEnd)) ||
       QUERY_NODE_VALUE != nodeType(pOptions->pInterval) || QUERY_NODE_VALUE != nodeType(pOptions->pDelay))) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  return code;
}

static int32_t createTopicStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateTopicStmt* pNode = (const SCreateTopicStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateTopicStmtTopicName, pNode->topicName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateTopicStmtSubscribeDbName, pNode->subDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateTopicStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateTopicStmtQuery, nodeToJson, pNode->pQuery);
  }
  if (TSDB_CODE_SUCCESS == code && '\0' != pNode->subSTbName[0]) {
    code = tjsonAddStringToObject(pJson, jkCreateTopicStmtSubscribeStbName, pNode->subSTbName);
  }
  if (TSDB_CODE_SUCCESS == code && 0 != pNode->withMeta) {
    code = tjsonAddIntegerToObject(pJson, jkCreateTopicStmtWithMeta, pNode->withMeta);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->reload) {
    code = tjsonAddBoolToObject(pJson, jkCreateTopicStmtReload, pNode->reload);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateTopicStmtWhere, nodeToJson, pNode->pWhere);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pCqOptions) {
    code = tjsonAddObject(pJson, jkCreateTopicStmtCqOptions, cqTopicOptionsToJson, pNode->pCqOptions);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pQuerySql) {
    code = tjsonAddStringToObject(pJson, jkCreateTopicStmtQuerySql, pNode->pQuerySql);
  }

  return code;
}

static int32_t jsonToCreateTopicStmt(const SJson* pJson, void* pObj) {
  SCreateTopicStmt* pNode = (SCreateTopicStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkCreateTopicStmtTopicName, pNode->topicName, sizeof(pNode->topicName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateTopicStmtSubscribeDbName, pNode->subDbName, sizeof(pNode->subDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateTopicStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateTopicStmtQuery, &pNode->pQuery);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != tjsonGetObjectItem(pJson, jkCreateTopicStmtSubscribeStbName)) {
    code = tjsonGetStringValue1(pJson, jkCreateTopicStmtSubscribeStbName, pNode->subSTbName, sizeof(pNode->subSTbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkCreateTopicStmtWithMeta, &pNode->withMeta);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateTopicStmtReload, &pNode->reload);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateTopicStmtWhere, &pNode->pWhere);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonMakeObject(pJson, jkCreateTopicStmtCqOptions, jsonToCqTopicOptions, (void**)&pNode->pCqOptions,
                           sizeof(SCqTopicOptions));
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pCqOptions) {
    const char* pSql = tjsonGetStringPointer(pJson, jkCreateTopicStmtQuerySql);
    if (NULL == pSql || '\0' == pSql[0] || NULL == pNode->pQuery) {
      return TSDB_CODE_INVALID_JSON_FORMAT;
    }
    pNode->pQuerySql = taosStrdup(pSql);
    if (NULL == pNode->pQuerySql) {
      return terrno;
    }
  }

  return code;
}

static const char* jkDropTopicStmtTopicName = "TopicName";
static const char* jkDropTopicStmtIgnoreNotExists = "IgnoreNotExists";

static int32_t dropTopicStmtToJson(const void* pObj, SJson* pJson) {
  const SDropTopicStmt* pNode = (const SDropTopicStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkDropTopicStmtTopicName, pNode->topicName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropTopicStmtIgnoreNotExists, pNode->ignoreNotExists);
  }

  return code;
}

static int32_t jsonToDropTopicStmt(const SJson* pJson, void* pObj) {
  SDropTopicStmt* pNode = (SDropTopicStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkDropTopicStmtTopicName, pNode->topicName, sizeof(pNode->topicName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropTopicStmtIgnoreNotExists, &pNode->ignoreNotExists);
  }

  return code;
}

static const char* jkSeekTopicStmtTopicName = "TopicName";
static const char* jkSeekTopicStmtTime = "Time";

static int32_t seekTopicStmtToJson(const void* pObj, SJson* pJson) {
  const SSeekTopicStmt* pNode = (const SSeekTopicStmt*)pObj;
  int32_t code = tjsonAddStringToObject(pJson, jkSeekTopicStmtTopicName, pNode->topicName);
  if (TSDB_CODE_SUCCESS == code && pNode->pTime != NULL) {
    code = tjsonAddObject(pJson, jkSeekTopicStmtTime, nodeToJson, pNode->pTime);
  }
  return code;
}

static int32_t jsonToSeekTopicStmt(const SJson* pJson, void* pObj) {
  SSeekTopicStmt* pNode = (SSeekTopicStmt*)pObj;
  int32_t code =
      tjsonGetStringValue1(pJson, jkSeekTopicStmtTopicName, pNode->topicName, sizeof(pNode->topicName));
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkSeekTopicStmtTime, &pNode->pTime);
  }
  return code;
}

static const char* jkDropCGroupStmtTopicName = "TopicName";
static const char* jkDropCGroupStmtConsumerGroup = "ConsumerGroup";
static const char* jkDropCGroupStmtIgnoreNotExists = "IgnoreNotExists";

static int32_t dropConsumerGroupStmtToJson(const void* pObj, SJson* pJson) {
  const SDropCGroupStmt* pNode = (const SDropCGroupStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkDropCGroupStmtTopicName, pNode->topicName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropCGroupStmtConsumerGroup, pNode->cgroup);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropCGroupStmtIgnoreNotExists, pNode->ignoreNotExists);
  }

  return code;
}

static int32_t jsonToDropConsumerGroupStmt(const SJson* pJson, void* pObj) {
  SDropCGroupStmt* pNode = (SDropCGroupStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkDropCGroupStmtTopicName, pNode->topicName, sizeof(pNode->topicName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropCGroupStmtConsumerGroup, pNode->cgroup, sizeof(pNode->cgroup));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropCGroupStmtIgnoreNotExists, &pNode->ignoreNotExists);
  }

  return code;
}

static const char* jkAlterClusterStmtConfig = "Config";
static const char* jkAlterClusterStmtValue = "Value";

static int32_t alterClusterStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterClusterStmt* pNode = (const SAlterClusterStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkAlterClusterStmtConfig, pNode->config);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterClusterStmtValue, pNode->value);
  }

  return code;
}

static int32_t jsonToAlterClusterStmt(const SJson* pJson, void* pObj) {
  SAlterClusterStmt* pNode = (SAlterClusterStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkAlterClusterStmtConfig, pNode->config, sizeof(pNode->config));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterClusterStmtValue, pNode->value, sizeof(pNode->value));
  }

  return code;
}

static const char* jkAlterLocalStmtConfig = "Config";
static const char* jkAlterLocalStmtValue = "Value";

static int32_t alterLocalStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterLocalStmt* pNode = (const SAlterLocalStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkAlterLocalStmtConfig, pNode->config);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterLocalStmtValue, pNode->value);
  }

  return code;
}

static int32_t jsonToAlterLocalStmt(const SJson* pJson, void* pObj) {
  SAlterLocalStmt* pNode = (SAlterLocalStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkAlterLocalStmtConfig, pNode->config, sizeof(pNode->config));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterLocalStmtValue, pNode->value, sizeof(pNode->value));
  }

  return code;
}

static const char* jkAlterEncryptKeyStmtKeyType = "KeyType";
static const char* jkAlterEncryptKeyStmtNewKey = "NewKey";

static int32_t alterEncryptKeyStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterEncryptKeyStmt* pNode = (const SAlterEncryptKeyStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkAlterEncryptKeyStmtKeyType, pNode->keyType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterEncryptKeyStmtNewKey, pNode->newKey);
  }

  return code;
}

static int32_t jsonToAlterEncryptKeyStmt(const SJson* pJson, void* pObj) {
  SAlterEncryptKeyStmt* pNode = (SAlterEncryptKeyStmt*)pObj;

  int32_t code = tjsonGetTinyIntValue(pJson, jkAlterEncryptKeyStmtKeyType, &pNode->keyType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterEncryptKeyStmtNewKey, pNode->newKey, sizeof(pNode->newKey));
  }

  return code;
}

static const char* jkAlterKeyExpirationStmtDays = "Days";
static const char* jkAlterKeyExpirationStmtStrategy = "Strategy";

static int32_t alterKeyExpirationStmtToJson(const void* pObj, SJson* pJson) {
  const SAlterKeyExpirationStmt* pNode = (const SAlterKeyExpirationStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkAlterKeyExpirationStmtDays, pNode->days);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkAlterKeyExpirationStmtStrategy, pNode->strategy);
  }

  return code;
}

static int32_t jsonToAlterKeyExpirationStmt(const SJson* pJson, void* pObj) {
  SAlterKeyExpirationStmt* pNode = (SAlterKeyExpirationStmt*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkAlterKeyExpirationStmtDays, &pNode->days);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkAlterKeyExpirationStmtStrategy, pNode->strategy,
                                sizeof(pNode->strategy));
  }

  return code;
}

static const char* jkExplainStmtAnalyze = "Analyze";
static const char* jkExplainStmtOptions = "Options";
static const char* jkExplainStmtQuery = "Query";

static int32_t explainStmtToJson(const void* pObj, SJson* pJson) {
  const SExplainStmt* pNode = (const SExplainStmt*)pObj;

  int32_t code = tjsonAddBoolToObject(pJson, jkExplainStmtAnalyze, pNode->analyze);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkExplainStmtOptions, nodeToJson, pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkExplainStmtQuery, nodeToJson, pNode->pQuery);
  }

  return code;
}

static int32_t jsonToExplainStmt(const SJson* pJson, void* pObj) {
  SExplainStmt* pNode = (SExplainStmt*)pObj;

  int32_t code = tjsonGetBoolValue(pJson, jkExplainStmtAnalyze, &pNode->analyze);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkExplainStmtOptions, (SNode**)&pNode->pOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkExplainStmtQuery, &pNode->pQuery);
  }

  return code;
}

static const char* jkDescribeStmtDbName = "DbName";
static const char* jkDescribeStmtTableName = "TableName";

static int32_t describeStmtToJson(const void* pObj, SJson* pJson) {
  const SDescribeStmt* pNode = (const SDescribeStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkDescribeStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDescribeStmtTableName, pNode->tableName);
  }

  return code;
}

static int32_t jsonToDescribeStmt(const SJson* pJson, void* pObj) {
  SDescribeStmt* pNode = (SDescribeStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkDescribeStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDescribeStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }

  return code;
}

static const char* jkCompactDatabaseStmtDbName = "DbName";
static const char* jkScanDatabaseStmtDbName = "DbName";

static int32_t compactDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SCompactDatabaseStmt* pNode = (const SCompactDatabaseStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkCompactDatabaseStmtDbName, pNode->dbName);
}

static int32_t jsonToCompactDatabaseStmt(const SJson* pJson, void* pObj) {
  SCompactDatabaseStmt* pNode = (SCompactDatabaseStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkCompactDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
}

static int32_t rollupDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SRollupDatabaseStmt* pNode = (const SRollupDatabaseStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkCompactDatabaseStmtDbName, pNode->dbName);
}

static int32_t jsonToRollupDatabaseStmt(const SJson* pJson, void* pObj) {
  SRollupDatabaseStmt* pNode = (SRollupDatabaseStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkCompactDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
}

static int32_t scanDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SScanDatabaseStmt* pNode = (const SScanDatabaseStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkScanDatabaseStmtDbName, pNode->dbName);
}

static int32_t jsonToScanDatabaseStmt(const SJson* pJson, void* pObj) {
  SScanDatabaseStmt* pNode = (SScanDatabaseStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkScanDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
}

static int32_t compactVgroupsStmtToJson(const void* pObj, SJson* pJson) {
  const SCompactVgroupsStmt* pNode = (const SCompactVgroupsStmt*)pObj;
  return 0;
}

static int32_t jsonToCompactVgroupsStmt(const SJson* pJson, void* pObj) {
  SCompactVgroupsStmt* pNode = (SCompactVgroupsStmt*)pObj;
  return 0;
}

static int32_t rollupVgroupsStmtToJson(const void* pObj, SJson* pJson) {
  const SRollupVgroupsStmt* pNode = (const SRollupVgroupsStmt*)pObj;
  return 0;
}

static int32_t jsonToRollupVgroupsStmt(const SJson* pJson, void* pObj) {
  SRollupVgroupsStmt* pNode = (SRollupVgroupsStmt*)pObj;
  return 0;
}

static int32_t scanVgroupsStmtToJson(const void* pObj, SJson* pJson) {
  const SScanVgroupsStmt* pNode = (const SScanVgroupsStmt*)pObj;
  return 0;
}

static int32_t jsonToScanVgroupsStmt(const SJson* pJson, void* pObj) {
  SScanVgroupsStmt* pNode = (SScanVgroupsStmt*)pObj;
  return 0;
}

static const char* jkCreateStreamStmtStreamDbName = "StreamDbName";
static const char* jkCreateStreamStmtStreamName = "StreamName";
static const char* jkCreateStreamStmtTargetDbName = "TargetDbName";
static const char* jkCreateStreamStmtTargetTabName = "TargetTabName";
static const char* jkCreateStreamStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateStreamStmtTrigger = "Trigger";
static const char* jkCreateStreamStmtQuery = "Query";
static const char* jkCreateStreamStmtTags = "Tags";
static const char* jkCreateStreamStmtSubtable = "Subtable";
static const char* jkCreateStreamStmtCols = "Cols";
static const char* jkCreateStreamStmtNodelayCreateSubtable = "nodelayCreateSubtable";

static int32_t streamSqlSpanToJson(const void* pObj, SJson* pJson) {
  const SStreamSqlSpan* pSpan = pObj;
  TAOS_CHECK_RETURN(tjsonAddIntegerToObject(pJson, "Begin", pSpan->begin));
  return tjsonAddIntegerToObject(pJson, "End", pSpan->end);
}

static int32_t jsonToStreamSqlSpan(const SJson* pJson, void* pObj) {
  SStreamSqlSpan* pSpan = pObj;
  TAOS_CHECK_RETURN(tjsonGetIntValue(pJson, "Begin", &pSpan->begin));
  return tjsonGetIntValue(pJson, "End", &pSpan->end);
}

// Translation resolves these SQL spans against its own parse context and owns the resulting timezone handle.
static int32_t streamCreateTimeInfoToJson(const void* pObj, SJson* pJson) {
  const SStreamCreateTimeInfo* pInfo = pObj;
  TAOS_CHECK_RETURN(tjsonAddObject(pJson, "Timezone", streamSqlSpanToJson, &pInfo->timezoneValue));
  TAOS_CHECK_RETURN(tjsonAddObject(pJson, "FirstDayOfWeek", streamSqlSpanToJson, &pInfo->firstDayOfWeekValue));
  TAOS_CHECK_RETURN(tjsonAddObject(pJson, "Options", streamSqlSpanToJson, &pInfo->streamOptions));
  TAOS_CHECK_RETURN(tjsonAddIntegerToObject(pJson, "InsertPos", pInfo->streamOptionsInsertPos));
  return tjsonAddTArray(pJson, "NonConfigOptions", streamSqlSpanToJson, pInfo->pNonConfigOptionSpans);
}

static int32_t jsonToStreamCreateTimeInfo(const SJson* pJson, void* pObj) {
  SStreamCreateTimeInfo* pInfo = pObj;
  TAOS_CHECK_RETURN(tjsonToObject(pJson, "Timezone", jsonToStreamSqlSpan, &pInfo->timezoneValue));
  TAOS_CHECK_RETURN(tjsonToObject(pJson, "FirstDayOfWeek", jsonToStreamSqlSpan, &pInfo->firstDayOfWeekValue));
  TAOS_CHECK_RETURN(tjsonToObject(pJson, "Options", jsonToStreamSqlSpan, &pInfo->streamOptions));
  TAOS_CHECK_RETURN(tjsonGetIntValue(pJson, "InsertPos", &pInfo->streamOptionsInsertPos));
  pInfo->hasTimezone = pInfo->timezoneValue.end > pInfo->timezoneValue.begin;
  pInfo->hasFirstDayOfWeek = pInfo->firstDayOfWeekValue.end > pInfo->firstDayOfWeekValue.begin;
  return tjsonToTArray(pJson, "NonConfigOptions", jsonToStreamSqlSpan, &pInfo->pNonConfigOptionSpans,
                       sizeof(SStreamSqlSpan));
}

static int32_t createStreamStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateStreamStmt* pNode = (const SCreateStreamStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkCreateStreamStmtStreamDbName, pNode->streamDbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateStreamStmtStreamName, pNode->streamName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateStreamStmtTargetDbName, pNode->targetDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateStreamStmtTargetTabName, pNode->targetTabName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateStreamStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateStreamStmtTrigger, nodeToJson, pNode->pTrigger);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateStreamStmtQuery, nodeToJson, pNode->pQuery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateStreamStmtSubtable, nodeToJson, pNode->pSubtable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateStreamStmtTags, pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkCreateStreamStmtCols, pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCreateStreamStmtNodelayCreateSubtable, pNode->nodelayCreateSubtable);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pTimeInfo != NULL) {
    code = tjsonAddObject(pJson, "TimeInfo", streamCreateTimeInfoToJson, pNode->pTimeInfo);
  }
  return code;
}

static int32_t jsonToCreateStreamStmt(const SJson* pJson, void* pObj) {
  SCreateStreamStmt* pNode = (SCreateStreamStmt*)pObj;

  int32_t code =
      tjsonGetStringValue1(pJson, jkCreateStreamStmtStreamDbName, pNode->streamDbName, sizeof(pNode->streamDbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateStreamStmtStreamName, pNode->streamName, sizeof(pNode->streamName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code =
        tjsonGetStringValue1(pJson, jkCreateStreamStmtTargetDbName, pNode->targetDbName, sizeof(pNode->targetDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateStreamStmtTargetTabName, pNode->targetTabName,
                                sizeof(pNode->targetTabName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateStreamStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateStreamStmtTrigger, &pNode->pTrigger);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateStreamStmtQuery, &pNode->pQuery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateStreamStmtSubtable, &pNode->pSubtable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateStreamStmtTags, &pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkCreateStreamStmtCols, &pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    (void)tjsonGetTinyIntValue(pJson, jkCreateStreamStmtNodelayCreateSubtable, &pNode->nodelayCreateSubtable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonMakeObject(pJson, "TimeInfo", jsonToStreamCreateTimeInfo, (void**)&pNode->pTimeInfo,
                           sizeof(SStreamCreateTimeInfo));
  }
  return code;
}

static const char* jkDropStreamStmtStreamList = "StreamList";
static const char* jkDropStreamStmtIgnoreNotExists = "IgnoreNotExists";

static int32_t dropStreamStmtToJson(const void* pObj, SJson* pJson) {
  const SDropStreamStmt* pNode = (const SDropStreamStmt*)pObj;

  int32_t code = tjsonAddBoolToObject(pJson, jkDropStreamStmtIgnoreNotExists, pNode->ignoreNotExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkDropStreamStmtStreamList, pNode->pStreamList);
  }

  return code;
}

static int32_t jsonToDropStreamStmt(const SJson* pJson, void* pObj) {
  SDropStreamStmt* pNode = (SDropStreamStmt*)pObj;

  int32_t code = tjsonGetBoolValue(pJson, jkDropStreamStmtIgnoreNotExists, &pNode->ignoreNotExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkDropStreamStmtStreamList, &pNode->pStreamList);
  }

  return code;
}

static const char* jkMergeVgroupStmtVgroupId1 = "VgroupId1";
static const char* jkMergeVgroupStmtVgroupId2 = "VgroupId2";

static int32_t mergeVgroupStmtToJson(const void* pObj, SJson* pJson) {
  const SMergeVgroupStmt* pNode = (const SMergeVgroupStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkMergeVgroupStmtVgroupId1, pNode->vgId1);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkMergeVgroupStmtVgroupId2, pNode->vgId2);
  }

  return code;
}

static int32_t jsonToMergeVgroupStmt(const SJson* pJson, void* pObj) {
  SMergeVgroupStmt* pNode = (SMergeVgroupStmt*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkMergeVgroupStmtVgroupId1, &pNode->vgId1);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkMergeVgroupStmtVgroupId2, &pNode->vgId2);
  }

  return code;
}

static const char* jkRedistributeVgroupStmtVgroupId = "VgroupId";
static const char* jkRedistributeVgroupStmtDnodeId1 = "DnodeId1";
static const char* jkRedistributeVgroupStmtDnodeId2 = "DnodeId2";
static const char* jkRedistributeVgroupStmtDnodeId3 = "DnodeId3";
static const char* jkRedistributeVgroupStmtDnodes = "Dnodes";

static int32_t redistributeVgroupStmtToJson(const void* pObj, SJson* pJson) {
  const SRedistributeVgroupStmt* pNode = (const SRedistributeVgroupStmt*)pObj;

  int32_t code = tjsonAddIntegerToObject(pJson, jkRedistributeVgroupStmtVgroupId, pNode->vgId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRedistributeVgroupStmtDnodeId1, pNode->dnodeId1);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRedistributeVgroupStmtDnodeId2, pNode->dnodeId2);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkRedistributeVgroupStmtDnodeId3, pNode->dnodeId3);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkRedistributeVgroupStmtDnodes, pNode->pDnodes);
  }

  return code;
}

static int32_t jsonToRedistributeVgroupStmt(const SJson* pJson, void* pObj) {
  SRedistributeVgroupStmt* pNode = (SRedistributeVgroupStmt*)pObj;

  int32_t code = tjsonGetIntValue(pJson, jkRedistributeVgroupStmtVgroupId, &pNode->vgId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRedistributeVgroupStmtDnodeId1, &pNode->dnodeId1);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRedistributeVgroupStmtDnodeId2, &pNode->dnodeId2);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkRedistributeVgroupStmtDnodeId3, &pNode->dnodeId3);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkRedistributeVgroupStmtDnodes, &pNode->pDnodes);
  }

  return code;
}

static const char* jkSplitVgroupStmtVgroupId = "VgroupId";
static const char* jkSplitVgroupStmtForce = "Force";

static int32_t splitVgroupStmtToJson(const void* pObj, SJson* pJson) {
  const SSplitVgroupStmt* pNode = (const SSplitVgroupStmt*)pObj;
  int32_t                 code = tjsonAddIntegerToObject(pJson, jkSplitVgroupStmtVgroupId, pNode->vgId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkSplitVgroupStmtForce, pNode->force);
  }

  return code;
}

static int32_t jsonToSplitVgroupStmt(const SJson* pJson, void* pObj) {
  SSplitVgroupStmt* pNode = (SSplitVgroupStmt*)pObj;
  int32_t           code = tjsonGetIntValue(pJson, jkSplitVgroupStmtVgroupId, &pNode->vgId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkSplitVgroupStmtForce, &pNode->force);
  }

  return code;
}

static const char* jkGrantStmtUserName = "UserName";
static const char* jkGrantStmtObjName = "ObjName";
static const char* jkGrantStmtPrivileges = "Privileges";

static int32_t grantStmtToJson(const void* pObj, SJson* pJson) {
  const SGrantStmt* pNode = (const SGrantStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkGrantStmtUserName, pNode->principal);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkGrantStmtObjName, pNode->objName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->tabName[0] != '\0') {
      code = tjsonAddStringToObject(pJson, jkNameTableName, pNode->tabName);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "optrType", pNode->optrType);
  }

  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->optrType == TSDB_ALTER_ROLE_PRIVILEGES) {
      char    privSet[PRIV_GROUP_CNT * 20 + 1] = {0};
      int32_t len = 0;
      for (int32_t i = 0; i < PRIV_GROUP_CNT; ++i) {
        len += snprintf(privSet + len, sizeof(privSet) - len, "%" PRIu64 ",", pNode->privileges.privSet.set[i]);
        if (len >= sizeof(privSet)) {
          code = TSDB_CODE_OUT_OF_RANGE;
          break;
        }
      }
      if (len > 0) privSet[len - 1] = '\0';  // remove last comma
      code = tjsonAddStringToObject(pJson, jkGrantStmtPrivileges, privSet);
    } else if (pNode->optrType == TSDB_ALTER_ROLE_ROLE) {
      code = tjsonAddStringToObject(pJson, jkRoleStmtRoleName, pNode->roleName);
    }
  }

  return code;
}

static int32_t jsonToGrantStmt(const SJson* pJson, void* pObj) {
  SGrantStmt* pNode = (SGrantStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkGrantStmtUserName, pNode->principal, sizeof(pNode->principal));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkGrantStmtObjName, pNode->objName, sizeof(pNode->objName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkNameTableName, pNode->tabName, sizeof(pNode->tabName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, "optrType", pNode->optrType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->optrType == TSDB_ALTER_ROLE_PRIVILEGES) {
      char privSet[256] = {0};
      code = tjsonGetStringValue2(pJson, jkGrantStmtPrivileges, privSet, sizeof(privSet));
      if (TSDB_CODE_SUCCESS == code) {
        int32_t split_num = 0;
        char**  split = strsplit(privSet, ",", &split_num);
        if (!split) {
          nodesError("failed at line %d to parse privileges string: %s", __LINE__, privSet);
          return TSDB_CODE_INVALID_PARA;
        }
        for (int32_t i = 0; i < PRIV_GROUP_CNT; ++i) {
          if (i < split_num) {
            uint64_t value = 0;
            if ((code = taosStr2Uint64(split[i], &value))) {
              taosMemoryFree(split);
              return code;
            }
            pNode->privileges.privSet.set[i] = value;
          } else {
            pNode->privileges.privSet.set[i] = 0;
          }
        }
        taosMemoryFree(split);
      }
    } else if (pNode->optrType == TSDB_ALTER_ROLE_ROLE) {
      code = tjsonGetStringValue1(pJson, jkRoleStmtRoleName, pNode->roleName, sizeof(pNode->roleName));
    }
  }

  return code;
}

static int32_t revokeStmtToJson(const void* pObj, SJson* pJson) { return grantStmtToJson(pObj, pJson); }

static int32_t jsonToRevokeStmt(const SJson* pJson, void* pObj) { return jsonToGrantStmt(pJson, pObj); }

static const char* jkShowStmtDbName = "DbName";
static const char* jkShowStmtTbName = "TbName";
static const char* jkShowStmtTableCondType = "TableCondType";
static const char* jkShowStmtXnodeDsnOutputMode = "XnodeDsnOutputMode";

static int32_t showStmtToJson(const void* pObj, SJson* pJson) {
  const SShowStmt* pNode = (const SShowStmt*)pObj;

  int32_t code = tjsonAddObject(pJson, jkShowStmtDbName, nodeToJson, pNode->pDbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkShowStmtTbName, nodeToJson, pNode->pTbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkShowStmtTableCondType, pNode->tableCondType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkShowStmtXnodeDsnOutputMode, pNode->xnodeDsnOutputMode);
  }

  return code;
}

static int32_t jsonToShowStmt(const SJson* pJson, void* pObj) {
  SShowStmt* pNode = (SShowStmt*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkShowStmtDbName, &pNode->pDbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkShowStmtTbName, &pNode->pTbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    tjsonGetNumberValue(pJson, jkShowStmtTableCondType, pNode->tableCondType, code);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkShowStmtXnodeDsnOutputMode, &pNode->xnodeDsnOutputMode);
  }

  return code;
}

static int32_t showDnodesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowDnodesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showMnodesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowMnodesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showQnodesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowQnodesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showAnodesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowAnodesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showXnodesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowXnodesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showAnodesFullStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowAnodesFullStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showArbGroupsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowArbGroupsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showClusterStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowClusterStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showDatabasesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowDatabasesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showFunctionsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowFunctionsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showIndexesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowIndexesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showStablesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowStablesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showStreamsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowStreamsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showTablesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowTablesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showTagsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowTagsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showUsersStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowUsersStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showRolesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowRolesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showVgroupsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowVgroupsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showConsumersStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowConsumersStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showVariablesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowVariablesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showGrantsFullStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowGrantsFullStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showGrantsLogsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t showClusterMachinesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t showEncryptionsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowGrantsLogsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t jsonToShowClusterMachinesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t jsonToShowEncryptionsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showUsageStmtStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }
static int32_t jsonToShowUsageStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }
static int32_t showMountsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }
static int32_t jsonToShowMountsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }
static int32_t showRsmasStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }
static int32_t jsonToShowRsmasStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static const char* jkShowDnodeVariablesStmtDnodeId = "DnodeId";
static const char* jkShowDnodeVariablesStmtLikePattern = "LikePattern";

static int32_t showDnodeVariablesStmtToJson(const void* pObj, SJson* pJson) {
  const SShowDnodeVariablesStmt* pNode = (const SShowDnodeVariablesStmt*)pObj;

  int32_t code = tjsonAddObject(pJson, jkShowDnodeVariablesStmtDnodeId, nodeToJson, pNode->pDnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkShowDnodeVariablesStmtLikePattern, nodeToJson, pNode->pLikePattern);
  }

  return code;
}

static int32_t jsonToShowDnodeVariablesStmt(const SJson* pJson, void* pObj) {
  SShowDnodeVariablesStmt* pNode = (SShowDnodeVariablesStmt*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkShowDnodeVariablesStmtDnodeId, &pNode->pDnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkShowDnodeVariablesStmtLikePattern, &pNode->pLikePattern);
  }

  return code;
}

static int32_t showTransactionsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowTransactionsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showTransactionLogsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowTransactionLogsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showTransactionOrphansStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowTransactionOrphansStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showSubscriptionsStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowSubscriptionsStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static const char* jkShowVnodesStmtDnodeId = "DnodeId";
static const char* jkShowVnodesStmtDnodeEndpoint = "DnodeEndpoint";

static int32_t showVnodesStmtToJson(const void* pObj, SJson* pJson) {
  const SShowVnodesStmt* pNode = (const SShowVnodesStmt*)pObj;

  int32_t code = tjsonAddObject(pJson, jkShowVnodesStmtDnodeId, nodeToJson, pNode->pDnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkShowVnodesStmtDnodeEndpoint, nodeToJson, pNode->pDnodeEndpoint);
  }

  return code;
}

static int32_t jsonToShowVnodesStmt(const SJson* pJson, void* pObj) {
  SShowVnodesStmt* pNode = (SShowVnodesStmt*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkShowVnodesStmtDnodeId, &pNode->pDnodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkShowVnodesStmtDnodeEndpoint, &pNode->pDnodeEndpoint);
  }

  return code;
}

static int32_t showUserPrivilegesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowUserPrivilegesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static int32_t showRolePrivilegesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowRolePrivilegesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static const char* jkShowCreateDatabaseStmtDbName = "DbName";

static int32_t showCreateDatabaseStmtToJson(const void* pObj, SJson* pJson) {
  const SShowCreateDatabaseStmt* pNode = (const SShowCreateDatabaseStmt*)pObj;
  return tjsonAddStringToObject(pJson, jkShowCreateDatabaseStmtDbName, pNode->dbName);
}

static int32_t jsonToShowCreateDatabaseStmt(const SJson* pJson, void* pObj) {
  SShowCreateDatabaseStmt* pNode = (SShowCreateDatabaseStmt*)pObj;
  return tjsonGetStringValue1(pJson, jkShowCreateDatabaseStmtDbName, pNode->dbName, sizeof(pNode->dbName));
}

static const char* jkShowCreateTableStmtDbName = "DbName";
static const char* jkShowCreateTableStmtTableName = "TableName";
static const char* jkShowCreateTableStmtFullResult = "FullResult";

static int32_t showCreateTableStmtToJson(const void* pObj, SJson* pJson) {
  const SShowCreateTableStmt* pNode = (const SShowCreateTableStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkShowCreateTableStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkShowCreateTableStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkShowCreateTableStmtFullResult, pNode->fullResult);
  }

  return code;
}

static int32_t jsonToShowCreateTableStmt(const SJson* pJson, void* pObj) {
  SShowCreateTableStmt* pNode = (SShowCreateTableStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkShowCreateTableStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkShowCreateTableStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkShowCreateTableStmtFullResult, &pNode->fullResult);
  }

  return code;
}

static int32_t showCreateStableStmtToJson(const void* pObj, SJson* pJson) {
  return showCreateTableStmtToJson(pObj, pJson);
}

static int32_t jsonToShowCreateStableStmt(const SJson* pJson, void* pObj) {
  return jsonToShowCreateTableStmt(pJson, pObj);
}

static const char* jkShowCreateViewStmtDbName = "DbName";
static const char* jkShowCreateViewStmtViewName = "ViewName";

static int32_t showCreateViewStmtToJson(const void* pObj, SJson* pJson) {
  const SShowCreateViewStmt* pNode = (const SShowCreateViewStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkShowCreateViewStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkShowCreateViewStmtViewName, pNode->viewName);
  }

  return code;
}

static int32_t jsonToShowCreateViewStmt(const SJson* pJson, void* pObj) {
  SShowCreateViewStmt* pNode = (SShowCreateViewStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkShowCreateViewStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkShowCreateViewStmtViewName, pNode->viewName, sizeof(pNode->viewName));
  }

  return code;
}

static const char* jkShowCreateStreamStmtDbName = "DbName";
static const char* jkShowCreateStreamStmtStreamName = "StreamName";

static int32_t showCreateStreamStmtToJson(const void* pObj, SJson* pJson) {
  const SShowCreateStreamStmt* pNode = (const SShowCreateStreamStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkShowCreateStreamStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkShowCreateStreamStmtStreamName, pNode->streamName);
  }

  return code;
}

static int32_t jsonToShowCreateStreamStmt(const SJson* pJson, void* pObj) {
  SShowCreateStreamStmt* pNode = (SShowCreateStreamStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkShowCreateStreamStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkShowCreateStreamStmtStreamName, pNode->streamName, sizeof(pNode->streamName));
  }

  return code;
}

static const char* jkShowTableDistributedStmtDbName = "DbName";
static const char* jkShowTableDistributedStmtTableName = "TableName";

static int32_t showTableDistributedStmtToJson(const void* pObj, SJson* pJson) {
  const SShowTableDistributedStmt* pNode = (const SShowTableDistributedStmt*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkShowTableDistributedStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkShowTableDistributedStmtTableName, pNode->tableName);
  }

  return code;
}

static const char* jkShowValidateVTableStmtLikePattern = "LikePattern";

static int32_t showValidateVTableStmtToJson(const void* pObj, SJson* pJson) {
  const SShowValidateVirtualTable* pNode = (const SShowValidateVirtualTable*)pObj;

  int32_t code = tjsonAddStringToObject(pJson, jkShowTableDistributedStmtDbName, pNode->dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkShowTableDistributedStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkShowValidateVTableStmtLikePattern, nodeToJson, pNode->pLikePattern);
  }

  return code;
}

static int32_t jsonToShowTableDistributedStmt(const SJson* pJson, void* pObj) {
  SShowTableDistributedStmt* pNode = (SShowTableDistributedStmt*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkShowTableDistributedStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkShowTableDistributedStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }

  return code;
}
static int32_t jsonToShowValidateVirtualTableStmt(const SJson* pJson, void* pObj) {
  SShowValidateVirtualTable* pNode = (SShowValidateVirtualTable*)pObj;

  int32_t code = tjsonGetStringValue1(pJson, jkShowTableDistributedStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkShowTableDistributedStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkShowValidateVTableStmtLikePattern, &pNode->pLikePattern);
  }
  return code;
}

static int32_t showLocalVariablesStmtToJson(const void* pObj, SJson* pJson) { return showStmtToJson(pObj, pJson); }

static int32_t jsonToShowLocalVariablesStmt(const SJson* pJson, void* pObj) { return jsonToShowStmt(pJson, pObj); }

static const char* jkShowTableTagsStmtDbName = "DbName";
static const char* jkShowTableTagsStmtTbName = "TbName";
static const char* jkShowTableTagsStmtTags = "Tags";

static int32_t showTableTagsStmtToJson(const void* pObj, SJson* pJson) {
  const SShowTableTagsStmt* pNode = (const SShowTableTagsStmt*)pObj;

  int32_t code = tjsonAddObject(pJson, jkShowTableTagsStmtDbName, nodeToJson, pNode->pDbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkShowTableTagsStmtTbName, nodeToJson, pNode->pTbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkShowTableTagsStmtTags, pNode->pTags);
  }

  return code;
}

static int32_t jsonToShowTableTagsStmt(const SJson* pJson, void* pObj) {
  SShowTableTagsStmt* pNode = (SShowTableTagsStmt*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkShowTableTagsStmtDbName, &pNode->pDbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkShowTableTagsStmtTbName, &pNode->pTbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkShowTableTagsStmtTags, &pNode->pTags);
  }

  return code;
}

static const char* jkDeleteStmtFromTable = "FromTable";
static const char* jkDeleteStmtWhere = "Where";
static const char* jkDeleteStmtCountFunc = "CountFunc";
// "TagIndexCond" used to be the key holding pTagCond, back when that was the only tag condition
// on the statement; it now carries pTagIndexCond and pTagCond moved to a key of its own. Renaming
// rather than keeping the misleading pairing is safe because no SDeleteStmt is ever persisted:
// the JSON form of a statement AST only outlives the request for streams, SMAs, topic
// subscriptions and user table policies, all of which hold queries or expressions, never a DELETE.
static const char* jkDeleteStmtTagCond = "TagCond";
static const char* jkDeleteStmtTagIndexCond = "TagIndexCond";
static const char* jkDeleteStmtTimeRangeStartKey = "TimeRangeStartKey";
static const char* jkDeleteStmtTimeRangeEndKey = "TimeRangeEndKey";
static const char* jkDeleteStmtPrecision = "Precision";
static const char* jkDeleteStmtDeleteZeroRows = "DeleteZeroRows";

static int32_t deleteStmtToJson(const void* pObj, SJson* pJson) {
  const SDeleteStmt* pNode = (const SDeleteStmt*)pObj;

  int32_t code = tjsonAddObject(pJson, jkDeleteStmtFromTable, nodeToJson, pNode->pFromTable);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDeleteStmtWhere, nodeToJson, pNode->pWhere);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDeleteStmtCountFunc, nodeToJson, pNode->pCountFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDeleteStmtTagCond, nodeToJson, pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkDeleteStmtTagIndexCond, nodeToJson, pNode->pTagIndexCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeleteStmtTimeRangeStartKey, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeleteStmtTimeRangeEndKey, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkDeleteStmtPrecision, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDeleteStmtDeleteZeroRows, pNode->deleteZeroRows);
  }

  return code;
}

static int32_t jsonToDeleteStmt(const SJson* pJson, void* pObj) {
  SDeleteStmt* pNode = (SDeleteStmt*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkDeleteStmtFromTable, &pNode->pFromTable);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDeleteStmtWhere, &pNode->pWhere);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDeleteStmtCountFunc, &pNode->pCountFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDeleteStmtTagCond, &pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkDeleteStmtTagIndexCond, &pNode->pTagIndexCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkDeleteStmtTimeRangeStartKey, &pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBigIntValue(pJson, jkDeleteStmtTimeRangeEndKey, &pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkDeleteStmtPrecision, &pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDeleteStmtDeleteZeroRows, &pNode->deleteZeroRows);
  }

  return code;
}

static const char* jkInsertStmtTable = "Table";
static const char* jkInsertStmtCols = "Cols";
static const char* jkInsertStmtQuery = "Query";
static const char* jkInsertStmtPrecision = "Precision";
static const char* jkInsertStmtArchive = "Archive";

static int32_t insertStmtToJson(const void* pObj, SJson* pJson) {
  const SInsertStmt* pNode = (const SInsertStmt*)pObj;

  int32_t code = tjsonAddObject(pJson, jkInsertStmtTable, nodeToJson, pNode->pTable);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeListToJson(pJson, jkInsertStmtCols, pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkInsertStmtQuery, nodeToJson, pNode->pQuery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkInsertStmtPrecision, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkInsertStmtArchive, pNode->archive);
  }

  return code;
}

static int32_t jsonToInsertStmt(const SJson* pJson, void* pObj) {
  SInsertStmt* pNode = (SInsertStmt*)pObj;

  int32_t code = jsonToNodeObject(pJson, jkInsertStmtTable, &pNode->pTable);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeList(pJson, jkInsertStmtCols, &pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkInsertStmtQuery, &pNode->pQuery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkInsertStmtPrecision, &pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkInsertStmtArchive, &pNode->archive);
  }

  return code;
}

static const char* jkCreateFunctionStmtOrReplace = "OrReplace";
static const char* jkCreateFunctionStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateFunctionStmtFuncName = "FuncName";
static const char* jkCreateFunctionStmtIsAgg = "IsAgg";
static const char* jkCreateFunctionStmtLibraryPath = "LibraryPath";
static const char* jkCreateFunctionStmtOutputDt = "OutputDt";
static const char* jkCreateFunctionStmtBufSize = "BufSize";
static const char* jkCreateFunctionStmtLanguage = "Language";

static int32_t createFunctionStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateFunctionStmt* pNode = (const SCreateFunctionStmt*)pObj;
  int32_t                    code = tjsonAddBoolToObject(pJson, jkCreateFunctionStmtOrReplace, pNode->orReplace);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateFunctionStmtIgnoreExists, pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateFunctionStmtFuncName, pNode->funcName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkCreateFunctionStmtIsAgg, pNode->isAgg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateFunctionStmtLibraryPath, pNode->libraryPath);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateFunctionStmtOutputDt, dataTypeToJson, &pNode->outputDt);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCreateFunctionStmtBufSize, pNode->bufSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkCreateFunctionStmtLanguage, pNode->language);
  }
  return code;
}

static int32_t jsonToCreateFunctionStmt(const SJson* pJson, void* pObj) {
  SCreateFunctionStmt* pNode = (SCreateFunctionStmt*)pObj;
  int32_t              code = tjsonGetBoolValue(pJson, jkCreateFunctionStmtOrReplace, &pNode->orReplace);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateFunctionStmtIgnoreExists, &pNode->ignoreExists);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateFunctionStmtFuncName, pNode->funcName, sizeof(pNode->funcName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkCreateFunctionStmtIsAgg, &pNode->isAgg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateFunctionStmtLibraryPath, pNode->libraryPath,
                                sizeof(pNode->libraryPath));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonToObject(pJson, jkCreateFunctionStmtOutputDt, jsonToDataType, &pNode->outputDt);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetIntValue(pJson, jkCreateFunctionStmtBufSize, &pNode->bufSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetTinyIntValue(pJson, jkCreateFunctionStmtLanguage, &pNode->language);
  }
  return code;
}

static const char* jkDropFunctionStmtFuncName = "FuncName";
static const char* jkDropFunctionStmtIgnoreNotExists = "IgnoreNotExists";

static int32_t dropFunctionStmtToJson(const void* pObj, SJson* pJson) {
  const SDropFunctionStmt* pNode = (const SDropFunctionStmt*)pObj;
  int32_t                  code = tjsonAddStringToObject(pJson, jkDropFunctionStmtFuncName, pNode->funcName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, jkDropFunctionStmtIgnoreNotExists, pNode->ignoreNotExists);
  }
  return code;
}

static int32_t jsonToDropFunctionStmt(const SJson* pJson, void* pObj) {
  SDropFunctionStmt* pNode = (SDropFunctionStmt*)pObj;
  int32_t            code = tjsonGetStringValue1(pJson, jkDropFunctionStmtFuncName, pNode->funcName,
                                                 sizeof(pNode->funcName));
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetBoolValue(pJson, jkDropFunctionStmtIgnoreNotExists, &pNode->ignoreNotExists);
  }
  return code;
}

static const char* jkTSMAOptionFuncs = "Funcs";
static const char* jkTSMAOptionCols = "Cols";
static const char* jkTSMAOptionInterval = "Interval";
static const char* jkTSMAOptionTsPrecision = "Precision";

static int32_t tsmaOptionToJson(const void* pObj, SJson* pJson) {
  const STSMAOptions* pNode = (const STSMAOptions*)pObj;
  int32_t             code = nodeListToJson(pJson, jkTSMAOptionFuncs, pNode->pFuncs);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkTSMAOptionInterval, nodeToJson, pNode->pInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, jkTSMAOptionTsPrecision, pNode->tsPrecision);
  }
  return code;
}

static int32_t jsonToTSMAOption(const SJson* pJson, void* pObj) {
  STSMAOptions* pNode = (STSMAOptions*)pObj;
  int32_t       code = jsonToNodeList(pJson, jkTSMAOptionFuncs, &pNode->pFuncs);
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkTSMAOptionInterval, &pNode->pInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetUTinyIntValue(pJson, jkTSMAOptionTsPrecision, &pNode->tsPrecision);
  }
  return code;
}

static const char* jkCreateTSMAStmtIgnoreExists = "IgnoreExists";
static const char* jkCreateTSMAStmtTsmaName = "TSMAName";
static const char* jkCreateTSMAStmtDbName = "DbName";
static const char* jkCreateTSMAStmtTableName = "TableName";
static const char* jkCreateTSMAStmtpOptions = "Options";

static int32_t createTSMAStmtToJson(const void* pObj, SJson* pJson) {
  const SCreateTSMAStmt* pNode = (const SCreateTSMAStmt*)pObj;
  int32_t                code = tjsonAddBoolToObject(pJson, jkCreateTSMAStmtIgnoreExists, pNode->ignoreExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateTSMAStmtTsmaName, pNode->tsmaName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateTSMAStmtDbName, pNode->dbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkCreateTSMAStmtTableName, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, jkCreateTSMAStmtpOptions, nodeToJson, pNode->pOptions);
  }
  return code;
}

static int32_t jsonToCreateTSMAStmt(const SJson* pJson, void* pObj) {
  SCreateTSMAStmt* pNode = (SCreateTSMAStmt*)pObj;
  int32_t          code = tjsonGetBoolValue(pJson, jkCreateTSMAStmtIgnoreExists, &pNode->ignoreExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateTSMAStmtTsmaName, pNode->tsmaName, sizeof(pNode->tsmaName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateTSMAStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkCreateTSMAStmtTableName, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = jsonToNodeObject(pJson, jkCreateTSMAStmtpOptions, (SNode**)&pNode->pOptions);
  }
  return code;
}

static const char* jkDropTSMAStmtIgnoreNotExists = "IgnoreNotExists";
static const char* jkDropTSMAStmtDbName = "DbName";
static const char* jkDropTSMAStmtTsmaName = "TSMAName";

static int32_t dropTSMAStmtToJson(const void* pObj, SJson* pJson) {
  const SDropTSMAStmt* pNode = (const SDropTSMAStmt*)pObj;
  int32_t              code = tjsonAddBoolToObject(pJson, jkDropTSMAStmtIgnoreNotExists, pNode->ignoreNotExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropTSMAStmtDbName, pNode->dbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkDropTSMAStmtTsmaName, pNode->tsmaName);
  }
  return code;
}

static int32_t jsonToDropTSMAStmt(const SJson* pJson, void* pObj) {
  SDropTSMAStmt* pNode = (SDropTSMAStmt*)pObj;
  int32_t        code = tjsonGetBoolValue(pJson, jkDropTSMAStmtIgnoreNotExists, &pNode->ignoreNotExists);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropTSMAStmtDbName, pNode->dbName, sizeof(pNode->dbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonGetStringValue1(pJson, jkDropTSMAStmtTsmaName, pNode->tsmaName, sizeof(pNode->tsmaName));
  }
  return code;
}


// Correlation contracts are new wire formats: reject missing, duplicated or
// ill-typed fields here without changing legacy JSON decoding defaults.
static int32_t correlationJsonObject(const SJson* pJson) {
  if (!cJSON_IsObject((const cJSON*)pJson)) return TSDB_CODE_INVALID_JSON_FORMAT;
  const cJSON* pField = NULL;
  cJSON_ArrayForEach(pField, (const cJSON*)pJson) {
    for (const cJSON* pOther = pField->next; pOther != NULL; pOther = pOther->next) {
      if (strcasecmp(pField->string, pOther->string) == 0) return TSDB_CODE_INVALID_JSON_FORMAT;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationJsonInteger(const SJson* pJson, const char* pName, int64_t min, int64_t max,
                                      int64_t* pValue) {
  const char* pText = tjsonGetStringPointer(pJson, pName);
  if (NULL == pText || '\0' == *pText) return TSDB_CODE_INVALID_JSON_FORMAT;
  bool negative = (*pText == '-');
  if (negative) ++pText;
  if ('\0' == *pText) return TSDB_CODE_INVALID_JSON_FORMAT;
  uint64_t limit = negative ? (uint64_t)INT64_MAX + 1 : INT64_MAX;
  uint64_t value = 0;
  for (; *pText != '\0'; ++pText) {
    if (*pText < '0' || *pText > '9' || value > (limit - (*pText - '0')) / 10) {
      return TSDB_CODE_INVALID_JSON_FORMAT;
    }
    value = value * 10 + (*pText - '0');
  }
  int64_t result = negative ? (value == (uint64_t)INT64_MAX + 1 ? INT64_MIN : -(int64_t)value) : (int64_t)value;
  if (result < min || result > max) return TSDB_CODE_INVALID_JSON_FORMAT;
  *pValue = result;
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationJsonString(const SJson* pJson, const char* pName, char* pValue, size_t capacity) {
  const char* pText = tjsonGetStringPointer(pJson, pName);
  if (NULL == pText || strlen(pText) >= capacity) return TSDB_CODE_INVALID_JSON_FORMAT;
  memcpy(pValue, pText, strlen(pText) + 1);
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationJsonDynString(const SJson* pJson, const char* pName, char** pValue) {
  const char* pText = tjsonGetStringPointer(pJson, pName);
  if (NULL == pText || strlen(pText) >= INT32_MAX) return TSDB_CODE_INVALID_JSON_FORMAT;
  *pValue = taosStrdup(pText);
  return NULL == *pValue ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t correlationJsonBool(const SJson* pJson, const char* pName, bool* pValue) {
  const cJSON* pItem = tjsonGetObjectItem(pJson, pName);
  if (!cJSON_IsBool(pItem)) return TSDB_CODE_INVALID_JSON_FORMAT;
  *pValue = cJSON_IsTrue(pItem);
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationJsonNodeType(const SJson* pJson, ENodeType expectedType, ENodeType alternateType) {
  int32_t code = correlationJsonObject(pJson);
  int64_t type = 0;
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonInteger(pJson, "NodeType", 1, INT16_MAX, &type);
  }
  if (TSDB_CODE_SUCCESS == code && type != expectedType && type != alternateType) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
  }
  return code;
}

static int32_t correlationJsonSource(const SJson* pJson, SNode** ppSource) {
  const SJson* pSource = tjsonGetObjectItem(pJson, "Source");
  if (NULL == pSource) return TSDB_CODE_SUCCESS;
  int32_t code = correlationJsonNodeType(pSource, QUERY_NODE_COLUMN, QUERY_NODE_OUTER_REF);
  if (TSDB_CODE_SUCCESS == code) {
    code = makeNodeByJson(pSource, ppSource);
  }
  return code;
}

// elementType 0 reserves an empty list until P05 defines range descriptors.
// Reject unexpected node types before entering any existing node decoder.
static int32_t correlationJsonList(const SJson* pJson, const char* pName, SNodeList** pList, ENodeType elementType) {
  if (!cJSON_IsObject((const cJSON*)pJson)) return TSDB_CODE_INVALID_JSON_FORMAT;
  const SJson* pArray = tjsonGetObjectItem(pJson, pName);
  if (NULL == pArray) return TSDB_CODE_SUCCESS;
  if (!tjsonIsArray(pArray)) return TSDB_CODE_INVALID_JSON_FORMAT;
  const cJSON* pField = NULL;
  int32_t count = 0;
  cJSON_ArrayForEach(pField, (const cJSON*)pJson) {
    if (strcasecmp(pField->string, pName) == 0 && ++count > 1) return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  int32_t size = tjsonGetArraySize(pArray);
  if (elementType == 0 && size != 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  for (int32_t i = 0; i < size; ++i) {
    int32_t code = correlationJsonNodeType(tjsonGetArrayItem(pArray, i), elementType, elementType);
    if (TSDB_CODE_SUCCESS != code) return code;
  }
  return jsonToNodeListImpl(pArray, pList);
}

static int32_t correlationStringToJson(SJson* pJson, const char* pName, const char* pValue, size_t capacity) {
  if (NULL == pValue || strnlen(pValue, capacity) == capacity) return TSDB_CODE_INVALID_PARA;
  return tjsonAddStringToObject(pJson, pName, pValue);
}

static int32_t correlationPlanToJson(const SCorrelationTemplateNode* pNode, SJson* pJson) {
  if (pNode->planLen > (INT32_MAX - 1) / 2) return TSDB_CODE_INVALID_PARA;
  char* pHex = taosMemoryMalloc((size_t)pNode->planLen * 2 + 1);
  if (NULL == pHex) return terrno;
  static const char digits[] = "0123456789abcdef";
  for (int32_t i = 0; i < pNode->planLen; ++i) {
    uint8_t value = (uint8_t)pNode->pPlan[i];
    pHex[2 * i] = digits[value >> 4];
    pHex[2 * i + 1] = digits[value & 15];
  }
  pHex[2 * pNode->planLen] = '\0';
  int32_t code = tjsonAddStringToObject(pJson, "PlanBytes", pHex);
  taosMemoryFree(pHex);
  return code;
}

static int32_t correlationJsonPlan(const SJson* pJson, SCorrelationTemplateNode* pNode) {
  const char* pHex = tjsonGetStringPointer(pJson, "PlanBytes");
  if (NULL == pHex || pNode->planLen < 0 || pNode->planLen > (INT32_MAX - 1) / 2 ||
      strlen(pHex) != (size_t)pNode->planLen * 2) return TSDB_CODE_INVALID_JSON_FORMAT;
  if (pNode->planLen == 0) return TSDB_CODE_SUCCESS;
  pNode->pPlan = taosMemoryMalloc(pNode->planLen);
  if (NULL == pNode->pPlan) return terrno;
  for (int32_t i = 0; i < pNode->planLen; ++i) {
    uint8_t value = 0;
    for (int32_t j = 0; j < 2; ++j) {
      char digit = pHex[2 * i + j];
      if (digit >= '0' && digit <= '9') value = (value << 4) | (digit - '0');
      else if (digit >= 'a' && digit <= 'f') value = (value << 4) | (digit - 'a' + 10);
      else return TSDB_CODE_INVALID_JSON_FORMAT;
    }
    pNode->pPlan[i] = (char)value;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationJsonDataType(const SJson* pJson, SDataType* pNode) {
  int32_t code = correlationJsonObject(pJson);
  if (TSDB_CODE_SUCCESS == code) {
    int64_t value = 0;
    code = correlationJsonInteger(pJson, "Type", INT8_MIN, INT8_MAX, &value);
    if (TSDB_CODE_SUCCESS == code) pNode->type = value;
  }
  if (TSDB_CODE_SUCCESS == code) {
    int64_t value = 0;
    code = correlationJsonInteger(pJson, "Precision", 0, UINT8_MAX, &value);
    if (TSDB_CODE_SUCCESS == code) pNode->precision = value;
  }
  if (TSDB_CODE_SUCCESS == code) {
    int64_t value = 0;
    code = correlationJsonInteger(pJson, "Scale", 0, UINT8_MAX, &value);
    if (TSDB_CODE_SUCCESS == code) pNode->scale = value;
  }
  if (TSDB_CODE_SUCCESS == code) {
    int64_t value = 0;
    code = correlationJsonInteger(pJson, "Bytes", INT32_MIN, INT32_MAX, &value);
    if (TSDB_CODE_SUCCESS == code) pNode->bytes = value;
  }
  return code;
}

static int32_t correlationExprToJson(const SExprNode* pNode, SJson* pJson) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, "DataType", dataTypeToJson, &pNode->resType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToJson(pJson, "AliasName", pNode->aliasName, sizeof(pNode->aliasName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToJson(pJson, "UserAlias", pNode->userAlias, sizeof(pNode->userAlias));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToJson(pJson, "SrcTable", pNode->srcTable, sizeof(pNode->srcTable));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "AsAlias", pNode->asAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "AsParam", pNode->asParam);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "AsPosition", pNode->asPosition);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "JoinSrc", pNode->joinSrc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddBoolToObject(pJson, "HasNull", pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "ProjIdx", pNode->projIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "RelatedTo", pNode->relatedTo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddIntegerToObject(pJson, "BindExprID", pNode->bindExprID);
  }
  return code;
}

static int32_t correlationJsonExpr(const SJson* pJson, SExprNode* pNode) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonDataType(tjsonGetObjectItem(pJson, "DataType"), &pNode->resType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonString(pJson, "AliasName", pNode->aliasName, sizeof(pNode->aliasName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonString(pJson, "UserAlias", pNode->userAlias, sizeof(pNode->userAlias));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonString(pJson, "SrcTable", pNode->srcTable, sizeof(pNode->srcTable));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonBool(pJson, "AsAlias", &pNode->asAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonBool(pJson, "AsParam", &pNode->asParam);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonBool(pJson, "AsPosition", &pNode->asPosition);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonBool(pJson, "JoinSrc", &pNode->joinSrc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationJsonBool(pJson, "HasNull", &pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    int64_t value = 0;
    code = correlationJsonInteger(pJson, "ProjIdx", INT32_MIN, INT32_MAX, &value);
    if (TSDB_CODE_SUCCESS == code) pNode->projIdx = value;
  }
  if (TSDB_CODE_SUCCESS == code) {
    int64_t value = 0;
    code = correlationJsonInteger(pJson, "RelatedTo", INT32_MIN, INT32_MAX, &value);
    if (TSDB_CODE_SUCCESS == code) pNode->relatedTo = value;
  }
  if (TSDB_CODE_SUCCESS == code) {
    int64_t value = 0;
    code = correlationJsonInteger(pJson, "BindExprID", INT32_MIN, INT32_MAX, &value);
    if (TSDB_CODE_SUCCESS == code) pNode->bindExprID = value;
  }
  return code;
}

static int32_t correlationNodeToJson(const void* pObj, SJson* pJson) {
  int32_t code = nodesValidateCorrelationNode(pObj);
  if (TSDB_CODE_SUCCESS != code) return code;
  switch (nodeType(pObj)) {
    case QUERY_NODE_OUTER_REF: {
      const SOuterRefNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationExprToJson(&pNode->node, pJson);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ScopeId", pNode->scopeId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "BindingId", pNode->bindingId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "TableRefId", pNode->tableRefId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationStringToJson(pJson, "TableAlias", pNode->tableAlias, sizeof(pNode->tableAlias));
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationStringToJson(pJson, "ColName", pNode->colName, sizeof(pNode->colName));
      }
      break;
    }
    case QUERY_NODE_CORRELATION_PARAM: {
      const SCorrelationParamNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationExprToJson(&pNode->node, pJson);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ParamId", pNode->paramId);
      }
      break;
    }
    case QUERY_NODE_CORRELATION_PARAM_BINDING: {
      const SCorrelationParamBindingNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ParamId", pNode->paramId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddObject(pJson, "DataType", dataTypeToJson, &pNode->dataType);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "SourceKind", pNode->sourceKind);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ScopeId", pNode->scopeId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "BindingId", pNode->bindingId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "TableRefId", pNode->tableRefId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "SourceBlockId", pNode->sourceBlockId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "SourceSlotId", pNode->sourceSlotId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "InheritedParamId", pNode->inheritedParamId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddObject(pJson, "Source", nodeToJson, pNode->pSource);
      }
      break;
    }
    case QUERY_NODE_CORRELATED_SUBQUERY: {
      const SCorrelatedSubqueryNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationExprToJson(&pNode->node, pJson);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "TemplateId", pNode->templateId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ExprId", pNode->exprId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ScopeId", pNode->scopeId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ParentScopeId", pNode->parentScopeId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = nodeListToJson(pJson, "ParamBindings", pNode->pParamBindings);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationStringToJson(pJson, "SubquerySql", pNode->pSubquerySql, INT32_MAX);
      }
      break;
    }
    case QUERY_NODE_CORRELATION_TEMPLATE: {
      const SCorrelationTemplateNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "TemplateId", pNode->templateId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "ScopeId", pNode->scopeId);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddObject(pJson, "ResultType", dataTypeToJson, &pNode->resultType);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationStringToJson(pJson, "ResultName", pNode->resultName, sizeof(pNode->resultName));
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = nodeListToJson(pJson, "Params", pNode->pParams);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = nodeListToJson(pJson, "NestedTemplates", pNode->pNestedTemplates);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = nodeListToJson(pJson, "TimeRangeInit", pNode->pTimeRangeInit);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = tjsonAddIntegerToObject(pJson, "PlanLen", pNode->planLen);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationPlanToJson(pNode, pJson);
      }
      break;
    }
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT: {
      const SCorrelationTimeRangeInitNode* pNode = pObj;
      code = tjsonAddIntegerToObject(pJson, "ScopeId", pNode->scopeId);
      if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, "Precision", pNode->precision);
      if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, "InterpRange", pNode->interpRange);
      if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, "AllowNoTimeRange", pNode->allowNoTimeRange);
      if (TSDB_CODE_SUCCESS == code) code = tjsonAddObject(pJson, "TargetSubplanId", subplanIdToJson, &pNode->targetSubplanId);
      if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, "TargetBlockId", pNode->targetBlockId);
      if (TSDB_CODE_SUCCESS == code) code = tjsonAddIntegerToObject(pJson, "TargetNodeType", pNode->targetNodeType);
      if (TSDB_CODE_SUCCESS == code) code = tjsonAddObject(pJson, "RangeExpr", nodeToJson, pNode->pRangeExpr);
      break;
    }
    default:
      return TSDB_CODE_INVALID_PARA;
  }
  return code;
}

static int32_t jsonToCorrelationNode(const SJson* pJson, void* pObj) {
  int32_t code = correlationJsonObject(pJson);
  if (TSDB_CODE_SUCCESS != code) return code;
  switch (nodeType(pObj)) {
    case QUERY_NODE_OUTER_REF: {
      SOuterRefNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonExpr(pJson, &pNode->node);
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ScopeId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->scopeId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "BindingId", INT64_MIN, INT64_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->bindingId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "TableRefId", INT64_MIN, INT64_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->tableRefId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonString(pJson, "TableAlias", pNode->tableAlias, sizeof(pNode->tableAlias));
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonString(pJson, "ColName", pNode->colName, sizeof(pNode->colName));
      }
      break;
    }
    case QUERY_NODE_CORRELATION_PARAM: {
      SCorrelationParamNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonExpr(pJson, &pNode->node);
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ParamId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->paramId = value;
      }
      break;
    }
    case QUERY_NODE_CORRELATION_PARAM_BINDING: {
      SCorrelationParamBindingNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ParamId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->paramId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonDataType(tjsonGetObjectItem(pJson, "DataType"), &pNode->dataType);
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "SourceKind", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->sourceKind = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ScopeId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->scopeId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "BindingId", INT64_MIN, INT64_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->bindingId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "TableRefId", INT64_MIN, INT64_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->tableRefId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "SourceBlockId", INT64_MIN, INT64_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->sourceBlockId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "SourceSlotId", INT16_MIN, INT16_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->sourceSlotId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "InheritedParamId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->inheritedParamId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonSource(pJson, &pNode->pSource);
      }
      break;
    }
    case QUERY_NODE_CORRELATED_SUBQUERY: {
      SCorrelatedSubqueryNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonExpr(pJson, &pNode->node);
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "TemplateId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->templateId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ExprId", INT64_MIN, INT64_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->exprId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ScopeId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->scopeId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ParentScopeId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->parentScopeId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonList(pJson, "ParamBindings", &pNode->pParamBindings, QUERY_NODE_CORRELATION_PARAM_BINDING);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonDynString(pJson, "SubquerySql", &pNode->pSubquerySql);
      }
      break;
    }
    case QUERY_NODE_CORRELATION_TEMPLATE: {
      SCorrelationTemplateNode* pNode = pObj;
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "TemplateId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->templateId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "ScopeId", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->scopeId = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonDataType(tjsonGetObjectItem(pJson, "ResultType"), &pNode->resultType);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonString(pJson, "ResultName", pNode->resultName, sizeof(pNode->resultName));
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonList(pJson, "Params", &pNode->pParams, QUERY_NODE_CORRELATION_PARAM);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonList(pJson, "NestedTemplates", &pNode->pNestedTemplates, QUERY_NODE_CORRELATION_TEMPLATE);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonList(pJson, "TimeRangeInit", &pNode->pTimeRangeInit,
                                   QUERY_NODE_CORRELATION_TIME_RANGE_INIT);
      }
      if (TSDB_CODE_SUCCESS == code) {
        int64_t value = 0;
        code = correlationJsonInteger(pJson, "PlanLen", INT32_MIN, INT32_MAX, &value);
        if (TSDB_CODE_SUCCESS == code) pNode->planLen = value;
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = correlationJsonPlan(pJson, pNode);
      }
      break;
    }
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT: {
      SCorrelationTimeRangeInitNode* pNode = pObj;
      int64_t value = 0;
      code = correlationJsonInteger(pJson, "ScopeId", 1, INT32_MAX, &value);
      if (TSDB_CODE_SUCCESS == code) pNode->scopeId = value;
      if (TSDB_CODE_SUCCESS == code) code = correlationJsonInteger(pJson, "Precision", 0, TSDB_TIME_PRECISION_NANO, &value);
      if (TSDB_CODE_SUCCESS == code) pNode->precision = value;
      if (TSDB_CODE_SUCCESS == code) code = correlationJsonInteger(pJson, "InterpRange", 0, 1, &value);
      if (TSDB_CODE_SUCCESS == code) pNode->interpRange = value;
      if (TSDB_CODE_SUCCESS == code) code = correlationJsonInteger(pJson, "AllowNoTimeRange", 0, 1, &value);
      if (TSDB_CODE_SUCCESS == code) pNode->allowNoTimeRange = value;
      if (TSDB_CODE_SUCCESS == code) code = tjsonToObject(pJson, "TargetSubplanId", jsonToSubplanId, &pNode->targetSubplanId);
      if (TSDB_CODE_SUCCESS == code) code = correlationJsonInteger(pJson, "TargetBlockId", 0, INT64_MAX, &value);
      if (TSDB_CODE_SUCCESS == code) pNode->targetBlockId = value;
      if (TSDB_CODE_SUCCESS == code) code = correlationJsonInteger(pJson, "TargetNodeType", 0, INT32_MAX, &value);
      if (TSDB_CODE_SUCCESS == code) pNode->targetNodeType = value;
      if (TSDB_CODE_SUCCESS == code) code = jsonToNodeObject(pJson, "RangeExpr", &pNode->pRangeExpr);
      break;
    }
    default:
      return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS == code ? nodesValidateCorrelationNode(pObj) : code;
}

static int32_t specificNodeToJson(const void* pObj, SJson* pJson) {
  switch (nodeType(pObj)) {
    case QUERY_NODE_CQ_WINDOW_PARAM:
      return cqWindowParamToJson(pObj, pJson);
    case QUERY_NODE_OUTER_REF:
    case QUERY_NODE_CORRELATION_PARAM:
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
    case QUERY_NODE_CORRELATED_SUBQUERY:
    case QUERY_NODE_CORRELATION_TEMPLATE:
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      return correlationNodeToJson(pObj, pJson);
    case QUERY_NODE_COLUMN:
      return columnNodeToJson(pObj, pJson);
    case QUERY_NODE_VALUE:
      return valueNodeToJson(pObj, pJson);
    case QUERY_NODE_OPERATOR:
      return operatorNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_CONDITION:
      return logicConditionNodeToJson(pObj, pJson);
    case QUERY_NODE_FUNCTION:
      return functionNodeToJson(pObj, pJson);
    case QUERY_NODE_REAL_TABLE:
      return realTableNodeToJson(pObj, pJson);
    case QUERY_NODE_TIME_ALIGN_TABLE:
      return timeAlignTableNodeToJson(pObj, pJson);
    case QUERY_NODE_TEMP_TABLE:
      return tempTableNodeToJson(pObj, pJson);
    case QUERY_NODE_JOIN_TABLE:
      return joinTableNodeToJson(pObj, pJson);
    case QUERY_NODE_VIRTUAL_TABLE:
      return virtualTableNodeToJson(pObj, pJson);
    case QUERY_NODE_PLACE_HOLDER_TABLE:
      return placeHolderTableNodeToJson(pObj, pJson);
    case QUERY_NODE_SLIDING_WINDOW:
      return slidingWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_PERIOD_WINDOW:
      return periodWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_STREAM_TRIGGER:
      return streamTriggerNodeToJson(pObj, pJson);
    case QUERY_NODE_STREAM:
      return streamNodeToJson(pObj, pJson);
    case QUERY_NODE_STREAM_TAG_DEF:
      return streamTagDefNodeToJson(pObj, pJson);
    case QUERY_NODE_EXTERNAL_WINDOW:
      return externalWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_TSMA_OPTIONS:
      return tsmaOptionToJson(pObj, pJson);
    case QUERY_NODE_GROUPING_SET:
      return groupingSetNodeToJson(pObj, pJson);
    case QUERY_NODE_ORDER_BY_EXPR:
      return orderByExprNodeToJson(pObj, pJson);
    case QUERY_NODE_LIMIT:
      return limitNodeToJson(pObj, pJson);
    case QUERY_NODE_STATE_WINDOW:
      return stateWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_SESSION_WINDOW:
      return sessionWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_INTERVAL_WINDOW:
      return intervalWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_NODE_LIST:
      return nodeListNodeToJson(pObj, pJson);
    case QUERY_NODE_FILL:
      return fillNodeToJson(pObj, pJson);
    case QUERY_NODE_RAW_EXPR:
      break;
    case QUERY_NODE_TARGET:
      return targetNodeToJson(pObj, pJson);
    case QUERY_NODE_DATABLOCK_DESC:
      return dataBlockDescNodeToJson(pObj, pJson);
    case QUERY_NODE_SLOT_DESC:
      return slotDescNodeToJson(pObj, pJson);
    case QUERY_NODE_COLUMN_DEF:
      return columnDefNodeToJson(pObj, pJson);
    case QUERY_NODE_DOWNSTREAM_SOURCE:
      return downstreamSourceNodeToJson(pObj, pJson);
    case QUERY_NODE_DATABASE_OPTIONS:
      return databaseOptionsToJson(pObj, pJson);
    case QUERY_NODE_TABLE_OPTIONS:
      return tableOptionsToJson(pObj, pJson);
    case QUERY_NODE_COLUMN_OPTIONS:
      return columnOptionsToJson(pObj, pJson);
    case QUERY_NODE_INDEX_OPTIONS:
      return indexOptionsToJson(pObj, pJson);
    case QUERY_NODE_EXPLAIN_OPTIONS:
      return explainOptionsToJson(pObj, pJson);
    case QUERY_NODE_STREAM_TRIGGER_OPTIONS:
      return streamOptionsToJson(pObj, pJson);
    case QUERY_NODE_STREAM_WINDOW_PLAN:
      return streamWindowPlanNodeToJson(pObj, pJson);
    case QUERY_NODE_STREAM_WINDOW_LAYER:
      return streamWindowLayerNodeToJson(pObj, pJson);
    case QUERY_NODE_LEFT_VALUE:
      return TSDB_CODE_SUCCESS;  // SLeftValueNode has no fields to serialize.
    case QUERY_NODE_TAG_REF_COLUMN:
      return tagRefColumnToJson(pObj, pJson);
    case QUERY_NODE_COLUMN_REF:
      return columnReferenceToJson(pObj, pJson);
    case QUERY_NODE_WHEN_THEN:
      return whenThenNodeToJson(pObj, pJson);
    case QUERY_NODE_CASE_WHEN:
      return caseWhenNodeToJson(pObj, pJson);
    case QUERY_NODE_EVENT_WINDOW:
      return eventWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_EVENT_START_LEAF:
      return eventStartLeafNodeToJson(pObj, pJson);
    case QUERY_NODE_WINDOW_OFFSET:
      return windowOffsetNodeToJson(pObj, pJson);
    case QUERY_NODE_SQL_WINDOW_SPEC:
      return sqlWindowSpecNodeToJson(pObj, pJson);
    case QUERY_NODE_SQL_WINDOW_FRAME:
      return sqlWindowFrameNodeToJson(pObj, pJson);
    case QUERY_NODE_SQL_NAMED_WINDOW:
      return sqlNamedWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_COUNT_WINDOW:
      return countWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_ANOMALY_WINDOW:
      return anomalyWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_STREAM_NOTIFY_OPTIONS:
      return streamNotifyOptionsToJson(pObj, pJson);
    case QUERY_NODE_REMOTE_VALUE:
      return remoteValueToJson(pObj, pJson);
    case QUERY_NODE_REMOTE_VALUE_LIST:
      return remoteValueListToJson(pObj, pJson);
    case QUERY_NODE_REMOTE_ROW:
      return remoteRowToJson(pObj, pJson);
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      return remoteZeroRowsToJson(pObj, pJson);
    case QUERY_NODE_REMOTE_TABLE:
      return remoteTableToJson(pObj, pJson);
    case QUERY_NODE_UPDATE_TAG_VALUE:
      return updateTagValueNodeToJson(pObj, pJson);
    case QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE:
      return alterTableUpdateTagValClauseToJson(pObj, pJson);
    case QUERY_NODE_TRUE_FOR:
      return trueForNodeToJson(pObj, pJson);
    case QUERY_NODE_SET_OPERATOR:
      return setOperatorToJson(pObj, pJson);
    case QUERY_NODE_TIME_RANGE:
      return timeRangeNodeToJson(pObj, pJson);
    case QUERY_NODE_SELECT_STMT:
      return selectStmtToJson(pObj, pJson);
    case QUERY_NODE_VNODE_MODIFY_STMT:
      return vnodeModifyStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_DATABASE_STMT:
      return createDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_DATABASE_STMT:
      return alterDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_TRIM_DATABASE_STMT:
      return trimDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_SSMIGRATE_DATABASE_STMT:
      return ssMigrateDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_TABLE_STMT:
      return createTableStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_SUBTABLE_CLAUSE:
      return createSubTableClauseToJson(pObj, pJson);
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
      return createVTableStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
      return createVSubTableStmtToJson(pObj, pJson);
    case QUERY_NODE_REFERENCE_DECL:
      return referenceDeclToJson(pObj, pJson);
    case QUERY_NODE_SERIES_DECL:
    case QUERY_NODE_SERIES_TAG_ASSIGN:
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
      return createMultiTablesStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_TABLE_CLAUSE:
      return dropTableClauseToJson(pObj, pJson);
    case QUERY_NODE_DROP_TABLE_STMT:
      return dropTableStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_SUPER_TABLE_STMT:
      return dropStableStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      return dropVtableStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_TABLE_STMT:
      return alterTableStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
      return alterStableStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_USER_STMT:
      return createUserStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_ENCRYPT_ALGORITHMS_STMT:
      return createEncryptAlgrStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_ENCRYPT_ALGR_STMT:
      return dropEncryptAlgrStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_USER_STMT:
      return alterUserStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_USER_STMT:
      return dropUserStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_ROLE_STMT:
      return createRoleStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_ROLE_STMT:
      return dropRoleStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_ROLE_STMT:
      return alterRoleStmtToJson(pObj, pJson);
    case QUERY_NODE_USE_DATABASE_STMT:
      return useDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_DNODE_STMT:
      return createDnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_DNODE_STMT:
      return dropDnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_DNODE_STMT:
      return alterDnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_DNODES_RELOAD_TLS_STMT:
      return alterDnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_ENCRYPT_KEY_STMT:
      return alterEncryptKeyStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_KEY_EXPIRATION_STMT:
      return alterKeyExpirationStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_INDEX_STMT:
      return createIndexStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_INDEX_STMT:
      return dropIndexStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_QNODE_STMT:
      return createQnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_QNODE_STMT:
      return dropQnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_ANODE_STMT:
      return createAnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_ANODE_STMT:
      return dropAnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_UPDATE_ANODE_STMT:
      return updateAnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_BNODE_STMT:
      return createBnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_BNODE_STMT:
      return dropBnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_SNODE_STMT:
      return createSnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_SNODE_STMT:
      return dropSnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_MNODE_STMT:
      return createMnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_MNODE_STMT:
      return dropMnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_TOPIC_STMT:
      return createTopicStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_TOPIC_STMT:
      return dropTopicStmtToJson(pObj, pJson);
    case QUERY_NODE_SEEK_TOPIC_STMT:
      return seekTopicStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_CGROUP_STMT:
      return dropConsumerGroupStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_LOCAL_STMT:
      return alterLocalStmtToJson(pObj, pJson);
    case QUERY_NODE_SET_TIMEZONE_STMT:
    case QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT:
      return TSDB_CODE_SUCCESS;  // local-only statement, intentionally not serialized for network transmission.
    case QUERY_NODE_EXPLAIN_STMT:
      return explainStmtToJson(pObj, pJson);
    case QUERY_NODE_DESCRIBE_STMT:
      return describeStmtToJson(pObj, pJson);
    case QUERY_NODE_COMPACT_DATABASE_STMT:
      return compactDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_ROLLUP_DATABASE_STMT:
      return rollupDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_SCAN_DATABASE_STMT:
      return scanDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_COMPACT_VGROUPS_STMT:
      return compactVgroupsStmtToJson(pObj, pJson);
    case QUERY_NODE_ROLLUP_VGROUPS_STMT:
      return rollupVgroupsStmtToJson(pObj, pJson);
    case QUERY_NODE_SCAN_VGROUPS_STMT:
      return scanVgroupsStmtToJson(pObj, pJson);
    case QUERY_NODE_DESCRIBE_STREAM_STMT: {
      const SDescribeStreamStmt* pStmt = pObj;
      int32_t                    code = tjsonAddObject(pJson, "Create", nodeToJson, pStmt->pCreate);
      return code ? code : nodeListToJson(pJson, "ResultCols", pStmt->pResultCols);
    }
    case QUERY_NODE_CREATE_STREAM_STMT:
      return createStreamStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_STREAM_STMT:
      return dropStreamStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_FUNCTION_STMT:
      return createFunctionStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_FUNCTION_STMT:
      return dropFunctionStmtToJson(pObj, pJson);
    case QUERY_NODE_BALANCE_VGROUP_STMT:
      return TSDB_CODE_SUCCESS;  // SBalanceVgroupStmt has no fields to serialize.
    case QUERY_NODE_ASSIGN_LEADER_STMT:
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_BALANCE_VGROUP_LEADER_STMT:
      return TSDB_CODE_SUCCESS;  // SBalanceVgroupLeaderStmt has no fields to serialize.
    case QUERY_NODE_BALANCE_VGROUP_LEADER_DATABASE_STMT:
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_SET_VGROUP_KEEP_VERSION_STMT:
      return TSDB_CODE_SUCCESS;  // SSetVgroupKeepVersionStmt has simple fields, no need to serialize.
    case QUERY_NODE_TRIM_DATABASE_WAL_STMT:
      return TSDB_CODE_SUCCESS;  // STrimDbWalStmt has simple fields, no need to serialize.
    case QUERY_NODE_CREATE_TSMA_STMT:
      return createTSMAStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_TSMA_STMT:
      return dropTSMAStmtToJson(pObj, pJson);
    case QUERY_NODE_MERGE_VGROUP_STMT:
      return mergeVgroupStmtToJson(pObj, pJson);
    case QUERY_NODE_REDISTRIBUTE_VGROUP_STMT:
      return redistributeVgroupStmtToJson(pObj, pJson);
    case QUERY_NODE_SPLIT_VGROUP_STMT:
      return splitVgroupStmtToJson(pObj, pJson);
    case QUERY_NODE_GRANT_STMT:
      return grantStmtToJson(pObj, pJson);
    case QUERY_NODE_REVOKE_STMT:
      return revokeStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_CLUSTER_STMT:
      return alterClusterStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_MOUNT_STMT:
      return createDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_MOUNT_STMT:
      return createDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_DNODES_STMT:
      return showDnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_MNODES_STMT:
      return showMnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_QNODES_STMT:
      return showQnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ANODES_STMT:
      return showAnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ANODES_FULL_STMT:
      return showAnodesFullStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_XNODES_STMT:
      return showXnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_XNODE_TASKS_STMT:
      return showXnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_XNODE_AGENTS_STMT:
      return showXnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_XNODE_JOBS_STMT:
      return showXnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ARBGROUPS_STMT:
      return showArbGroupsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CLUSTER_STMT:
      return showClusterStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_SECURITY_POLICIES_STMT:
      return showStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_DATABASES_STMT:
      return showDatabasesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_FUNCTIONS_STMT:
      return showFunctionsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_INDEXES_STMT:
      return showIndexesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_STABLES_STMT:
      return showStablesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_STREAMS_STMT:
      return showStreamsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_TABLES_STMT:
    case QUERY_NODE_SHOW_VTABLES_STMT:
      return showTablesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_TAGS_STMT:
      return showTagsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_USERS_STMT:
    case QUERY_NODE_SHOW_USERS_FULL_STMT:
      return showUsersStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ROLES_STMT:
      return showRolesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_VGROUPS_STMT:
      return showVgroupsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CONSUMERS_STMT:
      return showConsumersStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_VARIABLES_STMT:
      return showVariablesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_GRANTS_FULL_STMT:
      return showGrantsFullStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_GRANTS_LOGS_STMT:
      return showGrantsLogsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CLUSTER_MACHINES_STMT:
      return showClusterMachinesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ENCRYPTIONS_STMT:
      return showEncryptionsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_DNODE_VARIABLES_STMT:
      return showDnodeVariablesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_TRANSACTIONS_STMT:
      return showTransactionsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_TRANSACTION_LOGS_STMT:
      return showTransactionLogsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_TRANSACTION_ORPHANS_STMT:
      return showTransactionOrphansStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_SUBSCRIPTIONS_STMT:
      return showSubscriptionsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_VNODES_STMT:
      return showVnodesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_USER_PRIVILEGES_STMT:
      return showUserPrivilegesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ROLE_PRIVILEGES_STMT:
      return showRolePrivilegesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ROLE_COL_PRIVILEGES_STMT:
      return showRolePrivilegesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CREATE_DATABASE_STMT:
      return showCreateDatabaseStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CREATE_TABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_VTABLE_STMT:
      return showCreateTableStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CREATE_STABLE_STMT:
      return showCreateStableStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CREATE_VIEW_STMT:
      return showCreateViewStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_CREATE_STREAM_STMT:
      return showCreateStreamStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_TABLE_DISTRIBUTED_STMT:
      return showTableDistributedStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT:
      return showValidateVTableStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT:
      return showLocalVariablesStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_TABLE_TAGS_STMT:
      return showTableTagsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_USAGE_STMT:
      return showUsageStmtStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_MOUNTS_STMT:
      return showMountsStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_RSMAS_STMT:
      return showRsmasStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_RETENTIONS_STMT:
      return showRsmasStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_INSTANCES_STMT:
      return showRsmasStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_RETENTION_DETAILS_STMT:
      return showRsmasStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ENCRYPT_ALGORITHMS_STMT:
      return showStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_ENCRYPT_STATUS_STMT:
      return showStmtToJson(pObj, pJson);
    case QUERY_NODE_DELETE_STMT:
      return deleteStmtToJson(pObj, pJson);
    case QUERY_NODE_INSERT_STMT:
      return insertStmtToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      return logicScanNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      return logicJoinNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN:
      return logicVirtualTableScanNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE:
      return logicTagRefSourceNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_AGG:
      return logicAggNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      return logicProjectNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY:
      return logicVnodeModifyNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_EXCHANGE:
      return logicExchangeNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_MERGE:
      return logicMergeNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      return logicWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC:
      return logicWindowFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_FILL:
      return logicFillNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_SORT:
      return logicSortNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      return logicPartitionNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      return logicIndefRowsFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
      return logicInterpFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC:
      return logicForecastFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC:
      return logicImputationFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE:
      return logicRowsetSourceNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_GROUP_CACHE:
      return logicGroupCacheNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL:
      return logicDynQueryCtrlNodeToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_SUBPLAN:
      return logicSubplanToJson(pObj, pJson);
    case QUERY_NODE_LOGIC_PLAN:
      return logicPlanToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      return physiTagScanNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      return physiScanNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
      return physiLastRowScanNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      return physiTableScanNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      return physiVirtualTableScanNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      return physiTagRefSourceNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      return federatedScanPhysiNodeToJson(pObj, pJson);
    case QUERY_NODE_EXTERNAL_TABLE:
      return extTableNodeToJson(pObj, pJson);
    case QUERY_NODE_CREATE_EXT_SOURCE_STMT:
      return createExtSourceStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_EXT_SOURCE_STMT:
      return alterExtSourceStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_EXT_SOURCE_STMT:
      return dropExtSourceStmtToJson(pObj, pJson);
    case QUERY_NODE_REFRESH_EXT_SOURCE_STMT:
      return refreshExtSourceStmtToJson(pObj, pJson);
    case QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT:
      return showExtSourceCapabilityStmtToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      return physiSysTableScanNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      return physiProjectNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      return physiMergeJoinNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
      return physiHashJoinNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
      return physiHashJoinNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      return physiAggNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      return physiExchangeNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      return physiMergeNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      return physiSortNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
      return physiWindowFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER:
      return physiDistinctFilterNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      return physiIntervalNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      return physiExternalNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      return physiFillNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      return physiSessionWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      return physiStateWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
      return physiEventWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
      return physiCountWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
      return physiAnomalyWindowNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      return physiPartitionNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
      return physiIndefRowsFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      return physiInterpFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
      return physiForecastFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
      return physiForecastFuncNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
      return physiRowsetSourceNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      return physiDispatchNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
      return physiSharderNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_INSERT:
      break;
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
      return physiQueryInsertNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
      return physiDeleteNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      return physiGroupCacheNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      return physiDynQueryCtrlNodeToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      return subplanToJson(pObj, pJson);
    case QUERY_NODE_PHYSICAL_PLAN:
      return planToJson(pObj, pJson);

    case QUERY_NODE_CREATE_XNODE_STMT:
      return createXnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_XNODE_STMT:
      return dropXnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_ALTER_XNODE_STMT:
      return alterXnodeStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_XNODE_TASK_STMT:
      return createXnodeTaskStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_XNODE_TASK_STMT:
      return dropXnodeTaskStmtToJson(pObj, pJson);
    case QUERY_NODE_CREATE_XNODE_JOB_STMT:
      return createXnodeJobStmtToJson(pObj, pJson);
    case QUERY_NODE_DROP_XNODE_JOB_STMT:
      return dropXnodeJobStmtToJson(pObj, pJson);
    default:
      break;
  }
  nodesWarn("specificNodeToJson unknown node = %s", nodesNodeName(nodeType(pObj)));
  return TSDB_CODE_SUCCESS;
}

static int32_t jsonToSpecificNode(const SJson* pJson, void* pObj) {
  switch (nodeType(pObj)) {
    case QUERY_NODE_CQ_WINDOW_PARAM:
      return jsonToCqWindowParam(pJson, pObj);
    case QUERY_NODE_OUTER_REF:
    case QUERY_NODE_CORRELATION_PARAM:
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
    case QUERY_NODE_CORRELATED_SUBQUERY:
    case QUERY_NODE_CORRELATION_TEMPLATE:
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      return jsonToCorrelationNode(pJson, pObj);
    case QUERY_NODE_COLUMN:
      return jsonToColumnNode(pJson, pObj);
    case QUERY_NODE_VALUE:
      return jsonToValueNode(pJson, pObj);
    case QUERY_NODE_OPERATOR:
      return jsonToOperatorNode(pJson, pObj);
    case QUERY_NODE_LOGIC_CONDITION:
      return jsonToLogicConditionNode(pJson, pObj);
    case QUERY_NODE_FUNCTION:
      return jsonToFunctionNode(pJson, pObj);
    case QUERY_NODE_REAL_TABLE:
      return jsonToRealTableNode(pJson, pObj);
    case QUERY_NODE_TIME_ALIGN_TABLE:
      return jsonToTimeAlignTableNode(pJson, pObj);
    case QUERY_NODE_TEMP_TABLE:
      return jsonToTempTableNode(pJson, pObj);
    case QUERY_NODE_JOIN_TABLE:
      return jsonToJoinTableNode(pJson, pObj);
    case QUERY_NODE_VIRTUAL_TABLE:
      return jsonToVirtualTableNode(pJson, pObj);
    case QUERY_NODE_PLACE_HOLDER_TABLE:
      return jsonToPlaceHolderTableNode(pJson, pObj);
    case QUERY_NODE_SLIDING_WINDOW:
      return jsonToSlidingWindowNode(pJson, pObj);
    case QUERY_NODE_PERIOD_WINDOW:
      return jsonToPeriodWindowNode(pJson, pObj);
    case QUERY_NODE_STREAM_TRIGGER:
      return jsonToStreamTriggerNode(pJson, pObj);
    case QUERY_NODE_STREAM:
      return jsonToStreamNode(pJson, pObj);
    case QUERY_NODE_STREAM_TAG_DEF:
      return jsonToStreamTagDefNode(pJson, pObj);
    case QUERY_NODE_EXTERNAL_WINDOW:
      return jsonToExternalWindowNode(pJson, pObj);
    case QUERY_NODE_TSMA_OPTIONS:
      return jsonToTSMAOption(pJson, pObj);
    case QUERY_NODE_GROUPING_SET:
      return jsonToGroupingSetNode(pJson, pObj);
    case QUERY_NODE_ORDER_BY_EXPR:
      return jsonToOrderByExprNode(pJson, pObj);
    case QUERY_NODE_LIMIT:
      return jsonToLimitNode(pJson, pObj);
    case QUERY_NODE_STATE_WINDOW:
      return jsonToStateWindowNode(pJson, pObj);
    case QUERY_NODE_SESSION_WINDOW:
      return jsonToSessionWindowNode(pJson, pObj);
    case QUERY_NODE_INTERVAL_WINDOW:
      return jsonToIntervalWindowNode(pJson, pObj);
    case QUERY_NODE_NODE_LIST:
      return jsonToNodeListNode(pJson, pObj);
    case QUERY_NODE_FILL:
      return jsonToFillNode(pJson, pObj);
    case QUERY_NODE_TARGET:
      return jsonToTargetNode(pJson, pObj);
    case QUERY_NODE_DATABLOCK_DESC:
      return jsonToDataBlockDescNode(pJson, pObj);
    case QUERY_NODE_SLOT_DESC:
      return jsonToSlotDescNode(pJson, pObj);
    case QUERY_NODE_COLUMN_DEF:
      return jsonToColumnDefNode(pJson, pObj);
    case QUERY_NODE_DOWNSTREAM_SOURCE:
      return jsonToDownstreamSourceNode(pJson, pObj);
    case QUERY_NODE_DATABASE_OPTIONS:
      return jsonToDatabaseOptions(pJson, pObj);
    case QUERY_NODE_TABLE_OPTIONS:
      return jsonToTableOptions(pJson, pObj);
    case QUERY_NODE_COLUMN_OPTIONS:
      return jsonToColumnOptions(pJson, pObj);
    case QUERY_NODE_INDEX_OPTIONS:
      return jsonToIndexOptions(pJson, pObj);
    case QUERY_NODE_EXPLAIN_OPTIONS:
      return jsonToExplainOptions(pJson, pObj);
    case QUERY_NODE_STREAM_TRIGGER_OPTIONS:
      return jsonToStreamOptions(pJson, pObj);
    case QUERY_NODE_STREAM_WINDOW_PLAN:
      return jsonToStreamWindowPlanNode(pJson, pObj);
    case QUERY_NODE_STREAM_WINDOW_LAYER:
      return jsonToStreamWindowLayerNode(pJson, pObj);
    case QUERY_NODE_LEFT_VALUE:
      return TSDB_CODE_SUCCESS;  // SLeftValueNode has no fields to deserialize.
    case QUERY_NODE_TAG_REF_COLUMN:
      return jsonToTagRefColumn(pJson, pObj);
    case QUERY_NODE_COLUMN_REF:
      return jsonToColumnReference(pJson, pObj);
    case QUERY_NODE_WHEN_THEN:
      return jsonToWhenThenNode(pJson, pObj);
    case QUERY_NODE_CASE_WHEN:
      return jsonToCaseWhenNode(pJson, pObj);
    case QUERY_NODE_EVENT_WINDOW:
      return jsonToEventWindowNode(pJson, pObj);
    case QUERY_NODE_EVENT_START_LEAF:
      return jsonToEventStartLeafNode(pJson, pObj);
    case QUERY_NODE_WINDOW_OFFSET:
      return jsonToWindowOffsetNode(pJson, pObj);
    case QUERY_NODE_SQL_WINDOW_SPEC:
      return jsonToSqlWindowSpecNode(pJson, pObj);
    case QUERY_NODE_SQL_WINDOW_FRAME:
      return jsonToSqlWindowFrameNode(pJson, pObj);
    case QUERY_NODE_SQL_NAMED_WINDOW:
      return jsonToSqlNamedWindowNode(pJson, pObj);
    case QUERY_NODE_COUNT_WINDOW:
      return jsonToCountWindowNode(pJson, pObj);
    case QUERY_NODE_ANOMALY_WINDOW:
      return jsonToAnomalyWindowNode(pJson, pObj);
    case QUERY_NODE_STREAM_NOTIFY_OPTIONS:
      return jsonToStreamNotifyOptions(pJson, pObj);
    case QUERY_NODE_REMOTE_VALUE:
      return jsonToRemoteValue(pJson, pObj);
    case QUERY_NODE_REMOTE_VALUE_LIST:
      return jsonToRemoteValueList(pJson, pObj);
    case QUERY_NODE_REMOTE_ROW:
      return jsonToRemoteRow(pJson, pObj);
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      return jsonToRemoteZeroRows(pJson, pObj);
    case QUERY_NODE_REMOTE_TABLE:
      return jsonToRemoteTable(pJson, pObj);
    case QUERY_NODE_UPDATE_TAG_VALUE:
      return jsonToUpdateTagValueNode(pJson, pObj);
    case QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE:
      return jsonToAlterTableUpdateTagValClause(pJson, pObj);
    case QUERY_NODE_TRUE_FOR:
      return jsonToTrueForNode(pJson, pObj);
    case QUERY_NODE_SET_OPERATOR:
      return jsonToSetOperator(pJson, pObj);
    case QUERY_NODE_TIME_RANGE:
      return jsonToTimeRangeNode(pJson, pObj);
    case QUERY_NODE_SELECT_STMT:
      return jsonToSelectStmt(pJson, pObj);
    case QUERY_NODE_VNODE_MODIFY_STMT:
      return jsonToVnodeModifyStmt(pJson, pObj);
    case QUERY_NODE_CREATE_DATABASE_STMT:
      return jsonToCreateDatabaseStmt(pJson, pObj);
    case QUERY_NODE_ALTER_DATABASE_STMT:
      return jsonToAlterDatabaseStmt(pJson, pObj);
    case QUERY_NODE_TRIM_DATABASE_STMT:
      return jsonToTrimDatabaseStmt(pJson, pObj);
    case QUERY_NODE_SSMIGRATE_DATABASE_STMT:
      return jsonToSsMigrateDatabaseStmt(pJson, pObj);
    case QUERY_NODE_CREATE_TABLE_STMT:
      return jsonToCreateTableStmt(pJson, pObj);
    case QUERY_NODE_CREATE_SUBTABLE_CLAUSE:
      return jsonToCreateSubTableClause(pJson, pObj);
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
      return jsonToCreateVTableStmt(pJson, pObj);
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
      return jsonToCreateVSubTableStmt(pJson, pObj);
    case QUERY_NODE_REFERENCE_DECL:
      return jsonToReferenceDecl(pJson, pObj);
    case QUERY_NODE_SERIES_DECL:
    case QUERY_NODE_SERIES_TAG_ASSIGN:
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
      return jsonToCreateMultiTablesStmt(pJson, pObj);
    case QUERY_NODE_DROP_TABLE_CLAUSE:
      return jsonToDropTableClause(pJson, pObj);
    case QUERY_NODE_DROP_TABLE_STMT:
      return jsonToDropTableStmt(pJson, pObj);
    case QUERY_NODE_DROP_SUPER_TABLE_STMT:
      return jsonToDropStableStmt(pJson, pObj);
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      return jsonToDropVtableStmt(pJson, pObj);
    case QUERY_NODE_ALTER_TABLE_STMT:
      return jsonToAlterTableStmt(pJson, pObj);
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
      return jsonToAlterStableStmt(pJson, pObj);
    case QUERY_NODE_CREATE_USER_STMT:
      return jsonToCreateUserStmt(pJson, pObj);
    case QUERY_NODE_CREATE_ENCRYPT_ALGORITHMS_STMT:
      return jsonToCreateEncryptAlgrStmt(pJson, pObj);
    case QUERY_NODE_DROP_ENCRYPT_ALGR_STMT:
      return jsonToDropEncryptAlgrStmt(pJson, pObj);
    case QUERY_NODE_ALTER_USER_STMT:
      return jsonToAlterUserStmt(pJson, pObj);
    case QUERY_NODE_DROP_USER_STMT:
      return jsonToDropUserStmt(pJson, pObj);
    case QUERY_NODE_CREATE_ROLE_STMT:
      return jsonToCreateRoleStmt(pJson, pObj);
    case QUERY_NODE_DROP_ROLE_STMT:
      return jsonToDropRoleStmt(pJson, pObj);
    case QUERY_NODE_ALTER_ROLE_STMT:
      return jsonToAlterRoleStmt(pJson, pObj);
    case QUERY_NODE_USE_DATABASE_STMT:
      return jsonToUseDatabaseStmt(pJson, pObj);
    case QUERY_NODE_CREATE_DNODE_STMT:
      return jsonToCreateDnodeStmt(pJson, pObj);
    case QUERY_NODE_DROP_DNODE_STMT:
      return jsonToDropDnodeStmt(pJson, pObj);
    case QUERY_NODE_ALTER_DNODE_STMT:
      return jsonToAlterDnodeStmt(pJson, pObj);
    case QUERY_NODE_ALTER_DNODES_RELOAD_TLS_STMT:
      return jsonToAlterDnodeStmt(pJson, pObj);
    case QUERY_NODE_ALTER_ENCRYPT_KEY_STMT:
      return jsonToAlterEncryptKeyStmt(pJson, pObj);
    case QUERY_NODE_ALTER_KEY_EXPIRATION_STMT:
      return jsonToAlterKeyExpirationStmt(pJson, pObj);
    case QUERY_NODE_CREATE_INDEX_STMT:
      return jsonToCreateIndexStmt(pJson, pObj);
    case QUERY_NODE_DROP_INDEX_STMT:
      return jsonToDropIndexStmt(pJson, pObj);
    case QUERY_NODE_CREATE_QNODE_STMT:
      return jsonToCreateQnodeStmt(pJson, pObj);
    case QUERY_NODE_DROP_QNODE_STMT:
      return jsonToDropQnodeStmt(pJson, pObj);
    case QUERY_NODE_CREATE_SNODE_STMT:
      return jsonToCreateSnodeStmt(pJson, pObj);
    case QUERY_NODE_DROP_SNODE_STMT:
      return jsonToDropSnodeStmt(pJson, pObj);
    case QUERY_NODE_CREATE_MNODE_STMT:
      return jsonToCreateMnodeStmt(pJson, pObj);
    case QUERY_NODE_DROP_MNODE_STMT:
      return jsonToDropMnodeStmt(pJson, pObj);
    case QUERY_NODE_CREATE_TOPIC_STMT:
      return jsonToCreateTopicStmt(pJson, pObj);
    case QUERY_NODE_DROP_TOPIC_STMT:
      return jsonToDropTopicStmt(pJson, pObj);
    case QUERY_NODE_SEEK_TOPIC_STMT:
      return jsonToSeekTopicStmt(pJson, pObj);
    case QUERY_NODE_DROP_CGROUP_STMT:
      return jsonToDropConsumerGroupStmt(pJson, pObj);
    case QUERY_NODE_ALTER_LOCAL_STMT:
      return jsonToAlterLocalStmt(pJson, pObj);
    case QUERY_NODE_SET_TIMEZONE_STMT:
    case QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT:
      return TSDB_CODE_SUCCESS;  // local-only statement, intentionally not deserialized from network.
    case QUERY_NODE_EXPLAIN_STMT:
      return jsonToExplainStmt(pJson, pObj);
    case QUERY_NODE_DESCRIBE_STMT:
      return jsonToDescribeStmt(pJson, pObj);
    case QUERY_NODE_COMPACT_DATABASE_STMT:
      return jsonToCompactDatabaseStmt(pJson, pObj);
    case QUERY_NODE_ROLLUP_DATABASE_STMT:
      return jsonToRollupDatabaseStmt(pJson, pObj);
    case QUERY_NODE_SCAN_DATABASE_STMT:
      return jsonToScanDatabaseStmt(pJson, pObj);
    case QUERY_NODE_COMPACT_VGROUPS_STMT:
      return jsonToCompactVgroupsStmt(pJson, pObj);
    case QUERY_NODE_ROLLUP_VGROUPS_STMT:
      return jsonToRollupVgroupsStmt(pJson, pObj);
    case QUERY_NODE_SCAN_VGROUPS_STMT:
      return jsonToScanVgroupsStmt(pJson, pObj);
    case QUERY_NODE_DESCRIBE_STREAM_STMT: {
      SDescribeStreamStmt* pStmt = pObj;
      int32_t              code = jsonToNodeObject(pJson, "Create", &pStmt->pCreate);
      return code ? code : jsonToNodeList(pJson, "ResultCols", &pStmt->pResultCols);
    }
    case QUERY_NODE_CREATE_STREAM_STMT:
      return jsonToCreateStreamStmt(pJson, pObj);
    case QUERY_NODE_DROP_STREAM_STMT:
      return jsonToDropStreamStmt(pJson, pObj);
    case QUERY_NODE_CREATE_FUNCTION_STMT:
      return jsonToCreateFunctionStmt(pJson, pObj);
    case QUERY_NODE_DROP_FUNCTION_STMT:
      return jsonToDropFunctionStmt(pJson, pObj);
    case QUERY_NODE_BALANCE_VGROUP_STMT:
      return TSDB_CODE_SUCCESS;  // SBalanceVgroupStmt has no fields to deserialize.
    case QUERY_NODE_ASSIGN_LEADER_STMT:
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_BALANCE_VGROUP_LEADER_STMT:
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_BALANCE_VGROUP_LEADER_DATABASE_STMT:
      return TSDB_CODE_SUCCESS;  // SBalanceVgroupLeaderStmt has no fields to deserialize.
    case QUERY_NODE_SET_VGROUP_KEEP_VERSION_STMT:
      return TSDB_CODE_SUCCESS;  // SSetVgroupKeepVersionStmt has simple fields, no need to deserialize.
    case QUERY_NODE_TRIM_DATABASE_WAL_STMT:
      return TSDB_CODE_SUCCESS;  // STrimDbWalStmt has simple fields, no need to deserialize.
    case QUERY_NODE_CREATE_TSMA_STMT:
      return jsonToCreateTSMAStmt(pJson, pObj);
    case QUERY_NODE_DROP_TSMA_STMT:
      return jsonToDropTSMAStmt(pJson, pObj);
    case QUERY_NODE_MERGE_VGROUP_STMT:
      return jsonToMergeVgroupStmt(pJson, pObj);
    case QUERY_NODE_REDISTRIBUTE_VGROUP_STMT:
      return jsonToRedistributeVgroupStmt(pJson, pObj);
    case QUERY_NODE_SPLIT_VGROUP_STMT:
      return jsonToSplitVgroupStmt(pJson, pObj);
    case QUERY_NODE_GRANT_STMT:
      return jsonToGrantStmt(pJson, pObj);
    case QUERY_NODE_REVOKE_STMT:
      return jsonToRevokeStmt(pJson, pObj);
    case QUERY_NODE_ALTER_CLUSTER_STMT:
      return jsonToAlterClusterStmt(pJson, pObj);
    case QUERY_NODE_SHOW_DNODES_STMT:
      return jsonToShowDnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_MNODES_STMT:
      return jsonToShowMnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_QNODES_STMT:
      return jsonToShowQnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ANODES_STMT:
      return jsonToShowAnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ANODES_FULL_STMT:
      return jsonToShowAnodesFullStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ARBGROUPS_STMT:
      return jsonToShowArbGroupsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CLUSTER_STMT:
      return jsonToShowClusterStmt(pJson, pObj);
    case QUERY_NODE_SHOW_SECURITY_POLICIES_STMT:
      return jsonToShowStmt(pJson, pObj);
    case QUERY_NODE_SHOW_DATABASES_STMT:
      return jsonToShowDatabasesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_FUNCTIONS_STMT:
      return jsonToShowFunctionsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_INDEXES_STMT:
      return jsonToShowIndexesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_STABLES_STMT:
      return jsonToShowStablesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_STREAMS_STMT:
      return jsonToShowStreamsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_TABLES_STMT:
    case QUERY_NODE_SHOW_VTABLES_STMT:
      return jsonToShowTablesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_TAGS_STMT:
      return jsonToShowTagsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_USERS_STMT:
    case QUERY_NODE_SHOW_USERS_FULL_STMT:
      return jsonToShowUsersStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ROLES_STMT:
      return jsonToShowRolesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_VGROUPS_STMT:
      return jsonToShowVgroupsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CONSUMERS_STMT:
      return jsonToShowConsumersStmt(pJson, pObj);
    case QUERY_NODE_SHOW_VARIABLES_STMT:
      return jsonToShowVariablesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_GRANTS_FULL_STMT:
      return jsonToShowGrantsFullStmt(pJson, pObj);
    case QUERY_NODE_SHOW_GRANTS_LOGS_STMT:
      return jsonToShowGrantsLogsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CLUSTER_MACHINES_STMT:
      return jsonToShowClusterMachinesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ENCRYPTIONS_STMT:
      return jsonToShowEncryptionsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ENCRYPT_ALGORITHMS_STMT:
      return jsonToShowStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ENCRYPT_STATUS_STMT:
      return jsonToShowStmt(pJson, pObj);
    case QUERY_NODE_SHOW_DNODE_VARIABLES_STMT:
      return jsonToShowDnodeVariablesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_TRANSACTIONS_STMT:
      return jsonToShowTransactionsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_TRANSACTION_LOGS_STMT:
      return jsonToShowTransactionLogsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_TRANSACTION_ORPHANS_STMT:
      return jsonToShowTransactionOrphansStmt(pJson, pObj);
    case QUERY_NODE_SHOW_SUBSCRIPTIONS_STMT:
      return jsonToShowSubscriptionsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_VNODES_STMT:
      return jsonToShowVnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_USER_PRIVILEGES_STMT:
      return jsonToShowUserPrivilegesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ROLE_PRIVILEGES_STMT:
      return jsonToShowRolePrivilegesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_ROLE_COL_PRIVILEGES_STMT:
      return jsonToShowRolePrivilegesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CREATE_DATABASE_STMT:
      return jsonToShowCreateDatabaseStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CREATE_TABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_VTABLE_STMT:
      return jsonToShowCreateTableStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CREATE_STABLE_STMT:
      return jsonToShowCreateStableStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CREATE_VIEW_STMT:
      return jsonToShowCreateViewStmt(pJson, pObj);
    case QUERY_NODE_SHOW_CREATE_STREAM_STMT:
      return jsonToShowCreateStreamStmt(pJson, pObj);
    case QUERY_NODE_SHOW_TABLE_DISTRIBUTED_STMT:
      return jsonToShowTableDistributedStmt(pJson, pObj);
    case QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT:
      return jsonToShowValidateVirtualTableStmt(pJson, pObj);
    case QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT:
      return jsonToShowLocalVariablesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_TABLE_TAGS_STMT:
      return jsonToShowTableTagsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_USAGE_STMT:
      return jsonToShowUsageStmt(pJson, pObj);
    case QUERY_NODE_SHOW_MOUNTS_STMT:
      return jsonToShowMountsStmt(pJson, pObj);
    case QUERY_NODE_SHOW_RSMAS_STMT:
      return jsonToShowRsmasStmt(pJson, pObj);
    case QUERY_NODE_SHOW_RETENTIONS_STMT:
      return jsonToShowRsmasStmt(pJson, pObj);
    case QUERY_NODE_SHOW_INSTANCES_STMT:
      return jsonToShowRsmasStmt(pJson, pObj);
    case QUERY_NODE_SHOW_RETENTION_DETAILS_STMT:
      return jsonToShowRsmasStmt(pJson, pObj);
    case QUERY_NODE_DELETE_STMT:
      return jsonToDeleteStmt(pJson, pObj);
    case QUERY_NODE_INSERT_STMT:
      return jsonToInsertStmt(pJson, pObj);
    case QUERY_NODE_RESTORE_DNODE_STMT:
      return jsonToRestoreDnodeStmt(pJson, pObj);
    case QUERY_NODE_RESTORE_QNODE_STMT:
      return jsonToRestoreQnodeStmt(pJson, pObj);
    case QUERY_NODE_RESTORE_MNODE_STMT:
      return jsonToRestoreMnodeStmt(pJson, pObj);
    case QUERY_NODE_RESTORE_VNODE_STMT:
      return jsonToRestoreVnodeStmt(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      return jsonToLogicScanNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      return jsonToLogicJoinNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN:
      return jsonToLogicVirtualTableScanNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE:
      return jsonToLogicTagRefSourceNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_AGG:
      return jsonToLogicAggNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      return jsonToLogicProjectNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY:
      return jsonToLogicVnodeModifyNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_EXCHANGE:
      return jsonToLogicExchangeNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_MERGE:
      return jsonToLogicMergeNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      return jsonToLogicWindowNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC:
      return jsonToLogicWindowFuncNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_FILL:
      return jsonToLogicFillNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_SORT:
      return jsonToLogicSortNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      return jsonToLogicPartitionNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      return jsonToLogicIndefRowsFuncNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
      return jsonToLogicInterpFuncNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC:
      return jsonToLogicImputationFuncNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC:
      return jsonToLogicForecastFuncNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE:
      return jsonToLogicRowsetSourceNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_GROUP_CACHE:
      return jsonToLogicGroupCacheNode(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL:
      return jsonToLogicDynQueryCtrlNode(pJson, pObj);
    case QUERY_NODE_LOGIC_SUBPLAN:
      return jsonToLogicSubplan(pJson, pObj);
    case QUERY_NODE_LOGIC_PLAN:
      return jsonToLogicPlan(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      return jsonToPhysiTagScanNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      return jsonToPhysiScanNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
      return jsonToPhysiLastRowScanNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      return jsonToPhysiTableScanNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      return jsonToPhysiVirtualTableScanNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      return jsonToPhysiTagRefSourceNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      return jsonToFederatedScanPhysiNode(pJson, pObj);
    case QUERY_NODE_EXTERNAL_TABLE:
      return jsonToExtTableNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      return jsonToPhysiSysTableScanNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      return jsonToPhysiProjectNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      return jsonToPhysiMergeJoinNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
      return jsonToPhysiHashJoinNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
      return jsonToPhysiHashJoinNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      return jsonToPhysiAggNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      return jsonToPhysiExchangeNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      return jsonToPhysiMergeNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      return jsonToPhysiSortNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
      return jsonToPhysiWindowFuncNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER:
      return jsonToPhysiDistinctFilterNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      return jsonToPhysiIntervalNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      return jsonToPhysiExternalNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      return jsonToPhysiFillNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      return jsonToPhysiSessionWindowNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      return jsonToPhysiStateWindowNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
      return jsonToPhysiEventWindowNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
      return jsonToPhysiCountWindowNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
      return jsonToPhysiAnomalyWindowNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      return jsonToPhysiPartitionNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
      return jsonToPhysiIndefRowsFuncNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      return jsonToPhysiInterpFuncNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
      return jsonToPhysiForecastFuncNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
      return jsonToPhysiRowsetSourceNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      return jsonToPhysiDispatchNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
      return jsonToPhysiSharderNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
      return jsonToPhysiQueryInsertNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
      return jsonToPhysiDeleteNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      return jsonToPhysiGroupCacheNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      return jsonToPhysiDynQueryCtrlNode(pJson, pObj);
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      return jsonToSubplan(pJson, pObj);
    case QUERY_NODE_PHYSICAL_PLAN:
      return jsonToPlan(pJson, pObj);
    case QUERY_NODE_SHOW_XNODES_STMT:
      return jsonToShowXnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_XNODE_TASKS_STMT:
      return jsonToShowXnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_XNODE_AGENTS_STMT:
      return jsonToShowXnodesStmt(pJson, pObj);
    case QUERY_NODE_SHOW_XNODE_JOBS_STMT:
      return jsonToShowXnodesStmt(pJson, pObj);
    case QUERY_NODE_CREATE_XNODE_JOB_STMT:
      return jsonToCreateXnodeJobStmt(pJson, pObj);
    case QUERY_NODE_DROP_XNODE_JOB_STMT:
      return jsonToDropXnodeJobStmt(pJson, pObj);
    default:
      break;
  }
  nodesWarn("jsonToSpecificNode unknown node = %s", nodesNodeName(nodeType(pObj)));
  return TSDB_CODE_SUCCESS;
}

static const char* jkNodeType = "NodeType";
static const char* jkNodeName = "Name";
static const char* jkBinaryLiteralValueNode = "BinaryLiteralValue";

static int32_t jsonToNodeType(const SJson* pJson, int32_t* pType) {
  int32_t code = tjsonGetIntValue(pJson, jkNodeType, pType);
  if (TSDB_CODE_SUCCESS != code) return code;

  // d4151e9da94 inserted three syntax nodes before COUNT_WINDOW. Persisted
  // pre-3.4.2 plans retain the old IDs; require their names and payloads too.
  static const struct {
    int32_t   oldType;
    ENodeType type;
  } legacyTypes[] = {
      {35, QUERY_NODE_COUNT_WINDOW},
      {36, QUERY_NODE_COLUMN_OPTIONS},
      {37, QUERY_NODE_TSMA_OPTIONS},
      {38, QUERY_NODE_ANOMALY_WINDOW},
      {39, QUERY_NODE_RANGE_AROUND},
      {40, QUERY_NODE_STREAM_NOTIFY_OPTIONS},
      {41, QUERY_NODE_VIRTUAL_TABLE},
      {42, QUERY_NODE_SLIDING_WINDOW},
      {43, QUERY_NODE_PERIOD_WINDOW},
      {44, QUERY_NODE_STREAM_TRIGGER},
      {45, QUERY_NODE_STREAM},
      {46, QUERY_NODE_STREAM_TAG_DEF},
      {47, QUERY_NODE_EXTERNAL_WINDOW},
      {48, QUERY_NODE_STREAM_TRIGGER_OPTIONS},
      {49, QUERY_NODE_PLACE_HOLDER_TABLE},
      {50, QUERY_NODE_TIME_RANGE},
      {51, QUERY_NODE_STREAM_OUT_TABLE},
      {52, QUERY_NODE_STREAM_CALC_RANGE},
      {53, QUERY_NODE_COUNT_WINDOW_ARGS},
      {54, QUERY_NODE_BNODE_OPTIONS},
      {55, QUERY_NODE_DATE_TIME_RANGE},
      {56, QUERY_NODE_IP_RANGE},
      {57, QUERY_NODE_USER_OPTIONS},
      {58, QUERY_NODE_REMOTE_VALUE},
      {59, QUERY_NODE_TOKEN_OPTIONS},
      {60, QUERY_NODE_TRUE_FOR},
      {61, QUERY_NODE_REMOTE_VALUE_LIST},
      {62, QUERY_NODE_SURROUND},
      {63, QUERY_NODE_REMOTE_ROW},
      {64, QUERY_NODE_REMOTE_ZERO_ROWS},
      {65, QUERY_NODE_UPDATE_TAG_VALUE},
      {66, QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE},
      {67, QUERY_NODE_REMOTE_TABLE},
      {68, QUERY_NODE_FILE_TABLE},
      {69, QUERY_NODE_TEXT_TABLE},
      {70, QUERY_NODE_TAG_REF_COLUMN},
  };
  // Historical IDs are contiguous; check bounds before using the ID as an offset.
  if (*pType < legacyTypes[0].oldType || *pType > legacyTypes[ARRAY_SIZE(legacyTypes) - 1].oldType) {
    return TSDB_CODE_SUCCESS;
  }
  const int32_t i = *pType - legacyTypes[0].oldType;
  const char*   pName = tjsonGetStringPointer(pJson, jkNodeName);
  if (NULL == pName || 0 == strcmp(pName, nodesNodeName(*pType))) return TSDB_CODE_SUCCESS;
  if (0 != strcmp(pName, nodesNodeName(legacyTypes[i].type)) || !cJSON_IsObject(tjsonGetObjectItem(pJson, pName))) {
    return TSDB_CODE_INVALID_JSON_FORMAT;
  }
  *pType = legacyTypes[i].type;
  return TSDB_CODE_SUCCESS;
}

static int32_t nodeToJson(const void* pObj, SJson* pJson) {
  const SNode* pNode = (const SNode*)pObj;
  if (pNode->type == QUERY_NODE_VALUE &&
      (nodesIsBinaryLiteralDatum((const SValueNode*)pNode) ||
       nodesIsBinaryLiteralDecimal((const SValueNode*)pNode))) {
    int32_t code = tjsonAddIntegerToObject(pJson, jkNodeType, QUERY_NODE_BINARY_LITERAL_VALUE_WIRE);
    if (code == TSDB_CODE_SUCCESS) code = tjsonAddStringToObject(pJson, jkNodeName, jkBinaryLiteralValueNode);
    if (code == TSDB_CODE_SUCCESS) code = tjsonAddObject(pJson, jkBinaryLiteralValueNode, valueNodeToJson, pNode);
    return code;
  }

  int32_t code = tjsonAddIntegerToObject(pJson, jkNodeType, pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddStringToObject(pJson, jkNodeName, nodesNodeName(pNode->type));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tjsonAddObject(pJson, nodesNodeName(pNode->type), specificNodeToJson, pNode);
    if (TSDB_CODE_SUCCESS != code) {
      nodesError("%s ToJson error", nodesNodeName(pNode->type));
    }
  }

  return code;
}

static int32_t jsonToNode(const SJson* pJson, void* pObj) {
  SNode* pNode = (SNode*)pObj;

  if (pNode->type >= QUERY_NODE_OUTER_REF && pNode->type <= QUERY_NODE_CORRELATION_TIME_RANGE_INIT) {
    int32_t code = correlationJsonObject(pJson);
    if (TSDB_CODE_SUCCESS != code) return code;
    int64_t type = 0;
    code = correlationJsonInteger(pJson, jkNodeType, QUERY_NODE_OUTER_REF, QUERY_NODE_CORRELATION_TIME_RANGE_INIT,
                                  &type);
    if (TSDB_CODE_SUCCESS != code || type != pNode->type) return TSDB_CODE_INVALID_JSON_FORMAT;
    return jsonToCorrelationNode(tjsonGetObjectItem(pJson, nodesNodeName(pNode->type)), pNode);
  }

  // makeNodeByJson has already resolved the wire ID and allocated this type.
  int32_t code = tjsonToObject(pJson, nodesNodeName(pNode->type), jsonToSpecificNode, pNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("%s toNode error", nodesNodeName(pNode->type));
  }

  return code;
}

static int32_t makeNodeByJson(const SJson* pJson, SNode** pNode) {
  int32_t val = 0;
  int32_t code = jsonToNodeType(pJson, &val);
  if (code == TSDB_CODE_SUCCESS && val == QUERY_NODE_BINARY_LITERAL_VALUE_WIRE) {
    const char* name = tjsonGetStringPointer(pJson, jkNodeName);
    const SJson* value = tjsonGetObjectItem(pJson, jkBinaryLiteralValueNode);
    if (name == NULL || strcmp(name, jkBinaryLiteralValueNode) != 0 || !cJSON_IsObject(value)) {
      return TSDB_CODE_INVALID_JSON_FORMAT;
    }
    code = nodesMakeNode(QUERY_NODE_VALUE, pNode);
    if (code == TSDB_CODE_SUCCESS) {
      code = jsonToValueNodeImpl(value, *pNode, true);
      if (code != TSDB_CODE_SUCCESS) {
        nodesDestroyNode(*pNode);
        *pNode = NULL;
      }
    }
    return code;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMakeNode(val, pNode);
    if (NULL == *pNode) {
      return code;
    }
    code = jsonToNode(pJson, *pNode);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode(*pNode);
      *pNode = NULL;
    }
  }

  return code;
}

static int32_t jsonToNodeObject(const SJson* pJson, const char* pName, SNode** pNode) {
  SJson* pJsonNode = tjsonGetObjectItem(pJson, pName);
  if (NULL == pJsonNode) {
    return TSDB_CODE_SUCCESS;
  }
  return makeNodeByJson(pJsonNode, pNode);
}

int32_t nodesNodeToString(const SNode* pNode, bool format, char** pStr, int32_t* pLen) {
  if (NULL == pNode || NULL == pStr) {
    terrno = TSDB_CODE_FAILED;
    return TSDB_CODE_FAILED;
  }

  SJson* pJson = tjsonCreateObject();
  if (NULL == pJson) {
    return terrno;
  }

  int32_t code = nodeToJson(pNode, pJson);
  if (TSDB_CODE_SUCCESS != code) {
    terrno = code;
    tjsonDelete(pJson);
    return code;
  }

  *pStr = format ? tjsonToString(pJson) : tjsonToUnformattedString(pJson);
  tjsonDelete(pJson);

  if (NULL != pLen) {
    *pLen = strlen(*pStr) + 1;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t nodesStringToNode(const char* pStr, SNode** pNode) {
  if (NULL == pStr || NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  SJson* pJson = tjsonParse(pStr);
  if (NULL == pJson) {
    return TSDB_CODE_FAILED;
  }
  int32_t code = makeNodeByJson(pJson, pNode);
  tjsonDelete(pJson);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(*pNode);
    *pNode = NULL;
    terrno = code;
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t nodesListToString(const SNodeList* pList, bool format, char** pStr, int32_t* pLen) {
  if (NULL == pList || NULL == pStr || NULL == pLen) {
    terrno = TSDB_CODE_FAILED;
    return TSDB_CODE_FAILED;
  }

  if (0 == LIST_LENGTH(pList)) {
    return TSDB_CODE_SUCCESS;
  }

  SJson* pJson = tjsonCreateArray();
  if (NULL == pJson) {
    return terrno;
  }

  SNode* pNode;
  FOREACH(pNode, pList) {
    int32_t code = tjsonAddItem(pJson, nodeToJson, pNode);
    if (TSDB_CODE_SUCCESS != code) {
      terrno = code;
      tjsonDelete(pJson);
      return code;
    }
  }

  *pStr = format ? tjsonToString(pJson) : tjsonToUnformattedString(pJson);
  tjsonDelete(pJson);

  *pLen = strlen(*pStr) + 1;
  return TSDB_CODE_SUCCESS;
}

/*
 * Deserialize a JSON string into a SNodeList.
 *
 * Accepts two formats for backward compatibility:
 *   - JSON array  : the current format, decoded via jsonToNodeListImpl.
 *   - JSON object : the V1 legacy format that stored a single node
 *                   directly; decoded as one-element list.
 */
int32_t nodesStringToList(const char* pStr, SNodeList** pList) {
  if (NULL == pStr || NULL == pList) {
    return TSDB_CODE_SUCCESS;
  }
  SJson* pJson = tjsonParse(pStr);
  if (NULL == pJson) {
    return TSDB_CODE_FAILED;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  if (tjsonIsArray(pJson)) {
    code = jsonToNodeListImpl(pJson, pList);
  } else {
    /* V1 compat: old format stores single node JSON */
    SNode *pNode = NULL;
    code = makeNodeByJson(pJson, &pNode);
    if (TSDB_CODE_SUCCESS == code && pNode != NULL) {
      code = nodesListMakeStrictAppend(pList, pNode);
    }
  }
  tjsonDelete(pJson);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(*pList);
    *pList = NULL;
    terrno = code;
    return code;
  }
  return TSDB_CODE_SUCCESS;
}
