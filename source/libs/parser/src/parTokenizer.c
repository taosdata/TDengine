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

#include "os.h"
#include "parToken.h"
#include "taosdef.h"
#include "thash.h"
#include "tlockfree.h"
#include "ttokendef.h"

// All the keywords of the SQL language are stored in a hash table
typedef struct SKeyword {
  const char* name;  // The keyword name
  uint16_t    type;  // type
  uint8_t     len;   // length
} SKeyword;

// clang-format off
// keywords in sql string
static SKeyword keywordTable[] = {
    {"ACCOUNT",              TK_ACCOUNT},
    {"ACCOUNTS",             TK_ACCOUNTS},
    {"ADD",                  TK_ADD},
    {"ADDDATE",              TK_ADDDATE},
    {"AES_DECRYPT",          TK_AES_DECRYPT},
    {"AES_ENCRYPT",          TK_AES_ENCRYPT},
    {"AGG",                  TK_AGG},
    {"AGGREGATE",            TK_AGGREGATE},
    {"ALL",                  TK_ALL},
    {"ALLOW_DROP",           TK_ALLOW_DROP},
    {"ALLOW_NONTRANSACTIONAL", TK_ALLOW_NONTRANSACTIONAL},
    {"ALTER",                TK_ALTER},
    {"ANALYZE",              TK_ANALYZE},
    {"AND",                  TK_AND},
    {"ANTI",                 TK_ANTI},
    {"ANODE",                TK_ANODE},
    {"ANODES",               TK_ANODES},
    {"ANOMALY_WINDOW",       TK_ANOMALY_WINDOW},
    {"ANY",                  TK_ANY},
    {"APPS",                 TK_APPS},
    {"AS",                   TK_AS},
    {"ASC",                  TK_ASC},
    {"ASOF",                 TK_ASOF},
    {"BACKUP",               TK_BACKUP},
    {"BACKUPS",              TK_BACKUPS},
    {"BALANCE",              TK_BALANCE},
    {"BASE",                 TK_BASE},
    {"BATCH_SCAN",           TK_BATCH_SCAN},
    {"BEGIN",                TK_BEGIN},
    {"BETWEEN",              TK_BETWEEN},
    {"BIGINT",               TK_BIGINT},
    {"BINARY",               TK_BINARY},
    {"BNODE",                TK_BNODE},
    {"BNODES",               TK_BNODES},
    {"BOOL",                 TK_BOOL},
    {"BOTH",                 TK_BOTH},
    {"BUFFER",               TK_BUFFER},
    {"BUFSIZE",              TK_BUFSIZE},
    {"BY",                   TK_BY},
    {"CACHE",                TK_CACHE},
    {"REBUILD",              TK_REBUILD},
    {"REBUILDS",             TK_REBUILDS},
    {"CACHEMODEL",           TK_CACHEMODEL},
    {"CACHESIZE",            TK_CACHESIZE},
    {"CALC_NOTIFY_ONLY",     TK_CALC_NOTIFY_ONLY},
    {"CACHESHARDBITS",       TK_CACHESHARDBITS},
    {"CASE",                 TK_CASE},
    {"CAST",                 TK_CAST},
    {"CHILD",                TK_CHILD},
    {"CLIENT_VERSION",       TK_CLIENT_VERSION},
    {"CLOSE",                TK_CLOSE},
    {"CLUSTER",              TK_CLUSTER},
    {"COALESCE",             TK_COALESCE},
    {"COLUMN",               TK_COLUMN},
    {"COMMENT",              TK_COMMENT},
    {"COMMIT",               TK_COMMIT},
    {"COMP",                 TK_COMP},
    {"COMPACT",              TK_COMPACT},
    {"COMPACTS",             TK_COMPACTS},
    {"COMPACT_INTERVAL",     TK_COMPACT_INTERVAL},
    {"COMPACT_TIME_OFFSET",  TK_COMPACT_TIME_OFFSET},
    {"COMPACT_TIME_RANGE",   TK_COMPACT_TIME_RANGE},
    {"CONNECTION",           TK_CONNECTION},
    {"CONNECTIONS",          TK_CONNECTIONS},
    {"CONNS",                TK_CONNS},
    {"CONSUMER",             TK_CONSUMER},
    {"CONSUMERS",            TK_CONSUMERS},
    {"CONTAINS",             TK_CONTAINS},
    {"COUNT",                TK_COUNT},
    {"COUNT_WINDOW",         TK_COUNT_WINDOW},
    {"CREATE",               TK_CREATE},
    {"CREATEDB",             TK_CREATEDB},
    {"CROSS",                TK_CROSS},
    {"CURRENT",              TK_CURRENT},
    {"CURRENT_DATE",         TK_CURRENT_DATE},
    {"CURRENT_TIME",         TK_CURRENT_TIME},
    {"CURRENT_TIMESTAMP",    TK_CURRENT_TIMESTAMP},
    {"CURRENT_USER",         TK_CURRENT_USER},
    {"DATABASE",             TK_DATABASE},
    {"DATE_ADD",             TK_DATE_ADD},
    {"DATE_SUB",             TK_DATE_SUB},
    {"DATABASES",            TK_DATABASES},
    {"DBS",                  TK_DBS},
    {"DECIMAL",              TK_DECIMAL},
    {"DEFAULT",              TK_DEFAULT},
    {"DELETE",               TK_DELETE},
    {"DELETE_MARK",          TK_DELETE_MARK},
    {"DELETE_OUTPUT_TABLE",  TK_DELETE_OUTPUT_TABLE},
    {"DELETE_RECALC",        TK_DELETE_RECALC},
    {"DESC",                 TK_DESC},
    {"DESCRIBE",             TK_DESCRIBE},
    {"DISTINCT",             TK_DISTINCT},
    {"DISTRIBUTED",          TK_DISTRIBUTED},
    {"DNODE",                TK_DNODE},
    {"DNODES",               TK_DNODES},
    {"DOUBLE",               TK_DOUBLE},
    {"DROP",                 TK_DROP},
    {"DURATION",             TK_DURATION},
    {"ELSE",                 TK_ELSE},
    {"ENABLE",               TK_ENABLE},
    {"ENCRYPTIONS",          TK_ENCRYPTIONS},
    {"ENCRYPT_ALGORITHM",    TK_ENCRYPT_ALGORITHM},
    {"ENCRYPT_KEY",          TK_ENCRYPT_KEY},
    {"END",                  TK_END},
    {"EXISTS",               TK_EXISTS},
    {"EXPIRED_TIME",         TK_EXPIRED_TIME},
    {"EXPLAIN",              TK_EXPLAIN},
    {"EVENT_TYPE",           TK_EVENT_TYPE},
    {"EVENT_WINDOW",         TK_EVENT_WINDOW},
    {"EXTEND",               TK_EXTEND},
    {"EXTERNAL_WINDOW",      TK_EXTERNAL_WINDOW},
    {"EVERY",                TK_EVERY},
    {"FILE",                 TK_FILE},
    {"FILL",                 TK_FILL},
    {"FILL_HISTORY",         TK_FILL_HISTORY},
    {"FILL_HISTORY_FIRST",   TK_FILL_HISTORY_FIRST},
    {"FIRST",                TK_FIRST},
    {"FIRST_DAY_OF_WEEK",    TK_FIRST_DAY_OF_WEEK},
    {"FLOAT",                TK_FLOAT},
    {"FLUSH",                TK_FLUSH},
    {"FLUSH_ON_OUTER_CLOSE", TK_FLUSH_ON_OUTER_CLOSE},
    {"FOLLOWING",            TK_FOLLOWING},
    {"FROM",                 TK_FROM},
    {"FROM_BASE64",          TK_FROM_BASE64},
    {"FOR",                  TK_FOR},
    {"FORCE",                TK_FORCE},
    {"FORCE_OUTPUT",         TK_FORCE_OUTPUT},
    {"FULL",                 TK_FULL},
    {"FUNCTION",             TK_FUNCTION},
    {"FUNCTIONS",            TK_FUNCTIONS},
    {"GEOMETRY",             TK_GEOMETRY},
    {"GET_FORMAT",           TK_GET_FORMAT},
    {"GRANT",                TK_GRANT},
    {"GRANTS",               TK_GRANTS},
    {"FULL",                 TK_FULL},
    {"LOGS",                 TK_LOGS},
    {"MACHINES",             TK_MACHINES},
    {"GROUP",                TK_GROUP},
    {"HASH_JOIN",            TK_HASH_JOIN},
    {"PARA_CONTROL",         TK_PARA_CONTROL},
    {"MERGE_JOIN",           TK_MERGE_JOIN},
    {"JOIN_ALGO",            TK_JOIN_ALGO},
    {"HAVING",               TK_HAVING},
    {"HOST",                 TK_HOST},
    {"IF",                   TK_IF},
    {"IFNULL",               TK_IFNULL},
    {"IGNORE",               TK_IGNORE},
    {"IGNORE_DISORDER",      TK_IGNORE_DISORDER},
    {"IGNORE_NODATA_TRIGGER", TK_IGNORE_NODATA_TRIGGER},
    {"IMPORT",               TK_IMPORT},
    {"IN",                   TK_IN},
    {"INCREMENTAL",          TK_INCREMENTAL},
    {"INDEX",                TK_INDEX},
    {"INDEXES",              TK_INDEXES},
    {"INHERITS",             TK_INHERITS},
    {"INNER",                TK_INNER},
    {"INSERT",               TK_INSERT},
    {"INSTANCES",            TK_INSTANCES},
    {"INT",                  TK_INT},
    {"INTEGER",              TK_INTEGER},
    {"INTERVAL",             TK_INTERVAL},
    {"INTO",                 TK_INTO},
    {"IS",                   TK_IS},
    {"ISNOTNULL",            TK_ISNOTNULL},
    {"ISNULL",               TK_ISNULL},
    {"JLIMIT",               TK_JLIMIT},
    {"JOIN",                 TK_JOIN},
    {"JSON",                 TK_JSON},
    {"KEEP",                 TK_KEEP},
    {"KEY",                  TK_KEY},
    {"KILL",                 TK_KILL},
    {"LANGUAGE",             TK_LANGUAGE},
    {"LAST",                 TK_LAST},
    {"LAST_ROW",             TK_LAST_ROW},
    {"LEADER",               TK_LEADER},
    {"LEADING",              TK_LEADING},
    {"LEFT",                 TK_LEFT},
    {"LICENCES",             TK_LICENCES},
    {"LIKE",                 TK_LIKE},
    {"LIMIT",                TK_LIMIT},
    {"LINEAR",               TK_LINEAR},
    {"LOCAL",                TK_LOCAL},
    {"LOCALTIME",            TK_LOCALTIME},
    {"LOCALTIMESTAMP",       TK_LOCALTIMESTAMP},
    {"LOCK",                 TK_LOCK},
    {"LOW_LATENCY_CALC",     TK_LOW_LATENCY_CALC},
    {"MASK",                 TK_MASK},
    {"MATCH",                TK_MATCH},
    {"MAXROWS",              TK_MAXROWS},
    {"MAX_DELAY",            TK_MAX_DELAY},
    {"BWLIMIT",              TK_BWLIMIT},
    {"MERGE",                TK_MERGE},
    {"META",                 TK_META},
    {"MD5",                  TK_MD5},
    {"ONLY",                 TK_ONLY},
    {"MINROWS",              TK_MINROWS},
    {"MINUS",                TK_MINUS},
    {"MNODE",                TK_MNODE},
    {"MNODES",               TK_MNODES},
    {"MOD",                  TK_MOD},
    {"MODIFY",               TK_MODIFY},
    {"MODULES",              TK_MODULES},
    {"MOUNT",                TK_MOUNT},
    {"MOUNTS",               TK_MOUNTS},
    {"NORMAL",               TK_NORMAL},
    {"NCHAR",                TK_NCHAR},
    {"NEXT",                 TK_NEXT},
    {"NEAR",                 TK_NEAR},
    {"NMATCH",               TK_NMATCH},
    {"NODE",                 TK_NODE},
    {"NODES",                TK_NODES},
    {"NONE",                 TK_NONE},
    {"NOT",                  TK_NOT},
    {"NOW",                  TK_NOW},
    {"NOTIFY_OPTIONS",       TK_NOTIFY_OPTIONS},
    {"NO_BATCH_SCAN",        TK_NO_BATCH_SCAN},
    {"NO_ZEROTH",            TK_NO_ZEROTH},
    {"NULL",                 TK_NULL},
    {"NULL_F",               TK_NULL_F},
    {"NULLIF",               TK_NULLIF},
    {"NULLS",                TK_NULLS},
    {"NVL",                  TK_NVL},
    {"NVL2",                 TK_NVL2},
    {"OFFSET",               TK_OFFSET},
    {"ON",                   TK_ON},
    {"OPEN",                 TK_OPEN},
    {"OR",                   TK_OR},
    {"ORDER",                TK_ORDER},
    {"ORPHANS",              TK_ORPHANS},
    {"OUTER",                TK_OUTER},
    {"OVER",                 TK_OVER},
    {"OUTPUTTYPE",           TK_OUTPUTTYPE},
    {"OUTPUT_SUBTABLE",      TK_OUTPUT_SUBTABLE},
    {"PAGES",                TK_PAGES},
    {"PAGESIZE",             TK_PAGESIZE},
    {"PARA_TABLES_SORT",     TK_PARA_TABLES_SORT},
    {"PARTITION",            TK_PARTITION},
    {"PARTITION_FIRST",      TK_PARTITION_FIRST},
    {"PASS",                 TK_PASS},
    {"PORT",                 TK_PORT},
    {"POSITION",             TK_POSITION},
    {"PPS",                  TK_PPS},
    {"PRIMARY",              TK_PRIMARY},
    {"PRE_FILTER",           TK_PRE_FILTER},
    {"PRECEDING",            TK_PRECEDING},
    {"COMPOSITE",            TK_COMPOSITE},
    {"PRECISION",            TK_PRECISION},
    {"PREV",                 TK_PREV},
    {"PRIVILEGE",            TK_PRIVILEGE},
    {"PRIVILEGES",           TK_PRIVILEGES},
    {"QNODE",                TK_QNODE},
    {"QNODES",               TK_QNODES},
    {"QTIME",                TK_QTIME},
    {"QUERIES",              TK_QUERIES},
    {"QUERY",                TK_QUERY},
    {"PI",                   TK_PI},
    {"RAND",                 TK_RAND},
    {"RANGE",                TK_RANGE},
    {"RATIO",                TK_RATIO},
    {"PERIOD",               TK_PERIOD},
    {"READ",                 TK_READ},
    {"RECURSIVE",            TK_RECURSIVE},
    {"REDISTRIBUTE",         TK_REDISTRIBUTE},
    {"REMOVE",               TK_REMOVE},
    {"RENAME",               TK_RENAME},
    {"RELOAD",               TK_RELOAD},
    {"RECALCULATE",          TK_RECALCULATE},
    {"REGEXP_REPLACE",       TK_REGEXP_REPLACE},
    {"REPLACE",              TK_REPLACE},
    {"REPLICAS",             TK_REPLICAS},
    {"REPLICA",              TK_REPLICA},
    {"RESET",                TK_RESET},
    {"RESTORE",              TK_RESTORE},
    {"RETENTION",            TK_RETENTION},
    {"RETENTIONS",           TK_RETENTIONS},
    {"REVOKE",               TK_REVOKE},
    {"RIGHT",                TK_RIGHT},
    {"ROLE",                 TK_ROLE},
    {"ROLES",                TK_ROLES},
    {"ROLLBACK",             TK_ROLLBACK},
    {"ROLLUP",               TK_ROLLUP},
    {"ROW",                  TK_ROW},
    {"ROWS",                 TK_ROWS},
    {"RSMA",                 TK_RSMA},
    {"RSMAS",                TK_RSMAS},
    {"SCALAR",               TK_SCALAR},
    {"SCHEMALESS",           TK_SCHEMALESS},
    {"SCORES",               TK_SCORES},
    {"SECURITY_LEVEL",       TK_SECURITY_LEVEL},
    {"SECURITY_POLICIES",    TK_SECURITY_POLICIES},
    {"SELECT",               TK_SELECT},
    {"SEEK",                 TK_SEEK},
    {"SEMI",                 TK_SEMI},
    {"SERVER_STATUS",        TK_SERVER_STATUS},
    {"SERVER_VERSION",       TK_SERVER_VERSION},
    {"SERIES",               TK_SERIES},
    {"SESSION",              TK_SESSION},
    {"SHA",                  TK_SHA},
    {"SHA1",                 TK_SHA1},
    {"SHA2",                 TK_SHA2},
    {"SET",                  TK_SET},
    {"SHOW",                 TK_SHOW},
    {"SINGLE_STABLE",        TK_SINGLE_STABLE},
    {"SKIP_TSMA",            TK_SKIP_TSMA},
    {"SLIDING",              TK_SLIDING},
    {"SLIMIT",               TK_SLIMIT},
    {"SMA",                  TK_SMA},
    {"SM4_DECRYPT",          TK_SM4_DECRYPT},
    {"SM4_ENCRYPT",          TK_SM4_ENCRYPT},
    {"SMALLDATA_SCAN_SORT",  TK_SMALLDATA_SCAN_SORT},
    {"SMALLDATA_TS_SORT",    TK_SMALLDATA_TS_SORT},
    {"SMALLINT",             TK_SMALLINT},
    {"SNODE",                TK_SNODE},
    {"SNODES",               TK_SNODES},
    {"SOME",                 TK_SOME},
    {"SORT_FOR_GROUP",       TK_SORT_FOR_GROUP},
    {"SOFFSET",              TK_SOFFSET},
    {"SPLIT",                TK_SPLIT},
    {"STABLE",               TK_STABLE},
    {"STABLES",              TK_STABLES},
    {"START",                TK_START},
    {"STATE",                TK_STATE},
    {"STATE_WINDOW",         TK_STATE_WINDOW},
    {"STOP",                 TK_STOP},
    {"STORAGE",              TK_STORAGE},
    {"STREAM",               TK_STREAM},
    {"STREAMS",              TK_STREAMS},
    {"STREAM_OPTIONS",       TK_STREAM_OPTIONS},
    {"STRICT",               TK_STRICT},
    {"SURROUND",             TK_SURROUND},
    {"STT_TRIGGER",          TK_STT_TRIGGER},
    {"SUBSCRIBE",            TK_SUBSCRIBE},
    {"SUBSCRIPTIONS",        TK_SUBSCRIPTIONS},
    {"SUBDATE",              TK_SUBDATE},
    {"SUBSTR",               TK_SUBSTR},
    {"SUBSTRING",            TK_SUBSTRING},
    {"SYSINFO",              TK_SYSINFO},
    {"SYSTEM",               TK_SYSTEM},
    {"TABLE",                TK_TABLE},
    {"TABLES",               TK_TABLES},
    {"TABLE_PREFIX",         TK_TABLE_PREFIX},
    {"TABLE_SUFFIX",         TK_TABLE_SUFFIX},
    {"TAG",                  TK_TAG},
    {"TAGS",                 TK_TAGS},
    {"TBNAME",               TK_TBNAME},
    {"TEXT",                 TK_TEXT},
    {"THEN",                 TK_THEN},
    {"TIMESTAMP",            TK_TIMESTAMP},
    {"TIMEZONE",             TK_TIMEZONE},
    {"TINYINT",              TK_TINYINT},
    {"TO",                   TK_TO},
    {"TO_BASE64",            TK_TO_BASE64},
    {"TODAY",                TK_TODAY},
    {"TOKEN",                TK_TOKEN},
    {"TOPIC",                TK_TOPIC},
    {"TOPICS",               TK_TOPICS},
    {"TOTPSEED",             TK_TOTPSEED},
    {"TOTP_SECRET",          TK_TOTP_SECRET},
    {"TRAILING",             TK_TRAILING},
    {"TRANSACTION",          TK_TRANSACTION},
    {"TRANSACTIONS",         TK_TRANSACTIONS},
    {"TRIM",                 TK_TRIM},
    {"TROWS",                TK_TROWS},
    {"TSDB_PAGESIZE",        TK_TSDB_PAGESIZE},
    {"TSERIES",              TK_TSERIES},
    {"TSMA",                 TK_TSMA},
    {"TSMAS",                TK_TSMAS},
    {"TTL",                  TK_TTL},
    {"UNION",                TK_UNION},
    {"UNBOUNDED",            TK_UNBOUNDED},
    {"UNDRAIN",              TK_UNDRAIN},
    {"UNKNOWN",              TK_UNKNOWN},
    {"UNLIMITED",            TK_UNLIMITED},
    {"UNLOCK",               TK_UNLOCK},
    {"UNSAFE",               TK_UNSAFE},
    {"UNSIGNED",             TK_UNSIGNED},
    {"UNTREATED",            TK_UNTREATED},
    {"UPDATE",               TK_UPDATE},
    {"USE",                  TK_USE},
    {"USER",                 TK_USER},
    {"USERS",                TK_USERS},
    {"USING",                TK_USING},
    {"VALUE",                TK_VALUE},
    {"VALUE_F",              TK_VALUE_F},
    {"VALUES",               TK_VALUES},
    {"VARCHAR",              TK_VARCHAR},
    {"VARIABLES",            TK_VARIABLES},
    {"VERBOSE",              TK_VERBOSE},
    {"VGROUP",               TK_VGROUP},
    {"VGROUPS",              TK_VGROUPS},
    {"VIEW",                 TK_VIEW},
    {"VIEWS",                TK_VIEWS},
    {"VIRTUAL",              TK_VIRTUAL},
    {"VNODE",                TK_VNODE},
    {"VNODES",               TK_VNODES},
    {"VTABLE",               TK_VTABLE},
    {"WAL",                  TK_WAL},
    {"WAL_FSYNC_PERIOD",     TK_WAL_FSYNC_PERIOD},
    {"WAL_LEVEL",            TK_WAL_LEVEL},
    {"WAL_RETENTION_PERIOD", TK_WAL_RETENTION_PERIOD},
    {"WAL_RETENTION_SIZE",   TK_WAL_RETENTION_SIZE},
    {"WAL_ROLL_PERIOD",      TK_WAL_ROLL_PERIOD},
    {"WAL_SEGMENT_SIZE",     TK_WAL_SEGMENT_SIZE},
    {"WATERMARK",            TK_WATERMARK},
    {"WHEN",                 TK_WHEN},
    {"WHERE",                TK_WHERE},
    {"WINDOW",               TK_WINDOW},
    {"WINDOW_OPEN",          TK_WINDOW_OPEN},
    {"WINDOW_CLOSE",         TK_WINDOW_CLOSE},
    {"WINDOW_OFFSET",        TK_WINDOW_OFFSET},
    {"WINDOW_TIME",          TK_WINDOW_TIME},
    {"WIN_OPTIMIZE_BATCH",   TK_WIN_OPTIMIZE_BATCH},
    {"WIN_OPTIMIZE_SINGLE",  TK_WIN_OPTIMIZE_SINGLE},
    {"WITH",                 TK_WITH},
    {"WRITE",                TK_WRITE},
    {"_C0",                  TK_ROWTS},
    {"_IROWTS",              TK_IROWTS},
    {"_IROWTS_ORIGIN",       TK_IROWTS_ORIGIN},
    {"_ISFILLED",            TK_ISFILLED},
    {"_QDURATION",           TK_QDURATION},
    {"_QEND",                TK_QEND},
    {"_RECV_TIME",           TK_RECV_TIME},
    {"_QSTART",              TK_QSTART},
    {"_ROWTS",               TK_ROWTS},
    {"_TAGS",                TK_QTAGS},
    {"_WDURATION",           TK_WDURATION},
    {"_WEND",                TK_WEND},
    {"_WSTART",              TK_WSTART},
    {"_FLOW",                TK_FLOW},
    {"_FHIGH",               TK_FHIGH},
    {"_FROWTS",              TK_FROWTS},
    {"_TPREV_TS",            TK_TPREV_TS},
    {"_TCURRENT_TS",         TK_TCURRENT_TS},
    {"_TNEXT_TS",            TK_TNEXT_TS},
    {"_TWSTART",             TK_TWSTART},
    {"_TWEND",               TK_TWEND},
    {"_TWDURATION",          TK_TWDURATION},
    {"_TWROWNUM",            TK_TWROWNUM},
    {"_TPRE_WSTART",         TK_TPRE_WSTART},
    {"_TPRE_WEND",           TK_TPRE_WEND},
    {"_EVENT_CONDITION_PATH", TK_TEVENT_CONDITION_PATH},
    {"_TPREV_LOCALTIME",     TK_TPREV_LOCALTIME},
    {"_TNEXT_LOCALTIME",     TK_TNEXT_LOCALTIME},
    {"_TLOCALTIME",          TK_TLOCALTIME},
    {"_TGRPID",              TK_TGRPID},
    {"_TROLLUP_TBCOUNT",     TK_TROLLUP_TBCOUNT},
    {"ALIVE",                TK_ALIVE},
    {"VARBINARY",            TK_VARBINARY},
    {"SS_CHUNKPAGES",        TK_SS_CHUNKPAGES},
    {"SS_KEEPLOCAL",         TK_SS_KEEPLOCAL},
    {"SS_COMPACT",           TK_SS_COMPACT},
    {"SSMIGRATE",            TK_SSMIGRATE},
    {"SSMIGRATES",           TK_SSMIGRATES},
    {"KEEP_TIME_OFFSET",     TK_KEEP_TIME_OFFSET},
    {"ARBGROUPS",            TK_ARBGROUPS},
    {"IS_IMPORT",            TK_IS_IMPORT},
    {"DISK_INFO",            TK_DISK_INFO},
    {"AUTO",                 TK_AUTO},
    {"MEDIUMBLOB",           TK_MEDIUMBLOB},
    {"BLOB",                 TK_BLOB},
    {"COLS",                 TK_COLS},
    {"NOTIFY",               TK_NOTIFY},
    {"NOTIFY_PERSIST",       TK_NOTIFY_PERSIST},
    {"NOTIFY_HISTORY",       TK_NOTIFY_HISTORY},
    {"REGEXP",               TK_REGEXP},
    {"RLIKE",                TK_RLIKE},
    {"ASSIGN",               TK_ASSIGN},
    {"TRUE_FOR",             TK_TRUE_FOR},
    {"META_ONLY",            TK_META_ONLY},
    {"VTABLES",              TK_VTABLES},
    {"META_ONLY",            TK_META_ONLY},
    {"_IMPROWTS",            TK_IMPROWTS},
    {"_IMPMARK",             TK_IMPMARK},
    {"SCAN",                 TK_SCAN},
    {"SCANS",                TK_SCANS},
    {"SVR_KEY",              TK_SVR_KEY},
    {"DB_KEY",               TK_DB_KEY},
    {"KEY_EXPIRATION",       TK_KEY_EXPIRATION},
    {"DAYS",                 TK_DAYS},
    {"STRATEGY",             TK_STRATEGY},
    {"_ANOMALYMARK",         TK_ANOMALYMARK},
    {"CHANGEPASS",           TK_CHANGEPASS},
    {"SESSION_PER_USER",     TK_SESSION_PER_USER},
    {"CONNECT_TIME",         TK_CONNECT_TIME},
    {"CONNECT_IDLE_TIME",    TK_CONNECT_IDLE_TIME},
    {"CALL_PER_SESSION",     TK_CALL_PER_SESSION},
    {"FAILED_LOGIN_ATTEMPTS",TK_FAILED_LOGIN_ATTEMPTS},
    {"PASSWORD_LIFE_TIME",   TK_PASSWORD_LIFE_TIME},
    {"PASSWORD_REUSE_TIME",  TK_PASSWORD_REUSE_TIME},
    {"PASSWORD_REUSE_MAX",   TK_PASSWORD_REUSE_MAX},
    {"PASSWORD_LOCK_TIME",   TK_PASSWORD_LOCK_TIME},
    {"PASSWORD_GRACE_TIME",  TK_PASSWORD_GRACE_TIME},
    {"INACTIVE_ACCOUNT_TIME",TK_INACTIVE_ACCOUNT_TIME},
    {"ALLOW_TOKEN_NUM",      TK_ALLOW_TOKEN_NUM},
    {"NOT_ALLOW_HOST",       TK_NOT_ALLOW_HOST},
    {"ALLOW_DATETIME",       TK_ALLOW_DATETIME},
    {"RELOAD",               TK_RELOAD},
    {"NOT_ALLOW_DATETIME",   TK_NOT_ALLOW_DATETIME},
    {"ENCRYPT_ALGORITHMS",   TK_ENCRYPT_ALGORITHMS},
    {"ENCRYPT_STATUS",       TK_ENCRYPT_STATUS},
    {"ALGR_NAME",            TK_ALGR_NAME},
    {"ALGR_TYPE",            TK_ALGR_TYPE},
    {"ENCRYPT_ALGR",         TK_ENCRYPT_ALGR},
    {"OSSL_ALGR_NAME",       TK_OSSL_ALGR_NAME},
    {"PROVIDER",             TK_PROVIDER},
    {"EXTRA_INFO",           TK_EXTRA_INFO},
    {"TOKENS",               TK_TOKENS},
    {"IS_AUDIT",             TK_IS_AUDIT},
    {"RECORD_RECV_TIME",     TK_RECORD_RECV_TIME},
    {"SECURE_DELETE",        TK_SECURE_DELETE},
    {"VNODE_PER_CALL",       TK_VNODE_PER_CALL},
    {"XNODE",                TK_XNODE},
    {"XNODES",               TK_XNODES},
    {"DRAIN",                TK_DRAIN},
    {"REBALANCE",            TK_REBALANCE},
    {"VALIDATE",             TK_VALIDATE},
    {"IDLE_TIMEOUT",         TK_IDLE_TIMEOUT},
    {"IDLE",                 TK_IDLE},
    {"RESUME",               TK_RESUME},
    {"RESTART",              TK_RESTART},
    {"_TIDLESTART",          TK_TIDLESTART},
    {"_TIDLEEND",            TK_TIDLEEND},
    {"NODELAY_CREATE_SUBTABLE", TK_NODELAY_CREATE_SUBTABLE},
    {"ZEROTH_STATE",         TK_ZEROTH_STATE},
    {"CPU_ALLOCATION",       TK_CPU_ALLOCATION},
    // Federated query: new keywords for EXTERNAL SOURCE DDL
    {"EXTERNAL",             TK_EXTERNAL},
    {"SOURCE",               TK_SOURCE},
    {"SOURCES",              TK_SOURCES},
    {"REFERENCE",            TK_REFERENCE},
    {"REFRESH",              TK_REFRESH},
    {"OPTIONS",              TK_OPTIONS},
    {"SCHEMA",               TK_SCHEMA},
    {"TYPE",                 TK_TYPE},
    {"PASSWORD",             TK_PASSWORD},
    {"API_TOKEN",            TK_API_TOKEN},
    {"PARALLEL",             TK_PARALLEL},
    {"DIV",                  TK_DIV},
    {"XOR",                  TK_XOR},
};
// clang-format on

// Character classes of the ASCII range, packed into one table so a single load answers both
// questions. Bit 0 marks a character that may appear in an identifier or a keyword, bit 1 marks a
// duration-unit suffix used by tokens such as 1u / 2s / 3m / 9y / 1q.
//
// The table covers 0x00..0x7F only. Every caller either tests the 0x80 bit first or passes a byte
// already known to be ASCII, so a non-ASCII byte must never reach the lookup.
#define TOKEN_CHAR_ID       0x01
#define TOKEN_CHAR_TIMEUNIT 0x02

static const uint8_t tokenCharClass[] = {
    /*x0    x1    x2    x3    x4    x5    x6    x7    x8    x9    xA    xB    xC    xD    xE    xF */
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, /* 0x */
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, /* 1x */
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, /* 2x */
    0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, /* 3x */
    0x00, 0x03, 0x03, 0x01, 0x03, 0x01, 0x01, 0x01, 0x03, 0x01, 0x01, 0x01, 0x01, 0x03, 0x03, 0x01, /* 4x */
    0x01, 0x03, 0x01, 0x03, 0x01, 0x03, 0x01, 0x03, 0x01, 0x03, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, /* 5x */
    0x00, 0x03, 0x03, 0x01, 0x03, 0x01, 0x01, 0x01, 0x03, 0x01, 0x01, 0x01, 0x01, 0x03, 0x03, 0x01, /* 6x */
    0x01, 0x03, 0x01, 0x03, 0x01, 0x03, 0x01, 0x03, 0x01, 0x03, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, /* 7x */
};

static FORCE_INLINE bool isIdChar(char c) { return (tokenCharClass[(uint8_t)c] & TOKEN_CHAR_ID) != 0; }
static FORCE_INLINE bool isTimeUnitChar(char c) { return (tokenCharClass[(uint8_t)c] & TOKEN_CHAR_TIMEUNIT) != 0; }
// isDigitChar should be a little faster than `isdigit` from ctype.h.
static FORCE_INLINE bool isDigitChar(char c) { return ((unsigned)(c) - '0') < 10; }

static bool isHexDigitChar(char c) {
  return isDigitChar(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

static uint32_t getQuotedBinaryLiteral(const char* z, uint32_t* tokenId) {
  bool     binary = z[0] == 'b' || z[0] == 'B';
  uint32_t i = 2;
  while (z[i] != '\0' && z[i] != '\'') {
    if (binary ? (z[i] != '0' && z[i] != '1') : !isHexDigitChar(z[i])) {
      *tokenId = TK_NK_ILLEGAL;
      return 0;
    }
    ++i;
  }
  if (z[i] != '\'' || (!binary && (i - 2) % 2 != 0)) {
    *tokenId = TK_NK_ILLEGAL;
    return 0;
  }
  *tokenId = binary ? TK_NK_BIT_LITERAL : TK_NK_HEX_LITERAL;
  return i + 1;
}

static void* keywordHashTable = NULL;
static SRWLatch keywordInitLock = 0;

static int32_t doInitKeywordsTable(void) {
  int numOfEntries = tListLen(keywordTable);

  SHashObj* table = taosHashInit(numOfEntries, MurmurHash3_32, true, false);
  if (!table) return terrno;
  for (int32_t i = 0; i < numOfEntries; i++) {
    keywordTable[i].len = (uint8_t)strlen(keywordTable[i].name);
    void*   ptr = &keywordTable[i];
    int32_t code = taosHashPut(table, keywordTable[i].name, keywordTable[i].len, (void*)&ptr, POINTER_BYTES);
    if (TSDB_CODE_SUCCESS != code) {
      taosHashCleanup(table);
      return code;
    }
  }
  atomic_store_ptr(&keywordHashTable, table);
  return TSDB_CODE_SUCCESS;
}

static int32_t tKeywordCode(const char* z, int n) {
  char key[512] = {0};
  if (n > tListLen(key)) {  // too long token, can not be any other token type
    return TK_NK_ID;
  }

  for (int32_t j = 0; j < n; ++j) {
    if (z[j] >= 'a' && z[j] <= 'z') {
      key[j] = (char)(z[j] & 0xDF);  // to uppercase and set the null-terminated
    } else {
      key[j] = z[j];
    }
  }

  void* table = atomic_load_ptr(&keywordHashTable);
  if (table == NULL) {
    return TK_NK_ILLEGAL;
  }

  SKeyword** pKey = (SKeyword**)taosHashGet(table, key, n);
  return (pKey != NULL) ? (*pKey)->type : TK_NK_ID;
}

/*
 * Return the length of the token that begins at z[0].
 * Store the token type in *type before returning.
 */
uint32_t tGetToken(const char* z, uint32_t* tokenId, char* dupQuoteChar) {
  uint32_t i;
  if ((z[0] == 'b' || z[0] == 'B' || z[0] == 'x' || z[0] == 'X') && z[1] == '\'') {
    return getQuotedBinaryLiteral(z, tokenId);
  }
  switch (*z) {
    case ' ':
    case '\t':
    case '\n':
    case '\f':
    case '\r': {
      for (i = 1; isspace(z[i]); i++) {
      }
      *tokenId = TK_NK_SPACE;
      return i;
    }
    case ':': {
      *tokenId = TK_NK_COLON;
      return 1;
    }
    case '-': {
      if (z[1] == '-') {
        for (i = 2; z[i] && z[i] != '\n'; i++) {
        }
        *tokenId = TK_NK_COMMENT;
        return i;
      } else if (z[1] == '>') {
        *tokenId = TK_NK_ARROW;
        return 2;
      }
      *tokenId = TK_NK_MINUS;
      return 1;
    }
    case '(': {
      *tokenId = TK_NK_LP;
      return 1;
    }
    case ')': {
      *tokenId = TK_NK_RP;
      return 1;
    }
    case ';': {
      *tokenId = TK_NK_SEMI;
      return 1;
    }
    case '+': {
      *tokenId = TK_NK_PLUS;
      return 1;
    }
    case '*': {
      *tokenId = TK_NK_STAR;
      return 1;
    }
    case '/': {
      if (z[1] != '*' || z[2] == 0) {
        *tokenId = TK_NK_SLASH;
        return 1;
      }
      bool isHint = false;
      if (z[2] == '+') {
        isHint = true;
      }
      for (i = 3; z[i] && (z[i] != '/' || z[i - 1] != '*'); i++) {
      }
      if (z[i]) i++;
      *tokenId = isHint ? TK_NK_HINT : TK_NK_COMMENT;
      return i;
    }
    case '%': {
      if (z[1] == '%') {
        *tokenId = TK_NK_PH;
        return 2;
      } else {
        *tokenId = TK_NK_REM;
        return 1;
      }
      return 1;
    }
    case '=': {
      *tokenId = TK_NK_EQ;
      return 1 + (z[1] == '=');
    }
    case '<': {
      // NULL-safe equal "<=>" is three characters. Match it before the
      // two-character operators so "<=" and "<>" keep their existing meaning.
      // Check both look-ahead bytes explicitly instead of relying on C
      // short-circuit order at the end of the input buffer.
      if (z[1] != '\0' && z[2] != '\0' && z[1] == '=' && z[2] == '>') {
        *tokenId = TK_NK_NULL_SAFE_EQ;
        return 3;
      }
      if (z[1] == '=') {
        *tokenId = TK_NK_LE;
        return 2;
      } else if (z[1] == '>') {
        *tokenId = TK_NK_NE;
        return 2;
      } else if (z[1] == '<') {
        *tokenId = TK_NK_LSHIFT;
        return 2;
      } else {
        *tokenId = TK_NK_LT;
        return 1;
      }
    }
    case '>': {
      if (z[1] == '=') {
        *tokenId = TK_NK_GE;
        return 2;
      } else if (z[1] == '>') {
        *tokenId = TK_NK_RSHIFT;
        return 2;
      } else {
        *tokenId = TK_NK_GT;
        return 1;
      }
    }
    case '!': {
      // Match the two-character `!=` operator first so that it is never
      // split into a unary `!` followed by `=`. A lone `!` is the symbolic
      // form of logical NOT (TK_NK_BANG).
      if (z[1] == '=') {
        *tokenId = TK_NK_BANG_NE;
        return 2;
      } else {
        *tokenId = TK_NK_BANG;
        return 1;
      }
    }
    case '|': {
      if (z[1] != '|') {
        *tokenId = TK_NK_BITOR;
        return 1;
      } else {
        *tokenId = TK_NK_CONCAT;
        return 2;
      }
    }
    case ',': {
      *tokenId = TK_NK_COMMA;
      return 1;
    }
    case '&': {
      *tokenId = TK_NK_BITAND;
      return 1;
    }
    case '~': {
      *tokenId = TK_NK_BITNOT;
      return 1;
    }
    case '^': {
      *tokenId = TK_NK_BITXOR;
      return 1;
    }
    case '?': {
      *tokenId = TK_NK_QUESTION;
      return 1;
    }
    case '`':
    case '\'':
    case '"': {
      int  delim = z[0];
      bool strEnd = false;
      for (i = 1; z[i]; i++) {
        if (delim != '`' && z[i] == '\\') {  // ignore the escaped character that follows this backslash
          // Check bounds before skipping the next character to avoid out-of-bounds read
          if (z[i + 1] == '\0') {
            break;
          }
          i++;
          continue;
        }

        if (z[i] == delim) {
          if (z[i + 1] == delim) {
            if (dupQuoteChar && (*dupQuoteChar != *z)) {
              *dupQuoteChar = *z;
            }
            i++;
          } else {
            strEnd = true;
            break;
          }
        }
      }

      if (z[i]) i++;

      if (strEnd) {
        *tokenId = (delim == '`') ? TK_NK_ID : TK_NK_STRING;
        return i;
      }

      break;
    }
    case '.': {
      /*
       * handle the the float number with out integer part
       * .123
       * .123e4
       */
      if (isDigitChar(z[1])) {
        for (i = 2; isDigitChar(z[i]); i++) {
        }

        if ((z[i] == 'e' || z[i] == 'E') &&
            (isDigitChar(z[i + 1]) || ((z[i + 1] == '+' || z[i + 1] == '-') && isDigitChar(z[i + 2])))) {
          i += 2;
          while (isDigitChar(z[i])) {
            i++;
          }
        }

        *tokenId = TK_NK_FLOAT;
        return i;
      } else {
        *tokenId = TK_NK_DOT;
        return 1;
      }
    }

    case '0': {
      char next = z[1];

      if (next == 'b' || next == 'B') {  // bin number
        *tokenId = TK_NK_BIN;
        for (i = 2; (z[i] == '0' || z[i] == '1'); ++i) {
        }

        if (i == 2 || (z[i] & 0x80) != 0 || isIdChar(z[i])) {
          break;
        }

        return i;
      } else if (next == 'x' || next == 'X') {  // hex number
        *tokenId = TK_NK_HEX;
        for (i = 2; isHexDigitChar(z[i]); ++i) {
        }

        if (i == 2 || (z[i] & 0x80) != 0 || isIdChar(z[i])) {
          break;
        }

        return i;
      }
    }
    case '1':
    case '2':
    case '3':
    case '4':
    case '5':
    case '6':
    case '7':
    case '8':
    case '9': {
      *tokenId = TK_NK_INTEGER;
      for (i = 1; isDigitChar(z[i]); i++) {
      }

      if (((z[i] & 0x80) == 0) && isTimeUnitChar(z[i]) && ((z[i + 1] & 0x80) == 0) && !isIdChar(z[i + 1])) {
        *tokenId = TK_NK_VARIABLE;
        i += 1;
        return i;
      }

      int32_t seg = 1;
      while (z[i] == '.' && isDigitChar(z[i + 1])) {
        i += 2;
        while (isDigitChar(z[i])) {
          i++;
        }
        *tokenId = TK_NK_FLOAT;
        seg++;
      }

      if (seg == 4) {  // ip address
        *tokenId = TK_NK_IPTOKEN;
        return i;
      } else if (seg > 2) {
        break;
      }

      // support float with no decimal part after the decimal point
      if (z[i] == '.' && seg == 1) {
        *tokenId = TK_NK_FLOAT;
        i++;
      }
      if ((z[i] == 'e' || z[i] == 'E') &&
          (isDigitChar(z[i + 1]) || ((z[i + 1] == '+' || z[i + 1] == '-') && isDigitChar(z[i + 2])))) {
        i += 2;
        while (isDigitChar(z[i])) {
          i++;
        }
        *tokenId = TK_NK_FLOAT;
      }
      return i;
    }
    // case '[': {
    //   for (i = 1; z[i] && z[i - 1] != ']'; i++) {
    //   }
    //   *tokenId = TK_NK_ID;
    //   return i;
    // }
    case 'T':
    case 't':
    case 'F':
    case 'f': {
      bool hasNonAsciiChars = false;
      for (i = 1;; i++) {
        if ((z[i] & 0x80) != 0) {
          // utf-8 characters
          // currently, we support using utf-8 characters only in alias
          hasNonAsciiChars = true;
        } else if (isIdChar(z[i])) {
        } else {
          break;
        }
      }
      if (hasNonAsciiChars) {
        *tokenId = TK_NK_ALIAS;  // must be alias
        return i;
      }
      if (IS_TRUE_STR(z, i) || IS_FALSE_STR(z, i)) {
        *tokenId = TK_NK_BOOL;
        return i;
      }
      *tokenId = tKeywordCode(z, i);
      return i;
    }
    default: {
      if ((*z & 0x80) == 0 && !isIdChar(*z)) {
        break;
      }
      bool hasNonAsciiChars = false;
      for (i = 1;; i++) {
        if ((z[i] & 0x80) != 0) {
          hasNonAsciiChars = true;
        } else if (isIdChar(z[i])) {
        } else {
          break;
        }
      }
      if (hasNonAsciiChars) {
        *tokenId = TK_NK_ALIAS;
        return i;
      }
      *tokenId = tKeywordCode(z, i);
      return i;
    }
  }

  *tokenId = TK_NK_ILLEGAL;
  return 0;
}

SToken tStrGetToken(const char* str, int32_t* i, bool isPrevOptr, bool* pIgnoreComma) {
  SToken t0 = {0};

  // here we reach the end of sql string, null-terminated string
  if (str[*i] == 0) {
    t0.n = 0;
    return t0;
  }

  // IGNORE TK_NK_SPACE, TK_NK_COMMA, and specified tokens
  int32_t numOfComma = 0;
  *i += t0.n;
  char    t = str[*i];
  while (memchr(" \n\r\t\f\b,", (unsigned char)t, sizeof(" \n\r\t\f\b,") - 1) != NULL) {
    if (t == ',') {
      if (++numOfComma > 1) {  // comma only allowed once
        t0.n = 0;
        return t0;
      }
      if (NULL != pIgnoreComma) {
        *pIgnoreComma = true;
      }
    }

    t = str[++(*i)];
  }
  t0.n = tGetToken(&str[*i], &t0.type, NULL);

  if (t0.type == TK_NK_SEMI) {
    t0.n = 0;
    t0.type = 0;
    return t0;
  }

  uint32_t type = 0;
  int32_t  len;

  // support parse the 'db.tbl' format, notes: There should be no space on either side of the dot!
  if ('.' == str[*i + t0.n]) {
    len = tGetToken(&str[*i + t0.n + 1], &type, NULL);

    // only id,string and ? are valid
    if (((TK_NK_STRING != t0.type) && (TK_NK_ID != t0.type)) ||
        ((TK_NK_STRING != type) && (TK_NK_ID != type) && (TK_NK_QUESTION != type))) {
      t0.type = TK_NK_ILLEGAL;
      t0.n = 0;

      return t0;
    }

    // check the table name is '?', db.?asf is not valid.
    if (TK_NK_QUESTION == type) {
      (void)tGetToken(&str[*i + t0.n + 2], &type, NULL);
      if (TK_NK_SPACE != type) {
        t0.type = TK_NK_ILLEGAL;
        t0.n = 0;
        return t0;
      }
    }

    t0.n += len + 1;

  } else {
    // support parse the -/+number format
    if ((isPrevOptr) && (t0.type == TK_NK_MINUS || t0.type == TK_NK_PLUS)) {
      len = tGetToken(&str[*i + t0.n], &type, NULL);
      if (type == TK_NK_SPACE) {
        int32_t gap = len;
        len = tGetToken(&str[*i + t0.n + gap], &type, NULL);
        if (type == TK_NK_BIN || type == TK_NK_HEX || type == TK_NK_BIT_LITERAL || type == TK_NK_HEX_LITERAL) {
          len += gap;
        } else {
          type = TK_NK_SPACE;
        }
      }
      if (type == TK_NK_INTEGER || type == TK_NK_FLOAT || type == TK_NK_BIN || type == TK_NK_HEX ||
          type == TK_NK_BIT_LITERAL || type == TK_NK_HEX_LITERAL) {
        t0.type = type;
        t0.n += len;
      }
    }
  }

  t0.z = (char*)str + (*i);
  *i += t0.n;

  return t0;
}

bool taosIsKeyWordToken(const char* z, int32_t len) { return (tKeywordCode((char*)z, len) != TK_NK_ID); }

bool isArchiveToken(const SToken* pToken) {
  return NULL != pToken && TK_NK_ID == pToken->type && 7 == pToken->n && 0 == strncasecmp(pToken->z, "archive", 7);
}

int32_t taosInitKeywordsTable() {
  taosWLockLatch(&keywordInitLock);
  int32_t code = atomic_load_ptr(&keywordHashTable) ? TSDB_CODE_SUCCESS : doInitKeywordsTable();
  taosWUnLockLatch(&keywordInitLock);
  return code;
}

void taosCleanupKeywordsTable() {
  taosWLockLatch(&keywordInitLock);
  void* m = atomic_load_ptr(&keywordHashTable);
  if (m != NULL && atomic_val_compare_exchange_ptr(&keywordHashTable, m, 0) == m) {
    taosHashCleanup(m);
  }
  taosWUnLockLatch(&keywordInitLock);
}
