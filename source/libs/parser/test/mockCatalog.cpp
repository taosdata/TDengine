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

#ifdef _WIN32
#include "osWindows.h"
#endif

#include <iostream>
#include "stub.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wformat"

#include <addr_any.h>

#pragma GCC diagnostic pop

#include "mockCatalog.h"

#include "systable.h"
namespace {

void generateInformationSchema(MockCatalogService* mcs) {
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_DNODES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("endpoint", TSDB_DATA_TYPE_BINARY, TSDB_EP_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_MNODES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("endpoint", TSDB_DATA_TYPE_BINARY, TSDB_EP_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_MODULES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("endpoint", TSDB_DATA_TYPE_BINARY, TSDB_EP_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_QNODES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("endpoint", TSDB_DATA_TYPE_BINARY, TSDB_EP_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_DATABASES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_FUNCTIONS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("name", TSDB_DATA_TYPE_BINARY, TSDB_FUNC_NAME_LEN)
      .addColumn("aggregate", TSDB_DATA_TYPE_INT)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_INDEXES, TSDB_SYSTEM_TABLE, 3)
      .addColumn("index_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .addColumn("table_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_STABLES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .addColumn("stable_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TABLES, TSDB_SYSTEM_TABLE, 4)
      .addColumn("table_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .addColumn("stable_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .addColumn("type", TSDB_DATA_TYPE_BINARY, 23)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TABLE_DISTRIBUTED, TSDB_SYSTEM_TABLE, 2)
      .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .addColumn("table_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_USERS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("name", TSDB_DATA_TYPE_BINARY, TSDB_USER_LEN)
      .addColumn("super", TSDB_DATA_TYPE_TINYINT)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_VGROUPS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("vgroup_id", TSDB_DATA_TYPE_INT)
      .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_CONFIGS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("name", TSDB_DATA_TYPE_BINARY, TSDB_CONFIG_OPTION_LEN)
      .addColumn("value", TSDB_DATA_TYPE_BINARY, TSDB_CONFIG_VALUE_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_DNODE_VARIABLES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("dnode_id", TSDB_DATA_TYPE_INT)
      .addColumn("name", TSDB_DATA_TYPE_BINARY, TSDB_CONFIG_OPTION_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_CLUSTER, TSDB_SYSTEM_TABLE, 2)
      .addColumn("id", TSDB_DATA_TYPE_BIGINT)
      .addColumn("name", TSDB_DATA_TYPE_BINARY, TSDB_CLUSTER_ID_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_VNODES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("dnode_id", TSDB_DATA_TYPE_INT)
      .addColumn("dnode_ep", TSDB_DATA_TYPE_BINARY, TSDB_EP_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TAGS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("table_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_COLS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("table_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_USER_PRIVILEGES, TSDB_SYSTEM_TABLE, 2)
      .addColumn("user_name", TSDB_DATA_TYPE_BINARY, TSDB_USER_LEN)
      .addColumn("privilege", TSDB_DATA_TYPE_BINARY, 10)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_VIEWS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("view_name", TSDB_DATA_TYPE_BINARY, TSDB_VIEW_NAME_LEN)
      .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_STREAMS, TSDB_SYSTEM_TABLE, 5)
    .addColumn("stream_name", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
    .addColumn("db_name", TSDB_DATA_TYPE_BINARY, TSDB_DB_NAME_LEN)
    .addColumn("status", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
    .addColumn("message", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
    .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
    .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_XNODES, TSDB_SYSTEM_TABLE, 5)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("url", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_URL_LEN + VARSTR_HEADER_SIZE)
      .addColumn("status", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE)
      .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("update_time", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_XNODE_TASKS, TSDB_SYSTEM_TABLE, 15)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("name", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_TASK_NAME_LEN + VARSTR_HEADER_SIZE)
      .addColumn("from", TSDB_DATA_TYPE_VARCHAR, (TSDB_XNODE_TASK_SOURCE_LEN * 2) + VARSTR_HEADER_SIZE)
      .addColumn("to", TSDB_DATA_TYPE_VARCHAR, (TSDB_XNODE_TASK_SINK_LEN * 2) + VARSTR_HEADER_SIZE)
      .addColumn("parser", TSDB_DATA_TYPE_BLOB, TSDB_XNODE_TASK_PARSER_MAX_LEN + BLOBSTR_HEADER_SIZE)
      .addColumn("via", TSDB_DATA_TYPE_INT)
      .addColumn("xnode_id", TSDB_DATA_TYPE_INT)
      .addColumn("status", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE)
      .addColumn("reason", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_TASK_REASON_LEN + VARSTR_HEADER_SIZE)
      .addColumn("created_by", TSDB_DATA_TYPE_VARCHAR, TSDB_USER_LEN + VARSTR_HEADER_SIZE)
      .addColumn("labels", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_TASK_LABELS_LEN + VARSTR_HEADER_SIZE)
      .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("update_time", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("desired_state", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE)
      .addColumn("type", TSDB_DATA_TYPE_VARCHAR, 16 + VARSTR_HEADER_SIZE)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_XNODE_JOBS, TSDB_SYSTEM_TABLE, 10)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("task_id", TSDB_DATA_TYPE_INT)
      .addColumn("config", TSDB_DATA_TYPE_BLOB,
                 TSDB_XNODE_TASK_JOB_CONFIG_SHOW_MAX_LEN + BLOBSTR_HEADER_SIZE)
      .addColumn("via", TSDB_DATA_TYPE_INT)
      .addColumn("xnode_id", TSDB_DATA_TYPE_INT)
      .addColumn("status", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE)
      .addColumn("reason", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_TASK_REASON_LEN + VARSTR_HEADER_SIZE)
      .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("update_time", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("desired_state", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_STATUS_LEN + VARSTR_HEADER_SIZE)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_XNODE_AGENTS, TSDB_SYSTEM_TABLE, 6)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("name", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_AGENT_NAME_LEN + VARSTR_HEADER_SIZE)
      .addColumn("token", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_AGENT_TOKEN_LEN + VARSTR_HEADER_SIZE)
      .addColumn("status", TSDB_DATA_TYPE_VARCHAR, TSDB_XNODE_AGENT_STATUS_LEN + VARSTR_HEADER_SIZE)
      .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("update_time", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
}

void generatePerformanceSchema(MockCatalogService* mcs) {
  mcs->createTableBuilder(TSDB_PERFORMANCE_SCHEMA_DB, TSDB_PERFS_TABLE_TRANS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("id", TSDB_DATA_TYPE_INT)
      .addColumn("create_time", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
  mcs->createTableBuilder(TSDB_PERFORMANCE_SCHEMA_DB, TSDB_PERFS_TABLE_CONSUMERS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("consumer_id", TSDB_DATA_TYPE_BIGINT)
      .addColumn("consumer_group", TSDB_DATA_TYPE_BINARY, TSDB_TABLE_NAME_LEN)
      .done();
  mcs->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_SUBSCRIPTIONS, TSDB_SYSTEM_TABLE, 2)
      .addColumn("vgroup_id", TSDB_DATA_TYPE_INT)
      .addColumn("consumer_id", TSDB_DATA_TYPE_BIGINT)
      .done();
}

/*
 * Table:t1
 *        Field        |        Type        |      DataType      |  Bytes   |
 * ==========================================================================
 *          ts         |       column       |     TIMESTAMP      |    8     |
 *          c1         |       column       |        INT         |    4     |
 *          c2         |       column       |      VARCHAR       |    20    |
 *          c3         |       column       |       BIGINT       |    8     |
 *          c4         |       column       |       DOUBLE       |    8     |
 *          c5         |       column       |       DOUBLE       |    8     |
 *
 * Normal Table (with owned tags): t3
 *        Field        |        Type        |      DataType      |  Bytes   |
 * ==========================================================================
 *          ts         |       column       |     TIMESTAMP      |    8     |
 *          c1         |       column       |        INT         |    4     |
 *          c2         |       column       |      VARCHAR       |    20    |
 *        ntag1        |        tag         |        INT         |    4     |
 *        ntag2        |        tag         |      VARCHAR       |    20    |
 */
void generateTestTables(MockCatalogService* mcs, const std::string& db) {
  if (db == "stream_querydb" || db == "stream_outdb") {
    mcs->createTableBuilder(db, "width_src", TSDB_NORMAL_TABLE, 3, 0)
        .setPrecision(TSDB_TIME_PRECISION_MILLI)
        .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
        .addColumn("v", TSDB_DATA_TYPE_BINARY, 10 + VARSTR_HEADER_SIZE)
        .addColumn("n", TSDB_DATA_TYPE_NCHAR, 10 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE)
        .done();
  }
  if (db == "stream_triggerdb") {
    mcs->createTableBuilder(db, "width_trigger", TSDB_SUPER_TABLE, 3, 1)
        .setPrecision(TSDB_TIME_PRECISION_MILLI)
        .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
        .addColumn("v", TSDB_DATA_TYPE_BINARY, 10 + VARSTR_HEADER_SIZE)
        .addColumn("n", TSDB_DATA_TYPE_NCHAR, 10 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE)
        .addTag("gid", TSDB_DATA_TYPE_INT)
        .done();
    mcs->createSubTable(db, "width_trigger", "width_trigger_s1", 2);
  }
  if (db == "stream_outdb") {
    mcs->createTableBuilder(db, "width_dst", TSDB_NORMAL_TABLE, 3, 0)
        .setPrecision(TSDB_TIME_PRECISION_MILLI)
        .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
        .addColumn("v", TSDB_DATA_TYPE_BINARY, 12 + VARSTR_HEADER_SIZE)
        .addColumn("n", TSDB_DATA_TYPE_NCHAR, 42 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE)
        .done();
    mcs->createTableBuilder(db, "width_stb", TSDB_SUPER_TABLE, 2, 1)
        .setPrecision(TSDB_TIME_PRECISION_MILLI)
        .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
        .addColumn("n", TSDB_DATA_TYPE_NCHAR, 10 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE)
        .addTag("gid", TSDB_DATA_TYPE_INT)
        .done();
    mcs->createTableBuilder(db, "width_stb_wide", TSDB_SUPER_TABLE, 2, 1)
        .setPrecision(TSDB_TIME_PRECISION_MILLI)
        .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
        .addColumn("n", TSDB_DATA_TYPE_NCHAR, 12 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE)
        .addTag("gid", TSDB_DATA_TYPE_INT)
        .done();
  }
  mcs->createTableBuilder(db, "t1", TSDB_NORMAL_TABLE, 6)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20)
      .addColumn("c3", TSDB_DATA_TYPE_BIGINT)
      .addColumn("c4", TSDB_DATA_TYPE_DOUBLE)
      .addColumn("c5", TSDB_DATA_TYPE_DOUBLE)
      .done();

  // t3: a normal table that owns tags. Plain normal tables gained owned tags (ALTER ... ADD TAG),
  // so the alter paths that treat tags of a non-super table (RENAME TAG, DROP TAG) need a fixture
  // whose tableType is TSDB_NORMAL_TABLE *and* numOfTags > 0.
  mcs->createTableBuilder(db, "t3", TSDB_NORMAL_TABLE, 3, 2)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20)
      .addTag("ntag1", TSDB_DATA_TYPE_INT)
      .addTag("ntag2", TSDB_DATA_TYPE_BINARY, 20)
      .done();

  // "mod" remains a valid identifier after MOD became a keyword; keep a fixture
  // with the same shape as t1 so INSERT pre-parser can be exercised against it.
  mcs->createTableBuilder(db, "mod", TSDB_NORMAL_TABLE, 6)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20)
      .addColumn("c3", TSDB_DATA_TYPE_BIGINT)
      .addColumn("c4", TSDB_DATA_TYPE_DOUBLE)
      .addColumn("c5", TSDB_DATA_TYPE_DOUBLE)
      .done();
}

/*
 * Super Table: st1
 *        Field        |        Type        |      DataType      |  Bytes   |
 * ==========================================================================
 *          ts         |       column       |     TIMESTAMP      |    8     |
 *          c1         |       column       |        INT         |    4     |
 *          c2         |       column       |      VARCHAR       |    20    |
 *         tag1        |        tag         |        INT         |    4     |
 *         tag2        |        tag         |      VARCHAR       |    20    |
 *         tag3        |        tag         |     TIMESTAMP      |    8     |
 * Child Table: st1s1, st1s2
 *
 * Super Table: st2
 *        Field        |        Type        |      DataType      |  Bytes   |
 * ==========================================================================
 *          ts         |       column       |     TIMESTAMP      |    8     |
 *          c1         |       column       |        INT         |    4     |
 *          c2         |       column       |      VARCHAR       |    20    |
 *         jtag        |        tag         |        json        |    --    |
 * Child Table: st2s1, st2s2
 *
 * Super Table: st3 -- idxtag carries a tag index, the other tags deliberately do not, so a test
 * can compare how the same predicate shape classifies with and without one.
 *        Field        |        Type        |      DataType      |  Bytes   |
 * ==========================================================================
 *          ts         |       column       |     TIMESTAMP      |    8     |
 *          c1         |       column       |        INT         |    4     |
 *          c2         |       column       |      VARCHAR       |    20    |
 *        idxtag       |    tag (indexed)   |        INT         |    4     |
 *        tag2         |        tag         |      VARCHAR       |    20    |
 * Child Table: st3s1, st3s2
 *
 * Normal Table: t1
 *        Field        |        Type        |      DataType      |  Bytes   |
 * ==========================================================================
 *          ts         |       column       |     TIMESTAMP      |    8     |
 *          c1         |       column       |        INT         |    4     |
 *          c2         |       column       |      VARCHAR       |    20    |
 *
 * Normal Table: t2
 *        Field        |        Type        |      DataType      |  Bytes   |
 * ==========================================================================
 *          ts         |       column       |     TIMESTAMP      |    8     |
 *          c1         |       column       |        INT         |    4     |
 *          c2         |       column       |      VARCHAR       |    20    |
 *          c3         |       column       |      TIMESTAMP     |    8     |
 */
void generateTestStables(MockCatalogService* mcs, const std::string& db) {
  {
    ITableBuilder& builder = mcs->createTableBuilder(db, "st1", TSDB_SUPER_TABLE, 3, 3)
                                 .setPrecision(TSDB_TIME_PRECISION_MILLI)
                                 .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
                                 .addColumn("c1", TSDB_DATA_TYPE_INT)
                                 .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20)
                                 .addTag("tag1", TSDB_DATA_TYPE_INT)
                                 .addTag("tag2", TSDB_DATA_TYPE_BINARY, 20)
                                 .addTag("tag3", TSDB_DATA_TYPE_TIMESTAMP);
    builder.done();
    mcs->createSubTable(db, "st1", "st1s1", 2);
    mcs->createSubTable(db, "st1", "st1s2", 3);
    mcs->createSubTable(db, "st1", "st1s3", 2);
  }
  {
    ITableBuilder& builder = mcs->createTableBuilder(db, "st2", TSDB_SUPER_TABLE, 3, 1)
                                 .setPrecision(TSDB_TIME_PRECISION_MILLI)
                                 .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
                                 .addColumn("c1", TSDB_DATA_TYPE_INT)
                                 .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20)
                                 .addTag("jtag", TSDB_DATA_TYPE_JSON);
    builder.done();
    mcs->createSubTable(db, "st2", "st2s1", 2);
    mcs->createSubTable(db, "st2", "st2s2", 3);
  }
  {
    ITableBuilder& builder = mcs->createTableBuilder(db, "st3", TSDB_SUPER_TABLE, 3, 2)
                                 .setPrecision(TSDB_TIME_PRECISION_MILLI)
                                 .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
                                 .addColumn("c1", TSDB_DATA_TYPE_INT)
                                 .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20)
                                 .addIndexedTag("idxtag", TSDB_DATA_TYPE_INT)
                                 .addTag("tag2", TSDB_DATA_TYPE_BINARY, 20);
    builder.done();
    mcs->createSubTable(db, "st3", "st3s1", 2);
    mcs->createSubTable(db, "st3", "st3s2", 3);
  }
  {
    ITableBuilder& builder = mcs->createTableBuilder(db, "meters", TSDB_SUPER_TABLE, 3, 1)
                                 .setPrecision(TSDB_TIME_PRECISION_MILLI)
                                 .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
                                 .addColumn("c1", TSDB_DATA_TYPE_INT)
                                 .addColumn("c2", TSDB_DATA_TYPE_INT)
                                 .addTag("location", TSDB_DATA_TYPE_BINARY, 20);
    builder.done();
    mcs->createSubTable(db, "meters", "meters_0", 2);
    mcs->createSubTable(db, "meters", "meters_1", 3);
  }
  {
    ITableBuilder& builder = mcs->createTableBuilder(db, "stream_t1", TSDB_NORMAL_TABLE, 3, 0)
                                 .setPrecision(TSDB_TIME_PRECISION_MILLI)
                                 .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
                                 .addColumn("c1", TSDB_DATA_TYPE_INT)
                                 .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20);
    builder.done();
  }
  {
    ITableBuilder& builder = mcs->createTableBuilder(db, "stream_t2", TSDB_NORMAL_TABLE, 4, 0)
                                 .setPrecision(TSDB_TIME_PRECISION_MILLI)
                                 .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
                                 .addColumn("c1", TSDB_DATA_TYPE_INT)
                                 .addColumn("c2", TSDB_DATA_TYPE_BINARY, 20)
                                 .addColumn("c3", TSDB_DATA_TYPE_TIMESTAMP);
    builder.done();
  }
}

void generateSingleVgroupInterpStable(MockCatalogService* mcs,
                                      const std::string& db) {
  ITableBuilder& builder =
      mcs->createTableBuilder(db, "interp_st_single", TSDB_SUPER_TABLE,
                              2, 1)
          .setPrecision(TSDB_TIME_PRECISION_MILLI)
          .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
          .addColumn("c1", TSDB_DATA_TYPE_INT)
          .addTag("tag1", TSDB_DATA_TYPE_INT);
  builder.done();
  mcs->createSubTable(db, "interp_st_single", "interp_st_single_1", 2);
  mcs->createSubTable(db, "interp_st_single", "interp_st_single_2", 2);
}

void generateFunctions(MockCatalogService* mcs) {
  mcs->createFunction("udf1", TSDB_FUNC_TYPE_SCALAR, TSDB_DATA_TYPE_INT, tDataTypes[TSDB_DATA_TYPE_INT].bytes, 0);
  mcs->createFunction("udf2", TSDB_FUNC_TYPE_AGGREGATE, TSDB_DATA_TYPE_DOUBLE, tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes,
                      8);
}

void generateDnodes(MockCatalogService* mcs) {
  mcs->createDnode(1, "host1", 7030);
  mcs->createDnode(2, "host2", 7030);
  mcs->createDnode(3, "host3", 7030);
}

void generateDatabases(MockCatalogService* mcs) {
  mcs->createDatabase(TSDB_INFORMATION_SCHEMA_DB);
  mcs->createDatabase(TSDB_PERFORMANCE_SCHEMA_DB);
  mcs->createDatabase("test");
  generateTestTables(g_mockCatalogService.get(), "test");
  generateTestStables(g_mockCatalogService.get(), "test");
  mcs->createDatabase("cache_db", false, 1);
  generateTestTables(g_mockCatalogService.get(), "cache_db");
  generateTestStables(g_mockCatalogService.get(), "cache_db");
  mcs->createDatabase("rollup_db", true);
  mcs->createDatabase("testus", false, 0, TSDB_TIME_PRECISION_NANO);

  mcs->createDatabase("stream_streamdb");
  mcs->createDatabase("stream_streamdb_2");
  mcs->createDatabase("stream_querydb");
  mcs->createDatabase("stream_querydb_2");
  mcs->createDatabase("stream_triggerdb");
  mcs->createDatabase("stream_triggerdb_2");
  mcs->createDatabase("clock_out_db", false, 0, TSDB_TIME_PRECISION_NANO);
  mcs->createDatabase("out_us", false, 0, TSDB_TIME_PRECISION_MICRO);
  mcs->createDatabase("stream_outdb");
  mcs->createDatabase("stream_outdb_2");

  generateTestTables(g_mockCatalogService.get(), "stream_querydb");
  generateTestStables(g_mockCatalogService.get(), "stream_querydb");
  generateTestTables(g_mockCatalogService.get(), "stream_querydb_2");
  generateTestStables(g_mockCatalogService.get(), "stream_querydb_2");
  generateTestTables(g_mockCatalogService.get(), "stream_triggerdb");
  generateTestStables(g_mockCatalogService.get(), "stream_triggerdb");
  generateTestTables(g_mockCatalogService.get(), "stream_triggerdb_2");
  generateTestStables(g_mockCatalogService.get(), "stream_triggerdb_2");
  generateTestTables(g_mockCatalogService.get(), "stream_outdb");
  generateTestStables(g_mockCatalogService.get(), "stream_outdb");

  mcs->createDatabase("interp_single_vg");
  generateSingleVgroupInterpStable(g_mockCatalogService.get(),
                                   "interp_single_vg");
}

}  // namespace

int32_t __catalogGetHandle(const char* clusterId, struct SCatalog** catalogHandle) { return 0; }

int32_t __catalogGetTableMeta(struct SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName,
                              STableMeta** pTableMeta) {
  return g_mockCatalogService->catalogGetTableMeta(pTableName, pTableMeta);
}

int32_t __catalogGetCachedTableMeta(SCatalog* pCtg, const SName* pTableName, STableMeta** pTableMeta) {
  return g_mockCatalogService->catalogGetTableMeta(pTableName, pTableMeta, true);
}

int32_t __catalogGetTableHashVgroup(struct SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName,
                                    SVgroupInfo* vgInfo) {
  return g_mockCatalogService->catalogGetTableHashVgroup(pTableName, vgInfo);
}

int32_t __catalogGetCachedTableHashVgroup(SCatalog* pCtg, const SName* pTableName, SVgroupInfo* pVgroup, bool* exists) {
  int32_t code = g_mockCatalogService->catalogGetTableHashVgroup(pTableName, pVgroup, true);
  *exists = 0 != pVgroup->vgId;
  return code;
}

int32_t __catalogGetCachedTableVgMeta(SCatalog* pCtg, const SName* pTableName, SVgroupInfo* pVgroup,
                                      STableMeta** pTableMeta) {
  int32_t code = g_mockCatalogService->catalogGetTableMeta(pTableName, pTableMeta, true);
  if (code) return code;
  code = g_mockCatalogService->catalogGetTableHashVgroup(pTableName, pVgroup, true);
  return code;
}

int32_t __catalogGetTableDistVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName,
                                    SArray** pVgList) {
  return g_mockCatalogService->catalogGetTableDistVgInfo(pTableName, pVgList);
}

int32_t __catalogGetDBVgVersion(SCatalog* pCtg, const char* dbFName, int32_t* version, int64_t* dbId, int32_t* tableNum,
                                int64_t* stateTs) {
  SDbInfo info = {};
  int32_t code = g_mockCatalogService->catalogGetDBInfo(dbFName, &info);
  if (version) *version = info.vgVer;
  if (dbId) *dbId = info.dbId;
  if (tableNum) *tableNum = 0;
  if (stateTs) *stateTs = 0;
  return code;
}

int32_t __catalogGetDBVgList(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, SArray** pVgList) {
  return g_mockCatalogService->catalogGetDBVgList(dbFName, pVgList);
}

int32_t __catalogGetDBCfg(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, SDbCfgInfo* pDbCfg) {
  return g_mockCatalogService->catalogGetDBCfg(dbFName, pDbCfg);
}

int32_t __catalogChkAuth(SCatalog* pCtg, SRequestConnInfo* pConn, SUserAuthInfo *pAuth, SUserAuthRes* pRes) {
  return g_mockCatalogService->catalogCheckAuth(pAuth, pRes);
}

int32_t __catalogChkAuthFromCache(SCatalog* pCtg, SUserAuthInfo *pAuth, SUserAuthRes* pRes, SUserAuthRsp* pRsp) {
  pRsp->exists = 1;
  return g_mockCatalogService->catalogCheckAuth(pAuth, pRes);
}

int32_t __catalogGetUdfInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* funcName, SFuncInfo* pInfo) {
  return g_mockCatalogService->catalogGetUdfInfo(funcName, pInfo);
}

int32_t __catalogRefreshGetTableMeta(SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName,
                                     STableMeta** pTableMeta, int32_t isSTable) {
  return g_mockCatalogService->catalogGetTableMeta(pTableName, pTableMeta);
}

int32_t __catalogRemoveTableMeta(SCatalog* pCtg, SName* pTableName) { return 0; }

int32_t mockVstRefsSync(SCatalog*, SRequestConnInfo*, const SCatalogReq* req,
                        SArray** refs) {
  SMetaData meta = {};
  int32_t code = g_mockCatalogService->catalogGetAllMeta(req, &meta);
  for (size_t i = 0; !code && i < taosArrayGetSize(meta.pVStbRefDbs); ++i) {
    const auto* res = static_cast<const SMetaRes*>(
        taosArrayGet(meta.pVStbRefDbs, i));
    code = res->code;
  }
  if (!code) {
    *refs = meta.pVStbRefDbs;
    meta.pVStbRefDbs = nullptr;
  }
  catalogFreeMetaData(&meta);
  return code;
}

int32_t __catalogRemoveTableRelatedMeta(SCatalog* pCtg, SName* pTableName) { return 0; }

int32_t __catalogRemoveViewMeta(SCatalog* pCtg, SName* pTableName) { return 0; }

int32_t __catalogGetTableIndex(SCatalog* pCtg, void* pTrans, const SEpSet* pMgmtEps, const SName* pName,
                               SArray** pRes) {
  return g_mockCatalogService->catalogGetTableIndex(pName, pRes);
}

int32_t __catalogGetDnodeList(SCatalog* pCatalog, SRequestConnInfo* pConn, SArray** pDnodeList) {
  return g_mockCatalogService->catalogGetDnodeList(pDnodeList);
}

int32_t __catalogRefreshGetTableCfg(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName,
                                    STableCfg** pCfg) {
  *pCfg = (STableCfg*)taosMemoryCalloc(1, sizeof(STableCfg));
  return 0;
}

int32_t __catalogGetUserAuth(SCatalog* pCtg, SRequestConnInfo* pConn, const char* user, SGetUserAuthRsp* pRsp) {
  memset(pRsp, 0, sizeof(*pRsp));
  tstrncpy(pRsp->user, user, TSDB_USER_LEN);
  pRsp->superAuth = 1;
  pRsp->sysInfo = 1;
  pRsp->enable = 1;
  memset(&pRsp->sysPrivs, 0xFF, sizeof(pRsp->sysPrivs));
  return 0;
}

// RENAME COLUMN / RENAME TAG on a normal / virtual-normal table asks the mnode
// whether any privilege rule references the renamed column (checkColRefByPriv).
// The parser unit-test harness has no mnode round trip, so this stub stands in for
// the mnode's answer. It defaults to "no rule references the column", i.e. the
// rename is allowed; a test that needs the RESTRICT rejection to travel back up
// through translate() overrides the answer with mockChkColRefByPrivCode().
static int32_t g_chkColRefByPrivCode = TSDB_CODE_SUCCESS;

void mockChkColRefByPrivCode(int32_t code) { g_chkColRefByPrivCode = code; }

int32_t __catalogChkColRefByPriv(SCatalog* pCtg, SRequestConnInfo* pConn, const char* tbFName, col_id_t colId,
                                 const char* colName) {
  return g_chkColRefByPrivCode;
}

// Full-database scans of vnode-backed system tables refresh the system
// database vgroup cache before planning. The parser unit-test harness has no
// real catalog cache, so this stub accepts the refresh and the subsequent
// catalogGetDBVgList call serves the mock catalog's vgroups.
int32_t __catalogRefreshSysDbVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName) {
  return TSDB_CODE_SUCCESS;
}

void initMetaDataEnv() {
  g_mockCatalogService.reset(new MockCatalogService());

  static Stub stub;
  stub.set(catalogGetHandle, __catalogGetHandle);
  stub.set(catalogGetTableMeta, __catalogGetTableMeta);
  stub.set(catalogGetCachedTableMeta, __catalogGetCachedTableMeta);
  stub.set(catalogGetSTableMeta, __catalogGetTableMeta);
  stub.set(catalogGetCachedSTableMeta, __catalogGetCachedTableMeta);
  stub.set(catalogGetTableHashVgroup, __catalogGetTableHashVgroup);
  stub.set(catalogGetCachedTableHashVgroup, __catalogGetCachedTableHashVgroup);
  stub.set(catalogGetCachedTableVgMeta, __catalogGetCachedTableVgMeta);
  stub.set(catalogGetTableDistVgInfo, __catalogGetTableDistVgInfo);
  stub.set(catalogGetDBVgVersion, __catalogGetDBVgVersion);
  stub.set(catalogGetDBVgList, __catalogGetDBVgList);
  stub.set(catalogGetDBCfg, __catalogGetDBCfg);
  stub.set(catalogChkAuth, __catalogChkAuth);
  stub.set(catalogChkAuthFromCache, __catalogChkAuthFromCache);
  stub.set(catalogChkColRefByPriv, __catalogChkColRefByPriv);
  stub.set(catalogRefreshSysDbVgInfo, __catalogRefreshSysDbVgInfo);
  stub.set(catalogGetUdfInfo, __catalogGetUdfInfo);
  stub.set(catalogRefreshGetTableMeta, __catalogRefreshGetTableMeta);
  stub.set(catalogGetVStbRefsSync, mockVstRefsSync);
  stub.set(catalogRemoveTableMeta, __catalogRemoveTableMeta);
  stub.set(catalogRemoveTableRelatedMeta, __catalogRemoveTableRelatedMeta);
  stub.set(catalogRemoveViewMeta, __catalogRemoveViewMeta);
  stub.set(catalogGetTableIndex, __catalogGetTableIndex);
  stub.set(catalogGetDnodeList, __catalogGetDnodeList);
  stub.set(catalogRefreshGetTableCfg, __catalogRefreshGetTableCfg);
  stub.set(catalogGetUserAuth, __catalogGetUserAuth);
}

void generateMetaData() {
  generateDatabases(g_mockCatalogService.get());
  generateInformationSchema(g_mockCatalogService.get());
  generatePerformanceSchema(g_mockCatalogService.get());
  generateFunctions(g_mockCatalogService.get());
  generateDnodes(g_mockCatalogService.get());
  g_mockCatalogService
      ->createTableBuilder("test", "v_stream_t2",
                           TSDB_VIRTUAL_NORMAL_TABLE, 3)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .addColumn("c3", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
}

void destroyMetaDataEnv() { g_mockCatalogService.reset(); }
