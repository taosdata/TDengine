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

#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "osAtomic.h"
#include "osSleep.h"
#include "taos.h"
#include "taoserror.h"

#define CHECK_OR_RETURN(condition, ...)                    \
  do {                                                     \
    if (!(condition)) {                                    \
      fprintf(stderr, "check failed at %s:%d: ", __FILE__, \
              __LINE__);                                   \
      fprintf(stderr, __VA_ARGS__);                        \
      fprintf(stderr, "\n");                               \
      return -1;                                           \
    }                                                      \
  } while (0)

enum {
  TOKEN_POLL_TIMEOUT_MS = 1000,
  TOKEN_POLL_ATTEMPTS = 60,
  TOKEN_REBALANCE_WAIT_SECONDS = 5,
  TOKEN_STRING_CAPACITY = 128,
  TOKEN_TOPIC_CAPACITY = 256,
};

typedef struct {
  void*   cursor;
  int32_t cursor_len;
  int32_t vg_id;
  int64_t int_value;
  char    topic[TOKEN_TOPIC_CAPACITY];
  char    string_value[TOKEN_STRING_CAPACITY];
} SCursorRecord;

static int32_t execSql(TAOS* conn, const char* sql) {
  TAOS_RES* result = taos_query(conn, sql);
  int32_t  code = taos_errno(result);
  if (code != 0) {
    fprintf(stderr, "sql failed: %s, code:%d(%s)\n", sql, code,
            taos_errstr(result));
  }
  taos_free_result(result);
  return code;
}

static int32_t execSqlOrFail(TAOS* conn, const char* sql) {
  int32_t code = execSql(conn, sql);
  CHECK_OR_RETURN(code == 0, "sql failed: %s, code:%d(%s)", sql, code,
                  taos_errstr(NULL));
  return 0;
}

static int32_t dropTopicWithRetry(TAOS* conn, const char* topic) {
  char sql[256] = {0};
  snprintf(sql, sizeof(sql), "drop topic if exists %s", topic);
  int32_t code = 0;
  for (int32_t attempt = 0; attempt < 12; ++attempt) {
    code = execSql(conn, sql);
    if (code == 0) {
      return 0;
    }
    if (code != TSDB_CODE_MND_TOPIC_SUBSCRIBED) {
      return code;
    }
    taosSsleep(TOKEN_REBALANCE_WAIT_SECONDS);
  }
  return code;
}

static tmq_t* createConsumerList(const char* group_id,
                                 const char* const* topics_to_subscribe,
                                 int32_t topic_count, bool snapshot) {
  tmq_conf_t* conf = tmq_conf_new();
  if (conf == NULL) {
    fprintf(stderr, "failed to create consumer config\n");
    return NULL;
  }

  tmq_conf_res_t rc = tmq_conf_set(conf, "group.id", group_id);
  if (rc != TMQ_CONF_OK) {
    fprintf(stderr, "failed to set group.id\n");
    goto _error;
  }
  rc = tmq_conf_set(conf, "td.connect.user", "root");
  if (rc != TMQ_CONF_OK) {
    fprintf(stderr, "failed to set user\n");
    goto _error;
  }
  rc = tmq_conf_set(conf, "td.connect.pass", "taosdata");
  if (rc != TMQ_CONF_OK) {
    fprintf(stderr, "failed to set password\n");
    goto _error;
  }
  rc = tmq_conf_set(conf, "enable.auto.commit", "false");
  if (rc != TMQ_CONF_OK) {
    fprintf(stderr, "failed to disable auto commit\n");
    goto _error;
  }
  rc = tmq_conf_set(conf, "auto.offset.reset", "earliest");
  if (rc != TMQ_CONF_OK) {
    fprintf(stderr, "failed to set offset reset\n");
    goto _error;
  }
  rc = tmq_conf_set(conf, "min.poll.rows", "1");
  if (rc != TMQ_CONF_OK) {
    fprintf(stderr, "failed to set min poll rows\n");
    goto _error;
  }
  rc = tmq_conf_set(conf, "experimental.snapshot.enable",
                    snapshot ? "true" : "false");
  if (rc != TMQ_CONF_OK) {
    fprintf(stderr, "failed to set snapshot mode\n");
    goto _error;
  }

  tmq_t* consumer = tmq_consumer_new(conf, NULL, 0);
  tmq_conf_destroy(conf);
  if (consumer == NULL) {
    fprintf(stderr, "failed to create consumer: %s\n", taos_errstr(NULL));
    return NULL;
  }

  tmq_list_t* topics = tmq_list_new();
  if (topics == NULL) {
    fprintf(stderr, "failed to create topic list\n");
    goto _close_consumer;
  }
  int32_t code = 0;
  for (int32_t i = 0; i < topic_count && code == 0; ++i) {
    code = tmq_list_append(topics, topics_to_subscribe[i]);
  }
  if (code == 0) {
    code = tmq_subscribe(consumer, topics);
  }
  tmq_list_destroy(topics);
  if (code != 0) {
    fprintf(stderr, "failed to subscribe topics, code:%d(%s)\n", code,
            tmq_err2str(code));
    (void)tmq_consumer_close(consumer);
    return NULL;
  }
  return consumer;

_close_consumer:
  (void)tmq_consumer_close(consumer);
  return NULL;
_error:
  tmq_conf_destroy(conf);
  return NULL;
}

static tmq_t* createConsumer(const char* group_id, const char* topic,
                             bool snapshot) {
  const char* topics[] = {topic};
  return createConsumerList(group_id, topics, 1, snapshot);
}

static int32_t exportRecord(tmq_t* consumer, TAOS_RES* result,
                            bool string_value, SCursorRecord* record) {
  memset(record, 0, sizeof(*record));
  record->vg_id = tmq_get_vgroup_id(result);
  const char* result_topic = tmq_get_topic_name(result);
  CHECK_OR_RETURN(result_topic != NULL, "result has no topic name");
  snprintf(record->topic, sizeof(record->topic), "%s", result_topic);

  TAOS_ROW row = taos_fetch_row(result);
  CHECK_OR_RETURN(row != NULL, "result has no row");
  int32_t* lengths = taos_fetch_lengths(result);
  CHECK_OR_RETURN(lengths != NULL, "failed to fetch result lengths");
  if (string_value) {
    int32_t len = lengths[1];
    CHECK_OR_RETURN(len > 0 && len < (int32_t)sizeof(record->string_value),
                    "invalid snapshot primary key length:%d", len);
    memcpy(record->string_value, row[1], len);
    record->string_value[len] = '\0';
  } else {
    CHECK_OR_RETURN(row[1] != NULL, "integer value is null");
    record->int_value = *(int64_t*)row[1];
  }

  int32_t code = tmq_get_commit_cursor(consumer, result, &record->cursor,
                                      &record->cursor_len);
  CHECK_OR_RETURN(code == 0, "failed to export cursor, code:%d(%s)", code,
                  tmq_err2str(code));
  CHECK_OR_RETURN(record->cursor_len > 0 &&
                      record->cursor_len <= TMQ_COMMIT_CURSOR_MAX_LEN,
                  "invalid cursor length:%d", record->cursor_len);
  return 0;
}

static void freeRecord(SCursorRecord* record) {
  if (record != NULL) {
    tmq_free_commit_cursor(record->cursor);
    memset(record, 0, sizeof(*record));
  }
}

static int32_t pollRecord(tmq_t* consumer, bool string_value,
                          SCursorRecord* record) {
  for (int32_t attempt = 0; attempt < TOKEN_POLL_ATTEMPTS; ++attempt) {
    TAOS_RES* result =
        tmq_consumer_poll(consumer, TOKEN_POLL_TIMEOUT_MS);
    if (result == NULL) {
      if (taos_errno(NULL) == TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
        fprintf(stderr, "consumer was cleared while polling\n");
        return -1;
      }
      continue;
    }

    tmq_res_t type = tmq_get_res_type(result);
    if (type != TMQ_RES_DATA && type != TMQ_RES_RAWDATA) {
      taos_free_result(result);
      continue;
    }

    int32_t code = exportRecord(consumer, result, string_value, record);
    taos_free_result(result);
    if (code != 0) {
      freeRecord(record);
      return code;
    }
    return 0;
  }
  fprintf(stderr, "timed out waiting for a TMQ data result\n");
  return -1;
}

static int32_t pollNoData(tmq_t* consumer, int32_t timeout_ms) {
  for (int32_t attempt = 0; attempt < TOKEN_POLL_ATTEMPTS; ++attempt) {
    TAOS_RES* result = tmq_consumer_poll(consumer, timeout_ms);
    if (result == NULL) {
      return 0;
    }
    tmq_res_t type = tmq_get_res_type(result);
    taos_free_result(result);
    if (type == TMQ_RES_DATA || type == TMQ_RES_RAWDATA) {
      fprintf(stderr, "unexpected data after cursor commit\n");
      return -1;
    }
  }
  fprintf(stderr, "no-data check exhausted before observing a poll timeout\n");
  return -1;
}

static int32_t prepareWalFixture(TAOS* conn) {
  CHECK_OR_RETURN(dropTopicWithRetry(conn, "topic_wal") == 0,
                  "failed to drop topic");
  CHECK_OR_RETURN(
      execSqlOrFail(conn, "drop database if exists tmq_commit_cursor_wal") ==
          0,
      "failed to drop database");
  CHECK_OR_RETURN(
      execSqlOrFail(
          conn,
          "create database tmq_commit_cursor_wal vgroups 1 "
          "wal_retention_period 3600") == 0,
      "failed to create database");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create table tmq_commit_cursor_wal.ct "
                    "(ts timestamp, c1 bigint)") == 0,
      "failed to create table");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create topic topic_wal as "
                    "select ts, c1 from tmq_commit_cursor_wal.ct") == 0,
      "failed to create topic");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "insert into tmq_commit_cursor_wal.ct "
                    "values (1700000000000, 1)") == 0,
      "failed to insert first row");
  return 0;
}

static int32_t commitRecord(tmq_t* consumer, const SCursorRecord* record) {
  int32_t code =
      tmq_commit_cursor_sync(consumer, record->cursor, record->cursor_len);
  CHECK_OR_RETURN(code == 0, "cursor commit failed, code:%d(%s)", code,
                  tmq_err2str(code));
  return 0;
}

static int32_t runWalRollbackCase(TAOS* conn) {
  printf("[case] WAL forward/backward checkpoint\n");
  CHECK_OR_RETURN(prepareWalFixture(conn) == 0, "failed to prepare WAL case");

  SCursorRecord a1 = {0};
  SCursorRecord a2 = {0};
  tmq_t* consumer = createConsumer("cursor_wal_group", "topic_wal", false);
  CHECK_OR_RETURN(consumer != NULL, "failed to build WAL consumer");
  CHECK_OR_RETURN(pollRecord(consumer, false, &a1) == 0,
                  "failed to poll A1");
  CHECK_OR_RETURN(a1.int_value == 1, "A1 value:%" PRId64,
                  a1.int_value);

  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "insert into tmq_commit_cursor_wal.ct "
                    "values (1700000000001, 2)") == 0,
      "failed to insert second row");
  CHECK_OR_RETURN(execSqlOrFail(conn,
                                "flush database tmq_commit_cursor_wal") == 0,
                  "failed to flush database");
  CHECK_OR_RETURN(pollRecord(consumer, false, &a2) == 0,
                  "failed to poll A2");
  CHECK_OR_RETURN(a2.int_value == 2, "A2 value:%" PRId64,
                  a2.int_value);

  int64_t position_before = tmq_position(consumer, "topic_wal", a1.vg_id);
  CHECK_OR_RETURN(commitRecord(consumer, &a2) == 0,
                  "failed to commit A2");
  CHECK_OR_RETURN(commitRecord(consumer, &a1) == 0,
                  "failed to commit A1");
  CHECK_OR_RETURN(tmq_position(consumer, "topic_wal", a1.vg_id) ==
                      position_before,
                  "cursor commit changed poll position");
  CHECK_OR_RETURN(pollNoData(consumer, 1000) == 0,
                  "poll position changed after backward commit");
  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close WAL consumer");
  taosSsleep(TOKEN_REBALANCE_WAIT_SECONDS);

  consumer = createConsumer("cursor_wal_group", "topic_wal", false);
  CHECK_OR_RETURN(consumer != NULL, "failed to rebuild WAL consumer");
  int32_t stale =
      tmq_commit_cursor_sync(consumer, a1.cursor, a1.cursor_len);
  CHECK_OR_RETURN(stale == TSDB_CODE_TMQ_COMMIT_CURSOR_STALE,
                  "old cursor was not rejected as stale, code:%d(%s)", stale,
                  tmq_err2str(stale));

  SCursorRecord replay = {0};
  CHECK_OR_RETURN(pollRecord(consumer, false, &replay) == 0,
                  "failed to poll replay");
  CHECK_OR_RETURN(replay.int_value == 2,
                  "expected A2 replay, got:%" PRId64, replay.int_value);
  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close rebuilt consumer");

  freeRecord(&replay);
  freeRecord(&a2);
  freeRecord(&a1);
  return 0;
}

static int32_t runBatchCursorCase(TAOS* conn) {
  printf("[case] batch cursor commit\n");
  CHECK_OR_RETURN(prepareWalFixture(conn) == 0,
                  "failed to prepare batch cursor case");

  SCursorRecord a1 = {0};
  SCursorRecord a2 = {0};
  tmq_t* consumer = createConsumer("cursor_batch_group", "topic_wal", false);
  CHECK_OR_RETURN(consumer != NULL, "failed to build batch cursor consumer");
  CHECK_OR_RETURN(pollRecord(consumer, false, &a1) == 0,
                  "failed to poll batch A1");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "insert into tmq_commit_cursor_wal.ct "
                    "values (1700000000001, 2)") == 0,
      "failed to insert batch A2");
  CHECK_OR_RETURN(execSqlOrFail(conn,
                                "flush database tmq_commit_cursor_wal") == 0,
                  "failed to flush batch database");
  CHECK_OR_RETURN(pollRecord(consumer, false, &a2) == 0,
                  "failed to poll batch A2");

  // Submit the same checkpoint twice so recovery is independent of server apply order.
  const void* cursors[] = {a1.cursor, a1.cursor};
  int32_t cursorLens[] = {a1.cursor_len, a1.cursor_len};
  int64_t position_before = tmq_position(consumer, a2.topic, a2.vg_id);
  int32_t code =
      tmq_commit_cursors_sync(consumer, cursors, cursorLens, 2);
  CHECK_OR_RETURN(code == 0, "batch cursor commit failed:%d(%s)", code,
                  tmq_err2str(code));
  CHECK_OR_RETURN(tmq_position(consumer, a2.topic, a2.vg_id) ==
                      position_before,
                  "batch cursor commit changed poll position");
  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close batch cursor consumer");
  taosSsleep(TOKEN_REBALANCE_WAIT_SECONDS);

  consumer = createConsumer("cursor_batch_group", "topic_wal", false);
  CHECK_OR_RETURN(consumer != NULL, "failed to rebuild batch cursor consumer");
  SCursorRecord replay = {0};
  CHECK_OR_RETURN(pollRecord(consumer, false, &replay) == 0,
                  "failed to poll batch replay");
  CHECK_OR_RETURN(replay.int_value == 2,
                  "expected batch A2 replay, got:%" PRId64,
                  replay.int_value);
  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close rebuilt batch consumer");

  freeRecord(&replay);
  freeRecord(&a2);
  freeRecord(&a1);
  return 0;
}

static int32_t prepareSnapshotFixture(TAOS* conn) {
  CHECK_OR_RETURN(
      dropTopicWithRetry(conn, "topic_snapshot") == 0,
      "failed to drop snapshot topic");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "drop database if exists tmq_commit_cursor_snapshot") == 0,
      "failed to drop snapshot database");
  CHECK_OR_RETURN(
      execSqlOrFail(
          conn,
          "create database tmq_commit_cursor_snapshot vgroups 1 "
          "wal_retention_period 3600") == 0,
      "failed to create snapshot database");
  CHECK_OR_RETURN(
      execSqlOrFail(
          conn,
          "create table tmq_commit_cursor_snapshot.pk "
          "(ts timestamp, id varchar(32) primary key, v int)") == 0,
      "failed to create primary-key table");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "insert into tmq_commit_cursor_snapshot.pk values "
                    "(1700000000100, 'device-alpha', 11)") == 0,
      "failed to insert snapshot row");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create topic topic_snapshot as "
                    "select * from tmq_commit_cursor_snapshot.pk") == 0,
      "failed to create snapshot topic");
  return 0;
}

static int32_t runSnapshotCase(TAOS* conn) {
  printf("[case] snapshot variable primary key\n");
  CHECK_OR_RETURN(prepareSnapshotFixture(conn) == 0,
                  "failed to prepare snapshot case");

  SCursorRecord snapshot = {0};
  tmq_t* consumer =
      createConsumer("cursor_snapshot_group", "topic_snapshot", true);
  CHECK_OR_RETURN(consumer != NULL, "failed to build snapshot consumer");
  CHECK_OR_RETURN(pollRecord(consumer, true, &snapshot) == 0,
                  "failed to poll snapshot row");
  CHECK_OR_RETURN(strcmp(snapshot.string_value, "device-alpha") == 0,
                  "unexpected snapshot primary key:%s",
                  snapshot.string_value);
  CHECK_OR_RETURN(commitRecord(consumer, &snapshot) == 0,
                  "failed to commit snapshot cursor");
  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close snapshot consumer");
  taosSsleep(TOKEN_REBALANCE_WAIT_SECONDS);

  consumer = createConsumer("cursor_snapshot_group", "topic_snapshot", true);
  CHECK_OR_RETURN(consumer != NULL, "failed to rebuild snapshot consumer");
  CHECK_OR_RETURN(pollNoData(consumer, 1000) == 0,
                  "committed snapshot row was replayed");
  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close rebuilt snapshot consumer");

  freeRecord(&snapshot);
  return 0;
}

static int32_t prepareTopicScopeFixture(TAOS* conn) {
  CHECK_OR_RETURN(dropTopicWithRetry(conn, "topic_scope_a") == 0,
                  "failed to drop scope topic A");
  CHECK_OR_RETURN(dropTopicWithRetry(conn, "topic_scope_b") == 0,
                  "failed to drop scope topic B");
  CHECK_OR_RETURN(
      execSqlOrFail(conn, "drop database if exists tmq_commit_cursor_scope") ==
          0,
      "failed to drop scope database");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create database tmq_commit_cursor_scope vgroups 1 "
                    "wal_retention_period 3600") == 0,
      "failed to create scope database");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create table tmq_commit_cursor_scope.ct "
                    "(ts timestamp, c1 bigint)") == 0,
      "failed to create scope table");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create topic topic_scope_a as select ts, c1 "
                    "from tmq_commit_cursor_scope.ct") == 0,
      "failed to create scope topic A");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create topic topic_scope_b as select ts, c1 "
                    "from tmq_commit_cursor_scope.ct") == 0,
      "failed to create scope topic B");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "insert into tmq_commit_cursor_scope.ct "
                    "values (1700000000200, 1)") == 0,
      "failed to insert scope row");
  return 0;
}

static int32_t collectTopicScopedRecords(tmq_t* consumer, SCursorRecord* a,
                                         SCursorRecord* b) {
  bool found_a = false;
  bool found_b = false;
  for (int32_t attempt = 0; attempt < 20; ++attempt) {
    SCursorRecord current = {0};
    CHECK_OR_RETURN(pollRecord(consumer, false, &current) == 0,
                    "failed to poll scoped record");
    if (!found_a && strcmp(current.topic, "topic_scope_a") == 0) {
      *a = current;
      found_a = true;
    } else if (!found_b && strcmp(current.topic, "topic_scope_b") == 0) {
      *b = current;
      found_b = true;
    } else {
      freeRecord(&current);
    }
    if (found_a && found_b) {
      return 0;
    }
  }
  return -1;
}

static int32_t runTopicIsolationCase(TAOS* conn) {
  printf("[case] same-vgroup topic isolation\n");
  CHECK_OR_RETURN(prepareTopicScopeFixture(conn) == 0,
                  "failed to prepare topic isolation case");

  const char* topics[] = {"topic_scope_a", "topic_scope_b"};
  tmq_t* consumer =
      createConsumerList("cursor_topic_scope_group", topics, 2, false);
  CHECK_OR_RETURN(consumer != NULL, "failed to build topic-scope consumer");

  SCursorRecord a = {0};
  SCursorRecord b = {0};
  CHECK_OR_RETURN(collectTopicScopedRecords(consumer, &a, &b) == 0,
                  "failed to collect both same-vgroup topics");
  CHECK_OR_RETURN(a.vg_id == b.vg_id, "topics used different vgroups");

  int64_t committed_before =
      tmq_committed(consumer, "topic_scope_b", b.vg_id);
  int64_t position_before =
      tmq_position(consumer, "topic_scope_b", b.vg_id);
  CHECK_OR_RETURN(commitRecord(consumer, &a) == 0,
                  "failed to commit topic A cursor");
  CHECK_OR_RETURN(tmq_committed(consumer, "topic_scope_b", b.vg_id) ==
                      committed_before,
                  "topic A commit changed topic B checkpoint");
  CHECK_OR_RETURN(tmq_position(consumer, "topic_scope_b", b.vg_id) ==
                      position_before,
                  "topic A commit changed topic B poll position");

  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close topic-scope consumer");
  freeRecord(&b);
  freeRecord(&a);
  return 0;
}

static int32_t prepareVgroupScopeFixture(TAOS* conn) {
  CHECK_OR_RETURN(dropTopicWithRetry(conn, "topic_vg_scope") == 0,
                  "failed to drop vgroup topic");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "drop database if exists tmq_commit_cursor_vg_scope") == 0,
      "failed to drop vgroup database");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create database tmq_commit_cursor_vg_scope vgroups 2 "
                    "wal_retention_period 3600") == 0,
      "failed to create vgroup database");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create stable tmq_commit_cursor_vg_scope.stb "
                    "(ts timestamp, c1 bigint) tags(t int)") == 0,
      "failed to create vgroup stable");

  char create_sql[4096] = {0};
  char insert_sql[4096] = {0};
  int32_t create_len = snprintf(create_sql, sizeof(create_sql), "create table");
  int32_t insert_len = snprintf(insert_sql, sizeof(insert_sql), "insert into");
  for (int32_t i = 0; i < 24; ++i) {
    create_len += snprintf(create_sql + create_len,
                           sizeof(create_sql) - create_len,
                           " tmq_commit_cursor_vg_scope.ct%d using "
                           "tmq_commit_cursor_vg_scope.stb tags(%d)",
                           i, i);
    insert_len += snprintf(insert_sql + insert_len,
                           sizeof(insert_sql) - insert_len,
                           " tmq_commit_cursor_vg_scope.ct%d "
                           "values (1700000001000, %d)",
                           i, i + 1);
    CHECK_OR_RETURN(create_len > 0 &&
                        create_len < (int32_t)sizeof(create_sql) &&
                        insert_len > 0 &&
                        insert_len < (int32_t)sizeof(insert_sql),
                    "vgroup fixture SQL overflow");
  }
  CHECK_OR_RETURN(execSqlOrFail(conn, create_sql) == 0,
                  "failed to create vgroup child tables");
  CHECK_OR_RETURN(execSqlOrFail(conn, insert_sql) == 0,
                  "failed to insert vgroup rows");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "create topic topic_vg_scope as select ts, c1 "
                    "from tmq_commit_cursor_vg_scope.stb") == 0,
      "failed to create vgroup topic");
  return 0;
}

static int32_t collectDistinctVgroups(tmq_t* consumer, SCursorRecord* first,
                                      SCursorRecord* second) {
  bool found_first = false;
  for (int32_t attempt = 0; attempt < 60; ++attempt) {
    SCursorRecord current = {0};
    CHECK_OR_RETURN(pollRecord(consumer, false, &current) == 0,
                    "failed to poll vgroup record");
    if (!found_first) {
      *first = current;
      found_first = true;
    } else if (current.vg_id != first->vg_id) {
      *second = current;
      return 0;
    } else {
      freeRecord(&current);
    }
  }
  return -1;
}

static int32_t runVgroupIsolationCase(TAOS* conn) {
  printf("[case] multi-vgroup checkpoint isolation\n");
  CHECK_OR_RETURN(prepareVgroupScopeFixture(conn) == 0,
                  "failed to prepare vgroup isolation case");

  tmq_t* consumer =
      createConsumer("cursor_vg_scope_group", "topic_vg_scope", false);
  CHECK_OR_RETURN(consumer != NULL, "failed to build vgroup-scope consumer");

  SCursorRecord a = {0};
  SCursorRecord b = {0};
  CHECK_OR_RETURN(collectDistinctVgroups(consumer, &a, &b) == 0,
                  "failed to collect records from two vgroups");

  int64_t committed_before = tmq_committed(consumer, "topic_vg_scope", b.vg_id);
  int64_t position_before = tmq_position(consumer, "topic_vg_scope", b.vg_id);
  CHECK_OR_RETURN(commitRecord(consumer, &a) == 0,
                  "failed to commit first vgroup cursor");
  CHECK_OR_RETURN(tmq_committed(consumer, "topic_vg_scope", b.vg_id) ==
                      committed_before,
                  "vgroup A commit changed vgroup B checkpoint");
  CHECK_OR_RETURN(tmq_position(consumer, "topic_vg_scope", b.vg_id) ==
                      position_before,
                  "vgroup A commit changed vgroup B poll position");

  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close vgroup-scope consumer");
  freeRecord(&b);
  freeRecord(&a);
  return 0;
}

typedef struct {
  int32_t completed;
  int32_t code;
  int32_t close_code;
} TAsyncCloseState;

static void cursorCloseCallback(tmq_t* consumer, int32_t code, void* param) {
  TAsyncCloseState* state = (TAsyncCloseState*)param;
  state->code = code;
  state->close_code = tmq_consumer_close(consumer);
  (void)atomic_add_fetch_32(&state->completed, 1);
}

static int32_t waitForCallbacks(TAsyncCloseState* state) {
  for (int32_t i = 0; i < 600; ++i) {
    if (atomic_load_32(&state->completed) != 0) {
      return 0;
    }
    taosMsleep(50);
  }
  return -1;
}

static int32_t runCallbackCloseCase(TAOS* conn) {
  printf("[case] close from async commit callback\n");
  CHECK_OR_RETURN(prepareWalFixture(conn) == 0,
                  "failed to prepare callback-close case");

  SCursorRecord a1 = {0};
  SCursorRecord a2 = {0};
  tmq_t* consumer =
      createConsumer("cursor_callback_close_group", "topic_wal", false);
  CHECK_OR_RETURN(consumer != NULL, "failed to build callback-close consumer");
  CHECK_OR_RETURN(pollRecord(consumer, false, &a1) == 0,
                  "failed to poll callback-close A1");
  CHECK_OR_RETURN(
      execSqlOrFail(conn,
                    "insert into tmq_commit_cursor_wal.ct "
                    "values (1700000000001, 2)") == 0,
      "failed to insert callback-close A2");
  CHECK_OR_RETURN(execSqlOrFail(conn,
                                "flush database tmq_commit_cursor_wal") == 0,
                  "failed to flush callback-close database");
  CHECK_OR_RETURN(pollRecord(consumer, false, &a2) == 0,
                  "failed to poll callback-close A2");

  TAsyncCloseState* state =
      (TAsyncCloseState*)calloc(1, sizeof(*state));
  CHECK_OR_RETURN(state != NULL, "failed to allocate callback state");
  state->close_code = TSDB_CODE_INVALID_PARA;
  const void* cursors[] = {a1.cursor, a2.cursor};
  int32_t cursorLens[] = {a1.cursor_len, a2.cursor_len};
  int32_t code = tmq_commit_cursors_async(consumer, cursors, cursorLens, 2, cursorCloseCallback, state);
  CHECK_OR_RETURN(code == 0, "async cursor batch rejected:%d(%s)", code, tmq_err2str(code));

  CHECK_OR_RETURN(waitForCallbacks(state) == 0, "async batch callback did not complete");
  CHECK_OR_RETURN(state->close_code == 0, "close callback returned:%d(%s)",
                  state->close_code, tmq_err2str(state->close_code));
  CHECK_OR_RETURN(state->code == 0, "commit callback code:%d(%s)",
                  state->code, tmq_err2str(state->code));

  free(state);
  freeRecord(&a2);
  freeRecord(&a1);
  return 0;
}

static int32_t runMalformedTokenCase(TAOS* conn) {
  printf("[case] malformed cursor rejection\n");
  tmq_t* consumer = createConsumer("cursor_invalid_group", "topic_wal", false);
  CHECK_OR_RETURN(consumer != NULL, "failed to build malformed-cursor consumer");

  const char invalid[] = "not-a-valid-cursor";
  int32_t code =
      tmq_commit_cursor_sync(consumer, invalid, (int32_t)strlen(invalid));
  CHECK_OR_RETURN(code == TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID,
                  "malformed cursor returned code:%d(%s)", code,
                  tmq_err2str(code));
  CHECK_OR_RETURN(tmq_consumer_close(consumer) == 0,
                  "failed to close malformed-cursor consumer");
  return 0;
}

static void cleanup(TAOS* conn) {
  taosSsleep(TOKEN_REBALANCE_WAIT_SECONDS);
  (void)dropTopicWithRetry(conn, "topic_wal");
  (void)dropTopicWithRetry(conn, "topic_snapshot");
  (void)dropTopicWithRetry(conn, "topic_scope_a");
  (void)dropTopicWithRetry(conn, "topic_scope_b");
  (void)dropTopicWithRetry(conn, "topic_vg_scope");
  (void)execSql(conn, "drop database if exists tmq_commit_cursor_wal");
  (void)execSql(conn, "drop database if exists tmq_commit_cursor_snapshot");
  (void)execSql(conn, "drop database if exists tmq_commit_cursor_scope");
  (void)execSql(conn, "drop database if exists tmq_commit_cursor_vg_scope");
}

int main(int argc, char* argv[]) {
  (void)argc;
  (void)argv;
  printf("TMQ commit cursor integration test start\n");

  TAOS* conn = taos_connect("localhost", "root", "taosdata", NULL, 0);
  CHECK_OR_RETURN(conn != NULL, "failed to connect to taosd");

  int32_t code = runWalRollbackCase(conn);
  if (code == 0) {
    code = runBatchCursorCase(conn);
  }
  if (code == 0) {
    code = runSnapshotCase(conn);
  }
  if (code == 0) {
    code = runTopicIsolationCase(conn);
  }
  if (code == 0) {
    code = runVgroupIsolationCase(conn);
  }
  if (code == 0) {
    code = runCallbackCloseCase(conn);
  }
  if (code == 0) {
    code = runMalformedTokenCase(conn);
  }

  cleanup(conn);
  taos_close(conn);
  if (code != 0) {
    fprintf(stderr, "TMQ commit cursor integration test failed\n");
    return 1;
  }
  printf("TMQ commit cursor integration test passed\n");
  return 0;
}
