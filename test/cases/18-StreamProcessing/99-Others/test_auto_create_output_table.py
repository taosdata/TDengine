# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import ctypes
import json
import time
from taos.cinterface import _libtaos
from taos.tmq import Consumer
from new_test_framework.utils import tdSql, tdLog, tdStream, StreamItem

class TestStreamAutoCreateOutputTable:

    def setup_class(self):
        tdLog.debug(f"start to execute {__file__}")

    def test_auto_create_output_table(self):
        """summary: test auto create output table

        description:
            - check_auto_create_out_ctb:
                test auto create output ctable
            - check_auto_create_out_ntb:
                test auto create output ntable

        Since: v3.4.2.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci,integration,functional

        Jira: ID-6490870739

        History:
            - 2025-03-04 Created by Peng Rongkun

        """

        tdStream.createSnode()
        self.prepareData()
        self.check_auto_create_out_ctb()
        self.check_auto_create_out_ntb()
        self.insertDataAndCheck()

    def test_nodelay_virtual_groups_without_trigger_data(self, request):
        """Precreate virtual-group output tables without trigger-source rows.

        Cover a fully unbound virtual stable, an unbound trigger column, and
        trigger columns bound to empty and populated sources. Outputs must remain empty.
        Verify that an empty VARCHAR partition value is stored as an empty output tag.

        Since: v3.4.4.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci,regression

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7176192836

        History:
            - 2026-11-23 Codex Added metadata-based virtual-group creation coverage.
        """
        tdStream.ensureSnode()
        db = "nodelay_empty_groups"
        drop_db = f"drop database if exists {db} force"
        tdSql.execute(drop_db)
        request.addfinalizer(lambda: tdSql.execute(drop_db))
        tdSql.executes(
            [
                f"create database {db} vgroups 2 keep 36500",
                f"create table {db}.source_full (ts timestamp, state_value int)",
                f"create table {db}.source_empty (ts timestamp, state_value int)",
                f"create table {db}.source_aux (ts timestamp, payload int)",
                f"insert into {db}.source_full values (1735689600000, 1)",
                f"insert into {db}.source_aux values (1735689600000, 42)",
                f"create stable {db}.vst (ts timestamp, state_value int, payload int) "
                "tags (device int) virtual 1",
                f"create vtable {db}.v_unbound (payload from {db}.source_aux.payload) "
                f"using {db}.vst tags (1)",
                f"create vtable {db}.v_empty (state_value from {db}.source_empty.state_value, "
                f"payload from {db}.source_aux.payload) using {db}.vst tags (2)",
                f"create vtable {db}.v_full (state_value from {db}.source_full.state_value, "
                f"payload from {db}.source_aux.payload) using {db}.vst tags (3)",
                f"create stable {db}.unbound_vst (ts timestamp, state_value int, payload int) "
                "tags (device int) virtual 1",
                f"create vtable {db}.v_no_refs using {db}.unbound_vst tags (1)",
            ]
        )
        for stream, source, output, children in (
            ("nd_empty_virtual", "vst", "out", ("out_v_empty", "out_v_full", "out_v_unbound")),
            ("nd_no_refs", "unbound_vst", "unbound_out", ("unbound_out_v_no_refs",)),
        ):
            tdSql.execute(
                f"create stream {db}.{stream} state_window(state_value) extend(1) true_for(60s) "
                f"from {db}.{source} partition by tbname "
                "stream_options(watermark(20s)|event_type(window_open|window_close)|"
                "ignore_disorder|max_delay(30s)) "
                f"into {db}.{output} nodelay_create_subtable output_subtable(concat('{output}_', tbname)) "
                "as select _twstart as ts, last(state_value) as last_state, "
                "last(payload) as last_payload from %%tbname "
                "where ts >= _twstart and ts <= _twend"
            )
            tdStream.checkStreamStatus(stream)
            tdSql.checkResultsByFunc(
                sql=f"select table_name from information_schema.ins_tables "
                f"where db_name = '{db}' and stable_name = '{output}' order by table_name",
                func=lambda: tdSql.getRows() == len(children)
                and all(tdSql.compareData(i, 0, name) for i, name in enumerate(children)),
                retry=60,
            )
            for child in children:
                tdSql.query(f"select count(*) from {db}.{child}")
                tdSql.checkData(0, 0, 0)

        tdSql.executes(
            [
                f"create stable {db}.label_vst (ts timestamp, state_value int) tags (label varchar(20)) virtual 1",
                f"create vtable {db}.v_empty_label (state_value from {db}.source_empty.state_value) "
                f"using {db}.label_vst tags ('')",
                f"create stream {db}.nd_empty_label interval(1h) from {db}.label_vst partition by label "
                f"into {db}.label_out nodelay_create_subtable output_subtable('out_empty_label') "
                "tags (out_tag varchar(20) as %%1) "
                f"as select _twstart as ts, last(state_value) as v from {db}.source_empty "
                "where _c0 >= _twstart and _c0 <= _twend",
            ]
        )
        tdSql.checkResultsByFunc(
            sql="select tag_value from information_schema.ins_tags "
            f"where db_name = '{db}' and stable_name = 'label_out' "
            "and table_name = 'out_empty_label' and tag_name = 'out_tag'",
            func=lambda: tdSql.getRows() == 1 and tdSql.getData(0, 0) == "",
            retry=60,
        )
        tdSql.query(f"select count(*) from {db}.out_empty_label")
        tdSql.checkData(0, 0, 0)

    def test_nodelay_batched_virtual_output(self, request):
        """Precreate the entire filtered output set with one available Runner slot.

        Check names, tags, table ids and distribution before inserting any rows.
        Include an incomplete final batch and verify the first real window.

        Since: v3.4.5.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci,regression

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7149081992

        History:
            - 2026-12-30 Codex Added batched precreation coverage.
        """
        tdStream.ensureSnode()
        db = "nodelay_batch"
        drop = f"drop database if exists {db} force"
        tdSql.execute(drop)
        request.addfinalizer(lambda: tdSql.execute(drop))
        tdSql.execute(f"create database {db} vgroups 4 keep 36500")
        tdSql.execute(f"create stable {db}.src(ts timestamp, v int) tags(device int)")
        tdSql.execute(f"create stable {db}.vst(ts timestamp, v int) tags(device int) virtual 1")
        total = 503
        tdSql.execute("create table " + " ".join(f"{db}.s{i} using {db}.src tags({i})" for i in range(total)))
        tdSql.execute(
            "create vtable " + " ".join(
                f"{db}.v{i} (v from {db}.s{i}.v) using {db}.vst tags({i})" for i in range(total)
            )
        )

        settings = {}
        try:
            # The realtime scheduler reserves one of the two slots.
            for name, value in (("numOfStreamRunnerDeploys", 1), ("numOfStreamRunnerReplicas", 2)):
                tdSql.query(f"show dnode 1 variables like '{name}'")
                settings[name] = tdSql.getData(0, 2)
                tdSql.execute(f"alter dnode 1 '{name}' '{value}'")
            tdSql.execute(
                f"create stream {db}.batch_event event_window(start with v=1 end with v=2) "
                f"from {db}.vst partition by tbname, device "
                "stream_options(ignore_disorder|event_type(window_close)|pre_filter(device>0 and v>=0)) "
                f"into {db}.out_result nodelay_create_subtable output_subtable(concat('out_',tbname)) "
                "tags (srcname varchar(128) as tbname, num int as device) "
                "as select _twstart as ts, last(v) as val from %%tbname where _c0 >= _twstart and _c0 <= _twend"
            )
            tdStream.checkStreamStatus("batch_event")
            expected = {(f"out_v{i}", f"v{i}", i) for i in range(1, total)}
            tdSql.checkResultsByFunc(
                sql="select uid, vgroup_id from information_schema.ins_tables "
                f"where db_name='{db}' and stable_name='out_result'",
                func=lambda: tdSql.getRows() == len(expected),
                retry=60,
            )
            uids = {tdSql.getData(i, 0) for i in range(tdSql.getRows())}
            tdSql.checkEqual(len(uids), len(expected))
            tdSql.checkEqual(all(uids), True)
            tdSql.checkEqual(len({tdSql.getData(i, 1) for i in range(tdSql.getRows())}) > 1, True)
            tdSql.query(f"select tags tbname,srcname,num from {db}.out_result")
            actual = {tuple(tdSql.getData(i, j) for j in range(3)) for i in range(tdSql.getRows())}
            tdSql.checkEqual(actual, expected)
            tdSql.query(f"select count(*) from {db}.out_result")
            tdSql.checkData(0, 0, 0)
            ts = int(time.time() * 1000)
            tdSql.execute(f"insert into {db}.s502 values({ts},1)({ts + 1},2)({ts + 2},0)")
            tdSql.checkResultsByArray(
                sql=f"select tbname,val from {db}.out_result", exp_result=[["out_v502", 2]], retry=60
            )
        finally:
            for name, value in settings.items():
                tdSql.execute(f"alter dnode 1 '{name}' '{value}'")

    def test_nodelay_partial_creation_subscription(self, request):
        """Only publish successful creates when a later output name conflicts.

        Check query delivery and replay the successful prefix after a tag
        change, individual drops and a parent drop across two compactions.
        Exclude the pre-existing table and the unexecuted suffix.

        Since: v3.4.5.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci,regression

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7149081992

        History:
            - 2026-12-30 Codex Added partial creation subscription coverage.
        """
        tdStream.ensureSnode()
        db = "nodelay_partial"
        topic = "nodelay_partial_topic"
        meta_topic = topic + "_meta"
        drop_db = f"drop database if exists {db} force"
        drop_topic = f"drop topic if exists {topic}"
        drop_meta = f"drop topic if exists {meta_topic}"
        tdSql.executes([drop_meta, drop_topic, drop_db])
        request.addfinalizer(lambda: tdSql.execute(drop_db))
        request.addfinalizer(lambda: tdSql.execute(drop_topic))
        request.addfinalizer(lambda: tdSql.execute(drop_meta))
        tdSql.executes(
            [
                f"create database {db} vgroups 1 keep 36500 wal_retention_period 3600",
                f"create table {db}.src(ts timestamp, v int)",
                f"create stable {db}.vst(ts timestamp, v int) tags(device int) virtual 1",
                f"create vtable {db}.v0(v from {db}.src.v) using {db}.vst tags(0)",
                f"create vtable {db}.v1(v from {db}.src.v) using {db}.vst tags(1)",
                f"create vtable {db}.v2(v from {db}.src.v) using {db}.vst tags(2)",
                f"create vtable {db}.v3(v from {db}.src.v) using {db}.vst tags(3)",
                f"create vtable {db}.v4(v from {db}.src.v) using {db}.vst tags(4)",
                f"create stable {db}.out_result(ts timestamp, val int) tags(srcname varchar(128))",
                f"create table {db}.seed using {db}.out_result tags('seed')",
                f"create topic {topic} as select ts,val from {db}.out_result",
            ]
        )
        # Virtual tbname groups are dispatched in UID order. Make the third one fail.
        tdSql.query(
            f"select table_name from information_schema.ins_tables where db_name='{db}' and stable_name='vst' order by uid"
        )
        first, second, conflict, last, existing = (tdSql.getData(i, 0) for i in range(5))
        tdSql.execute(f"create table {db}.out_{conflict}(ts timestamp, val int)")
        tdSql.execute(f"create table {db}.out_{existing} using {db}.out_result tags('existing')")
        tdSql.execute(f"create topic {meta_topic} only meta as database {db}")
        tdSql.execute(f"create table {db}.begin_marker(ts timestamp, v int)")
        consumer = Consumer({"group.id": topic, "auto.offset.reset": "earliest", "enable.auto.commit": "false",
                             "td.connect.user": "root", "td.connect.pass": "taosdata"})

        def read_to(marker):
            rows = []
            deadline = time.monotonic() + 30
            while marker not in rows and time.monotonic() < deadline:
                msg = consumer.poll(1)
                if msg:
                    if msg.error():
                        raise msg.error()
                    for block in msg.value():
                        rows.extend(row[1] for row in block.fetchall())
            return rows

        try:
            consumer.subscribe([topic])
            tdSql.execute(f"insert into {db}.seed values(now,-1)")
            tdSql.checkEqual(read_to(-1), [-1])
            tdSql.execute(
                f"create stream {db}.nd_partial event_window(start with v=1 end with v=2) "
                f"from {db}.vst partition by tbname "
                f"into {db}.out_result nodelay_create_subtable output_subtable(concat('out_',tbname)) "
                "tags (srcname varchar(128) as tbname) "
                "as select _twstart as ts, last(v) as val from %%tbname where _c0 >= _twstart and _c0 <= _twend"
            )
            tdSql.checkResultsByArray(
                sql=f"select status from information_schema.ins_streams where db_name='{db}' and stream_name='nd_partial'",
                exp_result=[["Failed"]], retry=60,
            )
            tdSql.execute(f"insert into {db}.out_{first} values(now,7)")
            tdSql.execute(f"insert into {db}.seed values(now+1s,-2)")
            tdSql.checkEqual(read_to(-2), [7, -2])
        finally:
            consumer.unsubscribe()
            consumer.close()

        tdSql.query(f"select table_name from information_schema.ins_tables where db_name='{db}' "
                    f"and table_name='out_{last}'")
        tdSql.checkRows(0)
        tdSql.execute(f"drop stream {db}.nd_partial")
        tdSql.execute(f"alter table {db}.out_{first} set tag srcname='changed'")
        tdSql.execute(f"drop table {db}.out_{second}")
        tdSql.execute(f"drop table {db}.out_{existing}")

        def compact_meta():
            tdSql.execute(f"compact database {db} meta_only force")
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                tdSql.query("show compacts")
                if all(tdSql.getData(i, 1) != db for i in range(tdSql.queryRows)):
                    break
                time.sleep(0.5)
            else:
                tdLog.exit(f"Metadata compaction did not finish for {db}")

        compact_meta()
        tdSql.execute(f"create table {db}.end_marker(ts timestamp, v int)")
        expected = [f"out_{first}", f"out_{second}"]
        tdSql.checkEqual(self.read_precreate_metadata(meta_topic, meta_topic), expected)

        # DROP STABLE has no individual child drop records. Replay with a fresh group.
        tdSql.execute(drop_topic)
        tdSql.execute(f"drop stable {db}.out_result")
        compact_meta()
        tdSql.checkEqual(self.read_precreate_metadata(meta_topic, meta_topic + "_dropped"), expected)

    def read_precreate_metadata(self, topic, group):
        # A marker in the same vgroup proves the failed batch has been consumed.
        consumer = Consumer({"group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": "false",
                             "experimental.snapshot.enable": "false", "msg.enable.batchmeta": "0",
                             "td.connect.user": "root", "td.connect.pass": "taosdata"})
        _libtaos.tmq_get_json_meta.argtypes = [ctypes.c_void_p]
        _libtaos.tmq_get_json_meta.restype = ctypes.c_void_p
        _libtaos.tmq_free_json_meta.argtypes = [ctypes.c_void_p]
        _libtaos.tmq_free_json_meta.restype = None
        names = None
        try:
            consumer.subscribe([topic])
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                msg = consumer.poll(1)
                if not msg:
                    continue
                if msg.error():
                    raise msg.error()
                ptr = _libtaos.tmq_get_json_meta(msg.msg)
                if not ptr:
                    continue
                try:
                    data = json.loads(ctypes.string_at(ptr))
                finally:
                    _libtaos.tmq_free_json_meta(ptr)
                for item in data.get("metas") or [data]:
                    if item.get("type") != "create":
                        continue
                    for table in item.get("createList") or [item]:
                        name = table.get("tableName")
                        if name == "begin_marker":
                            names = []
                        if names is None:
                            continue
                        if name == "end_marker":
                            return names
                        if item.get("tableType") == "child" and name and name.startswith("out_v"):
                            names.append(name)
            tdLog.exit(f"Missing metadata marker after precreation, saw {names}")
        finally:
            consumer.unsubscribe()
            consumer.close()

    def test_nodelay_constant_partition(self, request):
        """Precreate one output for a physical stable partitioned by a constant.

        The mapped Reader group has no dynamic columns. Its output table and tag
        must already exist before any new input arrives.

        Since: v3.4.5.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci,regression

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7149081992

        History:
            - 2026-12-30 Codex Added constant partition coverage.
        """
        tdStream.ensureSnode()
        db = "nodelay_constant"
        drop_db = f"drop database if exists {db} force"
        tdSql.execute(drop_db)
        request.addfinalizer(lambda: tdSql.execute(drop_db))
        tdSql.executes(
            [
                f"create database {db} vgroups 1 keep 36500",
                f"create stable {db}.src(ts timestamp, v int) tags(device int)",
                f"create table {db}.s0 using {db}.src tags(1)",
                f"insert into {db}.s0 values(1770000000000,1)",
                f"create stream {db}.nd_constant interval(1h) from {db}.src partition by 'all' "
                f"into {db}.out_result nodelay_create_subtable output_subtable('out_all') "
                "tags (srcname varchar(128) as 'all') "
                f"as select _twstart as ts, last(v) as val from {db}.src where _c0 >= _twstart and _c0 < _twend",
            ]
        )
        tdSql.checkResultsByArray(
            sql=f"select tags tbname,srcname from {db}.out_result", exp_result=[["out_all", "all"]], retry=60
        )
        tdSql.query(f"select count(*) from {db}.out_result")
        tdSql.checkData(0, 0, 0)

    def test_nodelay_window_dependent_virtual_output(self, request):
        """Verify output table creation for an empty virtual group.

        The control stream uses the window start only in its query and precreates an empty table.
        Wait for the window-dependent streams to read WAL before inserting the first data.
        Verify that the table name and tag use the real window start, including when a filter removes every row.

        Since: v3.4.4.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci,regression

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7176192836

        History:
            - 2026-11-25 Added a regression for window-dependent virtual output tables.
        """
        tdStream.ensureSnode()
        db = "nodelay_window_output"
        drop_db = f"drop database if exists {db} force"
        tdSql.execute(drop_db)
        request.addfinalizer(lambda: tdSql.execute(drop_db))
        tdSql.executes(
            [
                f"create database {db} vgroups 1 keep 36500",
                f"create table {db}.src (ts timestamp, state_value int)",
                f"create stable {db}.vst (ts timestamp, state_value int) tags (device int) virtual 1",
                f"create vtable {db}.vt (state_value from {db}.src.state_value) using {db}.vst tags (1)",
            ]
        )

        # Enable enough runner slots for the first real calculations.
        setting = "numOfStreamRunnerReplicas"
        tdSql.query(f"show dnode 1 variables like '{setting}'")
        tdSql.checkRows(1)
        previous = tdSql.getData(0, 2)
        try:
            tdSql.execute(f"alter dnode 1 '{setting}' '2'")
            for name, output in (
                ("plain", "output_subtable(concat('plain_', tbname))"),
                ("tagged", "output_subtable(concat('tagged_', tbname)) tags (first_window timestamp as _twstart)"),
                ("named", "output_subtable(concat('named_', cast(cast(_twstart as bigint) as varchar(20))))"),
                (
                    "zero",
                    "output_subtable(concat('zero_', cast(cast(_twstart as bigint) as varchar(20)))) "
                    "tags (first_window bigint as cast(_twstart as bigint))",
                ),
            ):
                value = "state_value" if name == "zero" else "last(state_value)"
                filter_rows = " and state_value < 0" if name == "zero" else ""
                tdSql.execute(
                    f"create stream {db}.s_{name} count_window(2,2) from {db}.vst partition by tbname "
                    "stream_options(ignore_disorder) "
                    f"into {db}.out_{name} nodelay_create_subtable {output} "
                    f"as select _twstart as ts, {value} as v from %%tbname "
                    f"where _c0 >= _twstart and _c0 <= _twend{filter_rows}"
                )
            for name in ("plain", "tagged", "named", "zero"):
                tdStream.checkStreamStatus(f"s_{name}")
        finally:
            tdSql.execute(f"alter dnode 1 '{setting}' '{previous}'")

        # The lag metric is available after the realtime reader reports a WAL position.
        tdSql.checkResultsByFunc(
            sql="select stream_name from information_schema.ins_streams "
            f"where db_name = '{db}' and stream_name in ('s_named','s_tagged','s_zero') and realtime_lag_ms is not null",
            func=lambda: tdSql.getRows() == 3,
            retry=60,
        )
        tables = (
            "select table_name from information_schema.ins_tables "
            f"where db_name = '{db}' and stable_name in ('out_plain','out_tagged','out_named','out_zero') order by table_name"
        )
        tdSql.checkResultsByFunc(
            sql=tables, func=lambda: tdSql.getRows() == 1 and tdSql.compareData(0, 0, "plain_vt"), retry=60
        )
        first = int(time.time() * 1000) - 1000
        tdSql.execute(f"insert into {db}.src values ({first}, 1) ({first + 1}, 2) ({first + 2}, 3)")
        zero_table = f"zero_{first}"
        expected = (f"named_{first}", "plain_vt", "tagged_vt", zero_table)
        tdSql.checkResultsByFunc(
            sql=tables,
            func=lambda: tdSql.getRows() == len(expected)
            and all(tdSql.compareData(i, 0, name) for i, name in enumerate(expected)),
            retry=60,
        )
        tdSql.checkResultsByFunc(
            sql=f"select cast(ts as bigint), cast(first_window as bigint) from {db}.tagged_vt order by ts",
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, first)
            and tdSql.compareData(0, 1, first),
            retry=60,
        )
        tdSql.checkResultsByArray(
            sql="select tag_value from information_schema.ins_tags "
            f"where db_name = '{db}' and table_name = '{zero_table}' and tag_name = 'first_window'",
            exp_result=[[str(first)]],
            retry=60,
        )
        tdSql.query(f"select count(*) from {db}.{zero_table}")
        tdSql.checkData(0, 0, 0)

    def test_auto_create_output_table_for_vtable_period(self):
        """summary: test nodelay output subtable creation for virtual table period stream

        description:
            - check period stream from virtual stable creates one output
              subtable per tbname partition when output_subtable uses tbname

        Since: v3.4.2.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7026933541

        History:
            - 2026-06-25 Created by regression

        """

        tdStream.ensureSnode()
        self.prepareVtablePeriodData()
        tdSql.execute("use db_vtable_period")
        tdSql.execute(
            "create stream s_vtable_period "
            "period(5s) "
            "from vst_period partition by tbname "
            "stream_options(ignore_disorder|ignore_nodata_trigger) "
            "into out_vtable_period nodelay_create_subtable "
            "output_subtable(concat('out_', tbname, '_period')) "
            "as select cast(_tlocaltime / 1000000 as timestamp) as ts, "
            "max(current) as current from %%tbname "
            "where _c0 >= now() - 10s and _c0 < now();"
        )

        tdStream.checkStreamStatus("s_vtable_period")
        tdSql.checkResultsByFunc(
            sql="select tags tbname from out_vtable_period order by tbname;",
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "out_vt_d6_ajrj26_period")
            and tdSql.compareData(1, 0, "out_vt_d9_q5ox8n_period"),
            retry=60,
        )

    def test_nodelay_create_subtable_without_window(self):
        """summary: skip calculation for nodelay create-only requests without windows

        description:
            - create a partitioned virtual-stable count-window stream
            - verify nodelay creates an empty output subtable before any real
              window closes
            - verify later real windows still produce the expected diff results

        Since: v3.4.2.0

        Catalog:
            - StreamProcessing:Others

        Labels: common,ci,regression

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7026933541

        History:
            - 2026-07-20 Created by regression

        """

        tdStream.ensureSnode()
        tdSql.executes(
            [
                "drop database if exists nodelay_calc;",
                "drop database if exists nodelay_src;",
                "create database nodelay_src vgroups 2;",
                "create table nodelay_src.t (ts timestamp, voltage int);",
                "create database nodelay_calc vgroups 2;",
                "create stable nodelay_calc.vst (ts timestamp, voltage int) "
                "tags (element varchar(64)) virtual 1;",
                "create vtable nodelay_calc.vt "
                "(voltage from nodelay_src.t.voltage) "
                "using nodelay_calc.vst tags ('voltage');",
                "insert into nodelay_src.t values ('2025-12-31 23:59:59', 101);",
            ]
        )
        tdSql.execute(
            "create stream nodelay_calc.s "
            "count_window(6, 1) "
            "from nodelay_calc.vst partition by tbname "
            "stream_options(ignore_disorder) "
            "into nodelay_calc.out nodelay_create_subtable "
            "output_subtable(concat('out_', tbname)) "
            "as select _twstart as start_time, _twend as end_time, sum_v "
            "from (select sum(case when dif > 0 then 1 when dif < 0 then -1 else 0 end) as sum_v "
            "from (select diff(voltage) as dif from nodelay_calc.vt "
            "where _c0 >= _twstart and _c0 <= _twend)) "
            "where abs(sum_v) >= 5;"
        )

        tdStream.checkStreamStatus("s")
        tdSql.checkResultsByFunc(
            sql=(
                "select table_name from information_schema.ins_tables "
                "where db_name = 'nodelay_calc' and table_name = 'out_vt'"
            ),
            func=lambda: tdSql.getRows() == 1,
            retry=60,
        )
        tdSql.query("select count(*) from nodelay_calc.out_vt")
        tdSql.checkData(0, 0, 0)

        tdSql.execute(
            "insert into nodelay_src.t values "
            "('2026-01-01 00:00:00', 100) "
            "('2026-01-01 00:00:01', 99) "
            "('2026-01-01 00:00:02', 98) "
            "('2026-01-01 00:00:03', 97) "
            "('2026-01-01 00:00:04', 96) "
            "('2026-01-01 00:00:05', 95) "
            "('2026-01-01 00:00:06', 94)"
        )
        tdSql.checkResultsByFunc(
            sql="select start_time, end_time, sum_v from nodelay_calc.out order by start_time",
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "2026-01-01 00:00:00")
            and tdSql.compareData(0, 1, "2026-01-01 00:00:05")
            and tdSql.compareData(0, 2, -5)
            and tdSql.compareData(1, 0, "2026-01-01 00:00:01")
            and tdSql.compareData(1, 1, "2026-01-01 00:00:06")
            and tdSql.compareData(1, 2, -5),
            retry=60,
        )
        tdStream.checkStreamStatus("s")

    def test_nodelay_virtual_groups_with_shared_sources(self):
        """Create virtual-group output tables once and continue periodic calculation.

        Two virtual children reference the same two physical source tables.
        Keep NODELAY_CREATE_SUBTABLE enabled, verify both result children exist,
        then write source rows at distinct timestamps in both time orders.
        Serialize requests to force executor reuse across groups and check
        last(x) as well as the sum so selecting the other child cannot pass.

        Catalog:
            - StreamProcessing:Others

        Since: v3.4.3.0

        Labels: common,ci,regression

        Feishu: https://project.feishu.cn/taosdata_td/issue/detail/7150292758

        History:
            - 2026-10-29 Added regression for overlapping nodelay responses.
            - 2026-11-13 Cover aggregate isolation with staggered source timestamps.
            - 2026-11-13 Force cross-group reuse with distinct column expectations.
        """
        tdStream.ensureSnode()
        tdSql.executes(
            [
                "drop database if exists nodelay_shared;",
                "create database nodelay_shared vgroups 1;",
                "create table nodelay_shared.a (ts timestamp, value int);",
                "create table nodelay_shared.b (ts timestamp, value int);",
                "create stable nodelay_shared.vst (ts timestamp, x int, y int) "
                "tags (device int) virtual 1;",
                "create vtable nodelay_shared.v1 "
                "(x from nodelay_shared.a.value, y from nodelay_shared.b.value) "
                "using nodelay_shared.vst tags (1);",
                "create vtable nodelay_shared.v2 "
                "(x from nodelay_shared.b.value, y from nodelay_shared.a.value) "
                "using nodelay_shared.vst tags (2);",
                "insert into nodelay_shared.a values (now - 1m, 1) "
                "nodelay_shared.b values (now - 1m, 2);",
            ]
        )
        runner_settings = {}
        # The scheduler reserves one slot; two allow one active request.
        runner_limits = (("numOfStreamRunnerDeploys", 1), ("numOfStreamRunnerReplicas", 2))
        for name, _ in runner_limits:
            tdSql.query(f"show dnode 1 variables like '{name}'")
            tdSql.checkRows(1)
            runner_settings[name] = tdSql.getData(0, 2)
        try:
            for name, limit in runner_limits:
                tdSql.execute(f"alter dnode 1 '{name}' '{limit}'")
                tdSql.query(f"show dnode 1 variables like '{name}'")
                tdSql.checkData(0, 2, str(limit))
            tdSql.execute(
                "create stream nodelay_shared.shared_period period(1s) "
                "from nodelay_shared.vst partition by tbname "
                "stream_options(ignore_disorder|ignore_nodata_trigger) "
                "into nodelay_shared.out nodelay_create_subtable "
                "output_subtable(concat('out_', tbname)) "
                "as select cast(_tlocaltime / 1000000 as timestamp) as ts, "
                "last(x) + last(y) as total, last(x) as last_x from %%tbname"
            )
            tdStream.checkStreamStatus("shared_period")
        finally:
            for name, value in runner_settings.items():
                tdSql.execute(f"alter dnode 1 '{name}' '{value}'")
        tdSql.checkResultsByFunc(
            sql="select tags tbname from nodelay_shared.out order by tbname",
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "out_v1")
            and tdSql.compareData(1, 0, "out_v2"),
            retry=60,
        )
        for a_value, b_value, a_offset, b_offset, expected in (
            (10, 20, 0, 1, 30),
            (40, 30, 1, 0, 70),
        ):
            ts = int(time.time() * 1000)
            tdSql.execute(
                f"insert into nodelay_shared.a values ({ts + a_offset}, {a_value}) "
                f"nodelay_shared.b values ({ts + b_offset}, {b_value})"
            )
            for table, last_x in (("out_v1", a_value), ("out_v2", b_value)):
                tdSql.checkResultsByFunc(
                    sql=f"select total, last_x from nodelay_shared.{table} order by ts desc limit 1",
                    func=lambda: tdSql.getRows() == 1
                    and tdSql.compareData(0, 0, expected)
                    and tdSql.compareData(0, 1, last_x),
                    retry=60,
                )
        tdStream.checkStreamStatus("shared_period")

    def prepareData(self):
        tdLog.info(f"prepare data")

        sqls = [
            "drop database if exists db;",
            "create database db vgroups 1;",
            "use db;",
            "create table stb (`ts` timestamp, `c1` int) tags(`t1` int);",
            "create table tb1 using stb tags (1);",
            "create table tb2 using stb tags (2);",
            "create table out_exists (`ts` timestamp, `c1` int, `t1` int) tags(`tag_tbname` varchar(128));",
            "create table out_normal_exists (`ts` timestamp, `c1` int);",
            "create table tb_decimal (`ts` timestamp, `c1` decimal(10, 2));",
            "create table out_decimal_exists (`ts` timestamp, `c1` decimal(10, 2));",
        ]

        tdSql.executes(sqls)
        tdLog.info(f"create successfully.")

    def prepareVtablePeriodData(self):
        tdLog.info(f"prepare virtual table period stream data")

        sqls = [
            "drop database if exists db_vtable_period;",
            "create database db_vtable_period vgroups 8;",
            "use db_vtable_period;",
            "create table meters (`ts` timestamp, `current` float, `phase` float, `voltage` int) tags(`t1` int);",
            "create table d6 using meters tags (6);",
            "create table d9 using meters tags (9);",
            "insert into d6 values (now - 5s, 10.0, 1.0, 220);",
            "insert into d9 values (now - 5s, 20.0, 2.0, 221);",
            "create stable vst_period (`ts` timestamp, `current` float, `phase` float, `voltage` int) "
            "tags(`element` varchar(256)) virtual 1;",
            "create vtable vt_d6_ajrj26 (`current` from d6.current, `phase` from d6.phase, `voltage` from d6.voltage) "
            "using vst_period tags ('d6');",
            "create vtable vt_d9_q5ox8n (`current` from d9.current, `phase` from d9.phase, `voltage` from d9.voltage) "
            "using vst_period tags ('d9');",
        ]

        tdSql.executes(sqls)
        tdLog.info(f"create virtual table period data successfully.")

    def check_auto_create_out_ctb(self):
        tdSql.execute(f"use db")

        sql1 ="create stream s1 count_window(1) from stb partition by tbname into out_ctb1 NODELAY_CREATE_SUBTABLE as select * from %%tbname where c1 > 10000;"
        sql2 ="create stream s2 count_window(1) from stb partition by tbname into out_ctb2 as select * from %%tbname where c1 > 10000;"
        sql3 ="create stream s3 count_window(1) from stb partition by tbname into out_ctb3 NODELAY_CREATE_SUBTABLE OUTPUT_SUBTABLE(CONCAT('out3_', tbname))tags (`nameoftbl` varchar(128) as tbname) as select * from %%tbname where c1 > 10000;"
        sql4 ="create stream s4 count_window(1) from stb partition by tbname,t1 into out_ctb4 NODELAY_CREATE_SUBTABLE OUTPUT_SUBTABLE(CONCAT('out4_', tbname))tags (`nameoftbl` varchar(128) as tbname, tagt1 int as t1) as select * from %%tbname where c1 > 10000;"
        sql5 ="create stream s5 count_window(1) from stb partition by tbname into out_exists NODELAY_CREATE_SUBTABLE OUTPUT_SUBTABLE(CONCAT('out_exists_', tbname)) as select * from %%tbname where c1 > 10000;"
        streams = [
            self.StreamItem(sql1, self.checks1),
            self.StreamItem(sql2, self.checks2),
            self.StreamItem(sql3, self.checks3),
            self.StreamItem(sql4, self.checks4),
            self.StreamItem(sql5, self.checks5)
        ]
        for stream in streams:
            tdSql.execute(stream.sql)
        tdStream.checkStreamStatus()
        for stream in streams:
            stream.check()

    def check_auto_create_out_ntb(self):
        tdSql.execute(f"use db")

        sql1 ="create stream s10 count_window(1) from tb1 into out_normal NODELAY_CREATE_SUBTABLE as select * from tb1 where c1 > 10000;"
        sql2 = "create stream s11 state_window(c1) from tb1 into out_normal_2 NODELAY_CREATE_SUBTABLE as select * from tb1 where c1 > 10000;"
        sql3 = "create stream s12 state_window(c1) from tb1 into out_normal_exists NODELAY_CREATE_SUBTABLE as select * from tb1 where c1 > 10000;"
        sql4 = "create stream s13 count_window(1) from tb_decimal into out_decimal_exists NODELAY_CREATE_SUBTABLE as select * from tb_decimal where c1 > 0;"

        streams = [
            self.StreamItem(sql1, self.checks10),
            self.StreamItem(sql2, self.checks11),
            self.StreamItem(sql3, self.checks12),
            self.StreamItem(sql4, self.checks13),
        ]
        for stream in streams:
            tdSql.execute(stream.sql)
        tdStream.checkStreamStatus()
        for stream in streams:
            stream.check()

    def checks1(self):
        tdLog.info(f"start to check nodelay create output ctb")
        result_sql = f"select * from information_schema.ins_stables where stable_name like 'out_ctb1';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_ctb1")
        )

        result_sql = f"select tags tag_tbname from out_ctb1 order by tag_tbname;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "tb1")
            and tdSql.compareData(1, 0, "tb2")
        )

    def checks2(self):
        tdLog.info(f"start to check delay create output ctb")
        result_sql = f"select * from information_schema.ins_stables where stable_name like 'out_ctb2';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_ctb2")
        )

        result_sql = f"select tags tag_tbname from out_ctb2 order by tag_tbname;"
        res_tbl_num = tdSql.query(result_sql)
        if res_tbl_num != 0:
            tdLog.exit(f"check_auto_create_out_ctb fail to exit[res_tbl_num: {res_tbl_num}]")

    def checks3(self):
        tdLog.info(f"start to check nodelay create output ctb with custom tbname and tag")
        result_sql = f"select * from information_schema.ins_stables where stable_name like 'out_ctb3';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_ctb3")
        )

        result_sql = f"select tags tbname from out_ctb3 order by tbname;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "out3_tb1")
            and tdSql.compareData(1, 0, "out3_tb2")
        )

        result_sql = f"select tags nameoftbl from out_ctb3 order by nameoftbl;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "tb1")
            and tdSql.compareData(1, 0, "tb2")
        )

    def checks4(self):
        tdLog.info(f"start to check nodelay create output ctb with multiple tags")
        result_sql = f"select * from information_schema.ins_stables where stable_name like 'out_ctb4';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_ctb4")
        )

        result_sql = f"select tags tbname,nameoftbl,tagt1 from out_ctb4 order by tbname;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "out4_tb1")
            and tdSql.compareData(0, 1, "tb1")
            and tdSql.compareData(0, 2, "1")
            and tdSql.compareData(1, 0, "out4_tb2")
            and tdSql.compareData(1, 1, "tb2")
            and tdSql.compareData(1, 2, "2")
        )
    
    def checks5(self):
        tdLog.info(f"start to check nodelay create output ctb with exists table")
        result_sql = f"select tags tbname from out_exists order by tbname;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "out_exists_tb1")
            and tdSql.compareData(1, 0, "out_exists_tb2")
        )

    def checks10(self):
        result_sql = f"select * from information_schema.ins_tables where table_name like 'out_normal';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_normal")
        )

        result_sql = f"select * from out_normal;"
        res_tbl_num = tdSql.query(result_sql)
        if res_tbl_num != 0:
            tdLog.exit(f"check_auto_create_out_ntb fail to exit[res_tbl_num: {res_tbl_num}]")

    def checks13(self):
        result_sql = f"select * from information_schema.ins_tables where table_name like 'out_decimal_exists';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_decimal_exists")
        )
        result_sql = f"select * from out_decimal_exists;"
        res_tbl_num = tdSql.query(result_sql)
        if res_tbl_num != 0:
            tdLog.exit(f"check_auto_create_out_ntb fail to exit[res_tbl_num: {res_tbl_num}]")
    
    def checks11(self):
        result_sql = f"select * from information_schema.ins_tables where table_name like 'out_normal_2';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_normal_2")
        )
        result_sql = f"select * from out_normal_2;"
        res_tbl_num = tdSql.query(result_sql)
        if res_tbl_num != 0:
            tdLog.exit(f"check_auto_create_out_ntb fail to exit[res_tbl_num: {res_tbl_num}]")

    def checks12(self):
        result_sql = f"select * from information_schema.ins_tables where table_name like 'out_normal_exists';"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "out_normal_exists")
        )
        result_sql = f"select * from out_normal_exists;"
        res_tbl_num = tdSql.query(result_sql)
        if res_tbl_num != 0:
            tdLog.exit(f"check_auto_create_out_ntb fail to exit[res_tbl_num: {res_tbl_num}]")
    
    def insertDataAndCheck(self):
        tdLog.info(f"insert data and check")
        sqls = [
            "insert into tb1 values ('2025-01-01 00:00:00', 10001);",
            "insert into tb2 values ('2025-01-01 00:00:01', 10002);",
            "insert into tb_decimal values ('2025-01-01 00:00:00', 100.12);",
        ]
        tdSql.executes(sqls)
        tdLog.info(f"insert data successfully")
        tdLog.info(f"start to check data")
        result_sql = f"select c1,tag_tbname from out_ctb1 order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "10001")
            and tdSql.compareData(0, 1, "tb1")
            and tdSql.compareData(1, 0, "10002")
            and tdSql.compareData(1, 1, "tb2")
        )
        result_sql = f"select c1,tag_tbname from out_ctb2 order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "10001")
            and tdSql.compareData(0, 1, "tb1")
            and tdSql.compareData(1, 0, "10002")
            and tdSql.compareData(1, 1, "tb2")
        )
        result_sql = f"select c1,tbname,nameoftbl from out_ctb3 order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "10001")
            and tdSql.compareData(0, 1, "out3_tb1")
            and tdSql.compareData(0, 2, "tb1")
            and tdSql.compareData(1, 0, "10002")
            and tdSql.compareData(1, 1, "out3_tb2")
            and tdSql.compareData(1, 2, "tb2")
        )
        result_sql = f"select c1,tbname,nameoftbl,tagt1 from out_ctb4 order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "10001")
            and tdSql.compareData(0, 1, "out4_tb1")
            and tdSql.compareData(0, 2, "tb1")
            and tdSql.compareData(0, 3, "1")
            and tdSql.compareData(1, 0, "10002")
            and tdSql.compareData(1, 1, "out4_tb2")
            and tdSql.compareData(1, 2, "tb2")
            and tdSql.compareData(1, 3, "2")
        )
        result_sql = f"select * from out_normal order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "2025-01-01 00:00:00")
            and tdSql.compareData(0, 1, "10001")
        )

        tdSql.execute("insert into tb1 values ('2025-01-01 00:00:02', 10003);")
        time.sleep(5)

        result_sql = f"select * from out_normal_2 order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "2025-01-01 00:00:00")
            and tdSql.compareData(0, 1, "10001")
            and tdSql.compareData(1, 0, "2025-01-01 00:00:02")
            and tdSql.compareData(1, 1, "10003")
        )
        result_sql = f"select * from out_normal_exists order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 2
            and tdSql.compareData(0, 0, "2025-01-01 00:00:00")
            and tdSql.compareData(0, 1, "10001")
            and tdSql.compareData(1, 0, "2025-01-01 00:00:02")
            and tdSql.compareData(1, 1, "10003")
        )
        result_sql = f"select * from out_decimal_exists order by ts;"
        tdSql.checkResultsByFunc(
            sql=result_sql,
            func=lambda: tdSql.getRows() == 1
            and tdSql.compareData(0, 0, "2025-01-01 00:00:00")
            and tdSql.compareData(0, 1, "100.12")
        )

    class StreamItem:
        def __init__(self, sql, checkfunc):
            self.sql = sql
            self.checkfunc = checkfunc

        def check(self):
            self.checkfunc()
