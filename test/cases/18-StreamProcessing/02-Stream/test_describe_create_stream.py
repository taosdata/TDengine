from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from threading import Barrier, Event, Thread

import pytest
import taos
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

from new_test_framework.utils import TDSql, tdSql, tdStream


class TestDescribeCreateStream:
    def setup_class(cls):
        tdStream.ensureSnode()

    def prepare(self, db):
        tdSql.prepare(dbname=db, vgroups=1)
        tdSql.execute("create table src(ts timestamp, v int)")

    def connect(self, **kwargs):
        return closing(taos.connect(host=self.host, port=self.port, config=self.cfg_path, **kwargs))

    def preview(self, definition):
        tdSql.query("describe " + definition, queryTimes=1)
        assert [item[0] for item in tdSql.cursor.description] == [
            "field", "type", "length", "precision", "scale", "is_timestamp"
        ]
        return tdSql.queryResult

    def test_visible_columns(self):
        """Describe user-visible stream projection columns.

        Verify target binding, expanded projections and notification variants.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-11-30 Codex Created
        """
        self.prepare("preview_visible")
        prefix = "create stream s interval(1m) sliding(1m) from src "
        query = "as select _twstart as window_start, count(*) as sample_count from %%trows"
        result = self.preview(prefix + "into dst (ts, samples) " + query)
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "window_start")
        tdSql.checkData(0, 3, 3)
        tdSql.checkData(1, 0, "sample_count")
        tdSql.checkData(1, 4, None)
        assert result == [
            ("window_start", "TIMESTAMP", 8, 3, None, True),
            ("sample_count", "BIGINT", 8, None, None, False),
        ]
        tdSql.execute("create table partial_dst(ts timestamp, unused int, samples bigint)")
        notification = "notify('ws://localhost:12345') on(window_close) "
        definition = prefix + notification + "where sample_count > 0 into partial_dst(ts, samples) " + query
        assert self.preview(definition) == result
        tdSql.execute(definition)
        unordered = (
            "create stream unordered interval(1m) from src into partial_dst(ts, samples, unused) "
            "as select ts, cast(v as bigint), v from src"
        )
        assert "ascending column id order" in self.assert_error_parity(tdSql.cursor, unordered)
        assert self.preview(prefix + notification) == []
        assert self.preview(prefix + "stream_options(calc_notify_only) " + notification + "into dst " + query) == result
        assert self.preview(
            prefix + "stream_options(calc_notify_only) " + notification + "as select ts, null as missing from src"
        ) == [
            ("ts", "TIMESTAMP", 8, 3, None, True),
            ("missing", "VARCHAR", 0, None, None, False),
        ]
        for selection, names in [
            ("select ts, v+1 from src", ["ts", "v+1"]),
            ("select * from src union all select * from src", ["ts", "v"]),
        ]:
            rows = self.preview(prefix + "into dst (ts, val) as " + selection)
            assert [row[0] for row in rows] == names

    def test_file_schema(self, tmp_path):
        """Preview FILE output columns using the declared schema.

        Check missing, empty and populated files, nested queries, and invalid declarations.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-12-01 Codex Created
        """
        self.prepare("preview_file")
        path = tmp_path / "input.csv"
        source = f"file('{path.as_posix()}', 'ts timestamp, v int') f"
        prefix = "create stream s interval(1m) from src into dst as select ts, v from "
        expected = [("ts", "TIMESTAMP", 8, 3, None, True), ("v", "INT", 4, None, None, False)]
        assert self.preview(prefix + source) == expected
        assert self.preview(prefix + f"(select ts, v from {source}) q") == expected
        scalar = f"select ts, (select max(v) from {source}) as v from src"
        assert self.preview("create stream s interval(1m) from src into dst as " + scalar) == expected
        path.write_text("", encoding="utf-8")
        assert self.preview(prefix + source) == expected
        with pytest.raises(taos.Error):
            tdSql.cursor.execute(prefix + source)
        path.write_text("1700000000000,17\n", encoding="utf-8")
        assert self.preview(prefix + source) == expected
        self.assert_error_parity(tdSql.cursor, prefix + f"file('{path.as_posix()}', 'ts int, v int') f")
        tdSql.execute(prefix + source)

    def test_file_column_limit(self, tmp_path):
        """Check the CSV field limit during stream compilation.

        Preview a 4096-column declaration and reject 4097 columns before opening the file.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-12-01 Codex Created
        """
        self.prepare("preview_file_limit")
        path = (tmp_path / "wide.csv").as_posix()
        schema = ", ".join(["ts timestamp"] + [f"c{i} int" for i in range(1, 4096)])
        definition = "create stream s interval(1m) from src into dst as select ts, c4095 from file('{}', '{}') f"
        assert self.preview(definition.format(path, schema)) == [
            ("ts", "TIMESTAMP", 8, 3, None, True), ("c4095", "INT", 4, None, None, False)
        ]
        error = self.assert_error_parity(tdSql.cursor, definition.format(path, schema + ", c4096 int"))
        assert "FILE column_list cannot exceed 4096 columns" in error

    def test_pre_filter_subquery(self, tmp_path):
        """Reject subqueries in the trigger PRE_FILTER before reading their inputs.

        Compare preview and creation diagnostics with a missing and a populated CSV.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-12-01 Codex Created
        """
        self.prepare("preview_filter")
        definition = (
            "create stream s count_window(1) from src stream_options(pre_filter({})) "
            "into dst as select ts, v from %%trows"
        )
        valid = definition.format("v > 10 and v in (11, 20)")
        assert [row[0] for row in self.preview(valid)] == ["ts", "v"]
        path = tmp_path / "prefilter_only.csv"
        csv = f"select max(v) from file('{path.as_posix()}', 'ts timestamp, v int') f"
        for predicate in ("v > (select 10)", "v in (select 1 union all select 2)", f"v > 0 and v > ({csv})"):
            assert "PRE_FILTER does not support subqueries" in self.assert_error_parity(
                tdSql.cursor, definition.format(predicate)
            )
        path.write_text("1700000000000,17\n", encoding="utf-8")
        assert "PRE_FILTER does not support subqueries" in self.assert_error_parity(
            tdSql.cursor, definition.format(f"v > ({csv})")
        )
        tdSql.execute(valid)

    def assert_error_parity(self, cursor, definition):
        errors = []
        for prefix in ("describe ", ""):
            with pytest.raises(taos.Error) as error:
                cursor.execute(prefix + definition)
            errors.append((error.value.errno, error.value.msg))
        assert errors[0] == errors[1]
        return errors[0][1]

    def test_compile_parity(self):
        """Verify stream compilation parity.

        Compare real stream creation and preview with valid and invalid definitions.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-11-30 Codex Created
        """
        self.prepare("preview_compile")
        tdSql.execute("create stable meters(ts timestamp, v int) tags(site int)")
        tdSql.execute("create table meter using meters tags(1)")
        valid = (
            "create stream state_s state_window(v) from meters partition by site, tbname "
            "notify('ws://localhost:12345') on(window_open) into state_dst(ts, ending, tbl, grp) "
            "as select _twstart as start_ts, _twend as end_ts, %%tbname, %%1 from %%trows"
        )
        assert self.preview(valid) == [
            ("start_ts", "TIMESTAMP", 8, 3, None, True),
            ("end_ts", "TIMESTAMP", 8, 3, None, True),
            ("%%tbname", "VARCHAR", 270, None, None, False),
            ("%%1", "INT", 4, None, None, False),
        ]
        tdSql.execute(valid)
        tdSql.execute("create table incompatible(ts timestamp, v geometry(32))")
        prefix = "create stream bad interval(1m) from src into "
        for suffix in [
            "dst as select ts, v from absent_src",
            "dst as select ts, absent_column from src",
            "dst as select v from src",
            "incompatible as select ts, v from src",
            "dst as select ts, v from %%trows where v > 0",
            "dst as select ts, %%2 from %%trows",
        ]:
            self.assert_error_parity(tdSql.cursor, prefix + suffix)

    def test_preview_permissions(self):
        """Check stream preview privileges on Enterprise Edition.

        Compare denied source access and verify the result after granting SELECT.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-12-01 Codex Separated enterprise privilege checks
        """
        tdSql.query("select server_version()")
        if "community" in tdSql.getData(0, 0).lower():
            pytest.skip("GRANT requires Enterprise Edition")
        self.prepare("preview_auth")
        tdSql.execute("create user preview_denied pass 'Preview@12345'")
        try:
            tdSql.execute("create table dst(ts timestamp, v int)")
            tdSql.execute("grant use, create stream, create table on database preview_auth to preview_denied")
            tdSql.execute("grant insert on table preview_auth.dst to preview_denied")
            with self.connect(user="preview_denied", password="Preview@12345") as conn:
                definition = (
                    "create stream preview_auth.denied interval(1m) from preview_auth.src "
                    "into preview_auth.dst as select ts, v from preview_auth.src"
                )
                diagnostic = self.assert_error_parity(conn.cursor(), definition)
                assert diagnostic == "Permission denied to select from table or view"
            tdSql.execute("grant select on table preview_auth.src to preview_denied")
            with self.connect(user="preview_denied", password="Preview@12345") as conn:
                cursor = conn.cursor()
                # Wait for the client's authorization cache to see the grant.
                session = TDSql()
                session.init(cursor)
                session.query("select v from preview_auth.src limit 1", queryTimes=30)
                cursor.execute("describe " + definition)
                assert [row[0] for row in cursor.fetchall()] == ["ts", "v"]
        finally:
            tdSql.execute("drop user preview_denied")

    def test_no_side_effects(self):
        """Verify previews leave stream metadata and output untouched.

        Compare catalog rows, stored data and notification traffic with empty and populated input.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-11-30 Codex Created
        """
        self.prepare("preview_effects")
        tdSql.execute("create table saved(ts timestamp, v int)")
        tdSql.execute("insert into saved values(1700000000000, 41)")
        tdSql.execute("create table control_src(ts timestamp, v int)")
        control_received = Event()
        preview_received = Event()
        preview_events = []

        def receive(connection):
            with suppress(ConnectionClosed):
                for message in connection:
                    if connection.request.path == "/control":
                        control_received.set()
                    else:
                        preview_events.append(message)
                        preview_received.set()

        def snapshot():
            values = []
            for sql in [
                "select stream_name from information_schema.ins_streams where db_name='preview_effects'",
                "show tables",
                "select * from saved",
            ]:
                tdSql.query(sql)
                values.append(sorted(tdSql.queryResult))
            return values, len(preview_events)

        with serve(receive, "127.0.0.1", 0) as server:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                port = server.socket.getsockname()[1]
                endpoint = f"ws://127.0.0.1:{port}"
                query = " as select ts, v from %%trows"
                tdSql.execute(
                    f"create stream control_s count_window(1) from control_src "
                    f"notify('{endpoint}/control') on(window_close) into control_dst" + query
                )
                tdStream.checkStreamStatus("control_s")
                tdSql.execute("insert into control_src values(now, 17)")
                assert control_received.wait(timeout=60), "Control stream did not notify"
                prefix = (
                    f"create stream s count_window(1) from src "
                    f"notify('{endpoint}/preview') on(window_close) into "
                )
                before = snapshot()
                empty = self.preview(prefix + "fresh" + query)
                tdSql.execute("insert into src values(now, 17)")
                assert self.preview(prefix + "fresh" + query) == empty
                assert self.preview(prefix + "saved" + query) == empty
                with pytest.raises(taos.Error):
                    tdSql.cursor.execute("describe " + prefix + "saved as select ts, absent_col from src")
                control_received.clear()
                tdSql.execute("insert into src values(now + 1s, 18) control_src values(now + 1s, 18)")
                assert control_received.wait(timeout=60), "Control stream did not notify after preview"
                assert not preview_received.wait(timeout=3)
                assert snapshot() == before
            finally:
                server.shutdown()
                thread.join()

    def test_same_name_concurrently(self):
        """Verify concurrent previews of an existing stream name.

        Synchronize independent connections and check the original definition after a failed preview.

        Catalog:
            - Streams:02-Stream:Describe

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: 7181618513

        History:
            - 2026-11-30 Codex Created
        """
        self.prepare("preview_concurrent")
        body = "s interval(1m) from src into dst as select ts, v as "
        tdSql.execute("create stream " + body + "original from src")
        tdSql.query("show create stream s")
        original = tdSql.queryResult
        gate = Barrier(2)

        def run(option, alias):
            with self.connect(database="preview_concurrent") as conn:
                cursor = conn.cursor()
                gate.wait(timeout=30)
                cursor.execute(f"describe create stream {option}{body}{alias} from src")
                return [row[0] for row in cursor.fetchall()]

        with ThreadPoolExecutor(2) as pool:
            left = pool.submit(run, "", "left_val")
            right = pool.submit(run, "if not exists ", "right_val")
            assert left.result() == ["ts", "left_val"]
            assert right.result() == ["ts", "right_val"]
        with pytest.raises(taos.Error):
            tdSql.cursor.execute("describe create stream if not exists " + body + "bad from absent_src")
        tdSql.query("show create stream s")
        assert tdSql.queryResult == original
