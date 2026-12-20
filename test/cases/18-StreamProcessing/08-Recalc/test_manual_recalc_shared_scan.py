import re
import time
from pathlib import Path

from new_test_framework.utils import tdDnodes, tdSql, tdStream


class TestManualRecalcSharedScan:
    updatecfgDict = {
        "stDebugFlag": 135,
        "asyncLog": 0,
        "numOfStreamRunnerDeploys": 3,
        "numOfStreamRunnerReplicas": 1,
    }

    def test_virtual_groups_share_history_reads(self, request):
        """Check one shared first-timestamp scan and independent group results.

        Recalculate multiple virtual-table groups over the same bounded range.
        Verify that they share the first-timestamp read and write the expected
        rows to their respective output subtables.

        Since: v3.4.4.7

        Catalog: Streams:Recalculation

        Labels: stream,recalc,virtual-table,ci

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7211577232
        """
        self._check_shared_history_reads(request, open_ended=False)

    def test_virtual_groups_share_open_ended_history_reads(self, request):
        """Share the scan when all groups have the same implicit end.

        Omit TO from the recalculation request and verify that virtual-table
        groups with the same scan bounds share the first-timestamp read.

        Since: v3.4.4.7
        """
        self._check_shared_history_reads(request, open_ended=True)

    def test_virtual_groups_share_different_scan_ends(self, request):
        """Stop each group at its own implicit end while sharing the scan.

        Recalculate virtual-table groups with different captured scan ends and
        verify that each group writes results only through its own upper bound.

        Since: v3.4.4.7
        """
        self._check_shared_history_reads(request, open_ended=True, different_ends=True)

    def test_tag_groups_share_history_reads(self, request):
        """Share source probes across tag groups and retain empty windows.

        Recalculate tag-partitioned virtual tables with empty windows enabled.
        Verify shared first-timestamp reads and correct results for each tag.

        Since: v3.4.4.7
        """
        self._check_tag_groups(request, ignore_nodata=False)

    def test_tag_groups_share_metadata_reads(self, request):
        """Reuse historical metadata for tag groups that skip empty windows.

        Recalculate tag-partitioned virtual tables with IGNORE_NODATA_TRIGGER.
        Verify that groups share historical metadata reads and omit empty windows.

        Since: v3.4.4.7
        """
        self._check_tag_groups(request, ignore_nodata=True)

    def test_virtual_cumulative_windows_read_each_window(self, request):
        """Read overlapping cumulative windows independently.

        Verify independent cumulative state and per-window Reader ranges for
        multiple virtual groups with rows exactly on the window boundaries.

        Since: v3.4.4.7
        """
        self._check_virtual_cumulative_windows(request)

    def _check_virtual_cumulative_windows(self, request):
        db = "recalc_cumulative_windows"
        functions = {"d": "diff(val)", "c": "csum(val)", "m": "mavg(val, 2)"}
        hour = 3_600_000
        start = 1_782_864_000_000
        tdStream.ensureSnode(1)

        def cleanup():
            for name in functions:
                tdSql.execute(f"drop stream if exists {db}.cumulative_{name}")
            tdSql.execute(f"drop database if exists {db}")

        cleanup()
        tdSql.execute(f"create database {db} vgroups 1 keep 3650")
        request.addfinalizer(cleanup)
        tdSql.execute(f"create stable {db}.meters (ts timestamp, val int) tags(site int) virtual 1")
        for group in range(2):
            tdSql.execute(f"create table {db}.src{group} (ts timestamp, val int)")
            tdSql.execute(f"create vtable {db}.vt{group} (val from {db}.src{group}.val) "
                          f"using {db}.meters tags({group})")
            rows = " ".join(f"({start + index * hour},{(group + 1) * index * index})" for index in range(12))
            tdSql.execute(f"insert into {db}.src{group} values {rows}")

        for name, expr in functions.items():
            tdSql.execute(
                f"create stream {db}.cumulative_{name} interval(2h) sliding(1h) from {db}.meters partition by tbname "
                f"stream_options(ignore_disorder) into {db}.out_{name} output_subtable(concat('{name}_', tbname)) "
                f"as select _twend+0s as ts, {expr} as val from %%tbname where ts > _twstart and ts <= _twend"
            )
            tdStream.checkStreamStatus(f"cumulative_{name}")
            stream_id = self._stream_id(f"cumulative_{name}")
            self._recalculate(db, f"cumulative_{name}", start, f" to {start + 10 * hour}")
            tdSql.query(f"select tbname, cast(ts as bigint), val from {db}.out_{name} "
                        f"where ts between {start + hour} and {start + 11 * hour} order by tbname,ts")
            tdSql.checkRows(22)
            for group in range(2):
                for index in range(1, 12):
                    row = group * 11 + index - 1
                    prior, current = (index - 1) ** 2, index ** 2
                    value = {"d": current - prior, "c": current + prior, "m": (current + prior) / 2}[name]
                    tdSql.checkData(row, 0, f"{name}_vt{group}")
                    tdSql.checkData(row, 1, start + index * hour)
                    tdSql.checkData(row, 2, (group + 1) * value)

            read_range = re.compile(rf"STREAM:{stream_id},.*type:scan time range, withExternalWindow:([01]), "
                                    r"skey:(\d+), ekey:(\d+), validRange:1")
            log_dir = Path(tdDnodes.getDnodeDir(1)) / "log"
            reads = []
            for path in log_dir.glob("taosdlog.*"):
                with path.open(encoding="utf-8", errors="replace") as log:
                    reads.extend((int(mode), int(end) - int(begin))
                                 for line in log for mode, begin, end in read_range.findall(line))
            assert reads and all(mode == 0 and span < 2 * hour for mode, span in reads), reads

    def test_count_window_groups_recalculate_independently(self, request):
        """Verify per-group Reader scans and COUNT_WINDOW results.

        Recalculate three virtual-table groups and verify their individual
        scans and output rows.

        Since: v3.4.4.7
        """
        db = "recalc_shared_count"
        stream = "shared_count"
        start = int(time.time() * 1000) - 60_000
        tdStream.ensureSnode(1)

        def cleanup():
            tdSql.execute(f"drop stream if exists {db}.{stream}")
            tdSql.execute(f"drop database if exists {db}")

        cleanup()
        tdSql.execute(f"create database {db} vgroups 1")
        request.addfinalizer(cleanup)
        tdSql.execute(f"create stable {db}.meters (ts timestamp, val int) tags (site int) virtual 1")
        for group in range(3):
            tdSql.execute(f"create table {db}.src{group} (ts timestamp, val int)")
            tdSql.execute(f"create vtable {db}.vt{group} (val from {db}.src{group}.val) "
                          f"using {db}.meters tags({group})")
            tdSql.execute(f"insert into {db}.src{group} values "
                          f"({start},1) ({start + 1000},2) ({start + 2000},3) ({start + 3000},4)")

        tdSql.execute(
            f"create stream {db}.{stream} count_window(2) from {db}.meters partition by tbname "
            f"into {db}.result "
            "output_subtable(concat('out_', tbname)) "
            "as select _twstart as ts, count(*) as n from %%tbname "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus(stream)
        stream_id = self._stream_id(stream)
        self._recalculate(db, stream, start - 1000, f" to {start + 3001}")
        tdSql.query(f"select tbname, cast(ts as bigint), n from {db}.result order by tbname,ts")
        assert list(tdSql.queryResult) == [
            (f"out_vt{group}", start + offset, 2)
            for group in range(3)
            for offset in (0, 2000)
        ]
        requests, _ = self._history_reads(stream_id)
        assert len(requests) == 3, requests

    def _check_tag_groups(self, request, *, ignore_nodata):
        db = f"recalc_shared_tag_{int(ignore_nodata)}"
        stream = f"shared_tag_{int(ignore_nodata)}"
        hour = 3_600_000
        start = (int(time.time() * 1000) // hour - 24) * hour
        end = start + 3 * hour
        tdStream.ensureSnode(1)

        def cleanup():
            tdSql.execute(f"drop stream if exists {db}.{stream}")
            tdSql.execute(f"drop database if exists {db}")

        cleanup()
        tdSql.execute(f"create database {db} vgroups 1")
        request.addfinalizer(cleanup)
        tdSql.execute(f"create stable {db}.meters (ts timestamp, val int) tags (site int) virtual 1")
        for source in ("samples", "more", "future", "empty"):
            tdSql.execute(f"create table {db}.{source} (ts timestamp, val int)")
        for table, source, site in (
            ("vt0", "samples", 0), ("vt1", "more", 0), ("vt2", "samples", 1),
            ("vt3", "future", 2), ("vt4", "empty", 3),
        ):
            tdSql.execute(f"create vtable {db}.{table} (val from {db}.{source}.val) "
                          f"using {db}.meters tags({site})")
        tdSql.execute(f"insert into {db}.samples values ({start + 1000},1) ({start + 2 * hour + 1000},2)")
        tdSql.execute(f"insert into {db}.more values ({start + 2 * hour + 2000},3)")
        tdSql.execute(f"insert into {db}.future values ({end + hour + 1000},4)")
        options = "stream_options(ignore_nodata_trigger) " if ignore_nodata else ""
        tdSql.execute(
            f"create stream {db}.{stream} interval(1h) sliding(1h) from {db}.meters "
            f"partition by site {options}into {db}.result "
            "output_subtable(concat('out_', cast(%%1 as varchar(16)))) "
            f"as select _twstart as ts, count(*) as n from {db}.samples "
            "where ts >= _twstart and ts < _twend"
        )
        tdStream.checkStreamStatus(stream)
        stream_id = self._stream_id(stream)
        self._recalculate(db, stream, start, f" to {end}")
        tdSql.query(f"select tbname, cast(ts as bigint), n from {db}.result order by tbname,ts")
        assert list(tdSql.queryResult) == [
            (f"out_{site}", start + offset * hour, count)
            for site in range(2 if ignore_nodata else 3)
            for offset, count in enumerate((1, 0, 1))
            if count or not ignore_nodata
        ]
        requests, metadata_reads = self._history_reads(stream_id)
        assert len(requests) == 1, requests
        if ignore_nodata:
            step = 10 * 24 * hour
            assert len(metadata_reads) == (end - 1) // step - start // step + 1, metadata_reads
        else:
            assert not metadata_reads, metadata_reads

    def _check_shared_history_reads(self, request, *, open_ended, different_ends=False):
        suffix = "different_ends" if different_ends else ("open" if open_ended else "scan")
        db = f"recalc_shared_{suffix}"
        stream = f"shared_{suffix}"
        hour = 3_600_000
        start = (int(time.time() * 1000) // hour - 20 * 24) * hour
        later = start + 12 * 24 * hour
        tdStream.ensureSnode(1)

        def cleanup():
            tdSql.execute(f"drop stream if exists {db}.{stream}")
            tdSql.execute(f"drop database if exists {db}")

        cleanup()
        tdSql.execute(f"create database {db} vgroups 1")
        request.addfinalizer(cleanup)
        tdSql.execute(f"create stable {db}.meters (ts timestamp, val int) tags (site int) virtual 1")
        for group in range(4):
            tdSql.execute(f"create table {db}.src{group} (ts timestamp, val int)")
            tdSql.execute(f"create vtable {db}.vt{group} (val from {db}.src{group}.val) "
                          f"using {db}.meters tags({group})")
            if group != 3:
                tdSql.execute(f"insert into {db}.src{group} values ({start + 1000},{group + 1})")
                if not different_ends or group != 0:
                    tdSql.execute(f"insert into {db}.src{group} values ({later + 1000},{group + 11})")
            if open_ended:
                frontier = start + hour if different_ends and group == 0 else later + hour
                tdSql.execute(f"insert into {db}.src{group} values ({frontier},99)")

        tdSql.execute(
            f"create stream {db}.{stream} interval(1h) sliding(1h) from {db}.meters "
            f"partition by tbname stream_options(ignore_nodata_trigger) "
            f"into {db}.result output_subtable(concat('out_', tbname)) "
            "as select _twstart as ts, last(val) as val "
            "from %%tbname where ts >= _twstart and ts < _twend"
        )
        tdStream.checkStreamStatus(stream)
        stream_id = self._stream_id(stream)
        end = "" if open_ended else f" to {later + hour}"
        self._recalculate(db, stream, start, end)

        expected = [
            (f"out_vt{group}", timestamp, value)
            for group in range(3)
            for timestamp, value in ((start, group + 1), (later, group + 11))
            if not different_ends or group != 0 or timestamp == start
        ]
        tdSql.query(f"select tbname, cast(ts as bigint), val from {db}.result "
                    f"where ts < {later + hour} order by tbname,ts")
        assert list(tdSql.queryResult) == expected
        requests, metadata_reads = self._history_reads(stream_id)
        assert len(requests) == 1, requests
        if not open_ended:
            step = 10 * 24 * hour
            assert len(metadata_reads) == (later + hour - 1) // step - start // step + 1, metadata_reads

    @staticmethod
    def _stream_id(stream):
        tdSql.query(f"select stream_id from information_schema.ins_streams where stream_name='{stream}'")
        return f"{int(str(tdSql.getData(0, 0)), 16):x}"

    @staticmethod
    def _recalculate(db, stream, start, end):
        tdSql.execute(f"recalculate stream {db}.{stream} from {start}{end}")
        tdSql.checkResultsByFunc(
            sql="select status,progress from information_schema.ins_stream_recalculates "
                f"where stream_name='{stream}'",
            func=lambda: list(tdSql.queryResult) == [("Finished", "100%")],
            retry=90,
        )

    @staticmethod
    def _history_reads(stream_id):
        first_ts = re.compile(rf"STREAM:{stream_id},.*vnodeProcessStreamFirstTsReq start")
        history_meta = re.compile(rf"STREAM:{stream_id},.*vnodeProcessStreamTsdbMetaReq start")
        log_dir = Path(tdDnodes.getDnodeDir(1)) / "log"
        requests = []
        metadata_reads = []
        for path in log_dir.glob("taosdlog.*"):
            with path.open(encoding="utf-8", errors="replace") as log:
                for line in log:
                    if first_ts.search(line):
                        requests.append(line.rstrip())
                    elif history_meta.search(line):
                        metadata_reads.append(line.rstrip())
        return requests, metadata_reads


class TestManualRecalcSharedScanOneRunner(TestManualRecalcSharedScan):
    updatecfgDict = {
        **TestManualRecalcSharedScan.updatecfgDict,
        "numOfStreamRunnerDeploys": 1,
        "numOfStreamRunnerReplicas": 1,
    }
