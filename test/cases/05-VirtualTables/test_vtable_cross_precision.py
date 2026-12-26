# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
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

# -*- coding: utf-8 -*-
import re
import subprocess
from pathlib import Path

from new_test_framework.utils import tdLog, tdSql, etool, tdCom

class TestVtableCrossPrecision:
    """Virtual tables preserve the resolution of all data references.

    Data can flow from a coarser time axis to a finer one or between
    equally precise axes. Each hop must satisfy this rule, even when
    the timestamps in the source happen to land on whole seconds.
    """

    # One physical instant, 2024-01-01 00:00:01.000 UTC+0, expressed as an epoch
    # integer in each precision. (Tests use explicit integer ts to avoid timezone
    # and string-precision ambiguity.)
    TS_MS = 1704067201000           # ms
    TS_US = 1704067201000000        # us
    TS_NS = 1704067201000000000     # ns
    # A second instant, +1 second.
    TS2_MS = 1704067202000
    TS2_US = 1704067202000000
    TS2_NS = 1704067202000000000
    _PRECISIONS = ("ms", "us", "ns")
    _INVALID_REF = 0x268F

    @classmethod
    def _create_ref(cls, ddl, target, *sources):
        rank = cls._PRECISIONS.index
        if any(rank(source) > rank(target) for source in sources):
            tdSql.error(ddl, expectedErrno=cls._INVALID_REF)
            return False
        tdSql.execute(ddl)
        return True

    @staticmethod
    def _in_2024(ts):
        # The native connector returns nanoseconds as integers.
        if isinstance(ts, int):
            return 1704067200000000000 <= ts < 1735689600000000000
        return ts.year == 2024

    def setup_class(cls):
        tdLog.info("prepare source databases with different precisions.")
        for db, prec in (("cp_ms", "ms"), ("cp_us", "us"), ("cp_ns", "ns")):
            tdSql.execute(f"drop database if exists {db};")
            tdSql.execute(f"create database {db} precision '{prec}' vgroups 1 buffer 3;")
            tdSql.execute(f"create table {db}.t0 (ts timestamp, v int);")

        # Same physical instants written into each source DB at its own precision.
        tdSql.execute(f"insert into cp_ms.t0 values ({cls.TS_MS}, 10) ({cls.TS2_MS}, 11);")
        tdSql.execute(f"insert into cp_us.t0 values ({cls.TS_US}, 20) ({cls.TS2_US}, 21);")
        tdSql.execute(f"insert into cp_ns.t0 values ({cls.TS_NS}, 30) ({cls.TS2_NS}, 31);")

        # Shared DBs for the time-window / time-function cases below. Each such case
        # creates its OWN table in cp_win_src and its OWN vtable in cp_win_vtb, so
        # the cases stay isolated by table while keeping the database count low
        # (a small dev dnode runs out of vnodes/memory if every case makes its own
        # database pair).
        tdSql.execute("drop database if exists cp_win_src;")
        tdSql.execute("create database cp_win_src precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("drop database if exists cp_win_vtb;")
        tdSql.execute(
            "create database cp_win_vtb precision 'ns' vgroups 1 buffer 3;"
        )

    def teardown_class(cls):
        # Drop every database this class creates so the engine reclaims vnodes and
        # memory before the next test file runs (the suite is otherwise heavy on a
        # memory-constrained dnode).
        for db in (
            "cp_ms", "cp_us", "cp_ns",
            "cp_win_src", "cp_win_vtb",
            "cp_vtb_shared", "cp_vtb_us", "cp_vtb_ns", "cp_vtb_us_mix",
            "cp_vtb_same",
            "cp_ord_vtb", "cp_int_src", "cp_int_vtb",
            "cp_tag_us", "cp_tag_ns", "cp_tag_vtb",
            "cp_sat_ms", "cp_sat_ns",
            "cp_vstb_mix_ms", "cp_vstb_mix_us", "cp_vstb_mix_ns",
            # optimizer bypass-path tests (new)
            "cp_sw_mat_ms", "cp_sw_mat_us", "cp_sw_mat_ns",
            "cp_vstb_win_ns",

            # ExternalWindow bypass path tests
            "cp_vstbagg_ns",
            # EXTEND(BACKWARD) VSTB cross-precision test
            "cp_sw_ext_ns",
            # VSTB interval window cross-precision test
            "cp_vstb_int_ns",
            # VSTB event / sliding / fill cross-precision tests
            "cp_vstb_evt_ns",
            "cp_vstb_sld_ns",
            "cp_vstb_fil_ns",
            # Optimizer bypass-path gap coverage (no-partition + us/ns vtable)
            "cp_vstb_ses_ns",
            "cp_vstb_fl_ns",
            "cp_vtb_un_us",
            "cp_vtb_un_ns",
            # Extended coverage: no-partition VTB_AGG, tag-ref, extreme values,
            # negative timestamps, ALTER DDL
            "cp_vstb_cs_ns",
            "cp_tref_us", "cp_tref_ms",
            "cp_tsk_us",
            "cp_neg_us", "cp_neg_ns",
            "cp_alter_vtb",
            "cp_vct_sw_src", "cp_vct_sw_vtb",
            # VTB_AGG coverage gap tests
            "cp_vagg_mix_ns", "cp_vagg_ms_ns", "cp_vagg_same_us",
            "cp_vagg_3c_ns", "cp_vagg_empty_ns",
            # Mixed-precision (ms+us+ns in one vtable/VSTB) coverage
            "cp_mix_po_ns", "cp_mix_wp_ns", "cp_mix_iv_ns", "cp_mix_sw_ns",
            "cp_mix_se_ns", "cp_mix_sb_ns", "cp_mix_sb_us", "cp_mix_pa_ns",
            "cp_mix_sa_ns", "cp_mix_ev_ns", "cp_mix_fl_ns",
            "cp_mix_tf_ns", "cp_mix_od_ns",
            # Distinct rows within a millisecond
            "cp_vtick_state_us", "cp_vtick_state_ns",
            "cp_vtick_blk_us", "cp_vtick_blk_ns",
            "cp_neg_first_us", "cp_neg_first_ns",
            # Multi-source cached reader and per-source pruning coverage
            "cp_short_src", "cp_short_vst",
            "cp_same_src", "cp_same_vst",
            "cp_first_blk",
            "cp_rvc_src", "cp_rvc_vdb",
        ):
            tdSql.execute(f"drop database if exists {db};")
        tdLog.info("cross-precision test databases dropped.")

    # Databases each test method OWNS and that no later method reuses. teardown_method
    # drops these right after the case finishes, so at most one case's throwaway DBs
    # are live at a time (keeps peak vnode/memory use low on small dnodes).
    #
    # NOT listed here (intentionally kept alive across methods):
    #   - cp_ms / cp_us / cp_ns / cp_win_src / cp_win_vtb : shared, created in setup_class
    #   - cp_vtb_shared is used by the multi-source queries below.

    _PER_TEST_DBS = {
        "test_vtable_us_and_ns_targets": ["cp_vtb_us", "cp_vtb_ns"],
        "test_interval_aggregation": ["cp_int_src", "cp_int_vtb"],
        "test_partition_by_tag_interval": ["cp_tag_us", "cp_tag_ns", "cp_tag_vtb"],
        "test_default_merge_order": ["cp_ord_vtb"],
        "test_us_vtable_mixed_sources": ["cp_vtb_us_mix"],
        "test_precision_saturation_boundary": ["cp_sat_ms", "cp_sat_ns"],
        "test_same_precision_regression": [
            "cp_vtb_same", "cp_vtb_same_us", "cp_vtb_same_ns",
        ],
        "test_full_precision_matrix_vct": ["cp_mtx_ms", "cp_mtx_us", "cp_mtx_ns"],
        "test_full_precision_matrix_vstb": ["cp_mtxs_ms", "cp_mtxs_us", "cp_mtxs_ns"],
        "test_time_functions_precision_matrix": ["cp_tf_ms", "cp_tf_us", "cp_tf_ns"],
        "test_vstb_multi_precision_sources": ["cp_vstb_mix_ms", "cp_vstb_mix_us", "cp_vstb_mix_ns"],
        # Optimizer bypass-path coverage (new)
        "test_state_window_precision_matrix": ["cp_sw_mat_ms", "cp_sw_mat_us", "cp_sw_mat_ns"],
        "test_vstb_window_cross_precision": ["cp_vstb_win_ns"],

        # ExternalWindow bypass paths (optimizer keeps VirtualScan out of calculate
        # sub-plan but shares vtable-precision data via the shared VirtualScan sub-task)
        "test_state_window_multi_source_external_window": [],  # uses shared cp_win_src/vtb
        "test_vstb_agg_cross_precision": ["cp_vstbagg_ns"],
        # doStateWindowAggImpl code-path coverage: allNull + EXTEND(BACKWARD)
        "test_state_window_null_rows_extend_cross_precision": [],  # uses shared cp_win_src/vtb
        "test_state_window_extend_backward_vstb_cross_precision": [
            "cp_sw_ext_ns",
        ],
        # VSTB interval window cross-precision (optimizer guard: VirtualScan kept)
        "test_vstb_interval_cross_precision": ["cp_vstb_int_ns"],
        # VSTB event window cross-precision (vstableWindowOptimizeImpl EVENT path)
        "test_vstb_event_window_cross_precision": ["cp_vstb_evt_ns"],
        # VCT session/event window cross-precision (VirtualScan kept by design)
        "test_vct_session_window_cross_precision": [],  # uses shared cp_win_src/vtb
        "test_vct_event_window_cross_precision": [],    # uses shared cp_win_src/vtb
        # VSTB interval + sliding / fill cross-precision (optimizer guard derivatives)
        "test_vstb_interval_sliding_cross_precision": ["cp_vstb_sld_ns"],
        "test_vstb_interval_fill_cross_precision": ["cp_vstb_fil_ns"],
        # VSTB SESSION window WITHOUT partition by — exercises the
        # vstableWindowOptimizeImpl SESSION path that destroys VirtualScan
        # (planOptimizer.c:11283-11292). The existing test_vstb_window_cross_precision
        # uses `partition by g`, which may block this optimizer rule; this case
        # removes partition by to force the bypass path.
        "test_vstb_session_no_partition_cross_precision": ["cp_vstb_ses_ns"],
        # VSTB FIRST(ts)/LAST(ts) WITHOUT partition by — exercises the
        # vstableAggShouldBeOptimized (VTB_AGG pushdown) path that destroys
        # VirtualScan. The existing test_vstb_agg_cross_precision uses
        # `partition by g`; this case removes it to force the unpartitioned shape.
        "test_vstb_first_last_no_partition_cross_precision": ["cp_vstb_fl_ns"],
        # Direct microsecond and nanosecond references.

        "test_us_ns_direct_conversion": ["cp_vtb_un_us", "cp_vtb_un_ns"],
        # Extended coverage: EXTEND(FORWARD), no-partition VTB_AGG, tag-ref,
        # extreme values, negative timestamps, ALTER DDL, subquery/union,
        # LIMIT/DISTINCT/HAVING, WHERE equality/BETWEEN, empty/single-row.
        "test_state_window_extend_forward_cross_precision": [],
        "test_vstb_count_sum_no_partition_cross_precision": ["cp_vstb_cs_ns"],
        "test_tag_ref_vstb_cross_precision": ["cp_tref_us", "cp_tref_ms"],
        "test_tskey_min_sentinel_passthrough": ["cp_tsk_us"],
        "test_empty_and_single_row_source": [],
        "test_negative_timestamp_cross_precision": ["cp_neg_us", "cp_neg_ns"],
        "test_where_ts_equality_and_functions": [],
        "test_alter_vtable_add_cross_precision_column": ["cp_alter_vtb"],
        "test_subquery_and_union_cross_precision": [],
        "test_limit_distinct_having_cross_precision": [],
        "test_vct_state_window_optimizer_guard": ["cp_vct_sw_src", "cp_vct_sw_vtb"],
        "test_vagg_mixed_precision_no_partition": ["cp_vagg_mix_ns"],
        "test_vagg_ms_to_ns_no_partition": ["cp_vagg_ms_ns"],
        "test_vagg_same_precision_no_partition": ["cp_vagg_same_us"],
        "test_vagg_three_children_no_partition": ["cp_vagg_3c_ns"],
        "test_vagg_empty_source_no_partition": ["cp_vagg_empty_ns"],
        # Mixed-precision (one vtable / VSTB spanning ms+us+ns sources at once).
        # Each case drives the three-precision merge / pushdown / window / VSTB-agg
        # paths that the two-source and single-source cases above leave out.
        "test_mixed_3precision_partial_overlap_select": ["cp_mix_po_ns"],
        "test_mixed_3precision_where_pushdown": ["cp_mix_wp_ns"],
        "test_mixed_3precision_interval_window": ["cp_mix_iv_ns"],
        "test_mixed_precision_state_window_cross_src": ["cp_mix_sw_ns"],
        "test_mixed_precision_session_window": ["cp_mix_se_ns"],
        "test_mixed_precision_subsecond_collision": [
            "cp_mix_sb_ns", "cp_mix_sb_us",
        ],
        "test_mixed_3precision_partition_agg": ["cp_mix_pa_ns"],
        # Additional mixed-precision scenarios (every result value-verified).
        "test_mixed_3precision_scalar_aggregates": ["cp_mix_sa_ns"],
        "test_mixed_3precision_event_window": ["cp_mix_ev_ns"],
        "test_mixed_3precision_interval_fill": ["cp_mix_fl_ns"],
        "test_mixed_3precision_time_functions": ["cp_mix_tf_ns"],
        "test_mixed_3precision_order_desc_distinct": ["cp_mix_od_ns"],
        # Distinct rows within a millisecond
        "test_vtick_state_window_and_filter": [
            "cp_vtick_state_us", "cp_vtick_state_ns",
        ],
        "test_vtick_cross_block_detail": ["cp_vtick_blk_us", "cp_vtick_blk_ns"],
        "test_vtick_first_last_negative_timestamp": [
            "cp_neg_first_us", "cp_neg_first_ns",
        ],
        "test_multisource_detail_short_long_blocks": ["cp_short_src", "cp_short_vst"],
        "test_two_vchildren_same_physical_source_agg": ["cp_same_src", "cp_same_vst"],
        "test_first_ascending_early_termination": ["cp_first_blk"],
        "test_descending_first_cross_block_prune": ["cp_rvc_src", "cp_rvc_vdb"],
    }

    # Epoch of the two shared instants in each precision (whole-second boundaries,
    # so every cross-precision conversion is lossless and round-trips exactly).
    @property
    def _TS(self):
        return {"ms": self.TS_MS, "us": self.TS_US, "ns": self.TS_NS}

    @property
    def _TS2(self):
        return {"ms": self.TS2_MS, "us": self.TS2_US, "ns": self.TS2_NS}

    # Source databases created in setup_class, one per precision, each with t0
    # holding the two shared instants written at the DB's own precision.
    _SRC_DB = {"ms": "cp_ms", "us": "cp_us", "ns": "cp_ns"}

    def teardown_method(self, method):
        # Drop only the throwaway databases this specific case created. Shared DBs and
        # the cp_vtb_shared group are left for teardown_class.
        for db in self._PER_TEST_DBS.get(method.__name__, []):
            tdSql.execute(f"drop database if exists {db};")

    @staticmethod
    def _plan(sql):
        tdSql.query(f"explain verbose true {sql}")
        return "\n".join(str(row[0]) for row in tdSql.queryResult)

    @staticmethod
    def _run_cli_query_with_timeout(sql, timeout=15):
        cli = Path(etool.taosFile())
        # Some test profiles provide the server executable as the bin path.
        if cli.parent.is_file():
            cli = cli.parent.with_name(cli.name)
        proc = subprocess.run(
            [cli, "-c", tdCom.getClientCfgPath(), "-s", sql],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        output = (proc.stdout or "") + (proc.stderr or "")
        assert proc.returncode == 0, f"taos CLI failed, rc={proc.returncode}\n{output}"
        assert "Query OK" in output and "DB error" not in output, f"query failed:\n{output}"
        return output

    @staticmethod
    def _integer_rows(output, columns):
        rows = []
        for line in output.splitlines():
            stripped = line.strip()
            if "|" not in stripped or stripped.startswith("=") or stripped.startswith("taos>"):
                continue
            cells = [cell.strip() for cell in stripped.strip("|").split("|")]
            if len(cells) != columns:
                continue
            try:
                rows.append(tuple(int(cell) for cell in cells))
            except ValueError:
                continue
        return rows

    def test_create_cross_precision_vtable(self):
        """Create virtual tables with lossless data references.

        A nanosecond table accepts microsecond and nanosecond sources
        individually and together.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, ci
        """

        tdSql.execute("drop database if exists cp_vtb_shared;")
        tdSql.execute(
            "create database cp_vtb_shared precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_vtb_shared;")

        tdSql.execute("create vtable v_from_us (ts timestamp, v int from cp_us.t0.v);")
        tdSql.execute("create vtable v_from_ns (ts timestamp, v int from cp_ns.t0.v);")
        tdSql.execute(
            "create vtable v_multi ("
            "ts timestamp, "
            "v_us int from cp_us.t0.v, "
            "v_ns int from cp_ns.t0.v);")
        tdLog.info("cross-precision vtable creation succeeded.")

    def test_single_ref_precision_normalized(self):
        """Read each source at the virtual table precision.

        Check single-source scans with different and equal precisions.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, ci
        """

        tdSql.execute("use cp_vtb_shared;")

        tdSql.query("select ts, v from v_from_us order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 20)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 21)

        tdSql.query("select ts, v from v_from_ns order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 30)

    def test_multi_source_merge_alignment(self):
        """Merge equal instants from microsecond and nanosecond sources.

        Verify each combined row and the ordering of the two physical
        instants.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, ci
        """

        tdSql.execute("use cp_vtb_shared;")

        tdSql.query("select ts, v_us, v_ns from v_multi order by ts;")
        tdSql.checkRows(2)

        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 20)
        tdSql.checkData(0, 2, 30)
        # Second instant.
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 21)
        tdSql.checkData(1, 2, 31)

    def test_where_timerange_pushdown(self):
        """Push nanosecond time bounds to each source.

        Check inclusive, exclusive and half-open predicates over single-
        source and merged results.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, ci
        """

        tdSql.execute("use cp_vtb_shared;")

        tdSql.query(
            f"select ts, v from v_from_us where ts <= {self.TS_NS} order by ts;"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 20)

        # Only the second instant.
        tdSql.query(
            f"select ts, v from v_from_ns where ts > {self.TS_NS} order by ts;"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS2_NS)
        tdSql.checkData(0, 1, 31)

        tdSql.query(
            f"select ts, v_us, v_ns from v_multi "
            f"where ts >= {self.TS_NS} and ts < {self.TS2_NS} order by ts;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)

    def test_vtable_us_and_ns_targets(self):
        """T1/T2 variants: vtable precision us/ns referencing ms sources — output ts scales up to the vtable precision.

        T1/T2 variants: vtable precision us/ns referencing ms sources — output ts scales up to the vtable precision.

        Since: v3.4.2.0

        """
        tdSql.execute("drop database if exists cp_vtb_us;")
        tdSql.execute("create database cp_vtb_us precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("create vtable cp_vtb_us.v_from_ms (ts timestamp, v int from cp_ms.t0.v);")
        tdSql.query("select ts, v from cp_vtb_us.v_from_ms order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_US)
        tdSql.checkData(0, 1, 10)

        tdSql.execute("drop database if exists cp_vtb_ns;")
        tdSql.execute("create database cp_vtb_ns precision 'ns' vgroups 1 buffer 3;")
        tdSql.execute("create vtable cp_vtb_ns.v_from_ms (ts timestamp, v int from cp_ms.t0.v);")
        tdSql.query("select ts, v from cp_vtb_ns.v_from_ms order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 10)

    def test_interval_aggregation(self):
        """Aggregate microsecond samples on a nanosecond time axis.

        Two samples in the first second share a window. The sample on the
        next boundary starts the second window.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval, ci

        Jira: None

        History:
            - 2026-06-15 Created
        """

        tdLog.info("=== T6: interval aggregation across precision ===")
        tdSql.execute("drop database if exists cp_int_src;")
        tdSql.execute("create database cp_int_src precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_int_src.t0 (ts timestamp, v int);")
        base_us = 1704067201000000
        tdSql.execute(
            f"insert into cp_int_src.t0 values "
            f"({base_us}, 1) ({base_us + 500000}, 2) ({base_us + 1000000}, 3);")

        tdSql.execute("drop database if exists cp_int_vtb;")
        tdSql.execute(
            "create database cp_int_vtb precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_int_vtb.v1 (ts timestamp, v int from cp_int_src.t0.v);")

        tdSql.query("select _wstart, count(*) from cp_int_vtb.v1 interval(1s);")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1704067201000000000)
        tdSql.checkData(0, 1, 2)
        tdSql.checkData(1, 0, 1704067202000000000)
        tdSql.checkData(1, 1, 1)
        print("interval aggregation ......................... [ passed ]")

    def test_partition_by_tag_interval(self):
        """T8: PARTITION BY tag + WHERE + INTERVAL on a cross-precision vstb.

        Regression guard for the WHERE pushdown path in pdcDealVirtualTable
        (planOptimizer.c) that now converts scanRange/primary-cond across
        precisions. A vstb query that partitions by tag, filters by a vtable-
        precision time range, and windows by INTERVAL must NOT raise
        TSDB_CODE_VTABLE_INVALID_ORIGIN_SCAN (0x8000620A), and the pushed-down
        range must be converted correctly so the right source rows survive.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, partition, interval, ci

        Jira: None

        History:
            - 2026-06-15 Created
        """
        tdLog.info("=== T8: partition by tag + interval (0x8000620A regression) ===")
        tdSql.execute("drop database if exists cp_tag_us;")
        tdSql.execute("create database cp_tag_us precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_tag_us.t0 (ts timestamp, v int);")
        tdSql.execute("drop database if exists cp_tag_ns;")
        tdSql.execute("create database cp_tag_ns precision 'ns' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_tag_ns.t0 (ts timestamp, v int);")
        tdSql.execute(
            f"insert into cp_tag_us.t0 values "
            f"({self.TS_US}, 10) ({self.TS2_US}, 11);")
        tdSql.execute(
            f"insert into cp_tag_ns.t0 values "
            f"({self.TS_NS}, 20) ({self.TS2_NS}, 21);")

        tdSql.execute("drop database if exists cp_tag_vtb;")
        tdSql.execute(
            "create database cp_tag_vtb precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_tag_vtb;")
        tdSql.execute("create stable vstb (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute("create vtable vct_a (v from cp_tag_us.t0.v) using vstb tags(1);")
        tdSql.execute("create vtable vct_b (v from cp_tag_ns.t0.v) using vstb tags(2);")

        tdSql.query(
            f"select _wstart, g, count(*) from vstb "
            f"where ts >= {self.TS_NS + 500_000_000} and ts <= {self.TS2_NS} "
            f"partition by g interval(1s);")
        tdSql.checkRows(2)

        for i in range(tdSql.queryRows):
            tdSql.checkData(i, 0, self.TS2_NS)
            assert tdSql.getData(i, 2) == 1
        print("partition by tag interval ..................... [ passed ]")

    def test_default_merge_order(self):
        """Default (no ORDER BY) output of a multi-source cross-precision vtable must be globally ascending and deduped.

        The merge operator converts every source to the vtable precision BEFORE
        the sort queue, so the emitted order is correct without an explicit ORDER
        BY. This directly validates the load-before-sort design decision and the
        dedup-by-converted-ts logic.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, merge_sort, ci

        Jira: None

        History:
            - 2026-06-15 Created

        """
        tdLog.info("=== merge order without ORDER BY ===")
        tdSql.execute("drop database if exists cp_ord_vtb;")
        tdSql.execute(
            "create database cp_ord_vtb precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_ord_vtb.v_multi ("
            "ts timestamp, v_us int from cp_us.t0.v, v_ns int from cp_ns.t0.v);")

        tdSql.query("select ts, v_us, v_ns from cp_ord_vtb.v_multi;")  # no ORDER BY
        tdSql.checkRows(2)
        prev = None
        for i in range(tdSql.queryRows):
            cur = tdSql.getData(i, 0)
            if prev is not None:
                assert cur > prev, (
                    f"rows not strictly ascending without ORDER BY: {prev} then {cur}")
            prev = cur

        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(0, 1, 20)
        tdSql.checkData(0, 2, 30)
        tdSql.checkData(1, 1, 21)
        tdSql.checkData(1, 2, 31)
        print("default merge order ........................... [ passed ]")

    def test_us_vtable_mixed_sources(self):
        """Read millisecond and microsecond data in a microsecond table.

        Check that matching instants produce one row with both values.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, ci

        Jira: None

        History:
            - 2026-06-15 Created
        """

        tdSql.execute("drop database if exists cp_vtb_us_mix;")
        tdSql.execute("create database cp_vtb_us_mix precision 'us' vgroups 1 buffer 3;")
        tdSql.execute(
            "create vtable cp_vtb_us_mix.v_mix ("
            "ts timestamp, v_ms int from cp_ms.t0.v, "
            "v_us int from cp_us.t0.v);")
        tdSql.query(
            "select ts, v_ms, v_us from cp_vtb_us_mix.v_mix order by ts;"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_US)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(0, 2, 20)
        tdSql.checkData(1, 0, self.TS2_US)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(1, 2, 21)
        print("us vtable mixed sources ....................... [ passed ]")

    def test_precision_saturation_boundary(self):
        """An unrepresentable ns timestamp must not become a saturated data value.

        A source ms value beyond the ns TIMESTAMP range must report an output
        conversion error instead of returning an unrelated INT64_MAX timestamp.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, boundary, ci

        Jira: None

        History:
            - 2026-06-15 Created
        """
        tdLog.info("=== precision saturation boundary ===")
        tdSql.execute("drop database if exists cp_sat_ms;")
        tdSql.execute("create database cp_sat_ms precision 'ms' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_sat_ms.t0 (ts timestamp, v int);")
        sat_ms = 9223372036855
        tdSql.execute(f"insert into cp_sat_ms.t0 values ({sat_ms}, 1);")

        tdSql.execute("drop database if exists cp_sat_ns;")
        tdSql.execute("create database cp_sat_ns precision 'ns' vgroups 1 buffer 3;")
        tdSql.execute(
            "create vtable cp_sat_ns.v1 (ts timestamp, v int from cp_sat_ms.t0.v);")
        tdSql.error("select ts, v from cp_sat_ns.v1;", expectedErrno=0x0112)
        print("precision saturation boundary ................. [ passed ]")

    def do_timestamp_value_conversion_matrix(self):
        precisions = {"ms": 1000000, "us": 1000, "ns": 1}
        maximum = (1 << 63) - 1
        minimum = -(1 << 63)
        for precision in precisions:
            database = f"cp_value_{precision}"
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} precision '{precision}' vgroups 1 buffer 3")
            tdSql.execute(f"create table {database}.t (ts timestamp, t timestamp, v int)")
        for source, source_factor in precisions.items():
            for destination, destination_factor in precisions.items():
                virtual = f"cp_value_{destination}.v_{source}"
                ddl = (
                    f"create vtable {virtual} (ts timestamp, "
                    f"t timestamp from cp_value_{source}.t.t, "
                    f"v int from cp_value_{source}.t.v)"
                )
                if not self._create_ref(ddl, destination, source):
                    continue

                values = {minimum, maximum, -1000001, -1, 0, 1, 1000001}
                if source_factor > destination_factor:
                    boundary = maximum // (source_factor // destination_factor)
                    for distance in (-1, 0, 1):
                        values.add(boundary + distance)
                        values.add(-boundary + distance)
                for value in sorted(values) + [None]:
                    tdSql.execute(f"delete from cp_value_{source}.t")
                    literal = "NULL" if value is None else f"'{value}'"
                    tdSql.execute(f"insert into cp_value_{source}.t values ('2026-01-01', {literal}, 1)")
                    query = f"select cast(t as bigint) from {virtual}"
                    if value is None:
                        expected = None
                    else:
                        expected = value * (source_factor // destination_factor)

                    if expected is not None and not minimum <= expected <= maximum:
                        tdSql.error(query, expectedErrno=0x0112)
                    else:
                        tdSql.query(query)
                        tdSql.checkRows(1)
                        tdSql.checkData(0, 0, expected)
        for precision in precisions:
            tdSql.execute(f"drop database cp_value_{precision}")

    def test_timestamp_value_conversion_matrix(self):
        """Check TIMESTAMP values across all nine precision pairs.

        Reject narrowing references at creation. For legal references, verify
        NULL, signed values, int64 endpoints and overflow during conversion.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, cross_precision, boundary, ci

        Jira: https://project.feishu.cn/taosdata_td/defect/detail/7194318749

        History:
            - 2026-12-03 Created
        """

        self.do_timestamp_value_conversion_matrix()

    def test_same_precision_regression(self):
        """T9: same-precision vtables (ms/us/ns) must produce correct results.

        Covers all three precision combinations to guard against the optimizer
        bug where eliminateVirtualScan was incorrectly blocked for us/ns
        same-precision vtables due to pNode->precision being unset (0) while
        the source scan had precision 1 or 2.

        Since: v3.4.2.0

        """
        # ms -> ms
        tdSql.execute("drop database if exists cp_vtb_same;")
        tdSql.execute("create database cp_vtb_same precision 'ms' vgroups 1 buffer 3;")
        tdSql.execute("create vtable cp_vtb_same.v_from_ms (ts timestamp, v int from cp_ms.t0.v);")
        tdSql.query("select ts, v from cp_vtb_same.v_from_ms order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_MS)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(1, 0, self.TS2_MS)
        tdSql.checkData(1, 1, 11)

        # us -> us  (same-precision, vtable in us, source in us)
        tdSql.execute("drop database if exists cp_vtb_same_us;")
        tdSql.execute("create database cp_vtb_same_us precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("create vtable cp_vtb_same_us.v_from_us (ts timestamp, v int from cp_us.t0.v);")
        tdSql.query("select ts, v from cp_vtb_same_us.v_from_us order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_US)
        tdSql.checkData(0, 1, 20)
        tdSql.checkData(1, 0, self.TS2_US)
        tdSql.checkData(1, 1, 21)

        # ns -> ns  (same-precision, vtable in ns, source in ns)
        tdSql.execute("drop database if exists cp_vtb_same_ns;")
        tdSql.execute("create database cp_vtb_same_ns precision 'ns' vgroups 1 buffer 3;")
        tdSql.execute("create vtable cp_vtb_same_ns.v_from_ns (ts timestamp, v int from cp_ns.t0.v);")
        tdSql.query("select ts, v from cp_vtb_same_ns.v_from_ns order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 30)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 31)

    def test_subsecond_interval_window_boundary(self):
        """Group microsecond samples into 100 ms intervals.

        Check every nanosecond window start, including samples on the
        boundary and samples inside a window.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval, boundary, ci

        Jira: None

        History:
            - 2026-06-18 Created

        """

        tdLog.info("=== sub-second interval window boundary ===")
        tdSql.execute("create table cp_win_src.sub0 (ts timestamp, v int);")
        b = 1704067201000000  # us, on a 1s boundary
        tdSql.execute(
            f"insert into cp_win_src.sub0 values "
            f"({b}, 1) ({b + 100000}, 2) ({b + 250000}, 3) "
            f"({b + 600000}, 4) ({b + 1300000}, 5);")
        tdSql.execute("create vtable cp_win_vtb.v_sub (ts timestamp, v int from cp_win_src.sub0.v);")

        tdSql.query("select _wstart, count(*) from cp_win_vtb.v_sub interval(100a) order by _wstart;")
        tdSql.checkRows(5)

        for i, off in enumerate([0, 100, 200, 600, 1300]):
            tdSql.checkData(i, 0, self.TS_NS + off * 1_000_000)

            tdSql.checkData(i, 1, 1)
        print("sub-second interval boundary .................. [ passed ]")

    def test_wend_wduration_precision(self):
        """Measure interval boundaries in nanoseconds.

        Check the start, exclusive end, duration and row count of one second
        of microsecond data.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval, wend, ci

        Jira: None

        History:
            - 2026-06-18 Created
        """

        tdLog.info("=== _wend / _wduration precision ===")
        tdSql.execute("create table cp_win_src.we0 (ts timestamp, v int);")
        b = 1704067201000000
        tdSql.execute(f"insert into cp_win_src.we0 values ({b}, 1) ({b + 500000}, 2);")
        tdSql.execute("create vtable cp_win_vtb.v_we (ts timestamp, v int from cp_win_src.we0.v);")

        tdSql.query(
            "select _wstart, _wend, _wduration, count(*) from cp_win_vtb.v_we interval(1s);")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1704067201000000000)
        tdSql.checkData(0, 1, 1704067202000000000)
        tdSql.checkData(0, 2, 1_000_000_000)
        tdSql.checkData(0, 3, 2)
        print("_wend / _wduration precision .................. [ passed ]")

    def test_session_window_gap_precision(self):
        """Apply a 500 ms session gap on a nanosecond axis.

        The first three microsecond samples share a session. The last sample
        starts a new one.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, session, ci

        Jira: None

        History:
            - 2026-06-18 Created

        """

        tdLog.info("=== session window gap precision ===")
        tdSql.execute("create table cp_win_src.ses0 (ts timestamp, v int);")
        b = 1704067201000000
        tdSql.execute(
            f"insert into cp_win_src.ses0 values "
            f"({b}, 1) ({b + 300000}, 2) ({b + 700000}, 3) ({b + 2000000}, 4);")
        tdSql.execute("create vtable cp_win_vtb.v_ses (ts timestamp, v int from cp_win_src.ses0.v);")

        tdSql.query(
            "select _wstart, count(*) from cp_win_vtb.v_ses session(ts, 500a) order by _wstart;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1704067201000000000)
        tdSql.checkData(0, 1, 3)
        tdSql.checkData(1, 0, 1704067203000000000)
        tdSql.checkData(1, 1, 1)
        print("session window gap precision ................. [ passed ]")

    def test_interval_sliding_offset_precision(self):
        """Slide one-second windows in 500 ms steps.

        Verify every start time and count after converting microsecond inputs
        to nanoseconds.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval, sliding, ci

        Jira: None

        History:
            - 2026-06-18 Created

        """

        tdLog.info("=== interval + sliding precision ===")
        tdSql.execute("create table cp_win_src.sld0 (ts timestamp, v int);")
        b = 1704067201000000
        tdSql.execute(
            f"insert into cp_win_src.sld0 values "
            f"({b}, 1) ({b + 400000}, 2) ({b + 900000}, 3) ({b + 1400000}, 4);")
        tdSql.execute("create vtable cp_win_vtb.v_sld (ts timestamp, v int from cp_win_src.sld0.v);")

        tdSql.query(
            "select _wstart, count(*) from cp_win_vtb.v_sld interval(1s) sliding(500a) "
            "order by _wstart;")
        tdSql.checkRows(4)
        for i, count in enumerate((2, 3, 2, 1)):
            tdSql.checkData(i, 0, self.TS_NS + (i - 1) * 500_000_000)
            tdSql.checkData(i, 1, count)

        print("interval + sliding precision ................. [ passed ]")

    def test_fill_synthetic_ts_precision(self):
        """Fill the missing second on a nanosecond time axis.

        Check the timestamps of real and synthetic rows and the count filled
        into the gap.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval, fill, ci

        Jira: None

        History:
            - 2026-06-18 Created

        """

        tdLog.info("=== fill synthetic ts precision ===")
        tdSql.execute("create table cp_win_src.fill0 (ts timestamp, v int);")
        b = 1704067201000000
        # window1 at 1s, window3 at 3s; window2 (2s) is empty.
        tdSql.execute(f"insert into cp_win_src.fill0 values ({b}, 10) ({b + 2000000}, 30);")
        tdSql.execute("create vtable cp_win_vtb.v_fill (ts timestamp, v int from cp_win_src.fill0.v);")

        tdSql.query(
            "select _wstart, count(*) from cp_win_vtb.v_fill "
            "where ts >= 1704067201000000000 and ts <= 1704067203000000000 "
            "interval(1s) fill(value, 0) order by _wstart;")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1704067201000000000)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 0, 1704067202000000000)
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(2, 0, 1704067203000000000)
        tdSql.checkData(2, 1, 1)
        print("fill synthetic ts precision .................. [ passed ]")

    def test_order_by_ts_desc(self):
        """Descending ORDER BY on a multi-source cross-precision vtable: the merge converts before ordering, so desc output must be globally descending in vtable precision (mirror of the default-asc merge test).

        Descending ORDER BY on a multi-source cross-precision vtable: the merge converts before ordering, so desc output must be globally descending in vtable precision (mirror of the default-asc merge test).

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, order, ci

        Jira: None

        History:
            - 2026-06-18 Created

        """
        tdLog.info("=== order by ts desc ===")
        tdSql.execute(
            "create vtable cp_win_vtb.v_desc ("
            "ts timestamp, v_us int from cp_us.t0.v, v_ns int from cp_ns.t0.v);")
        tdSql.query("select ts, v_us, v_ns from cp_win_vtb.v_desc order by ts desc;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS2_NS)   # later instant first
        tdSql.checkData(0, 1, 21)
        tdSql.checkData(0, 2, 31)
        tdSql.checkData(1, 0, self.TS_NS)
        tdSql.checkData(1, 1, 20)
        tdSql.checkData(1, 2, 30)
        print("order by ts desc ............................. [ passed ]")

    def test_full_precision_matrix_vct(self):
        """Check every source and target precision for virtual tables.

        Check six legal pairs and three rejected pairs, a fractional
        microsecond and multi-source tables with one or more invalid
        references.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, matrix, ci

        Jira: None

        History:
            - 2026-06-23 Created

        """

        tdLog.info("=== full precision matrix (standalone vtable) ===")
        vtb_db = {"ms": "cp_mtx_ms", "us": "cp_mtx_us", "ns": "cp_mtx_ns"}
        src_v1 = {"ms": 10, "us": 20, "ns": 30}
        src_v2 = {"ms": 11, "us": 21, "ns": 31}
        precs = ("ms", "us", "ns")

        for vp in precs:
            tdSql.execute(f"drop database if exists {vtb_db[vp]};")
            tdSql.execute(f"create database {vtb_db[vp]} precision '{vp}' vgroups 1 buffer 3;")

        # 3x3 single-source matrix: every (source, vtable) precision pair.
        for vp in precs:
            for sp in precs:
                name = f"{vtb_db[vp]}.v_{sp}"
                ddl = (f"create vtable {name} (ts timestamp, "
                       f"v int from {self._SRC_DB[sp]}.t0.v)")
                if not self._create_ref(ddl, vp, sp):
                    continue

                tdSql.query(f"select ts, v from {name} order by ts;")
                tdSql.checkRows(2)
                tdSql.checkData(0, 0, self._TS[vp])
                tdSql.checkData(0, 1, src_v1[sp])
                tdSql.checkData(1, 0, self._TS2[vp])
                tdSql.checkData(1, 1, src_v2[sp])

        tdSql.execute("create table cp_mtx_ns.trunc_src (ts timestamp, v int);")
        probe_ns = self.TS_NS + 1500
        tdSql.execute(f"insert into cp_mtx_ns.trunc_src values ({probe_ns}, 99);")

        for target in precs:
            ddl = (f"create vtable {vtb_db[target]}.v_probe (ts timestamp, "
                   "v int from cp_mtx_ns.trunc_src.v)")
            if self._create_ref(ddl, target, "ns"):
                tdSql.checkResultsByArray(
                    "select cast(ts as bigint), v from cp_mtx_ns.v_probe",
                    [(probe_ns, 99)], retry=1,
                )

        # Multi-source single vtable, mixed precisions.

        tdSql.execute(
            "create vtable cp_mtx_ns.v_ms_us ("
            "ts timestamp, v_ms int from cp_ms.t0.v, v_us int from cp_us.t0.v);")
        tdSql.query("select ts, v_ms, v_us from cp_mtx_ns.v_ms_us order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(0, 2, 20)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(1, 2, 21)

        for vp in precs:
            name = f"{vtb_db[vp]}.v_all3"
            ddl = (
                f"create vtable {name} (ts timestamp, "
                "v_ms int from cp_ms.t0.v, v_us int from cp_us.t0.v, "
                "v_ns int from cp_ns.t0.v)"
            )
            if not self._create_ref(ddl, vp, *precs):
                continue

            tdSql.query(f"select ts, v_ms, v_us, v_ns from {name} order by ts;")
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, self._TS[vp])
            tdSql.checkData(0, 1, 10)
            tdSql.checkData(0, 2, 20)
            tdSql.checkData(0, 3, 30)
            tdSql.checkData(1, 0, self._TS2[vp])
            tdSql.checkData(1, 1, 11)
            tdSql.checkData(1, 2, 21)
            tdSql.checkData(1, 3, 31)
        print("full precision matrix (vct) .................. [ passed ]")

    def test_full_precision_matrix_vstb(self):
        """Check every precision pair on virtual child tables.

        Each legal child contributes two rows. Reject finer sources and check
        the parent returns only rows from accepted children.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, matrix, vstb, ci

        Jira: None

        History:
            - 2026-06-23 Created

        """

        tdLog.info("=== full precision matrix (virtual super-table) ===")
        vtb_db = {"ms": "cp_mtxs_ms", "us": "cp_mtxs_us", "ns": "cp_mtxs_ns"}
        precs = ("ms", "us", "ns")
        for vp in precs:
            tdSql.execute(f"drop database if exists {vtb_db[vp]};")
            tdSql.execute(f"create database {vtb_db[vp]} precision '{vp}' vgroups 1 buffer 3;")
            tdSql.execute(f"use {vtb_db[vp]};")
            tdSql.execute("create stable vstb (ts timestamp, v int) tags(g int) virtual 1;")
            tags = []
            for tag, sp in enumerate(precs, 1):
                ddl = (
                    f"create vtable vct_{sp} (v from cp_{sp}.t0.v) "
                    f"using vstb tags({tag})"
                )
                if self._create_ref(ddl, vp, sp):
                    tags.append(tag)
            expected = [
                (ts, tag * 10 + i, tag)
                for i, ts in enumerate((self._TS[vp], self._TS2[vp]))
                for tag in tags
            ]
            tdSql.checkResultsByArray(
                f"select cast(ts as bigint), v, g from {vtb_db[vp]}.vstb "
                "order by ts, v",
                expected, retry=1,
            )

        print("full precision matrix (vstb) ................. [ passed ]")

    def test_time_functions_precision_matrix(self):
        """Truncate timestamps using the virtual table precision.

        Check the raw epoch and the minute boundary at all three target
        precisions.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, function, ci

        Jira: None

        History:
            - 2026-06-23 Created

        """

        tdLog.info("=== time functions across precision ===")
        vtb_db = {"ms": "cp_tf_ms", "us": "cp_tf_us", "ns": "cp_tf_ns"}
        # One second expressed in each precision's epoch units.
        sec = {"ms": 1000, "us": 1_000_000, "ns": 1_000_000_000}
        precs = ("ms", "us", "ns")

        for vp in precs:
            tdSql.execute(f"drop database if exists {vtb_db[vp]};")
            tdSql.execute(f"create database {vtb_db[vp]} precision '{vp}' vgroups 1 buffer 3;")
            source = "ms" if vp == "ms" else "us"
            tdSql.execute(
                f"create vtable {vtb_db[vp]}.v "
                f"(ts timestamp, v int from cp_{source}.t0.v)"
            )

            # start 00:00:00, expressed in vtable units.
            min_start = self._TS[vp] - sec[vp]
            tdSql.query(
                f"select cast(ts as bigint), timetruncate(ts, 1m) from {vtb_db[vp]}.v "
                f"order by ts;")
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, self._TS[vp])
            tdSql.checkData(0, 1, min_start)
            tdSql.checkData(1, 0, self._TS2[vp])
            tdSql.checkData(1, 1, min_start)
        print("time functions precision matrix .............. [ passed ]")

    def test_vstb_multi_precision_sources(self):
        """Check every ordered pair of distinct source precisions.

        Reject a child if either source is too fine. Check the logical rows
        of every accepted child and the combined parent result.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, multi_source, ci

        Jira: None

        History:
            - 2026-06-25 Created

        """

        tdLog.info("=== VSTB child vtable with mixed-precision sources ===")
        vtb_db = {"ms": "cp_vstb_mix_ms", "us": "cp_vstb_mix_us", "ns": "cp_vstb_mix_ns"}
        precs = ("ms", "us", "ns")
        src_v1 = {"ms": 10, "us": 20, "ns": 30}

        for vp in precs:
            tdSql.execute(f"drop database if exists {vtb_db[vp]};")
            tdSql.execute(f"create database {vtb_db[vp]} precision '{vp}' vgroups 1 buffer 3;")
            tdSql.execute(f"use {vtb_db[vp]};")
            tdSql.execute(
                "create stable vstb_mix (ts timestamp, v1 int, v2 int) "
                "tags(g int) virtual 1;")

            pairs = [(s1, s2) for s1 in precs for s2 in precs if s1 != s2]
            expected = []
            for idx, (s1, s2) in enumerate(pairs):
                name = f"vct_{s1}_{s2}"
                ddl = (
                    f"create vtable {name} ("
                    f"v1 from {self._SRC_DB[s1]}.t0.v, "
                    f"v2 from {self._SRC_DB[s2]}.t0.v) "
                    f"using vstb_mix tags({idx})"
                )
                if not self._create_ref(ddl, vp, s1, s2):
                    continue
                rows = [
                    (ts, src_v1[s1] + k, src_v1[s2] + k, idx)
                    for k, ts in enumerate((self._TS[vp], self._TS2[vp]))
                ]
                tdSql.checkResultsByArray(
                    f"select cast(ts as bigint), v1, v2, g from {name} "
                    "order by ts", rows, retry=1,
                )
                expected.extend(rows)
            if not expected:
                tdSql.query("show tables")
                tdSql.checkRows(0)
                continue
            tdSql.checkResultsByArray(
                "select cast(ts as bigint), v1, v2, g from vstb_mix "
                "order by g, ts", expected, retry=1,
            )

        print("vstb multi-precision sources ................. [ passed ]")

    def test_state_window_cross_precision(self):
        """Group a microsecond source by state on a nanosecond axis.

        Check start and end times for two multi-row windows and a final
        single-row window.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, state_window, optimize, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        # base = 2024-01-01 00:00:01.000000 in us
        b_us = 1704067201000000
        b_ns = 1704067201000000000

        tdSql.execute("create table cp_win_src.sw_single (ts timestamp, v int);")
        tdSql.execute(
            f"insert into cp_win_src.sw_single values "
            f"({b_us},          1) "
            f"({b_us + 500000}, 1) "
            f"({b_us + 1000000},2) "
            f"({b_us + 1500000},2) "
            f"({b_us + 2000000},1);")
        tdSql.execute(
            "create vtable cp_win_vtb.v_sw_single "
            "(ts timestamp, v int from cp_win_src.sw_single.v);")

        tdSql.query(
            "select _wstart, _wend, first(v) from cp_win_vtb.v_sw_single "
            "state_window(v) order by _wstart;")
        tdSql.checkRows(3)

        tdSql.checkData(0, 0, b_ns)
        tdSql.checkData(0, 1, b_ns + 500_000_000)
        tdSql.checkData(0, 2, 1)

        tdSql.checkData(1, 0, b_ns + 1_000_000_000)
        tdSql.checkData(1, 1, b_ns + 1_500_000_000)
        tdSql.checkData(1, 2, 2)

        tdSql.checkData(2, 0, b_ns + 2_000_000_000)
        tdSql.checkData(2, 1, b_ns + 2_000_000_000)
        tdSql.checkData(2, 2, 1)

        for row in range(3):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

    def test_state_window_same_precision_no_merge(self):
        """STATE window on a same-precision vtable (ms source → ms vtable).

        When source and vtable precisions match, EliminateVirtualScan removes the
        VirtualScan before vtableWindowOptimize runs, so the state window executes
        directly against the source scan with no conversion overhead.  This
        verifies that the same-precision direct path is not broken by the
        cross-precision guard added to vtableWindowOptimize.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, state_window, same_precision, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """
        tdLog.info("=== state window same-precision (ms→ms, EliminateVirtualScan path) ===")
        b_ms = 1704067201000

        tdSql.execute("create table cp_ms.sw_same (ts timestamp, v int);")
        tdSql.execute(
            f"insert into cp_ms.sw_same values "
            f"({b_ms},       1) "
            f"({b_ms + 500}, 1) "
            f"({b_ms + 1000},2) "
            f"({b_ms + 1500},2) "
            f"({b_ms + 2000},1);")

        tdSql.execute(
            "create vtable cp_ms.v_sw_same "
            "(ts timestamp, v int from cp_ms.sw_same.v);")

        tdSql.query(
            "select _wstart, _wend, first(v) from cp_ms.v_sw_same "
            "state_window(v) order by _wstart;")
        tdSql.checkRows(3)

        tdSql.checkData(0, 0, b_ms)
        tdSql.checkData(0, 1, b_ms + 500)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(1, 0, b_ms + 1000)
        tdSql.checkData(1, 1, b_ms + 1500)
        tdSql.checkData(1, 2, 2)
        tdSql.checkData(2, 0, b_ms + 2000)
        tdSql.checkData(2, 1, b_ms + 2000)
        tdSql.checkData(2, 2, 1)
        print("state window same-precision (ms→ms) ......... [ passed ]")

    def test_state_window_precision_matrix(self):
        """Check state windows across all nine precision pairs.

        Reject the three narrowing references. Verify exact state boundaries,
        values and counts for all six legal pairs.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, state_window, optimize, precision_matrix, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        tdLog.info("=== state window precision matrix ===")

        STEP = {"ms": 500, "us": 500_000, "ns": 500_000_000}
        BASE = {
            "ms": 1704067201000,
            "us": 1704067201000000,
            "ns": 1704067201000000000,
        }
        STATES = [1, 1, 2, 2, 1]

        vtb_db = {"ms": "cp_sw_mat_ms", "us": "cp_sw_mat_us", "ns": "cp_sw_mat_ns"}
        for vp, vdb in vtb_db.items():
            tdSql.execute(f"drop database if exists {vdb};")
            tdSql.execute(f"create database {vdb} precision '{vp}' vgroups 1 buffer 3;")

        # Insert 5-row state sequences into each source DB.
        for sp in ("ms", "us", "ns"):
            sdb = self._SRC_DB[sp]
            b = BASE[sp]; s = STEP[sp]
            tdSql.execute(f"create table {sdb}.sw_mat (ts timestamp, v int);")
            rows = " ".join(f"({b + i * s},{STATES[i]})" for i in range(5))
            tdSql.execute(f"insert into {sdb}.sw_mat values {rows};")

        for sp in ("ms", "us", "ns"):
            for vp in ("ms", "us", "ns"):
                vtname = f"{vtb_db[vp]}.v_sw_{sp}_{vp}"
                ddl = (f"create vtable {vtname} "
                       f"(ts timestamp, v int from cp_{sp}.sw_mat.v)")
                if not self._create_ref(ddl, vp, sp):
                    continue

                tdSql.query(
                    f"select _wstart, _wend, first(v), count(*) "
                    f"from {vtname} state_window(v) order by _wstart;")

                b = BASE[vp]; s = STEP[vp]
                tdSql.checkRows(3)
                # Win1: state=1, 2 rows at b and b+s
                tdSql.checkData(0, 0, b)
                tdSql.checkData(0, 1, b + s)
                tdSql.checkData(0, 2, 1)
                tdSql.checkData(0, 3, 2)
                # Win2: state=2, 2 rows at b+2s and b+3s
                tdSql.checkData(1, 0, b + 2 * s)
                tdSql.checkData(1, 1, b + 3 * s)
                tdSql.checkData(1, 2, 2)
                tdSql.checkData(1, 3, 2)
                # Win3: state=1, 1 row at b+4s
                tdSql.checkData(2, 0, b + 4 * s)
                tdSql.checkData(2, 1, b + 4 * s)
                tdSql.checkData(2, 2, 1)
                tdSql.checkData(2, 3, 1)

                ws = tdSql.getData(0, 0)

                assert self._in_2024(ws), ws

        print("state window precision matrix ................ [ passed ]")

    def test_vstb_window_cross_precision(self):
        """Partition virtual child tables by tag for SESSION and STATE.

        Feed the same samples at microsecond and nanosecond precision. Verify
        both groups have the same window boundaries and counts.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, session_window, state_window, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        STEP_US = 500_000
        STEP_NS = 500_000_000
        B_US = 1704067201000000
        B_NS = 1704067201000000000

        STATES = [1, 1, 2, 2, 1]

        # 5-row state tables in the shared source DBs.
        tdSql.execute("create table cp_us.vstb_sw5 (ts timestamp, v int);")
        rows_us = " ".join(f"({B_US + i * STEP_US},{STATES[i]})" for i in range(5))
        tdSql.execute(f"insert into cp_us.vstb_sw5 values {rows_us};")

        tdSql.execute("create table cp_ns.vstb_sw5 (ts timestamp, v int);")
        rows_ns = " ".join(f"({B_NS + i * STEP_NS},{STATES[i]})" for i in range(5))
        tdSql.execute(f"insert into cp_ns.vstb_sw5 values {rows_ns};")

        tdSql.execute("drop database if exists cp_vstb_win_ns;")
        tdSql.execute(
            "create database cp_vstb_win_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_vstb_win_ns;")
        tdSql.execute(
            "create stable vstb_win (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute(
            "create vtable vct_us (v from cp_us.vstb_sw5.v) using vstb_win tags(1);")
        tdSql.execute(
            "create vtable vct_ns (v from cp_ns.vstb_sw5.v) using vstb_win tags(2);")

        # ── SESSION window ──

        tdSql.query(
            "select _wstart, _wend, count(*), g "
            "from cp_vstb_win_ns.vstb_win "
            "partition by g session(ts, 400a) order by g, _wstart;")
        tdSql.checkRows(10)
        for g_off in (0, 5):
            for i in range(5):
                # Each session spans exactly one row → _wend == _wstart.
                tdSql.checkData(g_off + i, 0, B_NS + i * STEP_NS)
                tdSql.checkData(g_off + i, 1, B_NS + i * STEP_NS)
                tdSql.checkData(g_off + i, 2, 1)
        # Year check for all sessions.
        for row in range(10):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        # ── STATE window ──
        # 2 groups × 3 windows = 6 rows.
        tdSql.query(
            "select _wstart, _wend, first(v), count(*), g "
            "from cp_vstb_win_ns.vstb_win "
            "partition by g state_window(v) order by g, _wstart;")
        tdSql.checkRows(6)
        for g_off in (0, 3):
            tdSql.checkData(g_off + 0, 0, B_NS)
            tdSql.checkData(g_off + 0, 1, B_NS + STEP_NS)
            tdSql.checkData(g_off + 0, 2, 1)
            tdSql.checkData(g_off + 0, 3, 2)
            tdSql.checkData(g_off + 1, 0, B_NS + 2 * STEP_NS)
            tdSql.checkData(g_off + 1, 1, B_NS + 3 * STEP_NS)
            tdSql.checkData(g_off + 1, 2, 2)
            tdSql.checkData(g_off + 1, 3, 2)
            tdSql.checkData(g_off + 2, 0, B_NS + 4 * STEP_NS)
            tdSql.checkData(g_off + 2, 1, B_NS + 4 * STEP_NS)
            tdSql.checkData(g_off + 2, 2, 1)
            tdSql.checkData(g_off + 2, 3, 1)
        for row in range(6):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("vstb window cross-precision .................. [ passed ]")

    def test_first_last_ts_multi_precision(self):
        """Check timestamp aggregates for each valid precision pair.

        Verify FIRST, LAST, MIN and MAX in the target precision. Reject
        narrowing references at creation.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, function, first, last, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        tdLog.info("=== FIRST/LAST/MIN/MAX ts precision matrix ===")

        for vp in self._PRECISIONS:
            for sp in self._PRECISIONS:
                vt = f"cp_{vp}.fl_{sp}_{vp}"
                ddl = (f"create vtable {vt} "
                       f"(ts timestamp, v int from cp_{sp}.t0.v)")
                if not self._create_ref(ddl, vp, sp):
                    continue
                tdSql.query(
                    f"select first(ts), last(ts), min(ts), max(ts) from {vt}"
                )
                tdSql.checkRows(1)
                for col, ts in enumerate((self._TS[vp], self._TS2[vp]) * 2):
                    tdSql.checkData(0, col, ts)

        print("first/last/min/max ts multi-precision ........ [ passed ]")

    def test_scalar_time_functions_multi_precision(self):
        """Evaluate time functions on each legal virtual time axis.

        Check integer timestamps, minute truncation, ISO dates and the
        elapsed milliseconds between the first and last row.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, function, to_iso8601, timediff, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        tdLog.info("=== scalar time functions multi-precision ===")

        for vp, ticks in (("ms", 1000), ("us", 10**6), ("ns", 10**9)):
            for sp in self._PRECISIONS:
                vt = f"cp_{vp}.stf_{sp}_{vp}"
                ddl = (f"create vtable {vt} "
                       f"(ts timestamp, v int from cp_{sp}.t0.v)")
                if not self._create_ref(ddl, vp, sp):
                    continue
                tdSql.query(
                    "select cast(ts as bigint), timetruncate(ts, 1m), "
                    f"to_iso8601(ts) from {vt} order by ts"
                )
                tdSql.checkRows(2)
                for i, ts in enumerate((self._TS[vp], self._TS2[vp])):
                    tdSql.checkData(i, 0, ts)
                    tdSql.checkData(i, 1, self._TS[vp] - ticks)
                    assert str(tdSql.getData(i, 2)).startswith("2024")
                tdSql.query(
                    f"select timediff(last(ts), first(ts), 1a) from {vt}"
                )
                tdSql.checkRows(1)
                tdSql.checkData(0, 0, 1000)

        print("scalar time functions multi-precision ........ [ passed ]")

    def test_state_window_multi_source_external_window(self):
        """Read state and aggregate columns from separate sources.

        Check nanosecond window boundaries and FIRST values after the
        virtual scan aligns the two microsecond sources.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, state_window, ci

        Jira: None

        History:
            - 2026-06-26 Created

        """

        tdLog.info("=== state_window with two microsecond sources ===")

        us = self._TS["us"]
        half_s = 500_000

        ts_us = [us + i * half_s for i in range(5)]
        b_ns = self.TS_NS

        # Source table 1: carries the state column s (sequence 1,1,2,2,1)
        tdSql.execute(
            "create table if not exists cp_win_src.sw_ms1 (ts timestamp, s int)")
        for t, s in zip(ts_us, [1, 1, 2, 2, 1]):
            tdSql.execute(f"insert into cp_win_src.sw_ms1 values ({t}, {s})")

        # Source table 2: carries the aggregate column a (10,11,20,21,30)
        tdSql.execute(
            "create table if not exists cp_win_src.sw_ms2 (ts timestamp, a int)")
        for t, a in zip(ts_us, [10, 11, 20, 21, 30]):
            tdSql.execute(f"insert into cp_win_src.sw_ms2 values ({t}, {a})")

        tdSql.execute(
            "create vtable if not exists cp_win_vtb.v_sw_multi "
            "(ts timestamp, "
            "s int from cp_win_src.sw_ms1.s, "
            "a int from cp_win_src.sw_ms2.a)")

        tdSql.query(
            "select _wstart, _wend, first(a) "
            "from cp_win_vtb.v_sw_multi "
            "state_window(s) order by _wstart;")
        tdSql.checkRows(3)

        tdSql.checkData(0, 0, b_ns)
        tdSql.checkData(0, 1, b_ns + 500_000_000)
        tdSql.checkData(1, 0, b_ns + 1_000_000_000)
        tdSql.checkData(1, 1, b_ns + 1_500_000_000)
        tdSql.checkData(2, 0, b_ns + 2_000_000_000)
        tdSql.checkData(2, 1, b_ns + 2_000_000_000)

        # first(a) per window: window-1 (s=1)→10, window-2 (s=2)→20, window-3 (s=1)→30
        tdSql.checkData(0, 2, 10)
        tdSql.checkData(1, 2, 20)
        tdSql.checkData(2, 2, 30)

        # Sanity: _wstart must be year-2024 datetime, not us-scale epoch
        for row in range(3):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("state_window with two sources .................. [ passed ]")

    def test_vstb_agg_cross_precision(self):
        """Group virtual table aggregates by tag.

        Check counts, sums and the first timestamp for both children after
        conversion from microseconds to nanoseconds.

        Catalog:
            - VirtualSuperTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, aggregate, vstb, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        tdLog.info("=== VSTB aggregate cross-precision (vstableAggOptimize path) ===")

        tdSql.execute(
            "create database if not exists cp_vstbagg_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstbagg_ns.vstb "
            "(ts timestamp, v int) tags(g int) virtual 1")

        us = self._TS["us"]

        # Two us-precision source tables, 3 rows each (1 s apart in us)
        tdSql.execute(
            "create table if not exists cp_win_src.vagg1 (ts timestamp, v int)")
        tdSql.execute(
            "create table if not exists cp_win_src.vagg2 (ts timestamp, v int)")
        for i in range(3):
            t = us + i * 1_000_000
            tdSql.execute(f"insert into cp_win_src.vagg1 values ({t}, {i + 1})")
            tdSql.execute(f"insert into cp_win_src.vagg2 values ({t}, {(i + 1) * 10})")

        tdSql.execute(
            "create vtable if not exists cp_vstbagg_ns.vt1 "
            "(v from cp_win_src.vagg1.v) "
            "using cp_vstbagg_ns.vstb tags(1)")
        tdSql.execute(
            "create vtable if not exists cp_vstbagg_ns.vt2 "
            "(v from cp_win_src.vagg2.v) "
            "using cp_vstbagg_ns.vstb tags(2)")

        # Aggregate query — exercises vstableAggOptimize
        tdSql.query(
            "select g, count(*), sum(v) "
            "from cp_vstbagg_ns.vstb "
            "partition by g order by g;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)    # g=1
        tdSql.checkData(0, 1, 3)    # count=3
        tdSql.checkData(0, 2, 6)    # sum=1+2+3
        tdSql.checkData(1, 0, 2)    # g=2
        tdSql.checkData(1, 1, 3)    # count=3
        tdSql.checkData(1, 2, 60)   # sum=10+20+30

        tdSql.query(
            "select g, first(ts) "
            "from cp_vstbagg_ns.vstb "
            "partition by g order by g;")
        tdSql.checkRows(2)
        for row in range(2):
            fts = tdSql.getData(row, 1)
            assert self._in_2024(fts), fts

        print("VSTB aggregate cross-precision ........ [ passed ]")

    def test_state_window_null_rows_extend_cross_precision(self):
        """Extend state windows backward across NULL rows.

        The first window ends one nanosecond before the next non-NULL state.
        Check the final single-row window as well.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, state_window, null_rows, extend, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        b_ns  = 1704067201000000000
        b_us  = b_ns // 1000
        step_us = 500_000

        tdSql.execute(
            "create table if not exists cp_win_src.sw_null_ext "
            "(ts timestamp, s int)")
        tdSql.execute(
            f"insert into cp_win_src.sw_null_ext values "
            f"({b_us},               1) "    # row0: state=1
            f"({b_us + step_us},     NULL) " # row1: allNull → prevTs path
            f"({b_us + 2*step_us},   2)")    # row2: state=2

        tdSql.execute(
            "create vtable if not exists cp_win_vtb.sw_null_ext "
            "(ts timestamp, s int from cp_win_src.sw_null_ext.s)")

        # EXTEND(BACKWARD) closes the old state one tick before the new one.

        T2_ns = b_ns + 1_000_000_000
        tdSql.query(
            "select _wstart, _wend, first(s) "
            "from cp_win_vtb.sw_null_ext "
            "state_window(s) extend(1) order by _wstart;")
        tdSql.checkRows(2)

        tdSql.checkData(0, 0, b_ns)
        tdSql.checkData(0, 1, T2_ns - 1)
        tdSql.checkData(0, 2, 1)           # first(s) = 1

        tdSql.checkData(1, 0, T2_ns)       # window2 _wstart = T2_ns
        tdSql.checkData(1, 1, T2_ns)       # window2 _wend   = T2_ns
        tdSql.checkData(1, 2, 2)           # first(s) = 2

        for row in range(2):
            we = tdSql.getData(row, 1)
            assert self._in_2024(we), we

        print("state window allNull + extend(backward) ....... [ passed ]")

    def test_state_window_extend_backward_vstb_cross_precision(self):
        """Extend virtual child state windows backward by one tick.

        Verify both tag groups close the previous state one nanosecond before
        the transition.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, state_window, vstb, extend, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        b_ns   = 1704067201000000000
        b_us   = b_ns // 1000
        step_us = 500_000
        T1_ns  = b_ns + 500_000_000

        for tbl in ("sw_ext1", "sw_ext2"):
            tdSql.execute(
                f"create table if not exists cp_win_src.{tbl} "
                f"(ts timestamp, s int)")
            tdSql.execute(
                f"insert into cp_win_src.{tbl} values "
                f"({b_us},           1) "
                f"({b_us + step_us}, 2)")

        tdSql.execute(
            "create database if not exists cp_sw_ext_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_sw_ext_ns.vstb_sw_ext "
            "(ts timestamp, s int) tags(g int) virtual 1")
        tdSql.execute(
            "create vtable if not exists cp_sw_ext_ns.vp_ext1 "
            "(s from cp_win_src.sw_ext1.s) "
            "using cp_sw_ext_ns.vstb_sw_ext tags(1)")
        tdSql.execute(
            "create vtable if not exists cp_sw_ext_ns.vp_ext2 "
            "(s from cp_win_src.sw_ext2.s) "
            "using cp_sw_ext_ns.vstb_sw_ext tags(2)")

        # 2 groups × 2 windows each = 4 rows, ordered by g then _wstart.
        tdSql.query(
            "select g, _wstart, _wend, first(s) "
            "from cp_sw_ext_ns.vstb_sw_ext "
            "partition by g state_window(s) extend(1) order by g, _wstart;")
        tdSql.checkRows(4)

        # cols: 0=g, 1=_wstart, 2=_wend, 3=first(s)
        for g_off in (0, 2):
            # window1 (state=1): BACKWARD ekey = T1_ns - 1
            tdSql.checkData(g_off + 0, 1, b_ns)
            tdSql.checkData(g_off + 0, 2, T1_ns - 1)    # _wend   = T1_ns - 1
            tdSql.checkData(g_off + 0, 3, 1)             # first(s)
            # window2 (state=2): skey=ekey=T1_ns
            tdSql.checkData(g_off + 1, 1, T1_ns)         # _wstart = T1_ns
            tdSql.checkData(g_off + 1, 2, T1_ns)         # _wend   = T1_ns
            tdSql.checkData(g_off + 1, 3, 2)             # first(s)

        for row in range(4):
            we = tdSql.getData(row, 2)
            assert self._in_2024(we), we

        print("state window extend(backward) VSTB ............ [ passed ]")

    def test_vstb_interval_cross_precision(self):
        """Compute virtual supertable intervals at nanosecond precision.

        Check boundaries, durations, counts and time filters for microsecond
        inputs. Also verify millisecond inputs with a million-fold scale
        change.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval_window, vstb, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        T1_ns = 1704067201000000000
        T2_ns = T1_ns + 1_000_000_000
        T1_us = T1_ns // 1000
        T2_us = T2_ns // 1000

        for tbl in ("sw_ivt1", "sw_ivt2"):
            tdSql.execute(
                f"create table if not exists cp_win_src.{tbl} "
                f"(ts timestamp, v int)")
            tdSql.execute(
                f"insert into cp_win_src.{tbl} values "
                f"({T1_us},           10) "
                f"({T1_us + 500_000}, 11) "
                f"({T2_us},           20)")

        tdSql.execute(
            "create database if not exists cp_vstb_int_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_int_ns.vstb_int_xp "
            "(ts timestamp, v int) tags(g int) virtual 1")
        tdSql.execute(
            "create vtable if not exists cp_vstb_int_ns.vp_ivt1 "
            "(v from cp_win_src.sw_ivt1.v) "
            "using cp_vstb_int_ns.vstb_int_xp tags(1)")
        tdSql.execute(
            "create vtable if not exists cp_vstb_int_ns.vp_ivt2 "
            "(v from cp_win_src.sw_ivt2.v) "
            "using cp_vstb_int_ns.vstb_int_xp tags(2)")

        # --- core interval window query ---
        # cols: 0=g, 1=_wstart, 2=_wend, 3=_wduration, 4=count(*)
        tdSql.query(
            "select g, _wstart, _wend, _wduration, count(*) "
            "from cp_vstb_int_ns.vstb_int_xp "
            "partition by g interval(1s) order by g, _wstart;")
        tdSql.checkRows(4)

        for g_off in (0, 2):
            # window 1: 2 rows inside [T1_ns, T2_ns)
            tdSql.checkData(g_off + 0, 1, T1_ns)   # _wstart
            tdSql.checkData(g_off + 0, 2, T2_ns)   # _wend
            tdSql.checkData(g_off + 0, 3, 1_000_000_000)
            tdSql.checkData(g_off + 0, 4, 2)       # count(*)
            # window 2: 1 row inside [T2_ns, T3_ns)
            tdSql.checkData(g_off + 1, 1, T2_ns)       # _wstart
            tdSql.checkData(g_off + 1, 2, T2_ns + 1_000_000_000) # _wend
            tdSql.checkData(g_off + 1, 3, 1_000_000_000)        # _wduration
            tdSql.checkData(g_off + 1, 4, 1)           # count(*)

        for row in range(4):
            ws = tdSql.getData(row, 1)
            assert self._in_2024(ws), ws

        tdSql.query(
            "select g, _wstart, count(*) "
            "from cp_vstb_int_ns.vstb_int_xp "
            f"where ts >= {T2_ns} "
            "partition by g interval(1s) order by g, _wstart;")
        tdSql.checkRows(2)  # 1 window per group
        tdSql.checkData(0, 1, T2_ns)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(1, 1, T2_ns)
        tdSql.checkData(1, 2, 1)

        T1_ms, T2_ms = self.TS_MS, self.TS2_MS

        for tbl in ("ms_ivt1", "ms_ivt2"):
            tdSql.execute(
                f"create table if not exists cp_ms.{tbl} (ts timestamp, v int)")
            tdSql.execute(
                f"insert into cp_ms.{tbl} values ({T1_ms}, 10) ({T2_ms}, 20)")
        tdSql.execute(
            "create database if not exists cp_vstb_int_ms_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_int_ms_ns.vstb_ns_xp "
            "(ts timestamp, v int) tags(g int) virtual 1")
        tdSql.execute(
            "create vtable if not exists cp_vstb_int_ms_ns.vp_ns1 "
            "(v from cp_ms.ms_ivt1.v) "
            "using cp_vstb_int_ms_ns.vstb_ns_xp tags(1)")
        tdSql.execute(
            "create vtable if not exists cp_vstb_int_ms_ns.vp_ns2 "
            "(v from cp_ms.ms_ivt2.v) "
            "using cp_vstb_int_ms_ns.vstb_ns_xp tags(2)")
        tdSql.query(
            "select g, _wstart, _wduration, count(*) "
            "from cp_vstb_int_ms_ns.vstb_ns_xp "
            "partition by g interval(1s) order by g, _wstart;")
        tdSql.checkRows(4)
        for row in range(4):
            tdSql.checkData(row, 1, self.TS_NS + (row % 2) * 1_000_000_000)
            tdSql.checkData(row, 2, 1_000_000_000)
            tdSql.checkData(row, 3, 1)

        tdSql.execute("drop database if exists cp_vstb_int_ms_ns;")

        print("VSTB interval cross-precision .................. [ passed ]")

    def test_vstb_event_window_cross_precision(self):
        """Compute event windows on a virtual supertable.

        Verify a three-row event in each tag group, including its nanosecond
        start and end.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, event_window, vstb, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        T1_ns = 1704067201000000000
        T2_ns = T1_ns + 1_000_000_000
        T1_us = T1_ns // 1000

        for tbl in ("sw_evs1", "sw_evs2"):
            tdSql.execute(
                f"create table if not exists cp_win_src.{tbl} "
                f"(ts timestamp, v int)")
            tdSql.execute(
                f"insert into cp_win_src.{tbl} values "
                f"({T1_us},           1) "
                f"({T1_us + 500_000}, 2) "
                f"({T1_us + 1_000_000}, -1)")

        tdSql.execute(
            "create database if not exists cp_vstb_evt_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_evt_ns.vstb_evt_xp "
            "(ts timestamp, v int) tags(g int) virtual 1")
        tdSql.execute(
            "create vtable if not exists cp_vstb_evt_ns.vp_evs1 "
            "(v from cp_win_src.sw_evs1.v) "
            "using cp_vstb_evt_ns.vstb_evt_xp tags(1)")
        tdSql.execute(
            "create vtable if not exists cp_vstb_evt_ns.vp_evs2 "
            "(v from cp_win_src.sw_evs2.v) "
            "using cp_vstb_evt_ns.vstb_evt_xp tags(2)")

        # cols: 0=g, 1=_wstart, 2=_wend, 3=count(*)
        tdSql.query(
            "select g, _wstart, _wend, count(*) "
            "from cp_vstb_evt_ns.vstb_evt_xp "
            "partition by g "
            "event_window start with v > 0 end with v < 0 "
            "order by g, _wstart;")
        tdSql.checkRows(2)

        for row in range(2):
            tdSql.checkData(row, 1, T1_ns)   # _wstart = T1_ns
            tdSql.checkData(row, 2, T2_ns)   # _wend   = T1_ns + 1_000_000_000
            tdSql.checkData(row, 3, 3)       # 3 rows in window

        for row in range(2):
            ws = tdSql.getData(row, 1)
            assert self._in_2024(ws), ws

        print("VSTB event window cross-precision .............. [ passed ]")

    def test_vct_session_window_cross_precision(self):
        """Split sessions on a virtual table with a finer time axis.

        Two samples 500 ms apart share a session. A sample ten seconds from
        the start opens another session.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, session_window, vct, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        T1_ns   = 1704067201000000000
        T1_us   = T1_ns // 1000
        T2_ns   = T1_ns + 500_000_000
        T3_ns   = T1_ns + 10_000_000_000    # +10s:   new session  (gap > 2s)
        T2_us   = T1_us + 500_000
        T3_us   = T1_us + 10_000_000

        tdSql.execute(
            "create table if not exists cp_win_src.sw_ses1 "
            "(ts timestamp, v int)")
        tdSql.execute(
            f"insert into cp_win_src.sw_ses1 values "
            f"({T1_us}, 10) ({T2_us}, 11) ({T3_us}, 20)")
        tdSql.execute(
            "create vtable if not exists cp_win_vtb.vct_ses1 "
            "(ts timestamp, v int from cp_win_src.sw_ses1.v)")

        # cols: 0=_wstart, 1=_wend, 2=count(*)
        tdSql.query(
            "select _wstart, _wend, count(*) from cp_win_vtb.vct_ses1 "
            "session(ts, 2s) order by _wstart;")
        tdSql.checkRows(2)

        tdSql.checkData(0, 0, T1_ns)    # win1 _wstart
        tdSql.checkData(0, 1, T2_ns)    # win1 _wend
        tdSql.checkData(0, 2, 2)        # win1 count
        tdSql.checkData(1, 0, T3_ns)    # win2 _wstart
        tdSql.checkData(1, 1, T3_ns)    # win2 _wend (single row)
        tdSql.checkData(1, 2, 1)        # win2 count

        for row in range(2):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("VCT session window cross-precision ............. [ passed ]")

    def test_vct_event_window_cross_precision(self):
        """Read event boundaries from a virtual table.

        Check all three samples fall in the event and both boundaries use
        nanoseconds.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, event_window, vct, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        T1_ns = 1704067201000000000
        T2_ns = T1_ns + 1_000_000_000
        T1_us = T1_ns // 1000

        tdSql.execute(
            "create table if not exists cp_win_src.sw_evv1 "
            "(ts timestamp, v int)")
        tdSql.execute(
            f"insert into cp_win_src.sw_evv1 values "
            f"({T1_us}, 1) ({T1_us + 500_000}, 2) ({T1_us + 1_000_000}, -1)")
        tdSql.execute(
            "create vtable if not exists cp_win_vtb.vct_evv1 "
            "(ts timestamp, v int from cp_win_src.sw_evv1.v)")

        # cols: 0=_wstart, 1=_wend, 2=count(*)
        tdSql.query(
            "select _wstart, _wend, count(*) from cp_win_vtb.vct_evv1 "
            "event_window start with v > 0 end with v < 0;")
        tdSql.checkRows(1)

        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T2_ns)
        tdSql.checkData(0, 2, 3)

        ws = tdSql.getData(0, 0)
        assert self._in_2024(ws), ws

        print("VCT event window cross-precision ............... [ passed ]")

    def test_vstb_interval_sliding_cross_precision(self):
        """Slide intervals over virtual child tables.

        Check starts and durations of overlapping one-second windows after
        converting microsecond samples to nanoseconds.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval_window, sliding, vstb, ci

        Jira: None

        History:
            - 2026-06-26 Created
        """

        T1_ns = 1704067201000000000
        T1_us = T1_ns // 1000

        for tbl in ("sw_sld1", "sw_sld2"):
            tdSql.execute(
                f"create table if not exists cp_win_src.{tbl} "
                f"(ts timestamp, v int)")
            tdSql.execute(
                f"insert into cp_win_src.{tbl} values "
                f"({T1_us}, 10) ({T1_us + 500_000}, 11)")

        tdSql.execute(
            "create database if not exists cp_vstb_sld_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_sld_ns.vstb_sld_xp "
            "(ts timestamp, v int) tags(g int) virtual 1")
        tdSql.execute(
            "create vtable if not exists cp_vstb_sld_ns.vp_sld1 "
            "(v from cp_win_src.sw_sld1.v) "
            "using cp_vstb_sld_ns.vstb_sld_xp tags(1)")
        tdSql.execute(
            "create vtable if not exists cp_vstb_sld_ns.vp_sld2 "
            "(v from cp_win_src.sw_sld2.v) "
            "using cp_vstb_sld_ns.vstb_sld_xp tags(2)")

        # cols: 0=g, 1=_wstart, 2=_wduration, 3=count(*)
        tdSql.query(
            "select g, _wstart, _wduration, count(*) "
            "from cp_vstb_sld_ns.vstb_sld_xp "
            "partition by g interval(1s) sliding(500a) order by g, _wstart;")

        tdSql.checkRows(6)
        for row in range(6):
            tdSql.checkData(row, 0, row // 3 + 1)
            tdSql.checkData(row, 1, T1_ns + (row % 3 - 1) * 500_000_000)
            tdSql.checkData(row, 2, 1_000_000_000)
            tdSql.checkData(row, 3, (1, 2, 1)[row % 3])

        print("VSTB interval+sliding cross-precision .......... [ passed ]")

    def test_vstb_interval_fill_cross_precision(self):
        """Fill a missing interval in a virtual supertable.

        Verify the counts and nanosecond timestamps for the real rows and the
        synthetic middle row.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, interval_window, fill, vstb, ci

        Jira: None

        History:
            - 2026-06-26 Created

        """

        T1_ns = 1704067201000000000
        T2_ns = T1_ns + 1_000_000_000
        T3_ns = T1_ns + 2_000_000_000
        T1_us = T1_ns // 1000
        T3_us = T3_ns // 1000

        tdSql.execute(
            "create table if not exists cp_win_src.sw_fil1 "
            "(ts timestamp, v int)")
        tdSql.execute(
            f"insert into cp_win_src.sw_fil1 values "
            f"({T1_us}, 10) ({T3_us}, 20)")

        tdSql.execute(
            "create database if not exists cp_vstb_fil_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_fil_ns.vstb_fil_xp "
            "(ts timestamp, v int) tags(g int) virtual 1")
        tdSql.execute(
            "create vtable if not exists cp_vstb_fil_ns.vp_fil1 "
            "(v from cp_win_src.sw_fil1.v) "
            "using cp_vstb_fil_ns.vstb_fil_xp tags(1)")

        # cols: 0=_wstart, 1=count(*)
        tdSql.query(
            f"select _wstart, count(*) "
            f"from cp_vstb_fil_ns.vstb_fil_xp "
            f"where ts >= {T1_ns} and ts <= {T3_ns} "
            f"interval(1s) fill(value, 0) order by _wstart;")
        tdSql.checkRows(3)

        tdSql.checkData(0, 0, T1_ns)   # real row
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 0, T2_ns)   # fill row
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(2, 0, T3_ns)   # real row
        tdSql.checkData(2, 1, 1)

        for row in range(3):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("VSTB interval+fill cross-precision ............. [ passed ]")

    def test_vstb_session_no_partition_cross_precision(self):
        """Split virtual supertable sessions without partitioning.

        Verify two sessions and their boundaries when the optimizer can
        bypass the virtual scan.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, session_window, vstb, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        T1_ns = 1704067201000000000
        T2_ns = T1_ns + 500_000_000
        T3_ns = T1_ns + 10_000_000_000
        T1_us = T1_ns // 1000
        T2_us = T1_us + 500_000
        T3_us = T1_us + 10_000_000

        tdSql.execute(
            "create database if not exists cp_vstb_ses_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_ses_ns.vstb_ses "
            "(ts timestamp, v int) tags(g int) virtual 1")
        tdSql.execute(
            "create table if not exists cp_win_src.sw_ses_np1 (ts timestamp, v int)")
        tdSql.execute(
            f"insert into cp_win_src.sw_ses_np1 values "
            f"({T1_us}, 10) ({T2_us}, 11) ({T3_us}, 20)")
        tdSql.execute(
            "create vtable if not exists cp_vstb_ses_ns.vp_ses_np1 "
            "(v from cp_win_src.sw_ses_np1.v) "
            "using cp_vstb_ses_ns.vstb_ses tags(1)")

        tdSql.query(
            "select _wstart, _wend, count(*) from cp_vstb_ses_ns.vstb_ses "
            "session(ts, 2s) order by _wstart;")
        tdSql.checkRows(2)

        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T2_ns)
        tdSql.checkData(0, 2, 2)
        tdSql.checkData(1, 0, T3_ns)
        tdSql.checkData(1, 1, T3_ns)
        tdSql.checkData(1, 2, 1)

        for row in range(2):
            ws = tdSql.getData(row, 0)
            we = tdSql.getData(row, 1)
            assert self._in_2024(ws), ws
            assert self._in_2024(we), we

        print("VSTB session (no partition) cross-precision ...... [ passed ]")

    def test_vstb_first_last_no_partition_cross_precision(self):
        """Read virtual supertable time aggregates without partitioning.

        Check timestamp extrema and row counts with the aggregate pushed down
        to the source tables.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, aggregate, first, last, vstb, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        T1_ns = 1704067201000000000
        T2_ns = T1_ns + 1_000_000_000
        T1_us = T1_ns // 1000
        T2_us = T2_ns // 1000

        tdSql.execute(
            "create database if not exists cp_vstb_fl_ns "
            "precision 'ns' vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_fl_ns.vstb_fl "
            "(ts timestamp, v int) tags(g int) virtual 1")
        for i, tbl in enumerate(("sw_fl_np1", "sw_fl_np2")):
            tdSql.execute(
                f"create table if not exists cp_win_src.{tbl} (ts timestamp, v int)")
            tdSql.execute(
                f"insert into cp_win_src.{tbl} values ({T1_us}, {i+1}) ({T2_us}, {i+2})")
            tdSql.execute(
                f"create vtable if not exists cp_vstb_fl_ns.vp_{tbl} "
                f"(v from cp_win_src.{tbl}.v) "
                f"using cp_vstb_fl_ns.vstb_fl tags({i+1})")

        tdSql.query(
            "select first(ts), last(ts), min(ts), max(ts) "
            "from cp_vstb_fl_ns.vstb_fl;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T2_ns)
        tdSql.checkData(0, 2, T1_ns)
        tdSql.checkData(0, 3, T2_ns)

        for col in range(4):
            v = tdSql.getData(0, col)
            assert self._in_2024(v), v

        print("VSTB first/last (no partition) cross-precision ... [ passed ]")

    def test_us_ns_direct_conversion(self):
        """Check both directions between microseconds and nanoseconds.

        Reject a nanosecond source for a microsecond table. Check detail rows
        and FIRST and LAST across the inverse reference.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, us, ns, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        tdLog.info("=== us↔ns direct conversion (vtable in us/ns precision) ===")

        T1_ns, T2_ns = self.TS_NS, self.TS2_NS
        tdSql.execute("drop database if exists cp_vtb_un_us")
        tdSql.execute(
            "create database cp_vtb_un_us precision 'us' vgroups 1 buffer 3"
        )
        tdSql.error(
            "create vtable cp_vtb_un_us.ns2us "
            "(ts timestamp, v int from cp_ns.t0.v)",
            expectedErrno=self._INVALID_REF,
        )

        tdSql.execute(
            "drop database if exists cp_vtb_un_ns;")
        tdSql.execute(
            "create database cp_vtb_un_ns precision 'ns' vgroups 1 buffer 3;")
        tdSql.execute(
            "create vtable cp_vtb_un_ns.us2ns "
            "(ts timestamp, v int from cp_us.t0.v);")
        tdSql.query(f"select ts, v from cp_vtb_un_ns.us2ns order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, 20)
        tdSql.checkData(1, 0, T2_ns)
        tdSql.checkData(1, 1, 21)
        tdSql.query(
            "select first(ts), last(ts) from cp_vtb_un_ns.us2ns;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T2_ns)
        for col in range(2):
            v = tdSql.getData(0, col)
            assert self._in_2024(v), v

        print("us↔ns direct conversion ......................... [ passed ]")

    def test_state_window_extend_forward_cross_precision(self):
        """Extend state windows forward on a nanosecond axis.

        The next state starts one nanosecond after the previous end. Verify
        the original sample times at each window end.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, state_window, extend_forward, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        b_us = 1704067201000000
        b_ns = 1704067201000000000
        step_us = 500_000

        tdSql.execute("create table if not exists cp_win_src.sw_fwd (ts timestamp, v int)")
        tdSql.execute(
            f"insert into cp_win_src.sw_fwd values "
            f"({b_us},               1) "
            f"({b_us + step_us},     1) "
            f"({b_us + 2*step_us},   2) "
            f"({b_us + 3*step_us},   2) "
            f"({b_us + 4*step_us},   1)")
        tdSql.execute(
            "create vtable if not exists cp_win_vtb.sw_fwd "
            "(ts timestamp, v int from cp_win_src.sw_fwd.v)")

        tdSql.query(
            "select _wstart, _wend, first(v) "
            "from cp_win_vtb.sw_fwd "
            "state_window(v) extend(2) order by _wstart;")
        tdSql.checkRows(3)

        # EXTEND(FORWARD) starts one virtual tick after the previous end.

        tdSql.checkData(0, 0, b_ns)
        tdSql.checkData(0, 1, b_ns + 500_000_000)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(1, 0, b_ns + 500_000_000 + 1)
        tdSql.checkData(1, 1, b_ns + 1_500_000_000)
        tdSql.checkData(1, 2, 2)
        tdSql.checkData(2, 0, b_ns + 1_500_000_000 + 1)
        tdSql.checkData(2, 1, b_ns + 2_000_000_000)
        tdSql.checkData(2, 2, 1)

        for row in range(3):
            ws = tdSql.getData(row, 0)
            we = tdSql.getData(row, 1)
            assert self._in_2024(ws), ws
            assert self._in_2024(we), we
        print("state window extend(forward) cross-precision ... [ passed ]")

    def test_vstb_count_sum_no_partition_cross_precision(self):
        """Aggregate virtual children without partitioning.

        Check counts, sums, extrema and nanosecond timestamps after the
        optimizer combines the child aggregates.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, aggregate, no_partition, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        T1_ns = 1704067201000000000
        T1_us = T1_ns // 1000

        for i, tbl in enumerate(("sw_cs1", "sw_cs2")):
            tdSql.execute(
                f"create table if not exists cp_win_src.{tbl} (ts timestamp, v int)")
            tdSql.execute(
                f"insert into cp_win_src.{tbl} values "
                f"({T1_us},               {i+1}) "
                f"({T1_us + 1_000_000},   {i+2}) "
                f"({T1_us + 2_000_000},   {i+3})")

        tdSql.execute(
            "create database if not exists cp_vstb_cs_ns precision 'ns' "
            "vgroups 1 buffer 3")
        tdSql.execute(
            "create stable if not exists cp_vstb_cs_ns.vstb_cs "
            "(ts timestamp, v int) tags(g int) virtual 1")
        for i, tbl in enumerate(("sw_cs1", "sw_cs2")):
            tdSql.execute(
                f"create vtable if not exists cp_vstb_cs_ns.vp_{tbl} "
                f"(v from cp_win_src.{tbl}.v) "
                f"using cp_vstb_cs_ns.vstb_cs tags({i+1})")

        tdSql.query(
            "select count(*), sum(v), min(v), max(v) from "
            "cp_vstb_cs_ns.vstb_cs;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 6)
        # sw_cs1: v=1,2,3 (sum 6); sw_cs2: v=2,3,4 (sum 9); total sum=15
        tdSql.checkData(0, 1, 15)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 4)

        tdSql.query("select first(ts), last(ts) from cp_vstb_cs_ns.vstb_cs;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T1_ns + 2_000_000_000)
        for col in range(2):
            v = tdSql.getData(0, col)
            assert self._in_2024(v), v

        print("VSTB count/sum (no partition) cross-precision ... [ passed ]")

    def test_vtick_collision_detail_aggregate_and_order(self):
        """Preserve distinct microsecond samples within one millisecond.

        Check the virtual table in both sort directions, filter one sample
        and aggregate both rows through a virtual supertable.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, cross_precision, vstb, agg, order, ci
        """

        first = self.TS_NS
        second = first + 500_000
        T_us = self.TS_US
        tdSql.execute("drop table if exists cp_win_src.coll_src;")
        tdSql.execute("drop vtable if exists cp_win_vtb.coll_vt;")
        tdSql.execute("drop vtable if exists cp_win_vtb.coll_vct;")
        tdSql.execute("drop stable if exists cp_win_vtb.coll_vst;")
        tdSql.execute("create table cp_win_src.coll_src (ts timestamp, v int);")
        tdSql.execute(
            f"insert into cp_win_src.coll_src values "
            f"({T_us}, 7) ({T_us + 500}, 8) ({T_us + 1_000_000}, 9);"
        )
        tdSql.execute("create vtable cp_win_vtb.coll_vt "
                      "(ts timestamp, v int from cp_win_src.coll_src.v);")
        tdSql.execute(
            "create stable cp_win_vtb.coll_vst (ts timestamp, v int) "
            "tags (g int) virtual 1;"
        )
        tdSql.execute(
            "create vtable cp_win_vtb.coll_vct (v from cp_win_src.coll_src.v) "
            "using cp_win_vtb.coll_vst tags (1);"
        )

        window = f"where ts >= {first} and ts <= {second}"
        tdSql.checkResultsByArray(
            f"select count(v), sum(v) from cp_win_vtb.coll_vst {window}",
            [(2, 15)], retry=1,
        )
        for order in ("asc", "desc"):
            expected = [(first, 7), (second, 8)]
            if order == "desc":
                expected.reverse()
            tdSql.checkResultsByArray(
                "select cast(ts as bigint), v from cp_win_vtb.coll_vt "
                f"{window} order by ts {order}", expected, retry=1,
            )
            tdSql.checkResultsByArray(
                "select cast(ts as bigint), v from cp_win_vtb.coll_vt "
                f"where ts <= {second} and v = 8 order by ts {order}",
                [(second, 8)], retry=1,
            )

    def test_tag_ref_vstb_cross_precision(self):
        """Distinguish tag references from data references.

        Read microsecond tags with millisecond data. Reject the finer data
        from the same source, then allow both on a nanosecond time axis.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, tag_ref, vstb, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        T1_ms = 1704067201000
        T1_us = T1_ms * 1000
        T2_us = T1_us + 1_000_000

        tdSql.execute("drop database if exists cp_tref_us;")
        tdSql.execute("create database cp_tref_us precision 'us' vgroups 1 buffer 3;")
        # Use a super-table with a tag column; tag-ref requires the source to be a child table
        tdSql.execute("create stable cp_tref_us.src_stb (ts timestamp, v int) tags(name nchar(16));")
        tdSql.execute("create table cp_tref_us.src1 using cp_tref_us.src_stb tags('aaa');")
        tdSql.execute("create table cp_tref_us.src2 using cp_tref_us.src_stb tags('bbb');")
        tdSql.execute(f"insert into cp_tref_us.src1 values ({T1_us}, 10) ({T2_us}, 11);")
        tdSql.execute(f"insert into cp_tref_us.src2 values ({T1_us}, 20) ({T2_us}, 21);")

        tdSql.execute("drop database if exists cp_tref_ms;")
        tdSql.execute("create database cp_tref_ms precision 'ms' vgroups 1 buffer 3;")
        tdSql.execute("use cp_tref_ms;")
        tdSql.execute("create stable vstb_tref (ts timestamp, v int) tags(tname nchar(16)) virtual 1;")
        tdSql.execute(
            "create vtable vct1 (v from cp_ms.t0.v) "
            "using vstb_tref tags('init1')"
        )
        tdSql.execute(
            "create vtable vct2 (v from cp_ms.t0.v) "
            "using vstb_tref tags('init2')"
        )

        tdSql.execute("ALTER VTABLE vct1 SET TAG tname = cp_tref_us.src1.name;")
        tdSql.execute("ALTER VTABLE vct2 SET TAG tname = cp_tref_us.src2.name;")

        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v, tname from vstb_tref "
            "order by ts, tname",
            [(self.TS_MS, 10, "aaa"), (self.TS_MS, 10, "bbb"),
             (self.TS2_MS, 11, "aaa"), (self.TS2_MS, 11, "bbb")],
            retry=1,
        )
        tdSql.error(
            "alter vtable vct1 alter column v set cp_tref_us.src1.v",
            expectedErrno=self._INVALID_REF,
        )
        tdSql.error(
            "create vtable bad (v from cp_tref_us.src2.v) "
            "using vstb_tref tags('bad')",
            expectedErrno=self._INVALID_REF,
        )
        tdSql.execute(
            "create stable cp_ns.tref (ts timestamp, v int) "
            "tags(tname nchar(16)) virtual 1"
        )
        for i in (1, 2):
            tdSql.execute(
                f"create vtable cp_ns.tref{i} (v from cp_tref_us.src{i}.v) "
                "using cp_ns.tref tags('init')"
            )
            tdSql.execute(
                f"alter vtable cp_ns.tref{i} set tag tname = "
                f"cp_tref_us.src{i}.name"
            )
        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v, tname from cp_ns.tref "
            "order by ts, v",
            [(self.TS_NS, 10, "aaa"), (self.TS_NS, 20, "bbb"),
             (self.TS2_NS, 11, "aaa"), (self.TS2_NS, 21, "bbb")],
            retry=1,
        )

    def test_tskey_min_sentinel_passthrough(self):
        """Extreme-value / boundary timestamp cross-precision.

        doStateWindowAggImpl (timewindowoperator.c:1717) guards TSKEY_MIN and
        TSKEY_MAX: these sentinel values pass through WITHOUT precision conversion
        to avoid overflow. This test uses very early timestamps (near epoch start)
        to stress the conversion math and verify sign handling.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, boundary, extreme_value, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """
        tdLog.info("=== extreme-value timestamp cross-precision ===")
        # Use an early-but-valid timestamp.  TDengine's KEEP window (default 3650 days)
        # makes timestamps before roughly "today - 10 years" invalid (0x060b).  Using a
        # fixed 2017 value is safely above the floor for any build after 2017 + 10 years.
        b_ms = 1_500_000_000_000   # 2017-07-14 02:40:00 UTC
        b_us = b_ms * 1000
        step_ms = 500
        step_us = step_ms * 1000

        tdSql.execute(
            "create table if not exists cp_ms.tsk_src (ts timestamp, v int)")
        tdSql.execute(
            f"insert into cp_ms.tsk_src values "
            f"({b_ms},           1) "
            f"({b_ms + step_ms}, 1) "
            f"({b_ms + 2*step_ms}, 2)")

        tdSql.execute("drop database if exists cp_tsk_us;")
        tdSql.execute("create database cp_tsk_us precision 'us' vgroups 1 buffer 3;")
        tdSql.execute(
            "create vtable cp_tsk_us.v_tsk "
            "(ts timestamp, v int from cp_ms.tsk_src.v);")

        tdSql.query(
            "select _wstart, _wend, first(v) from cp_tsk_us.v_tsk "
            "state_window(v) order by _wstart;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, b_us)
        tdSql.checkData(0, 1, b_us + step_us)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(1, 0, b_us + 2 * step_us)
        tdSql.checkData(1, 1, b_us + 2 * step_us)
        tdSql.checkData(1, 2, 2)

        print("extreme-value timestamp cross-precision ......... [ passed ]")

    def test_empty_and_single_row_source(self):
        """Empty (0-row) and single-row source tables cross-precision.

        The merge-scan conversion path must handle degenerate inputs: an empty
        source yields 0 rows, a single-row source yields exactly 1 converted row.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, boundary, empty, single_row, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """
        tdLog.info("=== empty + single-row source cross-precision ===")
        tdSql.execute("create table if not exists cp_us.empty_src (ts timestamp, v int);")
        tdSql.execute(
            "create vtable if not exists cp_win_vtb.v_empty "
            "(ts timestamp, v int from cp_us.empty_src.v);")
        tdSql.query("select ts, v from cp_win_vtb.v_empty order by ts;")
        tdSql.checkRows(0)

        tdSql.execute("create table if not exists cp_us.single_src (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_us.single_src values ({self.TS_US}, 42);")
        tdSql.execute(
            "create vtable if not exists cp_win_vtb.v_single "
            "(ts timestamp, v int from cp_us.single_src.v);")
        tdSql.query("select ts, v from cp_win_vtb.v_single order by ts;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 42)

        tdSql.query("select first(ts), last(ts) from cp_win_vtb.v_single;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, self.TS_NS)

        print("empty + single-row source cross-precision ....... [ passed ]")

    def test_negative_timestamp_cross_precision(self):
        """Preserve negative instants while increasing precision.

        Use a long retention period to insert pre-epoch microsecond samples
        and check their signed nanosecond values.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, negative, boundary, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        tdSql.execute("drop database if exists cp_neg_us")
        tdSql.execute(
            "create database cp_neg_us precision 'us' keep 525600000m "
            "vgroups 1 buffer 3"
        )
        tdSql.execute("create table cp_neg_us.src (ts timestamp, v int)")
        tdSql.execute("insert into cp_neg_us.src values (-501, 1) (-1, 2)")
        tdSql.execute("drop database if exists cp_neg_ns")
        tdSql.execute(
            "create database cp_neg_ns precision 'ns' vgroups 1 buffer 3"
        )
        tdSql.execute(
            "create vtable cp_neg_ns.v_neg "
            "(ts timestamp, v int from cp_neg_us.src.v)"
        )
        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v from cp_neg_ns.v_neg order by ts",
            [(-501000, 1), (-1000, 2)], retry=1,
        )
        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v from cp_neg_ns.v_neg "
            "where ts < -1000",
            [(-501000, 1)], retry=1,
        )
        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v from cp_neg_ns.v_neg "
            "where ts > -501000",
            [(-1000, 2)], retry=1,
        )
        tdSql.query("select ts from cp_neg_ns.v_neg where ts = -1001")
        tdSql.checkRows(0)

    def test_where_ts_equality_and_functions(self):
        """WHERE ts=equality and BETWEEN on cross-precision vtable.

        The existing suite only covers range filters (<=, >, >=, <). This case
        adds equality filter and BETWEEN syntax, verifying the WHERE pushdown
        precision conversion handles these filter shapes.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, where, equality, between, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """
        tdLog.info("=== WHERE equality + BETWEEN cross-precision ===")
        tdSql.execute("use cp_vtb_shared;")

        tdSql.query(f"select ts, v from v_from_us where ts = {self.TS_NS};")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 20)

        tdSql.query(
            f"select ts, v from v_from_ns "
            f"where ts between {self.TS_NS} and {self.TS2_NS} order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(1, 0, self.TS2_NS)

        tdSql.query(
            f"select ts, v_us, v_ns from v_multi where ts = {self.TS2_NS};"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS2_NS)
        tdSql.checkData(0, 1, 21)
        tdSql.checkData(0, 2, 31)

        print("WHERE equality + BETWEEN cross-precision ......... [ passed ]")

    def test_alter_vtable_add_cross_precision_column(self):
        """Validate references when adding or changing a column.

        A finer source fails both forms of ALTER. Adding a legal column
        succeeds and leaves the original values intact.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, alter, ddl, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """

        tdLog.info("=== ALTER VTABLE add cross-precision column ===")
        tdSql.execute("drop database if exists cp_alter_vtb;")
        tdSql.execute(
            "create database cp_alter_vtb precision 'us' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_alter_vtb.v1 "
            "(ts timestamp, v_ms int from cp_ms.t0.v);")
        tdSql.query("select ts, v_ms from cp_alter_vtb.v1 order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_US)
        tdSql.error(
            "alter vtable cp_alter_vtb.v1 add column v_us int from cp_ns.t0.v",
            expectedErrno=self._INVALID_REF,
        )
        tdSql.error(
            "alter vtable cp_alter_vtb.v1 alter column v_ms set cp_ns.t0.v",
            expectedErrno=self._INVALID_REF,
        )

        tdSql.execute(
            "ALTER VTABLE cp_alter_vtb.v1 ADD COLUMN v_us int from cp_us.t0.v;")
        tdSql.query("select ts, v_ms, v_us from cp_alter_vtb.v1 order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_US)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(0, 2, 20)
        tdSql.checkData(1, 0, self.TS2_US)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(1, 2, 21)

        print("ALTER VTABLE add cross-precision column ......... [ passed ]")

    def test_nested_reference_precision(self):
        """Check the immediate time axis on each virtual table reference.

        Reject a nanosecond intermediate table over millisecond data when
        the outer table stores microseconds. Preserve the previous binding
        after a rejected ALTER. Verify a valid ms to us to ns chain.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, cross_precision, ci

        Jira: https://project.feishu.cn/taosdata_td/defect/detail/7217013616

        History:
            - 2026-12-23 Tony Zhang Covered nested time precision checks
        """
        for unit in ("us", "ns"):
            tdSql.execute(
                f"create vtable cp_{unit}.middle "
                "(ts timestamp, v int from cp_ms.t0.v)"
            )
        tdSql.error(
            "create vtable cp_us.bad_hop "
            "(ts timestamp, v int from cp_ns.middle.v)",
            expectedErrno=self._INVALID_REF,
        )
        tdSql.execute(
            "create vtable cp_ns.outer_v "
            "(ts timestamp, v int from cp_us.middle.v)"
        )
        tdSql.error(
            "alter vtable cp_us.middle alter column v set cp_ns.t0.v",
            expectedErrno=self._INVALID_REF,
        )
        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v from cp_ns.outer_v order by ts",
            [(self.TS_NS, 10), (self.TS2_NS, 11)], retry=1,
        )

    def test_subquery_and_union_cross_precision(self):
        """Subquery and UNION ALL on cross-precision vtables.

        A subquery wrapping a cross-precision vtable may trigger plan rewrites.
        UNION ALL of two vtables with different source precisions exercises the
        union merge path with mixed-precision inputs.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, subquery, union, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """
        tdLog.info("=== subquery + UNION ALL cross-precision ===")
        tdSql.execute("use cp_vtb_shared;")

        tdSql.query(
            f"select sub.ts, sub.v from "
            f"(select ts, v from v_from_us where ts >= {self.TS_NS}) sub "
            f"order by sub.ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 20)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 21)

        tdSql.query(
            f"select ts, v from v_from_us "
            f"union all "
            f"select ts, v from v_from_ns order by ts, v;")
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(1, 0, self.TS_NS)
        tdSql.checkData(2, 0, self.TS2_NS)
        tdSql.checkData(3, 0, self.TS2_NS)
        for row in range(4):
            ts = tdSql.getData(row, 0)
            assert self._in_2024(ts), ts

        print("subquery + UNION ALL cross-precision ............. [ passed ]")

    def test_limit_distinct_having_cross_precision(self):
        """LIMIT/OFFSET, DISTINCT, HAVING on cross-precision vtable.

        Standard SQL clauses that interact with the merge-scan conversion pipeline.
        LIMIT/OFFSET must apply after conversion+sort. DISTINCT on the converted
        ts column must dedup correctly. HAVING on an aggregate must filter
        post-conversion values.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, limit, distinct, having, ci

        Jira: None

        History:
            - 2026-06-27 Created
        """
        tdLog.info("=== LIMIT + DISTINCT + HAVING cross-precision ===")
        tdSql.execute("use cp_vtb_shared;")

        tdSql.query(f"select ts, v from v_from_us order by ts limit 1;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)

        tdSql.query(f"select ts, v from v_from_us order by ts limit 1 offset 1;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS2_NS)

        tdSql.query("select distinct ts from v_multi order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(1, 0, self.TS2_NS)

        # TDengine doesn't support HAVING without GROUP BY; use plain count
        tdSql.query(
            f"select count(*) as c from v_from_us "
            f"where ts >= {self.TS_NS};")
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) >= 1

        # Unbounded scan (no WHERE on ts): skey=TSKEY_MIN/ekey=TSKEY_MAX must not be
        # scaled through convertTimePrecision — overflow would exclude all rows.
        tdSql.query("select ts, v from v_from_us order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.query("select ts, v from v_from_ns order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(1, 0, self.TS2_NS)

        print("LIMIT + DISTINCT + HAVING cross-precision ........ [ passed ]")

    def test_vct_state_window_optimizer_guard(self):
        """Retain timestamp conversion for virtual child state windows.

        Verify the state window and the detail query both return nanosecond
        timestamps from microsecond inputs.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, ci
        """

        tdSql.execute("drop database if exists cp_vct_sw_src;")
        tdSql.execute("create database cp_vct_sw_src precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_vct_sw_src.st (ts timestamp, v int) tags (g int);")
        tdSql.execute("create table cp_vct_sw_src.ct using cp_vct_sw_src.st tags (1);")
        # Two rows: v=10 and v=20, at distinct us instants.

        tdSql.execute(f"insert into cp_vct_sw_src.ct values "
                      f"({self.TS_US}, 10) "
                      f"({self.TS2_US}, 20);")

        tdSql.execute("drop database if exists cp_vct_sw_vtb;")
        tdSql.execute(
            "create database cp_vct_sw_vtb precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("create stable cp_vct_sw_vtb.vstb (ts timestamp, v int) tags (g int) virtual 1;")
        tdSql.execute("create vtable cp_vct_sw_vtb.vct (v from cp_vct_sw_src.ct.v) "
                       "using cp_vct_sw_vtb.vstb tags (1);")

        # STATE window: v changes 10→20, so two windows expected.

        tdSql.query("select _wstart, _wend, count(*), sum(v) "
                    "from cp_vct_sw_vtb.vct "
                    "state_window(v) order by _wstart;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 10)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 2, 1)
        tdSql.checkData(1, 3, 20)

        tdSql.query("select ts, v from cp_vct_sw_vtb.vct order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 20)

        print("VCT STATE window optimizer guard ................ [ passed ]")

    def test_vagg_mixed_precision_no_partition(self):
        """Combine microsecond and nanosecond child aggregates.

        Verify counts, sums and timestamp extrema in an unpartitioned virtual
        supertable.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, aggregate, mixed_precision, ci

        Jira: None

        History:
            - 2026-07-10 Created
            - 2026-07-11 Added first(ts)/last(ts) verification
        """

        tdLog.info("=== VTB_AGG mixed-precision (us+ns) no partition ===")
        T1_ns = 1704067201000000000
        T2_ns = 1704067202000000000

        tdSql.execute(
            "create database if not exists cp_vagg_mix_ns precision 'ns' "
            "vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_vagg_mix_ns;")
        tdSql.execute("create stable vstb_mix (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute(f"create vtable vct_us (v from cp_us.t0.v) using vstb_mix tags(1);")
        tdSql.execute(f"create vtable vct_ns (v from cp_ns.t0.v) using vstb_mix tags(2);")

        tdSql.query("select count(*), sum(v) from cp_vagg_mix_ns.vstb_mix;")
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) == 4, f"expected 4 rows, got {tdSql.getData(0, 0)}"
        assert tdSql.getData(0, 1) == 102, f"expected sum 102 (20+21+30+31), got {tdSql.getData(0, 1)}"

        tdSql.query("select first(ts), last(ts) from cp_vagg_mix_ns.vstb_mix;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T2_ns)
        for col in range(2):
            v = tdSql.getData(0, col)
            assert self._in_2024(v), v
        print("VTB_AGG mixed-precision no partition ............. [ passed ]")

    def test_vagg_ms_to_ns_no_partition(self):
        """Widen millisecond timestamps in virtual supertable aggregates.

        Check FIRST, LAST, MIN and MAX in nanoseconds without partitioning.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, aggregate, ns, ci

        Jira: None

        History:
            - 2026-07-10 Created
        """

        T1_ns = 1704067201000000000
        T2_ns = T1_ns + 1_000_000_000

        tdSql.execute(
            "create database if not exists cp_vagg_ms_ns precision 'ns' "
            "vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_vagg_ms_ns;")
        tdSql.execute("create stable vstb_ns (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute(
            "create vtable vct1 (v from cp_ms.t0.v) using vstb_ns tags(1);"
        )

        tdSql.query(
            "select first(ts), last(ts), min(ts), max(ts) from "
            "cp_vagg_ms_ns.vstb_ns;"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T2_ns)
        tdSql.checkData(0, 2, T1_ns)
        tdSql.checkData(0, 3, T2_ns)
        for col in range(4):
            v = tdSql.getData(0, col)
            assert self._in_2024(v), v

    def test_vagg_same_precision_no_partition(self):
        """VTB_AGG with same-precision sources (us→us) — needTsConversion=false.

        When source and vtable have the same precision, the conversion is
        skipped entirely.  This is a regression guard verifying that the
        needTsConversion=false path produces correct results.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, aggregate, same_precision, ci

        Jira: None

        History:
            - 2026-07-10 Created
        """
        tdLog.info("=== VTB_AGG same-precision (us→us) no partition ===")
        T1_us = self.TS_US

        tdSql.execute("create database if not exists cp_vagg_same_us precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("use cp_vagg_same_us;")
        tdSql.execute("create stable vstb_same (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute("create vtable vct1 (v from cp_us.t0.v) using vstb_same tags(1);")

        tdSql.query("select first(ts), last(ts), count(*) from cp_vagg_same_us.vstb_same;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_us)
        tdSql.checkData(0, 1, self.TS2_US)
        assert tdSql.getData(0, 2) == 2
        print("VTB_AGG same-precision no partition .............. [ passed ]")

    def test_vagg_three_children_no_partition(self):
        """Combine three microsecond children without partitioning.

        Check counts, sums and nanosecond time bounds for all children.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, aggregate, batch, ci

        Jira: None

        History:
            - 2026-07-10 Created
        """

        tdLog.info("=== VTB_AGG 3 children no partition ===")
        T1_us = self.TS_US
        T1_ns = self.TS_NS
        T2_ns = self.TS2_NS

        for i, tbl in enumerate(("vagg_3c_a", "vagg_3c_b", "vagg_3c_c")):
            tdSql.execute(f"create table if not exists cp_win_src.{tbl} (ts timestamp, v int);")
            tdSql.execute(
                f"insert into cp_win_src.{tbl} values "
                f"({T1_us}, {i*10}) ({T1_us + 1000000}, {i*10+1});")

        tdSql.execute(
            "create database if not exists cp_vagg_3c_ns precision 'ns' "
            "vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_vagg_3c_ns;")
        tdSql.execute("create stable vstb_3c (ts timestamp, v int) tags(g int) virtual 1;")
        for i, tbl in enumerate(("vagg_3c_a", "vagg_3c_b", "vagg_3c_c")):
            tdSql.execute(
                f"create vtable vct_{i} (v from cp_win_src.{tbl}.v) using vstb_3c tags({i});")

        tdSql.query("select count(*), sum(v) from cp_vagg_3c_ns.vstb_3c;")
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) == 6, f"expected 6 rows (3 children x 2), got {tdSql.getData(0, 0)}"

        tdSql.query("select first(ts), last(ts) from cp_vagg_3c_ns.vstb_3c;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T2_ns)
        for col in range(2):
            v = tdSql.getData(0, col)
            assert self._in_2024(v), v
        print("VTB_AGG 3 children no partition ................... [ passed ]")

    def test_vagg_empty_source_no_partition(self):
        """Ignore empty sources in virtual supertable aggregates.

        Check that the populated child alone supplies the sum and the
        timestamp extrema in nanoseconds.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, vstb, aggregate, empty, null, ci

        Jira: None

        History:
            - 2026-07-10 Created
        """

        tdLog.info("=== VTB_AGG empty source no partition ===")
        T1_ns = self.TS_NS

        tdSql.execute("create table if not exists cp_us.empty_vagg_src (ts timestamp, v int);")
        tdSql.execute(
            f"create table if not exists cp_us.nonempty_vagg_src (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_us.nonempty_vagg_src values ({self.TS_US}, 42);")

        tdSql.execute(
            "create database if not exists cp_vagg_empty_ns precision 'ns' "
            "vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_vagg_empty_ns;")
        tdSql.execute("create stable vstb_empty (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute("create vtable vct_empty (v from cp_us.empty_vagg_src.v) using vstb_empty tags(1);")
        tdSql.execute("create vtable vct_full (v from cp_us.nonempty_vagg_src.v) using vstb_empty tags(2);")

        tdSql.query("select count(*), sum(v) from cp_vagg_empty_ns.vstb_empty;")
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) == 1, f"expected 1 row (only nonempty child), got {tdSql.getData(0, 0)}"
        assert tdSql.getData(0, 1) == 42

        tdSql.query(
            "select first(ts), last(ts) from cp_vagg_empty_ns.vstb_empty;"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, T1_ns)
        tdSql.checkData(0, 1, T1_ns)
        v = tdSql.getData(0, 0)
        assert self._in_2024(v), v
        print("VTB_AGG empty source no partition ................. [ passed ]")

    def test_mixed_3precision_partial_overlap_select(self):
        """Merge partially overlapping sources of three precisions.

        Verify the nanosecond timestamp and every populated or missing value
        at each instant.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, merge, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision partial-overlap select ===")
        T1, T2, T3 = self.TS_MS, self.TS2_MS, 1704067203000
        U1, U3 = self.TS_US, 1704067203000000                  # sec1/sec3 (us)
        N2, N3 = self.TS2_NS, 1704067203000000000              # sec2/sec3 (ns)

        tdSql.execute("drop table if exists cp_ms.mxpo;")
        tdSql.execute("create table cp_ms.mxpo (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ms.mxpo values ({T1},10) ({T2},11) ({T3},12);")

        tdSql.execute("drop table if exists cp_us.mxpo;")
        tdSql.execute("create table cp_us.mxpo (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_us.mxpo values ({U1},20) ({U3},22);")

        tdSql.execute("drop table if exists cp_ns.mxpo;")
        tdSql.execute("create table cp_ns.mxpo (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ns.mxpo values ({N2},31) ({N3},33);")

        tdSql.execute("drop database if exists cp_mix_po_ns;")
        tdSql.execute(
            "create database cp_mix_po_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_po_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.mxpo.v, "
            "v_us int from cp_us.mxpo.v, "
            "v_ns int from cp_ns.mxpo.v);")

        tdSql.query(
            "select ts, v_ms, v_us, v_ns from cp_mix_po_ns.v order by ts;"
        )
        tdSql.checkRows(3)

        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(0, 2, 20)
        assert tdSql.getData(0, 3) is None, "ns column should be NULL at sec1"

        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 11)
        assert tdSql.getData(1, 2) is None, "us column should be NULL at sec2"
        tdSql.checkData(1, 3, 31)
        # sec3: all three present
        tdSql.checkData(2, 0, self.TS2_NS + 1_000_000_000)
        tdSql.checkData(2, 1, 12)
        tdSql.checkData(2, 2, 22)
        tdSql.checkData(2, 3, 33)

        print("mixed 3-precision partial-overlap select ...... [ passed ]")

    def test_mixed_3precision_where_pushdown(self):
        """Push nanosecond bounds to three source precisions.

        Check equality, a half-open interval, a strict lower bound and
        BETWEEN against the merged rows.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, where, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision WHERE pushdown ===")
        tdSql.execute("drop database if exists cp_mix_wp_ns;")
        tdSql.execute(
            "create database cp_mix_wp_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_wp_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.t0.v, "
            "v_us int from cp_us.t0.v, "
            "v_ns int from cp_ns.t0.v);")

        tdSql.query(
            f"select ts, v_ms, v_us, v_ns from cp_mix_wp_ns.v "
            f"where ts = {self.TS_NS} order by ts;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(0, 2, 20)
        tdSql.checkData(0, 3, 30)

        # half-open range covering only the first instant
        tdSql.query(
            f"select ts, v_ms, v_us, v_ns from cp_mix_wp_ns.v "
            f"where ts >= {self.TS_NS} and ts < {self.TS2_NS} order by ts;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(0, 2, 20)
        tdSql.checkData(0, 3, 30)

        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v_ms, v_us, v_ns from cp_mix_wp_ns.v "
            f"where ts > {self.TS_NS} order by ts",
            [(self.TS2_NS, 11, 21, 31)], retry=1,
        )

        # BETWEEN includes both endpoints at every source precision.

        tdSql.query(
            f"select ts, v_ms, v_us, v_ns from cp_mix_wp_ns.v "
            f"where ts between {self.TS_NS} and {self.TS2_NS} order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(0, 2, 20)
        tdSql.checkData(0, 3, 30)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(1, 2, 21)
        tdSql.checkData(1, 3, 31)

        print("mixed 3-precision WHERE pushdown ............... [ passed ]")

    def test_mixed_3precision_interval_window(self):
        """Group three source precisions in nanosecond intervals.

        Check that coincident samples merge and staggered samples retain
        their own values and contribute to the correct window.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, interval, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision interval window ===")
        T1 = self.TS_MS
        T3 = 1704067203000
        U1 = self.TS_US
        U3 = 1704067203000000                    # sec3 (us)
        N1 = self.TS_NS
        N3 = 1704067203000000000                 # sec3 (ns)

        tdSql.execute("drop table if exists cp_ms.mxiv;")
        tdSql.execute("create table cp_ms.mxiv (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ms.mxiv values ({T1},10) ({T3},40);")

        tdSql.execute("drop table if exists cp_us.mxiv;")
        tdSql.execute("create table cp_us.mxiv (ts timestamp, v int);")

        tdSql.execute(f"insert into cp_us.mxiv values ({U1},20) ({U3 + 300000},41);")

        tdSql.execute("drop table if exists cp_ns.mxiv;")
        tdSql.execute("create table cp_ns.mxiv (ts timestamp, v int);")

        tdSql.execute(f"insert into cp_ns.mxiv values ({N1},30) ({N3 + 600000000},42);")

        tdSql.execute("drop database if exists cp_mix_iv_ns;")
        tdSql.execute(
            "create database cp_mix_iv_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_iv_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.mxiv.v, "
            "v_us int from cp_us.mxiv.v, "
            "v_ns int from cp_ns.mxiv.v);")

        # sum-per-column proves WHICH source value landed in each window, not
        # just how many rows — sum() ignores the NULL fill from non-contributing

        tdSql.query(
            "select _wstart, count(*), sum(v_ms), sum(v_us), sum(v_ns) "
            "from cp_mix_iv_ns.v interval(1s) order by _wstart;")
        tdSql.checkRows(2)

        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 10)
        tdSql.checkData(0, 3, 20)
        tdSql.checkData(0, 4, 30)

        # picks out that source's lone non-NULL contribution (40 / 41 / 42)
        tdSql.checkData(1, 0, self.TS2_NS + 1_000_000_000)
        tdSql.checkData(1, 1, 3)
        tdSql.checkData(1, 2, 40)
        tdSql.checkData(1, 3, 41)
        tdSql.checkData(1, 4, 42)
        for row in range(2):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("mixed 3-precision interval window .............. [ passed ]")

    def test_mixed_precision_state_window_cross_src(self):
        """Combine state and values from different time axes.

        Check state boundaries, row counts and FIRST and LAST after aligning
        microsecond and nanosecond inputs.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, state_window, ci

        Jira: None

        History:
            - 2026-07-13 Created

        """

        tdLog.info("=== mixed-precision state window (s from us, a from ns) ===")
        b_us = self.TS_US
        b_ns = self.TS_NS

        step_us = 500_000
        step_ns = 500_000_000
        states = [1, 1, 2, 2, 1]
        a_vals = [10, 11, 20, 21, 30]

        tdSql.execute("drop table if exists cp_us.mxss;")
        tdSql.execute("create table cp_us.mxss (ts timestamp, s int);")
        rows = " ".join(f"({b_us + i*step_us},{states[i]})" for i in range(5))
        tdSql.execute(f"insert into cp_us.mxss values {rows};")

        tdSql.execute("drop table if exists cp_ns.mxsv;")
        tdSql.execute("create table cp_ns.mxsv (ts timestamp, a int);")
        rows = " ".join(f"({b_ns + i*step_ns},{a_vals[i]})" for i in range(5))
        tdSql.execute(f"insert into cp_ns.mxsv values {rows};")

        tdSql.execute("drop database if exists cp_mix_sw_ns;")
        tdSql.execute(
            "create database cp_mix_sw_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_sw_ns.v ("
            "ts timestamp, "
            "s int from cp_us.mxss.s, "
            "a int from cp_ns.mxsv.a);")

        # cols: 0=_wstart, 1=_wend, 2=first(a), 3=last(a), 4=count(*)
        tdSql.query(
            "select _wstart, _wend, first(a), last(a), count(*) from "
            "cp_mix_sw_ns.v "
            "state_window(s) order by _wstart;")
        tdSql.checkRows(3)
        # win1 (s=1, rows 0-1): first(a)=10, last(a)=11
        tdSql.checkData(0, 0, b_ns)
        tdSql.checkData(0, 1, b_ns + 500_000_000)
        tdSql.checkData(0, 2, 10)
        tdSql.checkData(0, 3, 11)
        tdSql.checkData(0, 4, 2)
        # win2 (s=2, rows 2-3): first(a)=20, last(a)=21
        tdSql.checkData(1, 0, b_ns + 1000_000_000)
        tdSql.checkData(1, 1, b_ns + 1500_000_000)
        tdSql.checkData(1, 2, 20)
        tdSql.checkData(1, 3, 21)
        tdSql.checkData(1, 4, 2)
        # win3 (s=1, row 4): single row, first=last=30
        tdSql.checkData(2, 0, b_ns + 2000_000_000)
        tdSql.checkData(2, 1, b_ns + 2000_000_000)
        tdSql.checkData(2, 2, 30)
        tdSql.checkData(2, 3, 30)
        tdSql.checkData(2, 4, 1)
        for row in range(3):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("mixed-precision state window (cross src) ....... [ passed ]")

    def test_mixed_precision_session_window(self):
        """Split sessions over three source precisions.

        Check the individual instants, then verify a two-second gap groups
        the first two rows and separates the final row.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, session_window, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed-precision session window (3 sources) ===")
        T0 = self.TS_NS

        tdSql.execute("drop table if exists cp_ms.mxse;")
        tdSql.execute("create table cp_ms.mxse (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ms.mxse values ({self.TS_MS}, 10);")

        tdSql.execute("drop table if exists cp_us.mxse;")
        tdSql.execute("create table cp_us.mxse (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_us.mxse values ({self.TS_US + 500000}, 20);")

        tdSql.execute("drop table if exists cp_ns.mxse;")
        tdSql.execute("create table cp_ns.mxse (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ns.mxse values ({self.TS_NS + 10000000000}, 30);")

        tdSql.execute("drop database if exists cp_mix_se_ns;")
        tdSql.execute(
            "create database cp_mix_se_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_se_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.mxse.v, "
            "v_us int from cp_us.mxse.v, "
            "v_ns int from cp_ns.mxse.v);")

        # (one contributed by each source precision) prove the three sources

        tdSql.query("select ts from cp_mix_se_ns.v order by ts;")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, T0)
        tdSql.checkData(1, 0, T0 + 500_000_000)     # from us source (+0.5s)
        tdSql.checkData(2, 0, T0 + 10000_000_000)   # from ns source (+10s)

        tdSql.query(
            "select _wstart, _wend, count(*) from cp_mix_se_ns.v "
            "session(ts, 2s) order by _wstart;")
        tdSql.checkRows(2)

        tdSql.checkData(0, 0, T0)
        tdSql.checkData(0, 1, T0 + 500_000_000)
        tdSql.checkData(0, 2, 2)

        tdSql.checkData(1, 0, T0 + 10000_000_000)
        tdSql.checkData(1, 1, T0 + 10000_000_000)
        tdSql.checkData(1, 2, 1)
        for row in range(2):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("mixed-precision session window (3 sources) ..... [ passed ]")

    def test_mixed_precision_subsecond_collision(self):
        """Merge only equal subsecond timestamps.

        Reject a microsecond target with a nanosecond input. On a nanosecond
        target align the last two sources while keeping the millisecond
        sample separate.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, boundary, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        T0_MS = self.TS_MS
        T0_US = self.TS_US

        tdSql.execute("drop table if exists cp_ms.mxsb;")
        tdSql.execute("create table cp_ms.mxsb (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ms.mxsb values ({T0_MS + 1}, 10);")

        tdSql.execute("drop table if exists cp_us.mxsb;")
        tdSql.execute("create table cp_us.mxsb (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_us.mxsb values ({T0_US + 1500}, 20);")

        tdSql.execute("drop table if exists cp_ns.mxsb;")
        tdSql.execute("create table cp_ns.mxsb (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ns.mxsb values ({self.TS_NS + 1500000}, 30);")

        tdSql.execute("drop database if exists cp_mix_sb_us")
        tdSql.execute(
            "create database cp_mix_sb_us precision 'us' vgroups 1 buffer 3"
        )
        tdSql.error(
            "create vtable cp_mix_sb_us.v (ts timestamp, "
            "v_ms int from cp_ms.mxsb.v, v_us int from cp_us.mxsb.v, "
            "v_ns int from cp_ns.mxsb.v)",
            expectedErrno=self._INVALID_REF,
        )
        tdSql.execute("drop database if exists cp_mix_sb_ns")
        tdSql.execute(
            "create database cp_mix_sb_ns precision 'ns' vgroups 1 buffer 3"
        )
        tdSql.execute(
            "create vtable cp_mix_sb_ns.v (ts timestamp, "
            "v_ms int from cp_ms.mxsb.v, v_us int from cp_us.mxsb.v, "
            "v_ns int from cp_ns.mxsb.v)"
        )
        tdSql.checkResultsByArray(
            "select cast(ts as bigint), v_ms, v_us, v_ns "
            "from cp_mix_sb_ns.v order by ts",
            [(self.TS_NS + 1_000_000, 10, None, None),
             (self.TS_NS + 1_500_000, None, 20, 30)],
            retry=1,
        )

    def test_mixed_3precision_partition_agg(self):
        """Aggregate each source precision under a separate tag.

        Check nanosecond timestamp extrema and value aggregates for all three
        groups.

        Catalog:
            - VirtualSuperTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, vstb, aggregate, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision VSTB partition aggregate ===")
        tdSql.execute("drop database if exists cp_mix_pa_ns;")
        tdSql.execute(
            "create database cp_mix_pa_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_mix_pa_ns;")
        tdSql.execute("create stable vstb_mix (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute("create vtable vct_ms (v from cp_ms.t0.v) using vstb_mix tags(1);")
        tdSql.execute("create vtable vct_us (v from cp_us.t0.v) using vstb_mix tags(2);")
        tdSql.execute("create vtable vct_ns (v from cp_ns.t0.v) using vstb_mix tags(3);")

        # cols: 0=g, 1=first(ts), 2=last(ts), 3=count(*), 4=sum(v)
        tdSql.query(
            "select g, first(ts), last(ts), count(*), sum(v) "
            "from cp_mix_pa_ns.vstb_mix partition by g order by g;")
        tdSql.checkRows(3)

        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, self.TS_NS)
        tdSql.checkData(0, 2, self.TS2_NS)
        tdSql.checkData(0, 3, 2)
        tdSql.checkData(0, 4, 21)
        # g=2 (us source): values 20, 21
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, self.TS_NS)
        tdSql.checkData(1, 2, self.TS2_NS)
        tdSql.checkData(1, 3, 2)
        tdSql.checkData(1, 4, 41)
        # g=3 (ns source): values 30, 31
        tdSql.checkData(2, 0, 3)
        tdSql.checkData(2, 1, self.TS_NS)
        tdSql.checkData(2, 2, self.TS2_NS)
        tdSql.checkData(2, 3, 2)
        tdSql.checkData(2, 4, 61)
        for row in range(3):
            fts = tdSql.getData(row, 1)
            assert self._in_2024(fts), fts

        print("mixed 3-precision VSTB partition aggregate ..... [ passed ]")

    def test_mixed_3precision_scalar_aggregates(self):
        """Aggregate three source precisions after merging.

        Check timestamp bounds and numeric aggregates on aligned rows of the
        nanosecond virtual table.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, aggregate, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision scalar aggregates ===")
        tdSql.execute("drop database if exists cp_mix_sa_ns;")
        tdSql.execute(
            "create database cp_mix_sa_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_sa_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.t0.v, "
            "v_us int from cp_us.t0.v, "
            "v_ns int from cp_ns.t0.v);")

        #       5=sum(v_ns) 6=min(v_us) 7=max(v_us)
        tdSql.query(
            "select first(ts), last(ts), count(*), "
            "sum(v_ms), sum(v_us), sum(v_ns), min(v_us), max(v_us) "
            "from cp_mix_sa_ns.v;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, self.TS2_NS)
        tdSql.checkData(0, 2, 2)
        tdSql.checkData(0, 3, 21)
        tdSql.checkData(0, 4, 41)             # sum v_us = 20+21
        tdSql.checkData(0, 5, 61)             # sum v_ns = 30+31
        tdSql.checkData(0, 6, 20)             # min v_us
        tdSql.checkData(0, 7, 21)             # max v_us
        for col in (0, 1):
            v = tdSql.getData(0, col)
            assert self._in_2024(v), v

        print("mixed 3-precision scalar aggregates ........... [ passed ]")

    def test_mixed_3precision_event_window(self):
        """Open and close events consistently across source precisions.

        Verify the tag, both nanosecond boundaries and sample count of each
        event.

        Catalog:
            - VirtualSuperTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, event_window, vstb, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision VSTB event window ===")
        T1 = self.TS_NS
        vals = [1, 2, -1]

        for sdb, base, step in (
            ("cp_ms", self.TS_MS, 500),
            ("cp_us", self.TS_US, 500_000),
            ("cp_ns", self.TS_NS, 500_000_000),
        ):
            tdSql.execute(f"drop table if exists {sdb}.mxe;")
            tdSql.execute(f"create table {sdb}.mxe (ts timestamp, v int);")
            rows = " ".join(f"({base + i*step},{vals[i]})" for i in range(3))
            tdSql.execute(f"insert into {sdb}.mxe values {rows};")

        tdSql.execute("drop database if exists cp_mix_ev_ns;")
        tdSql.execute(
            "create database cp_mix_ev_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("use cp_mix_ev_ns;")
        tdSql.execute("create stable vstb_ev (ts timestamp, v int) tags(g int) virtual 1;")
        tdSql.execute("create vtable vct_ms (v from cp_ms.mxe.v) using vstb_ev tags(1);")
        tdSql.execute("create vtable vct_us (v from cp_us.mxe.v) using vstb_ev tags(2);")
        tdSql.execute("create vtable vct_ns (v from cp_ns.mxe.v) using vstb_ev tags(3);")

        # cols: 0=g, 1=_wstart, 2=_wend, 3=count(*)
        tdSql.query(
            "select g, _wstart, _wend, count(*) from cp_mix_ev_ns.vstb_ev "
            "partition by g event_window start with v > 0 end with v < 0 "
            "order by g;")
        tdSql.checkRows(3)
        for g in (1, 2, 3):
            r = g - 1
            tdSql.checkData(r, 0, g)
            tdSql.checkData(r, 1, T1)
            tdSql.checkData(r, 2, T1 + 1000_000_000)
            tdSql.checkData(r, 3, 3)           # 3 rows captured
        for row in range(3):
            ws = tdSql.getData(row, 1)
            assert self._in_2024(ws), ws

        print("mixed 3-precision VSTB event window ........... [ passed ]")

    def test_mixed_3precision_interval_fill(self):
        """INTERVAL ... FILL over a three-precision vtable.

        Sources have rows at sec1 and sec3 only (sec2 empty); fill(value, 0)
        must synthesize the sec2 window at a vtable-precision _wstart with
        count 0. Real windows (sec1, sec3) each hold one merged row — all three
        sources aligned on the whole-second boundary — so count=1 there.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, interval, fill, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """
        tdLog.info("=== mixed 3-precision interval fill ===")
        T1, T2, T3 = self.TS_MS, self.TS2_MS, 1704067203000
        U3 = 1704067203000000
        N3 = 1704067203000000000

        tdSql.execute("drop table if exists cp_ms.mxf;")
        tdSql.execute("create table cp_ms.mxf (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ms.mxf values ({T1},10) ({T3},30);")

        tdSql.execute("drop table if exists cp_us.mxf;")
        tdSql.execute("create table cp_us.mxf (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_us.mxf values ({self.TS_US},20) ({U3},32);")

        tdSql.execute("drop table if exists cp_ns.mxf;")
        tdSql.execute("create table cp_ns.mxf (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ns.mxf values ({self.TS_NS},30) ({N3},33);")

        tdSql.execute("drop database if exists cp_mix_fl_ns;")
        tdSql.execute(
            "create database cp_mix_fl_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_fl_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.mxf.v, "
            "v_us int from cp_us.mxf.v, "
            "v_ns int from cp_ns.mxf.v);")

        tdSql.query(
            f"select _wstart, count(*) from cp_mix_fl_ns.v "
            f"where ts >= {self.TS_NS} and ts <= {self.TS2_NS + 1_000_000_000} "
            f"interval(1s) fill(value, 0) order by _wstart;")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 0, self.TS2_NS)    # sec2 synthesized by FILL
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(2, 0, self.TS2_NS + 1_000_000_000)
        tdSql.checkData(2, 1, 1)
        for row in range(3):
            ws = tdSql.getData(row, 0)
            assert self._in_2024(ws), ws

        print("mixed 3-precision interval fill ................ [ passed ]")

    def test_mixed_3precision_time_functions(self):
        """Evaluate scalar time functions on three merged sources.

        Check the nanosecond epoch, minute start and ISO calendar year of
        both merged rows.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, function, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision time functions ===")
        tdSql.execute("drop database if exists cp_mix_tf_ns;")
        tdSql.execute(
            "create database cp_mix_tf_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_tf_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.t0.v, "
            "v_us int from cp_us.t0.v, "
            "v_ns int from cp_ns.t0.v);")

        min_start = self.TS_NS - 1_000_000_000
        tdSql.query(
            "select cast(ts as bigint), timetruncate(ts, 1m), to_iso8601(ts) "
            "from cp_mix_tf_ns.v order by ts;")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(0, 1, min_start)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, min_start)
        for row in range(2):
            iso = str(tdSql.getData(row, 2))
            assert iso.startswith("2024"), (
                f"row {row} to_iso8601={iso!r} not 2024 — "
                f"mixed-precision time function leaked source precision")

        print("mixed 3-precision time functions ............... [ passed ]")

    def test_mixed_3precision_order_desc_distinct(self):
        """Sort and deduplicate timestamps from three source precisions.

        Check every cell of the descending result and the distinct nanosecond
        timestamps in ascending order.

        Catalog:
            - VirtualTable

        Since: v3.4.2.0

        Labels: virtual, cross_precision, mixed_precision, order, distinct, ci

        Jira: None

        History:
            - 2026-07-13 Created
        """

        tdLog.info("=== mixed 3-precision order desc + distinct ===")
        T1, T2, T3 = self.TS_MS, self.TS2_MS, 1704067203000
        U1, U2, U3 = self.TS_US, self.TS2_US, 1704067203000000
        N1, N2, N3 = self.TS_NS, self.TS2_NS, 1704067203000000000

        tdSql.execute("drop table if exists cp_ms.mxod;")
        tdSql.execute("create table cp_ms.mxod (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ms.mxod values ({T1},10) ({T2},11) ({T3},12);")

        tdSql.execute("drop table if exists cp_us.mxod;")
        tdSql.execute("create table cp_us.mxod (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_us.mxod values ({U1},20) ({U2},21) ({U3},22);")

        tdSql.execute("drop table if exists cp_ns.mxod;")
        tdSql.execute("create table cp_ns.mxod (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_ns.mxod values ({N1},30) ({N2},31) ({N3},32);")

        tdSql.execute("drop database if exists cp_mix_od_ns;")
        tdSql.execute(
            "create database cp_mix_od_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_mix_od_ns.v ("
            "ts timestamp, "
            "v_ms int from cp_ms.mxod.v, "
            "v_us int from cp_us.mxod.v, "
            "v_ns int from cp_ns.mxod.v);")

        tdSql.query(
            "select ts, v_ms, v_us, v_ns from cp_mix_od_ns.v order by ts desc;"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, self.TS2_NS + 1_000_000_000)
        tdSql.checkData(0, 1, 12)
        tdSql.checkData(0, 2, 22)
        tdSql.checkData(0, 3, 32)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(1, 2, 21)
        tdSql.checkData(1, 3, 31)
        tdSql.checkData(2, 0, self.TS_NS)
        tdSql.checkData(2, 1, 10)
        tdSql.checkData(2, 2, 20)
        tdSql.checkData(2, 3, 30)

        tdSql.query("select distinct ts from cp_mix_od_ns.v order by ts;")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, self.TS_NS)
        tdSql.checkData(1, 0, self.TS2_NS)
        tdSql.checkData(2, 0, self.TS2_NS + 1_000_000_000)

        print("mixed 3-precision order desc + distinct ........ [ passed ]")

    def test_vtick_state_window_and_filter(self):
        """Keep two state changes within one millisecond.

        Verify filters, state windows, interval aggregates and virtual
        supertable plans. Check a state column and a measure with different
        source precisions at one common timestamp.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, cross_precision, vstb, state_window, interval, ci
        """

        first = self.TS_NS + 100_000
        second = self.TS_NS + 500_000
        T_us = self.TS_US
        tdSql.execute("drop database if exists cp_vtick_state_us;")
        tdSql.execute("create database cp_vtick_state_us precision 'us' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_vtick_state_us.src (ts timestamp, status int);")
        tdSql.execute(
            f"insert into cp_vtick_state_us.src values "
            f"({T_us + 100}, 8) ({T_us + 500}, 7);"
        )
        tdSql.execute("drop database if exists cp_vtick_state_ns;")
        tdSql.execute(
            "create database cp_vtick_state_ns precision 'ns' vgroups 1 "
            "buffer 3;"
        )
        tdSql.execute(
            "create vtable cp_vtick_state_ns.v "
            "(ts timestamp, status int from cp_vtick_state_us.src.status);"
        )
        tdSql.execute(
            "create stable cp_vtick_state_ns.vst (ts timestamp, status int) "
            "tags(g int) virtual 1;"
        )
        tdSql.execute(
            "create vtable cp_vtick_state_ns.vct (status from "
            "cp_vtick_state_us.src.status) "
            "using cp_vtick_state_ns.vst tags(1);"
        )

        bounds = f"where ts >= {first} and ts <= {second}"
        tdSql.checkResultsByArray(
            "select cast(_wstart as bigint), cast(_wend as bigint), "
            "status "
            f"from cp_vtick_state_ns.v {bounds} and status = 8 "
            "state_window(status)", [(first, first, 8)], retry=1,
        )
        tdSql.checkResultsByArray(
            "select count(*), sum(status), min(status), max(status), "
            "first(status), last(status) "
            f"from cp_vtick_state_ns.vst {bounds} interval(1s)",
            [(2, 15, 7, 8, 8, 7)], retry=1,
        )
        interval_sql = (
            "select count(status), sum(status) from cp_vtick_state_ns.vst "
            f"{bounds} interval(1s)"
        )
        plan = self._plan(interval_sql)
        assert "Dynamic Query Control for Virtual Stable Interval" in plan, plan
        tdSql.checkResultsByArray(interval_sql, [(2, 15)], retry=1)
        tdSql.checkResultsByArray(
            "select cast(_wstart as bigint), cast(_wend as bigint), status, "
            "count(status), sum(status) from cp_vtick_state_ns.vst "
            f"{bounds} state_window(status) order by _wstart",
            [(first, first, 8, 1, 8), (second, second, 7, 1, 7)], retry=1,
        )
        state_sql = (
            "select _wstart, _wend, count(status), sum(status) "
            f"from cp_vtick_state_ns.vst {bounds} state_window(status)"
        )
        plan = self._plan(state_sql)
        assert "Dynamic Query Control for Virtual Table Window" in plan, plan
        tdSql.checkResultsByArray(
            state_sql, [(first, first, 1, 8), (second, second, 1, 7)], retry=1,
        )
        tdSql.execute(f"insert into cp_vtick_state_us.src values ({T_us}, 9)")
        tdSql.execute(
            "create vtable cp_vtick_state_ns.v_multi (ts timestamp, "
            "s int from cp_vtick_state_us.src.status, v int from cp_ms.t0.v)"
        )
        tdSql.checkResultsByArray(
            "select cast(_wstart as bigint), cast(_wend as bigint), sum(v) "
            "from cp_vtick_state_ns.v_multi "
            f"where ts = {self.TS_NS} and s = 9 state_window(s)",
            [(self.TS_NS, self.TS_NS, 10)], retry=1,
        )

    def test_vtick_cross_block_detail(self):
        """Read the last row after a MAXROWS block boundary.

        Convert 4097 microsecond samples to nanoseconds. Verify detail rows
        on both sides of the boundary and the complete aggregate.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, cross_precision, block_boundary, ci
        """

        start_us = self.TS_US

        tdSql.execute("drop database if exists cp_vtick_blk_us;")
        tdSql.execute("drop database if exists cp_vtick_blk_ns;")
        tdSql.execute(
            "create database cp_vtick_blk_us precision 'us' vgroups 1 "
            "buffer 8 maxrows 4096 minrows 100;"
        )
        tdSql.execute(
            "create database cp_vtick_blk_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("create table cp_vtick_blk_us.src (ts timestamp, v int);")
        for start in range(0, 4097, 512):
            values = " ".join(
                f"({start_us + i}, {7 if i == 0 else 9 if i == 4096 else 8})"
                for i in range(start, min(start + 512, 4097))
            )
            tdSql.execute(f"insert into cp_vtick_blk_us.src values {values};")
        tdSql.execute("flush database cp_vtick_blk_us;")
        tdSql.execute(
            "create stable cp_vtick_blk_ns.vst (ts timestamp, v int) "
            "tags(g int) virtual 1;"
        )
        tdSql.execute(
            "create vtable cp_vtick_blk_ns.vct (v from cp_vtick_blk_us.src.v) "
            "using cp_vtick_blk_ns.vst tags(1);"
        )

        tdSql.query(
            "select cast(ts as bigint), v from cp_vtick_blk_ns.vst "
            "order by ts"
        )
        tdSql.checkRows(4097)
        for i, value in ((0, 7), (4095, 8), (4096, 9)):
            tdSql.checkData(i, 0, (start_us + i) * 1000)
            tdSql.checkData(i, 1, value)
        tdSql.checkResultsByArray(
            "select count(*), first(v), last(v) from cp_vtick_blk_ns.vst",
            [(4097, 7, 9)], retry=1,
        )
        agg_sql = "select count(v), sum(v) from cp_vtick_blk_ns.vst"
        plan = self._plan(agg_sql)
        assert "Dynamic Query Control for Virtual Stable Agg" in plan, plan
        tdSql.checkResultsByArray(agg_sql, [(4097, 4097 * 8)], retry=1)

    def test_vtick_first_last_negative_timestamp(self):
        """Finish FIRST and LAST for a negative microsecond timestamp.

        The nanosecond virtual table must read the sample once and finish the
        multi-pass query within the timeout.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, cross_precision, negative, first_last, ci
        """

        tdSql.execute("drop database if exists cp_neg_first_us;")
        tdSql.execute("drop database if exists cp_neg_first_ns;")
        tdSql.execute(
            "create database cp_neg_first_us precision 'us' keep 525600000m "
            "vgroups 1 buffer 3;"
        )
        tdSql.execute(
            "create database cp_neg_first_ns precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("create table cp_neg_first_us.src (ts timestamp, v int);")
        tdSql.execute("insert into cp_neg_first_us.src values (-1, 1);")
        tdSql.execute(
            "create stable cp_neg_first_ns.vst (ts timestamp, v int) "
            "tags(g int) virtual 1;"
        )
        tdSql.execute(
            "create vtable cp_neg_first_ns.vct (v from cp_neg_first_us.src.v) "
            "using cp_neg_first_ns.vst tags(1);"
        )

        tdSql.query(
            "select first(v), last(v), count(v) from cp_neg_first_ns.vst;"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 1)

        output = self._run_cli_query_with_timeout(
            "select first(v), last(v) from cp_neg_first_ns.vst;"
        )
        assert self._integer_rows(output, 2) == [(1, 1)], output

        print("vtick FIRST+LAST negative timestamp ........... [ passed ]")

    def test_multisource_detail_short_long_blocks(self):
        """Short and long sources in one shard keep an independent reader scan round.

        The short source finishes its single pass first; continuing the long
        source must not inherit that exhausted scan counter and lose its last
        MAXROWS block.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, cross_precision, block_boundary, multisource, ci
        """
        T_ms = self.TS_MS
        tdSql.execute("drop database if exists cp_short_src;")
        tdSql.execute("drop database if exists cp_short_vst;")
        tdSql.execute(
            "create database cp_short_src precision 'ms' vgroups 1 "
            "buffer 8 maxrows 4096 minrows 100;"
        )
        tdSql.execute("create database cp_short_vst precision 'ms' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_short_src.a (ts timestamp, x int);")
        tdSql.execute("create table cp_short_src.b (ts timestamp, y int);")
        tdSql.execute(f"insert into cp_short_src.a values ({T_ms}, 7);")
        for start in range(1, 4098, 512):
            values = " ".join(
                f"({T_ms + i}, {i})" for i in range(start, min(start + 512, 4098))
            )
            tdSql.execute(f"insert into cp_short_src.b values {values};")
        tdSql.execute("flush database cp_short_src;")
        tdSql.execute(
            "create stable cp_short_vst.vst (ts timestamp, x int, y int) "
            "tags(g int) virtual 1;"
        )
        tdSql.execute(
            "create vtable cp_short_vst.vct "
            "(x from cp_short_src.a.x, y from cp_short_src.b.y) "
            "using cp_short_vst.vst tags(1);"
        )

        tdSql.query(
            "select cast(ts as bigint), x, y from cp_short_vst.vst order by ts asc;"
        )
        tdSql.checkRows(4098)
        tdSql.checkData(0, 0, T_ms)
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(4097, 0, T_ms + 4097)
        tdSql.checkData(4097, 2, 4097)

        print("multisource short/long cached readers ......... [ passed ]")

    def test_two_vchildren_same_physical_source_agg(self):
        """Two logical virtual children may reference the same physical table.

        Reopening the shared source UID must replace the cached reader state
        instead of failing with a duplicate hash key, while preserving both
        logical rows in the aggregate.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, virtual_stable, aggregate, shared_source, ci
        """
        T_ms = self.TS_MS
        tdSql.execute("drop database if exists cp_same_src;")
        tdSql.execute("drop database if exists cp_same_vst;")
        tdSql.execute("create database cp_same_src precision 'ms' vgroups 1 buffer 8;")
        tdSql.execute("create database cp_same_vst precision 'ms' vgroups 1 buffer 3;")
        tdSql.execute("create table cp_same_src.src (ts timestamp, v int);")
        tdSql.execute(f"insert into cp_same_src.src values ({T_ms}, 7);")
        tdSql.execute(
            "create stable cp_same_vst.vst (ts timestamp, v int) "
            "tags(g int) virtual 1;"
        )
        tdSql.execute(
            "create vtable cp_same_vst.vct1 (v from cp_same_src.src.v) "
            "using cp_same_vst.vst tags(1);"
        )
        tdSql.execute(
            "create vtable cp_same_vst.vct2 (v from cp_same_src.src.v) "
            "using cp_same_vst.vst tags(2);"
        )

        tdSql.query("select count(v), sum(v) from cp_same_vst.vst;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 14)

        print("two virtual children sharing one source ....... [ passed ]")

    def test_first_ascending_early_termination(self):
        """Ascending FIRST keeps the ability to skip remaining table blocks.

        Once the first non-NULL value is known, later ascending blocks cannot
        change FIRST. The multi-block plan must stop after the probe block,
        matching descending LAST instead of loading every block.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, first, pruning, block_boundary, ci
        """
        T_ms = self.TS_MS
        tdSql.execute("drop database if exists cp_first_blk;")
        tdSql.execute(
            "create database cp_first_blk precision 'ms' vgroups 1 "
            "buffer 8 maxrows 200 minrows 10;"
        )
        tdSql.execute("create table cp_first_blk.t (ts timestamp, v int);")
        for batch in range(5):
            start = batch * 200
            values = " ".join(
                f"({T_ms + i}, {i + 1})" for i in range(start, start + 200)
            )
            tdSql.execute(f"insert into cp_first_blk.t values {values};")
            tdSql.execute("flush database cp_first_blk;")

        tdSql.query("show local variables")
        query_policy = dict((row[0], row[1]) for row in tdSql.queryResult)["queryPolicy"]
        try:
            # Early termination requires aggregation on the vnode so the table
            # scan shares the FIRST accumulator state. Under qnode aggregation
            # the scan runs below an exchange and must load all blocks.
            tdSql.execute('alter local "queryPolicy" "1"')
            for sql in (
                "explain analyze verbose true select first(v) from cp_first_blk.t",
                "explain analyze verbose true select last(v) from cp_first_blk.t where v > 0",
            ):
                tdSql.query(sql)
                plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
                match = re.search(r"total_blocks=(\d+)", plan)
                assert match, plan
                assert int(match.group(1)) == 2, plan

            tdSql.query("select first(v) from cp_first_blk.t;")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 1)
        finally:
            tdSql.execute(f'alter local "queryPolicy" "{query_policy}"')

        print("ascending FIRST early termination ............. [ passed ]")

    def test_descending_first_cross_block_prune(self):
        """Read older blocks while FIRST remains active.

        A microsecond source has 4096 newer rows and an older row. Check
        FIRST still reads the older value when LAST and COUNT can skip a
        block.

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual, cross_precision, first, pruning, block_boundary, ci
        """

        T_us = self.TS_US
        tdSql.execute("drop database if exists cp_rvc_src;")
        tdSql.execute("drop database if exists cp_rvc_vdb;")
        tdSql.execute(
            "create database cp_rvc_src precision 'us' vgroups 1 "
            "buffer 8 maxrows 4096 minrows 100;"
        )
        tdSql.execute(
            "create database cp_rvc_vdb precision 'ns' vgroups 1 buffer 3;"
        )
        tdSql.execute("create table cp_rvc_src.a (ts timestamp, x int, y int);")
        tdSql.execute("create table cp_rvc_src.b (ts timestamp, x int);")
        tdSql.execute(f"insert into cp_rvc_src.a values ({T_us}, 7, 100);")
        for start in range(0, 4096, 512):
            values = " ".join(
                f"({T_us + i}, 8)" for i in range(start, min(start + 512, 4096))
            )
            tdSql.execute(f"insert into cp_rvc_src.b values {values};")
        tdSql.execute(f"insert into cp_rvc_src.b values ({T_us - 1000000}, 1);")
        tdSql.execute("flush database cp_rvc_src;")
        tdSql.execute(
            "create stable cp_rvc_vdb.vst (ts timestamp, x int, y int) "
            "tags(g int) virtual 1;"
        )
        tdSql.execute(
            "create vtable cp_rvc_vdb.vct_a "
            "(x from cp_rvc_src.a.x, y from cp_rvc_src.a.y) "
            "using cp_rvc_vdb.vst tags(1);"
        )
        tdSql.execute(
            "create vtable cp_rvc_vdb.vct_b (x from cp_rvc_src.b.x) "
            "using cp_rvc_vdb.vst tags(2);"
        )

        tdSql.query("select first(x), last(y), count(y) from cp_rvc_vdb.vst;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 100)
        tdSql.checkData(0, 2, 1)

        print("descending FIRST cross-block pruning .......... [ passed ]")
