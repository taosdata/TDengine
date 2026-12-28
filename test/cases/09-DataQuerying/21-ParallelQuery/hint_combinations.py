"""Data-driven dimension/parameter matrix for the hint test files.

The statement matrix proves that a shared SQL corpus runs correctly.  This
module answers the other question: for every statement *type* (aggregate,
group, sort, interval, join, window, ...), which input dimensions and control
parameters are supposed to take effect, and which are deliberately refused.

Each entry becomes one `PQCase`; results and normalized plans are checked via
the same `ans/` and `ans/plans/` files as the statement matrix.  The only
non-golden check is the generic ``Executor Inputs`` assertion driven by the
data fields, so a supertable query that is already multi-vgroup parallel
cannot be mistaken for a hint that actually took effect.
"""

from parallel_query_common import PQCase, _qf_sql, make_hint, write_order_shuffled

# Canonical input-dimension vocabulary accepted by the PARA_CONTROL parser.
DIMS = [
    "table", "group", "tag", "tag_value", "tag_index", "uid", "tbname",
    "time", "file_set", "duration", "key_hash", "key_range", "block_range",
    "storage", "data_source", "column", "partition_output",
]

DIM_INPUT = {
    "table": "table",
    "uid": "table",
    "tbname": "table",
    "key_hash": "table",
    "column": "table",
    "group": "group",
    "tag": "group",
    "tag_value": "group",
    "tag_index": "group",
    "key_range": "group",
    "partition_output": "group",
    "time": "time",
    # FILE_SET splits at physical file ranges; DURATION splits at database
    # duration windows.  EXPLAIN reports the same dimension name as the hint.
    "file_set": "file_set",
    "duration": "duration",
    # BLOCK_RANGE and its STORAGE/DATA_SOURCE spellings share the block-hash
    # execution path and report block_range at runtime.
    "block_range": "block_range",
    "storage": "block_range",
    "data_source": "block_range",
}

# Representative statement types.  Every type has a complete dimension sweep;
# supertable-only forms are added when the table map is a supertable.
TYPES = (
    "QF-AGG", "QF-GRP-COL", "QF-GRP-TAG", "QF-SORT", "QF-SORT-LIMIT",
    "QF-INTERVAL", "QF-PART-INTERVAL", "QF-SCAN", "QF-BLOCK", "QF-JOIN",
    "QF-JOIN-AGG", "QF-SESSION", "QF-COUNT", "QF-STATE", "QF-EVENT",
    "QF-DISTINCT",
)
SUPER_ONLY = {"QF-GRP-TAG", "QF-PART-INTERVAL"}
JOIN_TYPES = {"QF-JOIN", "QF-JOIN-AGG"}

# Parameter profiles applied to one representative dimension of every type.
# ``effective=None`` means the plan/result is still golden-checked but the
# output/fetch/method shape is not required to change the input dimension.
PROFILES = (
    ("n1", {"n": 1}, False, False),
    ("n64", {"n": 64}, True, False),
    ("keep", {"output": "keep"}, None, False),
    ("static_route", {"output": "static_route"}, None, False),
    ("group_hash", {"output": "group_hash"}, None, False),
    ("fetch_single", {"fetch": "single"}, True, False),
    ("fetch_ordered", {"fetch": "ordered"}, True, False),
    ("method_hash", {"method": "hash"}, None, False),
    ("method_metadata", {"method": "metadata"}, None, False),
    ("disabled", {"enabled": False}, False, False),
    ("force", {"force": True}, True, True),
    ("adjust", {"allow_adjust": True}, True, False),
    ("downstream", {"force_downstream": True}, True, False),
)


def _effective_dims(table_type: str, qf: str):
    """Return the dimensions expected to make the requested input effective.

    The expectations follow the table-type x dimension matrix in
    ``tdengine-query-execution-parallelism-detailed-design.md`` (§17, table 3-1), not the observed plan:
    the MySQL external table used by this matrix owns only the TIME object
    (a frozen timestamp window rendered into the remote SQL).  It has no
    local file set, duration, block, storage-unit or table list, and a
    distinct/window/limit stage is not distributable for any table type.
    InfluxDB external tables additionally own TAG (their tag value domain);
    that provider-specific dimension is covered by ``test_pq_16``.
    """
    if table_type == "virtual_super":
        # A virtual stable is sliced by its virtual child list like a normal
        # supertable: preprocess picks the concurrency and each shard's DQC
        # keeps the children that hash to its shard.  A partitioned window or a
        # window stage over a window that cannot itself be sharded still shards
        # the DQC below it locally (the stage keeps its single mouth).
        if qf in {"QF-AGG", "QF-GRP-COL", "QF-GRP-TAG", "QF-SORT", "QF-SCAN",
                  "QF-BLOCK", "QF-JOIN", "QF-JOIN-AGG", "QF-INTERVAL",
                  "QF-PART-INTERVAL", "QF-SORT-LIMIT", "QF-COUNT", "QF-SESSION",
                  "QF-STATE", "QF-EVENT", "QF-DISTINCT"}:
            return {"table", "uid", "tbname", "key_hash", "column"}
        return set()
    if table_type == "external":
        # MySQL external table: TIME is the only object domain.  TAG is
        # available for InfluxDB external tables and is exercised by
        # test_pq_16 instead of this combination matrix.
        if qf in {"QF-AGG", "QF-GRP-COL", "QF-SORT", "QF-SORT-LIMIT",
                  "QF-INTERVAL", "QF-SCAN", "QF-BLOCK", "QF-DISTINCT"}:
            return {"time"}
        return set()
    # Block-range shards are row-wise: a scan concatenates blocks, a partial
    # aggregate merges by key, and the partitioned-window rewrite re-shards by
    # group.  SORT/INTERVAL/JOIN merges need time order and reject them.
    block_dims = {"block_range", "storage", "data_source"}
    # A GROUP BY plain column now uses shuffle-first: the scan sharder routes
    # raw rows by the group-key slots and each consumer aggregate owns a
    # disjoint group set, so the A28 shard cap does not apply.  Every producer
    # dimension that can split the scan is therefore effective.
    grouping_dims = {"QF-GRP-COL", "QF-BLOCK"}
    # A stage that cannot split still shards its input scan locally: the
    # requested dimension takes effect on the scan below the serial stage.
    #
    # DURATION on one ordinary table is sized by that table's blocks: the shared
    # data set stores only 64 one-block file sets, below the 100-block target,
    # so the block rule keeps every non-super duration hint on the single-task
    # path (test_pq_17 owns the block-count scenarios with enough work).
    if "super" not in table_type:
        if qf in JOIN_TYPES:
            # A hash join's two inputs publish co-partitioned shards: each side's
            # scan is split by its own row/time axis and the join consumers pair
            # shard i from both sides, so a manual TIME/FILE_SET split is served
            # by the scan producers.  (DURATION needs enough blocks and stays on
            # the single-task path with this data set, as for the other types.)
            return {"time", "file_set"}
        if qf in {"QF-AGG", "QF-SCAN"} or qf in grouping_dims:
            return {"time", "file_set"} | block_dims
        if qf == "QF-SORT":
            return {"time", "file_set"}
        if qf == "QF-INTERVAL":
            # Physical file boundaries are not window-aligned; the duration-window
            # candidate has too few blocks here, so TIME remains.
            return {"time"}
        if qf == "QF-SORT-LIMIT":
            # Finite top-N sort producers merge into the final sort; block-hash
            # shards are not time ordered and stay rejected for SORT.
            return {"time", "file_set"}
        if qf == "QF-DISTINCT":
            # The global DISTINCT aggregate is rewritten to a grouped
            # distinct-key inner aggregate, so every row-wise producer shard
            # (time/duration windows and block hashes) distributes it.
            return {"time", "file_set"} | block_dims
        return set()
    if qf == "QF-SCAN":
        # The scan is now a plain projection: a supertable exposes its table
        # list (TABLE and its aliases), the time axes and block hashes.  The
        # physical FILE_SET hint needs one table, so only duration applies here.
        return {"table", "uid", "tbname", "key_hash", "column",
                "time", "duration"} | block_dims
    # Supertable shapes derived from the dimension design:
    # TABLE and its aliases slice the child-table list; a partial aggregate or
    # a key-hash-resharded join merges the slices by key, so they feed every
    # aggregate/join producer stage.
    table_dims = {"table", "uid", "tbname", "key_hash", "column"}
    if qf == "QF-AGG" or qf in grouping_dims:
        # The GROUP spellings fall back to TABLE for a plain-column grouping
        # (the scan has no tag groups to materialise), so they stay negative.
        return {"time", "duration"} | table_dims | block_dims
    if qf in {"QF-SORT", "QF-INTERVAL"}:
        return set(DIMS) - block_dims - {"file_set"}
    if qf == "QF-GRP-TAG":
        return {"group", "tag", "tag_value", "tag_index", "key_range",
                "partition_output", "time", "duration"} | table_dims | block_dims
    if qf == "QF-PART-INTERVAL":
        return set(DIMS) - block_dims - {"file_set"}
    if qf in {"QF-JOIN", "QF-JOIN-AGG"}:
        return {"time", "duration"} | table_dims
    if qf == "QF-DISTINCT":
        # The rewritten distinct-key inner aggregate distributes over row-wise
        # producer shards, including block hashes.
        return {"time", "duration"} | table_dims | block_dims
    if qf in {"QF-SORT-LIMIT", "QF-COUNT", "QF-SESSION", "QF-STATE", "QF-EVENT"}:
        # The stage keeps its single mouth; its input scan is sharded locally.
        return {"time", "duration"} | table_dims
    return set()


def _expected_input(table_type: str, qf: str, dim: str) -> str:
    if "super" in table_type and qf == "QF-PART-INTERVAL":
        # The partition stage forces a group-range producer.  An unavailable
        # dimension still yields those group shards (they come from the window
        # rewrite, not from the hint), so it has no meaningful negative check.
        return "group" if dim in _effective_dims(table_type, qf) else ""
    if "super" in table_type and qf in {"QF-SORT", "QF-INTERVAL"}:
        if dim in {"time", "file_set", "duration"}:
            return DIM_INPUT[dim]
        if dim in {"block_range", "storage", "data_source"}:
            return "block_range"
        # Group/table aliases fall back to the table-range producer.
        return "table"
    return DIM_INPUT[dim]


def _build_case(prefix: str, table_type: str, table: str, qf: str, dim: str,
                profile: str, params: dict, ordered: bool) -> PQCase:
    sql, rules, _, _ = _qf_sql(qf, table)
    rule_text = rules.format(dim=dim)
    requested = params.get("n", 8)
    if requested != 8:
        # The operator rule carries its own max_para and overrides the
        # top-level count; a count sweep must rewrite both.
        rule_text = rule_text.replace("all, 8,", f"all, {requested},")
    hint_sql = make_hint(
        sql, rule_text, dim=dim, join=(qf in JOIN_TYPES), **params,
    )
    effective = dim in _effective_dims(table_type, qf)
    expected = "" if table_type == "virtual_super" else _expected_input(table_type, qf, dim)
    if "super" not in table_type and dim == "duration" and write_order_shuffled():
        # The shared data set's block count is layout-dependent.  The ordered
        # run asserts DURATION stays serial (below the 100-block target); an
        # out-of-order write can add STT blocks and legitimately turn it on,
        # so the shuffle run only checks query results.  The block rule itself
        # is asserted on the controlled data sets in test_pq_17.
        expected = ""
        effective = False
        expect_parallel = "either"
    expect_parallel = "parallel" if effective else ("serial" if table_type == "external" else "either")
    return PQCase(
        cid=f"{prefix}-{table_type}-{qf}-{dim}-{profile}",
        qf=qf,
        table_type=table_type,
        table=table,
        sql=sql,
        hint_sql=hint_sql,
        expect_parallel=expect_parallel,
        ordered=ordered,
        join_hint=(qf in JOIN_TYPES),
        expected_input=expected,
        effective=effective,
        allow_error=params.get("force", False),
    )


def build_combo_cases(table_map: dict, prefix: str):
    cases = []
    for table_type, table in table_map.items():
        for qf in TYPES:
            if qf in SUPER_ONLY and "super" not in table_type:
                continue
            if qf in JOIN_TYPES and table_type == "external":
                continue
            sql, _, _, ordered = _qf_sql(qf, table)
            for dim in DIMS:
                cases.append(_build_case(
                    prefix, table_type, table, qf, dim, "base", {}, ordered,
                ))
            # Other control parameters use the first effective dimension, or
            # the family's default dimension for an all-negative type.
            effective = [d for d in DIMS if d in _effective_dims(table_type, qf)]
            # Every available dimension gets the full parameter sweep.  For a
            # type with no effective dimension the sweep still exists as a
            # complete negative matrix on the default table spelling.
            param_dims = effective if effective else ["table"]
            for probe_dim in param_dims:
                probe_effective = probe_dim in effective
                for profile, params, expected_effective, allow_error in PROFILES:
                    case = _build_case(
                        prefix, table_type, table, qf, probe_dim, profile,
                        params, ordered,
                    )
                    if expected_effective is not None:
                        case = PQCase(
                            **{**case.__dict__,
                               "effective": probe_effective and expected_effective},
                        )
                    if allow_error:
                        case = PQCase(**{**case.__dict__, "allow_error": True})
                    if profile == "force" and qf == "QF-GRP-COL" and "super" in table_type:
                        # A forced hint overrides the A28 group-by shard cap,
                        # so the requested default (table) dimension really
                        # takes effect even though the unforced profiles stay
                        # clamped at one shard.  A single normal/child table
                        # still has TABLE capacity 1, so its hint stays a
                        # no-op.
                        case = PQCase(**{**case.__dict__, "effective": True})
                    if profile == "n1" and qf == "QF-JOIN-AGG":
                        # A one-shard join+aggregate hint is a negative
                        # combination: the planner refuses to build the
                        # inconsistent two-stage descriptor.  Record it as an
                        # expected rejection instead of a silent success.
                        case = PQCase(**{**case.__dict__, "allow_error": True})
                    cases.append(case)
    return cases
