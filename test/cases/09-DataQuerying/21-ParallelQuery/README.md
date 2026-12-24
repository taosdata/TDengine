# 21-ParallelQuery

Query-execution parallelism integration tests (planner sharding + qworker
preprocess + executor parallel operators).

## Layout

| File | Scope |
|---|---|
| `parallel_query_common.py` | data sets, statement matrix builders, result/plan comparison, matrix runners |
| `query_features.py` | the single data-driven SELECT matrix shared by hint/auto/EXPLAIN |
| `hint_combinations.py` | per-statement-type dimension/parameter combination matrix |
| `test_pq_01_config.py` | one config matrix case |
| `test_pq_02_hint_native.py` | one hint case: shared statement matrix + dimension/parameter combinations |
| `test_pq_03_hint_virtual.py` | one hint case over virtual tables (statement + combination matrices) |
| `test_pq_04_hint_external.py` | one hint case over the external table (statement + combination matrices) |
| `test_pq_05_auto_native.py` | one auto matrix case + one auto-proof case |
| `test_pq_06_auto_virtual.py` | one auto matrix case over virtual tables |
| `test_pq_07_auto_external.py` | one auto matrix case over the external table |
| `test_pq_08..10_explain_*.py` | one **hinted** EXPLAIN matrix case per file |
| `test_pq_11_unsupported.py` | one unsupported/degraded matrix case |
| `test_pq_12_performance.py` | perf harness, skipped unless `PQ_PERF=1` |
| `test_pq_13..15_explain_auto_*.py` | one **auto-parallel** EXPLAIN matrix case per file |
| `test_pq_16_influx_tag.py` | InfluxDB external tag-value input shards (aggregate/group/scan + serial sort) |
| `test_pq_18_parallel_join_features.py` | exact-oracle correctness for time-partitioned joins, ASOF carry, WINDOW expansion, filtered ASOF/self-match count rewrites, FULL theta expansion, theta identity projection, stable join, dense aggregate, nested queries and repeated parallel fetch |
| `test_pq_19_manual_hint_matrix.py` | exhaustive manual PARA_CONTROL parameter/function matrix with exact result checks |
| `parallel_feature_common.py` | deterministic feature data sets and Python oracles shared by tests 18/19 |
| `perf/` | TS performance suite: `ts_cases.py` (82 cases + baselines), `run_perf.py` (A/H/S runner), `fqbench.c`/`fqwrite.c` test clients, `prepare_data.py` + `data/` (data prep/verify), `cfg_*` configs |
| `ans/` | required query-result goldens, one grouped file per matrix |
| `ans/plans/` | required normalized EXPLAIN goldens, one grouped file per matrix |

## Write-order mode

`PQ_WRITE_ORDER=shuffle` writes the shared data sets in a shuffled timestamp
order (fixed seed, same rows).  Every query/result test file runs once in the
default ordered mode and once with this variable set; both runs must produce
the same rows.  The explain-only files (`test_pq_08/09/10/13/14/15`) run once in
the ordered mode: their plans do not depend on the write order.  The FILE_SET hint
database in `test_pq_17` is always written in order because a physical-file
split relies on the user's non-overlap guarantee.

## Data

Created by `parallel_query_common.setup_*()` and shared by all files:

* `pq_native`: normal table `n1`, supertable `st` with 8 child tables (4 vgroups).
  Set `PQ_WRITE_ORDER=shuffle` to insert the same rows out of timestamp order;
  results and DURATION/TIME plans must be identical to the ordered mode. The
  `test_pq_17` FILE_SET database stays ordered because its physical-file hint relies
  on the user's non-overlap guarantee.
* `pq_vsrc` + `pq_vdb`: 4 source child tables and a virtual stable with 4 vtable children; the matrix queries both the individual vtable `vd0` and the virtual stable `vst`.
* external table `pq_ext_src.pq_ext.pq_ext_t` plus `pq_ext_t2` (MySQL, requires FQ).
* `pq_influx_tag` (InfluxDB, `test_pq_16` only): measurement `cpu` with tags
  `host` (8 values plus one host-less series that reads as `''`) and `region`,
  field `usage`, 4 hourly points; measurement `cpu_big` with 4200 hosts forces
  the value-set overflow → hash fallback.

`BASE_TS = 1735689600000`; the fixed query range spans 1000 one-hour windows.
Data occupies 64 of them, spread every 15 hours, so the other 936 hours are
empty. That gives the physical FILE_SET hint real multi-file capacity, keeps at
least 100 windows per shard at N=8 for `INTERVAL(1h)`, and makes FILL/INTERP
and sparse time-range shards meaningful. The database uses `DURATION 1h` and is
flushed after setup so the file-set reader sees the files.

DURATION on an ordinary table is sized by that table's blocks: the shared
normal/child tables hold one block per file set (64 blocks in total), below the
100-block target, so non-super DURATION hints stay on the single-task path
here, while auto selection falls back to BLOCK (64 blocks -> 4 shards) for a
non-interval aggregate.  `test_pq_17` owns the positive block-count scenarios
(20/40 one-hour windows with 2000 rows each), the automatic BLOCK fallback and
the supertable duration even-split; the supertable in this shared data set
still splits its 64 duration windows evenly because supertables do not read
block counts.

Rows are deterministic and contain NULLs (`c1/c2/c3/val/st/g`), empty and
mixed-case strings, state runs and event flags for SESSION/STATE/EVENT/
COUNT_WINDOW, and enough value spread for every aggregate/selection function.
Virtual source children add a 0..3 ms child offset so their timestamps are
unique; without it, STATE/EVENT/COUNT_WINDOW over equal timestamps has no
defined row order and even the serial baseline is not reproducible.

External tables expose remote timestamps with microsecond precision, so their
SQL literals are scaled by 1000. MySQL `DATETIME` is timezone-naive, so the
stored text is rendered from the same local timezone the client/server use;
timestamp literals in INTERP `RANGE` are likewise generated from epoch values
instead of being hard-coded as UTC text.

InfluxDB tag columns are exposed through `SExtColumnDef.isTag` and take part in
grouping/`TBNAME` pushdown as the tag object. A TAG hint on an InfluxDB external
table keeps the local aggregate/scan stage and preprocess picks a shard method
through a fallback chain (the plan message carries the table definition but not
its schema, so the server fetches the schema once):

* value-set (default `range`/`metadata`): enumerate the tag domain through the
  connector and render a disjoint `<tag> IN (...)` predicate per executor;
* hash (`method=hash`, or whenever the domain cannot be represented completely:
  NULL, embedded NUL, oversized values, more than 4096 values, or an
  enumeration failure): split the remote `SUBSTRING(MD5(CAST(<tag> AS CHAR)),1,2)`
  space into 256 buckets and give each executor one interval; NULL tags are
  anchored in shard 0 with `OR <tag> IS NULL`;
* only a genuinely empty domain (capacity < 2) stays serial.

Partial aggregates merge by group key and scans concatenate. SORT/INTERVAL/
WINDOW consumers cannot merge tag shards (they are not time-ordered) and stay
serial. `test_pq_16_influx_tag.py` covers value-set aggregate/group/scan, an
explicit hash hint, a 4200-host overflow that forces the hash fallback, an
empty tag value, and the serial sort case against a real InfluxDB. The MySQL
external matrix keeps TAG negative because MySQL has no tag columns.

## Statement matrix

`query_features.py` defines one comprehensive statement registry: projection
and expression variants, every filter form, aggregate/selection functions,
GROUP BY/HAVING combinations, ORDER BY/LIMIT/OFFSET/SLIMIT, scalar/IN/EXISTS/
ANY-ALL subqueries, derived tables, set operations, all join kinds, all OVER
window frames, INTERVAL/SLIDING/OFFSET/FILL, SESSION/STATE/EVENT/COUNT windows,
partitioned windows, INTERP, pseudo columns/tags, and multi-level nested
queries (nested IN/EXISTS/scalar/derived, nested joins, nested unions,
HAVING-scalar, 4-level derived aggregation). The same list drives hint, auto
and EXPLAIN modes; a query is added by adding one data entry, never by adding a
pytest function.

General statements bind to every table kind with the same schema: local normal,
local child, supertable, virtual normal, virtual supertable and external. A
few syntax/semantic special cases carry narrower `kinds` (TAGS/TBNAME, windows
partitioned by tbname/tag, ORDER-sensitive selection functions, and external
ASOF/CROSS/JOIN+INTERVAL/nested-IN/partition+HAVING/UNION/OVER/EXTERNAL_WINDOW
limitations). Those are the only table-specific cases.

`hint_combinations.py` covers every statement *type* rather than every
statement: for aggregate, group, tag-group, sort, sort+limit, interval,
partitioned interval, scan, block range, join, join+aggregate, session, count,
state, event and distinct it sweeps all 17 input-dimension spellings, then adds
13 control-parameter profiles (N=1/64, output none/keep/static_route/group_hash,
fetch single/concurrent/ordered, range/hash/metadata, disabled, force,
allow_adjust, forceDownstream). Results and plans are checked through the same
goldens. Applicable dimensions are asserted from the live plan's
`Executor Inputs` summary (a supertable's multi-vgroup exchange is not counted
as hint effectiveness); every non-applicable dimension is a negative case.
Expectations come from the table-type x dimension capability matrix in the
design, not from observed plans. BLOCK_RANGE and its STORAGE/DATA_SOURCE
spellings partition whole data blocks by a hash of the table uid and block
start key; every shard enumerates the same blocks and drops blocks outside its
hash interval. They are row-wise dimensions for scan, aggregate, grouped/tag
aggregate, global DISTINCT and partitioned-window producers; SORT/INTERVAL/JOIN
and unpartitioned windows reject them. Automatic selection tries BLOCK after
DURATION has too little work (16 blocks per shard, at most one shard for <=16
blocks); FILE_SET remains an explicit hint. SORT+LIMIT distributes over finite
top-N per-shard sorts, and a global DISTINCT aggregate is rewritten to a
distinct-key grouped inner aggregate so it distributes over row-wise shards.
A plain-column group-by uses shuffle-first: the producer sharder routes
raw rows by the group-key slots and every consumer aggregate owns a disjoint
group set; expression keys use the two-phase plan, whose partial aggregate
materialises the key and whose sharder routes by the stable group id, so the
final aggregate also runs per key shard. There is no column-grouping shard
cap. A single normal/child table keeps TABLE capacity 1. The MySQL external table owns only TIME (its
remote predicate gives a frozen timestamp window), so TIME is the only
positive input dimension in the external sweep and FILE_SET/TAG/TABLE hints are
negative cases. InfluxDB additionally owns TAG, covered by
`test_pq_16_influx_tag.py`; MySQL has no tag columns, so TAG stays negative
here. Native/virtual/external add 3738/2044/360 combination cases.

## Correctness contract

One pytest case owns the whole data set and the whole statement matrix. Inside
the matrix runner, for every statement:

1. run the baseline SQL with hints/auto disabled;
2. run the same SQL with the manual hint or auto mode;
3. write both results under `tmp/results/` (unordered cases are sorted),
   require equal values for every row and every column, and store only the
   parallel result in the grouped `ans/` section;
4. Hinted EXPLAIN files (`test_pq_08..10`) perform the same serial-vs-hinted
   result comparison before parsing `EXPLAIN ANALYZE VERBOSE TRUE` and require
   concrete parallel evidence: a `Parallel:` row with `executors>1` and a real
   `inputDim=` (table/group/time/duration/file_set/block_range), or (when no such
   row exists) an exchange with consumer fan-out >1, a sharder marker, or
   `partitions>1`. Serial cases must not contain those markers. Auto EXPLAIN
   files (`test_pq_13..15`) use the same statements with
   `queryParaAutoEnable=1`, compare auto results with the auto=0 baseline, and
   record the auto plans in `ans/plans/AUTO-*`. The parity proof in
   `test_pq_05` writes its own `AUTO-PROOF` group: each pytest file truncates a
   group file on its first update, so the proof and the `AUTO-N` plan matrix
   must not share one file. For every statement they also
   classify the ANALYZE `inputDim=` of rows with `executors>1`: a real auto
   shard is `table/group/time/duration/file_set/block_range`; rows whose only
   dimension is `exchange` are consumers and are not counted as an
   auto-selected dimension. External auto plans are checked
   against an explicit per-statement expectation: a bounded timestamp window
   plus a distributable stage (including finite SORT+LIMIT and rewritten global
   DISTINCT aggregates) must produce `time` shards, while unsupported aggregate
   functions, JOIN and SESSION/STATE/EVENT/COUNT/INTERP windows stay serial.
   Auto plans are given operator ordinals so their executor counts are visible
   too. The hint combination runner uses the same input summary to prove that
   the requested dimension took effect.

### Golden files (`ans/`)

Every result and plan is compared against a checked-in golden; a missing
golden is a failure, not an automatic pass.

* `ans/<group>.txt` — one file per matrix group (`CFG`, `HIN-N`, `HIN-V`,
  `HIN-E`, `AUTO-N`, `AUTO-V`, `AUTO-E`, `AUTO-PROOF`, `INFLUX-TAG`, `EXP-N`,
  `EXP-V`, `EXP-E`, `NEG`).
  Each section starts with `===== <label> =====` and `-- SQL: <complete
  statement>` followed by every result row/column. Only the parallel-mode
  result (hinted, auto, or the known parallel experiment) is recorded.
* `ans/plans/<group>.txt` — the same section layout with the normalized
  `EXPLAIN ANALYZE VERBOSE TRUE` tree. Runtime costs/times, row counts,
  filter efficiency, fetch/network/I/O statistics are masked; the operator
  tree, shard modes, time windows and the `Parallel: maxExecutors=N
  [executors=N inputDim=<dim>] ...` contract rows are retained. The live plan
  is still separately checked for parallel/serial evidence, so masking cannot
  hide a missing parallel rewrite.

Regenerate after an intentional result/plan change, after inspecting the diff:

```bash
# native / virtual / MySQL external files
PQ_UPDATE_ANS=1 PQ_EXT_ENABLED=1 FQ_REQUIRED_SERVICES=mysql \
  pytest .../21-ParallelQuery --ignore=.../test_pq_12_performance.py \
  --ignore=.../test_pq_16_influx_tag.py
# InfluxDB tag file
PQ_UPDATE_ANS=1 FQ_REQUIRED_SERVICES=influx \
  pytest .../21-ParallelQuery/test_pq_16_influx_tag.py
```

External-table files are collected in CI with `PQ_EXT_ENABLED=1` and
`FQ_REQUIRED_SERVICES=mysql`; the InfluxDB tag file uses
`FQ_REQUIRED_SERVICES=influx`. They require a build with external-source support
and fail (not skip) when the source is unavailable.

The functional matrix may also run with a non-zero `queryResultMergeBytes`:
grouped HASH_AGG/PARTITION handoff uses the compatibility-checked legacy merge,
which only merges blocks of the same group. `test_pq_01_config.py` pins the
20 MB budget against an 8-group result.

## Performance

`test_pq_12_performance.py` is not part of CI. All TS §8.1–§8.8 performance
cases (82 cases with auto SQL, manual `PARA_CONTROL` hints and TS baseline
values) are stored in `perf/ts_cases.py`; client configs are under
`perf/cfg_auto`, `perf/cfg_manual`, `perf/cfg_serial` and the server config is
`perf/cfg_server/taos.cfg`.

Prepare a fresh server's `fq_sub` / `fq_super2` data sets (schema, writer and
verification queries are committed alongside):

```bash
# server running with perf/cfg_server and TSDB_CRC_OFF=1 (see cfg_server/taos.cfg)
python3 perf/prepare_data.py --build-dir /path/to/build \
  --config-dir perf/cfg_server --data all --verify
```

Run the automatic and manual performance matrix (the runner builds
`perf/fqbench.c` from source and writes `raw.jsonl`, `summary.csv` and
`summary.json` under `perf/results/<timestamp>/`):

```bash
export TSDB_CRC_OFF=1   # must match the server environment
python3 perf/run_perf.py --build-dir /path/to/build --modes A,H
```

The summary compares each case's median with the TS auto/manual baseline,
checks rows/checksum parity across runs and modes, and marks cases slower than
baseline beyond `--warn-pct` (default 10%). Use `--cases P1_sub,J1-1` for a
subset, `--runs N` to override the TS protocol, and `--resume` to continue an
interrupted output directory.

The pytest wrapper runs a short smoke case and (with `PQ_PERF_FULL=1`) the full
committed matrix:

```bash
PQ_PERF=1 PQ_BUILD_DIR=/path/to/build \
  pytest -s -v cases/09-DataQuerying/21-ParallelQuery/test_pq_12_performance.py
```
