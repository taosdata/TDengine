# costbench — static cost coefficients for the parallel planner

This directory is product code. It produces the planner's static cost table
(`source/libs/planner/src/planCostCoeffs.inc`). The table is compiled in, never
configured at runtime, and only re-generated when the hardware or software
version changes.

## Files

| File | Purpose |
|---|---|
| `costbench.py` | Creates a fixed dataset, runs a fixed query matrix through `EXPLAIN ANALYZE VERBOSE`, parses per-operator rows/blocks/compute time, fits a linear cost per operator, writes measurements and coefficients JSON |
| `gen_coeff_header.py` | Turns a coefficients JSON into the planner include; `--check` verifies the committed include is up to date |
| `coeffs.default.json` | Initial conservative coefficients; used to bootstrap the table before the first real measurement |

## Running

The tool drives a real server: `EXPLAIN ANALYZE` executes the query. Use a test
instance, never a production cluster.

```bash
cd source/taos-community

# 1. Measure. --recreate builds the fixed dataset (8 tables x 600 rows).
python3 tools/costbench/costbench.py \
    --host 127.0.0.1 \
    --config /path/to/cfg \
    --recreate \
    --tables 8 --rows 600 --repeats 3 \
    --measurements /tmp/costbench_measurements.json \
    --coeffs /tmp/costbench_coeffs.json

# 2. Regenerate the planner table.
python3 tools/costbench/gen_coeff_header.py \
    --input /tmp/costbench_coeffs.json \
    --output source/libs/planner/src/planCostCoeffs.inc

# 3. Verify the committed table matches its source JSON (CI can run this).
python3 tools/costbench/gen_coeff_header.py \
    --input tools/costbench/coeffs.default.json \
    --output source/libs/planner/src/planCostCoeffs.inc --check
```

Dataset: stable `cb_st(ts TIMESTAMP, v DOUBLE, k INT) TAGS(t INT)`, child tables
`cb_t0..cb_tN`, rows at 1 s intervals, `v = row index`, `k = row index % 10`.
The matrix covers scan, filter, global aggregate, group aggregate, interval
window and sort+limit. Join and exchange/sharder costs currently fall back to
the defaults until dedicated measurements are added.

## Measurement and fitting

`EXPLAIN ANALYZE VERBOSE true` prints, per operator:

```
Exec cost: compute=... start=... times=... input_wait=... output_wait=...
I/O cost: total_blocks=... check_rows=...
```

`costbench.py` takes the median of repeated runs, maps operator names to logical
node types, and fits `compute_us = a*input_rows + b*second + c` per operator
(`second` is blocks for scan/exchange/merge, groups for aggregate/window, zero
for the rest). When a fit is singular or has too few samples, that operator keeps
its default coefficient and the tool logs nothing—check the measurements file if
a coefficient looks unchanged.

## Rules

- Keep the dataset and query matrix stable; changing them invalidates the table.
- The include file and the coefficients JSON are a pair: commit them together.
- Do not hand-edit the generated include; edit the JSON (or re-measure) and
  regenerate.
- Coefficients are per deployment; CI only checks format and that the table is
  reproducible, not the absolute values.
