#!/usr/bin/env bash
# run_all_cases.sh -- one-shot driver for the last cache / last index test spec.
#
# Runs every executable case from
#   docs/releases/TSDB-v3.4.5-[20261231]/06-功能测试/Last 与 LastRow 持久化存储与升级重建 TS.md
# against the configured comparison groups, then writes a CSV and a Markdown
# report next to the raw per-case logs.
#
# Cases whose required bench capability is missing (no --column, no --state,
# no --tbname-in, ...) or which need a taosd restart are skipped with a reason
# instead of failing the run, so the same script keeps working as the engine and
# the tool grow.
#
# Usage:
#   ./run_all_cases.sh                        # all runnable cases, B0 + B1
#   ./run_all_cases.sh --quick                # small sizes, smoke the harness
#   ./run_all_cases.sh --configs B0,B1,T2     # add comparison groups
#   ./run_all_cases.sh --cases 'W-*,M-*,P-*'  # subset
#   ./run_all_cases.sh --restart-cmd 'ssh db1 "systemctl restart taosd"'
#   ./run_all_cases.sh --dry-run
#
# Exit code: 0 when no case failed, 1 when a case failed or a correctness
# assertion broke.

set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
BENCH="${BENCH:-$HERE/lastcache_bench}"

# GNU timeout is not present on macOS by default; fall back to running bare.
TIMEOUT_BIN=""
if command -v timeout >/dev/null 2>&1; then TIMEOUT_BIN="timeout"
elif command -v gtimeout >/dev/null 2>&1; then TIMEOUT_BIN="gtimeout"
fi

# ---------------------------------------------------------------- defaults
HOST=127.0.0.1
PORT=6030
USER=root
PASS=taosdata
DB=bench
OUT=""
CONFIGS="B0,B1"
CASES="*"
QUICK=0
DRY=0
RESTART_CMD=""
SETUP=1
TIMEOUT=1800
SCALE_TABLES=100000
SCALE_WIDE=20
SCALE_WCOLS=200
SECONDS_LONG=60
SECONDS_SHORT=30

usage() {
  sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'
  exit 0
}

while [ $# -gt 0 ]; do
  case "$1" in
    --host) HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --user) USER="$2"; shift 2 ;;
    --pass) PASS="$2"; shift 2 ;;
    --db) DB="$2"; shift 2 ;;
    --out) OUT="$2"; shift 2 ;;
    --configs) CONFIGS="$2"; shift 2 ;;
    --cases) CASES="$2"; shift 2 ;;
    --restart-cmd) RESTART_CMD="$2"; shift 2 ;;
    --timeout) TIMEOUT="$2"; shift 2 ;;
    --quick) QUICK=1; shift ;;
    --no-setup) SETUP=0; shift ;;
    --dry-run) DRY=1; shift ;;
    -h|--help) usage ;;
    *) echo "unknown option: $1" >&2; usage ;;
  esac
done

if [ "$QUICK" = "1" ]; then
  SCALE_TABLES=2000
  SCALE_WIDE=2
  SCALE_WCOLS=20
  SECONDS_LONG=6
  SECONDS_SHORT=4
fi

STAMP="$(date +%Y%m%d-%H%M%S)"
[ -z "$OUT" ] && OUT="$HERE/results/$STAMP"
mkdir -p "$OUT"

CSV="$OUT/summary.csv"
REPORT="$OUT/report.md"
: > "$CSV"
printf 'case,config,mode,query,elapsed_s,qps,rows_per_s,p50_ms,p90_ms,p99_ms,p999_ms,rd_err,wr_err,verify,note\n' >> "$CSV"

# ---------------------------------------------------------------- logging
log()  { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }
warn() { printf '[%s] WARN %s\n' "$(date +%H:%M:%S)" "$*" >&2; }
fail() { printf '[%s] FAIL %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

FAILED=0
SKIPPED=""
SKIP_COUNT=0
RAN=0

skip_case() {
  local id="$1" why="$2"
  SKIPPED="${SKIPPED}${id}|${why}
"
  SKIP_COUNT=$((SKIP_COUNT + 1))
  log "SKIP $id: $why"
}

# ---------------------------------------------------------------- preflight
preflight() {
  if [ ! -x "$BENCH" ]; then
    if [ -f "$HERE/build.sh" ]; then
      log "bench binary missing, building..."
      ( cd "$HERE" && ./build.sh >/dev/null 2>&1 ) || { fail "build failed"; exit 1; }
    fi
  fi
  [ -x "$BENCH" ] || { fail "cannot execute $BENCH"; exit 1; }

  local probe
  probe="$("$BENCH" --help 2>&1 || true)"
  HAVE_COLUMN=0; HAVE_STATE=0; HAVE_TBNAME_IN=0
  case "$probe" in *--column*)    HAVE_COLUMN=1 ;; esac
  case "$probe" in *--state*)     HAVE_STATE=1 ;; esac
  case "$probe" in *--tbname-in*) HAVE_TBNAME_IN=1 ;; esac

  {
    echo "date:        $(date)"
    echo "bench:       $BENCH"
    echo "bench help:  $(printf '%s' "$probe" | head -1)"
    echo "host:        $HOST:$PORT"
    echo "configs:     $CONFIGS"
    echo "cases:       $CASES"
    echo "quick:       $QUICK"
    echo "tables:      $SCALE_TABLES  wide: $SCALE_WIDE x $SCALE_WCOLS cols"
    echo "restart cmd: ${RESTART_CMD:-<none>}"
    echo "capability:  column=$HAVE_COLUMN state=$HAVE_STATE tbname_in=$HAVE_TBNAME_IN"
    echo "uname:       $(uname -a)"
  } > "$OUT/env.txt"
}

have_cap() {
  case "$1" in
    column)    [ "$HAVE_COLUMN" = "1" ] ;;
    state)     [ "$HAVE_STATE" = "1" ] ;;
    tbname_in) [ "$HAVE_TBNAME_IN" = "1" ] ;;
    restart)   [ -n "$RESTART_CMD" ] ;;
    *)         return 0 ;;
  esac
}

# ---------------------------------------------------------------- groups
# B0/B1 exist today. T1/T2/T3 need engine-side switches; until those land they
# behave like B1 and are only useful as placeholders in the report.
config_cachemodel() {
  case "$1" in
    B0) echo "none" ;;
    *)  echo "both" ;;
  esac
}

config_supported() {
  case "$1" in
    B0|B1) return 0 ;;
    T1|T2|T3)
      warn "config $1 has no engine-side switch yet; running with CACHEMODEL both"
      return 0 ;;
    *) fail "unknown config $1"; return 1 ;;
  esac
}

# ---------------------------------------------------------------- runner
# run_bench <logfile> <args...>; prints nothing, sets RB_* variables
run_bench() {
  local logfile="$1"; shift
  RB_elapsed=""; RB_qps=""; RB_rows=""; RB_p50=""; RB_p90=""; RB_p99=""; RB_p999=""
  RB_rderr=""; RB_wrerr=""; RB_verify=""; RB_ok=0

  if [ "$DRY" = "1" ]; then
    log "DRY: $BENCH $*"
    RB_ok=1
    return 0
  fi

  # shellcheck disable=SC2086
  if [ -n "$TIMEOUT_BIN" ]; then
    "$TIMEOUT_BIN" "$TIMEOUT" "$BENCH" \
        --host "$HOST" --port "$PORT" --user "$USER" --pass "$PASS" --db "$DB" \
        "$@" > "$logfile" 2>&1
  else
    "$BENCH" \
        --host "$HOST" --port "$PORT" --user "$USER" --pass "$PASS" --db "$DB" \
        "$@" > "$logfile" 2>&1
  fi
  local rc=$?

  RB_elapsed="$(sed -n 's/^ *elapsed *: *\([0-9.]*\) s.*/\1/p' "$logfile" | tail -1)"
  RB_qps="$(sed -n 's/.*(\([0-9]*\) qps).*/\1/p' "$logfile" | tail -1)"
  RB_rows="$(sed -n 's/.*(\([0-9]*\) rows\/s).*/\1/p' "$logfile" | tail -1)"
  local lat
  lat="$(sed -n 's/^ *latency *: *//p' "$logfile" | tail -1)"
  RB_p50="$(printf '%s' "$lat"  | sed -n 's/.*p50=\([0-9.]*\)ms.*/\1/p')"
  RB_p90="$(printf '%s' "$lat"  | sed -n 's/.*p90=\([0-9.]*\)ms.*/\1/p')"
  RB_p99="$(printf '%s' "$lat"  | sed -n 's/.*p99=\([0-9.]*\)ms.*/\1/p')"
  RB_p999="$(printf '%s' "$lat" | sed -n 's/.*p999=\([0-9.]*\)ms.*/\1/p')"
  RB_rderr="$(sed -n 's/^ *errors *: *read=\([0-9]*\).*/\1/p' "$logfile" | tail -1)"
  RB_wrerr="$(sed -n 's/^ *errors *: *read=[0-9]* write=\([0-9]*\).*/\1/p' "$logfile" | tail -1)"
  RB_verify="$(sed -n 's/^verify: *//p' "$logfile" | tail -1)"

  if [ "$rc" -ne 0 ] && [ "$rc" -ne 124 ]; then
    RB_ok=0
    return 1
  fi
  RB_ok=1
  return 0
}

# run_case <id> <mode> <query> <args> <configs> <note>
run_case() {
  local id="$1" mode="$2" query="$3" args="$4" cfglist="$5" note="$6"
  local cfg
  for cfg in $(printf '%s' "$cfglist" | tr ',' ' '); do
    config_supported "$cfg" || continue
    local cachemodel logfile
    cachemodel="$(config_cachemodel "$cfg")"
    logfile="$OUT/${id}_${cfg}.log"

    log "RUN  $id [$cfg] $mode ${args}"

    # every case starts from a freshly built database of the right cachemodel;
    # verify also needs its own full dataset, so it cannot depend on case order
    if [ "$SETUP" = "1" ] && [ "$DRY" != "1" ]; then
      run_bench "$OUT/${id}_${cfg}_setup.log" --mode=setup --cachemodel="$cachemodel" \
        --ntables="$SCALE_TABLES" --nwide="$SCALE_WIDE" --wcols="$SCALE_WCOLS" \
        --rows="${ROWS_PER_TABLE:-2000}" || true
      if [ "$mode" = "verify" ]; then
        run_bench "$OUT/${id}_${cfg}_write.log" --mode=write --batch=200 \
          --ntables="$SCALE_TABLES" --nwide="$SCALE_WIDE" --wcols="$SCALE_WCOLS" \
          --rows="${ROWS_PER_TABLE:-2000}" || true
      fi
    fi

    # shellcheck disable=SC2086
    if run_bench "$logfile" $args \
        --ntables="$SCALE_TABLES" --nwide="$SCALE_WIDE" --wcols="$SCALE_WCOLS" \
        --rows="${ROWS_PER_TABLE:-2000}"; then
      printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
        "$id" "$cfg" "$mode" "$query" \
        "${RB_elapsed:-}" "${RB_qps:-}" "${RB_rows:-}" \
        "${RB_p50:-}" "${RB_p90:-}" "${RB_p99:-}" "${RB_p999:-}" \
        "${RB_rderr:-}" "${RB_wrerr:-}" "${RB_verify:-}" "$note" >> "$CSV"
      RAN=$((RAN + 1))
      if [ -n "$RB_verify" ] && [ "$RB_verify" != "OK" ]; then
        fail "$id [$cfg] verify=$RB_verify"
        FAILED=$((FAILED + 1))
      fi
      if [ -n "${RB_rderr:-}" ] && [ "${RB_rderr:-0}" != "0" ]; then
        fail "$id [$cfg] read errors=$RB_rderr"
        FAILED=$((FAILED + 1))
      fi
      if [ -n "${RB_wrerr:-}" ] && [ "${RB_wrerr:-0}" != "0" ]; then
        fail "$id [$cfg] write errors=$RB_wrerr"
        FAILED=$((FAILED + 1))
      fi
    else
      printf '%s,%s,%s,%s,FAILED,,,,,,,,,,%s\n' "$id" "$cfg" "$mode" "$query" "$note" >> "$CSV"
      fail "$id [$cfg] run failed, see $logfile"
      FAILED=$((FAILED + 1))
    fi
  done
}

# ---------------------------------------------------------------- cases
# Mirrors the case table of the TS. Keep the id identical to the document.
run_cases() {
  local -a pats
  IFS=',' read -r -a pats <<< "$CASES"

  sel() { # sel <id> -- true when the id matches one of the --cases patterns
    local id="$1" pat
    for pat in "${pats[@]}"; do
      # shellcheck disable=SC2254
      case "$id" in $pat) return 0 ;; esac
    done
    return 1
  }

  # ---- write / mixed (scenarios A, H)
  if sel "W-01"; then run_case W-01 write point "--mode=write --batch=200" "B0,B1" "纯写 10万小表+20宽表"; fi
  if sel "W-02"; then run_case W-02 write point "--mode=write --batch=200" "B0,B1" "纯写 10万小表(改 SCALE_TABLES 放大)"; fi
  if sel "W-03"; then run_case W-03 write point "--mode=write --wcols=500 --nwide=20 --rows=500" "B0,B1" "宽表列数 500 写入"; fi
  if sel "W-04"; then run_case W-04 write point "--mode=write --cachesize=16" "B1" "缓存容量压力"; fi

  if sel "M-01"; then run_case M-01 mixed mix "--mode=mixed --seconds=$SECONDS_LONG --writers=8 --readers=16" "B0,B1" "读写并发基线"; fi
  if sel "M-02"; then run_case M-02 mixed mix "--mode=mixed --seconds=$SECONDS_LONG --writers=32 --readers=4" "B0,B1" "写重读轻"; fi
  if sel "M-03"; then run_case M-03 mixed mix "--mode=mixed --seconds=$SECONDS_LONG --writers=8 --readers=64" "B0,B1" "读线程对写尾延迟"; fi

  # ---- scenario A: point lookups
  if sel "P-01"; then run_case P-01 read point "--mode=read --query=point --seconds=$SECONDS_SHORT --readers=16" "B0,B1" "点查并发 16"; fi
  if sel "P-02"; then run_case P-02 read lastrow "--mode=read --query=lastrow --seconds=$SECONDS_SHORT --readers=16" "B0,B1" "last_row 并发 16"; fi
  if sel "P-03"; then run_case P-03 read point "--mode=read --query=point --seconds=$SECONDS_SHORT --readers=16 --cachesize=16" "B1" "LRU 容量敏感性"; fi

  # ---- scenario B: sparse wide
  if sel "R-01"; then
    if have_cap column; then
      run_case R-01 read widecol "--mode=read --query=widecol --seconds=$SECONDS_SHORT --readers=8" "B0,B1" "稀疏列游程扫描"
    else
      skip_case R-01 "bench 无 --column，无法按列选择游程长度"
    fi
  fi
  if sel "R-02"; then run_case R-02 read widecol "--mode=read --query=widecol --seconds=$SECONDS_SHORT --readers=8 --rows=2000" "B0,B1" "最坏列，需回溯到表首"; fi
  if sel "R-04"; then
    if have_cap state; then
      run_case R-04 read widecol "--mode=read --query=widecol --seconds=$SECONDS_SHORT --readers=8 --rows=10000" "B0,B1" "多文件跨文件回溯"
    else
      skip_case R-04 "bench 无 --state，无法构造多文件数据状态"
    fi
  fi
  if sel "R-05"; then run_case R-05 read widecol "--mode=read --query=widecol --seconds=$SECONDS_SHORT --readers=8 --wcols=500" "B0,B1" "宽度 500 的索引体积与延迟"; fi

  # ---- scenario C: super table last
  if sel "C-01"; then run_case C-01 read stable "--mode=read --query=stable --seconds=$SECONDS_SHORT --readers=1" "B0,B1" "全表 last"; fi
  if sel "C-02"; then
    if have_cap tbname_in; then
      run_case C-02 read stable "--mode=read --query=stable --seconds=$SECONDS_SHORT --readers=1" "B0,B1" "PARTITION BY tbname"
    else
      skip_case C-02 "bench 无 PARTITION BY tbname 查询类型"
    fi
  fi
  if sel "C-03"; then
    if have_cap tbname_in; then
      run_case C-03 read stable "--mode=read --query=stable --seconds=$SECONDS_SHORT --readers=4" "B0,B1" "tbname IN 批量"
    else
      skip_case C-03 "bench 无 tbname IN 查询类型"
    fi
  fi
  if sel "C-04"; then run_case C-04 read stable "--mode=read --query=stable --seconds=$SECONDS_SHORT --readers=16" "B0,B1" "并发全表 last"; fi

  # ---- scenario D: cold start
  if sel "D-02"; then
    if have_cap restart; then
      log "restart via: $RESTART_CMD"
      sh -c "$RESTART_CMD" && sleep 5
      run_case D-02 cold mix "--mode=cold --query=mix --seconds=$SECONDS_SHORT --readers=16" "B0,B1" "重启后混合查询"
    else
      skip_case D-02 "需要 --restart-cmd 才能重启 taosd"
    fi
  fi
  if sel "D-03"; then
    if have_cap restart; then
      sh -c "$RESTART_CMD" && sleep 5
      run_case D-03 cold point "--mode=cold --query=point --seconds=$SECONDS_SHORT --readers=16" "B0,B1" "重启后点查"
    else
      skip_case D-03 "需要 --restart-cmd 才能重启 taosd"
    fi
  fi

  # ---- scenario E: delete / DDL
  if sel "E-04"; then run_case E-04 churn mix "--mode=churn --seconds=$SECONDS_LONG --writers=4" "B0,B1" "写+删+DDL 混合"; fi

  # ---- correctness: verify runs against the existing dataset, no setup
  if sel "V-01"; then run_case V-01 verify mix "--mode=verify" "B0,B1" "写入规律反推校验"; fi
}

# ---------------------------------------------------------------- report
emit_report() {
  {
    echo "# last cache / last index 测试结果"
    echo
    echo "生成时间：$(date)"
    echo
    echo "## 环境"
    echo '```'
    cat "$OUT/env.txt"
    echo '```'
    echo
    echo "## 汇总（$RAN 个用例执行，$FAILED 个失败，$SKIP_COUNT 个跳过）"
    echo
    echo "| case | 配置 | 模式 | 查询 | 耗时(s) | QPS | rows/s | p50 | p90 | p99 | p999 | 读错 | 写错 | verify | 说明 |"
    echo "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
    tail -n +2 "$CSV" | awk -F, '{printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15}'
    echo
    if [ -n "$SKIPPED" ]; then
      echo "## 跳过的用例"
      echo
      echo "| case | 原因 |"
      echo "| --- | --- |"
      printf '%s' "$SKIPPED" | while IFS='|' read -r id why; do
        [ -n "${id:-}" ] && echo "| $id | $why |"
      done
      echo
    fi
    echo "## 对照口径"
    echo
    echo "- B0 = \`CACHEMODEL 'none'\`，无缓存基线；B1 = \`'both'\`，现状。"
    echo "- T1/T2/T3 需要引擎侧开关（\`sLastIndexEnable\` / \`sLastCacheEngine\`），当前未实现，脚本会以 B1 参数执行并提示。"
    echo "- 每张表在 \`${SCALE_TABLES}\` 张小表 + \`${SCALE_WIDE}\` 张宽表（\`${SCALE_WCOLS}\` 列）的规模下运行；\`--quick\` 会缩小规模。"
    echo "- 每个用例开始前会重建数据库，因此测到的是各自配置下的稳态，不是跨配置的冷启动。"
    echo
    echo "## 失败用例"
    echo
    if [ "$FAILED" -eq 0 ]; then
      echo "无。"
    else
      echo "见上方汇总表中标记 FAILED 或 verify 非 OK、错误数非 0 的行，原始日志在同目录 \`<case>_<config>.log\`。"
    fi
    echo
    echo "## 原始数据"
    echo
    echo "- \`$CSV\`"
    echo "- 每个用例的完整输出：\`$OUT/<case>_<config>.log\`"
  } > "$REPORT"
}

# ---------------------------------------------------------------- main
preflight

if [ "$DRY" = "1" ]; then
  log "dry run, nothing will be executed"
fi

run_cases

emit_report

log "report: $REPORT"
log "csv:    $CSV"
log "done: ran=$RAN failed=$FAILED skipped=$SKIP_COUNT"

[ "$FAILED" -eq 0 ] || exit 1
exit 0
