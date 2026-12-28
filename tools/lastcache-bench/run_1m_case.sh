#!/usr/bin/env bash
# run_1m_case.sh -- 100 万子表规模用例（写入 + 查询 + 正确性校验）。
#
# 对应 06-功能测试/Last 与 LastRow 持久化存储与升级重建 TS.md 的 M-05 与 P-06：
#   1. setup   : 创建 100 万张子表（默认 20 行/表，共 2000 万行）
#   2. write   : 纯写并 FLUSH，统计写入吞吐与写延迟
#   3. verify  : 按写入规律反推校验 LAST / LAST_ROW
#   4. read    : point / lastrow / stable / mix 查询 QPS 与延迟
#
# 100 万子表默认使用 --nwide=0 --rows=20 --batch=20 --cachesize=512，
# 避免把宽表和每表 2000 行的常规规模混进高基数规模测试。
#
# Usage:
#   ./run_1m_case.sh
#   ./run_1m_case.sh --port 6032 --db bench --out results/1m-enh
#   ./run_1m_case.sh --ntables 1000000 --rows 20 --seconds 20
#   BENCH=/tmp/lb35/lastcache_bench ./run_1m_case.sh
#
# 退出码：0 全部通过；1 任一步骤失败、verify 非 OK 或读/写错误数非 0。

set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
BENCH="${BENCH:-$HERE/lastcache_bench}"

HOST=127.0.0.1
PORT=6030
USER=root
PASS=taosdata
DB=bench
OUT=""

NTABLES=1000000
ROWS=20
BATCH=20
VGROUPS=4
CACHESIZE=512
CACHEMODEL=both
WRITERS=8
READERS=16
SECONDS_READ=20
SECONDS_STABLE=10
STABLE=1
MIX=0

usage() {
  sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'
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
    --bench) BENCH="$2"; shift 2 ;;
    --ntables) NTABLES="$2"; shift 2 ;;
    --rows) ROWS="$2"; shift 2 ;;
    --batch) BATCH="$2"; shift 2 ;;
    --vgroups) VGROUPS="$2"; shift 2 ;;
    --cachesize) CACHESIZE="$2"; shift 2 ;;
    --cachemodel) CACHEMODEL="$2"; shift 2 ;;
    --writers) WRITERS="$2"; shift 2 ;;
    --readers) READERS="$2"; shift 2 ;;
    --seconds) SECONDS_READ="$2"; shift 2 ;;
    --stable-seconds) SECONDS_STABLE="$2"; shift 2 ;;
    --no-stable) STABLE=0; shift ;;
    --with-mix) MIX=1; shift ;;
    -h|--help) usage ;;
    *) echo "unknown option: $1" >&2; usage ;;
  esac
done

STAMP="$(date +%Y%m%d-%H%M%S)"
[ -z "$OUT" ] && OUT="$HERE/results/1m-$STAMP"
mkdir -p "$OUT"

CSV="$OUT/summary.csv"
REPORT="$OUT/report.md"
: > "$CSV"
printf 'step,mode,query,elapsed_s,qps,rows_per_s,p50_ms,p90_ms,p99_ms,p999_ms,rd_err,wr_err,verify,note\n' >> "$CSV"

log()  { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }
fail() { printf '[%s] FAIL %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

FAILED=0

run_step() {
  local step="$1" mode="$2" query="$3" note="$4"; shift 4
  local logfile="$OUT/${step}.log"
  log "RUN $step: $mode ${query:+query=$query} $*"
  local wall0 wall1
  wall0="$(date +%s)"
  # shellcheck disable=SC2086
  "$BENCH" --host "$HOST" --port "$PORT" --user "$USER" --pass "$PASS" --db "$DB" --mode "$mode" "$@" \
      > "$logfile" 2>&1
  local rc=$?
  wall1="$(date +%s)"

  local elapsed qps rows p50 p90 p99 p999 rderr wrerr verify lat
  elapsed="$(sed -n 's/^ *elapsed *: *\([0-9.]*\) s.*/\1/p' "$logfile" | tail -1)"
  [ -z "$elapsed" ] && elapsed=$((wall1 - wall0))
  qps="$(sed -n 's/.*(\([0-9]*\) qps).*/\1/p' "$logfile" | tail -1)"
  rows="$(sed -n 's/.*(\([0-9]*\) rows\/s).*/\1/p' "$logfile" | tail -1)"
  lat="$(sed -n 's/^ *latency *: *//p' "$logfile" | tail -1)"
  p50="$(printf '%s' "$lat" | sed -n 's/.*p50=\([0-9.]*\)ms.*/\1/p')"
  p90="$(printf '%s' "$lat" | sed -n 's/.*p90=\([0-9.]*\)ms.*/\1/p')"
  p99="$(printf '%s' "$lat" | sed -n 's/.*p99=\([0-9.]*\)ms.*/\1/p')"
  p999="$(printf '%s' "$lat" | sed -n 's/.*p999=\([0-9.]*\)ms.*/\1/p')"
  rderr="$(sed -n 's/^ *errors *: *read=\([0-9]*\).*/\1/p' "$logfile" | tail -1)"
  wrerr="$(sed -n 's/^ *errors *: *read=[0-9]* write=\([0-9]*\).*/\1/p' "$logfile" | tail -1)"
  verify="$(sed -n 's/^verify: *//p' "$logfile" | tail -1)"

  local ok=1
  if [ "$rc" -ne 0 ]; then ok=0; fi
  if [ -n "$verify" ] && [ "$verify" != "OK" ]; then ok=0; fi
  if [ -n "$rderr" ] && [ "$rderr" != "0" ]; then ok=0; fi
  if [ -n "$wrerr" ] && [ "$wrerr" != "0" ]; then ok=0; fi

  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
      "$step" "$mode" "$query" "${elapsed:-}" "${qps:-}" "${rows:-}" \
      "${p50:-}" "${p90:-}" "${p99:-}" "${p999:-}" \
      "${rderr:-}" "${wrerr:-}" "${verify:-}" "$note" >> "$CSV"

  if [ "$ok" = "0" ]; then
    fail "$step (rc=$rc verify=${verify:-} read_err=${rderr:-} write_err=${wrerr:-}); see $logfile"
    FAILED=$((FAILED + 1))
  else
    log "OK   $step elapsed=${elapsed:-}s qps=${qps:-} rows/s=${rows:-} p99=${p99:-}ms"
  fi
}

if [ ! -x "$BENCH" ]; then
  fail "bench binary not executable: $BENCH"
  exit 1
fi

{
  echo "date:        $(date)"
  echo "bench:       $BENCH"
  echo "endpoint:    $HOST:$PORT db=$DB"
  echo "scale:       ntables=$NTABLES rows=$ROWS batch=$BATCH nwide=0"
  echo "cache:       model=$CACHEMODEL cachesize=${CACHESIZE}MB vgroups=$VGROUPS"
  echo "threads:     writers=$WRITERS readers=$READERS seconds=$SECONDS_READ stable_seconds=$SECONDS_STABLE"
  echo "uname:       $(uname -a)"
} > "$OUT/env.txt"

COMMON=(--ntables "$NTABLES" --nwide 0 --wcols 200 --sparse-from 180
        --rows "$ROWS" --batch "$BATCH" --vgroups "$VGROUPS"
        --cachesize "$CACHESIZE" --cachemodel "$CACHEMODEL")

log "1M setup: $NTABLES tables x $ROWS rows"
run_step setup setup mix "100 万子表建库建表" "${COMMON[@]}"

log "1M write: $NTABLES x $ROWS rows, writers=$WRITERS"
run_step write write mix "100 万子表纯写 + FLUSH" "${COMMON[@]}" \
    --writers "$WRITERS" --flush 1

run_step verify verify mix "LAST/LAST_ROW 正确性校验" "${COMMON[@]}"

run_step read_point read point "100 万子表随机点查" "${COMMON[@]}" \
    --query point --readers "$READERS" --seconds "$SECONDS_READ"
run_step read_lastrow read lastrow "100 万子表 LAST_ROW" "${COMMON[@]}" \
    --query lastrow --readers "$READERS" --seconds "$SECONDS_READ"
if [ "$STABLE" = "1" ]; then
  run_step read_stable read stable "100 万子表全表 LAST" "${COMMON[@]}" \
      --query stable --readers 1 --seconds "$SECONDS_STABLE"
fi
if [ "$MIX" = "1" ]; then
  run_step read_mix read mix "100 万子表混合查询" "${COMMON[@]}" \
      --query mix --readers "$READERS" --seconds "$SECONDS_READ"
fi

{
  echo "# 100 万子表测试结果"
  echo
  echo "生成时间：$(date)"
  echo
  echo "## 环境"
  echo '```'
  cat "$OUT/env.txt"
  echo '```'
  echo
  echo "## 汇总"
  echo
  echo "| 步骤 | 模式 | 查询 | 耗时(s) | QPS | rows/s | p50 | p90 | p99 | p999 | 读错 | 写错 | verify | 说明 |"
  echo "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
  tail -n +2 "$CSV" | awk -F, '{printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14}'
  echo
  echo "## 说明"
  echo
  echo "- 本用例聚焦高基数元数据与点查：100 万张密集子表（20 行/表），不建宽表。"
  echo "- \`CACHESIZE=${CACHESIZE}MB\` 需足以容纳 100 万张表的末行缓存，否则会落入原始数据读取路径；测试小容量退化可用 \`--cachesize=32\`。"
  echo "- 全表 LAST 在 100 万子表下为每子表串行定位，单次查询可能超过 1 秒，属于预期现象；"
  echo "  若只关注稳定可测的 QPS，可加 \`--no-stable\` 跳过该项；\`--with-mix\` 可追加混合查询（该规模下可能触发查询超时）。"
  echo
  if [ "$FAILED" -eq 0 ]; then
    echo "结论：全部步骤通过。"
  else
    echo "结论：$FAILED 个步骤失败，见 \`$CSV\` 与同目录日志。"
  fi
} > "$REPORT"

log "report: $REPORT"
log "csv:    $CSV"
log "done: failed=$FAILED"
[ "$FAILED" -eq 0 ] || exit 1
exit 0
