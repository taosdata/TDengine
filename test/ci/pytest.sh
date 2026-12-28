#!/bin/bash

# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

set +e
# set -x

# Detect OS type
if [[ "${OSTYPE}" == "darwin"* ]]; then
  TD_OS="Darwin"
else
  # Extract OS name safely
  OS=$(grep "^NAME=" /etc/*-release | head -n1 | cut -d= -f2 | tr -d '"')
  TD_OS=$(echo "${OS}" | awk '{print $1}')
fi

# malloc_context_size=10: 每次分配只记录10层调用栈（默认30），大幅减少 ASAN 内存开销，避免 OOM-kill
# quarantine_size_mb=64:  减小 ASAN 隔离区（默认256MB），进一步降低内存峰值
# Python 测试进程保留 ASan 的越界/UAF 检测，但关闭 LSan：CPython、NumPy、pandas
# 在解释器退出时会保留大量进程级对象，LSan 将其报为 ~1.3MB 的“泄漏”，会淹没
# 真正的 pytest 失败。策略是“仅 taosd 保留 LSan”：原生 taosd 启动时通过
# TD_TAOSD_ASAN_OPTIONS 恢复 LSan 并沿用同一组内存上限；taosadapter、
# taosbenchmark、taosdump、taos CLI 等其他 pytest 后代产品进程不再检查泄漏。
_asan_base="detect_odr_violation=0:malloc_context_size=10:quarantine_size_mb=64"
export ASAN_OPTIONS="${_asan_base}:detect_leaks=0"
export TD_TAOSD_ASAN_OPTIONS="${_asan_base}:detect_leaks=1"
unset _asan_base

# Get script directory
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# set test code directory
TEST_CODE_DIR="$(dirname "$SCRIPT_DIR")"

# In native CI the case container owns the provider and its data directory.
# Leased jobs and standalone window tests borrow a running service.
if [[ ${FQ_CI_CASE_CONTAINER:-0} == 1 && ${FQ_ENV_MODE:-local} == local &&
      ${1:-} == pytest && ${2:-} =~ /19-FederatedQuery/test_fq_(mysql|pg|oracle)_window_order\.py(::|$) ]]; then
  provider=${BASH_REMATCH[1]}
  if [[ ,${FQ_REQUIRED_SERVICES:-$provider}, == *",$provider,"* ]]; then
    FQ_BASE_DIR=$(mktemp -d /opt/fq-window.XXXXXXXX) || exit 1
    chmod 755 "$FQ_BASE_DIR" || exit 1
    export FQ_BASE_DIR
    env -u LD_PRELOAD -u LD_LIBRARY_PATH FQ_SERVICES_TO_RESET="$provider" \
      bash "$TEST_CODE_DIR/cases/09-DataQuerying/19-FederatedQuery/ensure_ext_env.sh" || exit $?
  fi
fi

IN_TDINTERNAL="community"
if [[ "${SCRIPT_DIR}" == *"taos-community"* ]]; then
  TOP_DIR="${TEST_CODE_DIR}/../../../"
elif [[ "${SCRIPT_DIR}" == *"${IN_TDINTERNAL}"* ]]; then
  TOP_DIR="${TEST_CODE_DIR}/../../"
else
  TOP_DIR="${TEST_CODE_DIR}/../"
fi

cd "$TOP_DIR" || exit
TAOSD_DIR=$(find . -name "taosd" | grep bin | head -n1)
cut_opt="-f"
if [[ "${TAOSD_DIR}" == *"${IN_TDINTERNAL}"* ]]; then
  BIN_DIR=$(find . -name "taosd" | grep bin | head -n1 | cut -d '/' ${cut_opt}2,3)
else
  BIN_DIR=$(find . -name "taosd" | grep bin | head -n1 | cut -d '/' ${cut_opt}2)
fi

declare -x BUILD_DIR=$TOP_DIR/$BIN_DIR
export PATH="${BUILD_DIR}/build/bin${PATH:+:${PATH}}"

if [ -d "${BUILD_DIR}/build/lib" ]; then
  export LD_LIBRARY_PATH="${BUILD_DIR}/build/lib${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
  echo "LD_LIBRARY_PATH: ${LD_LIBRARY_PATH}"
fi

FQ_RUNTIME_HELPER="${TEST_CODE_DIR}/cases/09-DataQuerying/19-FederatedQuery/fq_runtime_libs.sh"
if [ -f "${FQ_RUNTIME_HELPER}" ]; then
  # shellcheck source=/dev/null
  source "${FQ_RUNTIME_HELPER}"
  fq_runtime_libs_setup "${BUILD_DIR}" "$@"
fi

# Derive SIM_DIR from taosd binary path: place 'sim' alongside 'debug' directory
if [ -n "$TAOSD_DIR" ]; then
  TAOSD_REALPATH=$(realpath "$TOP_DIR/$TAOSD_DIR" 2>/dev/null)
  if [ -n "$TAOSD_REALPATH" ]; then
    _CHECK_PATH=$(dirname "$TAOSD_REALPATH")
    while [ "$_CHECK_PATH" != "/" ]; do
      if [ "$(basename $_CHECK_PATH)" = "debug" ]; then
        declare -x SIM_DIR=$(dirname $_CHECK_PATH)/sim
        break
      fi
      _CHECK_PATH=$(dirname "$_CHECK_PATH")
    done
  fi
fi
if [ -z "$SIM_DIR" ]; then
  declare -x SIM_DIR=$TOP_DIR/sim
fi

PROGRAM=$BUILD_DIR/build/bin/tsim
PRG_DIR=$SIM_DIR/tsim
ASAN_DIR=$SIM_DIR/asan

chmod -R 777 "$PRG_DIR"
echo "------------------------------------------------------------------------"
echo "Start TDengine Testing Case ..."
echo "BUILD_DIR: ${BUILD_DIR}"
echo "SIM_DIR  : ${SIM_DIR}"
echo "TEST_CODE_DIR : ${TEST_CODE_DIR}"
echo "ASAN_DIR : ${ASAN_DIR}"

# Prevent deleting / folder or /usr/bin
if [ ${#SIM_DIR} -lt 10 ]; then
  echo "len(SIM_DIR) < 10 , danger so exit. SIM_DIR=${SIM_DIR}"
  exit 1
fi

rm -rf "${SIM_DIR:?}/"*

mkdir -p "${PRG_DIR}"
mkdir -p "${ASAN_DIR}"

cd "${TEST_CODE_DIR}" || exit
# Ensure a high open-files limit for the test client. The pytest process opens
# many TDengine connections (each self.login() reconnects to every dnode) plus
# allure result files; a low fd ceiling causes two failure modes under parallel
# CI + ASAN, both rooted in fd exhaustion:
#   - client socket/fd exhaustion -> 0x012f "third party error" at connect time
#   - pytest/allure -> "OSError: [Errno 24] Too many open files" aborting the
#     whole session with an INTERNALERROR
# Previously `ulimit -S -n 600000` failed with EINVAL ("cannot modify limit:
# Invalid argument") whenever the hard limit was below 600000, silently leaving
# the soft limit at its low default. This container runs --privileged, so raise
# the hard limit first (best effort), then set the soft limit clamped to
# whatever the hard limit actually allows.
want_nofile=1048576
ulimit -H -n "$want_nofile" 2>/dev/null || true
hard_nofile=$(ulimit -H -n)
if [ "$hard_nofile" = "unlimited" ] || [ "$hard_nofile" -gt "$want_nofile" ]; then
  ulimit -S -n "$want_nofile"
else
  ulimit -S -n "$hard_nofile"
fi
echo "open files limit: soft=$(ulimit -S -n) hard=$(ulimit -H -n)"
ulimit -c unlimited

# sudo sysctl -w kernel.core_pattern=$TOP_DIR/core.%p.%e
echo "ExcuteCmd:" "$@"

_ci_pytest_start_ms=$(date +%s%3N)
echo "[ci-timing] stage=pytest event=start (includes fixtures and external-service setup)"
if [[ "$TD_OS" == "Alpine" ]]; then
  "$@"
  pytest_rc=$?
  echo "[ci-timing] stage=pytest elapsed_ms=$(( $(date +%s%3N) - _ci_pytest_start_ms ))"
  exit "$pytest_rc"
else
  AsanFile="${ASAN_DIR}/psim.info"
  echo "AsanFile:" "$AsanFile"

  unset LD_PRELOAD
  AsanStdoutTmp=$(mktemp "${TMPDIR:-/tmp}/psim.stdout.XXXXXX") || exit 1
  AsanStderrTmp=$(mktemp "${TMPDIR:-/tmp}/psim.stderr.XXXXXX") || exit 1

  # 用例的 stderr 里有 taosBenchmark/taosdump 等 C 工具的关键报错（"ERROR:"/"SUCC:"），
  # 以及客户端进程的 ASAN 输出。以前只把它重定向进 AsanStderrTmp(→psim.info)，
  # 于是 CI artifact / job log 只有 stdout，失败时看不到真正的失败原因。
  # 现在改成 FIFO + 显式 tee：stderr 同时写 psim.info 和 console。
  # 用 FIFO 是为了能在用例结束后精确 wait，避免 psim.info 被截断；
  # mkfifo 不可用时退回原来的纯文件重定向。
  AsanStderrFifo="${AsanStderrTmp}.fifo"
  if ! mkfifo "${AsanStderrFifo}" 2>/dev/null; then
    AsanStderrFifo=""
  fi

  run_case_pytest() {
    if [[ -n "${AsanStderrFifo}" ]]; then
      tee "${AsanStderrTmp}" <"${AsanStderrFifo}" >&2 &
      local tee_pid=$!
      "$@" 2>"${AsanStderrFifo}" | tee "${AsanStdoutTmp}"
      pytest_rc=${PIPESTATUS[0]}
      # 等 stderr 全部落盘：正常情况 pytest 退出、写端全部关闭后 tee 立刻结束；
      # 若仍有子进程持有写端，最多等 2s 就收掉 tee，避免给用例墙钟额外加时间
      # （drain 阶段的收割窗口是按 CASE_TIMEOUT 预算算的，不能让这里拖长）。
      for _ in $(seq 1 20); do
        if ! kill -0 "${tee_pid}" 2>/dev/null; then
          break
        fi
        sleep 0.1
      done
      if kill -0 "${tee_pid}" 2>/dev/null; then
        echo "[pytest.sh] WARN: stderr writer still open after 2s, closing mirror tee" >&2
      fi
      kill "${tee_pid}" 2>/dev/null || true
      wait "${tee_pid}" 2>/dev/null || true
      rm -f "${AsanStderrFifo}"
      AsanStderrFifo=""
    else
      "$@" 2>"${AsanStderrTmp}" | tee "${AsanStdoutTmp}"
      pytest_rc=${PIPESTATUS[0]}
    fi
  }

  # LSan can replace a successful pytest exit with 1 at interpreter shutdown.
  TSDB_PYTEST_STATUS=$(mktemp "${TMPDIR:-/tmp}/psim.status.XXXXXX") || exit 1
  export TSDB_PYTEST_STATUS
  if [[ "${CI_ASAN_BUILD}" == "1" ]]; then
    # ASAN 构建（others:latest GCC14, libasan.so.8 与测试容器匹配）
    LD_PRELOAD="$(realpath "$(gcc -print-file-name=libasan.so)") $(realpath "$(gcc -print-file-name=libstdc++.so)")"
    export LD_PRELOAD
    echo "Preload AsanSo: LD_PRELOAD=${LD_PRELOAD} (CI_ASAN_BUILD=1)"
    run_case_pytest "$@" -A
  elif [[ "${CI_NO_ASAN}" == "1" ]]; then
    echo "Preload AsanSo: skipped (CI_NO_ASAN=1)"
    run_case_pytest "$@"
  else
    # 兜底：legacy 路径（本地开发环境）
    LD_PRELOAD="$(realpath "$(gcc -print-file-name=libasan.so)") $(realpath "$(gcc -print-file-name=libstdc++.so)")"
    export LD_PRELOAD
    echo "Preload AsanSo: LD_PRELOAD=${LD_PRELOAD}"
    run_case_pytest "$@" -A
  fi
  unset LD_PRELOAD
  echo "[ci-timing] stage=pytest elapsed_ms=$(( $(date +%s%3N) - _ci_pytest_start_ms ))"
  # pytest --clean may recreate SIM_DIR while tee is running, so stage output
  # outside SIM_DIR and publish it after pytest exits.
  mkdir -p "${ASAN_DIR}"
  cat "${AsanStdoutTmp}" > "$AsanFile" 2>/dev/null
  cat "${AsanStderrTmp}" >> "$AsanFile" 2>/dev/null
  read -r pytest_pid session_rc < "$TSDB_PYTEST_STATUS"
  echo "[pytest.sh] session=${session_rc:-unknown} process=$pytest_rc"
  leak="==${pytest_pid}==ERROR: LeakSanitizer: detected memory leaks"
  if [[ "$pytest_rc" == 0 && -n "$session_rc" ]]; then
    pytest_rc=$session_rc
  elif [[ "$pytest_rc" == 1 && "$session_rc" == 0 ]] &&
      grep -aFq "$leak" "$AsanStderrTmp"; then
    # checkAsan.sh still checks the captured reports for TDengine leaks.
    pytest_rc=0
  fi
  rm -f "$AsanStdoutTmp" "$AsanStderrTmp" "$TSDB_PYTEST_STATUS"
  for ((i = 1; i <= 20; i++)); do
    AsanFileLen=$(wc -l < "${AsanFile}")
    echo "AsanFileLen:" "${AsanFileLen}"
    if [ "$AsanFileLen" -gt 10 ]; then
      break
    fi
    sleep 1
  done

  # Check case successful
  AsanFileSuccessLen=$(grep -w -a -c "successfully executed" "$AsanFile")
  echo "AsanFileSuccessLen:" "$AsanFileSuccessLen"

  if [[ "$AsanFileSuccessLen" -gt 0 ]]; then
    echo "Checking sanitizer reports"
    # TODO: to be refactored, need to check if taos* process is closed successfully
    sleep 2
    "$TEST_CODE_DIR"/ci/checkAsan.sh || exit 1
    if [[ "$pytest_rc" != 0 ]]; then
      echo "[pytest.sh] pytest failed despite a class success marker"
    fi
    exit "$pytest_rc"
  else
    echo "Execute script failure"
    exit 1
  fi
fi
