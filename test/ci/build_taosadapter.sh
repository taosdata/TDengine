#!/bin/bash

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

# Build taosadapter into a CMake debug tree.
# Coverage CMake no longer consumes BUILD_HTTP, so the engine build does not
# produce this binary. REST, JDBC, Benchmark and Backup cases need it on 6041.
#
# Usage: build_taosadapter.sh <repo_root> <debug_dir>
# repo_root is /home/TDinternal or /home/TDengine inside the coverage image.

set -euo pipefail

REPO_ROOT="${1:?repo root}"
DEBUG_DIR="${2:?debug dir}"

if [ -f "${REPO_ROOT}/community/tools/taosadapter/go.mod" ]; then
    ADAPTER_DIR="${REPO_ROOT}/community/tools/taosadapter"
    INCLUDE_DIR="${REPO_ROOT}/community/include/client"
elif [ -f "${REPO_ROOT}/tools/taosadapter/go.mod" ]; then
    ADAPTER_DIR="${REPO_ROOT}/tools/taosadapter"
    INCLUDE_DIR="${REPO_ROOT}/include/client"
else
    echo "ERROR: taosadapter source missing under ${REPO_ROOT}" >&2
    exit 1
fi

if [ ! -f "${INCLUDE_DIR}/taos.h" ] && [ -f "${DEBUG_DIR}/build/include/taos.h" ]; then
    INCLUDE_DIR="${DEBUG_DIR}/build/include"
fi
if [ ! -f "${INCLUDE_DIR}/taos.h" ]; then
    echo "ERROR: taos.h not found for CGO (looked in ${INCLUDE_DIR})" >&2
    exit 1
fi
if [ ! -e "${DEBUG_DIR}/build/lib/libtaos.so" ]; then
    echo "ERROR: ${DEBUG_DIR}/build/lib/libtaos.so missing; build the engine first" >&2
    exit 1
fi

export GOPROXY="${GOPROXY:-https://nexus.tdengine.net/repository/goproxy/,direct}"
# Current taosadapter requires a newer Go than the CI image. Keep the checksum
# database on so GOTOOLCHAIN=auto can download that toolchain.
export GOSUMDB="${GOSUMDB:-sum.golang.org}"
export GOTOOLCHAIN="${GOTOOLCHAIN:-auto}"
export GODEBUG="${GODEBUG:-http2client=0}"
export CGO_ENABLED=1
export CGO_CFLAGS="-I${INCLUDE_DIR}"
export CGO_LDFLAGS="-L${DEBUG_DIR}/build/lib -Wl,-rpath=\$ORIGIN/../lib"

echo "building taosadapter from ${ADAPTER_DIR}"
install -d "${DEBUG_DIR}/build/bin" "${DEBUG_DIR}/build/cfg"
(
    cd "${ADAPTER_DIR}"
    go build -buildvcs=false -o "${DEBUG_DIR}/build/bin/taosadapter" .
)

if [ -f "${ADAPTER_DIR}/example/config/taosadapter.toml" ]; then
    cp -a "${ADAPTER_DIR}/example/config/taosadapter.toml" "${DEBUG_DIR}/build/cfg/taosadapter.toml"
fi
echo "installed ${DEBUG_DIR}/build/bin/taosadapter"
