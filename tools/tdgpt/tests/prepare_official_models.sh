#!/usr/bin/env bash
# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later
set -euo pipefail

cache=${1:?provide the runner-local cache directory}
mkdir -p "$cache"
exec 9>"$cache/.lock"
flock -w 900 9
# Only the resolved cache directory goes to stdout for the Docker bind mount.
python3 "$(dirname "$0")/official_model_cache.py" "$@"
