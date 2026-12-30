#!/usr/bin/env bash

# Copyright (c) TAOS Data, Inc. All rights reserved.
#
# SPDX-License-Identifier: LicenseRef-TAOSData-Commercial
#
# This file is proprietary to TAOS Data, Inc. and may contain confidential
# information. No rights are granted by this file. Use is permitted only
# under a written agreement with TAOS Data, Inc. or an authorized affiliate.
# Unauthorized copying, modification, distribution, or disclosure, in whole
# or in part, by any medium, is strictly prohibited.

set -euo pipefail

# ============================================
# Function Definitions
# ============================================
log_info() { echo -e "$(date '+%Y-%m-%d %H:%M:%S') [INFO] $1"; }

PIDS=""
SHUTDOWN_TIMEOUT=${TAOS_SHUTDOWN_TIMEOUT:-8}

cleanup_children() {
    local alive pid

    for pid in $PIDS; do
        kill -TERM "$pid" 2>/dev/null || true
    done
    pkill -TERM -P $$ 2>/dev/null || true

    for _ in $(seq 1 "$SHUTDOWN_TIMEOUT"); do
        alive=0
        for pid in $PIDS; do
            if kill -0 "$pid" 2>/dev/null; then
                alive=1
                break
            fi
        done
        [ "$alive" -eq 0 ] && return 0
        sleep 1
    done

    log_info "Child processes did not stop within ${SHUTDOWN_TIMEOUT}s; forcing shutdown"
    for pid in $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    pkill -KILL -P $$ 2>/dev/null || true
    return 0
}

check_managed_processes() {
    local pid process_state proc_root=${1:-/proc}
    for pid in $PIDS; do
        # kill -0 also succeeds for zombies, so inspect procfs before treating
        # a managed service as healthy. A missing proc entry is checked below.
        process_state=$(awk '$1 == "State:" { print $2; exit }' \
            "$proc_root/$pid/status" 2>/dev/null) || process_state=""
        if [ "$process_state" = "Z" ]; then
            log_info "❌ Managed child process $pid is a zombie"
            return 1
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            log_info "❌ Managed child process $pid is not running"
            return 1
        fi
    done
    return 0
}

cleanup_on_exit() {
    local rc=$?
    set +e
    if [ "$rc" -ne 0 ]; then
        log_info "Entrypoint exiting abnormally (rc=$rc), killing children"
        cleanup_children
    fi
    trap - EXIT
    exit "$rc"
}

trap cleanup_on_exit EXIT
trap 'log_info "Shutting down..."; cleanup_children; exit 0' SIGINT SIGTERM

init_env_vars() {
    if [ -n "${TZ:-}" ]; then
        ln -sf "/usr/share/zoneinfo/$TZ" /etc/localtime
        echo "$TZ" > /etc/timezone
    fi

    local taos_pwd_file taos_pwd
    taos_pwd_file="${TAOS_ROOT_PASSWORD_FILE:-}"
    if [ -n "$taos_pwd_file" ] && [ -f "$taos_pwd_file" ]; then
        taos_pwd="$(cat "$taos_pwd_file")"
        export TAOS_ROOT_PASSWORD="$taos_pwd"
    else
        export TAOS_ROOT_PASSWORD="${TAOS_ROOT_PASSWORD:-taosdata}"
    fi
    export TAOS_KEEPER_TDENGINE_PASSWORD="${TAOS_KEEPER_TDENGINE_PASSWORD:-${TAOS_ROOT_PASSWORD}}"
    export INITDB_DIR=/docker-entrypoint-initdb.d/
    export DISABLE_TAOSD=${TAOS_DISABLE_TAOSD:-0}
    export DISABLE_ADAPTER=${TAOS_DISABLE_ADAPTER:-0}
    export DISABLE_KEEPER=${TAOS_DISABLE_KEEPER:-0}
    export DISABLE_EXPLORER=${TAOS_DISABLE_EXPLORER:-0}
    export DISABLE_TAOSX=${TAOS_DISABLE_TAOSX:-0}
    export TAOS_DISABLE_MNODE=${TAOS_DISABLE_MNODE:-0}
    unset TAOS_DISABLE_ADAPTER TAOS_DISABLE_KEEPER TAOS_DISABLE_EXPLORER TAOS_DISABLE_TAOSX TAOS_DISABLE_SERVER
}

read_taosd_config() {
    local taosd_output
    set +e
    taosd_output="$(taosd -C 2>&1)"
    local taosd_rc=$?
    set -e

    if [ $taosd_rc -ne 0 ]; then
        log_info "❌ taosd -C failed"
        echo "$taosd_output" >&2
        if echo "$taosd_output" | grep -Eqi "Operation not permitted|failed to init log file|failed to create log|init log error"; then
            log_info "💡 Detected permission-related runtime issue."
            log_info "   Please try running container with: --privileged=true"
            log_info "   Example: docker run --privileged=true ..."
        fi
        exit 1
    fi

    TAOSD_CONFIG="$taosd_output"

    # Extract dataDir
    local data_dir
    data_dir=$(echo "$TAOSD_CONFIG" | grep -oE 'dataDir\s+\S+' | head -n1 | awk '{print $2}')
    export DATA_DIR="${data_dir:-/var/lib/taos}"

    # Extract fqdn
    local fqdn
    fqdn=$(echo "$TAOSD_CONFIG" | grep -oE 'fqdn\s+\S+' | head -n1 | awk '{print $2}')
    export FQDN="$fqdn"
    grep -q "$FQDN" /etc/hosts || echo "127.0.0.1 $FQDN" >> /etc/hosts

    # Extract firstEp
    local first_ep
    first_ep=$(echo "$TAOSD_CONFIG" | grep -oE 'firstEp\s+\S+' | head -n1 | awk '{print $2}')
    export FIRST_EP_HOST="${first_ep%:*}"
    export FIRST_EP_PORT="${first_ep#*:}"

    # Extract serverPort
    local server_port
    server_port=$(echo "$TAOSD_CONFIG" | grep -oE 'serverPort\s+\S+' | head -n1 | awk '{print $2}')
    export SERVER_PORT="${server_port:-6030}"
}

detect_node_role() {
    export IS_MASTER=0
    if [ "$FQDN" = "$FIRST_EP_HOST" ]; then
        export IS_MASTER=1
    fi
    export IS_SINGLE_NODE=0
    if [ -z "${TAOS_FIRST_EP:-}" ]; then
        if [ "$FQDN" = "$FIRST_EP_HOST" ]; then
            export IS_SINGLE_NODE=1
        else
            log_info "❌ ERROR: Configuration mismatch detected"
            log_info "   FQDN: $FQDN"
            log_info "   firstEp: $FIRST_EP_HOST"
            log_info "   TAOS_FIRST_EP: not set"
            log_info ""
            log_info "This node cannot determine its role in the cluster."
            log_info "Please set TAOS_FIRST_EP environment variable to specify the cluster first entry point."
            exit 1
        fi
    fi
}

detect_initialization_status() {
    # Check if already initialized via data files (similar to MySQL checking datadir)
    export IS_INITIALIZED=0
    # taosd writes its identity before SQL initialization can finish.
    if [ -f "$DATA_DIR/.docker-root-pending" ]; then
        return 0
    fi
    if [ -f "$DATA_DIR/dnode/dnode.json" ] || [ -f "$DATA_DIR/dnode/mnodeEpSet.json" ]; then
        export IS_INITIALIZED=1
    fi
}

core_dump_config() {
    # Enable unlimited core dump size
    ulimit -c unlimited 2>/dev/null || true
}

show_startup_info() {
    log_info "=========================================="
    log_info "TDengine Container Startup"
    log_info "=========================================="
    log_info "  FQDN: $FQDN"
    log_info "  First EP: $FIRST_EP_HOST:$FIRST_EP_PORT"
    log_info "  Data Dir: $DATA_DIR"
    log_info "  Role: $([ $IS_MASTER -eq 1 ] && echo 'Master' || echo 'Secondary')"
    log_info "  Initialized: $([ $IS_INITIALIZED -eq 1 ] && echo 'Yes' || echo 'No')"
    log_info "  Mode: $([ $IS_SINGLE_NODE -eq 1 ] && echo 'Single Node' || echo 'Cluster')"
    log_info "  taosd: $([ "${DISABLE_TAOSD}" = "0" ] && echo 'taosd Enabled' || echo 'taosd Disabled')"
    log_info "  taosadapter: $([ "${DISABLE_ADAPTER}" = "0" ] && echo 'taosadapter Enabled' || echo 'taosadapter Disabled')"
    log_info "  taoskeeper: $([ "${DISABLE_KEEPER}" = "0" ] && echo 'taoskeeper Enabled' || echo 'taoskeeper Disabled')"
    log_info "  taos-explorer: $([ "${DISABLE_EXPLORER}" = "0" ] && echo 'taos-explorer Enabled' || echo 'taos-explorer Disabled')" 
    log_info "  taosx: $([ "${DISABLE_TAOSX}" = "0" ] && command -v taosx >/dev/null 2>&1 && echo 'taosx Enabled' || echo 'taosx Disabled')"    
    log_info "=========================================="
}

support_custom_commands() {
    if [ $# -gt 0 ]; then
        exec "$@"
    fi
}

check_taosd_process() {
    pgrep -x taosd >/dev/null 2>&1
}

wait_service_ready() {
    local host=${1:-$FIRST_EP_HOST}
    local port=${2:-$FIRST_EP_PORT}
    local max_wait=${3:-120} output='' status remaining deadline
    deadline=$((SECONDS + max_wait))
    log_info "Waiting for TDengine at $host:$port (max ${max_wait}s)..."
    while (( (remaining = deadline - SECONDS) > 0 )); do
        check_managed_processes || return 1
        (( remaining <= 5 )) || remaining=5
        output=$(timeout --kill-after=1s "${remaining}s" taos -h "$host" -P "$port" --check 2>&1) || true
        status=$(printf '%s\n' "$output" | awk -F: '/^[0-9]+:/{print $1; exit}')
        if [ "$status" = "2" ]; then
            log_info "✓ Service ready"
            return 0
        fi
        sleep 1
    done
    log_info "❌ Timeout waiting for service at $host:$port"
    printf '%s\n' "${output:-No status response}" >&2
    return 1
}

# Responsibility 1: Change root password during initialization (first-time only)
# Check if already initialized via data files, similar to MySQL/PostgreSQL behavior
change_root_password() {
    if [ "${IS_INITIALIZED}" -eq 1 ]; then
        log_info "ℹ️  Already initialized, skip password change"
        return 0
    fi
    local max_wait=${1:-120} deadline remaining output password=taosdata
    local endpoint="${FQDN}:${SERVER_PORT}"
    local endpoint_escaped="${endpoint//\'/\'\\\'\'}"
    local password_escaped="${TAOS_ROOT_PASSWORD//\'/\'\\\'\'}"
    deadline=$((SECONDS + max_wait))
    log_info "Waiting for local DNODE at $endpoint (max ${max_wait}s)..."
    while (( (remaining = deadline - SECONDS) > 0 )); do
        check_managed_processes || return 1
        (( remaining <= 5 )) || remaining=5
        output=$(timeout --kill-after=1s "${remaining}s" taos -h "$FQDN" -P "$SERVER_PORT" \
            -p"$password" -s "SELECT id FROM information_schema.ins_dnodes WHERE endpoint = '$endpoint_escaped' AND status = 'ready';" 2>&1) || true
        if grep -Eq '^Query OK, 1 row\(s\)' <<< "$output"; then
            if [ "$password" = "$TAOS_ROOT_PASSWORD" ]; then
                log_info "✓ Local DNODE ready and root password verified"
                return 0
            fi
            remaining=$((deadline - SECONDS))
            (( remaining > 0 )) || break
            (( remaining <= 5 )) || remaining=5
            if output=$(timeout --kill-after=1s "${remaining}s" taos -h "$FQDN" -P "$SERVER_PORT" \
                -p"$password" -s "ALTER USER root PASS '$password_escaped';" 2>&1) &&
                grep -Eq '^Query OK([,.]|$)' <<< "$output"; then
                password=$TAOS_ROOT_PASSWORD
                continue
            fi
            # If ALTER took effect despite a lost response, the next login
            # with the default password will trigger verification with the new one.
        elif [ "$password" != "$TAOS_ROOT_PASSWORD" ] &&
            grep -Eqi 'authentication|invalid password|wrong password' <<< "$output"; then
            password=$TAOS_ROOT_PASSWORD
            continue
        fi
        sleep 1
    done
    log_info "❌ Timeout initializing local DNODE and root password at $endpoint"
    return 1
}

run_init_scripts() {
    local flag_file="${DATA_DIR}/.docker-entrypoint-inited"
    if [ -f "$flag_file" ]; then
        log_info "✓ Init scripts already executed"
        return 0
    fi
    if [ ! -d "$INITDB_DIR" ]; then
        log_info "ℹ️  No init script directory"
        touch "$flag_file"
        return 0
    fi
    log_info "→ Running initialization scripts..."
    local has_files=0
    for file in "$INITDB_DIR"*.sql; do
        [ -f "$file" ] || continue
        has_files=1
        log_info "  Executing: $(basename "$file")"
        local max_retries=5
        local success=0
        for attempt in $(seq 1 $max_retries); do
            set +e
            local output
            output=$(taos -f "$file" -p"${TAOS_ROOT_PASSWORD}" 2>&1  >/dev/null)
            local exit_code=$?
            set -e
            if [ $exit_code -eq 0 ]; then
                log_info "    ✓ Success"
                success=1
                break
            fi
            if echo "$output" | grep -q "DB error"; then
                if [ $attempt -lt $max_retries ]; then
                    log_info "    ⚠️  Retry $attempt/$max_retries"
                    sleep 2
                else
                    log_info "    ❌ Failed after $max_retries attempts"
                    return 1
                fi
            else
                log_info "    ✓ Completed (with warnings)"
                success=1
                break
            fi
        done
        [ $success -eq 0 ] && return 1
    done
    if [ $has_files -eq 1 ]; then
        log_info "✓ Initialization scripts completed"
    else
        log_info "ℹ️  No SQL files found in $INITDB_DIR"
    fi
    touch "$flag_file"
}

# Optional initialization runs in the background and is excluded from PIDS.
initialize_node() {
    trap - EXIT
    local node=$1 node_deadline=$((SECONDS + 30)) output='' result
    shift
    while (( SECONDS < node_deadline )); do
        if output=$("$@" 2>&1); then
            [ -z "$output" ] || printf '%s\n' "$output"
            return 0
        else
            result=$?
        fi
        [ "$result" -ne 2 ] || break
        sleep 1
    done
    log_info "⚠️  $node initialization failed: ${output:-no response}; continuing without it"
    return 0
}

node_cli() {
    local remaining=$(( ${node_deadline:-$((SECONDS + 10))} - SECONDS ))
    (( remaining > 0 )) || return 1
    (( remaining <= 10 )) || remaining=10
    timeout --kill-after=1s "${remaining}s" taos -p"${TAOS_ROOT_PASSWORD}" -h "$FIRST_EP_HOST" -P "$FIRST_EP_PORT" "$@"
}

ready_dnode_id() {
    local query=$1 output
    if ! output=$(node_cli -s "$query" 2>&1) || ! grep -q '^Query OK,' <<< "$output"; then
        printf '%s\n' "${output:-DNODE query returned no response}" >&2
        return 1
    fi
    printf '%s\n' "$output" | awk -F '|' '/^[[:space:]]*[0-9]+[[:space:]]*\|/ {gsub(/[[:space:]]/, "", $1); print $1; exit}'
}

# Bootstrap one query node only when the cluster has none. Preserve operator topology.
create_qnode_if_needed() {
    local daemon_version
    daemon_version=$(timeout --kill-after=1s 2s taosd -V 2>&1) || { echo 'Error: cannot detect TDengine edition' >&2; return 1; }
    if printf '%s\n' "$daemon_version" | grep -Eqi 'version:[[:space:]]+[^[:space:]]+\.community([[:space:]]|$)'; then
        log_info 'Community edition: skipping QNODE initialization'
        return 0
    fi
    if ! printf '%s\n' "$daemon_version" | grep -Eqi 'version:[[:space:]]+[^[:space:]]+\.enterprise([[:space:]]|$)'; then
        echo 'Error: cannot detect TDengine edition from taosd -V' >&2
        return 2
    fi
    local output dnode_id
    if ! output=$(node_cli -s 'SHOW QNODES;' 2>&1) || ! grep -Eq '^Query OK, [0-9]+ row\(s\)' <<< "$output"; then
        printf 'Cannot read QNODE metadata: %s\n' "${output:-no response}" >&2
        return 1
    fi
    if ! grep -Eq '^Query OK, 0 row\(s\)' <<< "$output"; then
        return 0
    fi
    dnode_id=$(ready_dnode_id "SELECT id FROM information_schema.ins_dnodes WHERE status = 'ready' ORDER BY id LIMIT 1;") || return 1
    case "$dnode_id" in ''|*[!0-9]*) echo "Error: no ready DNODE for QNODE" >&2; return 1 ;; esac
    # A concurrent bootstrap may have created it; the metadata check is authoritative.
    local creation
    creation=$(node_cli -s "CREATE QNODE ON DNODE $dnode_id;" 2>&1) || true
    if ! output=$(node_cli -s 'SHOW QNODES;' 2>&1) || ! grep -Eq '^Query OK, [1-9][0-9]* row\(s\)' <<< "$output"; then
        printf 'QNODE creation could not be verified: %s\n%s\n' "$creation" "$output" >&2
        return 1
    fi
    echo "QNODE is available"
}

create_snode() {
    local output dnode_id
    dnode_id=$(ready_dnode_id "SELECT id FROM information_schema.ins_dnodes WHERE id = 1 AND status = 'ready';") || return 1
    if [ "$dnode_id" != 1 ]; then
        echo 'No ready DNODE 1 for SNODE' >&2
        return 1
    fi
    output=$(node_cli -s 'CREATE SNODE ON DNODE 1;' 2>&1) || true
    if printf '%s\n' "$output" | grep -q '^Create OK'; then
        log_info "✓ Snode created"
        return 0
    fi
    if echo "$output" | grep -qi "only one snode\|already exists"; then
        log_info "✓ Snode already exists"
        return 0
    fi
    printf '%s\n' "${output:-SNODE creation produced no result}" >&2
    return 1
}

xnode_exists() {
    local xnode_url="$1"
    local xnodes
    # Compare the complete URL; the CLI's default width truncates long FQDNs.
    if xnodes=$(node_cli -w 1024 \
        -s "show xnodes where url='$xnode_url';" 2>&1); then
        :
    else
        return 2
    fi
    if ! grep -Eq '^Query OK, [0-9]+ row\(s\)' <<< "$xnodes"; then
        return 2
    fi
    printf '%s\n' "$xnodes" | awk -F '|' -v target="$xnode_url" '
        NF >= 2 {
            url = $2
            gsub(/^[[:space:]]+|[[:space:]]+$/, "", url)
            if (url == target) found = 1
        }
        END { exit !found }
    '
}

is_retryable_xnode_registration_error() {
    local output="$1"
    printf '%s\n' "$output" | grep -Eqi \
        'DB error:.*\[0x(8000000B|80000019|80000020|80000021|80000023|80000024|80000130|800003D3|800003D5|800003D7|80000903|8000090C|80000911|80000914|80008009|80008016)\]'
}

create_xnode() {
    local daemon_version grpc_address grpc_port xnode_url output query_code error_code
    daemon_version=$(timeout --kill-after=1s 2s taosd -V 2>&1) || return 1
    if printf '%s\n' "$daemon_version" | grep -Eq 'version:[[:space:]]+3\.3\.6\.'; then
        log_info 'Skipping XNODE registration for TDengine 3.3.6'
        return 0
    fi

    # TAOSX_GRPC can list multiple listeners with the same port.
    grpc_address=${TAOSX_GRPC:-0.0.0.0:6055}
    grpc_address=${grpc_address%%,*}
    grpc_port=${grpc_address##*:}
    xnode_url="$FQDN:$grpc_port"
    if xnode_exists "$xnode_url"; then
        log_info "✓ Xnode already exists."
        return 0
    else
        query_code=$?
    fi
    if [ "$query_code" -ne 1 ]; then
        echo "Could not query XNODE metadata at $FIRST_EP_HOST:$FIRST_EP_PORT"
        return 1
    fi
    # CREATE XNODE checks the advertised taosX endpoint from xnoded. A local
    # TCP probe cannot verify that connection or the gRPC handshake.
    local password_escaped="${TAOS_ROOT_PASSWORD//\'/\'\\\'\'}"
    output=$(node_cli -s "CREATE XNODE '$xnode_url' USER root PASS '$password_escaped';" 2>&1) || true
    if xnode_exists "$xnode_url"; then
        log_info "✓ Xnode was created."
        return 0
    fi
    error_code=$(printf '%s\n' "$output" | sed -nE 's/^DB error:.*\[(0x[[:xdigit:]]+)\].*/\1/p')
    echo "XNODE registration at $xnode_url could not be verified${error_code:+ ($error_code)}"
    if [ -n "$error_code" ] && ! is_retryable_xnode_registration_error "$output"; then
        return 2
    fi
    return 1
}

join_cluster() {
    log_info "→ Joining cluster as secondary node..."
    retry_times=24
    for i in $(seq 1 ${retry_times}); do
        set +e
        output=$(taos -p"${TAOS_ROOT_PASSWORD}" -h "$FIRST_EP_HOST" -P "$FIRST_EP_PORT" \
            -s "CREATE DNODE '$FQDN:$SERVER_PORT';" 2>&1)
        local exit_code=$?
        log_info "join cluster output:${output}, exit:$exit_code"
        set -e
        if [ $exit_code -eq 0 ]; then
            log_info "✓ Dnode created,successfully joined cluster"
            return 0
        fi
        if echo "$output" | grep -qi "already exists\|duplicate"; then
            log_info "✓ Already in cluster"
            return 0
        fi
        log_info "  Retry joining cluster... ($i/${retry_times})"
        sleep 5
    done
    log_info "❌ Failed to join cluster (exit code: $exit_code)"
    return 1
}

start_components() {
    log_info "→ Starting components..."
    if [ "$DISABLE_ADAPTER" = "0" ] && command -v taosadapter >/dev/null 2>&1; then
        log_info "  Starting taosadapter..."
        taosadapter &
        TAOSADAPTER_PID=$!
        PIDS="$PIDS $TAOSADAPTER_PID"
        
        for i in $(seq 1 20); do
            check_managed_processes || exit 1
            if curl -sf http://localhost:6041/metrics >/dev/null 2>&1; then
                log_info "  ✓ taosadapter ready"
                break
            fi
            sleep 0.5
        done
    fi
    if [ "$DISABLE_KEEPER" = "0" ] && command -v taoskeeper >/dev/null 2>&1; then
        sleep 3
        log_info "  Starting taoskeeper..."
        taoskeeper &
        TAOSKEEPER_PID=$!
        PIDS="$PIDS $TAOSKEEPER_PID"
        # sleep longer to allow taoskeeper to initialize, then check success
        sleep 2
        for i in $(seq 1 60); do
            check_managed_processes || exit 1
            if curl -sf http://localhost:6043/metrics >/dev/null 2>&1; then
                log_info "  ✓ taoskeeper ready"
                break
            fi
            sleep 0.5
        done
    fi
    if [ "$DISABLE_TAOSX" = "0" ] && command -v taosx >/dev/null 2>&1; then
        log_info "  Starting taosx..."
        taosx serve &
        TAOSX_PID=$!
        PIDS="$PIDS $TAOSX_PID"
        if [ "$IS_INITIALIZED" -eq 0 ]; then
            initialize_node XNODE create_xnode &
        fi
    fi
    if [ "$DISABLE_EXPLORER" = "0" ] && command -v taos-explorer >/dev/null 2>&1; then
        log_info "  Starting taos-explorer..."
        taos-explorer &
        TAOSEXPLORER_PID=$!
        PIDS="$PIDS $TAOSEXPLORER_PID"
        for i in $(seq 1 20); do
            check_managed_processes || exit 1
            if curl -sf http://localhost:6060/metrics >/dev/null 2>&1; then
                log_info "  ✓ taos-explorer ready"
                break
            fi
            sleep 0.5
        done
    fi
    log_info "✓ Components started"

}

set_taoskeeper_password() {
    set +e
    taos -ptaosdata -s 'SELECT 1' >/dev/null 2>&1
    pwd_ok=$?
    set -e

    if [ $pwd_ok -eq 0 ]; then
        log_info "→ Setting taoskeeper password for default..."
        export TAOS_KEEPER_TDENGINE_PASSWORD="taosdata"
    else
        log_info "→ Setting taoskeeper password for custom password..."
        export TAOS_KEEPER_TDENGINE_PASSWORD="${TAOS_ROOT_PASSWORD}"
    fi
}

start_taosd() {
    local primary=0 pending="$DATA_DIR/.docker-root-pending"
    if [ "$IS_SINGLE_NODE" -eq 1 ] || [ "$IS_MASTER" -eq 1 ]; then
        primary=1
    fi
    if [ "$IS_INITIALIZED" -eq 0 ] && [ "$primary" -eq 1 ]; then
        mkdir -p "$DATA_DIR"
        touch "$pending"
    fi
    taosd &
    TAOSD_PID=$!
    PIDS="$PIDS $TAOSD_PID"
    if [ "$IS_INITIALIZED" -eq 1 ]; then
        log_info "→ Restarting existing instance"
        set_taoskeeper_password
        return 0
    fi
    if [ "$primary" -eq 0 ]; then
        wait_service_ready || exit 1
        join_cluster || exit 1
        return 0
    fi

    log_info "→ First-time initialization"
    change_root_password || exit 1
    rm -f "$pending"
    # Give user SQL that creates streams the original first SNODE attempt.
    # Any retries run alongside startup, outside service supervision.
    if ! compgen -G "${INITDB_DIR}*.sql" >/dev/null || ! create_snode; then
        initialize_node SNODE create_snode &
    fi
    initialize_node QNODE create_qnode_if_needed &
    run_init_scripts || exit 1
}

main() {
    init_env_vars
    if [ -n "${TAOS_ORACLE_CLIENT:-}" ]; then
        taos-fq-client --install-dir /usr/local oracle use "$TAOS_ORACLE_CLIENT"
        # The image relocates private libraries into its loader-cache directory.
        # Refresh only inside the image, after changing the selected aliases.
        ldconfig
    fi
    read_taosd_config
    core_dump_config
    detect_node_role
    detect_initialization_status
    show_startup_info
    support_custom_commands "$@"
    if [ "$DISABLE_TAOSD" = "0" ]; then
        start_taosd
    fi
    start_components
    if [ -z "$PIDS" ]; then
        log_info "❌ No TDengine services were started; exiting"
        exit 1
    fi

    # Every process in PIDS is a long-running service owned by this container.
    # If any service exits, fail the whole container to avoid a partially
    # available state and let the configured restart policy recover it.
    log_info "All services started, watching child processes: $PIDS"
    while true; do
        if ! check_managed_processes; then
            log_info "Shutting container down so Docker can restart it"
            sleep 1
            exit 1
        fi
        sleep 2
    done
}

main "$@"
