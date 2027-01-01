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

function usage() {
    echo "$0"
    echo -e "\t -m vm config file"
    echo -e "\t -t task file"
    echo -e "\t -b branch"
    echo -e "\t -l log dir"
    echo -e "\t -e enterprise edition"
    echo -e "\t -o default timeout value"
    echo -e "\t -w log web server"
    echo -e "\t -h help"
}

# cases.task keeps the command in the last column, and that command may itself
# contain commas (FQ_REQUIRED_SERVICES=mysql,pg). tsdb splits with a limit of
# 4 so the command stays intact; cut -f5 would keep only the text before the
# first comma.
#
# A CASE_TIMEOUT=<seconds> prefix is the per-case timeout, not a program name.
# tsdb's run_case_in_slot strips it and applies it with timeout(1). Leaving it
# in -c makes run_case.sh try to execute a binary named CASE_TIMEOUT=1800.
prepare_coverage_case_cmd() {
    local cmd="$1"
    local timeout=""
    if [[ "${cmd}" =~ ^CASE_TIMEOUT=([0-9]+)[[:space:]]+ ]]; then
        timeout="${BASH_REMATCH[1]}"
        cmd="${cmd#CASE_TIMEOUT=${timeout} }"
    fi
    # Keep pytest's timeout inside the container budget, including time for
    # sanitizer teardown. Match whole tasks only, not individual node selectors.
    if [[ -z "$timeout" && "$cmd" != *--timeout* ]]; then
        case "$cmd" in
            *"pytest cases/09-DataQuerying/08-SubQuery/test_quantified_sub2.py"|\
            *"pytest cases/09-DataQuerying/08-SubQuery/test_scalar_sub1.py"|\
            *"pytest cases/03-Tables/03-PrimaryKey/test_primary_key_insert.py"|\
            *"pytest cases/04-SuperTables/03-Alter/test_stable_alter_basic.py"|\
            *"pytest cases/04-SuperTables/03-Alter/test_stable_rename_column.py"|\
            *"pytest cases/05-VirtualTables/04-Query/03-ExtSource/test_vtable_query_ext_source_runtime_libs.py")
                timeout=2700
                cmd+=" --timeout=2400"
                ;;
        esac
    elif [[ "$timeout" == 2400 && "$cmd" == 'pytest --timeout=2400 cases/81-Tools/03-Benchmark/test_benchmark_basic.py' ]]; then
        timeout=5700
        cmd="${cmd/--timeout=2400/--timeout=5400}"
    fi
    printf '%s\n' "${timeout}"
    printf '%s\n' "${cmd}"
}

ent=0
while getopts "m:t:b:l:o:w:eh" opt; do
    case $opt in
    m)
        config_file=$OPTARG
        ;;
    t)
        t_file=$OPTARG
        ;;
    b)
        branch=$OPTARG
        ;;
    l)
        log_dir=$OPTARG
        ;;
    e)
        ent=1
        ;;
    o)
        timeout_param="-o $OPTARG"
        ;;
    w)
        web_server=$OPTARG
        ;;
    h)
        usage
        exit 0
        ;;
    \?)
        echo "Invalid option: -$OPTARG"
        usage
        exit 0
        ;;
    esac
done
#config_file=$1
if [ -z "$config_file" ]; then
    usage
    exit 1
fi
if [ ! -f "$config_file" ]; then
    echo "$config_file not found"
    usage
    exit 1
fi
#t_file=$2
if [ -z "$t_file" ]; then
    usage
    exit 1
fi
if [ ! -f "$t_file" ]; then
    echo "$t_file not found"
    usage
    exit 1
fi


date_tag=$(date +%Y%m%d-%H%M%S)
test_log_dir=${branch}_${date_tag}
if [ -z "$log_dir" ]; then
    log_dir="log/${test_log_dir}"
else
    log_dir="$log_dir/${test_log_dir}"
fi

hosts=()
usernames=()
passwords=()
workdirs=()
threads=()


i=0
while [ $i -lt 1 ]; do
    host=$(jq .[$i].host "$config_file")
    if [ "$host" = "null" ]; then
        break
    fi
    username=$(jq .[$i].username "$config_file")
    if [ "$username" = "null" ]; then
        break
    fi
    password=$(jq .[$i].password "$config_file")
    if [ "$password" = "null" ]; then
        password=""
    fi
    workdir=$(jq .[$i].workdir "$config_file")
    if [ "$workdir" = "null" ]; then
        break
    fi
    thread=$(jq .[$i].thread "$config_file")
    if [ "$thread" = "null" ]; then
        break
    fi
    hosts[i]=$(echo "$host" | sed 's/\"$//' | sed 's/^\"//')
    usernames[i]=$(echo "$username" | sed 's/\"$//' | sed 's/^\"//')
    passwords[i]=$(echo "$password" | sed 's/\"$//' | sed 's/^\"//')
    workdirs[i]=$(echo "$workdir" | sed 's/\"$//' | sed 's/^\"//')
    threads[i]=$thread
    i=$((i + 1))
done

function prepare_cases() {
    {
        # 1. 有数字的行按数字逆序排序
        grep "^[0-9]" "$t_file" | sort -nr
        # 2. 无数字且非注释且非空的行保持原顺序
        grep -v "^[0-9]" "$t_file" | grep -v "^#" | grep -v "^$"
    } > "$task_file"
    echo "" >>"$task_file"
    local i=0
    while [ $i -lt "$1" ]; do
        echo "%%FINISHED%%" >>"$task_file"
        i=$((i + 1))
    done
}

# 判断是否本地host。hostname -I 的第一个地址会随 docker 网桥变化，
# 只比较第一个会把本机 IP 判成远程，然后 ssh 回自己。
function is_local_host() {
    local check_host="$1"
    local candidate
    if [[ -z "$check_host" || "$check_host" == "127.0.0.1" || "$check_host" == "localhost" || "$check_host" == "::1" ]]; then
        return 0
    fi
    if [[ "$check_host" == "$(hostname 2>/dev/null)" || "$check_host" == "$(hostname -s 2>/dev/null)" ]]; then
        return 0
    fi
    local -a local_addrs=()
    local addr_line addr
    addr_line="$(hostname -I 2>/dev/null)"
    # shellcheck disable=SC2206
    local_addrs+=($addr_line)
    if command -v ip >/dev/null 2>&1; then
        while read -r addr; do
            [[ -n "$addr" ]] && local_addrs+=("$addr")
        done < <(ip -o addr show 2>/dev/null | awk '{print $4}' | cut -d/ -f1)
    fi
    for candidate in "${local_addrs[@]}"; do
        if [[ "$check_host" == "$candidate" ]]; then
            return 0
        fi
    done
    return 1
}

function get_remote_ssh_command() {
    local index=$1
    if [ -z "${passwords[index]}" ]; then
        echo "ssh -o StrictHostKeyChecking=no ${usernames[index]}@${hosts[index]}"
    else
        echo "sshpass -p ${passwords[index]} ssh -o StrictHostKeyChecking=no ${usernames[index]}@${hosts[index]}"
    fi
}

function get_remote_scp_command() {
    local index=$1
    if [ -z "${passwords[index]}" ]; then
        echo "scp -o StrictHostKeyChecking=no -r ${usernames[index]}@${hosts[index]}"
    else
        echo "sshpass -p ${passwords[index]} scp -o StrictHostKeyChecking=no -r ${usernames[index]}@${hosts[index]}"
    fi
}

function collect_coverage_data() {
    local index=$1
    local thread_no=$2
    local case_file=$3
    local log_dir=$4
    local status=$5

    # echo "收集覆盖率信息: ${case_file} (${status})"

    # 创建覆盖率数据目录
    local base_coverage_dir="${log_dir}/${case_file}.coverage"
    local coverage_dir="$base_coverage_dir"
    local counter=0

    # 避免目录冲突
    while [ -d "$coverage_dir" ]; do
        coverage_dir="${log_dir}/${case_file}.${counter}.coverage"
        ((counter++))
    done

    mkdir -p "$coverage_dir"

    # 从容器中复制已生成的覆盖率信息文件
    local remote_coverage_dir="${workdirs[index]}/tmp/thread_volume/${thread_no}/coverage_info"
    local scpcmd=""
    local ssh_script=""

    if ! is_local_host "${hosts[index]}"; then
        scpcmd=$(get_remote_scp_command "$index")
        ssh_script=$(get_remote_ssh_command "$index")

        # 检查远程覆盖率目录是否存在
        local check_cmd="${ssh_script} \"[ -d ${remote_coverage_dir} ] && echo 'exists' || echo 'not_exists'\""
        local dir_status=$(bash -c "$check_cmd" 2>/dev/null | tail -1)

        if [ "$dir_status" = "exists" ]; then
            echo "从远程复制覆盖率信息文件..."

            # 复制所有 .info 文件
            local copy_cmd="$scpcmd:${remote_coverage_dir}/*.info ${coverage_dir}/ 2>/dev/null || true"
            bash -c "$copy_cmd"

            # 复制索引文件
            local copy_index_cmd="$scpcmd:${remote_coverage_dir}/coverage_files.list ${coverage_dir}/ 2>/dev/null || true"
            bash -c "$copy_index_cmd"

            # 清理远程文件
            local cleanup_cmd="${ssh_script} \"rm -rf ${remote_coverage_dir}\""
            bash -c "$cleanup_cmd" 2>/dev/null
        else
            echo "远程覆盖率目录不存在: $remote_coverage_dir"
        fi
    else
        # 本地处理
        if [ -d "$remote_coverage_dir" ]; then
            # echo "复制本地覆盖率信息文件..."
            cp -f "$remote_coverage_dir"/*.info "$coverage_dir"/ 2>/dev/null || true
            cp -f "$remote_coverage_dir"/coverage_files.list "$coverage_dir"/ 2>/dev/null || true

            # 清理本地临时文件
            rm -rf "$remote_coverage_dir"
        else
            echo "本地覆盖率目录不存在: $remote_coverage_dir"
        fi
    fi

    # 检查收集到的文件
    local collected_info_files=$(find "$coverage_dir" -name "*.info" -type f 2>/dev/null | wc -l)

    if [ "$collected_info_files" -gt 0 ]; then
        # echo "成功收集 $collected_info_files 个覆盖率信息文件:"
        find "$coverage_dir" -name "*.info" -type f | while read -r info_file; do
            local file_size=$(stat -c%s "$info_file" 2>/dev/null || echo "0")
            local file_lines=$(wc -l < "$info_file" 2>/dev/null || echo "0")
            echo "  $(basename "$info_file"): $file_size 字节, $file_lines 行"
        done

        # 记录到日志
        echo "Coverage info files collected: $collected_info_files" >> "${log_dir}/${case_file}.txt"
        echo "覆盖率信息已保存到: $coverage_dir"
    else
        echo "警告: 未收集到任何覆盖率信息文件"
        # 记录警告到日志
        echo "Warning: No coverage info files collected" >> "${log_dir}/${case_file}.txt"
    fi
}

function transfer_debug_dirs() {
    # Skip when only local host
    if [ ${#hosts[@]} -le 1 ]; then
        return 0
    fi

    local i=0
    while [ $i -lt ${#hosts[*]} ]; do
        if is_local_host "${hosts[i]}"; then
            local_work_dir="${workdirs[i]}"
            break
        fi
        i=$((i + 1))
    done

    cd "$local_work_dir" || return 1
    rm -rf debug.tar.gz
    # Oracle runtimes live outside build/lib; keep their relative layout.
    local runtime_dirs=()
    local runtime_dir
    for runtime_dir in debugSan/build/driver debugNoSan/build/driver; do
        if [ -d "$runtime_dir" ]; then
            runtime_dirs+=("$runtime_dir")
        fi
    done
    tar -czf debug.tar.gz \
        debugSan/build/bin/taos* \
        debugSan/build/bin/tmq_* \
        debugSan/build/bin/sml_test \
        debugSan/build/bin/get_db_name_test \
        debugSan/build/bin/replay_test \
        debugSan/build/bin/varbinary_test \
        debugSan/build/bin/write_raw_block_test \
        debugSan/build/lib/*.so* \
        debugSan/build/share \
        debugSan/build/include \
        debugNoSan/build/bin/taos* \
        debugNoSan/build/bin/tmq_* \
        debugNoSan/build/bin/sml_test \
        debugNoSan/build/bin/get_db_name_test \
        debugNoSan/build/bin/replay_test \
        debugNoSan/build/bin/varbinary_test \
        debugNoSan/build/bin/write_raw_block_test \
        debugNoSan/build/lib/*.so* \
        debugNoSan/build/share \
        debugNoSan/build/include \
        "${runtime_dirs[@]}"

    local index=0
    while [ $index -lt ${#hosts[*]} ]; do
        if ! is_local_host "${hosts[index]}"; then
            # remove remote debug dir if exists
            remote_cmd=$(get_remote_ssh_command "$index")
            bash -c "${remote_cmd} rm -rf '${workdirs[index]}/debugSan'"
            bash -c "${remote_cmd} rm -rf '${workdirs[index]}/debugNoSan'"
            # transfer debug.tar.gz to remote
            if [ -n "${passwords[index]}" ]; then
                sshpass -p "${passwords[index]}" scp -o StrictHostKeyChecking=no -r debug.tar.gz "${usernames[index]}@${hosts[index]}:${workdirs[index]}/debug.tar.gz"
            else
                scp -o StrictHostKeyChecking=no -r debug.tar.gz "${usernames[index]}@${hosts[index]}:${workdirs[index]}/debug.tar.gz"
            fi
            # untar debug.tar.gz to remote
            bash -c "${remote_cmd} \"tar -xzf '${workdirs[index]}/debug.tar.gz' -C '${workdirs[index]}' && rm -rf '${workdirs[index]}/debug.tar.gz'\""
        fi
        index=$((index + 1))
    done

    rm -rf debug.tar.gz
}
function clean_tmp() {
    local index=$1
    local cmd=""
    if is_local_host "${hosts[index]}"; then
        cmd="rm -rf ${workdirs[index]}/tmp"
    else
        local ssh_script=""
        ssh_script=$(get_remote_ssh_command "$index")
        cmd="${ssh_script} rm -rf ${workdirs[index]}/tmp"
    fi
    $cmd
}

function run_thread() {
    local index=$1
    local thread_no=$2
    local runcase_script=""
    if ! is_local_host "${hosts[index]}"; then
        runcase_script=$(get_remote_ssh_command "$index")
    fi
    local count=0
    # Pass arguments to the container script directly. Embedding them in
    # `bash -c "$cmd"` drops -w/-d/-c/-t when the command string is reparsed,
    # and the script then exits 1 from usage() before the case starts.
    local coverage_script="${workdirs[index]}/TDengine/test/ci/cov/run_coverage_container_internal.sh"
    if [ "$ent" -ne 0 ]; then
        coverage_script="${workdirs[index]}/TDinternal/community/test/ci/cov/run_coverage_container_internal.sh"
    fi

    # Per-thread gcda directory. The container script publishes it as
    # GCOV_PREFIX; setting the variable on this host process does not enter
    # the container.
    local gcov_output_dir="${workdirs[index]}/tmp/thread_volume/$thread_no/gcov_data"
    local cmd=""
    if ! is_local_host "${hosts[index]}"; then
        cmd="${runcase_script} \"mkdir -p ${gcov_output_dir}\""
    else
        cmd="mkdir -p ${gcov_output_dir}"
    fi
    bash -c "$cmd"

    while true; do
        local line
        line=$(flock -x "$lock_file" -c "head -n1 $task_file;sed -i \"1d\" $task_file")
        if [ "x$line" = "x%%FINISHED%%" ]; then
            break
        fi
        if [ -z "$line" ]; then
            continue
        fi
        if echo "$line" | grep -q "^#"; then
            continue
        fi
        local case_redo_time
        case_redo_time=$(echo "$line" | cut -d, -f2)
        if [ -z "$case_redo_time" ]; then
            case_redo_time=2 # ${DEFAULT_RETRY_TIME:-1}
        fi
        local case_build_san
        case_build_san=$(echo "$line" | cut -d, -f3)
        if [ "${case_build_san}" == "y" ]; then
            case_build_san="y"
            DEBUGPATH="debugSan"
        elif [[ "${case_build_san}" == "n" ]] || [[ "${case_build_san}" == "" ]]; then
            case_build_san="n"
            DEBUGPATH="debugNoSan"
        else
            usage
            exit 1
        fi
        local exec_dir
        exec_dir=$(echo "$line" | cut -d, -f4)
        local case_cmd
        case_cmd=$(echo "$line" | cut -d, -f5-)
        local case_level_timeout=""
        local _parsed_timeout=""
        local _parsed_cmd=""
        mapfile -t _parsed_case_cmd < <(prepare_coverage_case_cmd "${case_cmd}")
        _parsed_timeout="${_parsed_case_cmd[0]:-}"
        _parsed_cmd="${_parsed_case_cmd[1]:-}"
        if [ -n "${_parsed_cmd}" ]; then
            case_cmd="${_parsed_cmd}"
            case_level_timeout="${_parsed_timeout}"
        fi
        local case_file=""
        # get the docs-examples test case from cases.task file
        if echo "$case_cmd" | grep -q "\.sh"; then
            case_file=$(echo "$case_cmd" | grep -o ".*\.sh" | awk '{print $NF}')
        fi

        # pytest.sh may be prefixed by "env FQ_REQUIRED_SERVICES=...".
        if echo "$case_cmd" | grep -q "pytest.sh"; then
            case_file=$(echo "$case_cmd" | grep -o ".*\.py" | awk '{print $NF}')
        fi

        # get python cases from cases.task file without asan or sim cases
        if echo "$case_cmd" | grep -q "^pytest"; then
            # get python cases from cases.task file without asan
            if [[ $case_cmd == *".py"* ]]; then
                case_file=$(echo "$case_cmd" | grep -o ".*\.py" | awk '{print $NF}')
            fi
            # get sim cases from cases.task file
            if [[ $case_cmd == *"--tsim"* ]]; then
                case_file=$(echo "$case_cmd" | grep -oP '(?<=--tsim=)[^ ]+')
            fi
        fi

        # if echo "$case_cmd" | grep -q "^python3"; then
        #     case_file=$(echo "$case_cmd" | grep -o ".*\.py" | awk '{print $NF}')
        # fi

        # get sim cases from cases.task file
        # if echo "$case_cmd" | grep -q "^pytest"; then
        #     # case_file=$(echo "$case_cmd" | grep -o ".*\.sim" | awk '{print $NF}')
        #     case_file=$(echo "$case_cmd" | grep -oP '(?<=--tsim=)[^ ]+')
        # fi
        if [ -z "$case_file" ]; then
            case_file=$(echo "$case_cmd" | awk '{print $NF}')
        fi
        if [ -z "$case_file" ]; then
            continue
        fi
        if [ "$exec_dir" == "." ]; then
            case_sql_file="${case_file}.sql"
            case_file="${case_file}.${index}.${thread_no}.${count}"
        else
            case_sql_file="${exec_dir}/${case_file}.sql"
            case_file="${exec_dir}/${case_file}.${index}.${thread_no}.${count}"
        fi
        count=$((count + 1))
        local case_path
        case_path=$(dirname "$case_file")
        if [ -n "$case_path" ]; then
            mkdir -p "$log_dir"/"$case_path"
        fi

        local -a coverage_args=()
        if [ "$ent" -ne 0 ]; then
            coverage_args+=(-e)
        fi
        coverage_args+=(-w "${workdirs[index]}" -d "${exec_dir}" -c "${case_cmd}" -t "${thread_no}" -s "${case_build_san}")
        if [ -n "${case_level_timeout}" ]; then
            coverage_args+=(-o "${case_level_timeout}")
        elif [ -n "${timeout_param:-}" ]; then
            # shellcheck disable=SC2206
            local -a timeout_args=(${timeout_param})
            coverage_args+=("${timeout_args[@]}")
        fi
        local ret=0
        local redo_count=1
        local case_log_file=$log_dir/${case_file}.txt
        start_time=$(date +%s)
        local case_index
        case_index=$(flock -x "$lock_file" -c "sh -c \"echo \$(( \$( cat $index_file ) + 1 )) | tee $index_file\"")
        case_index=$(printf "%5d" "$case_index")
        local case_info
        case_info=$(echo "$line" | cut -d, -f3-)
        while [ ${redo_count} -le "$case_redo_time" ]; do
            if [ -f "$case_log_file" ]; then
                cp "$case_log_file" "$log_dir"/"$case_file".${redo_count}.redotxt
            fi
            echo "${hosts[index]}-${thread_no} order:${count}, redo:${redo_count} task:${line}" >"$case_log_file"
            local current_time
            current_time=$(date "+%Y-%m-%d %H:%M:%S")
            echo -e "$case_index \e[33m START >>>>> \e[0m ${case_info} \e[33m[$current_time]\e[0m"
            echo "$current_time" >>"$case_log_file"
            echo "coverage argv: ${coverage_script} ${coverage_args[*]}" >>"$case_log_file"
            local real_start_time
            real_start_time=$(date +%s)
            if ! is_local_host "${hosts[index]}"; then
                local remote_cmd
                remote_cmd=$(get_remote_ssh_command "$index")
                local quoted_args
                quoted_args=$(printf '%q ' "${coverage_args[@]}")
                ${remote_cmd} "$(printf '%q' "${coverage_script}") ${quoted_args}" >>"$case_log_file" 2>&1
            else
                bash "${coverage_script}" "${coverage_args[@]}" >>"$case_log_file" 2>&1
            fi
            ret=$?
            local real_end_time
            real_end_time=$(date +%s)
            local time_elapsed
            time_elapsed=$((real_end_time - real_start_time))
            echo "execute time: ${time_elapsed}s" >>"$case_log_file"
            current_time=$(date "+%Y-%m-%d %H:%M:%S")
            echo "${hosts[index]} $current_time exit code:${ret}" >>"$case_log_file"
            if [ $ret -eq 0 ]; then
                break
            fi
            redo=0
            if [ $ret -eq 124 ]; then
                redo=1
            fi
            if grep -q "wait too long for taosd start" "$case_log_file"; then
                redo=1
            fi
            if grep -q "kex_exchange_identification: Connection closed by remote host" "$case_log_file"; then
                redo=1
            fi
            if grep -q "ssh_exchange_identification: Connection closed by remote host" "$case_log_file"; then
                redo=1
            fi
            if grep -q "kex_exchange_identification: read: Connection reset by peer" "$case_log_file"; then
                redo=1
            fi
            if grep -q "Database not ready" "$case_log_file"; then
                redo=1
            fi
            if grep -q "Unable to establish connection" "$case_log_file"; then
                redo=1
            fi
            if grep -q "Sync leader is restoring" "$case_log_file"; then
                redo=1
            fi
            if grep -q "Operation timeout" "$case_log_file"; then
                redo=1
            fi
            if grep -q "Database in creating" "$case_log_file"; then
                redo=1
            fi
            if grep -q "did not become ready" "$case_log_file"; then
                redo=1
            fi
            if grep -q "split transaction not finished" "$case_log_file"; then
                redo=1
            fi
            # tsdb-ci retries a federated case whose database lease never
            # reached pytest. Coverage talks to the runner directly, so treat
            # the same prepare failure as retryable.
            if grep -q "did not become queryable in time" "$case_log_file"; then
                redo=1
            fi
            if grep -q '"prepare_failed_s"' "$case_log_file"; then
                redo=1
            fi
            if [ $redo -eq 0 ]; then
                break
            fi
            redo_count=$((redo_count + 1))
        done
        end_time=$(date +%s)
        echo >>"$case_log_file"
        total_time=$((end_time - start_time))
        echo "${hosts[index]} total time: ${total_time}s" >>"$case_log_file"
        # echo "$thread_no ${line} DONE"

        local scpcmd=""
        local allure_report_results="${workdirs[index]}/tmp/thread_volume/$thread_no/allure-results"
        if ! is_local_host "${hosts[index]}"; then
            scpcmd=$(get_remote_scp_command "$index")
            cmd="$scpcmd:${allure_report_results}/* $log_dir/allure-results/"
            bash -c "$cmd"
        else
            cmd="cp -rf ${allure_report_results}/* $log_dir/allure-results/"
            bash -c "$cmd"
        fi
        echo "Save allure report results to $log_dir/allure-results/ from ${allure_report_results} with cmd: $cmd"
        if [ $ret -eq 0 ]; then
            echo -e "$case_index \e[34m DONE  <<<<< \e[0m ${case_info} \e[34m[${total_time}s]\e[0m \e[32m success\e[0m"
            flock -x "$lock_file" -c "echo \"${case_info}|success|${total_time}\" >>${success_case_file}"

            collect_coverage_data "$index" "$thread_no" "$case_file" "$log_dir" "success"
        else
            if [ -n "${web_server}" ]; then
                flock -x "$lock_file" -c "echo -e \"${hosts[index]} ret:${ret} ${line}\n  ${web_server}/$test_log_dir/${case_file}.txt\" >>${failed_case_file}"
            else
                flock -x "$lock_file" -c "echo -e \"${hosts[index]} ret:${ret} ${line}\n  log file: ${case_log_file}\" >>${failed_case_file}"
            fi
            local remote_coredump_dir="${workdirs[index]}/tmp/thread_volume/$thread_no/coredump"
            if [ "$(ls -A ${remote_coredump_dir} 2>/dev/null)" ]; then
                mkdir -p "${log_dir}"/"${case_file}".coredump
                if ! is_local_host "${hosts[index]}"; then
                    cmd="$scpcmd:${remote_coredump_dir}/* $log_dir/${case_file}.coredump/"
                else
                    cmd="cp -rf ${remote_coredump_dir}/* $log_dir/${case_file}.coredump/"
                fi
                bash -c "$cmd" >/dev/null 2>&1 || true
            fi

            collect_coverage_data "$index" "$thread_no" "$case_file" "$log_dir" "failed"

            local corefile
            corefile=$(ls "$log_dir/${case_file}.coredump/" 2>/dev/null)
            echo -e "$case_index \e[34m DONE  <<<<< \e[0m ${case_info} \e[34m[${total_time}s]\e[0m \e[31m failed\e[0m"
            echo "=========================log============================"
            cat "$case_log_file"
            echo "====================================================="
            echo -e "\e[34m log file: $case_log_file \e[0m"
            if [ -n "${web_server}" ]; then
                echo "${web_server}/$test_log_dir/${case_file}.txt"
            fi
            if [ -n "$corefile" ]; then
                echo -e "\e[34m corefiles: $corefile \e[0m"
            fi
            local build_dir=$log_dir/build_${hosts[index]}
            local remote_build_dir="${workdirs[index]}/${DEBUGPATH}/build"
            local remote_unit_test_log_dir="${workdirs[index]}/${DEBUGPATH}/Testing/Temporary/"
            mkdir -p "$build_dir" >/dev/null 2>&1 || true
            if ! is_local_host "${hosts[index]}"; then
                cmd="$scpcmd:${remote_build_dir}/* ${build_dir}/"
                echo "$cmd"
                bash -c "$cmd" >/dev/null 2>&1 || true
                cmd="$scpcmd:${remote_unit_test_log_dir}/* ${build_dir}/"
                echo "$cmd"
                bash -c "$cmd" >/dev/null 2>&1 || true
            else
                cmd="cp -rf ${remote_build_dir}/* ${build_dir}/"
                echo "$cmd"
                bash -c "$cmd" >/dev/null 2>&1 || true
                cmd="cp -rf ${remote_unit_test_log_dir}/* ${build_dir}/"
                echo "$cmd"
                bash -c "$cmd" >/dev/null 2>&1 || true
            fi
            local remote_sim_dir="${workdirs[index]}/tmp/thread_volume/$thread_no"
            if ! is_local_host "${hosts[index]}"; then
                cmd="$runcase_script \"cd $remote_sim_dir; tar --exclude='*.sock*' -czf sim.tar.gz sim\""
            else
                cmd="cd $remote_sim_dir; tar --exclude='*.sock*' -czf sim.tar.gz sim"
            fi
            bash -c "$cmd" >/dev/null 2>&1 || true
            local remote_sim_tar="${workdirs[index]}/tmp/thread_volume/$thread_no/sim.tar.gz"
            local remote_case_sql_file="${workdirs[index]}/tmp/thread_volume/$thread_no/${case_sql_file}"
            if ! is_local_host "${hosts[index]}"; then
                cmd="$scpcmd:${remote_sim_tar} $log_dir/${case_file}.sim.tar.gz"
                bash -c "$cmd" >/dev/null 2>&1 || true
                if [ -f "$remote_case_sql_file" ]; then
                    cmd="$scpcmd:${remote_case_sql_file} $log_dir/${case_file}.sql"
                    bash -c "$cmd" >/dev/null 2>&1 || true
                fi
            else
                cmd="cp -f ${remote_sim_tar} $log_dir/${case_file}.sim.tar.gz"
                bash -c "$cmd" >/dev/null 2>&1 || true
                if [ -f "$remote_case_sql_file" ]; then
                    cmd="cp -f ${remote_case_sql_file} $log_dir/${case_file}.sql"
                    bash -c "$cmd" >/dev/null 2>&1 || true
                fi
            fi
            # # backup source code (disabled)
            # source_tar_dir=$log_dir/TDengine_${hosts[index]}
            # source_tar_file=TDengine.tar.gz
            # if [ $ent -ne 0 ]; then
            #     source_tar_dir=$log_dir/TDinternal_${hosts[index]}
            #     source_tar_file=TDinternal.tar.gz
            # fi
            # mkdir "$source_tar_dir" 2>/dev/null
            # if [ $? -eq 0 ]; then
            #     cmd="$scpcmd:${workdirs[index]}/$source_tar_file $source_tar_dir"
            # fi
        fi
    done
}

# echo "hosts: ${hosts[@]}"
# echo "usernames: ${usernames[@]}"
# echo "passwords: ${passwords[@]}"
# echo "workdirs: ${workdirs[@]}"
# echo "threads: ${threads[@]}"
# TODO: check host accessibility

i=0
while [ $i -lt ${#hosts[*]} ]; do
    clean_tmp $i &
    i=$((i + 1))
done
wait

mkdir -p "$log_dir"
rm -rf "${log_dir:?}"/*
mkdir "$log_dir/allure-results"
task_file=$log_dir/$$.task
lock_file=$log_dir/$$.lock
index_file=$log_dir/case_index.txt
stat_file=$log_dir/stat.txt
failed_case_file=$log_dir/failed.txt
success_case_file=$log_dir/success.txt

echo "0" >"$index_file"

i=0
j=0
while [ $i -lt ${#hosts[*]} ]; do
    j=$((j + threads[i]))
    i=$((i + 1))
done

# prepare cases
prepare_cases $j

# transfer debug dirs
echo "Transfer debug dirs...($(date))"
transfer_debug_dirs
echo "Transfer debug dirs done...($(date))"

i=0
while [ $i -lt ${#hosts[*]} ]; do
    j=0
    while [ $j -lt "${threads[i]}" ]; do
        run_thread $i $j &
        j=$((j + 1))
    done
    i=$((i + 1))
done

wait

rm -f "$lock_file"
rm -f "$task_file"

# docker ps -a|grep -v CONTAINER|awk '{print $1}'|xargs docker rm -f
echo "====================================================================="
echo "log dir: $log_dir"
total_cases=$(cat "$index_file")
failed_cases=0
if [ -f "$failed_case_file" ]; then
    if [ -n "$web_server" ]; then
        failed_cases=$(grep -c -v "$web_server" "$failed_case_file")
    else
        failed_cases=$(grep -c -v "log file:" "$failed_case_file")
    fi
fi
success_cases=$((total_cases - failed_cases))
echo "Total Cases: $total_cases" >"$stat_file"
echo "Successful:  $success_cases" >>"$stat_file"
echo "Failed:      $failed_cases" >>"$stat_file"
cat "$stat_file"

RET=0
i=1
if [ -f "${failed_case_file}" ]; then
    echo "====================================================="
    while read -r line; do
        if [ -n "${web_server}" ]; then

            if echo "$line" | grep -q "${web_server}"; then
                echo "    $line"
                continue
            fi
        else

            if echo "$line" | grep -q "log file:"; then
                echo "    $line"
                continue
            fi
        fi
        line=$(echo "$line" | cut -d, -f 3,4,5)
        echo -e "$i. $line \e[31m failed\e[0m" >&2
        i=$((i + 1))
    done <"${failed_case_file}"
    RET=1
fi

# generated test report
mount_reports_dir="/mnt/platform/reports"
results_dir="$mount_reports_dir/$branch/results"
report_dir="$mount_reports_dir/$branch/report"

# check report results directory
if [ ! -d "$results_dir" ]; then
    mkdir -p "$results_dir"
else
    # clear results
    rm -rf "$results_dir"/*
fi

# check report directory
if [ ! -d "$report_dir" ]; then
    mkdir -p "$report_dir"
else
    if [ -n "$(ls -A "$report_dir/history/")" ]; then
        mkdir -p "$results_dir/history/"
        # copy history to results
        echo "Moving history results to results directory..."
        cp -r "$report_dir/history/"* "$results_dir/history/"
    fi
fi

# copy results to server
cp -r "$log_dir/allure-results/"* "$results_dir"
cp_status=$?
echo "Copying allure results to $results_dir, status: $cp_status"

# generate the test report for pr
/opt/allure-2.22.1/bin/allure generate "$results_dir" -o "$report_dir" --clean
generate_status=$?
echo "Generating allure report, status: $generate_status"

# check report is generated successfully
if [ -f "$report_dir/index.html" ]; then
    echo "Allure report generated successfully at $report_dir."
    echo "Test report: https://platform.tdengine.net/reports/$branch/report"
else
    echo "Error: Failed to generate Allure report."
fi

echo "${log_dir}" >&2
date

exit $RET
