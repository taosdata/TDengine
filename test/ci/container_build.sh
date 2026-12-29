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

set -e 

function usage() {
    echo "$0"
    echo -e "\t -w work dir"
    echo -e "\t -e enterprise edition"
    echo -e "\t -b branch of taosadapter, default is main"
    echo -e "\t -h help"
}

ent=0
branch_taosadapter=main
build_taosadapter=true
build_no_asan=true

while getopts "w:b:ehT:A:" opt; do
    case $opt in
        w)
            WORKDIR=$OPTARG
            ;;
        e)
            ent=1
            ;;
        b)  
            branch_taosadapter=$OPTARG
            ;;
        T)
            build_taosadapter=$OPTARG
            ;;
        A)
            build_no_asan=$OPTARG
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

if [ -z "$WORKDIR" ]; then
    usage
    exit 1
fi
# if [ -z "$THREAD_COUNT" ]; then
#     THREAD_COUNT=1
# fi

ulimit -c unlimited

# ── Build signature key save in local file  ────────────────────────────────
SALT_ENV_FILE="$WORKDIR/security/salt_env.sh"
if [ ! -f "$SALT_ENV_FILE" ]; then
    echo "ERROR: signature salt file not found: $SALT_ENV_FILE"
    echo "       Please create it on this build machine with:"
    echo "       export TD_ENTERPRISE_EDITION_SIGNATURE_SALT=<your-salt>"
    exit 1
fi
# shellcheck source=/dev/null
source "$SALT_ENV_FILE"
if [ -z "$TD_ENTERPRISE_EDITION_SIGNATURE_SALT" ]; then
    echo "ERROR: TD_ENTERPRISE_EDITION_SIGNATURE_SALT is empty after sourcing $SALT_ENV_FILE"
    echo "       Make sure the file contains: export TD_ENTERPRISE_EDITION_SIGNATURE_SALT=<your-salt>"
    exit 1
fi
echo "Signature salt loaded from $SALT_ENV_FILE (TD_ENTERPRISE_EDITION_SIGNATURE_SALT is set)"

if [ $ent -eq 0 ]; then
    REP_DIR=/home/TDengine
    REP_REAL_PATH=$WORKDIR/TDengine
    REP_MOUNT_PARAM=$REP_REAL_PATH:/home/TDengine
else
    REP_DIR=/home/TDinternal
    REP_REAL_PATH=$WORKDIR/TDinternal
    REP_MOUNT_PARAM=$REP_REAL_PATH:/home/TDinternal
    
fi

if [ "$ent" -ne 0 ]; then
    LIBTAOSWS_SCRIPT="${REP_DIR}/community/test/ci/build_libtaosws.sh"
    LIBTAOSADAPTER_SCRIPT="${REP_DIR}/community/test/ci/build_taosadapter.sh"
    ADAPTER_SRC_DIR="${REP_REAL_PATH}/community/tools/taosadapter"
    ADAPTER_CONTAINER_DIR="${REP_DIR}/community/tools/taosadapter"
else
    LIBTAOSWS_SCRIPT="${REP_DIR}/test/ci/build_libtaosws.sh"
    LIBTAOSADAPTER_SCRIPT="${REP_DIR}/test/ci/build_taosadapter.sh"
    ADAPTER_SRC_DIR="${REP_REAL_PATH}/tools/taosadapter"
    ADAPTER_CONTAINER_DIR="${REP_DIR}/tools/taosadapter"
fi

if [ "$build_taosadapter" = "true" ]; then
    BUILD_HTTP_OPT="-DBUILD_HTTP=tdinternal -DTAOSADAPTER_GIT_TAG:STRING=${branch_taosadapter}"
else
    BUILD_HTTP_OPT="-DBUILD_HTTP=true"
fi

# Coverage CMake ignores BUILD_HTTP, so the engine build never produces
# taosadapter. Keep a current checkout on the host; the container mounts it
# and build_taosadapter.sh installs the binary into debug/build/bin.
prepare_taosadapter_source() {
    local dest="$1"
    local want="$2"
    local url="https://github.com/taosdata/taosadapter.git"
    local branch="${want}"

    if ! git ls-remote --exit-code --heads "${url}" "refs/heads/${branch}" >/dev/null 2>&1; then
        echo "taosadapter branch ${branch} not found; using main"
        branch=main
    fi

    if [ ! -d "${dest}/.git" ]; then
        echo "cloning taosadapter ${branch} into ${dest}"
        rm -rf "${dest}"
        git clone --depth 1 --branch "${branch}" "${url}" "${dest}"
        return 0
    fi

    echo "updating taosadapter ${branch} in ${dest}"
    git -C "${dest}" fetch --depth 1 origin "refs/heads/${branch}"
    git -C "${dest}" checkout -f FETCH_HEAD
}

ADAPTER_BUILD_CMD=""
if [ "$build_taosadapter" = "true" ]; then
    prepare_taosadapter_source "${ADAPTER_SRC_DIR}" "${branch_taosadapter}"
    ADAPTER_BUILD_CMD=" && bash ${LIBTAOSADAPTER_SCRIPT} ${REP_DIR} ${REP_DIR}/debug"
fi

# Bundle provider dependencies for enterprise tests, including versioned libs
# such as libltdl.so.7. Existing 0.4 images need libltdl7 in the build container.
BUILD_FQ_RUNTIME_OPT=""
if [ $ent -ne 0 ]; then
    BUILD_FQ_RUNTIME_OPT="-DINSTALL_FQ_RUNTIME_LIBS=ON"
fi

# 11g federated cases need the 19c Instant Client. Do not point LOCAL_URL at
# this directory: that mirror switch redirects every other external download.
ORACLE_19C_CMAKE=""
ORACLE_19C_HOST="${REP_REAL_PATH}/.externals/mirror/oracle-instantclient-19.28.0.0.0-amd64.tar.gz"
if [ -s "$ORACLE_19C_HOST" ]; then
    ORACLE_19C_CMAKE="-DEXT_ORACLE_19C_ARTIFACT=${REP_DIR}/.externals/mirror/oracle-instantclient-19.28.0.0.0-amd64.tar.gz -DEXT_ORACLE_19C_ARTIFACT_SHA256=18101d308ca33aeeedd0c40d9b0ff6fb2f887ea5d12b273f23ead51629c61a8a"
fi

date 

if [[ -d ${WORKDIR}/debugNoSan  ]] ;then
    echo "delete  ${WORKDIR}/debugNoSan"
    rm -rf  ${WORKDIR}/debugNoSan
fi
if [[ -d ${WORKDIR}/debugSan ]] ;then
    echo "delete  ${WORKDIR}/debugSan"
    rm -rf  ${WORKDIR}/debugSan
fi

# Keep Go/Cargo caches in each disposable container. Writable host caches
# would let one source-tree build affect later PR or nightly builds.
if [ "$build_no_asan" = "true" ]; then
    docker run \
        -v $REP_MOUNT_PARAM \
        -v /root/.cos-local.1:/root/.cos-local.2 \
        -v ${REP_REAL_PATH}/enterprise/contrib/grant-lib:${REP_DIR}/enterprise/contrib/grant-lib \
        -v ${ADAPTER_SRC_DIR}:${ADAPTER_CONTAINER_DIR} \
        -v ${REP_REAL_PATH}/community/tools/taosws-rs:${REP_DIR}/community/tools/taosws-rs \
        -v ${REP_REAL_PATH}/community/tools/taosws-rs/target:${REP_DIR}/community/tools/taosws-rs/target \
        -v ${WORKDIR}/security:/security:ro \
        --rm --ulimit core=-1 ${DOCKER_IMAGE_NAME:-harbor.tdengine.net/tsdb-ci/tdengine-ci:0.5} sh -c ". /security/salt_env.sh || exit 1;cd $REP_DIR;apt update -y && apt install groff patchelf libltdl7 -y || exit 1;rm -rf debug;mkdir -p debug;cd debug;cmake .. $BUILD_HTTP_OPT $BUILD_FQ_RUNTIME_OPT $ORACLE_19C_CMAKE -DBUILD_COVERAGE=ON -DBUILD_TOOLS=true -DBUILD_TEST=true -DWEBSOCKET=true -DBUILD_TAOSX=false -DJEMALLOC_ENABLED=0 -DCMAKE_EXPORT_COMPILE_COMMANDS=1 -DCMAKE_BUILD_TYPE=Release -DBUILD_CONTRIB=false -DBUILD_PYUDF=OFF && make build_externals -j\$(nproc) && make -j && bash ${LIBTAOSWS_SCRIPT} ${REP_DIR} ${REP_DIR}/debug${ADAPTER_BUILD_CMD} || exit 1"
    # -v ${REP_REAL_PATH}/community/contrib/jemalloc/:${REP_DIR}/community/contrib/jemalloc \


    # if [ "$(uname -m)" = "aarch64" ] ;then
    #     CMAKE_BUILD_TYPE="-DCMAKE_BUILD_TYPE=Debug"
    # else
    #     CMAKE_BUILD_TYPE="-DCMAKE_BUILD_TYPE=Release"
    # fi

    mv  ${REP_REAL_PATH}/debug  ${WORKDIR}/debugNoSan
    date
fi

docker run \
    -v $REP_MOUNT_PARAM \
    -v /root/.cos-local.1:/root/.cos-local.2 \
    -v ${REP_REAL_PATH}/enterprise/contrib/grant-lib:${REP_DIR}/enterprise/contrib/grant-lib \
    -v ${ADAPTER_SRC_DIR}:${ADAPTER_CONTAINER_DIR} \
    -v ${REP_REAL_PATH}/community/tools/taosws-rs:${REP_DIR}/community/tools/taosws-rs \
    -v ${REP_REAL_PATH}/community/tools/taosws-rs/target:${REP_DIR}/community/tools/taosws-rs/target \
    -v ${WORKDIR}/security:/security:ro \
    --rm --ulimit core=-1 ${DOCKER_IMAGE_NAME:-harbor.tdengine.net/tsdb-ci/tdengine-ci:0.5} sh -c ". /security/salt_env.sh || exit 1;cd $REP_DIR;apt update -y && apt install groff patchelf libltdl7 -y || exit 1;rm -rf debug;mkdir -p debug;cd debug;cmake ..  $BUILD_HTTP_OPT $BUILD_FQ_RUNTIME_OPT $ORACLE_19C_CMAKE -DBUILD_COVERAGE=ON -DBUILD_TOOLS=true -DBUILD_TEST=true -DWEBSOCKET=true   -DBUILD_SANITIZER=1  -DTOOLS_SANITIZE=true -DCMAKE_BUILD_TYPE=Debug -DTOOLS_BUILD_TYPE=Debug -DBUILD_TAOSX=false -DJEMALLOC_ENABLED=0 -DBUILD_CONTRIB=false -DBUILD_PYUDF=OFF && make build_externals -j\$(nproc) && make -j && bash ${LIBTAOSWS_SCRIPT} ${REP_DIR} ${REP_DIR}/debug${ADAPTER_BUILD_CMD} || exit 1 "

mv  ${REP_REAL_PATH}/debug  ${WORKDIR}/debugSan
date


ret=$?
exit $ret
