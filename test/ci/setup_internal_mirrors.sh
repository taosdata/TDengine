#!/usr/bin/env bash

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

# Route DocTest dependency downloads through the internal mirrors used by CI.
# 83-DocTest/*.sh source this file from community/test/ci when it is present.
# GitHub coverage copies community/test into the case container, so the helper
# has to live here: the monorepo fallback path resolves to /home/tools/...
# and does not exist in that layout.
#
# Public mode: TSDB_PUBLIC_DEPS=1 or DOCTEST_PUBLIC_DEPS=1
# Overrides: NEXUS_URL, GOPROXY, NPM_REGISTRY_URL, MAVEN_MIRROR_URL,
# NUGET_SOURCE_URL, PIP_INDEX_URL, CARGO_REGISTRY_URL

_doctest_public_mode() {
    [ "${TSDB_PUBLIC_DEPS:-0}" = "1" ] || [ "${DOCTEST_PUBLIC_DEPS:-0}" = "1" ]
}

_doctest_normalize_nuget_url() {
    local url="$1"
    local nexus_url="${NEXUS_URL:-https://nexus.tdengine.net}"
    if [ -z "${url}" ] || [[ "${url}" == *"nora.tdengine.net/nuget"* ]]; then
        url="${nexus_url%/}/repository/nuget-group/index.json"
    fi
    if [[ "${url}" == */repository/*/v3/index.json ]]; then
        url="${url%/v3/index.json}/index.json"
    fi
    printf '%s\n' "${url}"
}

_doctest_nuget_url_candidates() {
    local nexus_url="${NEXUS_URL:-https://nexus.tdengine.net}"
    if [ -n "${NUGET_SOURCE_URL:-}" ]; then
        _doctest_normalize_nuget_url "${NUGET_SOURCE_URL}"
    fi
    _doctest_normalize_nuget_url "${nexus_url%/}/repository/nuget-group/index.json"
    _doctest_normalize_nuget_url "${nexus_url%/}/repository/nuget.org-proxy/index.json"
}

setup_internal_mirrors() {
    local nexus_url="${NEXUS_URL:-https://nexus.tdengine.net}"
    export NEXUS_URL="${nexus_url}"

    local go_proxy maven_mirror npm_registry nuget_url pypi_url pypi_host cargo_registry

    if _doctest_public_mode; then
        go_proxy="${GOPROXY:-https://proxy.golang.org}"
        maven_mirror="${MAVEN_MIRROR_URL:-https://repo.maven.apache.org/maven2/}"
        npm_registry="${NPM_REGISTRY_URL:-https://registry.npmjs.org/}"
        nuget_url="${NUGET_SOURCE_URL:-https://api.nuget.org/v3/index.json}"
        pypi_url="${PIP_INDEX_URL:-https://pypi.org/simple/}"
        pypi_host="${PIP_TRUSTED_HOST:-pypi.org}"
        cargo_registry=""
    else
        go_proxy="${GOPROXY:-${nexus_url%/}/repository/goproxy/}"
        maven_mirror="${MAVEN_MIRROR_URL:-${nexus_url%/}/repository/maven-public/}"
        npm_registry="${NPM_REGISTRY_URL:-${nexus_url%/}/repository/npm/}"
        nuget_url="$(_doctest_normalize_nuget_url "${NUGET_SOURCE_URL:-}")"
        pypi_url="${PIP_INDEX_URL:-https://nora.tdengine.net/simple/}"
        pypi_host="${PIP_TRUSTED_HOST:-nora.tdengine.net}"
        cargo_registry="${CARGO_REGISTRY_URL:-sparse+https://nora.tdengine.net/cargo/index/}"
    fi

    case "${go_proxy}" in
        *,direct) export GOPROXY="${go_proxy}" ;;
        *) export GOPROXY="${go_proxy},direct" ;;
    esac
    export GOSUMDB="${GOSUMDB:-off}"
    export GONOSUMCHECK="${GONOSUMCHECK:-*}"
    export GONOSUMDB="${GONOSUMDB:-*}"

    export NPM_CONFIG_REGISTRY="${npm_registry}"
    if command -v npm >/dev/null 2>&1; then
        npm config set registry "${npm_registry}" >/dev/null 2>&1 || true
    fi

    export MAVEN_MIRROR_URL="${maven_mirror}"
    _doctest_setup_maven_settings "${MAVEN_MIRROR_URL}"

    export NUGET_SOURCE_URL="${nuget_url}"
    _doctest_setup_nuget_global "${NUGET_SOURCE_URL}"

    _doctest_setup_cargo_mirror "${cargo_registry}"

    export PIP_INDEX_URL="${pypi_url}"
    export PIP_TRUSTED_HOST="${pypi_host}"
    if command -v pip3 >/dev/null 2>&1 && ! _doctest_public_mode; then
        pip3 config set global.index-url "${PIP_INDEX_URL}" >/dev/null 2>&1 || true
        pip3 config set global.trusted-host "${PIP_TRUSTED_HOST}" >/dev/null 2>&1 || true
    fi

    echo "[doctest-mirror] GOPROXY=${GOPROXY}"
    echo "[doctest-mirror] npm registry=${npm_registry}"
    echo "[doctest-mirror] Maven mirror=${MAVEN_MIRROR_URL}"
    echo "[doctest-mirror] NuGet=${NUGET_SOURCE_URL}"
    echo "[doctest-mirror] PyPI=${PIP_INDEX_URL}"
    if [ -n "${cargo_registry}" ]; then
        echo "[doctest-mirror] Cargo registry=${cargo_registry}"
    else
        echo "[doctest-mirror] Cargo registry=crates.io (public mode)"
    fi
}

_doctest_setup_maven_settings() {
    local mirror_url="$1"
    local m2="${HOME}/.m2"
    local settings="${m2}/settings.xml"
    mkdir -p "${m2}"

    local user="${NEXUS_USERNAME:-${NEXUS_USER:-}}"
    local pass="${NEXUS_PASSWORD:-${NEXUS_PASS:-}}"
    local auth_block=""
    if [ -n "${user}" ] && [ -n "${pass}" ]; then
        auth_block="    <server>
      <id>tdengine-nexus</id>
      <username>${user}</username>
      <password>${pass}</password>
    </server>"
    fi

    cat > "${settings}" <<EOF
<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.0.0
                              https://maven.apache.org/xsd/settings-1.0.0.xsd">
  <mirrors>
    <mirror>
      <id>tdengine-nexus</id>
      <mirrorOf>*</mirrorOf>
      <url>${mirror_url}</url>
    </mirror>
  </mirrors>
  <servers>
${auth_block}
  </servers>
</settings>
EOF
}

_doctest_setup_nuget_global() {
    local nuget_url="$1"
    if ! command -v dotnet >/dev/null 2>&1; then
        return 0
    fi
    dotnet nuget remove source tdengine-internal >/dev/null 2>&1 || true
    dotnet nuget add source "${nuget_url}" --name tdengine-internal >/dev/null 2>&1 || true
    echo "[doctest-mirror] NuGet source tdengine-internal -> ${nuget_url}"
}

doctest_write_nuget_config() {
    local root_dir="$1"
    local nuget_url="$2"
    cat > "${root_dir}/NuGet.config" <<EOF
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="tdengine-internal" value="${nuget_url}" />
  </packageSources>
</configuration>
EOF
    echo "[doctest-mirror] NuGet.config -> ${root_dir}/NuGet.config (${nuget_url})"
}

_doctest_dotnet_restore_retry() {
    local proj="$1"
    local url="$2"
    local max="${3:-3}"
    local attempt
    for attempt in $(seq 1 "${max}"); do
        if dotnet restore "${proj}" --source "${url}"; then
            return 0
        fi
        if [ "${attempt}" -lt "${max}" ]; then
            echo "[doctest-mirror] dotnet restore failed (${proj}, ${url}, attempt ${attempt}/${max}), retry in 15s ..."
            sleep 15
        fi
    done
    return 1
}

doctest_restore_csharp_projects() {
    local root_dir="${1:-.}"
    echo "[doctest-mirror] dotnet restore (all csproj under ${root_dir})"
    local proj url restored=false
    while IFS= read -r -d '' proj; do
        restored=false
        while IFS= read -r url; do
            [ -z "${url}" ] && continue
            echo "[doctest-mirror] restoring ${proj} from ${url}"
            if _doctest_dotnet_restore_retry "${proj}" "${url}" 3; then
                export NUGET_SOURCE_URL="${url}"
                restored=true
                break
            fi
            echo "[doctest-mirror] WARN: restore failed via ${url}, trying next feed"
        done < <(_doctest_nuget_url_candidates | awk '!seen[$0]++')
        if [ "${restored}" != true ] && _doctest_public_mode; then
            url="https://api.nuget.org/v3/index.json"
            echo "[doctest-mirror] trying public NuGet ${url}"
            if _doctest_dotnet_restore_retry "${proj}" "${url}" 2; then
                export NUGET_SOURCE_URL="${url}"
                restored=true
            fi
        fi
        if [ "${restored}" != true ]; then
            echo "[doctest-mirror] ERROR: dotnet restore failed for ${proj}" >&2
            return 1
        fi
    done < <(find "${root_dir}" -name '*.csproj' -print0)
    doctest_write_nuget_config "${root_dir}" "${NUGET_SOURCE_URL}"
}

doctest_run_csharp() {
    dotnet run --project "$1" --no-restore
}

_doctest_setup_cargo_mirror() {
    local cargo_registry="${1:-}"
    export CARGO_HOME="${DOCTEST_CARGO_HOME:-${TMPDIR:-/tmp}/doctest-cargo-home}"
    rm -rf "${CARGO_HOME}"
    mkdir -p "${CARGO_HOME}"

    if [ -z "${cargo_registry}" ]; then
        echo "[doctest-mirror] CARGO_HOME=${CARGO_HOME} (public crates.io; isolated from image /root/.cargo/config)"
        return 0
    fi

    cat > "${CARGO_HOME}/config.toml" <<EOF
[source.crates-io]
replace-with = 'internal'

[source.internal]
registry = "${cargo_registry}"

[registries.internal]
index = "${cargo_registry}"

[http]
multiplexing = false
timeout = 120

[net]
git-fetch-with-cli = true
EOF
    echo "[doctest-mirror] CARGO_HOME=${CARGO_HOME} (isolated; registry=${cargo_registry})"
}

download_maven_artifact() {
    local rel_path="$1"
    local dest_dir="${2:-.}"
    local base="${MAVEN_MIRROR_URL:-${NEXUS_URL:-https://nexus.tdengine.net}/repository/maven-public/}"
    local url="${base%/}/${rel_path}"
    mkdir -p "${dest_dir}"
    local fname
    fname="$(basename "${rel_path}")"
    local out="${dest_dir}/${fname}"

    local auth=()
    if [ -n "${NEXUS_USERNAME:-}" ] && [ -n "${NEXUS_PASSWORD:-}" ]; then
        auth=(-u "${NEXUS_USERNAME}:${NEXUS_PASSWORD}")
    elif [ -n "${NEXUS_USER:-}" ] && [ -n "${NEXUS_PASS:-}" ]; then
        auth=(-u "${NEXUS_USER}:${NEXUS_PASS}")
    fi

    echo "[doctest-mirror] downloading ${url}"
    if command -v wget >/dev/null 2>&1; then
        wget -N "${auth[@]}" -O "${out}" "${url}"
    else
        curl -fsSL "${auth[@]}" -o "${out}" "${url}"
    fi
}
