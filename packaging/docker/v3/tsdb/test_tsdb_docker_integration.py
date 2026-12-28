# Copyright (c) TAOS Data, Inc. All rights reserved.
#
# SPDX-License-Identifier: LicenseRef-TAOSData-Commercial
#
# This file is proprietary to TAOS Data, Inc. and may contain confidential
# information. No rights are granted by this file. Use is permitted only
# under a written agreement with TAOS Data, Inc. or an authorized affiliate.
# Unauthorized copying, modification, distribution, or disclosure, in whole
# or in part, by any medium, is strictly prohibited.

"""Exercise the checkout's startup scripts against real enterprise data volumes."""
import os
import re
import secrets
import shutil
import sys
import tempfile
import time
from pathlib import Path

from test_image_lifecycle import ImageLifecycleTests


docker = ImageLifecycleTests.docker
repository = 'harbor.tdengine.net/tdengine/tsdb-ee'
old = '3.4.3.9'
current = '3.4.4.4'
run = f"tsdb-integration-{os.environ['CI_PROJECT_ID']}-{os.environ['CI_JOB_ID']}"
label = f'tdengine.integration={run}'
report = Path(os.environ['CI_PROJECT_DIR']) / 'docker-integration'


def cleanup():
    for kind in ('container', 'volume', 'network'):
        listing = '-aq' if kind == 'container' else '-q'
        ids = docker(kind, 'ls', listing, '--filter', f'label={label}').stdout.split()
        if ids:
            flags = ['-f', '-v'] if kind == 'container' else []
            docker(kind, 'rm', *flags, *ids)


def wait(check, description):
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(2)
    raise RuntimeError(f'Timed out waiting for {description}')


def scenario(size, upgrade, files):
    case = f"{size}-{'upgrade' if upgrade else 'fresh'}"
    nodes = [f'td{i + 1}' for i in range(size)]
    docker('network', 'create', '--internal', '--label', label, run)
    for node in nodes:
        docker('volume', 'create', '--label', label, f'{run}-{node}')
    password = (files / 'secret').read_text()
    topology = None
    for phase in (('old', 'upgraded') if upgrade else ('fresh', 'restart')):
        print(case, phase, flush=True)
        version = old if phase == 'old' else current
        output = report / case / phase
        output.mkdir(parents=True)
        containers = {}
        options = []
        if version == current:
            for script in ('entrypoint.sh', 'taos-check'):
                options.extend(['-v', f'{files}/{script}:/usr/bin/{script}:ro'])
        if size > 1:
            options.extend(['-e', 'TAOS_FIRST_EP=td1:6030'])
            for service in ('ADAPTER', 'KEEPER', 'EXPLORER', 'TAOSX'):
                options.extend(['-e', f'TAOS_DISABLE_{service}=1'])
        elif phase == 'old':
            options.extend(['-e', 'TAOS_DISABLE_TAOSX=1'])
        elif not upgrade:
            options.extend(['-e', 'TAOSX_GRPC=0.0.0.0:16055',
                            '-v', f'{files}/init:/docker-entrypoint-initdb.d:ro'])
        custom = size > 1 or not upgrade
        if custom:
            options.extend(['-e', 'TAOS_ROOT_PASSWORD_FILE=/run/secret',
                            '-v', f'{files}/secret:/run/secret:ro'])

        def sql(key, query, *expected, node='td1', retry=False):
            args = ['taos', '-s', query]
            if custom:
                args = ['bash', '-c', 'taos -p"$(cat /run/secret)" -s "$1"', '_', query]
            result = docker('exec', containers[node], 'timeout', '-k', '1', '12', *args,
                            check=False, timeout=20)
            if result.returncode == 124:
                print(f'{phase} {node} {key} timed out', flush=True)
            text = (result.stdout + result.stderr).replace(password, '[redacted]')
            (output / f'{key}.txt').write_text(text)
            if result.returncode or 'DB error' in text or any(s not in text for s in expected):
                if retry:
                    return None
                raise RuntimeError(f'Unexpected SQL result in {output}/{key}.txt')
            return text

        def ready():
            text = sql('nodes', 'select id,endpoint,status from information_schema.ins_dnodes order by id;',
                       f'{size} row(s)', retry=True)
            rows = re.findall(r'^\s*(\d+)\s*\|\s*(\S+)\s*\|\s*ready\s*\|', text or '', re.M)
            if sorted(endpoint for _, endpoint in rows) == [f'{node}:6030' for node in nodes]:
                return rows

        def logs_for(container):
            logs = docker('logs', container)
            return (logs.stdout + logs.stderr).replace(password, '[redacted]')

        def started():
            for container in containers.values():
                if docker('inspect', '-f', '{{.State.Running}}', container).stdout.strip() != 'true':
                    raise RuntimeError(f'{container} exited during startup')
                if 'All services started' not in logs_for(container):
                    return False
            return True

        try:
            # On recovery the MNODE resolves all persisted peers during startup.
            for node in nodes if topology is None else reversed(nodes):
                name = f'{run}-{node}'
                containers[node] = docker('run', '-d', '--label', label, '--name', name,
                                          '--network', run, '--network-alias', node, '--hostname', node,
                                          '-e', f'TAOS_FQDN={node}', '-v', f'{name}:/var/lib/taos',
                                          *options, f'{repository}:{version}').stdout.strip()
            wait(started, 'service supervision')
            rows = wait(ready, 'ready DNODEs')
            if topology is not None and topology != rows:
                raise RuntimeError(f'DNODE IDs changed from {topology} to {rows}')
            topology = rows
            for node in nodes:
                sql(f'version-{node}', 'select server_version();', version, node=node)
            if upgrade:
                sql('qnodes', 'show qnodes;', '0 row(s)')
                if phase == 'upgraded' and size == 1:
                    sql('xnodes', 'show xnodes;', '0 row(s)')
            else:
                wait(lambda: sql('qnodes', 'show qnodes;', '1 row(s)', retry=True), 'QNODE')
                wait(lambda: sql('snodes', 'show snodes;', '1 row(s)', retry=True), 'SNODE')
                if size == 1:
                    sql('init', 'show databases;', 'init_test')
                    wait(lambda: sql('xnodes', 'show xnodes;', 'td1:16055', 'online', retry=True), 'XNODE')
            if phase in ('fresh', 'old'):
                sql('database', 'create database probe vgroups 2;', 'Create OK')
                sql('table', 'create table probe.t(ts timestamp, v int);', 'Create OK')
                sql('insert', 'insert into probe.t values(now-1m,314159);', 'Insert OK', node=nodes[-1])
            sql('read', 'select v from probe.t;', '314159', '1 row(s)')
            if phase in ('restart', 'upgraded'):
                sql('insert', 'insert into probe.t values(now,271828);', 'Insert OK')
                sql('final', 'select v from probe.t;', '314159', '271828', '2 row(s)', node=nodes[-1])
        finally:
            for node in sorted(containers, reverse=True):
                container = containers[node]
                state = docker('inspect', '-f', '{{json .State}}', container).stdout
                (output / f'{node}.json').write_text(state)
                (output / f'{node}.log').write_text(logs_for(container))
                docker('stop', '-t', '30', container)
                docker('rm', '-v', container)
        with (report / 'results.txt').open('a') as summary:
            summary.write(f'{case} {phase} passed\n')


def main():
    if sys.argv[1:] == ['--cleanup']:
        cleanup()
        return
    with tempfile.TemporaryDirectory() as directory:
        files = Path(directory)
        for script in ('entrypoint.sh', 'taos-check'):
            shutil.copy(Path(__file__).with_name(script), files)
            (files / script).chmod(0o755)
        (files / 'secret').write_text('Ax9_' + secrets.token_hex(6))
        (files / 'init').mkdir()
        (files / 'init/init.sql').write_text('create database init_test;\n')
        for size in (1, 3):
            for upgrade in (True, False):
                try:
                    scenario(size, upgrade, files)
                finally:
                    cleanup()


if __name__ == '__main__':
    main()
