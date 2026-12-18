# Copyright (c) TAOS Data, Inc. All rights reserved.
#
# SPDX-License-Identifier: LicenseRef-TAOSData-Commercial
#
# This file is proprietary to TAOS Data, Inc. and may contain confidential
# information. No rights are granted by this file. Use is permitted only
# under a written agreement with TAOS Data, Inc. or an authorized affiliate.
# Unauthorized copying, modification, distribution, or disclosure, in whole
# or in part, by any medium, is strictly prohibited.

"""Exercise the real entrypoint functions using isolated child processes, no Docker."""
import os
import platform
import signal
import subprocess
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


@unittest.skipUnless(platform.system() == "Linux", "Requires Linux procps and Bash")
class EntrypointTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        source = (HERE / "entrypoint.sh").read_text()
        definitions, invocation = source.rsplit('\nmain "$@"', 1)
        self.assertEqual(invocation.strip(), "")
        self.library = self.root / "functions.sh"
        self.library.write_text(definitions)

    def run_script(self, script, expected=0, send_signal=None):
        def reset_interrupt():
            # CI runners may ignore SIGINT. A fresh container entrypoint does not;
            # do not let the runner's inherited disposition change this fixture.
            signal.signal(signal.SIGINT, signal.SIG_DFL)

        process = subprocess.Popen(
            ["bash", "-c", 'source "$1"\ntimeout() { shift 2; "$@"; }\n' + script,
             "entrypoint-test", str(self.library)],
            cwd=self.root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, start_new_session=True, preexec_fn=reset_interrupt,
        )
        try:
            if send_signal:
                import time
                deadline = time.monotonic() + 5
                while not (self.root / "ready").exists():
                    if process.poll() is not None or time.monotonic() > deadline:
                        self.fail("entrypoint did not become ready for signal test")
                    time.sleep(0.02)
                process.send_signal(send_signal)
            output, _ = process.communicate(timeout=12)
            self.assertEqual(process.returncode, expected, output)
            return output
        finally:
            # This process group belongs exclusively to this test, even on failure.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()

    def test_qnode_bootstrap_uses_ready_dnode_and_is_idempotent(self):
        self.run_script(r'''taosd() { echo 'TDengine version: 3.4.3.11.enterprise'; }
        node_cli() {
            case "$*" in
              *"SHOW QNODES;"*) if [ -f created ]; then echo 'Query OK, 1 row(s) in set'; else echo 'Query OK, 0 row(s) in set'; fi ;;
              *"SELECT id FROM"*) printf ' 7 |\nQuery OK, 1 row(s) in set\n' ;;
              *"CREATE QNODE ON DNODE 7;"*) echo create >> calls; touch created ;;
              *) return 9 ;;
            esac
        }
        create_qnode_if_needed
        create_qnode_if_needed
        [ "$(wc -l < calls)" -eq 1 ]''')

    def test_qnode_bootstrap_rejects_failed_creation_and_unknown_metadata(self):
        for output in ('Query OK, 0 row(s) in set', 'authentication failed'):
            with self.subTest(output=output):
                self.run_script("taosd() { echo 'TDengine version: 3.4.3.11.enterprise'; }\n"
                                'node_cli() { case "$*" in *"SELECT id FROM"*) '
                                "printf ' 7 |\\nQuery OK, 1 row(s) in set\\n' ;; "
                                '*"CREATE QNODE"*) return 1 ;; *) echo "' + output + '" ;; esac; }\n'
                                'create_qnode_if_needed', expected=1)

    def test_community_skips_qnode_queries(self):
        self.run_script("taosd() { echo 'TDengine version: 3.4.3.11.community'; }\n"
                        'node_cli() { echo unexpected-query; return 99; }\n'
                        'create_qnode_if_needed')

    def test_unknown_edition_failure_is_reported(self):
        self.run_script('taosd() { return 1; }\ncreate_qnode_if_needed', expected=1)
        for version in ('', 'unknown enterprise build'):
            self.run_script(f"taosd() {{ echo '{version}'; }}\ncreate_qnode_if_needed", expected=2)

    def test_edition_on_stderr_is_recognized(self):
        for version in ('3.4.3.11', '3.4.3.11-rc1'):
            self.run_script(f"taosd() {{ echo 'TDengine version: {version}.community' >&2; }}\n"
                            'node_cli() { return 99; }\ncreate_qnode_if_needed')

    def test_running_children_are_healthy(self):
        self.run_script('sleep 30 &\nPIDS="$!"\ncheck_managed_processes\ncleanup_children')

    def test_any_service_exit_is_failure_including_exit_zero(self):
        for status in (0, 7):
            with self.subTest(status=status):
                output = self.run_script(
                    '(exit ' + str(status) + ') &\nPIDS="$!"\n'
                    'while [ -e "/proc/$PIDS/status" ] && '
                    '[ "$(awk \'$1 == "State:" { print $2 }\' "/proc/$PIDS/status")" != Z ]; '
                    'do sleep 0.01; done\n'
                    'if check_managed_processes; then exit 98; fi\nPIDS=""\nexit 1', expected=1,
                )
                self.assertIn("Managed child process", output)

    def test_managed_zombie_is_unhealthy_even_when_kill_zero_succeeds(self):
        output = self.run_script(
            'mkdir -p fakeproc/4242\n'
            'printf "State:\\tZ (zombie)\\n" > fakeproc/4242/status\n'
            'kill() { return 0; }\n'
            'PIDS=4242\n'
            'if check_managed_processes "$PWD/fakeproc"; then exit 98; fi\n'
            'exit 0',
        )
        self.assertIn("Managed child process 4242 is a zombie", output)

    def test_startup_detects_a_service_that_already_exited(self):
        self.run_script('(exit 0) &\nPIDS="$!"\nsleep 0.1\n'
                        'wait_service_ready localhost 6030 1 && exit 98\nexit 1', expected=1)

    def test_exit_trap_preserves_failure_and_stops_child(self):
        output = self.run_script(
            "bash -c 'trap \"echo child-stopped; exit 0\" TERM; touch child-ready; "
            "while :; do sleep 0.05; done' &\nPIDS=\"$!\"\n"
            'while [ ! -f child-ready ]; do sleep 0.02; done\nexit 17', expected=17,
        )
        self.assertIn("child-stopped", output)

    def test_sigterm_and_sigint_are_clean(self):
        for sig in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(signal=sig):
                (self.root / "ready").unlink(missing_ok=True)
                self.run_script('sleep 30 &\nPIDS="$!"\ntouch ready\n'
                                'while :; do sleep 0.1; done', send_signal=sig)

    def test_cleanup_allows_graceful_shutdown(self):
        output = self.run_script(
            "bash -c 'trap \"echo graceful; exit 0\" TERM; touch child-ready; "
            "while :; do sleep 0.05; done' &\nPIDS=\"$!\"\n"
            'while [ ! -f child-ready ]; do sleep 0.02; done\n'
            'cleanup_children\nwait $PIDS',
        )
        self.assertIn("graceful", output)
        self.assertNotIn("forcing shutdown", output)

    def test_cleanup_kills_stubborn_service_after_timeout(self):
        output = self.run_script(
            "bash -c 'trap \"\" TERM; touch child-ready; while :; do sleep 0.05; done' &\n"
            'PIDS="$!"\nSHUTDOWN_TIMEOUT=1\n'
            'while [ ! -f child-ready ]; do sleep 0.02; done\n'
            'cleanup_children\nwait $PIDS && exit 98\nexit 0',
        )
        self.assertIn("forcing shutdown", output)

    def test_finished_registration_helper_is_not_a_service_failure(self):
        self.run_script('sleep 30 &\nPIDS="$!"\n(exit 0) &\nhelper=$!\n'
                        'wait "$helper"\ncheck_managed_processes\ncleanup_children')

    def test_no_enabled_services_exits_nonzero(self):
        self.run_script('for name in init_env_vars read_taosd_config core_dump_config '
                        'detect_node_role detect_initialization_status show_startup_info '
                        'start_components; do eval "$name() { :; }"; done\n'
                        'DISABLE_TAOSD=1\nmain', expected=1)

    def test_custom_command_retains_its_exit_status(self):
        self.run_script("support_custom_commands bash -c 'exit 23'", expected=23)

    def test_xnode_lookup_preserves_long_urls(self):
        self.run_script('TAOS_ROOT_PASSWORD=taosdata\nFIRST_EP_HOST=localhost\nFIRST_EP_PORT=6030\n'
                        'url=tsdb-lifecycle-long-hostname-123456:6055\n'
                        'node_cli() {\n'
                        '  if [ "$1 $2" = "-w 1024" ]; then\n'
                        '    printf "1 | %s | online |\\n" "$url"\n'
                        '  else printf "1 | tsdb-lifecycle-long-hostnam... | online |\\n"; fi\n'
                        '  echo "Query OK, 1 row(s) in set"\n'
                        '}\nxnode_exists "$url"')

    def test_xnode_lookup_distinguishes_missing_from_query_error(self):
        self.run_script('TAOS_ROOT_PASSWORD=taosdata\nFIRST_EP_HOST=localhost\nFIRST_EP_PORT=6030\n'
                        'taos() { echo "Query OK, 0 row(s) in set"; }\n'
                        'rc=0\nxnode_exists localhost:6055 || rc=$?\n[ "$rc" = 1 ]\n'
                        'taos() { echo "DB error: unavailable"; }\n'
                        'rc=0\nxnode_exists localhost:6055 || rc=$?\n[ "$rc" = 2 ]')


    def test_nodes_retry_their_own_readiness_checks(self):
        self.run_script(r'''
        taosd() { echo 'TDengine version: 3.4.4.4.enterprise'; }
        FQDN=tsdb TAOSX_GRPC=0.0.0.0:16055 TAOS_ROOT_PASSWORD=taosdata
        node_cli() {
            case "$*" in
              *'SHOW QNODES;'*)
                if [ -f QNODE-created ]; then echo 'Query OK, 1 row(s) in set'; else echo 'Query OK, 0 row(s) in set'; fi ;;
              *'SELECT id FROM'*)
                if [ ! -f "$node-probed" ]; then
                    touch "$node-probed"; echo 'Query OK, 0 row(s) in set'
                else
                    printf ' 1 |\nQuery OK, 1 row(s) in set\n'
                fi ;;
              *'CREATE QNODE ON DNODE 1;'*) touch QNODE-created ;;
              *'CREATE SNODE ON DNODE 1;'*) touch SNODE-created; echo 'Create OK' ;;
              *"show xnodes where url='tsdb:16055';")
                if [ -f XNODE-created ]; then
                    printf ' 1 | tsdb:16055 | online |\nQuery OK, 1 row(s) in set\n'
                else
                    echo 'Query OK, 0 row(s) in set'
                fi ;;
              *"CREATE XNODE 'tsdb:16055'"*)
                if [ ! -f XNODE-probed ]; then
                    touch XNODE-probed; echo 'DB error: endpoint unavailable [0x80008009]'
                else
                    touch XNODE-created
                fi ;;
              *) return 9 ;;
            esac
        }
        initialize_node QNODE create_qnode_if_needed &
        initialize_node SNODE create_snode &
        initialize_node XNODE create_xnode &
        wait
        test -f QNODE-created && test -f SNODE-created && test -f XNODE-created''')

    def test_optional_nodes_do_not_delay_startup_or_enter_supervision(self):
        output = self.run_script(r'''
        for name in init_env_vars read_taosd_config core_dump_config detect_node_role \
            detect_initialization_status show_startup_info wait_service_ready change_root_password \
            run_init_scripts; do eval "$name() { :; }"; done
        taosd() { exec sleep 30; }
        taosx() { exec sleep 30; }
        fail_optional() {
            while [ ! -f started ]; do sleep 0.05; done
            echo 'test failure'; return 2
        }
        create_snode() { fail_optional; }
        create_qnode_if_needed() { fail_optional; }
        create_xnode() { fail_optional; }
        DISABLE_TAOSD=0 DISABLE_TAOSX=0 DISABLE_ADAPTER=1 DISABLE_KEEPER=1 DISABLE_EXPLORER=1
        DATA_DIR=$PWD INITDB_DIR=$PWD/ IS_SINGLE_NODE=1 IS_INITIALIZED=0 FQDN=localhost SERVER_PORT=6030
        log_info() {
            printf '%s\n' "$*"
            if [[ "$*" == 'All services started'* ]]; then
                touch started
                [ "$(wc -w <<< "$PIDS")" -eq 2 ] || exit 97
                sleep 0.4
                check_managed_processes || exit 98
                cleanup_children
                exit 0
            fi
        }
        main''')
        for node in ('QNODE', 'SNODE', 'XNODE'):
            self.assertIn(f'{node} initialization failed', output)

    def test_upgrade_skips_sql_node_bootstrap_and_global_probe(self):
        self.run_script(r'''
        for name in init_env_vars read_taosd_config core_dump_config detect_node_role \
            detect_initialization_status show_startup_info set_taoskeeper_password; do
            eval "$name() { :; }"
        done
        taosd() { :; }
        wait_service_ready() { exit 90; }
        create_snode() { touch unexpected; }
        create_qnode_if_needed() { touch unexpected; }
        start_components() { wait; test ! -e unexpected; exit; }
        DATA_DIR=$PWD DISABLE_TAOSD=0 IS_SINGLE_NODE=1 IS_INITIALIZED=1
        main''')

    def test_initial_password_waits_for_local_ready_and_verifies_after_alter(self):
        self.run_script(r'''IS_INITIALIZED=0 FQDN=local SERVER_PORT=7030 TAOS_ROOT_PASSWORD=secret
        taos() {
            printf '%s\n' "$*" >> calls
            [[ "$*" == '-h local -P 7030 '* ]] || return 91
            case "$*" in
                *"ALTER USER root PASS 'secret';"*) touch changed; echo 'Query OK, 0 row(s) affected' ;;
                *"WHERE endpoint = 'local:7030' AND status = 'ready';"*)
                    if [ -f changed ]; then
                        [[ "$*" == *'-psecret '* ]] || return 92
                        touch verified; echo 'Query OK, 1 row(s) in set'
                    elif [ ! -f probed ]; then
                        touch probed; echo 'Query OK, 0 row(s) in set'
                    else echo 'Query OK, 1 row(s) in set'; fi ;;
                *) return 93 ;;
            esac
        }
        change_root_password 5
        test -f verified
        [ "$(wc -l < calls)" -eq 4 ]''')

    def test_initial_password_retries_when_alter_reports_sql_error(self):
        self.run_script(r'''IS_INITIALIZED=0 FQDN=local SERVER_PORT=6030 TAOS_ROOT_PASSWORD=secret
        taos() {
            case "$*" in
                *'ALTER USER'*)
                    if [ -f alter-attempted ]; then
                        touch changed; echo 'Query OK, 0 row(s) affected'
                    else
                        touch alter-attempted; echo 'DB error: transient failure'
                    fi ;;
                *'-ptaosdata '*) echo 'Query OK, 1 row(s) in set' ;;
                *'-psecret '*)
                    [ -f changed ] || return 1
                    touch verified; echo 'Query OK, 1 row(s) in set' ;;
                *) return 93 ;;
            esac
        }
        change_root_password 5
        test -f verified''')

    def test_initial_password_accepts_already_configured_credentials(self):
        self.run_script(r'''IS_INITIALIZED=0 FQDN=local SERVER_PORT=6030 TAOS_ROOT_PASSWORD=secret
        taos() {
            case "$*" in
                *'-ptaosdata '*) echo 'DB error: Authentication failure'; return 1 ;;
                *'ALTER USER'*) return 94 ;;
                *'-psecret '*) echo 'Query OK, 1 row(s) in set' ;;
                *) return 95 ;;
            esac
        }
        change_root_password 2''')

    def test_initial_password_timeout_and_failed_verification_are_fatal(self):
        for scenario in ('unready', 'failed-verification'):
            with self.subTest(scenario=scenario):
                output = self.run_script(r'''IS_INITIALIZED=0 FQDN=local SERVER_PORT=6030 TAOS_ROOT_PASSWORD=secret
                scenario=''' + scenario + r'''

                taos() {
                    case "$*" in
                        *'ALTER USER'*) echo 'Query OK, 0 row(s) affected' ;;
                        *'-ptaosdata '*)
                            if [ "$scenario" = unready ]; then echo 'Query OK, 0 row(s) in set'
                            else echo 'Query OK, 1 row(s) in set'; fi ;;
                        *) echo 'DB error: Authentication failure for secret'; return 1 ;;
                    esac
                }
                change_root_password 1''', expected=1)
                self.assertIn('Timeout initializing local DNODE', output)
                self.assertNotIn('secret', output)

    def test_interrupted_first_start_retries_password_before_init_sql(self):
        self.run_script(r'''DATA_DIR=$PWD INITDB_DIR=$PWD/ IS_SINGLE_NODE=1
        mkdir dnode
        touch dnode/dnode.json .docker-root-pending init.sql
        detect_initialization_status
        test "$IS_INITIALIZED" = 0
        taosd() { :; }
        change_root_password() { test -f .docker-root-pending; }
        create_snode() { touch snode-attempt; }
        initialize_node() { :; }
        run_init_scripts() { test -f snode-attempt && test ! -f .docker-root-pending; }
        start_taosd
        wait
        detect_initialization_status
        test "$IS_INITIALIZED" = 1''')

    def test_restart_skips_all_optional_nodes(self):
        self.run_script(r'''IS_INITIALIZED=1
        DISABLE_ADAPTER=1 DISABLE_KEEPER=1 DISABLE_TAOSX=0 DISABLE_EXPLORER=1
        taosx() { :; }
        initialize_node() { touch unexpected; }
        start_components
        wait
        test ! -e unexpected''')

    def test_service_probe_preserves_degraded_diagnostics(self):
        output = self.run_script(r'''
        taos() {
            [[ "$*" == '-h localhost -P 6030 --check' ]] || return 92
            printf '3: service degraded\nvnode:7 sync state is offline\n'
        }
        wait_service_ready localhost 6030 1''', expected=1)
        self.assertIn('vnode:7 sync state is offline', output)


if __name__ == "__main__":
    unittest.main()
