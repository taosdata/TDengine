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

"""Coverage case containers must follow the current tsdb-ci lease and Xnode mock."""

from pathlib import Path
import unittest


CI_DIR = Path(__file__).resolve().parent
TEST_DIR = CI_DIR.parent
COVERAGE_LAUNCHER = CI_DIR / "cov" / "run_coverage_container_internal.sh"
COVERAGE_FUNC = CI_DIR / "cov" / "run_coverage_func.sh"
CONTAINER_BUILD = CI_DIR / "container_build.sh"
RUN_CONTAINER = CI_DIR / "run_container.sh"
XNODE_DIR = TEST_DIR / "cases" / "42-Xnode"
MIRRORS = CI_DIR / "setup_internal_mirrors.sh"
ADAPTER_BUILD = CI_DIR / "build_taosadapter.sh"


class CoverageFqXnodeRunnerTests(unittest.TestCase):
    def test_coverage_timeout_budgets(self):
        import subprocess

        script = COVERAGE_FUNC.read_text(encoding="utf-8")
        start = script.index("prepare_coverage_case_cmd() {")
        function = script[start:script.index("\n}", start) + 2]

        def parse(cmd):
            return subprocess.check_output(
                ["bash", "-c", function + '\nprepare_coverage_case_cmd "$1"', "bash", cmd],
                text=True,
            ).splitlines()

        subquery = "./ci/pytest.sh pytest cases/09-DataQuerying/08-SubQuery/test_scalar_sub1.py"
        self.assertEqual(parse(subquery), ["2700", subquery + " --timeout=2400"])
        self.assertEqual(parse("CASE_TIMEOUT=4000 " + subquery), ["4000", subquery])
        self.assertEqual(parse(subquery + "::test_one"), ["", subquery + "::test_one"])
        bench = "pytest --timeout=2400 cases/81-Tools/03-Benchmark/test_benchmark_basic.py"
        self.assertEqual(parse("CASE_TIMEOUT=2400 " + bench), ["5700", bench.replace("2400", "5400")])

    def test_coverage_launcher_matches_tsdb_ci_case_runtime(self):
        text = COVERAGE_LAUNCHER.read_text(encoding="utf-8")
        self.assertIn("docker_cmd=(docker run --privileged=true)", text)
        self.assertIn("CI_ASAN_BUILD=1", text)
        self.assertIn("XNODED_TEST_MOCK_MODE", text)
        self.assertIn("XNODED_CI_MOCK_MODE", text)
        self.assertIn("FQ_INFLUX_HOST_18", text)
        self.assertIn("influx18:", text)
        self.assertIn("FQ_REQUIRED_SERVICES=mysql,pg,influx,sqlserver,oracle", text)

    def test_coverage_build_installs_taosadapter_and_doctest_mirrors(self):
        mirrors = MIRRORS.read_text(encoding="utf-8")
        self.assertIn("setup_internal_mirrors()", mirrors)
        self.assertIn("doctest_restore_csharp_projects()", mirrors)
        self.assertIn("download_maven_artifact()", mirrors)
        self.assertTrue(ADAPTER_BUILD.is_file())
        adapter = ADAPTER_BUILD.read_text(encoding="utf-8")
        self.assertIn("go build", adapter)
        self.assertIn("${DEBUG_DIR}/build/bin/taosadapter", adapter)
        build = CONTAINER_BUILD.read_text(encoding="utf-8")
        self.assertIn("prepare_taosadapter_source", build)
        self.assertIn("build_taosadapter.sh", build)

    def test_unit_test_runner_waits_for_taosd_before_connection_tests(self):
        text = (TEST_DIR / "cases" / "82-UnitTest" / "test.sh").read_text(encoding="utf-8")
        self.assertIn("wait_taosd_ready", text)
        self.assertIn('build/bin/taos -s "select server_status()"', text)
        self.assertIn("taosd did not become ready within 120s", text)

    def test_coverage_retries_transient_cluster_and_benchmark_timeouts(self):
        text = COVERAGE_FUNC.read_text(encoding="utf-8")
        self.assertIn("Sync leader is restoring", text)
        self.assertIn("Operation timeout", text)
        self.assertIn("Database in creating", text)

    def test_xnode_cases_declare_the_mock_mode_coverage_injects(self):
        expected = {
            "test_xnode.py": "syntax",
            "test_xnode_credential.py": "syntax",
            "test_xnode_restart.py": "syntax",
            "test_xnode_sixstar_write.py": "priv",
            "test_xnode_undrain_busy.py": "busy",
        }
        for name, mode in expected.items():
            text = (XNODE_DIR / name).read_text(encoding="utf-8")
            self.assertIn(f'XNODED_CI_MOCK_MODE = "{mode}"', text)

    def test_coverage_retries_federated_prepare_failures(self):
        text = COVERAGE_FUNC.read_text(encoding="utf-8")
        self.assertIn("did not become queryable in time", text)
        self.assertIn("prepare_failed_s", text)

    def test_linux_runner_enables_xnode_mock_on_coverage_pipeline(self):
        text = RUN_CONTAINER.read_text(encoding="utf-8")
        self.assertIn('CHILD_PIPELINE_NAME:-}" == "tsdb-coverage"', text)


if __name__ == "__main__":
    unittest.main()
