# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import tempfile
import unittest
from pathlib import Path

from windows_case_utils import windows_fq_task_manifest, windows_task_manifest
from windows_sharding import (
    WindowsCase,
    WindowsCasePlan,
    build_windows_case_plan,
    load_duration_weights,
    partition_windows_cases,
    validate_partition,
)


class WindowsShardingTest(unittest.TestCase):
    def test_formal_full_inventory_is_complete_and_disjoint(self):
        ci_dir = Path(__file__).resolve().parent
        contents = windows_fq_task_manifest(
            windows_task_manifest(ci_dir, "full")
        )
        plan = build_windows_case_plan(ci_dir, contents, "full")
        weights = load_duration_weights(ci_dir / "windows_case_durations.json")
        shards = partition_windows_cases(plan, 3, weights)

        validate_partition(plan, [shard.cases for shard in shards])
        self.assertTrue(plan.cases)
        self.assertEqual(
            plan.raw_active_rows,
            len(plan.cases) + plan.excluded_rows + plan.duplicate_rows,
        )
        tmq_params_rows = [
            line for line in contents.splitlines()
            if "cases/17-DataSubscription/02-Consume/test_tmq_params.py" in line
            and not line.lstrip().startswith("#")
        ]
        self.assertEqual(1, len(tmq_params_rows))
        self.assertEqual("y", tmq_params_rows[0].split(",", 4)[2])
        self.assertEqual(len(plan.cases), sum(len(shard.cases) for shard in shards))
        self.assertTrue(all(shard.cases for shard in shards))
        estimated = sorted(shard.estimated_seconds for shard in shards)
        self.assertLess(estimated[-1], estimated[0] * 1.2)

    def test_exclusions_and_duplicate_command_environment_are_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            ci_dir = Path(directory)
            (ci_dir / "win_ignore_cases").write_text(
                "cases/skip.py\n", encoding="utf-8",
            )
            contents = "\n".join([
                'cases/a.py,0,y,n,env FOO=1 ./ci/pytest.sh pytest cases/a.py',
                'cases/a.py,0,y,n,env FOO=1 ./ci/pytest.sh pytest cases/a.py',
                'cases/a.py,0,y,n,env FOO=2 ./ci/pytest.sh pytest cases/a.py',
                'cases/skip.py,0,y,n,pytest cases/skip.py',
            ])
            plan = build_windows_case_plan(ci_dir, contents, "full")
            self.assertEqual(2, len(plan.cases))
            self.assertEqual(4, plan.raw_active_rows)
            self.assertEqual(1, plan.excluded_rows)
            self.assertEqual(1, plan.duplicate_rows)

    def test_heavy_cases_are_placed_in_different_shards(self):
        cases = tuple(
            WindowsCase(
                key=(f"pytest cases/{name}.py", ()),
                line=f"cases/{name}.py,0,y,n,pytest cases/{name}.py",
                command=f"pytest cases/{name}.py",
                pytest_cmd=f"pytest cases/{name}.py",
                original_index=index,
            )
            for index, name in enumerate(("heavy-a", "heavy-b", "heavy-c", "light"))
        )
        plan = WindowsCasePlan(
            cases=cases,
            raw_active_rows=4,
            excluded_rows=0,
            duplicate_rows=0,
        )
        weights = {
            "cases/heavy-a.py": 1000,
            "cases/heavy-b.py": 900,
            "cases/heavy-c.py": 800,
            "cases/light.py": 1,
        }
        shards = partition_windows_cases(plan, 3, weights)
        heavy_shards = {
            shard.index
            for shard in shards
            for case in shard.cases
            if "heavy" in case.command
        }
        self.assertEqual({0, 1, 2}, heavy_shards)

    def test_invalid_shard_index_and_weight_are_rejected(self):
        case = WindowsCase(
            key=("pytest cases/a.py", ()),
            line="cases/a.py,0,y,n,pytest cases/a.py",
            command="pytest cases/a.py",
            pytest_cmd="pytest cases/a.py",
            original_index=0,
        )
        plan = WindowsCasePlan((case,), 1, 0, 0)
        with self.assertRaisesRegex(ValueError, "WIN_SHARD_COUNT"):
            partition_windows_cases(plan, 0, {})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "weights.json"
            path.write_text('{"weights": {"cases/a.py": -1}}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Invalid duration weight"):
                load_duration_weights(path)


if __name__ == "__main__":
    unittest.main()
