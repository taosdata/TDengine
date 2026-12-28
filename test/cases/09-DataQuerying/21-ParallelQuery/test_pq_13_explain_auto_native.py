# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
# FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more
# details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Auto-parallel EXPLAIN matrix over normal/child/supertable.

The sibling test_pq_08 file owns the hinted EXPLAIN matrix.  This file turns
queryParaAutoEnable on for the same statements, compares every auto result
with the auto=0 baseline, and records the auto plans in ans/plans/AUTO-N.
"""

from dataclasses import replace

import parallel_query_common as pq
from new_test_framework.utils import tdSql

CASES = pq.shard_cases([replace(c, expect_parallel="either")
         for c in pq.collect_matrix_cases(pq.NATIVE_TABLES, "AUTO-N")])


class TestPq13ExplainAutoNative:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_native()
        pq.alter_local("queryParaAutoEnable", "0")

    @classmethod
    def teardown_class(cls):
        pq.alter_local("queryParaAutoEnable", "0")
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.NATIVE_DB}", queryTimes=1)

    def test_explain_auto_native_matrix(self):
        """Verify the automatic dimension choice in native plans.

        Check the EXPLAIN plans and Executor Inputs counts for the auto dimension
        chosen for each native table shape.

        Since: v3.5.0.0
        """
        pq.run_auto_explain_matrix(CASES)
