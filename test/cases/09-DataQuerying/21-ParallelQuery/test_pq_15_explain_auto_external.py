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

"""Auto-parallel EXPLAIN matrix over the external table (FQ MySQL).

An external table owns the TIME input domain through the frozen timestamp
window in its WHERE.  Every statement carries an explicit expected shard class:
bounded-range aggregate/group/sort/interval/scan shapes (including finite
SORT+LIMIT and rewritten global DISTINCT aggregates) must show real
`time_range>1` executors; unsupported functions, JOIN and
SESSION/STATE/EVENT/COUNT/INTERP windows must stay serial.
"""

from dataclasses import replace

import parallel_query_common as pq

CASES = [replace(c, expect_parallel="either")
         for c in pq.collect_matrix_cases(pq.EXTERNAL_TABLES, "AUTO-E")]


class TestPq15ExplainAutoExternal:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_external()
        pq.alter_local("queryParaAutoEnable", "0")

    @classmethod
    def teardown_class(cls):
        pq.alter_local("queryParaAutoEnable", "0")
        pq.teardown_external()

    def test_explain_auto_external_matrix(self):
        """Verify the automatic dimension choice in external plans.

        Check the EXPLAIN plans and Executor Inputs counts for the auto dimension
        chosen for federated external tables.

        Since: v3.5.0.0
        """
        pq.run_auto_explain_matrix(CASES)
