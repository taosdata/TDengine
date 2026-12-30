# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify it
# under the terms of the GNU Affero General Public License, version 3 or
# later ("AGPL"), as published by the Free Software Foundation.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""EXPLAIN matrix over normal table, child table and supertable.

Every statement is checked for live parallel evidence (or the absence of it
for a serial expectation) and its normalized plan is compared to ans/plans/.
"""

import parallel_query_common as pq
from new_test_framework.utils import tdSql

CASES = pq.collect_matrix_cases(pq.NATIVE_TABLES, "EXP-N")


class TestPq08ExplainNative:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_native()

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.NATIVE_DB}", queryTimes=1)

    def test_explain_native_matrix(self):
        """Verify the hinted parallel plans for native tables.

        Check EXPLAIN plans and Executor Inputs counts for the documented hint
        combinations on normal, child and supertable queries.

        Since: v3.5.0.0
        """
        pq.run_explain_matrix(CASES)
