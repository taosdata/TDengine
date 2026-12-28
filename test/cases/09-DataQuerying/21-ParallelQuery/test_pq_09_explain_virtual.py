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

"""EXPLAIN matrix over virtual normal table and virtual supertable."""

import parallel_query_common as pq
from new_test_framework.utils import tdSql

CASES = pq.shard_cases(pq.collect_matrix_cases(pq.VIRTUAL_TABLES, "EXP-V"))


class TestPq09ExplainVirtual:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_virtual()

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.VIRTUAL_DB}", queryTimes=1)
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.VIRTUAL_SRC_DB}", queryTimes=1)

    def test_explain_virtual_matrix(self):
        """Verify the hinted parallel plans for virtual tables.

        Check EXPLAIN plans and Executor Inputs counts for the documented hint
        combinations on virtual stables.

        Since: v3.5.0.0
        """
        pq.run_explain_matrix(CASES)
