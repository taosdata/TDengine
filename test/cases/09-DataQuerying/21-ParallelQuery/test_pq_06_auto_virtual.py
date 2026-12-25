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

"""Auto-parallel matrix over virtual normal table and virtual supertable."""

from dataclasses import replace

import parallel_query_common as pq
from new_test_framework.utils import tdSql

CASES = pq.shard_cases([replace(c, expect_parallel="either")
         for c in pq.collect_matrix_cases(pq.VIRTUAL_TABLES, "AUTO-V")])


class TestPq06AutoVirtual:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_virtual()
        pq.alter_local("queryParaAutoEnable", "0")

    @classmethod
    def teardown_class(cls):
        pq.alter_local("queryParaAutoEnable", "0")
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.VIRTUAL_DB}", queryTimes=1)
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.VIRTUAL_SRC_DB}", queryTimes=1)

    def test_auto_virtual_matrix(self):
        """Run the automatic parallel matrix on virtual tables.

        Compare the auto-selected parallel results on virtual stables with the
        serial baseline.

        Since: v3.5.0.0
        """
        pq.run_auto_matrix(CASES)
