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

"""Manual PARA_CONTROL matrix over virtual normal table and virtual supertable."""

import parallel_query_common as pq
from hint_combinations import build_combo_cases
from new_test_framework.utils import tdSql

CASES = pq.shard_cases(pq.collect_matrix_cases(pq.VIRTUAL_TABLES, "HIN-V"))
COMBO_CASES = pq.shard_cases(build_combo_cases(pq.VIRTUAL_TABLES, "HIN-V-CMB"))


class TestPq03HintVirtual:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_virtual()

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.VIRTUAL_DB}", queryTimes=1)
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.VIRTUAL_SRC_DB}", queryTimes=1)

    def test_hint_virtual_matrix(self):
        """Run the explicit hint matrix on virtual tables.

        Compare the hinted parallel results on virtual stables and their source
        tables with the serial baseline.

        Since: v3.5.0.0
        """
        pq.run_hint_matrix(CASES)
        pq.run_hint_combo_matrix(COMBO_CASES)
