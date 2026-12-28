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

"""Manual PARA_CONTROL matrix over normal table, child table and supertable.

One pytest case owns the whole data set and the shared statement matrix; the
statements are data-driven entries in ``query_features.py``.  Adding a query
means adding one entry, not one pytest function.
"""

import parallel_query_common as pq
from hint_combinations import build_combo_cases
from new_test_framework.utils import tdSql

CASES = pq.shard_cases(pq.collect_matrix_cases(pq.NATIVE_TABLES, "HIN-N"))
COMBO_CASES = pq.shard_cases(build_combo_cases(pq.NATIVE_TABLES, "HIN-N-CMB"))


class TestPq02HintNative:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_native()

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.NATIVE_DB}", queryTimes=1)

    def test_hint_native_matrix(self):
        """Run the explicit hint matrix on native tables.

        Compare the hinted parallel results for normal, child and supertable queries
        with the serial baseline, covering the documented hint combinations.

        Since: v3.5.0.0
        """
        pq.run_hint_matrix(CASES)
        pq.run_hint_combo_matrix(COMBO_CASES)
