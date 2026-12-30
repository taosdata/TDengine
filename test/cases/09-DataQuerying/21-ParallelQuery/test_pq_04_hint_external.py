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

"""Manual PARA_CONTROL matrix over the federated external table.

Requires PQ_EXT_ENABLED=1, external-source support and a reachable MySQL
source.  A missing source fails setup; it is never skipped.
"""

from dataclasses import replace

import parallel_query_common as pq
from hint_combinations import build_combo_cases
from new_test_framework.utils import tdSql

CASES = [replace(c, expect_parallel="either")
         for c in pq.collect_matrix_cases(pq.EXTERNAL_TABLES, "HIN-E")]
COMBO_CASES = build_combo_cases(pq.EXTERNAL_TABLES, "HIN-E-CMB")


class TestPq04HintExternal:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_external()

    @classmethod
    def teardown_class(cls):
        pq.teardown_external()

    def test_hint_external_matrix(self):
        """Run the explicit hint matrix on external tables.

        Compare the hinted parallel results on federated external tables with the
        serial baseline.

        Since: v3.5.0.0
        """
        pq.run_hint_matrix(CASES)
        pq.run_hint_combo_matrix(COMBO_CASES)
