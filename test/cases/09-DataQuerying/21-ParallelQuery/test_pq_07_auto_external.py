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

"""Auto-parallel matrix over the federated external table."""

from dataclasses import replace

import parallel_query_common as pq
from new_test_framework.utils import tdSql

CASES = [replace(c, expect_parallel="either")
         for c in pq.collect_matrix_cases(pq.EXTERNAL_TABLES, "AUTO-E")]


class TestPq07AutoExternal:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_external()
        pq.alter_local("queryParaAutoEnable", "0")

    @classmethod
    def teardown_class(cls):
        pq.alter_local("queryParaAutoEnable", "0")
        pq.teardown_external()

    def test_auto_external_matrix(self):
        """Run the automatic parallel matrix on external tables.

        Compare the auto-selected parallel results on federated external tables
        with the serial baseline.

        Since: v3.5.0.0
        """
        pq.run_auto_matrix(CASES)
