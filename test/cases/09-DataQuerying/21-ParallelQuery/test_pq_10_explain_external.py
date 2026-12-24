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

"""EXPLAIN matrix over the federated external table."""

import parallel_query_common as pq

CASES = pq.collect_matrix_cases(pq.EXTERNAL_TABLES, "EXP-E")


class TestPq10ExplainExternal:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_external()

    @classmethod
    def teardown_class(cls):
        pq.teardown_external()

    def test_explain_external_matrix(self):
        """Verify the hinted parallel plans for external tables.

        Check EXPLAIN plans and Executor Inputs counts for the documented hint
        combinations on federated external tables.

        Since: v3.5.0.0
        """
        pq.run_explain_matrix(CASES)
