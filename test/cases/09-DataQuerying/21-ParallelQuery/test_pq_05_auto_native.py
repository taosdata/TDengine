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

"""Auto-parallel matrix over normal table, child table and supertable."""

from dataclasses import replace

import pytest

import parallel_query_common as pq
from new_test_framework.utils import tdSql

CASES = [replace(c, expect_parallel="either")
         for c in pq.collect_matrix_cases(pq.NATIVE_TABLES, "AUTO-N")]
# The ordered proof pins one shape per table type: the shared normal/child data
# holds 64 one-block file sets, below the DURATION 100-block target, so their
# aggregate falls back to BLOCK (more than 16 blocks) while their interval
# keeps TIME; a supertable selects TABLE (or the bounded TIME fallback when the
# scan is group-ordered).  The block-count positive proof also lives in
# test_pq_17.  Extra vgroup executors alone do not reveal an auto-selected
# dimension, and the proof checks the Executor Inputs counts directly.
PROOF_TABLES = [
    ("normal", pq.NATIVE_TABLES["normal"]),
    ("child", pq.NATIVE_TABLES["child"]),
    ("super", pq.NATIVE_TABLES["super"]),
]


class TestPq05AutoNative:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_native()
        pq.alter_local("queryParaAutoEnable", "0")

    @classmethod
    def teardown_class(cls):
        pq.alter_local("queryParaAutoEnable", "0")
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.NATIVE_DB}", queryTimes=1)

    def test_auto_native_matrix(self):
        """Run the automatic parallel matrix on native tables.

        Compare the auto-selected parallel results for normal, child and supertable
        queries with the serial baseline.

        Since: v3.5.0.0
        """
        pq.run_auto_matrix(CASES)

    def test_auto_native_proof(self):
        """Verify the automatically selected parallel dimension.

        Check the EXPLAIN plans and Executor Inputs counts for the auto dimension
        chosen for each native table shape.

        Since: v3.5.0.0
        """
        if pq.write_order_shuffled():
            # The proof is an EXPLAIN/plan check; the explain files run in the
            # ordered mode only.  Out-of-order writes can change the shared
            # table's block count and therefore its auto DURATION choice.
            pytest.skip("auto proof runs in the ordered write mode")
        cases = []
        for table_type, table in PROOF_TABLES:
            for qf in ("QF-AGG", "QF-INTERVAL"):
                sql, _, _, ordered = pq._qf_sql(qf, table)
                # A normal/child table auto-selects its duration windows only when
                # the table owns enough blocks (>= 100 over the range).  The
                # shared data set stores 64 one-block file sets, below that
                # target, so its aggregate falls back to BLOCK shards (more
                # than 16 blocks).  The interval keeps TIME as its fallback; the
                # supertable's table dimension is unaffected.
                expect = "parallel"
                cases.append(
                    pq.PQCase(
                        cid=f"AUTO-PROOF-{table_type}-{qf}",
                        qf=qf,
                        table_type=table_type,
                        table=table,
                        sql=sql,
                        hint_sql=sql,
                        expect_parallel=expect,
                        ordered=ordered,
                    )
                )
        pq.run_auto_proof(cases)
