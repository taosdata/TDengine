# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import threading
import time

import taos
from new_test_framework.utils import tdLog, tdSql


class TestQueryLastCacheConcurrent:
    """Regression: last()/last_row() cache loading from raw data runs without lruMutex.

    Concurrent writers must never be overwritten by a stale value loaded by a reader
    that missed the cache (cache is repeatedly dropped by toggling cachemodel).
    """

    db = "last_cache_cc"
    ntb = 4
    base_ts = 1700000000000

    def _conn(self):
        return taos.connect(host="localhost", database=self.db)

    def test_last_cache_concurrent_write_read(self):
        """Concurrent insert + last()/last_row() with cache churn

        1. Create db with cachemodel 'both', several tables, seed old rows
        2. Writers append rows with strictly increasing ts, readers run last()/last_row(),
           a churn thread toggles cachemodel to force cache misses
        3. After all stop, last()/last_row() must equal the max ts written per table

        Since: v3.4.0.0

        Labels: common,ci

        Jira: 7171830721

        History:
            - 2026-11-20 Created
        """
        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"create database {self.db} vgroups 1 cachemodel 'both'")
        tdSql.execute(f"use {self.db}")
        tdSql.execute("create table st (ts timestamp, v int) tags (t int)")
        for i in range(self.ntb):
            tdSql.execute(f"create table ct{i} using st tags({i})")
            tdSql.execute(f"insert into ct{i} values({self.base_ts}, 0)")

        stop = threading.Event()
        errors = []
        max_ts = [self.base_ts] * self.ntb

        def writer(i):
            c = self._conn()
            cur = c.cursor()
            n = 0
            try:
                while not stop.is_set():
                    n += 1
                    ts = self.base_ts + n
                    cur.execute(f"insert into ct{i} values({ts}, {n})")
                    max_ts[i] = ts
            except Exception as e:  # noqa
                errors.append(f"writer{i}: {e}")
            finally:
                c.close()

        def reader(i):
            c = self._conn()
            cur = c.cursor()
            try:
                while not stop.is_set():
                    cur.execute(f"select last(ts), last_row(ts) from ct{i}")
                    cur.fetchall()
            except Exception as e:  # noqa
                errors.append(f"reader{i}: {e}")
            finally:
                c.close()

        def churn():
            c = self._conn()
            cur = c.cursor()
            try:
                while not stop.is_set():
                    cur.execute(f"alter database {self.db} cachemodel 'none'")
                    cur.execute(f"alter database {self.db} cachemodel 'both'")
                    time.sleep(0.2)
            except Exception as e:  # noqa
                errors.append(f"churn: {e}")
            finally:
                c.close()

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(self.ntb)]
        threads += [threading.Thread(target=reader, args=(i,)) for i in range(self.ntb)]
        threads.append(threading.Thread(target=churn))
        for t in threads:
            t.start()
        time.sleep(15)
        stop.set()
        for t in threads:
            t.join()

        assert not errors, errors

        for i in range(self.ntb):
            tdSql.query(f"select last(ts), last_row(ts) from ct{i}")
            tdSql.checkData(0, 0, max_ts[i])
            tdSql.checkData(0, 1, max_ts[i])
        tdLog.info("last cache concurrent write/read passed")
