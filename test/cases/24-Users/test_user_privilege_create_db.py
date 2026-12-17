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

import time
from new_test_framework.utils import tdLog, tdSql, sc, clusterComCheck, clusterComCheck


class TestUserPrivilegeCreateDb:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_user_privilege_create_db(self):
        """Privilege: create db

        Verify user privileges for database creation, including grant, revoke, and query operations.

        Catalog:
            - User

        Since: v3.0.0.0

        Labels: common,ci,integration,functional,security

        Jira: None

        History:
            - 2025-4-30 Simon Guan Migrated from tsim/user/privilege_create_db.sim

        """

        tdLog.info(f"========================root user create user")
        tdSql.execute(f'create user u1 pass "AAbb1122"')
        tdSql.execute(f'create user u2 pass "AAbb1122"')
        tdSql.execute(f"alter user u1 createdb 1") # PRIV_TODO: equiv to grant create db
        tdSql.execute(f"alter user u2 createdb 1") # PRIV_TODO: equiv to grant create db
        tdSql.execute(f"grant create database to u1")
        tdSql.execute(f"grant create database to u2")
        tdSql.execute(f"create database test")
        tdSql.query(
            f'select * from information_schema.ins_user_privileges where user_name == "root"'
        )
        tdSql.checkRows(0) # root don't have all privileges since 3.4.0.0

        tdLog.info(f"=============connect with u1")
        tdSql.connect("u1", "AAbb1122")
        tdSql.execute(f"create database u1_d1")
        tdSql.execute(f"use u1_d1")
        tdSql.execute(f"create table u1_d1.t1(ts timestamp, c2 int)")
        tdSql.execute(f"use information_schema")
        tdSql.query(
            f'select * from ins_user_privileges where user_name == "u1" order by priv_type'
        )
        tdSql.checkRows(1) # the owner of u1_d1 is u1, not show in privileges since 3.4.0.0
        tdSql.checkData(0, 0, "u1")
        tdSql.checkData(0, 1, "CREATE DATABASE")
        tdSql.checkData(0, 2, "CLUSTER")

        tdSql.error(f"grant all on *.* to u1")
        tdSql.error(f"grant all on test.* to u1")

        tdLog.info(f"=============connect with u2")
        tdSql.connect("u2", "AAbb1122")
        tdSql.execute(f"create database u2_d1")
        tdSql.execute(f"use u2_d1")
        tdSql.execute(f"create table u2_d1.t1(ts timestamp, c2 int)")
        tdSql.execute(f"use information_schema")
        tdSql.query(
            f'select * from ins_user_privileges where user_name == "u2" order by priv_type'
        )
        tdSql.checkRows(1) # the owner of u2_d1 is u2, not show in privileges since 3.4.0.0
        tdSql.checkData(0, 0, "u2")
        tdSql.checkData(0, 1, "CREATE DATABASE")
        tdSql.checkData(0, 2, "CLUSTER")

        tdSql.error(f"select * from u1_d1.t1")
        tdSql.error(f"revoke read on u2_d1.* from u2")

        tdLog.info(f"=============connect with root, revoke select from u1, all from u2")
        tdSql.connect("root")
        tdSql.execute(f"revoke select on u1_d1.* from u1")
        tdSql.execute(f"revoke all on u2_d1.* from u2")
        tdSql.execute(f"grant insert on u1_d1.* to u1") # PRIV_TODO: owner has all privileges
    
        tdLog.info(f"=============connect with u1")
        tdSql.connect("u1", "AAbb1122")
        tdSql.execute(f"reset query cache")
        tdSql.execute(f"insert into u1_d1.t1 values(now, 1)")
        tdSql.query(f"select * from u1_d1.t1;") # the owner of u1_d1 and u1_d1.t1 is u1

        tdLog.info(f"=============connect with u2")
        tdSql.connect("u2", "AAbb1122")
        tdSql.query(f"select * from u2_d1.t1;") # the owner of u2_d1 and u2_d1.t1 is u2
        tdSql.execute(f"insert into u2_d1.t1 values(now, 1)")

        tdLog.info(f"=============connect with root, grant select to u1, all to u2")
        tdSql.connect("root")
        tdSql.execute(f"grant select,insert on u1_d1.* to u1")
        tdSql.execute(f"grant all on u2_d1.* to u2")

        tdLog.info(f"=============connect with u1")
        tdSql.connect("u1", "AAbb1122")
        tdSql.execute(f"reset query cache")
        tdSql.query(f"select * from u1_d1.t1;")
        tdSql.execute(f"insert into u1_d1.t1 values(now, 2)")

        tdLog.info(f"=============connect with u2")
        tdSql.connect("u2", "AAbb1122")
        tdSql.query(f"select * from u2_d1.t1;")
        tdSql.execute(f"insert into u2_d1.t1 values(now, 2)")
