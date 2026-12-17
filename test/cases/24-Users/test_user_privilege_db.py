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


class TestUserPrivilegeDb:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_user_privilege_db(self):
        """Privilege: db

        Verify user privileges related to database operations, including grant, revoke, and query privileges.

        Catalog:
            - User

        Since: v3.0.0.0

        Labels: common,ci,integration,functional,security

        Jira: None

        History:
            - 2025-4-30 Simon Guan Migrated from tsim/user/privilege_db.sim
            - 2025-7-19 Kaili Xu   Check that privileges of db/stb/view/topic are cleaned after drop db

        """

        tdLog.info(f"=============== create db")
        tdSql.execute(f"create database d1 vgroups 1 wal_retention_period 3600;")
        tdSql.execute(f"use d1")
        tdSql.execute(f"create table d1_stb (ts timestamp, i int) tags (j int)")
        tdSql.execute(f"create table d1_stb1 (ts timestamp, i int) tags (j int)")
        tdSql.execute(f"create table d1_stb2 (ts timestamp, i int) tags (j int)")
        tdSql.execute(f"create topic d1_topic_1 as select ts, i from d1_stb")
        tdSql.execute(f"create view d1_view1 as select * from d1_stb")
        tdSql.execute(f"create view d1_view2 as select * from d1_stb")
        tdSql.execute(f"create view d1_view3 as select * from d1_stb")

        tdSql.execute(f"create database d2 vgroups 1 wal_retention_period 3600;")
        tdSql.execute(f"create database d3 vgroups 1 wal_retention_period 3600;")
        tdSql.query(f"select * from information_schema.ins_databases")
        tdSql.checkRows(5)

        tdLog.info(f"=============== create users")
        tdSql.execute(f"create user user1 PASS '123124(*&xx)'")
        tdSql.execute(f"create user user2 PASS '1234(*&xx'")
        tdSql.query(f"select * from information_schema.ins_users")
        tdSql.checkRows(3)

        tdLog.info(f"=============== test read")
        tdSql.error(f"GRANT select ON d1.* to a;")
        tdSql.error(f"GRANT select ON d0.* to user1;")

        tdSql.execute(f"GRANT select ON d1.* to user1;")
        tdSql.execute(f"GRANT select ON d2.* to user1;")
        tdSql.execute(f"GRANT select ON *.* to user1;")

        tdSql.execute(f"REVOKE select ON d1.* from user1;")
        tdSql.execute(f"REVOKE select ON d2.* from user1;")
        tdSql.execute(f"REVOKE select ON *.* from user1;")
    
        tdLog.info(f"=============== test write")
        tdSql.error(f"GRANT insert ON d1.* to a;")
        tdSql.error(f"GRANT insert ON d0.* to user1;")

        tdSql.execute(f"GRANT insert ON d1.* to user1;")
        tdSql.execute(f"GRANT insert ON d2.* to user1;")
        tdSql.execute(f"GRANT insert ON *.* to user1;")

        tdSql.execute(f"REVOKE insert ON d1.* from user1;")
        tdSql.execute(f"REVOKE insert ON d2.* from user1;")
        tdSql.execute(f"REVOKE insert ON *.* from user1;")

        tdLog.info(f"=============== test all")
        tdSql.error(f"GRANT all ON d1.* to a;")
        tdSql.error(f"GRANT all ON d0.* to user1;")

        tdSql.execute(f"GRANT all ON d1.* to user1;")
        tdSql.execute(f"GRANT all ON d2.* to user1;")
        tdSql.execute(f"GRANT all ON *.* to user1;")

        tdSql.execute(f"REVOKE all ON d1.* from user1;")
        tdSql.execute(f"REVOKE all ON d2.* from user1;")
        tdSql.execute(f"REVOKE all ON *.* from user1;")

        tdLog.info(f"=============== test read write")
        tdSql.error(f"GRANT select,insert ON d1.* to a;")
        tdSql.error(f"GRANT select,insert ON d0.* to user1;")

        tdSql.execute(f"GRANT select,insert ON d1.* to user1;")
        tdSql.execute(f"GRANT select,insert ON d2.* to user1;")
        tdSql.execute(f"GRANT select,insert ON *.* to user1;")

        tdSql.execute(f"REVOKE select,insert ON d1.* from user1;")
        tdSql.execute(f"REVOKE select,insert ON d2.* from user1;")
        tdSql.execute(f"REVOKE select,insert ON *.* from user1;")

        tdLog.info(f"=============== create users")
        tdSql.execute(f"create user u1 PASS 'AAbb1122'")
        tdSql.query(f"select * from information_schema.ins_users")
        tdSql.checkRows(4)

        tdSql.execute(f"grant use,create topic on database d1 to u1;")
        tdSql.execute(f"grant use,create table,create topic on database d2 to u1;")
        tdSql.execute(f"GRANT select ON d1.* to u1;")
        tdSql.execute(f"GRANT insert ON d2.* to u1;")
        tdSql.execute(f"GRANT select ON d1.d1_stb to u1")
        tdSql.execute(f"GRANT insert ON d1.d1_stb to u1")
        tdSql.execute(f"GRANT insert ON d1.d1_stb1 to u1")
        tdSql.execute(f"GRANT alter ON d1.d1_stb to u1")
        tdSql.execute(f"GRANT alter ON d1.d1_stb1 to u1")
        tdSql.execute(f"GRANT alter ON d1.d1_stb2 to u1")
        tdSql.execute(f"GRANT subscribe ON topic d1.d1_topic_1 to u1")
        tdSql.execute(f"GRANT select ON view d1.d1_view1 to u1")
        tdSql.execute(f"GRANT select ON view d1.d1_view2 to u1")
        tdSql.execute(f"GRANT select ON view d1.d1_view3 to u1")
        tdSql.error(f"GRANT insert ON view d1.d1_view1 to u1")
        tdSql.error(f"GRANT insert ON view d1.d1_view2 to u1")
        tdSql.execute(f"GRANT alter ON view d1.d1_view3 to u1")
        tdSql.execute(f"GRANT all ON view d1.d1_view3 to u1")
        tdSql.query(f"select * from information_schema.ins_user_privileges where user_name = 'u1'")
        tdSql.checkRows(21)

        tdLog.info(f"=============== re connect")
        tdLog.info(f"user u1 login")
        tdSql.connect("u1", "AAbb1122")

        tdSql.error(f"drop database d1;")
        tdSql.error(f"drop database d2;")

        tdSql.error(f"create stable d1.st (ts timestamp, i int) tags (j int)")
        tdSql.execute(f"use d2")
        tdSql.execute(f"create table d2_stb (ts timestamp, i int) tags (j int)")
        tdSql.execute(f"create topic d2_topic_1 as select ts, i from d2_stb") # u1 has select privilege since d2_stb is created by u1

        tdSql.execute(f"use d1")
        # Insufficient privilege for operation
        tdSql.error(f"drop topic d1_topic_1")
        tdSql.execute(f"create topic d1_topic_2 as select ts, i from d1_stb")

        tdSql.execute(f"drop topic d1_topic_2")

        tdLog.info(f"=============== drop db and check privileges")
        tdSql.connect("root")
        tdSql.execute(f"drop topic d1_topic_1")
        tdSql.execute(f"drop database d1")
        tdSql.query(f"select * from information_schema.ins_user_privileges where user_name = 'u1'")
        # tdSql.checkRows(1) # PRIV_TODO: clean privilege after drop db
