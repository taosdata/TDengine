# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, TDSql
import taos


class TestPrivEncryptAlgr:
    USER = "u_encalgr"
    PASS = "Encalgr12@#*"
    ALGR = "TD-PRIV-ALGR"
    NO_RIGHTS = "Insufficient privilege for operation"

    def create_sql(self, algr):
        return (
            f"create encrypt_algr '{algr}' algr_name '{algr}' desc 'priv test' "
            f"algr_type 'Symmetric_Ciphers_CBC_mode' ossl_algr_name '{algr}'"
        )

    def algr_rows(self, algr):
        tdSql.query(f"select * from information_schema.ins_encrypt_algorithms where algorithm_id = '{algr}'")
        return tdSql.queryRows

    def test_priv_encrypt_algr(self):
        """Privilege check on create and drop encrypt_algr

        1. A normal user cannot create a custom encryption algorithm
        2. A normal user cannot drop a custom encryption algorithm created by root
        3. Root can still create and drop the custom encryption algorithm

        Since: v3.4.4.0

        Labels: common,ci,integration,functional,security

        Jira: None

        History:
            - 2026-12-07 Add privilege check for create and drop encrypt_algr

        """
        tdSql.execute(f"create user {self.USER} pass '{self.PASS}'")
        conn = taos.connect(user=self.USER, password=self.PASS)
        userSql = TDSql()
        userSql.init(conn.cursor())

        try:
            # normal user must not register a new algorithm
            userSql.error(self.create_sql(self.ALGR), expectErrInfo=self.NO_RIGHTS, fullMatched=False)
            if self.algr_rows(self.ALGR) != 0:
                tdLog.exit(f"algorithm {self.ALGR} was created by a normal user")

            # root registers it, normal user must not remove it
            tdSql.execute(self.create_sql(self.ALGR))
            if self.algr_rows(self.ALGR) != 1:
                tdLog.exit(f"algorithm {self.ALGR} was not created by root")
            userSql.error(f"drop encrypt_algr '{self.ALGR}'", expectErrInfo=self.NO_RIGHTS, fullMatched=False)
            if self.algr_rows(self.ALGR) != 1:
                tdLog.exit(f"algorithm {self.ALGR} was dropped by a normal user")

            # root can drop it
            tdSql.execute(f"drop encrypt_algr '{self.ALGR}'")
            if self.algr_rows(self.ALGR) != 0:
                tdLog.exit(f"algorithm {self.ALGR} was not dropped by root")
        finally:
            conn.close()
            tdSql.execute(f"drop user {self.USER}")

        tdLog.success(f"{__file__} successfully executed")
