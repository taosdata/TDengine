/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include "parTestUtil.h"

using namespace std;

namespace ParserTest {

class ParserArchiveInsertTest : public ParserTestBase {};

TEST_F(ParserArchiveInsertTest, legalSyntax) {
  useDb("root", "test");

  run("INSERT INTO st1s1 ARCHIVE SELECT * FROM st1s2");
  run("INSERT INTO st1s1 archive SELECT ts, c1, c2 FROM st1s2");
  run("INSERT INTO st1s1 Archive SELECT * FROM st1s2");
  run("INSERT INTO st1s1 (ts, c1) ARCHIVE SELECT ts, c1 FROM st1s2");
}

TEST_F(ParserArchiveInsertTest, rejectUnsupportedTargets) {
  useDb("root", "test");

  run("INSERT INTO t1 ARCHIVE SELECT * FROM t2", TSDB_CODE_PAR_ARCHIVE_INSERT_TARGET);
  run("INSERT INTO st1 ARCHIVE SELECT * FROM st1s1", TSDB_CODE_PAR_ARCHIVE_INSERT_TARGET);
  run("INSERT INTO st1s1 ARCHIVE VALUES (now, 1, 'beijing')", TSDB_CODE_PAR_ARCHIVE_INSERT_TARGET);
  run("INSERT INTO st1s1 USING st1 TAGS(1, 'wxy', now) ARCHIVE SELECT * FROM st1s2",
      TSDB_CODE_PAR_ARCHIVE_INSERT_TARGET);
}

TEST_F(ParserArchiveInsertTest, missingTableKeepsExistingError) {
  useDb("root", "test");

  run("INSERT INTO st1s_missing ARCHIVE SELECT * FROM st1s1", TSDB_CODE_PAR_TABLE_NOT_EXIST);
}

}  // namespace ParserTest
