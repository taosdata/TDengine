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

import re
from pathlib import Path
from tempfile import TemporaryDirectory

from new_test_framework.utils import tdCom


# The same templates also generate nested queries. Changing their ORDER BY
# can change which rows an inner LIMIT selects.
def _unordered_groups(sql):
    if sql.endswith(" group by f1;"):
        return True
    if sql.startswith("select distinct "):
        return sql.endswith((", f1 from tb2;", ", f1 from tb3;",
                             ", f1 from st1;"))
    if sql.startswith(("select avg(f1) from st1 group by f1, (",
                       "select avg(f1) from st1 group by f1 having ")):
        return " order by " not in sql and sql.endswith((");", "> 0;"))
    return False


def _sort_group_rows(output):
    # Only sort complete data rows within one tabular CLI response.
    lines = output.splitlines(keepends=True)
    for i, line in enumerate(lines):
        if not line.startswith("taos> select "):
            continue
        if not _unordered_groups(line[6:].rstrip().lower()):
            continue
        if i + 2 >= len(lines) or not re.fullmatch("=+", lines[i + 2].rstrip()):
            continue
        start = end = i + 3
        while end < len(lines) and lines[end].rstrip().endswith("|"):
            end += 1
        lines[start:end] = sorted(lines[start:end])
    return "".join(lines)


def compare_subquery_results(sql_file, expected_file, case_name):
    expected = Path(expected_file)
    with TemporaryDirectory() as tmp:
        reference = Path(tmp) / expected.name
        results = _sort_group_rows(expected.read_text(encoding="utf-8"))
        reference.write_text(results, encoding="utf-8")
        tdCom.compare_testcase_result(sql_file, str(reference), case_name,
                                      result_transform=_sort_group_rows)
