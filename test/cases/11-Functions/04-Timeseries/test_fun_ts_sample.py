# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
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

# -*- coding: utf-8 -*-

from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
import taos
import sys
import random
import re
import time

from new_test_framework.utils import tdLog, tdSql, tdDnodes
from new_test_framework.utils.sql import TDSql

DBNAME = "db"

class TestFunSample:
    def setup_class(cls):
        cls.replicaVar = 1  # 设置默认副本数
        tdLog.debug(f"start to excute {__file__}")
        #tdSql.init(conn.cursor(), logSql)
        cls.ts = 1537146000000

    def sample_query_form(self, sel=f"select", func="sample(", col="c1", m_comm =",", k=1,r_comm=")", alias="", fr="from",table_expr="t1", condition=""):
        '''
        sample function:

        :param sel:         string, must be f"select", required parameters;
        :param func:        string, in this case must be "sample(", otherwise return other function, required parameters;
        :param col:         string, column name, required parameters;
        :param m_comm:      string, comma between col and k , required parameters;
        :param k:           int/float，the width of the  sliding window, [1,100], required parameters;
        :param r_comm:      string, must be ")", use with "(" in func, required parameters;
        :param alias:       string, result column another name，or add other funtion;
        :param fr:          string, must be "from", required parameters;
        :param table_expr:  string or expression, data source（eg,table/stable name, result set）, required parameters;
        :param condition:   expression；
        :return:            sample query statement,default: select sample(c1, 1) from {dbname}.t1
        '''

        return f"{sel} {func} {col} {m_comm} {k} {r_comm} {alias} {fr} {table_expr} {condition}"

    def checksample(self,sel=f"select", func="sample(", col="c1", m_comm =",", k=1,r_comm=")", alias="", fr="from",table_expr=f"{DBNAME}.t1", condition=""):
        # print(self.sample_query_form(sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
        #                            table_expr=table_expr, condition=condition))
        line = sys._getframe().f_back.f_lineno

        if not all([sel , func , col , m_comm , k , r_comm , fr , table_expr]):
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))

        sql = f"select * from {table_expr}"
        collist =  tdSql.getColNameList(sql)

        if not isinstance(col, str):
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))

        if len([x for x in col.split(",") if x.strip()]) != 1:
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))

        col = col.replace(",", "").replace(" ","")

        if any([re.compile('^[a-zA-Z]{1}.*$').match(col) is None , not col.replace(".","").isalnum()]):
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))

        if '.' in col:
            if any([col.split(".")[0] not in table_expr, col.split(".")[1] not in collist]):
                #print(f"case in {line}: ", end='')
                return tdSql.error(self.sample_query_form(
                    sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                    table_expr=table_expr, condition=condition
                ))
            pass

        if "." not in col:
            if col not in  collist:
                #print(f"case in {line}: ", end='')
                return tdSql.error(self.sample_query_form(
                    sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                    table_expr=table_expr, condition=condition
                ))
            pass

        # colname = col if "." not in col else col.split(".")[1]
        # col_index = collist.index(colname)
        # if any([tdSql.cursor.istype(col_index, "TIMESTAMP"), tdSql.cursor.istype(col_index, "BOOL")]):
        #     print(f"case in {line}: ", end='')
        #     return tdSql.error(self.sample_query_form(
        #         sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
        #         table_expr=table_expr, condition=condition
        #     ))
        #
        # if  any([tdSql.cursor.istype(col_index, "BINARY") , tdSql.cursor.istype(col_index,"NCHAR")]):
        #     print(f"case in {line}: ", end='')
        #     return tdSql.error(self.sample_query_form(
        #         sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
        #         table_expr=table_expr, condition=condition
        #     ))

        if any( [func != "sample(" , r_comm != ")" , fr != "from",  sel != f"select"]):
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))

        if all(["(" not in table_expr, "stb" in table_expr, "group" not in condition.lower()]):
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))

        if all(["group" in condition.lower(), "tbname" not in condition.lower()]):
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))

        alias_list = ["tbname", "_c0", "st", "ts"]
        if all([alias, "," not in alias]):
            if any([ not alias.isalnum(), re.compile('^[a-zA-Z]{1}.*$').match(col) is None ]):
                # actually， column alias also support "_"， but in this case，forbidden that。
                #print(f"case in {line}: ", end='')
                return tdSql.error(self.sample_query_form(
                    sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                    table_expr=table_expr, condition=condition
                ))

        if all([alias, "," in alias]):
            if  all(parm != alias.lower().split(",")[1].strip() for parm in alias_list):
                #print(f"case in {line}: ", end='')
                return tdSql.error(self.sample_query_form(
                    sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                    table_expr=table_expr, condition=condition
                ))
            pass

        condition_exception = [ "-", "+", "/", "*", "~", "^", "insert", "distinct",
                           "count", "avg", "twa", "irate", "sum", "stddev", "leastquares",
                           "min", "max", "first", "last", "top", "bottom", "percentile",
                           "apercentile", "last_row", "interp", "diff", "derivative",
                           "spread", "ceil", "floor", "round", "interval", "fill", "slimit", "soffset"]
        if "union" not in condition.lower():
            if any(parm in condition.lower().strip() for parm in condition_exception):

                #print(f"case in {line}: ", end='')
                #print(f"condition : {condition}: ", end='')
                return tdSql.error(self.sample_query_form(
                    sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                    table_expr=table_expr, condition=condition
                ))
            pass

        if not any([isinstance(k, int) ,  isinstance(k, float)])  :
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                col=col, k=k, alias=alias, table_expr=table_expr, condition=condition
            ))

        if not(1 <= k < 1001):
            #print(f"case in {line}: ", end='')
            return tdSql.error(self.sample_query_form(
                col=col, k=k, alias=alias, table_expr=table_expr, condition=condition
            ))

        k = int(k // 1)
        pre_sql = re.sub("sample\([a-z0-9 .,]*\)", f"count({col})", self.sample_query_form(
             col=col, table_expr=table_expr, condition=condition
        ))
        tdSql.query(pre_sql)
        if tdSql.queryRows == 0:
            tdSql.query(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))
            #print(f"case in {line}: ", end='')
            tdSql.checkRows(0)
            return

        tdSql.query(self.sample_query_form(
            sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
            table_expr=table_expr, condition=condition
        ))

        sample_result = tdSql.queryResult
        sample_len = tdSql.queryRows

        if "group" in condition:
            tb_condition = condition.split("group by")[1].split(" ")[1]
            tdSql.query(f"select distinct {tb_condition} from {table_expr}")
            query_result = tdSql.queryResult
            query_rows = tdSql.queryRows
            clear_condition = re.sub('order by [0-9a-z]*|slimit [0-9]*|soffset [0-9]*', "", condition)

            pre_row = 0
            for i in range(query_rows):
                group_name = query_result[i][0]
                if "where" in clear_condition:
                    pre_condition = re.sub('group by [0-9a-z]*', f"and {tb_condition}='{group_name}' and {col} is not null", clear_condition)
                else:
                    pre_condition = "where " + re.sub('group by [0-9a-z]*',f"{tb_condition}='{group_name}' and {col} is not null", clear_condition)

                tdSql.query(f"select ts, {col} {alias} from {table_expr} {pre_condition}")
                # pre_data = np.array(tdSql.queryResult)[np.array(tdSql.queryResult) != None]
                # pre_sample = np.convolve(pre_data, np.ones(k), "valid")/k
                pre_sample = tdSql.queryResult
                pre_len = tdSql.queryRows
                step = pre_len   if pre_len < k else k
                # tdSql.query(self.sample_query_form(
                #     sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                #     table_expr=table_expr, condition=condition
                # ))
                for i in range(step):
                    if sample_result[pre_row:pre_row+step][i] not in pre_sample:
                        tdLog.exit(f"case in {line} is failed: sample data is not in {group_name}")
                    else:
                        tdLog.info(f"case in {line} is success: sample data is in {group_name}")

                # for j in range(len(pre_sample)):
                #     print(f"case in {line}:", end='')
                #     tdSql.checkData(pre_row+j, 1, pre_sample[j])
                pre_row += step
            return
        elif "union" in condition:
            union_sql_0 = self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ).split("union all")[0]

            union_sql_1 = self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ).split("union all")[1]

            tdSql.query(union_sql_0)
            # union_sample_0 = tdSql.queryResult
            row_union_0 = tdSql.queryRows

            tdSql.query(union_sql_1)
            # union_sample_1 = tdSql.queryResult
            row_union_1 = tdSql.queryRows

            tdSql.query(self.sample_query_form(
                sel=sel, func=func, col=col, m_comm=m_comm, k=k, r_comm=r_comm, alias=alias, fr=fr,
                table_expr=table_expr, condition=condition
            ))
            # for i in range(tdSql.queryRows):
            #     print(f"case in {line}: ", end='')
            #     if i < row_union_0:
            #         tdSql.checkData(i, 1, union_sample_0[i][1])
            #     else:
            #         tdSql.checkData(i, 1, union_sample_1[i-row_union_0][1])
            if row_union_0 + row_union_1 != sample_len:
                tdLog.exit(f"case in {line} is failed: sample data is not in ")
            else:
                tdLog.info(f"case in {line} is success: sample data is in ")
            return

        else:
            # if "where" in condition:
            #     condition = re.sub('where',  f"where  {col} is not null and ", condition)
            # else:
            #     condition = f"where {col} is not null" + condition
            # print(f"select ts, {col} {alias} from {table_expr} {re.sub('limit [0-9]*|offset [0-9]*','',condition)}")
            # tdSql.query(f"select _c0, {col} {alias} from {table_expr} {re.sub('limit [0-9]*|offset [0-9]*','',condition)}")
            # offset_val = condition.split("offset")[1].split(" ")[1] if "offset" in condition else 0
            # pre_sample = tdSql.queryResult
            # pre_len = tdSql.queryRows
            # for i in range(sample_len):
            #     if sample_result[pre_row:pre_row + step][i] not in pre_sample:
            #         tdLog.exit(f"case in {line} is failed: sample data is not in {group_name}")
            #     else:
            #         tdLog.info(f"case in {line} is success: sample data is in {group_name}")

            pass

    def sample_current_query(self) :

        # table schema :ts timestamp, c1 int, c2 float, c3 timestamp, c4 binary(16), c5 double, c6 bool
        #                 c7 bigint, c8 smallint, c9 tinyint, c10 nchar(16)

        # case1～6： numeric col:int/bigint/tinyint/smallint/float/double
        self.checksample()
        case2 =  {"col": "c2"}
        self.checksample(**case2)
        case3 =  {"col": "c5"}
        self.checksample(**case3)
        case4 =  {"col": "c7"}
        self.checksample(**case4)
        case5 =  {"col": "c8"}
        self.checksample(**case5)
        case6 =  {"col": "c9"}
        self.checksample(**case6)

        # # case7~8: nested query
        case7 = {"table_expr": f"(select c1 from {DBNAME}.stb1)"}
        self.checksample(**case7)
        case8 = {"table_expr": f"(select sample(c1, 1) c1 from {DBNAME}.stb1 group by tbname)"}
        self.checksample(**case8)

        # case9~10: mix with tbname/ts/tag/col
        case9 = {"alias": ", tbname"}
        self.checksample(**case9)
        case10 = {"alias": ", _c0"}
        self.checksample(**case10)
        case11 = {"alias": ", st1"}
        # self.checksample(**case11)
        tdSql.query(f"select sample( c1 , 1 ) , st1 from {DBNAME}.t1")

        case12 = {"alias": ", c1"}
        # self.checksample(**case12)

        tdSql.query(f"select sample( c1 , 1 ) , c1 from {DBNAME}.t1")

        # case13~15: with  single condition
        case13 = {"condition": "where c1 <= 10"}
        self.checksample(**case13)
        case14 = {"condition": "where c6 in (0, 1)"}
        self.checksample(**case14)
        case15 = {"condition": "where c1 between 1 and 10"}
        self.checksample(**case15)

        # case16:  with multi-condition
        case16 = {"condition": "where c6=1 or c6 =0"}
        self.checksample(**case16)

        # case17: only support normal table join
        case17 = {
            "col": "t1.c1",
            "table_expr": f"{DBNAME}.t1 t1 join {DBNAME}.t2 t2 on t1.ts = t2.ts",
        }
        self.checksample(**case17)
        # case18~19: with group by
        case19 = {
            "table_expr": f"{DBNAME}.stb1",
            "condition": "partition by tbname"
        }
        # self.checksample(**case19)

        # case20~21: with order by
        case20 = {"condition": "order by ts"}
        # self.checksample(**case20)
        case21 = {
            "table_expr": f"{DBNAME}.stb1",
            "condition": "partition by tbname order by tbname"
        }
        # self.checksample(**case21)

        # case22: with union
        case22 = {
            "condition": f"union all select sample( c1 , 1 ) from {DBNAME}.t2"
        }
        self.checksample(**case22)

        # case23: with limit/slimit
        case23 = {
            "condition": "limit 1"
        }
        self.checksample(**case23)

        # case24: value k range[1, 100], can be int or float, k = floor(k)
        case24 = {"k": 3}
        self.checksample(**case24)
        case25 = {"k": 2.999}
        self.checksample(**case25)
        case26 = {"k": 1000}
        self.checksample(**case26)

        pass

    def sample_error_query(self) -> None :
        # unusual test

        # form test
        err1 =  {"col": ""}
        self.checksample(**err1)          # no col
        err2 = {"sel": ""}
        self.checksample(**err2)          # no select
        err3 = {"func": "sample", "col": "", "m_comm": "", "k": "", "r_comm": ""}
        self.checksample(**err3)          # no sample condition: select sample from
        err4 = {"col": "", "m_comm": "", "k": ""}
        self.checksample(**err4)          # no sample condition: select sample() from
        err5 = {"func": "sample", "r_comm": ""}
        self.checksample(**err5)          # no brackets: select sample col, k from
        err6 = {"fr": ""}
        self.checksample(**err6)          # no from
        err7 = {"k": ""}
        self.checksample(**err7)          # no k
        err8 = {"table_expr": ""}
        self.checksample(**err8)          # no table_expr

        # err9 = {"col": "st1"}
        # self.checksample(**err9)          # col: tag
        tdSql.query(f"select sample(st1 ,1) from {DBNAME}.t1 ")
        # err10 = {"col": 1}
        # self.checksample(**err10)         # col: value
        # err11 = {"col": "NULL"}
        # self.checksample(**err11)         # col: NULL
        err12 = {"col": "%_"}
        self.checksample(**err12)         # col: %_
        err13 = {"col": "c3"}
        self.checksample(**err13)         # col: timestamp col
        err14 = {"col": "_c0"}
        # self.checksample(**err14)         # col: Primary key
        err15 = {"col": "avg(c1)"}
        # self.checksample(**err15)         # expr col
        err16 = {"col": "c4"}
        self.checksample(**err16)         # binary col
        err17 = {"col": "c10"}
        self.checksample(**err17)         # nchar col
        err18 = {"col": "c6"}
        self.checksample(**err18)         # bool col
        # err19 = {"col": "'c1'"}
        # self.checksample(**err19)         # col: string
        err20 = {"col": None}
        self.checksample(**err20)         # col: None
        # err21 = {"col": "''"}
        # self.checksample(**err21)         # col: ''
        err22 = {"col": "tt1.c1"}
        self.checksample(**err22)         # not table_expr col
        err23 = {"col": "t1"}
        self.checksample(**err23)         # tbname
        err24 = {"col": "stb1"}
        self.checksample(**err24)         # stbname
        err25 = {"col": "db"}
        self.checksample(**err25)         # datbasename
        # err26 = {"col": "True"}
        # self.checksample(**err26)         # col: BOOL 1
        # err27 = {"col": True}
        # self.checksample(**err27)         # col: BOOL 2
        err28 = {"col": "*"}
        self.checksample(**err28)         # col: all col
        err29 = {"func": "sample[", "r_comm": "]"}
        self.checksample(**err29)         # form: sample[col, k]
        err30 = {"func": "sample{", "r_comm": "}"}
        self.checksample(**err30)         # form: sample{col, k}
        err31 = {"col": "[c1]"}
        self.checksample(**err31)         # form: sample([col], k)
        err32 = {"col": "c1, c2"}
        self.checksample(**err32)         # form: sample(col, col2, k)
        err33 = {"col": "c1, 2"}
        self.checksample(**err33)         # form: sample(col, k1, k2)
        err34 = {"alias": ", count(c1)"}
        self.checksample(**err34)         # mix with aggregate function 1
        err35 = {"alias": ", avg(c1)"}
        self.checksample(**err35)         # mix with aggregate function 2
        err36 = {"alias": ", min(c1)"}
        self.checksample(**err36)         # mix with select function 1
        err37 = {"alias": ", top(c1, 5)"}
        self.checksample(**err37)         # mix with select function 2
        err38 = {"alias": ", spread(c1)"}
        self.checksample(**err38)         # mix with calculation function  1
        err39 = {"alias": ", diff(c1)"}
        self.checksample(**err39)         # mix with calculation function  2
        # err40 = {"alias": "+ 2"}
        # self.checksample(**err40)         # mix with arithmetic 1
        # tdSql.query(f"select sample(c1 , 1) + 2 from {dbname}.t1 ")
        err41 = {"alias": "+ avg(c1)"}
        # self.checksample(**err41)         # mix with arithmetic 2

        # err42 = {"alias": ", c1"}
        # self.checksample(**err42)
        tdSql.query(f"select sample( c1 , 1 ) , c1 from {DBNAME}.t1")
                 # mix with other col
        # err43 = {"table_expr": "stb1"}
        # self.checksample(**err43)         # select stb directly
        # err44 = {
        #     "col": "stb1.c1",
        #     "table_expr": "stb1, stb2",
        #     "condition": "where stb1.ts=stb2.ts and stb1.st1=stb2.st2 order by stb1.ts"
        # }
        # self.checksample(**err44)         # stb join
        tdSql.query(f"select sample( stb1.c1 , 1 )  from {DBNAME}.stb1 stb1, {DBNAME}.stb2 stb2 where stb1.ts=stb2.ts and stb1.st1=stb2.st2 order by stb1.ts")
        # err45 = {
        #     "condition": "where ts>0 and ts < now interval(1h) fill(next)"
        # }
        # self.checksample(**err45)         # interval
        tdSql.error(f"select sample( c1 , 1 )  from {DBNAME}.t1 where ts>0 and ts < now interval(1h) fill(next)")
        err46 = {
            "table_expr": f"{DBNAME}.t1",
            "condition": "group by c6"
        }
        # self.checksample(**err46)         # group by normal col

        err49 = {"k": "2021-01-01 00:00:00.000"}
        self.checksample(**err49)         # k: timestamp
        err50 = {"k": False}
        self.checksample(**err50)         # k: False
        err51 = {"k": "%"}
        self.checksample(**err51)         # k: special char
        err52 = {"k": ""}
        self.checksample(**err52)         # k: ""
        err53 = {"k": None}
        self.checksample(**err53)         # k: None
        err54 = {"k": "NULL"}
        self.checksample(**err54)         # k: null
        err55 = {"k": "binary(4)"}
        self.checksample(**err55)         # k: string
        err56 = {"k": "c1"}
        self.checksample(**err56)         # k: sring，col name
        err57 = {"col": "c1, 1, c2"}
        self.checksample(**err57)         # form: sample(col1, k1, col2, k2)
        err58 = {"col": "c1 cc1"}
        self.checksample(**err58)         # form: sample(col newname, k)
        err59 = {"k": "'1'"}
        # self.checksample(**err59)         # formL sample(colm, "1")
        err60 = {"k": "-1-(-2)"}
        # self.checksample(**err60)         # formL sample(colm, -1-2)
        err61 = {"k": 1001}
        self.checksample(**err61)         # k: right out of [1, 1000]
        err62 = {"k": -1}
        self.checksample(**err62)         # k: negative number
        err63 = {"k": 0}
        self.checksample(**err63)         # k: 0
        err64 = {"k": 2**63-1}
        self.checksample(**err64)         # k: max(bigint)
        err65 = {"k": 1-2**63}
        # self.checksample(**err65)         # k: min(bigint)
        err66 = {"k": -2**63}
        self.checksample(**err66)         # k: NULL
        err67 = {"k": 0.999999}
        self.checksample(**err67)         # k: left out of [1, 1000]

        pass

    def sample_test_data(self, tbnum:int, data_row:int, basetime:int, dbname="db") -> None :
        for i in range(tbnum):
            sql  = f"insert into {dbname}.t{i} values"
            sql1 = f"insert into {dbname}.tt{i} values"
            for j in range(data_row):
                    sql += f" ({basetime + (j+1)*10}, {random.randint(-200, -1)}, {random.uniform(200, -1)}, {basetime + random.randint(-200, -1)}, "
                    sql += f"'binary_{j}', {random.uniform(-200, -1)}, {random.choice([0,1])}, {random.randint(-200,-1)}, "
                    sql += f"{random.randint(-200, -1)}, {random.randint(-127, -1)}, 'nchar_{j}' )"

                    sql += f" ({basetime - (j+1) * 10}, {random.randint(1, 200)}, {random.uniform(1, 200)}, {basetime - random.randint(1, 200)}, "
                    sql += f"'binary_{j}_1', {random.uniform(1, 200)}, {random.choice([0, 1])}, {random.randint(1,200)}, "
                    sql += f"{random.randint(1,200)}, {random.randint(1,127)}, 'nchar_{j}_1' )"

                    sql1 += f" ({basetime-(j+1) * 10}, {random.randint(1, 200)})"
            tdSql.execute(sql)
            tdSql.execute(sql1)

    def sample_test_table(self,tbnum: int, dbname="db") -> None :
        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(f"create database  if not exists {dbname} keep 3650")

        tdSql.execute(
            f"create stable {dbname}.stb1 (\
                ts timestamp, c1 int, c2 float, c3 timestamp, c4 binary(16), c5 double, c6 bool, \
                c7 bigint, c8 smallint, c9 tinyint, c10 nchar(16)\
                ) \
            tags(st1 int)"
        )
        tdSql.execute(
            f"create stable {dbname}.stb2 (ts timestamp, c1 int) tags(st2 int)"
        )
        for i in range(tbnum):
            tdSql.execute(f"create table {dbname}.t{i} using {dbname}.stb1 tags({i})")
            tdSql.execute(f"create table {dbname}.tt{i} using {dbname}.stb2 tags({i})")

    def check_sample(self , sample_query , origin_query ):

        tdSql.query(origin_query)

        origin_datas = tdSql.queryResult

        tdSql.query(sample_query)

        sample_datas = tdSql.queryResult
        status = True
        for ind , sample_data in enumerate(sample_datas):
            if sample_data not in origin_datas:
                status = False

        if status:
            tdLog.info(" sample data is in datas groups ,successed sql is :  %s" % sample_query )
        else:
            tdLog.exit(" sample data is not in datas groups ,failed sql is :  %s" % sample_query )

    def basic_sample_query(self, dbname="db"):
        tdSql.execute(f" drop database if exists {dbname} ")
        tdSql.execute(f" create database if not exists {dbname} duration 120d ")
        tdSql.execute(
            f'''create table {dbname}.stb1
            (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp)
            tags (t1 int)
            '''
        )

        tdSql.execute(
            f'''
            create table {dbname}.t1
            (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp)
            '''
        )
        sql = "create table"
        for i in range(4):
            sql += f' {dbname}.ct{i+1} using {dbname}.stb1 tags ( {i+1} )'
        tdSql.execute(sql)  

        values1 = "values"
        values2 = "values" 
        for i in range(9):
                values1 += f" ( now()-{i*10}s, {1*i}, {11111*i}, {111*i}, {11*i}, {1.11*i}, {11.11*i}, {i%2}, 'binary{i}', 'nchar{i}', now()+{1*i}a )"
                values2 += f" ( now()-{i*90}d, {1*i}, {11111*i}, {111*i}, {11*i}, {1.11*i}, {11.11*i}, {i%2}, 'binary{i}', 'nchar{i}', now()+{1*i}a )"
        tdSql.execute(f"insert into {dbname}.ct1 {values1} {dbname}.ct4 {values2} ")

        sql = "insert into"
        sql += f" {dbname}.ct1 values (now()-45s, 0, 0, 0, 0, 0, 0, 0, 'binary0', 'nchar0', now()+8a )"
        sql += f" (now()+10s, 9, -99999, -999, -99, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )"
        sql += f" (now()+15s, 9, -99999, -999, -99, -9.99, NULL, 1, 'binary9', 'nchar9', now()+9a )"
        sql += f" (now()+20s, 9, -99999, -999, NULL, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )"

        sql += f" {dbname}.ct4 values (now()-810d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) "
        sql += f" (now()-400d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) "
        sql += f" (now()+90d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL  ) "
        tdSql.execute(sql)

        tdSql.execute(
            f'''insert into {dbname}.t1 values
            ( '2020-04-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            ( '2020-10-21 01:01:01.000', 1, 11111, 111, 11, 1.11, 11.11, 1, "binary1", "nchar1", now()+1a )
            ( '2020-12-31 01:01:01.000', 2, 22222, 222, 22, 2.22, 22.22, 0, "binary2", "nchar2", now()+2a )
            ( '2021-01-01 01:01:06.000', 3, 33333, 333, 33, 3.33, 33.33, 0, "binary3", "nchar3", now()+3a )
            ( '2021-05-07 01:01:10.000', 4, 44444, 444, 44, 4.44, 44.44, 1, "binary4", "nchar4", now()+4a )
            ( '2021-07-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            ( '2021-09-30 01:01:16.000', 5, 55555, 555, 55, 5.55, 55.55, 0, "binary5", "nchar5", now()+5a )
            ( '2022-02-01 01:01:20.000', 6, 66666, 666, 66, 6.66, 66.66, 1, "binary6", "nchar6", now()+6a )
            ( '2022-10-28 01:01:26.000', 7, 00000, 000, 00, 0.00, 00.00, 1, "binary7", "nchar7", "1970-01-01 08:00:00.000" )
            ( '2022-12-01 01:01:30.000', 8, -88888, -888, -88, -8.88, -88.88, 0, "binary8", "nchar8", "1969-01-01 01:00:00.000" )
            ( '2022-12-31 01:01:36.000', 9, -99999999999999999, -999, -99, -9.99, -999999999999999999999.99, 1, "binary9", "nchar9", "1900-01-01 00:00:00.000" )
            ( '2023-02-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            '''
        )

        # basic query for sample

        # params test for all
        tdSql.error(f"select sample(c1,c1) from {dbname}.t1 ")
        tdSql.error(f"select sample(c1,now) from {dbname}.t1 ")
        tdSql.error(f"select sample(c1,tbname) from {dbname}.t1 ")
        tdSql.error(f"select sample(c1,ts) from {dbname}.t1 ")
        tdSql.error(f"select sample(c1,false) from {dbname}.t1 ")
        tdSql.query(f"select sample(123,1) from {dbname}.t1 ")

        tdSql.query(f"select sample(c1,2) from {dbname}.t1 ")
        tdSql.checkRows(2)
        tdSql.query(f"select sample(c1,10) from {dbname}.t1 ")
        tdSql.checkRows(9)
        tdSql.query(f"select sample(c8,10) from {dbname}.t1 ")
        tdSql.checkRows(9)
        tdSql.query(f"select sample(c1,999) from {dbname}.t1 ")
        tdSql.checkRows(9)
        tdSql.query(f"select sample(c1,1000) from {dbname}.t1 ")
        tdSql.checkRows(9)
        tdSql.query(f"select sample(c8,1000) from {dbname}.t1 ")
        tdSql.checkRows(9)
        tdSql.error(f"select sample(c1,-1) from {dbname}.t1  ")

        # bug need fix
        # tdSql.query(f"select sample(c1 ,2) , 123 from {dbname}.stb1;")

        # all type support
        tdSql.query(f"select sample(c1 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c2 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c3 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c4 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c5 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c6 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c7 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c8 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c9 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        tdSql.query(f"select sample(c10 , 20 ) from {dbname}.ct4 ")
        tdSql.checkRows(9)

        # tdSql.query(f"select sample(t1 , 20 ) from {dbname}.ct1 ")
        # tdSql.checkRows(13)
        # filter data

        tdSql.query(f"select sample(c1, 20 ) from {dbname}.t1 where c1 is null ")
        tdSql.checkRows(1)

        tdSql.query(f"select sample(c1, 20 ) from {dbname}.t1 where c1 =6 ")
        tdSql.checkRows(1)

        tdSql.query(f"select sample(c1, 20 ) from {dbname}.t1 where c1 > 6 ")
        tdSql.checkRows(3)

        self.check_sample(f"select sample(c1, 20 ) from {dbname}.t1 where c1 > 6" , f"select c1 from {dbname}.t1 where c1 > 6")

        tdSql.query(f"select sample( c1 , 1 )  from {dbname}.t1 where c1 in (0, 1,2) ")
        tdSql.checkRows(1)

        tdSql.query(f"select sample( c1 ,3 )  from {dbname}.t1 where c1 between 1 and 10 ")
        tdSql.checkRows(3)

        self.check_sample(f"select sample( c1 ,3 )  from {dbname}.t1 where c1 between 1 and 10" ,f"select c1  from {dbname}.t1 where c1 between 1 and 10")

        # join

        tdSql.query(f"select sample( ct4.c1 , 1 )  from {dbname}.ct1 ct1, {dbname}.ct4 ct4 where ct4.ts=ct1.ts")

        # partition by tbname

        tdSql.query(f"select sample(c1,2) from {dbname}.stb1 partition by tbname")
        tdSql.checkRows(4)

        self.check_sample(f"select sample(c1,2) from {dbname}.stb1 partition by tbname" , f"select c1 from {dbname}.stb1 partition by tbname")

        # nest query
        # tdSql.query(f"select sample(c1,2) from (select c1 from {dbname}.t1); ")
        # tdSql.checkRows(2)

        # union all
        tdSql.query(f"select sample(c1,2) from {dbname}.t1 union all select sample(c1,3) from {dbname}.t1")
        tdSql.checkRows(5)

        # fill interval

        # not support mix with other function
        tdSql.query(f"select top(c1,2) , sample(c1,2) from {dbname}.ct1")
        tdSql.checkRows(2)
        tdSql.error(f"select max(c1) , sample(c1,2) from {dbname}.ct1")
        tdSql.query(f"select c1 , sample(c1,2) from {dbname}.ct1")

        # bug for mix with scalar
        tdSql.query(f"select 123 , sample(c1,100) from {dbname}.ct1")
        tdSql.query(f"select sample(c1,100)+2 from {dbname}.ct1")
        tdSql.query(f"select abs(sample(c1,100)) from {dbname}.ct1")

    def sample_test_run(self, dbname="db") :
        tdLog.printNoPrefix("==========support sample function==========")
        tbnum = 10
        nowtime = int(round(time.time() * 1000))
        per_table_rows = 10
        self.sample_test_table(tbnum)

        tdLog.printNoPrefix("######## no data test:")
        self.sample_current_query()
        self.sample_error_query()

        tdLog.printNoPrefix("######## insert only NULL test:")
        sql = "insert into"
        for i in range(tbnum):
            sql += f" {dbname}.t{i}(ts) values ({nowtime - 5})"
            sql += f" {dbname}.t{i}(ts) values ({nowtime + 5})"
        tdSql.execute(sql)
    
        self.sample_current_query()
        self.sample_error_query()

        tdLog.printNoPrefix("######## insert data in the range near the max(bigint/double):")
        self.sample_test_table(tbnum)

        sql = "insert into"
        sql += f" {dbname}.t1(ts, c1,c2,c5,c7) values ({nowtime - (per_table_rows + 1) * 10}, {2**31-1}, {3.4*10**38}, {1.7*10**308}, {2**63-1})"
        sql += f" {dbname}.t1(ts, c1,c2,c5,c7) values ({nowtime - (per_table_rows + 2) * 10}, {2**31-1}, {3.4*10**38}, {1.7*10**308}, {2**63-1})"
        tdSql.execute(sql)

        self.sample_current_query()
        self.sample_error_query()

        tdLog.printNoPrefix("######## insert data in the range near the min(bigint/double):")
        self.sample_test_table(tbnum)

        sql = "insert into"
        sql += f" {dbname}.t1(ts, c1,c2,c5,c7) values "
        sql += f" ({nowtime - (per_table_rows + 1) * 10}, {1-2**31}, {-3.4*10**38}, {-1.7*10**308}, {1-2**63})"
        sql += f" ({nowtime - (per_table_rows + 2) * 10}, {1-2**31}, {-3.4*10**38}, {-1.7*10**308}, {512-2**63})"
        tdSql.execute(sql)

        self.sample_current_query()
        self.sample_error_query()

        tdLog.printNoPrefix("######## insert data without NULL data test:")
        self.sample_test_table(tbnum)
        self.sample_test_data(tbnum, per_table_rows, nowtime)
        self.sample_current_query()
        self.sample_error_query()

        tdLog.printNoPrefix("######## insert data mix with NULL test:")
        sql = "insert into"
        for i in range(tbnum):
            sql += f" {dbname}.t{i}(ts) values ({nowtime})"
            sql += f" {dbname}.t{i}(ts) values ({nowtime-(per_table_rows+3)*10})"
            sql += f" {dbname}.t{i}(ts) values ({nowtime+(per_table_rows+3)*10})"
        tdSql.execute(sql)

        self.sample_current_query()
        self.sample_error_query()

        tdLog.printNoPrefix("######## check after WAL test:")
        tdSql.query(f"select * from information_schema.ins_dnodes")
        index = tdSql.getData(0, 0)
        tdDnodes.stop(index)
        tdDnodes.start(index)
        self.sample_current_query()
        self.sample_error_query()

        self.basic_sample_query()

    def sample_big_data(self, dbname="sample_db"):
        tdSql.execute(f"create database {dbname}")
        tdSql.execute("use sample_db")
        tdSql.execute(f"create stable {dbname}.st (ts timestamp ,c1 int ) tags(ind int)" )
        tdSql.execute(f"create table {dbname}.sub_tb using {dbname}.st tags(1)")

        sql = f"insert into {dbname}.sub_tb values"
        for i in range(2000):
            ts = self.ts+i*10
            sql += f" ({ts} ,{i})"
        tdSql.execute(sql)

        tdSql.query(f"select count(*) from {dbname}.st")
        tdSql.checkData(0,0,2000)
        tdSql.query(f"select sample(c1 ,1000) from {dbname}.st")
        tdSql.checkRows(1000)

        # bug need fix
        tdSql.query("select c1 ,t1, sample(c1,2) from db.stb1 partition by c1 ")
        tdSql.query("select sample(c1,2) from db.stb1 partition by c1 ")
        tdSql.query("select c1 ,ind, sample(c1,2) from sample_db.st partition by c1 ")

    def do_basic_sample(self):
        self.sample_test_run()
        self.sample_big_data()
        print("Basic SAMPLE ......................... [ passed ]")

    def do_sample_algorithms(self):
        tdSql.prepare("test_sample_algorithms", vgroups=2)
        tdSql.execute("CREATE STABLE meters "
                      "(ts TIMESTAMP, v INT, quality INT, phase INT, seq INT) "
                      "TAGS (site INT)")
        tdSql.execute("CREATE TABLE tt USING meters TAGS (1)")
        base = 1704067200000
        data = [(0, 10, 1), (1, 30, 1), (2, 5, 1), (3, 30, 1),
                (4, 7, 0), (5, 5, 0), (6, 20, 1), (60, 6, None),
                (61, None, 0), (62, 8, 1), (120, None, 1), (121, None, None)]
        for offset, value, quality in reversed(data):
            tdSql.execute(
                f"INSERT INTO tt VALUES ({base + offset * 1000}, "
                f"{'NULL' if value is None else value}, "
                f"{'NULL' if quality is None else quality}, "
                f"{offset // 60}, {offset})"
            )

        select = ("SELECT CAST(_wstart AS BIGINT), seq, "
                  "SAMPLE_M4(v, 'm4', quality = 0), quality = 0 FROM tt ")
        expected = [(base, 0, 10, False), (base, 1, 30, False),
                    (base, 2, 5, False), (base, 4, 7, True),
                    (base, 6, 20, False), (base + 60000, 60, 6, None),
                    (base + 60000, 61, None, True),
                    (base + 60000, 62, 8, False)]
        for window in ["INTERVAL(1m)", "SESSION(ts, 10s)",
                       "STATE_WINDOW(phase)",
                       "EXTERNAL_WINDOW((SELECT FIRST(ts), LAST(ts) FROM tt "
                       "INTERVAL(1m)) w)",
                       "EVENT_WINDOW START WITH seq IN (0, 60) "
                       "END WITH seq IN (6, 62)"]:
            tdSql.queryAndCheckResult([select + window + " ORDER BY ts"],
                                      [expected])
        tdSql.queryAndCheckResult(
            [select + "WHERE phase = 0 COUNT_WINDOW(7) ORDER BY ts DESC"],
            [expected[:5][::-1]]
        )

        tdSql.query("SELECT seq, SAMPLE_M4(v, 'last') FROM tt "
                    "WHERE seq IN (60, 61, 120, 121) INTERVAL(1m) ORDER BY ts")
        assert tdSql.queryResult == [(60, 6)]
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'm4'), "
                    "SAMPLE_M4(quality, 'last', seq = 121) FROM tt "
                    "WHERE seq >= 120 ORDER BY ts")
        assert tdSql.queryResult == [(120, None, 1), (121, None, None)]
        for expr in ("SAMPLE_M4(v)", "SAMPLE_M4(v, 'm4')",
                     "SAMPLE_M4(v, 'first,last,min,max')",
                     "SAMPLE_M4(v, 'm4', seq IN (3, 6))"):
            tdSql.query(f"SELECT seq, {expr} FROM tt WHERE phase = 0 "
                        "ORDER BY ts")
            assert tdSql.queryResult == [(i, data[i][1]) for i in (0, 1, 2, 6)]

        # The last non-NULL row already satisfies the retention condition.
        for selector, expected in (("m4", [(60, 6), (62, 8)]),
                                   ("last", [(62, 8)])):
            tdSql.query(f"SELECT seq, SAMPLE_M4(v, '{selector}', "
                        "seq IN (61, 62)) FROM tt WHERE phase = 1 "
                        "ORDER BY ts")
            assert tdSql.queryResult == expected

        for selectors, offsets in [
            ("first", [0]), ("last", [6]), ("min", [2]), ("max", [1]),
            (" Min , MAX ", [1, 2]), ("mAx,miN, max", [1, 2]),
            (" LAST , First, MAX, min ", [0, 1, 2, 6]),
            ("m4, M4", [0, 1, 2, 6]),
        ]:
            tdSql.query(f"SELECT seq, SAMPLE_M4(v, '{selectors}') FROM tt "
                        "WHERE phase = 0 ORDER BY ts")
            assert tdSql.queryResult == [(i, data[i][1]) for i in offsets]
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'Min', seq = 3), "
                    "SAMPLE_M4(quality, ' FIRST , last', seq = 5), "
                    "SAMPLE_M4(seq, 'MAX') FROM tt WHERE phase = 0 ORDER BY ts")
        assert tdSql.queryResult == [(i, data[i][1], data[i][2], i)
                                     for i in (0, 2, 3, 5, 6)]
        for invalid in ("", " ", ",min", "max,", "min, ,max", "avg",
                        "min，max", "reservoir,first", "max,reservoir",
                        "m4,reservoir", "reservoir,m4", "M4 , first",
                        "last,m4", "m4,min", "max, M4",
                        "first,last,min,max,m4",
                        "last_raw", "last_row", "last, LAST_ROW"):
            tdSql.error(f"SELECT SAMPLE_M4(v, '{invalid}') FROM tt")
        tdSql.error("SELECT SAMPLE_M4(v, quality) FROM tt")
        tdSql.queryAndCheckResult(
            ["SELECT seq, SAMPLE_M4(v, 'first', quality = 0) "
             "FROM tt INTERVAL(1m) ORDER BY ts",
             "SELECT seq, SAMPLE_M4(v, 'M4', v = 5) FROM tt "
             "WHERE phase = 0 ORDER BY ts",
             "SELECT seq, SAMPLE_M4(v, 'm4', v IS NULL AND quality = 0) "
             "FROM tt WHERE v IS NULL ORDER BY ts"],
            [[(0, 10), (4, 7), (60, 6), (61, None)],
             [(0, 10), (1, 30), (2, 5), (6, 20)], [(61, None)]]
        )
        tdSql.query("SELECT seq, SAMPLE(v, 2) FROM tt")
        assert len({row[0] for row in tdSql.queryResult}) == 2
        assert all(row[1] is not None for row in tdSql.queryResult)
        for suffix in ["WHERE phase = 2", "WHERE phase = 2 INTERVAL(1m)",
                       "WHERE phase = 8"]:
            tdSql.query(f"SELECT ts, SAMPLE_M4(v, 'm4') FROM tt {suffix}")
            tdSql.checkRows(0)

        tdSql.execute("CREATE TABLE tt2 USING meters TAGS (2)")
        tdSql.execute(f"INSERT INTO tt2 VALUES ({base}, -10, 0, 0, 200)")
        tdSql.queryAndCheckResult(
            ["SELECT site, seq, SAMPLE_M4(v, 'first', quality = 0) "
             "FROM meters PARTITION BY site ORDER BY site, ts"],
            [[(1, 0, 10), (1, 4, 7), (2, 200, -10)]]
        )
        tdSql.execute(f"INSERT INTO tt2 VALUES ({base + 1000}, -20, 1, 0, 201)")
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'm4'), site FROM meters")
        # Both extrema share a timestamp but come from different input rows.
        rows = tdSql.queryResult
        assert (1, 30, 1) in rows and (201, -20, 2) in rows
        assert (62, 8, 1) in rows and len(rows) == 4
        tdSql.query("SELECT CAST(_wstart AS BIGINT), seq, "
                    "SAMPLE_M4(v, 'first', quality = 0) "
                    "FROM tt INTERVAL(2m) SLIDING(1m) ORDER BY _wstart, ts")
        assert tdSql.queryResult == [
            (base - 60000, 0, 10), (base - 60000, 4, 7),
            (base, 0, 10), (base, 4, 7),
            (base + 60000, 60, 6), (base + 60000, 61, None),
        ]
        tdSql.queryAndCheckResult(
            ["SELECT seq, SAMPLE_M4(v, 'first', "
             "CASE WHEN quality = 0 THEN TRUE ELSE FALSE END) "
             "FROM tt ORDER BY ts"],
            [[(0, 10), (4, 7)]]
        )
        tdSql.error("SELECT SAMPLE_M4(v, 'm4'), SAMPLE(phase, 1) FROM tt")
        wide = ("SELECT seq, SAMPLE_M4(v, 'm4', quality = 0), "
                "SAMPLE_M4(quality, 'M4', seq IN (3, 120)), quality = 0 "
                "FROM tt INTERVAL(1m) ORDER BY ts")
        source = {i: (i, v, q, None if q is None else q == 0)
                  for i, v, q in data}
        required = {0, 1, 2, 3, 4, 6, 60, 61, 62, 120}
        tdSql.query(wide)
        assert tdSql.queryResult == [source[i] for i in sorted(required)]
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'm4'), "
                    "SAMPLE_M4(quality, 'm4'), SAMPLE_M4(phase, 'm4') "
                    "FROM tt WHERE phase = 0 ORDER BY ts")
        assert tdSql.queryResult == [(i, v, q, 0) for i, v, q in data
                                     if i in (0, 1, 2, 4, 6)]
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'm4') AS a, "
                    "SAMPLE_M4(quality, 'm4') AS b FROM meters "
                    "WHERE seq IN (1, 201) ORDER BY a")
        assert tdSql.queryResult == [(201, -20, 1), (1, 30, 1)]
        for order, expected in (
                ("b", [(1, 30, -30), (2, 5, -5)]),
                ("b DESC", [(2, 5, -5), (1, 30, -30)])):
            tdSql.query("SELECT seq, SAMPLE_M4(v, 'first') AS a, "
                        "SAMPLE_M4(-v, 'last') AS b FROM tt "
                        f"WHERE seq IN (1, 2) ORDER BY {order}")
            assert tdSql.queryResult == expected
        tdSql.execute("CREATE TABLE dense (ts TIMESTAMP, v INT)")
        for start in (0, 300):
            batch = " ".join(f"({base + i}, {i})"
                             for i in range(start, start + 300))
            tdSql.execute(f"INSERT INTO dense VALUES {batch}")
        tdSql.query("SELECT CAST(ts AS BIGINT), SAMPLE_M4(v, 'm4'), "
                    "SAMPLE_M4(-v, 'M4', v = 10) FROM dense ORDER BY ts")
        rows = tdSql.queryResult
        assert [v for _, v, _ in rows] == [0, 10, 599]
        assert all(ts == base + v and other == -v for ts, v, other in rows)
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'm4', seq = 121), "
                    "SAMPLE_M4(CAST(quality AS VARCHAR(10)), 'm4') "
                    "FROM tt ORDER BY ts")
        assert tdSql.queryResult == [
            (i, v, str(q) if q is not None else None) for i, v, q in data
            if i in (0, 1, 2, 4, 62, 120, 121)
        ]
        tdSql.query("SELECT CAST(_wstart AS BIGINT), SAMPLE_M4(v, 'm4') "
                    "FROM dense COUNT_WINDOW(10, 1)")
        full = {(base + start, i) for start in range(591)
                for i in (start, start + 9)}
        actual = [r for r in tdSql.queryResult if r[0] <= base + 590]
        assert set(actual) == full and len(actual) == len(full)
        for args in ("0", "'reservoir'", "'m4+1'", "NULL", "'m4', quality",
                     "'m4', AVG(v)", "'m4', TRUE, 1"):
            tdSql.error(f"SELECT SAMPLE_M4(v, {args}) FROM tt")
        for args in ("v", "v, 0", "v, 1001", "v, 'm4'", "v, 1, 'm4'",
                     "v, 1, 'reservoir'", "v, 1, 'm4', TRUE"):
            tdSql.error(f"SELECT SAMPLE({args}) FROM tt")
        tdSql.error("SELECT SAMPLE_M4() FROM tt")

        tdSql.execute("CREATE TABLE sample_m4 (ts TIMESTAMP, sample_m4 INT)")
        tdSql.execute(f"INSERT INTO sample_m4 VALUES ({base}, 3) "
                      f"({base + 1}, 9)")
        tdSql.query("SELECT SaMpLe_M4 /* predicate */ (sample_m4, 'first', "
                    "sample_m4 = 9) FROM sample_m4 ORDER BY ts")
        assert tdSql.queryResult == [(3,), (9,)]
        for args in ("v > 0, 'first'", "v, v > 0", "v, 'm4', v > 0, 1",
                     "v, 'm4', TRUE, v > 0"):
            tdSql.error(f"SELECT SAMPLE_M4({args}) FROM tt",
                        expectedErrno=0x80002600)

        for other in ("SAMPLE(v, 1)", "TOP(v, 1)", "BOTTOM(v, 1)",
                      "TAIL(v, 1)"):
            tdSql.error(f"SELECT SAMPLE_M4(v), {other} FROM tt")
            tdSql.error(f"SELECT {other}, SAMPLE_M4(v) FROM tt")
        tdSql.query("SELECT seq, SAMPLE_M4(v), "
                    "SAMPLE_M4(quality, 'last', seq = 3) "
                    "FROM tt WHERE phase = 0 ORDER BY ts")
        assert tdSql.queryResult == [
            (i, data[i][1], data[i][2]) for i in (0, 1, 2, 3, 6)
        ]

        for pred, expected in [
            ("keep_row", [(6, 20, 2)]),
            ("keep_row = TRUE AND seq < 6", [(0, 10, 2), (6, 20, 2)]),
        ]:
            source = (" FROM (SELECT ts, v, seq, 1 + 1 AS c, "
                      "CAST(1 AS BOOL) AS keep_row FROM tt WHERE phase = 0) q")
            tdSql.query("SELECT seq, SAMPLE_M4(v, 'last'), "
                        f"SAMPLE_M4(c, 'last', {pred})" + source)
            assert sorted(tdSql.queryResult) == expected

        tdSql.error("SELECT SAMPLE_M4(SLEEP(0)) FROM tt",
                    expectedErrno=0x8000264F)
        for window in ("", " INTERVAL(1m)"):
            for expr in ("SAMPLE(SYSDATE(), 2)", "SAMPLE_M4(SYSDATE())"):
                tdSql.query(f"SELECT {expr} FROM tt" + window)
                assert tdSql.queryResult
                assert all(row[0] is not None for row in tdSql.queryResult)
            tdSql.query("SELECT SAMPLE_M4(v, 'first', SYSDATE() > ts), "
                        "SAMPLE_M4(SYSDATE(), 'last') FROM tt" + window)
            assert tdSql.queryResult
            assert all(row[1] is not None for row in tdSql.queryResult)

        # Plain AGG with constant secondary SAMPLE expressions (must materialize
        # _select_value).
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'm4'), SAMPLE_M4(10, 'm4'), "
                    "SAMPLE_M4('tag', 'm4'), SAMPLE_M4(NULL, 'm4') "
                    "FROM tt WHERE phase = 0 ORDER BY ts")
        assert tdSql.queryResult == [
            (i, data[i][1], 10, "tag", None) for i in (0, 1, 2, 6)
        ]

        for k in (1, 2, 1000):
            sample = f"SAMPLE(v, {k})"
            tdSql.query(f"SELECT {sample} FROM tt WHERE phase = 2")
            assert tdSql.queryResult == [(None,)]
            tdSql.query(f"SELECT {sample} FROM tt WHERE phase = 99")
            tdSql.checkRows(0)
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'first', quality = 1) "
                    "FROM tt WHERE phase = 2")
        assert tdSql.queryResult == [(120, None)]

        for seqs, expected in (("120,121", [None, None]),
                               ("60,61", [6, None])):
            tdSql.query(f"SELECT SAMPLE(v, 2), "
                        f"SAMPLE(CAST(v AS VARCHAR(16)), 2), "
                        f"SAMPLE(seq, 2) FROM tt "
                        f"WHERE seq IN ({seqs})")
            assert [row[0] for row in tdSql.queryResult] == expected
            assert [row[1] for row in tdSql.queryResult] == [
                None if v is None else str(v) for v in expected
            ]
            assert {row[2] for row in tdSql.queryResult} == {
                int(seq) for seq in seqs.split(",")
            }

        for clause, key, null_group in (
                ("GROUP BY phase", "phase", 2),
                ("PARTITION BY phase", "phase", 2),
                ("INTERVAL(1m)", "CAST(_wstart AS BIGINT)", base + 120000)):
            for expr, expected in (("SAMPLE(v, 2)", [(null_group, None)]),
                                   ("SAMPLE_M4(v)", [])):
                tdSql.query(f"SELECT {key}, {expr} FROM tt "
                            f"WHERE phase >= 1 {clause}")
                rows = tdSql.queryResult
                assert [row for row in rows if row[0] == null_group] == expected
                assert sorted(row[1] for row in rows
                              if row[0] != null_group) == [6, 8]
            tdSql.query(f"SELECT {key}, SAMPLE(v, 2), SAMPLE(seq, 2) FROM tt "
                        f"WHERE phase >= 1 {clause}")
            assert sorted(row[1:] for row in tdSql.queryResult
                          if row[0] == null_group) == [(None, 120), (None, 121)]

        # GEOMETRY and JSON support first and last, but not extrema.
        # VARBINARY supports m4.
        tdSql.execute("CREATE STABLE typed_st "
                      "(ts TIMESTAMP, g GEOMETRY(100), vb VARBINARY(16), "
                      "b BLOB) "
                      "TAGS (j JSON)")
        tdSql.execute("CREATE TABLE typed_t1 USING typed_st "
                      "TAGS ('{\"k\":\"a\"}')")
        tdSql.execute("CREATE TABLE typed_t2 USING typed_st "
                      "TAGS ('{\"k\":\"b\"}')")
        tdSql.execute(f"INSERT INTO typed_t1 VALUES ({base}, "
                      "'POINT(1 2)', '\\x02', '\\x01')")
        tdSql.execute(f"INSERT INTO typed_t1 VALUES ({base + 1000}, "
                      "'POINT(3 4)', '\\x01', '\\x02')")
        tdSql.execute(f"INSERT INTO typed_t2 VALUES ({base + 2000}, "
                      "'POINT(5 6)', '\\x03', '\\x03')")
        for col, sel in [("b", "first"), ("b", "m4"),
                         ("g", "min"), ("g", "max"), ("g", "m4"),
                         ("j", "min"), ("j", "max"), ("j", "m4")]:
            tdSql.error(f"SELECT SAMPLE_M4({col}, '{sel}') FROM typed_st")
        tdSql.error("SELECT SAMPLE(b, 1) FROM typed_st")
        tdSql.query("SELECT CAST(ts AS BIGINT), SAMPLE_M4(g, 'first,last') "
                    "FROM typed_st ORDER BY ts")
        assert [row[0] for row in tdSql.queryResult] == [base, base + 2000]
        tdSql.query("SELECT CAST(ts AS BIGINT), SAMPLE_M4(j, 'first,last') "
                    "FROM typed_st ORDER BY ts")
        assert [row[0] for row in tdSql.queryResult] == [base, base + 2000]
        tdSql.query("SELECT CAST(ts AS BIGINT), SAMPLE_M4(vb, 'm4') "
                    "FROM typed_st ORDER BY ts")
        assert [row[0] for row in tdSql.queryResult] == [
            base, base + 1000, base + 2000
        ]

        # GROUP BY with selectors and preserve_when (phase=2 is all-NULL and
        # emits 0 rows).
        tdSql.query("SELECT phase, seq, SAMPLE_M4(v, 'm4', quality = 0) "
                    "FROM tt GROUP BY phase ORDER BY phase, ts")
        assert tdSql.queryResult == [
            (i // 60, i, v) for i, v, _ in data
            if i in (0, 1, 2, 4, 6, 60, 61, 62)
        ]

        # Subquery retaining vs dropping primary timestamp.
        tdSql.query("SELECT seq, SAMPLE_M4(v, 'm4') "
                    "FROM (SELECT ts, seq, v FROM tt WHERE phase = 0) "
                    "ORDER BY ts")
        assert tdSql.queryResult == [(i, data[i][1]) for i in (0, 1, 2, 6)]
        tdSql.error("SELECT SAMPLE_M4(v, 'm4') FROM (SELECT v FROM tt)")
        tdSql.error("SELECT SAMPLE_M4(v, 'first', quality = 0) "
                    "FROM (SELECT v, quality FROM tt)")

        # Cross-block extrema update (>4096 rows) carrying variable-length
        # subsidiary column.
        tdSql.execute("CREATE TABLE multiblock (ts TIMESTAMP, v INT, "
                      "label VARCHAR(32))")
        source_rows = {}
        for start in range(0, 5000, 500):
            vals = []
            for i in range(start, start + 500):
                if i == 4500:
                    v_i, lbl = -1000, "block2_min"
                elif i == 4600:
                    v_i, lbl = 99999, "block2_max"
                elif i == 4999:
                    v_i, lbl = 50, "block2_last"
                else:
                    v_i, lbl = i % 100, f"r{i}"
                source_rows[base + i] = (v_i, lbl)
                vals.append(f"({base + i}, {v_i}, '{lbl}')")
            tdSql.execute("INSERT INTO multiblock VALUES " + " ".join(vals))
        tdSql.query("SELECT CAST(ts AS BIGINT), SAMPLE_M4(v, 'm4'), label "
                    "FROM multiblock ORDER BY ts")
        assert tdSql.queryResult == [
            (base, 0, "r0"),
            (base + 4500, -1000, "block2_min"),
            (base + 4600, 99999, "block2_max"),
            (base + 4999, 50, "block2_last"),
        ]

        for label, expected in [
            ("block2_min", [0, 4500, 4600, 4999]),
            ("r99", [0, 1, 4500, 4600, 4999]),
        ]:
            tdSql.query("SELECT CAST(ts AS BIGINT), "
                        f"SAMPLE_M4(v, 'm4', label IN ('r1', '{label}')), "
                        "label FROM multiblock ORDER BY ts")
            assert tdSql.queryResult == [
                (base + i, *source_rows[base + i]) for i in expected
            ]

        tdSql.query("SELECT CAST(ts AS BIGINT), SAMPLE_M4(v, 'first'), label "
                    "FROM multiblock GROUP BY v % 2")
        rows = tdSql.queryResult
        assert sorted(rows) == [(base, 0, "r0"), (base + 1, 1, "r1")]
        assert all(source_rows[ts] == (v, label) for ts, v, label in rows)

        print("SAMPLE_M4 selectors .............. [ passed ]")

    def do_sample_extrema_and_timeline(self):
        db = "test_sample_extrema_and_timeline"
        tdSql.prepare(db, vgroups=2)
        base = 1704067200000
        tdSql.execute("CREATE TABLE floats "
                      "(ts TIMESTAMP, seq INT, f FLOAT, d DOUBLE)")
        tdSql.execute(f"INSERT INTO floats VALUES ({base}, 0, 0, 0) "
                      f"({base + 1}, 1, -1e-9, -1e-17) "
                      f"({base + 2}, 2, 1e-9, 1e-17) "
                      f"({base + 3}, 3, 0, 0)")
        for col in ("f", "d"):
            for selector, expected in (("min", [1]), ("max", [2]),
                                       ("m4", [0, 1, 2, 3])):
                tdSql.query(f"SELECT seq, SAMPLE_M4({col}, '{selector}') "
                            "FROM floats ORDER BY ts")
                assert [row[0] for row in tdSql.queryResult] == expected

        tdSql.execute("CREATE TABLE keyed "
                      "(ts TIMESTAMP, id INT PRIMARY KEY, v INT)")
        tdSql.execute(f"INSERT INTO keyed VALUES ({base}, 1, 20) "
                      f"({base}, 2, 20) ({base + 1}, 1, 30) "
                      f"({base + 1}, 2, 30)")
        for source in ("keyed", "(SELECT ts, id, v FROM keyed "
                                "ORDER BY ts DESC, id DESC)"):
            for selector, expected in (("first", (1, 20)),
                                       ("min", (1, 20)),
                                       ("max", (1, 30)),
                                       ("last", (2, 30))):
                tdSql.query(f"SELECT id, SAMPLE_M4(v, '{selector}') "
                            f"FROM {source}")
                assert tdSql.queryResult == [expected]
            tdSql.query("SELECT id, SAMPLE_M4(v, 'first', v = 20) "
                        f"FROM {source}")
            assert tdSql.queryResult == [(1, 20)]
            tdSql.query("SELECT id, SAMPLE_M4(v, 'last'), "
                        "SAMPLE_M4(id, 'first', v = 20) "
                        f"FROM {source} ORDER BY ts")
            assert tdSql.queryResult == [(1, 20, 1), (2, 30, 2)]

        tdSql.query("SELECT id, SAMPLE_M4(v, 'last') FROM keyed "
                    "INTERVAL(1m)")
        assert tdSql.queryResult == [(2, 30)]

        bucket = ("FROM (SELECT TIMETRUNCATE(ts, 1m) AS bucket, id, v "
                  "FROM keyed WHERE (v = 20 AND id = 2) OR "
                  "(v = 30 AND id = 1)) q")
        for selector, expected in (("first", (1, 30)), ("last", (2, 20))):
            tdSql.query(f"SELECT id, SAMPLE_M4(v, '{selector}') {bucket}")
            assert tdSql.queryResult == [expected]

        tdSql.execute("CREATE STABLE keyed_st "
                      "(ts TIMESTAMP, id VARCHAR(16) PRIMARY KEY, v INT) "
                      "TAGS (site INT)")
        for site in range(16):
            tdSql.execute(f"CREATE TABLE keyed_{site} USING keyed_st "
                          f"TAGS ({site})")
        tdSql.query("SELECT table_name, vgroup_id "
                    "FROM information_schema.ins_tables "
                    f"WHERE db_name = '{db}' AND stable_name = 'keyed_st' "
                    "ORDER BY table_name")
        tables_by_vgroup = {}
        for name, vgroup in tdSql.queryResult:
            tables_by_vgroup.setdefault(vgroup, name)
        assert len(tables_by_vgroup) == 2
        left, right = tables_by_vgroup.values()
        tdSql.execute(f"INSERT INTO {left} VALUES ({base}, 'z', 10) "
                      f"({base + 1}, 'b', 30) "
                      f"{right} VALUES ({base}, 'aa', 10) "
                      f"({base + 1}, 'a', 30) ({base + 1}, 'bb', NULL)")
        for selector, expected in (("first", ("aa", 10)),
                                   ("min", ("aa", 10)),
                                   ("last", ("b", 30))):
            tdSql.query(f"SELECT id, SAMPLE_M4(v, '{selector}') FROM keyed_st")
            assert tdSql.queryResult == [expected]
        tdSql.query("SELECT id, SAMPLE_M4(v, 'first', v = 10) "
                    "FROM keyed_st")
        assert tdSql.queryResult == [("aa", 10)]

        tdSql.execute("CREATE TABLE timeline "
                      "(ts TIMESTAMP, ordinary TIMESTAMP, v INT)")
        tdSql.execute("INSERT INTO timeline "
                      f"VALUES ({base}, {base + 1000}, 10) "
                      f"({base + 1000}, {base}, 20)")
        samplers = (("SAMPLE_M4(v, 'first')", 10),
                    ("SAMPLE_M4(v, 'last')", 20),
                    ("SAMPLE_M4(v, 'first', v > 0)", 10))
        sources = [
            "SELECT ordinary, ts AS primary_ts, v FROM timeline "
            "ORDER BY ordinary",
            "SELECT CAST(ts AS TIMESTAMP) AS event_time, v FROM timeline",
            "SELECT CAST(primary_ts AS TIMESTAMP) AS event_time, v FROM "
            "(SELECT CAST(ts AS TIMESTAMP) AS primary_ts, v FROM timeline)",
            "SELECT _wstart AS window_ts, SUM(v) AS v FROM timeline "
            "INTERVAL(1s)",
            "SELECT TIMETRUNCATE(ts, 1m) AS bucket, ts AS event_time, v "
            "FROM timeline WHERE v = 10 UNION ALL "
            "SELECT TIMETRUNCATE(ts, 1m), CAST(ts AS TIMESTAMP), v "
            "FROM timeline WHERE v = 20",
        ]
        for timestamp in ("ts", "CAST(ts AS TIMESTAMP)"):
            for projection in (f"TIMETRUNCATE(ts, 1m) AS bucket, {timestamp}",
                               f"{timestamp}, TIMETRUNCATE(ts, 1m) AS bucket"):
                sources.append(f"SELECT {projection}, v FROM timeline")
            sources.append("SELECT bucket, event_time, v FROM "
                           f"(SELECT TIMETRUNCATE(ts, 1m) AS bucket, "
                           f"{timestamp} AS event_time, v FROM timeline)")
        for source in sources:
            for sampler, expected in samplers:
                tdSql.query(f"SELECT {sampler} FROM ({source}) src")
                assert tdSql.queryResult == [(expected,)]
        for time_expr in ("ordinary", "CAST(ordinary AS TIMESTAMP)",
                          "CAST(v AS TIMESTAMP)",
                          "CAST(CAST(ts AS BIGINT) AS TIMESTAMP)"):
            for sampler, _ in samplers:
                tdSql.error(f"SELECT {sampler} FROM "
                            f"(SELECT {time_expr} AS event_time, v "
                            "FROM timeline) src", expectedErrno=0x80002674)

        tdSql.execute("CREATE TABLE timeline_peer (ts TIMESTAMP, v INT)")
        tdSql.execute(f"INSERT INTO timeline_peer VALUES ({base}, 100) "
                      f"({base + 1000}, 200)")
        join_source = "FROM timeline a JOIN timeline_peer b ON a.ts = b.ts"
        cases = (
            ("SAMPLE_M4(a.v, 'first', b.v = 200)", [(10,), (20,)]),
            ("SAMPLE_M4(a.v + b.v, 'first')", [(110,)]),
            ("SAMPLE_M4(a.v, 'first'), SAMPLE_M4(b.v, 'last')",
             [(10, 100), (20, 200)]),
        )
        for projection, expected in cases:
            tdSql.query(f"SELECT {projection} {join_source} ORDER BY a.ts")
            assert tdSql.queryResult == expected
        query = ("SELECT a.v, SAMPLE_M4(b.v, 'last', a.v = 10) "
                 "FROM timeline a JOIN timeline_peer b ON a.ordinary = b.ts")
        by_left_ts = [(10, 200), (20, 100)]
        tdSql.query(query)
        assert sorted(tdSql.queryResult) == by_left_ts
        for order, expected in (("a.ts", by_left_ts),
                                ("a.ts DESC", by_left_ts[::-1]),
                                ("b.ts", by_left_ts[::-1])):
            tdSql.query(f"{query} ORDER BY {order}")
            assert tdSql.queryResult == expected

        sources = (
            ("timeline a JOIN timeline_peer b", 200),
            ("timeline_peer b JOIN timeline a", 100),
            ("(SELECT ordinary, v FROM timeline) a JOIN timeline_peer b", 100),
            ("(SELECT ordinary, CAST(ts AS TIMESTAMP) AS event, v "
             "FROM timeline) a JOIN timeline_peer b", 200),
        )
        for tables, expected in sources:
            tdSql.query("SELECT SAMPLE_M4(b.v, 'first', a.v < 0) "
                        f"FROM {tables} ON a.ordinary = b.ts")
            assert tdSql.queryResult == [(expected,)]
        tdSql.query("SELECT SAMPLE_M4(b.v, 'first', a.v < 0) FROM "
                    "TEXT(event_ts TIMESTAMP, v INT) VALUES "
                    "('2024-01-01 00:00:00', 1) a JOIN timeline_peer b "
                    "ON a.v = b.v / 100")
        assert tdSql.queryResult == [(100,)]
        tdSql.query("SELECT a.v, SAMPLE_M4(b.id, 'first', b.v = 20) "
                    "FROM timeline a JOIN keyed b ON a.ts = b.ts")
        assert tdSql.queryResult in ([(10, 1)], [(10, 2)])
        tdSql.error("SELECT SAMPLE_M4(a.v + b.v, 'first') FROM timeline a "
                    "FULL JOIN timeline_peer b ON a.ts = b.ts",
                    expectedErrno=0x80002674)
        tdSql.query(f"SELECT SAMPLE_M4(a.v, 'first') {join_source}")
        assert tdSql.queryResult == [(10,)]
        tdSql.query(f"SELECT SAMPLE_M4(b.v, 'first', b.v = 200), "
                    f"SAMPLE_M4(b.v, 'last') {join_source} ORDER BY b.ts")
        assert tdSql.queryResult == [(100, 100), (200, 200)]

        tdSql.query("SELECT SAMPLE(3, 1)")
        assert tdSql.queryResult == [(3,)]
        for sql in ("SELECT SAMPLE_M4(3, 'm4')",
                    "SELECT SAMPLE_M4(CAST(NULL AS INT), 'm4')",
                    "SELECT SAMPLE_M4(3, 'first', TRUE)"):
            tdSql.error(sql, expectedErrno=0x80002674)

        print("SAMPLE extrema and timeline .............. [ passed ]")

    def do_sample_sources(self):
        tdSql.query("SELECT SAMPLE_M4(b.v, 'first') FROM timeline a "
                    "JOIN timeline_peer b ON a.ordinary = b.ts")
        assert tdSql.queryResult == [(100,)]
        for sampler in ("SAMPLE_M4(a.v, 'first', a.v IS NULL)",
                        "SAMPLE_M4(3, 'first')"):
            tdSql.error(f"SELECT {sampler} FROM timeline a FULL JOIN "
                        "timeline_peer b ON a.ts = b.ts",
                        expectedErrno=0x80002674)
        tdSql.query("SELECT SAMPLE_M4(3, 'first') FROM "
                    "(SELECT ordinary, v FROM timeline) a JOIN "
                    "timeline_peer b ON a.ordinary = b.ts")
        assert tdSql.queryResult == [(3,)]
        tdSql.error("SELECT SAMPLE_M4(a.v, 'first') FROM "
                    "(SELECT ordinary, v FROM timeline) a JOIN "
                    "timeline_peer b ON a.ordinary = b.ts",
                    expectedErrno=0x80002674)
        tdSql.execute("CREATE TABLE sparse (ts TIMESTAMP, v INT)")
        tdSql.execute("INSERT INTO sparse VALUES (1704067200000, 5)")
        for tables in ("(timeline a LEFT JOIN sparse b ON a.ts = b.ts)",
                       "(sparse b RIGHT JOIN timeline a ON a.ts = b.ts)"):
            tdSql.query("SELECT a.v, SAMPLE_M4(b.v, 'first', "
                        f"b.v IS NULL) FROM {tables} JOIN timeline_peer c "
                        "ON a.ts = c.ts ORDER BY a.ts")
            assert tdSql.queryResult == [(10, 5), (20, None)]
        tdSql.query("SELECT SAMPLE_M4(a.v, 'last') FROM (timeline a JOIN "
                    "timeline_peer b ON a.ts = b.ts) LEFT JOIN sparse c "
                    "ON a.ts = c.ts")
        assert tdSql.queryResult == [(20,)]

        with TemporaryDirectory() as tmpdir:
            csv = Path(tmpdir) / "readings.csv"
            csv.write_text("2024-01-01 00:00:01,7\n2024-01-01 00:00:02,9\n",
                           encoding="utf-8")
            source_file = csv.as_posix().replace("'", "''")
            sources = (
                "TEXT(event_ts TIMESTAMP, v INT) VALUES "
                "('2024-01-01 00:00:01',7) ('2024-01-01 00:00:02',9) t",
                f"FILE('{source_file}', 'event_ts TIMESTAMP, v INT') f",
            )
            for source in sources:
                tdSql.query(f"SELECT SAMPLE_M4(v, 'first') FROM {source}")
                assert tdSql.queryResult == [(7,)]
                tdSql.query("SELECT SAMPLE_M4(v, 'first', v = 9) "
                            f"FROM {source} ORDER BY event_ts")
                assert tdSql.queryResult == [(7,), (9,)]
        tdSql.query("SELECT SAMPLE_M4(v_p, 'first') FROM "
                    "TABLE(TIME_ALIGN(TABLE keyed, FALSE, 'v:prev:_p'))")
        assert tdSql.queryResult == [(20,)]

        print("SAMPLE on rowsets and joins .............. [ passed ]")

    def do_sample_correlation(self):
        sub = "(SELECT {} FROM timeline_peer h LIMIT 1)"
        for expr in ("SAMPLE_M4(r.v, 'first')",
                     "SAMPLE_M4(r.v, 'first', r.v > 0)"):
            tdSql.error(f"SELECT {sub.format(expr)} FROM timeline r",
                        expectedErrno=0x8000264F)
        tdSql.query(f"SELECT {sub.format('SUM(r.v)')} FROM timeline r")
        assert tdSql.queryResult == [(30,)]
        tdSql.query("SELECT r.v, (SELECT SAMPLE_M4(h.v, 'first') "
                    "FROM timeline_peer h WHERE h.ts = r.ts LIMIT 1) "
                    "FROM timeline r ORDER BY r.ts")
        assert tdSql.queryResult == [(10, 100), (20, 200)]

        print("SAMPLE in correlated subqueries .............. [ passed ]")

    def do_sample_window_rows(self):
        base = 1704067200000
        values = [10, 30, 5, 30, 7, 5, 20]
        query = ("SELECT CAST(_wstart AS BIGINT), CAST(ts AS BIGINT), "
                 "SAMPLE_M4(v, 'first'), "
                 "SAMPLE_M4(seq, 'last', quality = 0) FROM tt WHERE phase = 0 ")
        for window, starts in (
                ("COUNT_WINDOW(3, 1)", range(len(values))),
                ("EVENT_WINDOW START WITH seq IN (0, 4) "
                 "END WITH seq IN (2, 6)", (0, 4))):
            tdSql.query(query + window)
            expected = []
            for start in starts:
                end = min(start + 2, len(values) - 1)
                positions = {start, end}
                hits = [i for i in (4, 5) if start <= i <= end]
                if hits and end not in hits:
                    positions.add(hits[0])
                expected.extend((base + start * 1000,
                                 base + i * 1000, values[i], i)
                                for i in positions)
            assert sorted(tdSql.queryResult) == sorted(expected)

        tdSql.execute("CREATE TABLE window_counts (ts TIMESTAMP, v INT)")
        for i, value in enumerate(("1", "2", "3", "NULL", "NULL", "NULL")):
            tdSql.execute(f"INSERT INTO window_counts VALUES "
                          f"({base + i}, {value})")
        for expr in ("SAMPLE(v, 2)", "SAMPLE_M4(v)"):
            tdSql.query(f"SELECT CAST(_wstart AS BIGINT), {expr} "
                        "FROM window_counts COUNT_WINDOW(2) ORDER BY _wstart")
            expected = [(base, 1), (base, 2), (base + 2, 3)]
            if expr == "SAMPLE(v, 2)":
                expected.append((base + 4, None))
            assert sorted(tdSql.queryResult) == expected

        tdSql.execute("CREATE TABLE event_counts (ts TIMESTAMP, v INT)")
        for i, flag in enumerate((1, 0, 1, 1, -1, 1, 1, 0, -1)):
            tdSql.execute(f"INSERT INTO event_counts VALUES "
                          f"({base + i}, {flag})")
        tdSql.query("SELECT CAST(_wstart AS BIGINT), SAMPLE_M4(v, 'first') "
                    "FROM event_counts EVENT_WINDOW START WITH v=1 "
                    "END WITH v=-1 TRUE_FOR(COUNT 4, START(COUNT 2))")
        assert tdSql.queryResult == [(base + 5, 1)]

        print("SAMPLE overlapping windows .............. [ passed ]")

    def do_sample_window_consumers(self):
        base = 1704067200000
        values = [2, 10, -7, 1, 3, 8]
        for table in ("win_input", "win_peer"):
            tdSql.execute(f"CREATE TABLE {table} (ts TIMESTAMP, v INT)")
            rows = " ".join(f"({base + i}, {v})" for i, v in enumerate(values))
            tdSql.execute(f"INSERT INTO {table} VALUES {rows}")
        for order in ("_wstart", "_wend", "ts"):
            for direction in ("ASC", "DESC"):
                query = (f"SELECT CAST({order} AS BIGINT), "
                         "CAST(ts AS BIGINT), SAMPLE_M4(v, 'm4') "
                         "FROM win_input INTERVAL(2a) "
                         f"ORDER BY {order} {direction}")
                tdSql.query(query)
                rows = tdSql.queryResult
                assert sorted((ts, val) for _, ts, val in rows) == [
                    (base + i, v) for i, v in enumerate(values)
                ]
                keys = [key for key, _, _ in rows]
                assert keys == sorted(keys, reverse=direction == "DESC")
                assert len(set(keys)) == (6 if order == "ts" else 3)
                tdSql.query(f"EXPLAIN {query}")
                has_sort = any("-> Sort" in str(row[0])
                               for row in tdSql.queryResult)
                assert has_sort == (order == "ts"), tdSql.queryResult
        expected = [(base + i, values[i], values[i]) for i in (0, 1, 2, 5)]
        for window in ("SESSION(ts, 10s)", "COUNT_WINDOW(6)",
                       "INTERVAL(1m) LIMIT 20"):
            for hint in ("", "/*+ MERGE_JOIN() */", "/*+ HASH_JOIN() */"):
                query = (f"SELECT {hint} CAST(a.ts AS BIGINT), a.s, b.v FROM "
                         "(SELECT ts, SAMPLE_M4(v, 'm4') AS s FROM win_input "
                         f"{window}) a JOIN win_peer b ON a.ts = b.ts")
                tdSql.query(query)
                assert sorted(tdSql.queryResult) == expected, query
                if hint:
                    tdSql.query(f"EXPLAIN {query}")
                    plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
                    if "MERGE_JOIN" in hint:
                        assert "algo=Merge" in plan and "Sort" in plan, plan
                    else:
                        assert "algo=Hash" in plan, plan

        query = ("SELECT /*+ MERGE_JOIN() */ CAST(a.w AS BIGINT), a.s, b.v "
                 "FROM (SELECT _wstart AS w, SAMPLE_M4(v, 'm4') AS s "
                 "FROM win_input INTERVAL(2a) ORDER BY _wstart) a "
                 "JOIN win_peer b ON a.w = b.ts")
        tdSql.query(query)
        expected = [(base + i - i % 2, value, values[i - i % 2])
                    for i, value in enumerate(values)]
        assert sorted(tdSql.queryResult) == sorted(expected)
        tdSql.query(f"EXPLAIN {query}")
        assert any("algo=Merge" in row[0] for row in tdSql.queryResult)

        print("SAMPLE window ordering .............. [ passed ]")

    def do_sample_column_privileges(self):
        tdSql.query("SHOW GRANTS")
        if "oss" in tdSql.getData(0, 0).lower():
            pytest.skip("Column grants require the enterprise edition")
        db = "test_sample_column_privileges"
        tdSql.prepare(db)
        tdSql.execute("CREATE TABLE keyed "
                      "(ts TIMESTAMP, id INT PRIMARY KEY, v INT)")
        tdSql.execute("INSERT INTO keyed VALUES (1704067200000, 2, 22) "
                      "(1704067200000, 1, 11)")
        user = "sample_column_reader"
        password = "Sample_123!"
        tdSql.execute(f"DROP USER IF EXISTS {user}")
        tdSql.execute(f"CREATE USER {user} PASS '{password}'")
        try:
            tdSql.execute(f"GRANT USE ON DATABASE {db} TO {user}")
            tdSql.execute(f"GRANT SELECT(ts, v) ON TABLE {db}.keyed TO {user}")
            with closing(taos.connect(user=user, password=password,
                                      host=self.host, port=self.port)) as conn:
                with closing(conn.cursor()) as cursor:
                    reader = TDSql()
                    reader.init(cursor)
                    reader.query("SELECT SAMPLE_M4(v, 'first') "
                                 f"FROM {db}.keyed")
                    assert reader.queryResult in ([(11,)], [(22,)])
                    for projection in ("id, SAMPLE_M4(v, 'first')",
                                       "SAMPLE_M4(v, 'first', id = 1)"):
                        reader.error(f"SELECT {projection} FROM {db}.keyed",
                                     expectedErrno=0x800026E1)
        finally:
            tdSql.execute(f"DROP USER {user}")

        print("SAMPLE column privileges .............. [ passed ]")

    def do_sample_join_cli(self):
        db = "test_sample_join_cli"
        tdSql.prepare(db)
        tdSql.execute("CREATE TABLE readings (ts TIMESTAMP, v INT, grp INT)")
        tdSql.execute("CREATE TABLE limits (ts TIMESTAMP, v INT, grp INT)")
        tdSql.execute("INSERT INTO readings VALUES (1704067202000, 10, 1) "
                      "(1704067203000, NULL, 2) (1704067204000, 30, 3)")
        tdSql.execute("INSERT INTO limits VALUES (1704067200000, 200, 2) "
                      "(1704067201000, 100, 1)")
        options = f'-c "{self.cfg_path}" -h {self.host} -P {self.port} -d {db}'
        for tables in ("readings a LEFT ASOF JOIN limits b",
                       "limits b RIGHT ASOF JOIN readings a"):
            source = f"FROM {tables} ON a.ts >= b.ts AND a.grp = b.grp"
            cases = (
                ("SAMPLE_M4(b.v, 'last', a.grp < 0)", ["200"]),
                ("SAMPLE_M4(a.v, 'first', b.v = 200)", ["10", "NULL"]),
                ("SAMPLE_M4(a.grp, 'first', b.v IS NULL)", ["1", "3"]),
            )
            for projection, expected in cases:
                sql = f"SELECT {projection} AS sampled {source}"
                output = self.taos(f'{options} -s "{sql}"', checkRun=True)
                count = len(expected)
                assert any(f"Query OK, {count} row(s)" in s for s in output)
                assert all(any(s.strip().strip("|").strip() == value
                               for s in output) for value in expected), output

        print("SAMPLE ASOF joins .............. [ passed ]")

    #
    # ------------------ main ------------------
    #
    def test_func_ts_sample(self):
        """ Fun: sample()

        1. Basic query for different params
        2. Query on super/child/normal table
        3. Support data types
        4. Error cases
        5. Query with where condition
        6. Query with partition/group/order by
        8. Query with union/join/range/interval
        9. Query with null value
        10. Query with big data

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-9-30 Alex Duan Migrated from
              uncatalog/system-test/2-query/test_sample.py

        """
        self.do_basic_sample()

    def test_sample_algorithms(self):
        """SAMPLE_M4 selectors and conditional row preservation

        1. Select extrema and retain an uncovered match in each window.
        2. Check NULLs, ties, deduplication, row identity and order.
        3. Reject invalid selectors, argument counts and predicates.
        4. Check sliding window output and window consumers in joins.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-10 Tony Zhang Added sampling algorithm coverage
        """
        self.do_sample_algorithms()
        self.do_sample_window_rows()
        self.do_sample_window_consumers()

    def test_sample_extrema_and_timeline(self):
        """SAMPLE_M4 preserves exact extrema and orders equal timestamps by key

        1. Preserve distinct near-zero FLOAT and DOUBLE extrema.
        2. Resolve equal timestamps using integer and variable-length keys.
        3. Order variable-length composite keys across distinct vgroups.
        4. Require a primary timestamp for timeline-dependent calls.
        5. Select across JOIN inputs using the first available timeline.
        6. Check rowset timestamps, TIME_ALIGN, and correlated aggregates.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Jira: None
        """
        self.do_sample_extrema_and_timeline()
        self.do_sample_sources()
        self.do_sample_correlation()

    def test_sample_join_cli(self):
        """Select and preserve joined rows through the taos CLI

        1. Use LEFT and RIGHT ASOF joins with different input timestamp orders.
        2. Check the last non-NULL sample against the preserved input timeline.
        3. Preserve a NULL sample and an unmatched outer row by predicate.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Jira: None
        """
        self.do_sample_join_cli()

    def test_sample_column_privileges(self):
        """Apply column grants to SAMPLE_M4 on composite primary keys

        1. Sample a granted column when the tie-breaking key is unavailable.
        2. Reject explicit references to a key without SELECT permission.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Jira: None
        """
        self.do_sample_column_privileges()
