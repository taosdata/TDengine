from new_test_framework.utils import tdSql

class TestSetXnodeTaskOption:
    def _accept(self, sql, name=None, via=None, parser=None):
        created = False
        try:
            tdSql.execute(sql, queryTimes=1)
            created = True
        except Exception as err:
            low = str(err).lower()
            assert "option name for xnode should not be empty" not in low, (sql, err)
            assert "option trigger must be string" not in low, (sql, err)
            assert "option parser must be string" not in low, (sql, err)
            assert "option health must be string" not in low, (sql, err)
            assert "invalid xnode task option via" not in low, (sql, err)
            assert "reaches max options number" not in low, (sql, err)
            assert "length <=" not in low, (sql, err)
        tdSql.query("SHOW XNODE TASKS")
        if created and name is not None:
            tdSql.query("SHOW XNODE TASKS WHERE name = '%s'" % name)
            tdSql.checkRows(1)
            if via is not None:
                assert int(tdSql.queryResult[0][5]) == via
            if parser is not None:
                got = tdSql.queryResult[0][4]
                if isinstance(got, (bytes, bytearray)):
                    got = got.decode()
                assert parser in str(got)
            tdSql.execute("DROP XNODE TASK '%s'" % name, queryTimes=1)

    def test_set_xnode_task_option(self):
        """Set xnode task options and reject invalid values

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.query("SHOW XNODE TASKS")

        self._accept(
            "CREATE XNODE TASK 't_ok_opt' FROM 'f1' TO 't1' WITH parser 'p1' transform 'p2' health '' via '3' trigger 'manual' labels 'x'",
            name="t_ok_opt",
            via=3,
            parser="p2",
        )
        self._accept(
            "CREATE XNODE TASK 't_health' FROM 'f1' TO 't1' WITH health 'ok' via '2'",
            name="t_health",
            via=2,
        )
        self._accept(
            "CREATE XNODE TASK 't_dup_parser' FROM 'f1' TO 't1' WITH parser 'first' parser 'second'",
            name="t_dup_parser",
            parser="second",
        )

        tdSql.error(
            "CREATE XNODE TASK 't_empty_key' FROM 'f1' TO 't1' WITH `` 'x'",
            expectedErrno=0x2600,
            expectErrInfo="Option name for xnode should not be empty",
            fullMatched=False,
        )
        tdSql.error(
            "CREATE XNODE TASK 't_trig_int' FROM 'f1' TO 't1' WITH status 'created' trigger 1",
            expectedErrno=0x2600,
            expectErrInfo="Option trigger must be string",
            fullMatched=False,
        )
        tdSql.error(
            "CREATE XNODE TASK 't_parser_int' FROM 'f1' TO 't1' WITH parser 1",
            expectedErrno=0x2600,
            expectErrInfo="Option parser must be string",
            fullMatched=False,
        )
        tdSql.error(
            "CREATE XNODE TASK 't_transform_int' FROM 'f1' TO 't1' WITH transform 1",
            expectedErrno=0x2600,
            expectErrInfo="Option parser must be string",
            fullMatched=False,
        )
        tdSql.error(
            "CREATE XNODE TASK 't_health_int' FROM 'f1' TO 't1' WITH health 1",
            expectedErrno=0x2600,
            expectErrInfo="Option health must be string",
            fullMatched=False,
        )
        tdSql.error(
            "CREATE XNODE TASK 't_via_zero' FROM 'f1' TO 't1' WITH via '0'",
            expectedErrno=0x2600,
            expectErrInfo="Invalid xnode task option via",
            fullMatched=False,
        )
        tdSql.error(
            "CREATE XNODE TASK 't_via_neg' FROM 'f1' TO 't1' WITH via '-1'",
            expectedErrno=0x2600,
            expectErrInfo="Invalid xnode task option via",
            fullMatched=False,
        )
        tdSql.error(
            "CREATE XNODE TASK 't_via_abc' FROM 'f1' TO 't1' WITH via 'abc'",
            expectedErrno=0x2600,
            expectErrInfo="Invalid xnode task option via",
            fullMatched=False,
        )

        long_parser = "p" * (960 * 1024 + 1)
        tdSql.error(
            "CREATE XNODE TASK 't_parser_long' FROM 'f1' TO 't1' WITH parser '%s'" % long_parser,
            expectedErrno=0x8023,
            expectErrInfo="Option parser must be string with length",
            fullMatched=False,
        )

        opts = " ".join(["k%d 'v%d'" % (i, i) for i in range(65)])
        tdSql.error(
            "CREATE XNODE TASK 't_maxopt' FROM 'f1' TO 't1' WITH " + opts,
            expectedErrno=0x2600,
            expectErrInfo="reaches max options number",
            fullMatched=False,
        )

        tdSql.query("SHOW XNODE TASKS WHERE name = 't_empty_key'")
        tdSql.checkRows(0)
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_via_zero'")
        tdSql.checkRows(0)
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_maxopt'")
        tdSql.checkRows(0)
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_parser_long'")
        tdSql.checkRows(0)
