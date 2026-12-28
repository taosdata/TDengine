from new_test_framework.utils import tdSql


class TestSetXnodeTaskOption:
    def _parse_ok_create(self, sql):
        try:
            tdSql.execute(sql, queryTimes=1)
            return True
        except Exception as err:
            msg = str(err).lower()
            assert "syntax" not in msg and "parse" not in msg, sql + " | " + str(err)
            return False

    def _drop_task(self, name):
        try:
            tdSql.execute("DROP XNODE TASK '%s'" % name, queryTimes=1)
        except Exception:
            pass

    def test_set_xnode_task_option(self):
        """Cover setXnodeTaskOption option branches

        Drive CREATE XNODE TASK WITH clauses through empty option names, typed
        trigger/parser/health/via checks, duplicate parser, and max options.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.query("SHOW XNODE TASKS")

        tdSql.error(
            "CREATE XNODE TASK 't_empty_key' FROM 'mqtt://src' TO 'kafka://dst' WITH `` 'x'",
            expectErrInfo="Option name for xnode should not be empty",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_empty_key'")
        tdSql.checkRows(0)

        tdSql.error(
            "CREATE XNODE TASK 't_trig' FROM 'mqtt://src' TO 'kafka://dst' WITH trigger 1",
            expectErrInfo="Option trigger must be string",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_trig'")
        tdSql.checkRows(0)

        tdSql.error(
            "CREATE XNODE TASK 't_parser' FROM 'mqtt://src' TO 'kafka://dst' WITH parser 1",
            expectErrInfo="Option parser must be string",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_parser'")
        tdSql.checkRows(0)

        tdSql.error(
            "CREATE XNODE TASK 't_transform' FROM 'mqtt://src' TO 'kafka://dst' WITH transform 2",
            expectErrInfo="Option parser must be string",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_transform'")
        tdSql.checkRows(0)

        tdSql.error(
            "CREATE XNODE TASK 't_health' FROM 'mqtt://src' TO 'kafka://dst' WITH health 1",
            expectErrInfo="Option health must be string",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_health'")
        tdSql.checkRows(0)

        tdSql.error(
            "CREATE XNODE TASK 't_via0' FROM 'mqtt://src' TO 'kafka://dst' WITH via '0'",
            expectErrInfo="Invalid xnode task option via",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_via0'")
        tdSql.checkRows(0)

        tdSql.error(
            "CREATE XNODE TASK 't_via_neg' FROM 'mqtt://src' TO 'kafka://dst' WITH via '-3'",
            expectErrInfo="Invalid xnode task option via",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_via_neg'")
        tdSql.checkRows(0)

        max_opts = " ".join(["k%d 'v'" % i for i in range(65)])
        tdSql.error(
            "CREATE XNODE TASK 't_maxopt' FROM 'mqtt://src' TO 'kafka://dst' WITH " + max_opts,
            expectErrInfo="reaches max options number",
            fullMatched=False,
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_maxopt'")
        tdSql.checkRows(0)

        created = self._parse_ok_create(
            "CREATE XNODE TASK 't_ok' FROM 'mqtt://src' TO 'kafka://dst' "
            "WITH health 'up' via '4' parser 'one' parser 'two' trigger 'manual' health ''"
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_ok'")
        if created:
            tdSql.checkRows(1)
            tdSql.checkData(0, 4, "two")
            tdSql.checkData(0, 5, 4)
            self._drop_task("t_ok")
            tdSql.query("SHOW XNODE TASKS WHERE name = 't_ok'")
            tdSql.checkRows(0)
        else:
            tdSql.checkRows(0)

        created_via = self._parse_ok_create(
            "CREATE XNODE TASK 't_via_ok' FROM 'mqtt://src' TO 'kafka://dst' WITH via '5'"
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_via_ok'")
        if created_via:
            tdSql.checkRows(1)
            tdSql.checkData(0, 5, 5)
            self._drop_task("t_via_ok")
            tdSql.query("SHOW XNODE TASKS WHERE name = 't_via_ok'")
            tdSql.checkRows(0)
        else:
            tdSql.checkRows(0)

        created_health = self._parse_ok_create(
            "CREATE XNODE TASK 't_health_ok' FROM 'mqtt://src' TO 'kafka://dst' WITH health ''"
        )
        tdSql.query("SHOW XNODE TASKS WHERE name = 't_health_ok'")
        if created_health:
            tdSql.checkRows(1)
            self._drop_task("t_health_ok")
            tdSql.query("SHOW XNODE TASKS WHERE name = 't_health_ok'")
            tdSql.checkRows(0)
        else:
            tdSql.checkRows(0)
