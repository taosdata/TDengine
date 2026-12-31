import importlib.util
import sys
import types
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, call

import pytest


@pytest.fixture
def sql(monkeypatch):
    monkeypatch.delenv("TD_TEST_DB_KEEP_MODE", raising=False)
    for name in ("keep_test", "keep_test.log", "keep_test.constant", "psutil", "pandas", "taos", "taos.constants"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    sys.modules["taos.constants"].FieldType = Mock()
    sys.modules["keep_test.log"].tdLog = Mock()
    path = Path(__file__).resolve().parents[1] / "utils" / "sql.py"
    spec = importlib.util.spec_from_file_location("keep_test.sql", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.time = Mock()
    module.tdSql.cursor = Mock(description=[], fetchall=Mock(return_value=[]))
    return module.tdSql


@pytest.mark.parametrize("statement, suffix", [
    ("create database db", ""),
    ("CREATE DATABASE IF NOT EXISTS `keep` PRECISION 'ns'", ";"),
    ("/* keep */ CrEaTe\nDATABASE db keep_time_offset 2h", " /* keep */ ; -- note"),
    ("-- header\ncreate/**/database d SS_KEEPLOCAL 1", " -- keep 10"),
    ("create database db precision 'us' /* KEEP 10 */ vgroups 2", "  ; /* done */"),
    ("create database `a``b` cachemodel 'none'", "\n;\n"),
])
def test_adds_keep_once(sql, statement, suffix):
    sql.execute(statement + suffix)
    expected = statement + " KEEP 36500" + suffix
    assert sql.sql == expected
    sql.query(sql.sql)
    assert sql.cursor.execute.call_args_list == [call(expected), call(expected)]


@pytest.mark.parametrize("statement", [
    "create database d duration 12h KeEp 2d,3d,4d;",
    "create database d keep 3650",
    "-- create database example",
    "create database db -- keep 3650\n keep 30;",
    "/* create database one */ -- create database two",
    "create database db keep/* comment */3650",
    "create database db retentions -:1d,1h:2d",
    "alter database db keep 10",
    "show create database d",
    "create table d.t (ts timestamp, v int)",
    "insert into d.t values (1483200000000, 1)",
    "create database d; drop database d",
    "create database d /* unfinished",
    "create database d precision 'ns",
    "create database if not exists",
])
def test_preserves_sql(sql, statement):
    sql.execute(statement)
    sql.cursor.execute.assert_called_once_with(statement)


def test_prepare_preserves_explicit_keep_and_scopes_opt_out(sql):
    sql.prepare(keep=30)
    sql.prepare(use_server_keep=True)
    sql.prepare()
    creates = [entry.args[0] for entry in sql.cursor.execute.call_args_list if entry.args[0].startswith("create")]
    assert creates == [
        "create database db keep 30 duration 100 replica 1",
        "create database db duration 100 replica 1",
        "create database db duration 100 replica 1 KEEP 36500",
    ]


def test_opt_out_and_retries(sql):
    statement = "create database d"
    sql.execute(statement, use_server_keep=True)
    sql.query(statement, use_server_keep=True)
    sql.cursor.execute.side_effect = [RuntimeError("retry"), 1]
    assert sql.execute(statement, queryTimes=2) == 1
    extended = statement + " KEEP 36500"
    assert sql.cursor.execute.call_args_list == [call(statement), call(statement), call(extended), call(extended)]


def test_independent_connections(sql):
    def create(use_server_keep):
        client = type(sql)()
        client.init(Mock())
        client.execute("create database db", use_server_keep=use_server_keep)
        return client.cursor.execute.call_args.args[0]

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(create, [True, False])) == ["create database db", "create database db KEEP 36500"]


def test_expected_error_uses_original_statement(sql):
    statement = "create database d compact_interval 3651"
    sql.cursor.execute.side_effect = OSError(22, "invalid option")
    sql.error(statement, expectedErrno=22)
    sql.cursor.execute.assert_called_once_with(statement)


def test_invalid_mode(sql, monkeypatch):
    monkeypatch.setenv("TD_TEST_DB_KEEP_MODE", "typo")
    with pytest.raises(ValueError, match="TD_TEST_DB_KEEP_MODE"):
        sql.execute("create database d")
    sql.cursor.execute.assert_not_called()


def test_audit_and_server_modes(sql, monkeypatch):
    monkeypatch.setenv("TD_TEST_DB_KEEP_MODE", "audit")
    sql.prepare(dbname="audit_db")
    assert call("create database audit_db duration 100 replica 1") in sql.cursor.execute.call_args_list
    info = sys.modules["keep_test.log"].tdLog.info
    message = info.call_args.args[0]
    assert "test_sql_keep.py:" in message and "database=audit_db" in message
    info.reset_mock()
    sql.execute("create database d keep 10")
    sql.execute("create database e", use_server_keep=True)
    monkeypatch.setenv("TD_TEST_DB_KEEP_MODE", "server")
    sql.execute("create database f")
    sql.cursor.execute.assert_called_with("create database f")
    info.assert_not_called()
