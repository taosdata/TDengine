# Copyright (c) 2024 TAOS Data, Inc. <jhtao@taosdata.com>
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

import os
import platform
import tempfile
import time
from contextlib import closing

from new_test_framework.utils import tdLog, tdSql, etool, TDSql


def _write_bom_csv(src_path, bom):
    """Copy src csv content to a temp file prefixed with a BOM header."""
    fd, dst = tempfile.mkstemp(suffix=".csv")
    with os.fdopen(fd, "wb") as fw, open(src_path, "rb") as fr:
        fw.write(bom)
        fw.write(fr.read())
    if platform.system().lower() == "windows":
        dst = dst.replace("\\", "/")
    return dst


class TestInsertFromCsv:
    #
    # ----------------- test_insert_from_csv.py -------------------
    #    
    def setup_class(cls):
        tdLog.debug(f"start to excute {__file__}")

    def insert_from_csv(self):
        # init
        database = "test_insert_csv_db"
        table = "test_insert_csv_tbl"
        csv_file_path = etool.getFilePath(__file__, "data", "test_insert_from_csv.csv")
        
        # insert
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database}")
        tdSql.execute(f"use {database}")
        tdSql.execute(f"create table {table} (ts timestamp, c1 nchar(16), c2 double, c3 int)")
        tdSql.execute(f"insert into {table} file '{csv_file_path}'")    
        tdSql.query(f"select count(*) from {table}")
        tdSql.checkData(0, 0, 5)

    # normal table 
    def do_ntb_import_csv(self):
        tdSql.prepare()        
        startTime_all = time.time() 
        self.insert_from_csv()
        endTime_all = time.time()
        print("total time %ds" % (endTime_all - startTime_all))
        print("do import to ntb ...................... [passed]")

    #
    # ----------------- test_insert_csv_file_with_row_split.py -------------------
    #
    def prepare_database(self):
        tdLog.info(f"prepare database")
        tdSql.execute("DROP DATABASE IF EXISTS `vehicle_prod2`")
        tdSql.execute("CREATE DATABASE `vehicle_prod2` BUFFER 32 CACHESIZE 1 CACHEMODEL 'last_row' COMP 2 DURATION 50d WAL_FSYNC_PERIOD 3000 MAXROWS 4096 MINROWS 100 STT_TRIGGER 1 KEEP 3650d,3650d,3650d PAGES 256 PAGESIZE 4 PRECISION 'ms' REPLICA 1 WAL_LEVEL 1 VGROUPS 2 SINGLE_STABLE 0 TABLE_PREFIX 0 TABLE_SUFFIX 0 TSDB_PAGESIZE 4 WAL_RETENTION_PERIOD 3600 WAL_RETENTION_SIZE 0 KEEP_TIME_OFFSET 0 ENCRYPT_ALGORITHM 'none' SS_CHUNKPAGES 262144 SS_KEEPLOCAL 5256000m SS_COMPACT 0 COMPACT_INTERVAL 0d COMPACT_TIME_RANGE 0d,0d COMPACT_TIME_OFFSET 0h ")
        tdSql.execute("USE vehicle_prod2")
        tdSql.execute("CREATE STABLE `up_topic` (`ts` TIMESTAMP ENCODE 'delta-i' COMPRESS 'lz4' LEVEL 'medium', `msg_id` BIGINT UNSIGNED ENCODE 'simple8b' COMPRESS 'lz4' LEVEL 'medium' PRIMARY KEY, `topic_content` VARCHAR(50) ENCODE 'disabled' COMPRESS 'lz4' LEVEL 'medium', `command_code` VARCHAR(3) ENCODE 'disabled' COMPRESS 'lz4' LEVEL 'medium', `msg` VARCHAR(1500) ENCODE 'disabled' COMPRESS 'lz4' LEVEL 'medium', `data_source` TINYINT UNSIGNED ENCODE 'simple8b' COMPRESS 'lz4' LEVEL 'medium') TAGS (`device_id` VARCHAR(50))")

    def create_ctb_using_csv_file(self):
        tdLog.info(f"create ctb using csv file")
        tdSql.execute("USE vehicle_prod2")
        datafile = etool.getFilePath(__file__, "data", "test.csv")
        tdLog.info(f"INSERT INTO vehicle_prod2.up_topic (tbname,ts,msg_id,topic_content,command_code,msg,data_source,device_id) FILE '{datafile}';")
        tdSql.execute(f"INSERT INTO vehicle_prod2.up_topic (tbname,ts,msg_id,topic_content,command_code,msg,data_source,device_id) FILE '{datafile}';")

    def check_create_ctb_using_csv_file(self):
        tdLog.info(f"check create ctb using csv file")
        tdSql.execute("USE vehicle_prod2")
        tdSql.query("select * from up_topic;")
        tdSql.checkRows(13)
        
    # super table 
    def do_stb_import_csv(self):
        # prepare database
        self.prepare_database()
        # create ctb using csv file
        self.create_ctb_using_csv_file()
        # check create ctb using csv file
        self.check_create_ctb_using_csv_file()
        print("do import to stb ...................... [passed]")

        
    def test_write_import_csv(self):
        """From csv file

        1. Create table and import data from csv file
        2. Check the imported data

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-9-16 Alex Duan Migrated fromuncatalog/army/insert/test_insert_csv_file_with_row_split.py
            - 2025-9-16 Alex Duan Migrated from uncatalog/system-test/1-insert/test_insert_from_csv.py

        """
        self.do_ntb_import_csv()
        self.do_stb_import_csv()

    # --- csv file starts with a BOM header ---
    def do_ntb_import_csv_with_utf8_bom(self):
        """A csv file starting with a UTF-8 BOM (EF BB BF) is imported normally."""
        database = "test_insert_csv_bom_utf8_db"
        table = "test_insert_csv_bom_utf8_tbl"
        src_csv = etool.getFilePath(__file__, "data", "test_insert_from_csv.csv")
        bom_csv = _write_bom_csv(src_csv, b"\xef\xbb\xbf")  # UTF-8 BOM
        try:
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database}")
            tdSql.execute(f"use {database}")
            tdSql.execute(f"create table {table} (ts timestamp, c1 nchar(16), c2 double, c3 int)")
            tdSql.execute(f"insert into {table} file '{bom_csv}'")
            tdSql.query(f"select count(*) from {table}")
            tdSql.checkData(0, 0, 5)
        finally:
            os.remove(bom_csv)
        print("import csv with UTF-8 BOM .................... [passed]")

    def do_ntb_import_csv_with_unsupported_bom(self):
        """A csv file starting with a non-UTF-8 BOM (e.g. UTF-16) is rejected."""
        database = "test_insert_csv_bom_err_db"
        table = "test_insert_csv_bom_err_tbl"
        src_csv = etool.getFilePath(__file__, "data", "test_insert_from_csv.csv")
        bom_csv = _write_bom_csv(src_csv, b"\xff\xfe")  # UTF-16 LE BOM
        try:
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database}")
            tdSql.execute(f"use {database}")
            tdSql.execute(f"create table {table} (ts timestamp, c1 nchar(16), c2 double, c3 int)")
            tdSql.error(f"insert into {table} file '{bom_csv}'",
                        expectErrInfo="unsupported BOM", fullMatched=False)
            # no data is imported after the failure
            tdSql.query(f"select count(*) from {table}")
            tdSql.checkData(0, 0, 0)
        finally:
            os.remove(bom_csv)
        print("import csv with unsupported BOM ............. [passed]")

    def test_write_import_csv_with_bom(self):
        """Import from csv file with a BOM header

        1. A csv file starting with a UTF-8 BOM is imported normally
        2. A csv file starting with a non-UTF-8 BOM is rejected

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-9-7 Bomin Zhang Added csv BOM header tests

        """
        self.do_ntb_import_csv_with_utf8_bom()
        self.do_ntb_import_csv_with_unsupported_bom()

    def do_stb_import_csv_with_many_tags(self):
        database = "test_insert_csv_many_tags"
        tags = ",".join(f"t{i} int" for i in range(128))
        tag_names = ",".join(f"t{i}" for i in range(128))
        tag_values = ",".join("NULL" if i == 1 else str(i) for i in range(128))
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", encoding="utf-8", delete=False) as csv_file:
            csv_file.write(f'"d1",1700000000000,10,{tag_values}\n')
            csv_file.write(f'"d1",1700000000001,11,{tag_values}\n')
            csv_file.write(f'"d2",1700000000002,12,{tag_values}\n')
            csv_path = csv_file.name.replace("\\", "/")
        try:
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} keep 3650")
            tdSql.execute(f"create stable {database}.stb(ts timestamp, i int) tags({tags})")
            tdSql.execute(f"insert into {database}.stb(tbname,ts,i,{tag_names}) file '{csv_path}'")
            tdSql.execute(f"insert into {database}.stb(tbname,ts,i,{tag_names}) values('d3',1700000000003,13,{tag_values})")
            tdSql.query(f"select i,t0,t1,t127 from {database}.stb order by ts")
            tdSql.checkRows(4)
            for row in range(4):
                tdSql.checkData(row, 0, 10 + row)
                tdSql.checkData(row, 1, 0)
                tdSql.checkData(row, 2, None)
                tdSql.checkData(row, 3, 127)
        finally:
            os.remove(csv_path)

    def test_write_import_csv_with_many_tags(self):
        """Import CSV rows with the maximum number of tags

        1. Import rows into new and existing subtables with null and non-null tags.
        2. Verify a subsequent SQL insert and all selected tag values.

        Catalog:
            - DataIngestion

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-16 Added maximum-tag CSV import regression.
        """
        self.do_stb_import_csv_with_many_tags()

    def do_import_csv_with_boundary_quotes(self):
        database = "test_csv_boundary_quotes"
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} keep 3650")
        for quote, table in (('"', "double_quotes"), ("'", "single_quotes")):
            child = "d1" if quote == '"' else "s1"
            tdSql.execute(f"create stable {database}.{table}(ts timestamp, i int, s varchar(256)) tags(t int)")
            # A quoted field with an embedded CRLF, then one whose doubled quote starts exactly
            # on the last byte of the 64 KiB input buffer, so the escaped pair straddles it.
            prefix = bytearray(f'"{child}",1700000000000,0,1,{quote}first,\r\nsecond{quote}\r\n'.encode())
            i = 1
            while True:
                lead = f'"{child}",{1700000000000 + i},{i},1,{quote}'.encode()
                padding = 65535 - len(prefix) - len(lead) - 1
                if padding <= 200:
                    break
                prefix.extend(f'"{child}",{1700000000000 + i},{i},1,"plain"\r\n'.encode())
                i += 1
            assert padding >= 0
            quote_byte = quote.encode()
            row = lead + b"x" * padding + b"a" + quote_byte * 2 + b"b" + quote_byte
            assert len(prefix) + len(lead) + padding + 1 == 65535
            with tempfile.NamedTemporaryFile(mode="wb", suffix=".csv", delete=False) as csv_file:
                csv_file.write(prefix + row)
                csv_path = csv_file.name.replace("\\", "/")
            try:
                with closing(self.conn.cursor()) as cursor:
                    file_sql = TDSql()
                    file_sql.init(cursor)
                    file_sql.execute(f"insert into {database}.{table}(tbname,ts,i,t,s) file '{csv_path}'")
                tdSql.query(f"select count(*) from {database}.{table}")
                tdSql.checkData(0, 0, i + 1)
                tdSql.query(f"select s from {database}.{table} where i=0")
                tdSql.checkData(0, 0, "first,\r\nsecond")
                tdSql.query(f"select s from {database}.{table} where i={i}")
                tdSql.checkData(0, 0, "x" * padding + f"a{quote}b")
            finally:
                os.remove(csv_path)

        # A line of exactly lineBufferCapacity bytes leaves no room for the terminator unless
        # the reader grows the buffer by one byte.
        tdSql.execute(f"create stable {database}.exact_capacity(ts timestamp, i int, s varchar(256)) tags(t int)")
        lead = b'"c1",1700000000000,1,'
        tail = b'"x",1'
        row = lead + b" " * (65536 - len(lead) - len(tail)) + tail
        with tempfile.NamedTemporaryFile(mode="wb", suffix=".csv", delete=False) as csv_file:
            csv_file.write(row + b"\n")
            csv_path = csv_file.name.replace("\\", "/")
        try:
            with closing(self.conn.cursor()) as cursor:
                file_sql = TDSql()
                file_sql.init(cursor)
                file_sql.execute(f"insert into {database}.exact_capacity(tbname,ts,i,s,t) file '{csv_path}'")
            tdSql.query(f"select s from {database}.exact_capacity")
            tdSql.checkData(0, 0, "x")
        finally:
            os.remove(csv_path)

    def test_import_csv_with_boundary_quotes(self):
        """Import CSV with quoted fields spanning the input buffer

        1. Import a quoted field that carries an embedded CRLF.
        2. Verify a doubled quote that straddles the 64 KiB input boundary is decoded.
        3. Import a row exactly as large as the initial line buffer.

        Catalog:
            - DataIngestion

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-16 Added boundary quote regression.
        """
        self.do_import_csv_with_boundary_quotes()

    def do_import_csv_with_token_separators(self):
        database = "test_csv_token_separators"
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} keep 3650")
        tdSql.execute(f"create stable {database}.stb(ts timestamp, i int, s varchar(256)) tags(t int)")
        for i, case in enumerate(("valid", "comma", "eof", "missing_comma")):
            child = f"d{i}"
            data = f'"{child}",1700000000000, '.encode() + b'\t\f\b+12, "hello" , 1\r\n'
            if case == "valid":
                data += f'"{child}",1700000000001,2 \t, "world",1\n'.encode()
            elif case == "comma":
                data += f'"{child}",1700000000001,2,,1\n'.encode()
            elif case == "eof":
                data += f'"{child}",1700000000001,'.encode() + b" \t\f\b"
            else:
                data += f'"{child}",1700000000001,2 3,"bad",1\n'.encode()
            with tempfile.NamedTemporaryFile(mode="wb", suffix=".csv", delete=False) as csv_file:
                csv_file.write(data)
                csv_path = csv_file.name.replace("\\", "/")
            try:
                with closing(self.conn.cursor()) as cursor:
                    file_sql = TDSql()
                    file_sql.init(cursor)
                    sql = f"insert into {database}.stb(tbname,ts,i,s,t) file '{csv_path}'"
                    if case == "valid":
                        file_sql.execute(sql)
                    elif case == "missing_comma":
                        file_sql.error(sql, expectErrInfo=", expected", fullMatched=False)
                    else:
                        file_sql.error(sql, expectErrInfo="invalid data or symbol", fullMatched=False)
            finally:
                os.remove(csv_path)
        tdSql.query(f"select i,s,t from {database}.stb order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 12)
        tdSql.checkData(0, 1, "hello")
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, "world")
        tdSql.checkData(1, 2, 1)

    def test_import_csv_with_token_separators(self):
        """Parse CSV whitespace and invalid separators

        1. Import values with and without whitespace before delimiters.
        2. Reject missing or duplicate commas and whitespace ending at EOF.

        Catalog:
            - DataIngestion

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-16 Added tokenizer separator regression.
        """
        self.do_import_csv_with_token_separators()

    def do_ntb_import_csv_uppercase_literals(self):
        database = "test_import_csv_case_db"
        table = "nt"
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", encoding="utf-8", delete=False) as csv_file:
            csv_file.write("1600000000000,TRUE,0XFF,1E5\n")
            csv_file.write("1600000000001,FALSE,0B101,1e-2\n")
            csv_path = csv_file.name.replace("\\", "/")
        try:
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database}")
            tdSql.execute(f"create table {database}.{table} (ts timestamp, b bool, i int, d double)")
            tdSql.execute(f"insert into {database}.{table} file '{csv_path}'")
            tdSql.query(f"select b, i, d from {database}.{table} order by ts")
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, True)
            tdSql.checkData(0, 1, 255)
            tdSql.checkData(0, 2, 100000)
            tdSql.checkData(1, 0, False)
            tdSql.checkData(1, 1, 5)
            tdSql.checkData(1, 2, 0.01)
        finally:
            os.remove(csv_path)

    def do_stb_import_csv_case_preserved(self):
        database = "test_import_csv_case_stb"
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", encoding="utf-8", delete=False) as csv_file:
            csv_file.write('"D1003",1600000000000,30,3,\'idA\'\n')
            csv_file.write('"D1004",1600000000001,0X20,4,\'idB\'\n')
            csv_path = csv_file.name.replace("\\", "/")
        try:
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database}")
            tdSql.execute(f"create stable {database}.st (ts timestamp, v int) tags (g int, id binary(16))")
            tdSql.execute(f"insert into {database}.st (tbname, ts, v, g, id) file '{csv_path}'")
            # A quoted table name keeps its original case, both as the stored
            # name and as the value returned by tbname.
            tdSql.query(f"select tbname, v, g from {database}.st order by ts")
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, "D1003")
            tdSql.checkData(0, 1, 30)
            tdSql.checkData(0, 2, 3)
            tdSql.checkData(1, 0, "D1004")
            tdSql.checkData(1, 1, 32)
            tdSql.checkData(1, 2, 4)
            tdSql.query(f"select count(*) from {database}.`D1003`")
            tdSql.checkData(0, 0, 1)
        finally:
            os.remove(csv_path)

    def test_import_csv_literal_case(self):
        """Import uppercase literals and keep quoted table name case

        1. Import a plain table whose csv row holds uppercase TRUE/FALSE,
           uppercase hex/binary prefixes and an uppercase exponent.
        2. Import a super table whose quoted table name is uppercase, and
           verify the stored name and the returned tbname keep the case.

        Catalog:
            - DataIngestion

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Added csv literal case regression after removing the
              per-line lowercase pass.
        """
        self.do_ntb_import_csv_uppercase_literals()
        self.do_stb_import_csv_case_preserved()
