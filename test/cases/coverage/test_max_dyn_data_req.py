from new_test_framework.utils import tdSql


class TestMaxDynDataReq:
    def test_max_dyn_data_req(self):
        """Max scan loads or skips blocks from column SMA.

        Build a cache-none database with small flushed blocks, insert signed,
        unsigned, floating, bool, timestamp, decimal64 and decimal values
        including an all-null block, then run unfiltered max() with stddev so
        the scan checks each block SMA. Add a column after flush so old blocks
        have no SMA for that column. Check every returned max.

        Since: v3.3.6.0

        Labels: common,ci
        """
        db = "cov_maxdyn"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(
            f"create database {db} vgroups 1 cachemodel 'none' "
            f"stt_trigger 1 maxrows 200 minrows 100"
        )
        tdSql.execute(f"use {db}")
        tdSql.execute(
            "create table ts_signed ("
            "ts timestamp, cb bool, cti tinyint, csi smallint, "
            "ci int, cbi bigint)"
        )
        tdSql.execute(
            "create table ts_unsigned ("
            "ts timestamp, cuti tinyint unsigned, cusi smallint unsigned, "
            "cui int unsigned, cubi bigint unsigned)"
        )
        tdSql.execute("create table ts_fp (ts timestamp, cf float, cd double)")
        tdSql.execute(
            "create table ts_dec ("
            "ts timestamp, cd64 decimal(10,2), cd128 decimal(20,2))"
        )
        tdSql.execute(
            "create stable stb_signed ("
            "ts timestamp, cb bool, cti tinyint, csi smallint, "
            "ci int, cbi bigint) tags (gid int)"
        )
        tdSql.execute("create table stb_signed_1 using stb_signed tags(1)")
        tdSql.execute("create table ts_alter (ts timestamp, ci int)")

        def stamp(idx):
            return (
                f"2024-01-01 {idx // 3600:02d}:"
                f"{(idx % 3600) // 60:02d}:{idx % 60:02d}.000"
            )

        signed_phases = [
            (None, None),
            (False, 10),
            (True, 80),
            (False, 20),
            (False, 5),
            (True, 90),
        ]
        unsigned_phases = [None, 10, 80, 20, 5, 90]
        fp_phases = [None, 10.5, 80.5, 20.5, 5.5, 90.5]
        dec_phases = [None, "10.25", "80.75", "20.50", "5.25", "90.75"]
        alter_phases = [10, 80, 20]

        for p, (bv, iv) in enumerate(signed_phases):
            rows = []
            stb_rows = []
            for j in range(200):
                ts = stamp(p * 200 + j)
                if iv is None:
                    rows.append(f"('{ts}', NULL, NULL, NULL, NULL, NULL)")
                    stb_rows.append(f"('{ts}', NULL, NULL, NULL, NULL, NULL)")
                else:
                    bit = "true" if bv else "false"
                    rows.append(f"('{ts}', {bit}, {iv}, {iv}, {iv}, {iv})")
                    stb_rows.append(f"('{ts}', {bit}, {iv}, {iv}, {iv}, {iv})")
            tdSql.execute("insert into ts_signed values " + " ".join(rows))
            tdSql.execute("insert into stb_signed_1 values " + " ".join(stb_rows))

        for p, iv in enumerate(unsigned_phases):
            rows = []
            for j in range(200):
                ts = stamp(p * 200 + j)
                if iv is None:
                    rows.append(f"('{ts}', NULL, NULL, NULL, NULL)")
                else:
                    rows.append(f"('{ts}', {iv}, {iv}, {iv}, {iv})")
            tdSql.execute("insert into ts_unsigned values " + " ".join(rows))

        for p, fv in enumerate(fp_phases):
            rows = []
            for j in range(200):
                ts = stamp(p * 200 + j)
                if fv is None:
                    rows.append(f"('{ts}', NULL, NULL)")
                else:
                    rows.append(f"('{ts}', {fv}, {fv})")
            tdSql.execute("insert into ts_fp values " + " ".join(rows))

        for p, dv in enumerate(dec_phases):
            rows = []
            for j in range(200):
                ts = stamp(p * 200 + j)
                if dv is None:
                    rows.append(f"('{ts}', NULL, NULL)")
                else:
                    rows.append(f"('{ts}', {dv}, {dv})")
            tdSql.execute("insert into ts_dec values " + " ".join(rows))

        for p, iv in enumerate(alter_phases):
            rows = []
            for j in range(200):
                ts = stamp(p * 200 + j)
                rows.append(f"('{ts}', {iv})")
            tdSql.execute("insert into ts_alter values " + " ".join(rows))

        tdSql.execute(f"flush database {db}")
        tdSql.execute("alter table ts_alter add column c2 bigint")

        alter_after = [30, 90, 5]
        for p, iv in enumerate(alter_after):
            rows = []
            for j in range(200):
                ts = stamp((p + 3) * 200 + j)
                rows.append(f"('{ts}', {iv}, {iv})")
            tdSql.execute("insert into ts_alter values " + " ".join(rows))

        tdSql.execute(f"flush database {db}")

        tdSql.query("select count(*) from ts_signed")
        tdSql.checkData(0, 0, 1200)

        tdSql.query(
            "select max(cb), max(cti), max(csi), max(ci), max(cbi), max(ts), "
            "stddev(ci) from ts_signed"
        )
        tdSql.checkRows(1)
        assert tdSql.queryResult[0][0] in (True, 1)
        tdSql.checkData(0, 1, 90)
        tdSql.checkData(0, 2, 90)
        tdSql.checkData(0, 3, 90)
        tdSql.checkData(0, 4, 90)
        max_ts = str(tdSql.queryResult[0][5])
        assert "2024-01-01 00:19:59" in max_ts

        tdSql.query(
            "select max(cb), max(cti), max(csi), max(ci), max(cbi), max(ts) "
            "from ts_signed"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 3, 90)

        tdSql.query(
            "select max(ci), stddev(ci) from ts_signed "
            "where ts >= '2024-01-01 00:00:00.000'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90)

        tdSql.query(
            "select _wstart, max(cb), max(cti), max(csi), max(ci), max(cbi), "
            "max(ts), stddev(ci) from ts_signed interval(60s)"
        )
        tdSql.checkRows(20)

        tdSql.query(
            "select max(cuti), max(cusi), max(cui), max(cubi), stddev(cubi) "
            "from ts_unsigned"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90)
        tdSql.checkData(0, 1, 90)
        tdSql.checkData(0, 2, 90)
        tdSql.checkData(0, 3, 90)

        tdSql.query(
            "select max(cuti), max(cusi), max(cui), max(cubi) from ts_unsigned"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 3, 90)

        tdSql.query(
            "select _wstart, max(cuti), max(cusi), max(cui), max(cubi), "
            "stddev(cubi) from ts_unsigned interval(60s)"
        )
        tdSql.checkRows(20)

        tdSql.query("select max(cf), max(cd), stddev(cd) from ts_fp")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90.5)
        tdSql.checkData(0, 1, 90.5)

        tdSql.query("select max(cf), max(cd) from ts_fp")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 90.5)

        tdSql.query(
            "select _wstart, max(cf), max(cd), stddev(cd) from ts_fp interval(60s)"
        )
        tdSql.checkRows(20)

        tdSql.query(
            "select max(cd64), max(cd128) from (select cd64, cd128 from ts_dec)"
        )
        tdSql.checkRows(1)
        assert float(tdSql.queryResult[0][0]) == 90.75
        assert float(tdSql.queryResult[0][1]) == 90.75

        tdSql.query("select max(cd64), max(cd128) from ts_dec")
        tdSql.checkRows(1)
        assert float(tdSql.queryResult[0][0]) == 90.75
        assert float(tdSql.queryResult[0][1]) == 90.75

        tdSql.query(
            "select _wstart, max(cd64), max(cd128) from ts_dec interval(60s)"
        )
        tdSql.checkRows(20)

        tdSql.query(
            "select max(ci), stddev(ci) from stb_signed partition by tbname"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90)

        tdSql.query("select max(ci), stddev(ci) from stb_signed")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90)

        tdSql.query(
            "select _wstart, max(ci), stddev(ci) from stb_signed "
            "partition by tbname interval(60s)"
        )
        tdSql.checkRows(20)

        tdSql.query("select max(ci), stddev(ci) from ts_alter")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90)

        tdSql.query("select max(c2), stddev(c2) from ts_alter")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90)

        tdSql.query("select max(c2) from ts_alter")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 90)
