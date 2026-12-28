"""Full-coverage SELECT matrix used by hint, auto and EXPLAIN suites.

Collected/adapted from the TDengine query corpus (select/filter/group/order/
limit/slimit/subquery/having/distinct/pseudo-column/case-when/tags/partition/
operators/functions/time-series windows/joins/virtual tables/federated query).
Unsupported grammar in this tree is deliberately absent (CTE, INTERSECT,
EXCEPT, tuple IN, bitwise shifts, correlated IN/EXISTS/ANY/ALL).

The parallel suite binds each feature to its applicable table kinds and runs
the exact same statement in three modes: serial baseline, PARA_CONTROL hint,
and queryParaAutoEnable. EXPLAIN tests reuse the same matrix and validate the
live plan for parallel evidence plus normalized plan goldens.
"""

from parallel_query_common import QueryFeature

# The three local/virtual/external normal-table definitions share one schema,
# so a general statement is bound to every table kind.  Table-specific shapes
# use the narrower tuples below.
_ALL = ("normal", "child", "super", "virtual", "virtual_super", "external")
_CORE = _ALL
_SUPER = ("super", "virtual_super")
_SINGLE = ("normal", "child", "virtual", "external")
_NATIVE_VIRT = ("normal", "child", "virtual")
_NO_EXT = ("normal", "child", "super", "virtual", "virtual_super")
# INTERP on an unrewritten virtual supertable is not a supported serial
# shape: the source children's millisecond offsets make the scan order
# ambiguous.  Every other table kind keeps the shared INTERP statement.
_NO_VSUPER = ("normal", "child", "super", "virtual", "external")


FEATURE_CASES = [
    # ------------------------------------------------------------------
    # A. Projection, expressions and conditional expressions
    # ------------------------------------------------------------------
    QueryFeature("FEAT-PROJ-BASIC",
                 "SELECT ts,id,c1 AS x,c2*2 AS y FROM {t} WHERE {rng} "
                 "ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-ARITH",
                 "SELECT (c1+2)*3-c2/4 AS a,c1%5 AS b,id+1,val-1,st&1,flag|2 "
                 "FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-CAST",
                 "SELECT CAST(id AS INT),CAST(c1 AS BIGINT),"
                 "CAST(c1 AS VARCHAR(8)),CAST(c2 AS BIGINT),CAST(val AS INT),"
                 "CAST(ts AS BIGINT) FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-CASE",
                 "SELECT CASE WHEN val<20 THEN 'low' WHEN val<60 THEN 'mid' "
                 "ELSE 'high' END AS bucket, CASE c1 WHEN 0 THEN 'zero' "
                 "ELSE CASE WHEN flag=1 THEN 'f1' ELSE 'other' END END AS c "
                 "FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-COND",
                 "SELECT COALESCE(c2,0),NULLIF(c1,0),IFNULL(c2,-1),"
                 "NVL(c2,0),NVL2(flag,c2,-1) FROM {t} WHERE {rng} "
                 "ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-STRING",
                 "SELECT c3,UPPER(c3),LOWER(c3),CHAR_LENGTH(c3),"
                 "SUBSTR(c3,1,3),CONCAT(c3,'-x'),REPLACE(c3,'dev','prod'),"
                 "TRIM(c3) FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-MATH",
                 "SELECT ABS(c2),CEIL(c2),FLOOR(c2),ROUND(c2,1),"
                 "SQRT(ABS(c2)),POW(c1,2),LOG(ABS(c2)+1),GREATEST(c1,g),"
                 "LEAST(c1,g) FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-TIME",
                 "SELECT TO_ISO8601(ts),TO_CHAR(ts,'YYYY-MM-DD HH24:MI:SS'),"
                 "WEEKDAY(ts),WEEKOFYEAR(ts),DAYOFWEEK(ts) "
                 "FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PROJ-PSEUDO",
                 "SELECT _c0,_rowts,ts FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),

    # ------------------------------------------------------------------
    # B. Filters and subquery predicates
    # ------------------------------------------------------------------
    QueryFeature("FEAT-FILTER-COMPARE",
                 "SELECT id FROM {t} WHERE {rng} AND "
                 "((c1>2 AND c2<=100) OR NOT (st=1)) ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-FILTER-IN",
                 "SELECT COUNT(*) FROM {t} WHERE {rng} AND "
                 "c1 IN (1,3,5) AND c3 NOT IN ('dev-9')",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-FILTER-BETWEEN",
                 "SELECT id FROM {t} WHERE {rng} AND "
                 "c2 BETWEEN 10.0 AND 80.0 AND c1 NOT BETWEEN 4 AND 6 "
                 "ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-FILTER-LIKE",
                 "SELECT id FROM {t} WHERE {rng} AND "
                 "c3 LIKE 'dev-%' AND c3 NOT LIKE '%9' ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-FILTER-REGEXP",
                 "SELECT id FROM {t} WHERE {rng} AND "
                 "c3 REGEXP '^dev-[0-9]+$' AND c3 NOT REGEXP '^dev-9$' "
                 "ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-FILTER-MATCH",
                 "SELECT id FROM {t} WHERE {rng} AND "
                 "c3 MATCH '^dev-[0-9]$' AND c3 NMATCH '^x' "
                 "ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-FILTER-NULL",
                 "SELECT COUNT(*) FROM {t} WHERE {rng} AND "
                 "c2 IS NOT NULL AND c3 IS NOT NULL AND "
                 "ISNULL(NULLIF(c1,c1)) AND ISNOTNULL(id)",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-SUB-EXISTS",
                 "SELECT id FROM {t} a WHERE {rng} AND EXISTS ("
                 "SELECT 1 FROM {t} b WHERE b.val>90) AND NOT EXISTS ("
                 "SELECT 1 FROM {t} b WHERE b.val>1000) ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SUB-IN",
                 "SELECT id FROM {t} WHERE {rng} AND c1 IN ("
                 "SELECT c1 FROM {t} WHERE val>90) AND id NOT IN ("
                 "SELECT id FROM {t} WHERE val>95) ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SUB-ANYALL",
                 "SELECT id FROM {t} WHERE {rng} AND c1 > ANY ("
                 "SELECT c1 FROM {t} WHERE val>90) AND c1 <= ALL ("
                 "SELECT c1 FROM {t} WHERE val>=0) AND c1 = SOME ("
                 "SELECT c1 FROM {t} WHERE val=1) ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SUB-SCALAR",
                 "SELECT id FROM {t} WHERE {rng} AND c1=("
                 "SELECT MAX(c1) FROM {t} WHERE {rng}) ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SUB-DERIVED",
                 "SELECT x.c1,x.cnt FROM (SELECT c1,COUNT(*) AS cnt FROM {t} "
                 "WHERE {rng} GROUP BY c1) x WHERE x.cnt>100 ORDER BY x.c1",
                 kind="aggregate", ordered=True, kinds=_CORE),

    # ------------------------------------------------------------------
    # C. Aggregate functions
    # ------------------------------------------------------------------
    QueryFeature("FEAT-AGG-BASIC",
                 "SELECT COUNT(*),COUNT(c1),SUM(val),AVG(val),MIN(val),"
                 "MAX(val) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-AGG-DISTINCT",
                 "SELECT COUNT(DISTINCT c1),SUM(DISTINCT c1),"
                 "AVG(DISTINCT c1) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-AGG-FIRST-LAST",
                 "SELECT FIRST(val),LAST(val),FIRST(ts),LAST(ts),"
                 "FIRST(c1),LAST(c3) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-LASTROW",
                 "SELECT LAST_ROW(val),LAST_ROW(ts,c1,c2,c3) "
                 "FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-STAR",
                 "SELECT FIRST(*),LAST(*),LAST_ROW(*) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-STATS",
                 "SELECT SPREAD(val),STDDEV(val),VARIANCE(val),"
                 "STDDEV_POP(val),STDDEV_SAMP(val),VAR_POP(val),"
                 "VAR_SAMP(val) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-AGG-PERCENTILE",
                 "SELECT PERCENTILE(val,50),PERCENTILE(val,90),"
                 "APERCENTILE(val,50),APERCENTILE(val,90,'t-digest') "
                 "FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-LEASTSQUARES",
                 "SELECT LEASTSQUARES(val,0,1) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-AGG-HISTOGRAM",
                 "SELECT HISTOGRAM(val,'user_input','[0,25,50,75,100]',0) "
                 "FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-AGG-ELAPSED",
                 "SELECT ELAPSED(ts,1s) FROM {t} WHERE {rng} GROUP BY tbname",
                 kind="aggregate", kinds=_SUPER),
    QueryFeature("FEAT-AGG-ELAPSED-SINGLE",
                 "SELECT ELAPSED(ts,1s) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-HLL",
                 "SELECT HYPERLOGLOG(c1) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),
    # TOP/BOTTOM and the two TAIL forms are multi-row selection functions.
    # Combining two of them in one projection pairs rows by an arbitrary
    # order, so each form is its own statement and its own golden.
    QueryFeature("FEAT-AGG-TOP",
                 "SELECT TOP(id,5) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-BOTTOM",
                 "SELECT BOTTOM(id,5) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-TAIL",
                 "SELECT TAIL(val,5) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-TAIL-OFFSET",
                 "SELECT TAIL(val,5,10) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-UNIQUE",
                 "SELECT UNIQUE(c1) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_SINGLE),
    QueryFeature("FEAT-AGG-MODE",
                 "SELECT MODE(flag) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),

    # ------------------------------------------------------------------
    # D. GROUP BY / PARTITION BY / HAVING
    # ------------------------------------------------------------------
    QueryFeature("FEAT-GRP-COL",
                 "SELECT c1,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "GROUP BY c1 ORDER BY c1",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-GRP-MULTI",
                 "SELECT c1,g,COUNT(*),AVG(val) FROM {t} WHERE {rng} "
                 "GROUP BY c1,g ORDER BY c1,g LIMIT 50",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-GRP-TAG",
                 "SELECT gid,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "GROUP BY gid ORDER BY gid",
                 kind="aggregate", ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-GRP-TBNAME",
                 "SELECT tbname,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "GROUP BY tbname ORDER BY tbname",
                 kind="aggregate", ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-GRP-EXPR",
                 "SELECT c1%3 AS b,COUNT(*) FROM {t} WHERE {rng} "
                 "GROUP BY c1%3 ORDER BY b",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-GRP-ALIAS",
                 "SELECT c1%3 AS b,COUNT(*) AS cnt FROM {t} WHERE {rng} "
                 "GROUP BY b ORDER BY b",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-GRP-POSITION",
                 "SELECT c1%3 AS b,COUNT(*) AS cnt FROM {t} WHERE {rng} "
                 "GROUP BY 1 ORDER BY 1",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-GRP-HAVING",
                 "SELECT c1,COUNT(*) AS cnt,SUM(val) AS s FROM {t} "
                 "WHERE {rng} GROUP BY c1 HAVING COUNT(*)>100 AND SUM(val)>0 "
                 "ORDER BY c1",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-GRP-HAVING-NOGROUP",
                 "SELECT SUM(val) AS s FROM {t} WHERE {rng} HAVING SUM(val)>0",
                 kind="aggregate", kinds=_NO_EXT),
    QueryFeature("FEAT-PART-HAVING",
                 "SELECT c1,COUNT(*) FROM {t} WHERE {rng} PARTITION BY c1 "
                 "HAVING COUNT(*)>100 ORDER BY c1",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PART-COL",
                 "SELECT c1,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "PARTITION BY c1 ORDER BY c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-PART-EXPR",
                 "SELECT c1%3,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "PARTITION BY c1%3 ORDER BY 1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),

    # ------------------------------------------------------------------
    # E. ORDER BY / LIMIT / OFFSET / SLIMIT
    # ------------------------------------------------------------------
    QueryFeature("FEAT-SORT-MULTI",
                 "SELECT ts,c1,c2 FROM {t} WHERE {rng} "
                 "ORDER BY c2 DESC,c1 ASC,ts DESC LIMIT 50",
                 kind="sort", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SORT-ALIAS",
                 "SELECT ts,c1 AS x,c2 FROM {t} WHERE {rng} "
                 "ORDER BY x DESC,ABS(c1),3,ts{tie} LIMIT 20",
                 kind="sort", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SORT-NULLS",
                 "SELECT id,NULLIF(c1,0) AS v FROM {t} WHERE {rng} "
                 "ORDER BY v DESC NULLS LAST,id ASC NULLS FIRST LIMIT 20",
                 kind="sort", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SORT-AGG",
                 "SELECT c1,COUNT(*) AS cnt FROM {t} WHERE {rng} "
                 "GROUP BY c1 ORDER BY cnt DESC,c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-LIMIT-OFFSET",
                 "SELECT ts,id,val FROM {t} WHERE {rng} "
                 "ORDER BY ts{tie} LIMIT 50 OFFSET 100",
                 kind="sort", ordered=True, kinds=_CORE),
    # A bare OFFSET is a global single-mouth operation on a supertable; the
    # serial-only variant is covered in test_pq_11, while single-table kinds
    # keep the hinted positive case.
    QueryFeature("FEAT-OFFSET-ONLY",
                 "SELECT val FROM {t} WHERE {rng} ORDER BY ts{tie} OFFSET 10",
                 kind="sort", ordered=True, kinds=_SINGLE),
    QueryFeature("FEAT-SLIMIT",
                 "SELECT gid,COUNT(*) AS cnt FROM {t} WHERE {rng} "
                 "PARTITION BY gid ORDER BY gid SLIMIT 4 SOFFSET 1",
                 kind="aggregate", ordered=True, kinds=_SUPER),

    # ------------------------------------------------------------------
    # F. Set operations / DISTINCT
    # ------------------------------------------------------------------
    QueryFeature("FEAT-SET-UNION",
                 "SELECT c1 FROM {t} WHERE {rng} AND c1<3 UNION "
                 "SELECT c1 FROM {t} WHERE {rng} AND c1>7 ORDER BY c1",
                 ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-SET-UNION-ALL",
                 "SELECT id,val FROM {t} WHERE {rng} AND id<50 UNION ALL "
                 "SELECT id,val FROM {t} WHERE {rng} AND id>=50 "
                 "ORDER BY id,val",
                 ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-SET-UNION-AGG",
                 "SELECT c1,COUNT(*) AS cnt FROM {t} WHERE {rng} GROUP BY c1 "
                 "UNION ALL SELECT c1,COUNT(*) FROM {t} WHERE {rng} GROUP BY c1 "
                 "ORDER BY cnt DESC,c1 LIMIT 10",
                 kind="aggregate", ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-DISTINCT",
                 "SELECT DISTINCT c1,c2 FROM {t} WHERE {rng} "
                 "ORDER BY c1,c2 LIMIT 30",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-DISTINCT-SUPER",
                 "SELECT DISTINCT gid FROM {t} WHERE {rng} ORDER BY gid",
                 ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-SCALAR-PROJECT",
                 "SELECT id,(SELECT COUNT(*) FROM {t}) AS total FROM {t} "
                 "WHERE {rng} ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),

    # ------------------------------------------------------------------
    # G. Joins
    # ------------------------------------------------------------------
    QueryFeature("FEAT-JOIN-INNER",
                 "SELECT a.id,a.val,b.val FROM {t} a JOIN {t} b "
                 "ON a.ts=b.ts AND a.id=b.id WHERE {rng_a} ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-LEFT",
                 "SELECT a.id,a.val,b.val FROM {t} a LEFT JOIN {t} b "
                 "ON a.id=b.id+1000 WHERE {rng_a} ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-RIGHT",
                 "SELECT a.id,b.id FROM {t} a RIGHT JOIN {t} b "
                 "ON a.id=b.id+1000 WHERE {rng_a} ORDER BY b.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-FULL",
                 "SELECT a.id,b.id FROM {t} a FULL JOIN {t} b "
                 "ON a.id=b.id+1000 WHERE {rng_a} "
                 "ORDER BY a.ts,b.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-CROSS",
                 "SELECT COUNT(*) FROM (SELECT id FROM {t} WHERE {rng} "
                 "LIMIT 20) a CROSS JOIN (SELECT id FROM {t} WHERE {rng} "
                 "LIMIT 20) b",
                 kind="join", join_hint=True, kinds=_NO_EXT),
    QueryFeature("FEAT-JOIN-SEMI",
                 "SELECT a.id FROM {t} a LEFT SEMI JOIN {t} b "
                 "ON a.id=b.id WHERE {rng_a} ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-ANTI",
                 "SELECT a.id FROM {t} a LEFT ANTI JOIN {t} b "
                 "ON a.id=b.id+1 WHERE {rng_a} ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-AGG",
                 "SELECT a.c1,COUNT(*) FROM {t} a JOIN {t} b "
                 "ON a.ts=b.ts AND a.id=b.id WHERE {rng_a} GROUP BY a.c1",
                 kind="join", join_hint=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-DERIVED",
                 "SELECT a.c1,b.cnt FROM {t} a JOIN (SELECT c1,COUNT(*) "
                 "AS cnt FROM {t} WHERE {rng} GROUP BY c1) b "
                 "ON a.c1=b.c1 WHERE {rng_a} ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-ASOF",
                 "SELECT a.ts,a.val,b.val FROM {t} a LEFT ASOF JOIN {t} b "
                 "ON a.ts>=b.ts WHERE {rng_a} ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-JOIN-INTERVAL",
                 "SELECT _wstart,COUNT(*) FROM {t} a JOIN {t} b "
                 "ON a.ts=b.ts AND a.id=b.id WHERE {rng_a} INTERVAL(1h) ORDER BY _wstart",
                 kind="join", join_hint=True, ordered=True, kinds=_NO_EXT),

    # ------------------------------------------------------------------
    # H. Window functions (OVER)
    # ------------------------------------------------------------------
    QueryFeature("FEAT-WF-ROW-NUMBER",
                 "SELECT c1,ROW_NUMBER() OVER (PARTITION BY c1 ORDER BY ts) "
                 "AS rn FROM {t} WHERE {rng} ORDER BY c1,ts LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-WF-RANK",
                 "SELECT c1,RANK() OVER (PARTITION BY c1 ORDER BY val) AS rk,"
                 "DENSE_RANK() OVER (PARTITION BY c1 ORDER BY val) AS dr "
                 "FROM {t} WHERE {rng} ORDER BY c1,val LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-WF-PERCENT-RANK",
                 "SELECT c1,PERCENT_RANK() OVER (PARTITION BY c1 ORDER BY val),"
                 "CUME_DIST() OVER (PARTITION BY c1 ORDER BY val) "
                 "FROM {t} WHERE {rng} ORDER BY c1,val LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-WF-LAG-LEAD",
                 "SELECT ts,LAG(val) OVER (PARTITION BY c1 ORDER BY ts),"
                 "LEAD(val) OVER (PARTITION BY c1 ORDER BY ts) "
                 "FROM {t} WHERE {rng} ORDER BY c1,ts LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-WF-VALUE",
                 "SELECT c1,FIRST_VALUE(val) OVER (PARTITION BY c1 ORDER BY ts) "
                 "AS fv,LAST_VALUE(val) OVER (PARTITION BY c1 ORDER BY ts) AS lv,"
                 "NTH_VALUE(val,2) OVER (PARTITION BY c1 ORDER BY ts "
                 "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS nv "
                 "FROM {t} WHERE {rng} ORDER BY c1,ts LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-WF-SUM-FRAME",
                 "SELECT ts,SUM(val) OVER (PARTITION BY c1 ORDER BY ts "
                 "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s,"
                 "AVG(val) OVER (PARTITION BY c1 ORDER BY ts "
                 "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS a "
                 "FROM {t} WHERE {rng} ORDER BY c1,ts LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-WF-RANGE",
                 "SELECT ts,MIN(val) OVER (ORDER BY val RANGE BETWEEN 1 "
                 "PRECEDING AND CURRENT ROW) AS mn,MAX(val) OVER (ORDER BY val "
                 "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS mx "
                 "FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-WF-NAMED",
                 "SELECT c1,val,AVG(val) OVER win AS a,MAX(val) OVER win AS m "
                 "FROM {t} WHERE {rng} WINDOW win AS (PARTITION BY c1 "
                 "ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
                 "ORDER BY c1,ts LIMIT 50",
                 ordered=True, kinds=_NATIVE_VIRT),
    # ------------------------------------------------------------------
    # I. Time windows, FILL and INTERP
    # ------------------------------------------------------------------
    QueryFeature("FEAT-WIN-INTERVAL",
                 "SELECT _wstart,_wend,_wduration,COUNT(*),SUM(val) FROM {t} "
                 "WHERE {rng} INTERVAL(1h) ORDER BY _wstart",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-SLIDING",
                 "SELECT _wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) SLIDING(10m) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-OFFSET",
                 "SELECT _wstart,_wend,_qstart,_qend,COUNT(*) FROM {t} "
                 "WHERE {rng} INTERVAL(1h,10m) SLIDING(30m) "
                 "ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-FILL-NULL",
                 "SELECT _wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(NULL) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-FILL-VALUE",
                 "SELECT _wstart,AVG(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(VALUE,0) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-FILL-PREV",
                 "SELECT _wstart,COUNT(*),AVG(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(PREV) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-FILL-NEXT",
                 "SELECT _wstart,COUNT(*),AVG(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(NEXT) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-FILL-LINEAR",
                 "SELECT _wstart,AVG(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(LINEAR) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-PART-TBNAME",
                 "SELECT tbname,_wstart,COUNT(*) FROM {t} WHERE {rng} "
                 "PARTITION BY tbname INTERVAL(1h) ORDER BY tbname,_wstart "
                 "LIMIT 50",
                 kind="window", ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-WIN-PART-TAG",
                 "SELECT gid,_wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "PARTITION BY gid INTERVAL(1h) FILL(PREV) "
                 "ORDER BY gid,_wstart LIMIT 50",
                 kind="window", ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-INTERP",
                 "SELECT _irowts,_irowts_origin,_isfilled,INTERP(val) "
                 "FROM {t} WHERE {rng} RANGE('{dt0}','{dt100}') "
                 "EVERY(10m) FILL(PREV) ORDER BY _irowts",
                 kind="interval", ordered=True, kinds=_NO_VSUPER),
    QueryFeature("FEAT-EXTWINDOW",
                 "SELECT _wstart,_wend,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "EXTERNAL_WINDOW((SELECT _wstart,_wend,COUNT(*) AS wc "
                 "FROM {t} INTERVAL(1h)) w) ORDER BY _wstart LIMIT 50",
                 kind="window", ordered=True, kinds=_NO_EXT),

    # Existing stateful windows are covered by the 16 base QFs; add the
    # multi-column / TRUE_FOR / sliding-count variants here.
    QueryFeature("FEAT-SESSION",
                 "SELECT _wstart,_wend,COUNT(*),SUM(val) FROM {t} "
                 "WHERE {rng} SESSION(ts,1m) ORDER BY _wstart LIMIT 20",
                 kind="window", ordered=True, kinds=_CORE, expect="serial"),
    QueryFeature("FEAT-STATE-MULTI",
                 "SELECT _wstart,st,flag,COUNT(*) FROM {t} WHERE {rng} "
                 "STATE_WINDOW(st,flag) EXTEND(1) ORDER BY _wstart LIMIT 20",
                 kind="window", ordered=True, kinds=_CORE, expect="serial"),
    QueryFeature("FEAT-EVENT-TRUEFOR",
                 "SELECT _wstart,_wend,COUNT(*) FROM {t} WHERE {rng} "
                 "EVENT_WINDOW START WITH st=0 END WITH st=1 TRUE_FOR(1m) "
                 "ORDER BY _wstart LIMIT 20",
                 kind="window", ordered=True, kinds=_CORE, expect="serial"),
    QueryFeature("FEAT-COUNT-WINDOW-SLIDE",
                 "SELECT _wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "COUNT_WINDOW(10,5) ORDER BY _wstart LIMIT 20",
                 kind="window", ordered=True, kinds=_CORE, expect="serial"),

    # ------------------------------------------------------------------
    # J. Pseudo columns and tags
    # ------------------------------------------------------------------
    QueryFeature("FEAT-TBNAME-WHERE",
                 "SELECT tbname,COUNT(*) FROM {t} WHERE {rng} AND "
                 "tbname IN ('d0','d1','vd0','vd1') GROUP BY tbname "
                 "ORDER BY tbname",
                 kind="aggregate", ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-TAGS",
                 "SELECT TAGS TBNAME,gid FROM {t} WHERE {rng} ORDER BY TBNAME",
                 ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-TAGS-GROUP",
                 "SELECT tbname,gid,COUNT(*) FROM {t} WHERE {rng} "
                 "GROUP BY tbname,gid ORDER BY tbname,gid",
                 kind="aggregate", ordered=True, kinds=_SUPER),

    # ------------------------------------------------------------------
    # K. Selection / time-series functions
    # ------------------------------------------------------------------
    QueryFeature("FEAT-TS-CSUM",
                 "SELECT CSUM(val) FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-DIFF",
                 "SELECT DIFF(val) FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-DERIVATIVE",
                 "SELECT DERIVATIVE(val,1m,0) FROM {t} WHERE {rng} "
                 "ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-MAVG",
                 "SELECT MAVG(val,2) FROM {t} WHERE {rng} ORDER BY ts{tie} LIMIT 20",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-TWA",
                 "SELECT TWA(val) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-IRATE",
                 "SELECT IRATE(val) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-STATECOUNT",
                 "SELECT STATECOUNT(st,'GT',0) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-STATEDURATION",
                 "SELECT STATEDURATION(st,'GT',0,1s) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-TS-BIT-CHANGES",
                 "SELECT BIT_CHANGES(st,1,0) FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_NATIVE_VIRT),

    # ------------------------------------------------------------------
    # L. Virtual / external specific coverage
    # ------------------------------------------------------------------
    QueryFeature("FEAT-VIRT-AGG",
                 "SELECT COUNT(*),SUM(val),AVG(c2),MIN(c1),MAX(c1) "
                 "FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=("virtual",)),
    QueryFeature("FEAT-VIRT-FILTER",
                 "SELECT id,c1 FROM {t} WHERE {rng} AND c1 IN (1,3,5) "
                 "ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=("virtual",)),
    QueryFeature("FEAT-VS-GROUP",
                 "SELECT tbname,gid,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "GROUP BY tbname,gid ORDER BY tbname",
                 kind="aggregate", ordered=True, kinds=("virtual_super",)),
    QueryFeature("FEAT-VS-WINDOW",
                 "SELECT tbname,_wstart,COUNT(*),SUM(val) FROM {t} "
                 "WHERE {rng} PARTITION BY tbname INTERVAL(1h) "
                 "ORDER BY tbname,_wstart LIMIT 50",
                 kind="window", ordered=True, kinds=("virtual_super",)),
    QueryFeature("FEAT-VS-TAGS",
                 "SELECT TAGS TBNAME,gid FROM {t} WHERE {rng} ORDER BY TBNAME",
                 ordered=True, kinds=("virtual_super",)),
    QueryFeature("FEAT-EXT-FILTER-AGG",
                 "SELECT COUNT(*),SUM(val),AVG(c2),MIN(c1),MAX(c1) "
                 "FROM {t} WHERE {rng} AND c3 LIKE 'dev-%' AND c1 IN (1,2,3)",
                 kind="aggregate", kinds=("external",)),
    QueryFeature("FEAT-EXT-GROUP",
                 "SELECT c1,COUNT(*) AS cnt,SUM(val) FROM {t} WHERE {rng} "
                 "GROUP BY c1 HAVING COUNT(*)>5 ORDER BY cnt DESC,c1 LIMIT 10",
                 kind="aggregate", ordered=True, kinds=("external",)),
    QueryFeature("FEAT-EXT-INTERVAL-FILL",
                 "SELECT _wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(NULL) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=("external",)),
    QueryFeature("FEAT-EXT-SESSION",
                 "SELECT _wstart,COUNT(*) FROM {t} WHERE {rng} "
                 "SESSION(ts,1m) ORDER BY _wstart LIMIT 20",
                 kind="window", ordered=True, kinds=("external",), expect="serial"),
    QueryFeature("FEAT-EXT-JOIN",
                 "SELECT COUNT(*) FROM {t} a LEFT JOIN {t} b "
                 "ON a.id=b.id WHERE {rng_a}",
                 kind="join", join_hint=True, kinds=("external",)),
    QueryFeature("FEAT-EXT-WF-LAG",
                 "SELECT ts,LAG(val,1) OVER (ORDER BY ts) FROM {t} "
                 "WHERE {rng} ORDER BY ts LIMIT 20",
                 ordered=True, kinds=("external",)),
    # The second remote table has the same schema and a different row count,
    # so these joins exercise both matched and unmatched remote rows without
    # relying on a native table.
    QueryFeature("FEAT-EXT-JOIN-T2",
                 "SELECT a.id,a.val,b.val FROM {t} a JOIN {t2} b "
                 "ON a.id=b.id WHERE {rng_a} AND {rng_b} "
                 "ORDER BY a.id LIMIT 20",
                 kind="join", join_hint=True, ordered=True,
                 kinds=("external",)),
    QueryFeature("FEAT-EXT-JOIN-T2-ANTI",
                 "SELECT a.id FROM {t} a LEFT ANTI JOIN {t2} b "
                 "ON a.id=b.id WHERE {rng_a} AND {rng_b} "
                 "ORDER BY a.id LIMIT 20",
                 kind="join", join_hint=True, ordered=True,
                 kinds=("external",)),
]

# ----------------------------------------------------------------------
# M. Multi-level nested queries (the primary coverage target)
# ----------------------------------------------------------------------
_FEATURES_NEST = [
    QueryFeature("FEAT-NEST-SCALAR-DERIVED",
                 "SELECT id,(SELECT MAX(x.m) FROM (SELECT c1,MAX(val) AS m "
                 "FROM {t} WHERE {rng} GROUP BY c1) x) FROM {t} "
                 "WHERE {rng} ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-IN-HAVING",
                 "SELECT id FROM {t} WHERE {rng} AND c1 IN ("
                 "SELECT c1 FROM {t} WHERE {rng} GROUP BY c1 "
                 "HAVING COUNT(*)>100) ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-IN-IN",
                 "SELECT id FROM {t} WHERE {rng} AND c1 IN ("
                 "SELECT c1 FROM {t} WHERE c1 IN ("
                 "SELECT c1 FROM {t} WHERE val>10)) ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-NEST-EXISTS-DERIVED",
                 "SELECT COUNT(*) FROM {t} a WHERE {rng_a} AND EXISTS ("
                 "SELECT 1 FROM (SELECT c1,COUNT(*) AS c FROM {t} "
                 "WHERE {rng} GROUP BY c1) x WHERE x.c>100)",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-NEST-DERIVED-2",
                 "SELECT b.c1,b.s FROM (SELECT a.c1,a.s FROM ("
                 "SELECT c1,SUM(val) AS s FROM {t} WHERE {rng} "
                 "GROUP BY c1) a WHERE a.s>0) b ORDER BY b.c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-DERIVED-3",
                 "SELECT c.c1,c.total FROM (SELECT b.c1,SUM(b.cnt) AS total "
                 "FROM (SELECT a.c1,a.cnt FROM (SELECT c1,COUNT(*) AS cnt "
                 "FROM {t} WHERE {rng} GROUP BY c1) a WHERE a.cnt>0) b "
                 "GROUP BY b.c1) c ORDER BY c.c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-UNION-DERIVED",
                 "SELECT c1,SUM(cnt) FROM (SELECT c1,COUNT(*) AS cnt FROM {t} "
                 "WHERE {rng} GROUP BY c1 UNION ALL SELECT c1,COUNT(*) "
                 "FROM {t} WHERE {rng} GROUP BY c1) x GROUP BY c1 ORDER BY c1",
                 kind="aggregate", ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-NEST-JOIN-DERIVED",
                 "SELECT a.c1,a.cnt,b.s FROM (SELECT c1,COUNT(*) AS cnt "
                 "FROM {t} WHERE {rng} GROUP BY c1) a JOIN ("
                 "SELECT c1,SUM(val) AS s FROM {t} WHERE {rng} GROUP BY c1) b "
                 "ON a.c1=b.c1 ORDER BY a.c1 LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-HAVING-SCALAR",
                 "SELECT c1,COUNT(*) FROM {t} WHERE {rng} GROUP BY c1 "
                 "HAVING COUNT(*)>(SELECT AVG(x.c) FROM (SELECT COUNT(*) AS c "
                 "FROM {t} WHERE {rng} GROUP BY c1) x) ORDER BY c1",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-SELECT-SCALAR",
                 "SELECT (SELECT COUNT(*) FROM {t}) AS total,COUNT(*) "
                 "FROM {t} WHERE {rng}",
                 kind="aggregate", kinds=_CORE),
    QueryFeature("FEAT-NEST-DERIVED-INTERVAL",
                 "SELECT _wstart,SUM(c) FROM (SELECT _wstart,COUNT(*) AS c "
                 "FROM {t} WHERE {rng} INTERVAL(1h)) x GROUP BY _wstart "
                 "ORDER BY _wstart",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-DERIVED-WINDOW",
                 "SELECT q.c1,q.rn FROM (SELECT c1,ROW_NUMBER() OVER ("
                 "PARTITION BY c1 ORDER BY ts{tie}) AS rn FROM {t} "
                 "WHERE {rng}) q WHERE q.rn<=2 ORDER BY q.c1,q.rn LIMIT 20",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-NEST-IN-JOIN",
                 "SELECT id FROM {t} WHERE {rng} AND id IN ("
                 "SELECT a.id FROM {t} a JOIN {t} b ON a.id=b.id "
                 "WHERE {rng_a}) ORDER BY ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True,
                 kinds=("normal", "child", "super", "virtual", "virtual_super")),
    QueryFeature("FEAT-NEST-4LEVEL",
                 "SELECT d.c1,d.m FROM (SELECT c.c1,MAX(c.s) AS m FROM ("
                 "SELECT b.c1,SUM(b.v) AS s FROM (SELECT a.c1,a.val AS v "
                 "FROM (SELECT c1,val FROM {t} WHERE {rng}) a "
                 "WHERE a.val>=0) b GROUP BY b.c1) c GROUP BY c.c1) d "
                 "ORDER BY d.c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),

    # ------------------------------------------------------------------
    # N. Clause combinations
    # ------------------------------------------------------------------
    QueryFeature("FEAT-COMBO-FULL",
                 "SELECT c1%3 AS b,COUNT(*) AS cnt,SUM(val) AS s FROM {t} "
                 "WHERE {rng} AND (c1 BETWEEN 1 AND 8 OR st=1) AND c3 LIKE "
                 "'dev-%' GROUP BY c1%3 HAVING COUNT(*)>10 AND SUM(val)>0 "
                 "ORDER BY cnt DESC,b LIMIT 10 OFFSET 0",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-COMBO-INTERVAL-HAVING",
                 "SELECT _wstart,COUNT(*) AS cnt FROM {t} WHERE {rng} "
                 "INTERVAL(1h) HAVING COUNT(*)>0 ORDER BY _wstart LIMIT 20",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-COMBO-PART-HAVING",
                 "SELECT c1,_wstart,COUNT(*) AS cnt FROM {t} WHERE {rng} "
                 "PARTITION BY c1 INTERVAL(1h) HAVING COUNT(*)>0 "
                 "ORDER BY c1,_wstart LIMIT 20",
                 kind="window", ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-COMBO-JOIN-GROUP-HAVING",
                 "SELECT a.c1,COUNT(*) AS cnt FROM {t} a JOIN {t} b "
                 "ON a.ts=b.ts AND a.id=b.id WHERE {rng_a} GROUP BY a.c1 "
                 "HAVING COUNT(*)>10 ORDER BY cnt DESC,a.c1 LIMIT 10",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-COMBO-UNION-ORDER",
                 "SELECT c1,COUNT(*) AS cnt FROM {t} WHERE {rng} GROUP BY c1 "
                 "UNION ALL SELECT c1,COUNT(*) FROM {t} WHERE {rng} GROUP BY c1 "
                 "ORDER BY cnt DESC,c1 LIMIT 10",
                 kind="aggregate", ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-COMBO-SUBQ-GROUP-HAVING",
                 "SELECT c1,SUM(cnt) AS s FROM (SELECT c1,COUNT(*) AS cnt "
                 "FROM {t} WHERE {rng} GROUP BY c1) x GROUP BY c1 "
                 "HAVING SUM(cnt)>0 ORDER BY s DESC,c1 LIMIT 10",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-COMBO-WINDOW-ORDER",
                 "SELECT c1,SUM(val) OVER (PARTITION BY c1 ORDER BY ts{tie}) "
                 "AS s FROM {t} WHERE {rng} ORDER BY c1,ts{tie} LIMIT 20",
                 ordered=True, kinds=_NATIVE_VIRT),
    QueryFeature("FEAT-COMBO-DISTINCT-ORDER",
                 "SELECT DISTINCT c1,g FROM {t} WHERE {rng} "
                 "ORDER BY c1,g LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-COMBO-CASE-GROUP",
                 "SELECT CASE WHEN c1<5 THEN 'a' ELSE 'b' END AS bucket,"
                 "COUNT(*),SUM(val) FROM {t} WHERE {rng} GROUP BY bucket "
                 "HAVING COUNT(*)>0 ORDER BY bucket",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-COMBO-MATH-GROUP",
                 "SELECT c1%3 AS b,c2*2 AS d,COUNT(*) FROM {t} WHERE {rng} "
                 "GROUP BY c1%3,c2*2 HAVING COUNT(*)>0 ORDER BY b,d LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),

    # ------------------------------------------------------------------
    # O. Remaining window combinations
    # ------------------------------------------------------------------
    QueryFeature("FEAT-WIN-SLIDE-OFFSET-FILL-TB",
                 "SELECT tbname,_wstart,COUNT(*),SUM(val) FROM {t} "
                 "WHERE {rng} PARTITION BY tbname INTERVAL(1h,10m) "
                 "SLIDING(30m) FILL(PREV) ORDER BY tbname,_wstart LIMIT 50",
                 kind="window", ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-WIN-SLIDE-FILL-TAG",
                 "SELECT gid,_wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "PARTITION BY gid INTERVAL(1h) SLIDING(30m) FILL(NEXT) "
                 "ORDER BY gid,_wstart LIMIT 50",
                 kind="window", ordered=True, kinds=_SUPER),
    QueryFeature("FEAT-WIN-FILL-NONE",
                 "SELECT _wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(NONE) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-FILL-NULLF",
                 "SELECT _wstart,COUNT(*),SUM(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(NULL_F) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-WIN-FILL-VALUEF",
                 "SELECT _wstart,AVG(val) FROM {t} WHERE {rng} "
                 "INTERVAL(1h) FILL(VALUE_F,0) ORDER BY _wstart LIMIT 50",
                 kind="interval", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-STATE-EXPR",
                 "SELECT _wstart,COUNT(*) FROM {t} WHERE {rng} "
                 "STATE_WINDOW(c1>5) ORDER BY _wstart LIMIT 20",
                 kind="window", ordered=True, kinds=_CORE, expect="serial"),
    QueryFeature("FEAT-STATE-PART-TB",
                 "SELECT tbname,_wstart,COUNT(*) FROM {t} WHERE {rng} "
                 "PARTITION BY tbname STATE_WINDOW(st) ORDER BY tbname,_wstart "
                 "LIMIT 20",
                 kind="window", ordered=True, kinds=_SUPER, expect="serial"),
    QueryFeature("FEAT-EVENT-PART-TAG",
                 "SELECT gid,_wstart,COUNT(*) FROM {t} WHERE {rng} "
                 "PARTITION BY gid EVENT_WINDOW START WITH st=0 END WITH st=1 "
                 "ORDER BY gid,_wstart LIMIT 20",
                 kind="window", ordered=True, kinds=_SUPER, expect="serial"),
    QueryFeature("FEAT-SESSION-PART-TB",
                 "SELECT tbname,_wstart,COUNT(*) FROM {t} WHERE {rng} "
                 "PARTITION BY tbname SESSION(ts,1m) ORDER BY tbname,_wstart "
                 "LIMIT 20",
                 kind="window", ordered=True, kinds=_SUPER, expect="serial"),
    QueryFeature("FEAT-INTERP-NEAR",
                 "SELECT _irowts,_irowts_origin,_isfilled,INTERP(val) "
                 "FROM {t} WHERE {rng} RANGE('{dt0}','{dt100}') "
                 "EVERY(10m) FILL(NEAR) ORDER BY _irowts",
                 kind="interval", ordered=True, kinds=_NATIVE_VIRT),

    # ------------------------------------------------------------------
    # P. Remaining join / selection combinations
    # ------------------------------------------------------------------
    QueryFeature("FEAT-JOIN-RIGHT-SEMI",
                 "SELECT b.id FROM {t} a RIGHT SEMI JOIN {t} b "
                 "ON a.id=b.id WHERE {rng_a} ORDER BY b.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-RIGHT-ANTI",
                 "SELECT b.id FROM {t} a RIGHT ANTI JOIN {t} b "
                 "ON a.id=b.id+1 WHERE {rng_a} ORDER BY b.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
    QueryFeature("FEAT-JOIN-WINDOW",
                 "SELECT a.ts,a.val,b.val FROM {t} a LEFT WINDOW JOIN {t} b "
                 "WINDOW_OFFSET(-5m,5m) WHERE {rng_a} "
                 "ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-JOIN-ASOF-JLIMIT",
                 "SELECT a.ts,a.val,b.val FROM {t} a LEFT ASOF JOIN {t} b "
                 "ON a.ts>=b.ts JLIMIT 2 WHERE {rng_a} "
                 "ORDER BY a.ts LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_NO_EXT),
    QueryFeature("FEAT-JOIN-MULTI-AGG",
                 "SELECT a.c1,COUNT(*),AVG(b.val),MAX(b.c2) FROM {t} a "
                 "JOIN {t} b ON a.ts=b.ts AND a.id=b.id WHERE {rng_a} GROUP BY a.c1 "
                 "HAVING COUNT(*)>10 ORDER BY a.c1 LIMIT 20",
                 kind="join", join_hint=True, ordered=True, kinds=_CORE),
]
FEATURE_CASES.extend(_FEATURES_NEST)

# Additional subquery-position and nesting combinations.
_FEATURES_NEST2 = [
    QueryFeature("FEAT-SUB-SELECT-IN",
                 "SELECT id,c1 IN (SELECT c1 FROM {t} WHERE {rng}) "
                 "FROM {t} WHERE {rng} ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SUB-SELECT-EXISTS",
                 "SELECT id,EXISTS(SELECT 1 FROM {t} b WHERE b.val>90) "
                 "FROM {t} WHERE {rng} ORDER BY id{tie} LIMIT 20",
                 ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SUB-HAVING-IN",
                 "SELECT c1,COUNT(*) FROM {t} WHERE {rng} GROUP BY c1 "
                 "HAVING c1 IN (SELECT c1 FROM {t} WHERE val>50) "
                 "ORDER BY c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-SUB-HAVING-SCALAR",
                 "SELECT c1,COUNT(*) FROM {t} WHERE {rng} GROUP BY c1 "
                 "HAVING COUNT(*)>(SELECT MIN(cnt) FROM (SELECT COUNT(*) "
                 "AS cnt FROM {t} WHERE {rng} GROUP BY c1) x) "
                 "ORDER BY c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),
    QueryFeature("FEAT-NEST-JOIN-UNION",
                 "SELECT x.c1,SUM(x.cnt) FROM (SELECT c1,COUNT(*) AS cnt "
                 "FROM {t} WHERE {rng} GROUP BY c1 UNION ALL "
                 "SELECT c1,COUNT(*) FROM {t} WHERE {rng} GROUP BY c1) x "
                 "JOIN (SELECT c1 FROM {t} WHERE {rng} GROUP BY c1) y "
                 "ON x.c1=y.c1 GROUP BY x.c1 ORDER BY x.c1 LIMIT 20",
                 kind="join", join_hint=True, ordered=True,
                 kinds=("normal", "child", "super", "virtual", "virtual_super")),
    QueryFeature("FEAT-NEST-5LEVEL",
                 "SELECT e.c1,e.m FROM (SELECT d.c1,MAX(d.s) AS m FROM ("
                 "SELECT c.c1,SUM(c.v) AS s FROM (SELECT b.c1,b.val AS v "
                 "FROM (SELECT a.c1,a.val FROM (SELECT c1,val FROM {t} "
                 "WHERE {rng}) a WHERE a.val>=0) b WHERE b.val<100) c "
                 "GROUP BY c.c1) d GROUP BY d.c1) e ORDER BY e.c1 LIMIT 20",
                 kind="aggregate", ordered=True, kinds=_CORE),
]
FEATURE_CASES.extend(_FEATURES_NEST2)
