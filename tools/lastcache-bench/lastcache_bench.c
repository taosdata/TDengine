/*
 * lastcache_bench -- last / last_row cache & file-index benchmark.
 *
 * Writes go through STMT2 columnar binding (taos_stmt2_bind_param_column) so the
 * client path is the real one and SQL splicing never becomes the bottleneck.
 *
 * Workload model (mixed on purpose, one database, one set of vgroups):
 *   - dense small tables   t_small0 .. t_small<N-1>  : (ts, c1, c2, c3), every row full
 *   - sparse wide tables   t_wide0 .. t_wide<M-1>    : (ts, w0..w<K-1>), column k is
 *                                                      written only every period(k) rows,
 *                                                      so LAST(wk) faces a null run of
 *                                                      period(k)-1 rows
 * Both shapes share the vgroups because cacheLastSize is per-vnode: a value tuned
 * for one shape is wrong for the other, and splitting the benchmark hides that.
 *
 * Modes:
 *   setup    create db/stables and pre-create subtables
 *   write    writers only             -> rows/s, write latency
 *   read     readers only             -> QPS, query latency
 *   mixed    writers + readers        -> M2: lock contention, write tail under read load
 *   cold     readers only, no warmup  -> M3: run immediately after a taosd restart
 *   churn    writers + range DELETE + drop/create batches
 *   verify   deterministic last-value check against the write pattern
 *   all      setup -> mixed -> verify
 *
 * Query kinds (--query):
 *   point    SELECT LAST(c1),LAST(c2),LAST(c3) FROM t_small<i>   dense, per table
 *   widecol  SELECT LAST(w<k>) FROM t_wide<i>                    sparse, worst case
 *   stable   SELECT LAST(c1) FROM stb_small                      whole super table
 *   lastrow  SELECT LAST_ROW(*) FROM t_small<i>
 *   mix      pick one per query
 */
#define _GNU_SOURCE
#include <errno.h>
#include <getopt.h>
#include <inttypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <taos.h>

#define TS_BASE        1700000000000LL
#define SQL_MAX        16384
#define MAX_BATCH      8192
#define LAT_MAX_US     1000000 /* 1s */
#define LAT_RES_US     10
#define LAT_BUCKETS    (LAT_MAX_US / LAT_RES_US + 1)
#define DEFAULT_WCOLS  200
#define DEFAULT_SPARSE 180

/* ------------------------------------------------------------------ */
/* options                                                            */
/* ------------------------------------------------------------------ */

typedef enum { M_SETUP = 0, M_WRITE, M_READ, M_MIXED, M_COLD, M_CHURN, M_VERIFY, M_ALL, M_SQL } BenchMode;
typedef enum { Q_POINT = 0, Q_WIDECOL, Q_STABLE, Q_LASTROW, Q_MIX } QueryKind;

static const char *kModeName[]  = {"setup", "write", "read", "mixed", "cold", "churn", "verify", "all", "sql"};
static const char *kQueryName[] = {"point", "widecol", "stable", "lastrow", "mix"};

typedef struct {
  const char *host;
  int         port;
  const char *user;
  const char *pass;
  const char *db;

  int         vgroups;
  const char *cachemodel;
  int         cachesize;
  int         duration;

  int         ntables;
  int         nwide;
  int         wcols;
  int         sparseFrom;
  int         column;   /* widecol target column; -1 = last column */
  int         rows;
  int         batch;
  bool        precreate;

  int         writers;
  int         readers;
  int         seconds;
  bool        flush;   /* FLUSH DATABASE after a write run, to force data files */
  unsigned    seed;

  BenchMode   mode;
  QueryKind   query;
  const char *sql;
} Opts;

static Opts g = {.host = "127.0.0.1",
                 .port = 6030,
                 .user = "root",
                 .pass = "taosdata",
                 .db = "bench",
                 .vgroups = 4,
                 .cachemodel = "both",
                 .cachesize = 128,
                 .duration = 10,
                 .ntables = 100000,
                 .nwide = 20,
                 .wcols = DEFAULT_WCOLS,
                 .sparseFrom = DEFAULT_SPARSE,
                 .column = -1,
                 .rows = 2000,
                 .batch = 200,
                 .precreate = true,
                 .writers = 8,
                 .readers = 16,
                 .seconds = 60,
                 .flush = false,
                 .seed = 42,
                 .mode = M_MIXED,
                 .query = Q_MIX,
                 .sql = NULL};

/* ------------------------------------------------------------------ */
/* counters and latency histogram                                     */
/* ------------------------------------------------------------------ */

static atomic_int    g_running = 0;
static atomic_llong  g_rows = 0;
static atomic_llong  g_ops = 0;
static atomic_llong  g_wr_err = 0;
static atomic_llong  g_rd_err = 0;
static atomic_llong  g_deletes = 0;
static atomic_llong  g_ddl = 0;
static atomic_ullong g_hist[LAT_BUCKETS];
static atomic_ullong g_hist_ovf = 0;

static double now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}

static inline void lat_add(double ms) {
  uint64_t us = (uint64_t)(ms * 1000.0);
  if (us >= LAT_MAX_US) {
    atomic_fetch_add(&g_hist_ovf, 1);
    return;
  }
  atomic_fetch_add(&g_hist[us / LAT_RES_US], 1);
}

static double lat_pct(double p) {
  uint64_t total = atomic_load(&g_hist_ovf);
  for (int i = 0; i < LAT_BUCKETS; i++) total += atomic_load(&g_hist[i]);
  if (total == 0) return 0.0;
  uint64_t want = (uint64_t)(p * (double)total);
  if (want == 0) want = 1;
  uint64_t acc = 0;
  for (int i = 0; i < LAT_BUCKETS; i++) {
    acc += atomic_load(&g_hist[i]);
    if (acc >= want) return (i + 1) * (double)LAT_RES_US / 1000.0;
  }
  return (double)LAT_MAX_US / 1000.0;
}

static void hist_reset(void) {
  for (int i = 0; i < LAT_BUCKETS; i++) atomic_store(&g_hist[i], 0);
  atomic_store(&g_hist_ovf, 0);
}

/* ------------------------------------------------------------------ */
/* helpers                                                            */
/* ------------------------------------------------------------------ */

static void on_signal(int sig) {
  (void)sig;
  atomic_store(&g_running, 0);
}

static TAOS *connect_db(const char *db) {
  TAOS *taos = taos_connect(g.host, g.user, g.pass, db, g.port);
  if (!taos) {
    fprintf(stderr, "connect failed (%s:%d): %s\n", g.host, g.port, taos_errstr(NULL));
    exit(2);
  }
  return taos;
}

static int exec_sql(TAOS *taos, const char *sql) {
  TAOS_RES *res = taos_query(taos, sql);
  int       code = taos_errno(res);
  if (code != 0) fprintf(stderr, "sql failed (%d): %s\n  sql(%.200s)\n", code, taos_errstr(res), sql);
  taos_free_result(res);
  return code;
}

static int exec_sql_quiet(TAOS *taos, const char *sql) {
  TAOS_RES *res = taos_query(taos, sql);
  int       code = taos_errno(res);
  taos_free_result(res);
  return code;
}

static int64_t ts_of(int64_t row) { return TS_BASE + row; }

/* period of wide value column k; 1 means written on every row */
static int64_t col_period(int k) {
  if (k < g.sparseFrom) return 1;
  return 1LL << ((k - g.sparseFrom) % 20 + 1);
}

static int64_t last_row_with_value(int64_t rows, int64_t period) {
  if (rows <= 0 || period <= 0) return -1;
  return ((rows - 1) / period) * period;
}

/* ------------------------------------------------------------------ */
/* schema                                                             */
/* ------------------------------------------------------------------ */

static int setup_db(void) {
  TAOS *taos = connect_db(NULL);
  char  sql[1024];

  snprintf(sql, sizeof(sql), "DROP DATABASE IF EXISTS %s", g.db);
  if (exec_sql(taos, sql) != 0) { taos_close(taos); return -1; }

  snprintf(sql, sizeof(sql),
           "CREATE DATABASE %s VGROUPS %d CACHEMODEL '%s' CACHESIZE %d DURATION %d WAL_LEVEL 2", g.db, g.vgroups,
           g.cachemodel, g.cachesize, g.duration);
  if (exec_sql(taos, sql) != 0) { taos_close(taos); return -1; }

  snprintf(sql, sizeof(sql),
           "CREATE STABLE %s.stb_small (ts TIMESTAMP, c1 INT, c2 DOUBLE, c3 BINARY(16)) TAGS (t1 INT)", g.db);
  if (exec_sql(taos, sql) != 0) { taos_close(taos); return -1; }

  char  *w = malloc(SQL_MAX);
  size_t n = 0;
  n += (size_t)snprintf(w + n, SQL_MAX - n, "CREATE STABLE %s.stb_wide (ts TIMESTAMP", g.db);
  for (int k = 0; k < g.wcols && n < SQL_MAX - 64; k++) n += (size_t)snprintf(w + n, SQL_MAX - n, ", w%d DOUBLE", k);
  snprintf(w + n, SQL_MAX - n, ") TAGS (t1 INT)");
  int code = exec_sql(taos, w);
  free(w);
  taos_close(taos);
  return code;
}

static void precreate(int n, const char *prefix, const char *stable) {
  const size_t cap = 1 << 20;
  TAOS        *taos = connect_db(g.db);
  char        *sql = malloc(cap);
  int          done = 0, per = 2000;

  fprintf(stderr, "pre-create %d %s tables...\n", n, prefix);
  while (done < n) {
    int    end = done + per;
    if (end > n) end = n;
    size_t pos = (size_t)snprintf(sql, cap, "CREATE TABLE IF NOT EXISTS ");
    for (int i = done; i < end && pos < cap - 128; i++)
      pos += (size_t)snprintf(sql + pos, cap - pos, "t_%s%d USING %s TAGS(%d) ", prefix, i, stable, i);
    if (exec_sql(taos, sql) != 0) { free(sql); taos_close(taos); exit(1); }
    done = end;
    if (done % 20000 == 0) fprintf(stderr, "  %d/%d\n", done, n);
  }
  free(sql);
  taos_close(taos);
  fprintf(stderr, "pre-create done.\n");
}

/* ------------------------------------------------------------------ */
/* writer (STMT2 columnar bind)                                       */
/* ------------------------------------------------------------------ */

typedef struct {
  int     id;
  int     kind; /* 0 = small, 1 = wide */
  int     tbl_start;
  int     tbl_count;
  int64_t rows_per_tbl;
  bool    loop;
} WriterArg;

typedef struct {
  int64_t ts[MAX_BATCH];
  int32_t c1[MAX_BATCH];
  double  c2[MAX_BATCH];
  char    c3[MAX_BATCH][16];
  int32_t c3len[MAX_BATCH];
  int32_t tag[MAX_BATCH];
} SmallBuf;

typedef struct {
  int64_t ts[MAX_BATCH];
  double  val[MAX_BATCH];
  char    isnull[MAX_BATCH];
  int32_t tag[MAX_BATCH];
} WideBuf;

static void build_insert_sql(char *dst, size_t cap, int kind, int tbl) {
  if (kind == 0) {
    snprintf(dst, cap, "INSERT INTO %s.t_small%d VALUES (?,?,?,?)", g.db, tbl);
    return;
  }
  size_t n = (size_t)snprintf(dst, cap, "INSERT INTO %s.t_wide%d VALUES (?", g.db, tbl);
  for (int k = 0; k < g.wcols && n < cap - 16; k++) n += (size_t)snprintf(dst + n, cap - n, ",?");
  snprintf(dst + n, cap - n, ")");
}

static void *writer_thread(void *arg) {
  WriterArg *a = (WriterArg *)arg;
  TAOS      *taos = connect_db(g.db);
  char       sql[SQL_MAX];

  const int ncol = (a->kind == 0) ? 4 : g.wcols + 1; /* ts + values */

  TAOS_STMT2_OPTION          opt = {0};
  TAOS_STMT2                *stmt = NULL;
  int                        curTbl = -1;
  TAOS_STMT2_COLUMN_BIND    *cols = calloc((size_t)ncol, sizeof(*cols));
  SmallBuf                  *sb = (a->kind == 0) ? calloc(1, sizeof(SmallBuf)) : NULL;
  WideBuf                   *wb = (a->kind == 1) ? calloc(1, sizeof(WideBuf)) : NULL;
  double                   **wval = NULL;
  char                     **wnull = NULL;
  TAOS_STMT2_COLUMN_BIND    *wbind = NULL;

  if (a->kind == 1) {
    wval = calloc((size_t)g.wcols, sizeof(double *));
    wnull = calloc((size_t)g.wcols, sizeof(char *));
    wbind = calloc((size_t)g.wcols, sizeof(TAOS_STMT2_COLUMN_BIND));
    for (int k = 0; k < g.wcols; k++) {
      wval[k] = calloc(MAX_BATCH, sizeof(double));
      wnull[k] = calloc(MAX_BATCH, 1);
    }
  }

  /* column binds reference fixed buffers for the lifetime of the thread */
  cols[0].buffer_type = TSDB_DATA_TYPE_TIMESTAMP;
  cols[0].buffer = (a->kind == 0) ? (void *)sb->ts : (void *)wb->ts;
  cols[0].length = NULL;
  cols[0].is_null = NULL;
  if (a->kind == 0) {
    cols[1].buffer_type = TSDB_DATA_TYPE_INT;
    cols[1].buffer = sb->c1;
    cols[2].buffer_type = TSDB_DATA_TYPE_DOUBLE;
    cols[2].buffer = sb->c2;
    cols[3].buffer_type = TSDB_DATA_TYPE_BINARY;
    cols[3].buffer = sb->c3;
    cols[3].length = sb->c3len;
  } else {
    for (int k = 0; k < g.wcols; k++) {
      wbind[k].buffer_type = TSDB_DATA_TYPE_DOUBLE;
      wbind[k].buffer = wval[k];
      wbind[k].length = NULL;
      wbind[k].is_null = wnull[k];
      cols[k + 1] = wbind[k];
    }
  }

  int64_t row = 0;
  int64_t total = (int64_t)a->tbl_count * a->rows_per_tbl;

  while (atomic_load(&g_running)) {
    int     tbl = a->tbl_start + (int)((row / a->rows_per_tbl) % a->tbl_count);
    int64_t within = row % a->rows_per_tbl;
    int     n = g.batch;
    int64_t left = a->rows_per_tbl - within;
    if (left < n) n = (int)left;
    if (n <= 0) { row++; continue; }
    if (n > MAX_BATCH) n = MAX_BATCH;

    if (tbl != curTbl) {
      if (stmt) { taos_stmt2_close(stmt); stmt = NULL; }
      build_insert_sql(sql, sizeof(sql), a->kind, tbl);
      stmt = taos_stmt2_init(taos, &opt);
      if (!stmt || taos_stmt2_prepare(stmt, sql, (unsigned long)strlen(sql)) != 0) {
        fprintf(stderr, "stmt2 prepare failed for %d: %s\n", tbl, stmt ? taos_stmt2_error(stmt) : "init");
        atomic_fetch_add(&g_wr_err, 1);
        break;
      }
      curTbl = tbl;
    }

    if (a->kind == 0) {
      for (int i = 0; i < n; i++) {
        int64_t r = within + i;
        sb->ts[i] = ts_of(r);
        sb->c1[i] = (int32_t)r;
        sb->c2[i] = (double)r * 0.5;
        sb->c3len[i] = snprintf(sb->c3[i], sizeof(sb->c3[i]), "r%" PRId64, r);
      }
    } else {
      for (int i = 0; i < n; i++) wb->ts[i] = ts_of(within + i);
      for (int k = 0; k < g.wcols; k++) {
        int64_t p = col_period(k);
        for (int i = 0; i < n; i++) {
          int64_t r = within + i;
          bool    has = (p == 1) || (r % p == 0);
          wnull[k][i] = has ? 0 : 1;
          wval[k][i] = has ? (double)(r + k) : 0.0;
        }
      }
    }

    TAOS_STMT2_COLUMN_BINDV bindv = {.num_columns = ncol, .num_rows = n, .num_tables = 0, .columns = cols};

    double t0 = now_ms();
    int    code = taos_stmt2_bind_param_column(stmt, &bindv);
    int    affected = 0;
    if (code == 0) code = taos_stmt2_exec(stmt, &affected);
    if (code != 0) {
      atomic_fetch_add(&g_wr_err, 1);
      if (atomic_load(&g_wr_err) <= 5) fprintf(stderr, "write failed: %s\n", taos_stmt2_error(stmt));
    } else {
      atomic_fetch_add(&g_rows, n);
    }
    lat_add(now_ms() - t0);

    row += n;
    if (!a->loop && a->rows_per_tbl > 0 && row >= total) break;
  }

  if (stmt) taos_stmt2_close(stmt);
  if (wbind) {
    for (int k = 0; k < g.wcols; k++) {
      free(wval[k]);
      free(wnull[k]);
    }
    free(wval);
    free(wnull);
    free(wbind);
  }
  free(cols);
  free(sb);
  free(wb);
  taos_close(taos);
  return NULL;
}

/* ------------------------------------------------------------------ */
/* reader                                                             */
/* ------------------------------------------------------------------ */

typedef struct {
  int       id;
  QueryKind kind;
  int       span_dense;
  int       span_wide;
} ReaderArg;

static void *reader_thread(void *arg) {
  ReaderArg *a = (ReaderArg *)arg;
  TAOS      *taos = connect_db(g.db);
  char       sql[512];
  unsigned   st = (unsigned)(a->id * 2654435761u + g.seed);

  while (atomic_load(&g_running)) {
    int pick = (a->kind == Q_MIX) ? (int)(rand_r(&st) % 4u) : (int)a->kind;
    switch (pick) {
      case Q_POINT:
        snprintf(sql, sizeof(sql), "SELECT LAST(c1),LAST(c2),LAST(c3) FROM t_small%d",
                 (int)(rand_r(&st) % (unsigned)a->span_dense));
        break;
      case Q_WIDECOL: {
        int col = (g.column >= 0 && g.column < g.wcols) ? g.column : g.wcols - 1;
        snprintf(sql, sizeof(sql), "SELECT LAST(w%d) FROM t_wide%d", col,
                 (int)(rand_r(&st) % (unsigned)a->span_wide));
        break;
      }
      case Q_STABLE:
        snprintf(sql, sizeof(sql), "SELECT LAST(c1) FROM stb_small");
        break;
      default:
        snprintf(sql, sizeof(sql), "SELECT LAST_ROW(*) FROM t_small%d", (int)(rand_r(&st) % (unsigned)a->span_dense));
        break;
    }

    double    t0 = now_ms();
    TAOS_RES *res = taos_query(taos, sql);
    int       code = taos_errno(res);
    if (code == 0) {
      TAOS_ROW row = taos_fetch_row(res);
      (void)row;
    }
    taos_free_result(res);
    lat_add(now_ms() - t0);

    if (code == 0) atomic_fetch_add(&g_ops, 1);
    else atomic_fetch_add(&g_rd_err, 1);
  }

  taos_close(taos);
  return NULL;
}

/* ------------------------------------------------------------------ */
/* churn                                                              */
/* ------------------------------------------------------------------ */

static void *churn_thread(void *arg) {
  (void)arg;
  TAOS *taos = connect_db(g.db);
  char  sql[256];
  int   n = 0;
  while (atomic_load(&g_running)) {
    int    tbl = n % (g.ntables > 0 ? g.ntables : 1);
    double t0 = now_ms();
    snprintf(sql, sizeof(sql), "DELETE FROM t_small%d WHERE ts > %" PRId64, tbl, ts_of(g.rows / 2));
    if (exec_sql_quiet(taos, sql) == 0) atomic_fetch_add(&g_deletes, 1);
    if (n % 50 == 0) {
      snprintf(sql, sizeof(sql), "DROP TABLE IF EXISTS t_small%d", (tbl + 1) % g.ntables);
      exec_sql_quiet(taos, sql);
      snprintf(sql, sizeof(sql), "CREATE TABLE IF NOT EXISTS t_small%d USING stb_small TAGS(%d)",
               (tbl + 1) % g.ntables, (tbl + 1) % g.ntables);
      exec_sql_quiet(taos, sql);
      atomic_fetch_add(&g_ddl, 1);
    }
    lat_add(now_ms() - t0);
    n++;
    usleep(2000);
  }
  taos_close(taos);
  return NULL;
}

/* ------------------------------------------------------------------ */
/* verify                                                             */
/* ------------------------------------------------------------------ */

static int verify_one(TAOS *taos, const char *sql, int64_t expect, const char *label) {
  TAOS_RES *res = taos_query(taos, sql);
  if (taos_errno(res) != 0) {
    fprintf(stderr, "verify query failed: %s\n  %s\n", taos_errstr(res), sql);
    taos_free_result(res);
    return 1;
  }
  TAOS_ROW row = taos_fetch_row(res);
  int      bad = 0;
  if (!row || row[0] == NULL) {
    if (expect >= 0) {
      fprintf(stderr, "verify %s: got NULL, expect %" PRId64 "\n", label, expect);
      bad = 1;
    }
  } else if (*(int64_t *)row[0] != expect) {
    fprintf(stderr, "verify %s: got %" PRId64 ", expect %" PRId64 "\n", label, *(int64_t *)row[0], expect);
    bad = 1;
  }
  taos_free_result(res);
  return bad;
}

static int run_verify(void) {
  TAOS *taos = connect_db(g.db);
  char  sql[512];
  int   bad = 0;
  int   ncheck = g.ntables < 20 ? g.ntables : 20;

  for (int i = 0; i < ncheck; i++) {
    int t = (int)((int64_t)i * g.ntables / ncheck);
    snprintf(sql, sizeof(sql), "SELECT LAST(ts) FROM t_small%d", t);
    bad += verify_one(taos, sql, ts_of(g.rows - 1), "small.last(ts)");

    /* last_row must still see the newest row even when every value column of
     * that row is null, which is exactly what the block-skip must not break. */
    snprintf(sql, sizeof(sql), "SELECT LAST_ROW(ts) FROM t_small%d", t);
    bad += verify_one(taos, sql, ts_of(g.rows - 1), "small.last_row(ts)");
  }

  int nw = g.nwide < 5 ? g.nwide : 5;
  for (int i = 0; i < nw; i++) {
    int t = (int)((int64_t)i * g.nwide / nw);
    for (int k = g.sparseFrom; k < g.wcols; k += 10) {
      int64_t r = last_row_with_value(g.rows, col_period(k));
      char    label[64];
      snprintf(label, sizeof(label), "wide%d.last(w%d)", t, k);
      snprintf(sql, sizeof(sql), "SELECT LAST(ts) FROM t_wide%d WHERE w%d IS NOT NULL", t, k);
      bad += verify_one(taos, sql, ts_of(r), label);

      snprintf(sql, sizeof(sql), "SELECT LAST_ROW(ts) FROM t_wide%d", t);
      snprintf(label, sizeof(label), "wide%d.last_row(ts)", t);
      bad += verify_one(taos, sql, ts_of(g.rows - 1), label);
    }
  }

  taos_close(taos);
  fprintf(stderr, "verify: %s\n", bad ? "FAILED" : "OK");
  return bad ? 1 : 0;
}

/* ------------------------------------------------------------------ */
/* driver                                                             */
/* ------------------------------------------------------------------ */

static void *reporter(void *arg) {
  (void)arg;
  double  t0 = now_ms(), prev = 0;
  int64_t prev_ops = 0, prev_rows = 0;
  while (atomic_load(&g_running)) {
    sleep(1);
    double  el = (now_ms() - t0) / 1000.0;
    int64_t ops = atomic_load(&g_ops), rows = atomic_load(&g_rows);
    fprintf(stderr, "  [%5.1fs] qps=%8.0f rows/s=%10.0f err=%lld/%lld p50=%.2fms p99=%.2fms\n", el,
            (double)(ops - prev_ops) / (el - prev), (double)(rows - prev_rows) / (el - prev),
            (long long)atomic_load(&g_rd_err), (long long)atomic_load(&g_wr_err), lat_pct(0.50), lat_pct(0.99));
    prev = el;
    prev_ops = ops;
    prev_rows = rows;
  }
  return NULL;
}

/* Returns the number of threads actually started: never more than there are
 * tables to write, otherwise the extra threads would be handed an empty, or an
 * out-of-range, table slice. */
static int start_writers(pthread_t *th, WriterArg *wa, int n, int kind, bool loop) {
  int total = (kind == 0 ? g.ntables : g.nwide);
  if (total <= 0) return 0;
  int nthreads = (n < total) ? n : total;
  int per = total / nthreads;
  int rem = total % nthreads;
  int start = 0;
  for (int i = 0; i < nthreads; i++) {
    int count = per + (i < rem ? 1 : 0);
    wa[i] = (WriterArg){.id = i,
                        .kind = kind,
                        .tbl_start = start,
                        .tbl_count = count,
                        .rows_per_tbl = g.rows,
                        .loop = loop};
    pthread_create(&th[i], NULL, writer_thread, &wa[i]);
    start += count;
  }
  return nthreads;
}

static void run_readers(int seconds) {
  int        n = g.readers;
  pthread_t *th = calloc((size_t)n, sizeof(*th));
  ReaderArg *ra = calloc((size_t)n, sizeof(*ra));
  for (int i = 0; i < n; i++) {
    ra[i] = (ReaderArg){.id = i, .kind = g.query, .span_dense = g.ntables, .span_wide = g.nwide};
    pthread_create(&th[i], NULL, reader_thread, &ra[i]);
  }
  if (seconds > 0) {
    sleep((unsigned)seconds);
    atomic_store(&g_running, 0);
  }
  for (int i = 0; i < n; i++) pthread_join(th[i], NULL);
  free(th);
  free(ra);
}

static void print_summary(const char *label, double secs) {
  int64_t ops = atomic_load(&g_ops), rows = atomic_load(&g_rows);
  fprintf(stderr, "\n== %s ==\n", label);
  fprintf(stderr, "  elapsed      : %.2f s\n", secs);
  fprintf(stderr, "  queries      : %" PRId64 "  (%.0f qps)\n", ops, secs > 0 ? (double)ops / secs : 0.0);
  fprintf(stderr, "  rows written : %" PRId64 "  (%.0f rows/s)\n", rows, secs > 0 ? (double)rows / secs : 0.0);
  fprintf(stderr, "  errors       : read=%" PRId64 " write=%" PRId64 "\n", (int64_t)atomic_load(&g_rd_err),
          (int64_t)atomic_load(&g_wr_err));
  fprintf(stderr, "  deletes/ddl  : %" PRId64 "/%" PRId64 "\n", (int64_t)atomic_load(&g_deletes),
          (int64_t)atomic_load(&g_ddl));
  fprintf(stderr, "  latency      : p50=%.2fms p90=%.2fms p99=%.2fms p999=%.2fms\n", lat_pct(0.50), lat_pct(0.90),
          lat_pct(0.99), lat_pct(0.999));
}

static void usage(void) {
  fprintf(stderr,
          "usage: lastcache_bench --mode=<setup|write|read|mixed|cold|churn|verify|all> [options]\n"
          "  --host=127.0.0.1 --port=6030 --user=root --pass=taosdata --db=bench\n"
          "  --cachemodel=both (none|last_row|last_value|both)  --cachesize=128 (MB)\n"
          "  --vgroups=4 --duration=10\n"
          "  --ntables=100000 --nwide=20 --wcols=%d --sparse-from=%d --rows=2000 --batch=200\n"
          "  --column=<k>  (widecol target column; default last column)\n"
          "  --writers=8 --readers=16 --seconds=60\n"
          "  --query=<point|widecol|stable|lastrow|mix>\n"
          "  --precreate=1  (required: writes bind a fixed table name in the SQL)\n",
          DEFAULT_WCOLS, DEFAULT_SPARSE);
}

static BenchMode parse_mode(const char *s) {
  for (int i = 0; i < (int)(sizeof(kModeName) / sizeof(kModeName[0])); i++)
    if (strcmp(s, kModeName[i]) == 0) return (BenchMode)i;
  fprintf(stderr, "unknown mode: %s\n", s);
  exit(2);
}

static QueryKind parse_query(const char *s) {
  for (int i = 0; i < (int)(sizeof(kQueryName) / sizeof(kQueryName[0])); i++)
    if (strcmp(s, kQueryName[i]) == 0) return (QueryKind)i;
  fprintf(stderr, "unknown query: %s\n", s);
  exit(2);
}

static void parse_args(int argc, char **argv) {
  static struct option lo[] = {{"host", required_argument, 0, 'H'},       {"port", required_argument, 0, 'P'},
                               {"user", required_argument, 0, 'u'},       {"pass", required_argument, 0, 'p'},
                               {"db", required_argument, 0, 'd'},         {"mode", required_argument, 0, 'm'},
                               {"query", required_argument, 0, 'q'},      {"cachemodel", required_argument, 0, 'c'},
                               {"cachesize", required_argument, 0, 'C'},  {"vgroups", required_argument, 0, 'v'},
                               {"duration", required_argument, 0, 'D'},   {"ntables", required_argument, 0, 'n'},
                               {"nwide", required_argument, 0, 'w'},      {"wcols", required_argument, 0, 'W'},
                               {"sparse-from", required_argument, 0, 'S'}, {"column", required_argument, 0, 'X'},
                               {"rows", required_argument, 0, 'r'},
                               {"batch", required_argument, 0, 'b'},      {"precreate", required_argument, 0, 'T'},
                               {"writers", required_argument, 0, 't'},    {"readers", required_argument, 0, 'R'},
                               {"seconds", required_argument, 0, 's'},    {"flush", required_argument, 0, 'F'},
                               {"sql", required_argument, 0, 'Q'}, {"all", no_argument, 0, 'A'},
                               {"help", no_argument, 0, 'h'},             {0, 0, 0, 0}};
  int c;
  while ((c = getopt_long(argc, argv, "", lo, NULL)) != -1) {
    switch (c) {
      case 'H': g.host = optarg; break;
      case 'P': g.port = atoi(optarg); break;
      case 'u': g.user = optarg; break;
      case 'p': g.pass = optarg; break;
      case 'd': g.db = optarg; break;
      case 'm': g.mode = parse_mode(optarg); break;
      case 'q': g.query = parse_query(optarg); break;
      case 'c': g.cachemodel = optarg; break;
      case 'C': g.cachesize = atoi(optarg); break;
      case 'v': g.vgroups = atoi(optarg); break;
      case 'D': g.duration = atoi(optarg); break;
      case 'n': g.ntables = atoi(optarg); break;
      case 'w': g.nwide = atoi(optarg); break;
      case 'W': g.wcols = atoi(optarg); break;
      case 'S': g.sparseFrom = atoi(optarg); break;
      case 'X': g.column = atoi(optarg); break;
      case 'r': g.rows = atoi(optarg); break;
      case 'b': g.batch = atoi(optarg); break;
      case 'T': g.precreate = atoi(optarg) != 0; break;
      case 't': g.writers = atoi(optarg); break;
      case 'R': g.readers = atoi(optarg); break;
      case 's': g.seconds = atoi(optarg); break;
      case 'F': g.flush = atoi(optarg) != 0; break;
      case 'Q': g.sql = optarg; break;
      case 'A': g.mode = M_ALL; break;
      case 'h': usage(); exit(0);
      default: usage(); exit(2);
    }
  }
  if (g.batch > MAX_BATCH) g.batch = MAX_BATCH;
  if (g.wcols > 1000) g.wcols = 1000;
  if (g.sparseFrom > g.wcols) g.sparseFrom = g.wcols;
  if (g.ntables < 1) g.ntables = 1;
  if (g.rows < 1) g.rows = 1;
}

static int prepare_data(void) {
  if (setup_db() != 0) return -1;
  if (!g.precreate) {
    fprintf(stderr, "note: --precreate=0 is not supported by the fixed-name STMT2 path\n");
    return -1;
  }
  if (g.ntables > 0) precreate(g.ntables, "small", "stb_small");
  if (g.nwide > 0) precreate(g.nwide, "wide", "stb_wide");
  return 0;
}

int main(int argc, char **argv) {
  parse_args(argc, argv);
  signal(SIGINT, on_signal);
  signal(SIGTERM, on_signal);

  fprintf(stderr,
          "lastcache-bench mode=%s query=%s cache=%s/%dMB tables=%d+%d rows/tbl=%d batch=%d writers=%d "
          "readers=%d\n",
          kModeName[g.mode], kQueryName[g.query], g.cachemodel, g.cachesize, g.ntables, g.nwide, g.rows, g.batch,
          g.writers, g.readers);

  if (g.mode == M_SETUP || g.mode == M_ALL) {
    if (prepare_data() != 0) return 1;
    if (g.mode == M_SETUP) return 0;
  }

  if (g.mode == M_VERIFY) return run_verify();

  if (g.mode == M_SQL) {
    if (g.sql == NULL) { fprintf(stderr, "sql mode needs --sql\n"); return 2; }
    TAOS *taos = connect_db(NULL);
    TAOS_RES *res = taos_query(taos, g.sql);
    if (taos_errno(res) != 0) { fprintf(stderr, "sql failed: %s\n", taos_errstr(res)); taos_free_result(res); taos_close(taos); return 1; }
    int nf = taos_field_count(res);
    TAOS_FIELD *fields = taos_fetch_fields(res);
    for (int i = 0; i < nf; i++) printf("%s%s", i ? "," : "", fields[i].name);
    printf("\n");
    while (1) {
      TAOS_ROW row = taos_fetch_row(res);
      if (!row) break;
      int *lens = taos_fetch_lengths(res);
      for (int i = 0; i < nf; i++) {
        if (!row[i]) printf("%sNULL", i ? "," : "");
        else if (fields[i].type == TSDB_DATA_TYPE_BIGINT || fields[i].type == TSDB_DATA_TYPE_TIMESTAMP)
          printf("%s%lld", i ? "," : "", (long long)*(int64_t*)row[i]);
        else if (fields[i].type == TSDB_DATA_TYPE_INT) printf("%s%d", i ? "," : "", *(int32_t*)row[i]);
        else printf("%s%.*s", i ? "," : "", lens ? lens[i] : 0, (char*)row[i]);
      }
      printf("\n");
    }
    taos_free_result(res);
    taos_close(taos);
    return 0;
  }

  double t0 = now_ms();
  hist_reset();
  atomic_store(&g_running, 1);

  pthread_t rep;
  pthread_create(&rep, NULL, reporter, NULL);

  if (g.mode == M_WRITE) {
    int        nw = g.writers * (g.nwide > 0 ? 2 : 1);
    pthread_t *th = calloc((size_t)nw, sizeof(*th));
    WriterArg *wa = calloc((size_t)nw, sizeof(*wa));
    int        ns = start_writers(th, wa, g.writers, 0, false);
    int        nwd = 0;
    if (g.nwide > 0) nwd = start_writers(th + g.writers, wa + g.writers, g.writers, 1, false);
    for (int i = 0; i < ns; i++) pthread_join(th[i], NULL);
    for (int i = 0; i < nwd; i++) pthread_join(th[g.writers + i], NULL);
    free(th);
    free(wa);
    atomic_store(&g_running, 0);
  } else if (g.mode == M_READ || g.mode == M_COLD) {
    run_readers(g.seconds);
  } else if (g.mode == M_MIXED) {
    int        nw = g.writers * (g.nwide > 0 ? 2 : 1);
    pthread_t *th = calloc((size_t)nw, sizeof(*th));
    WriterArg *wa = calloc((size_t)nw, sizeof(*wa));
    int        ns = start_writers(th, wa, g.writers, 0, true);
    int        nwd = 0;
    if (g.nwide > 0) nwd = start_writers(th + g.writers, wa + g.writers, g.writers, 1, true);
    run_readers(g.seconds);
    atomic_store(&g_running, 0);
    for (int i = 0; i < ns; i++) pthread_join(th[i], NULL);
    for (int i = 0; i < nwd; i++) pthread_join(th[g.writers + i], NULL);
    free(th);
    free(wa);
  } else if (g.mode == M_CHURN) {
    pthread_t  cth, *th = calloc((size_t)g.writers, sizeof(*th));
    WriterArg *wa = calloc((size_t)g.writers, sizeof(*wa));
    pthread_create(&cth, NULL, churn_thread, NULL);
    int ns = start_writers(th, wa, g.writers, 0, true);
    sleep((unsigned)g.seconds);
    atomic_store(&g_running, 0);
    for (int i = 0; i < ns; i++) pthread_join(th[i], NULL);
    pthread_join(cth, NULL);
    free(th);
    free(wa);
  }

  atomic_store(&g_running, 0);
  pthread_join(rep, NULL);
  print_summary(kModeName[g.mode], (now_ms() - t0) / 1000.0);

  if (g.flush) {
    TAOS *taos = connect_db(g.db);
    char  sql[256];
    snprintf(sql, sizeof(sql), "FLUSH DATABASE %s", g.db);
    if (exec_sql(taos, sql) != 0) fprintf(stderr, "flush failed\n");
    else fprintf(stderr, "flushed database %s\n", g.db);
    taos_close(taos);
  }

  if (g.mode == M_ALL) return run_verify();
  return 0;
}
