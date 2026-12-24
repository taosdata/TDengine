/*
 * fqwrite - deterministic bulk writer for the query-parallelism performance tests.
 *
 * Modes:
 *   sub   : one child table (default name d0) holding "rows" rows laid out in cycles
 *           of 1000 rows (1 ms step) separated by a 6 s gap.
 *   super : many child tables (--rows-per-child, default 100), children placed on
 *           disjoint time ranges, tag gid = child index.
 *   wins  : 100000 external-window rows [ts, end_ts] for the same layouts.
 *
 * Build:
 *   gcc -O2 -o fqwrite fqwrite.c -I<repo>/source/taos-community/include/client \
 *       -L<repo>/debug/build/lib -ltaos -Wl,-rpath,<repo>/debug/build/lib -lpthread
 */
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "taos.h"

#define BASE_MS 1735689600000LL /* 2025-01-01 00:00:00.000 +08:00 */
#define ROWS_PER_CYCLE 1000
#define CYCLE_MS 7000
#define SUPER_CHILD_GAP_MS 6100
#define SUPER_ROWS_PER_CHILD 100
#define SUPER_CHILD_GAP 6000

typedef enum { MODE_SUB, MODE_SUPER, MODE_WINS } EMode;

typedef struct {
  const char *db;
  const char *stable;
  const char *childPrefix;
  EMode       mode;
  int64_t     startChild;
  int64_t     endChild;   /* super: exclusive; sub: unused */
  int64_t     totalRows;  /* sub */
  int64_t     winsRows;
  int         batch;      /* rows per statement for sub, children per statement for super */
  int         winsChildLayout; /* wins: 1 = child layout, 0 = cycle layout */
  int         rowsPerChild;
  int         threadId;
  int         threadNum;
  int64_t     doneRows;
  int64_t     failed;
} SWorker;

static int64_t nowMs(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void fillCommon(char *buf, size_t cap, size_t *len, int64_t r, int64_t ts, int64_t cycleForVal) {
  int64_t c1 = r % 1000000;
  double  c2 = (double)((r * 7919) % 1000) + (double)(r % 1000) / 1000.0;
  int64_t c4 = (r * 131) % 1000000000;
  double  val = (cycleForVal >= 0 && (r % 1000) < 10) ? 1e9 : 100.0 + (double)(cycleForVal % 97);
  int     state = (int)(cycleForVal % 2);
  int     flag = ((r % 1000) == 0) ? 1 : (((r % 1000) == 999) ? 2 : 0);
  int32_t g = (int32_t)(r % 10000000);
  int n = snprintf(buf + *len, cap - *len,
                   "(%lld,%lld,%lld,%.3f,'dev-%lld',%lld,%.1f,%d,%d,%d)",
                   (long long)ts, (long long)r, (long long)c1, c2, (long long)(r % 1000),
                   (long long)c4, val, state, flag, g);
  *len += (size_t)n;
}

static void fillSuperRow(char *buf, size_t cap, size_t *len, int64_t child, int64_t j, int64_t rowsPerChild) {
  int64_t r = child * rowsPerChild + j;
  int64_t ts = BASE_MS + child * (rowsPerChild + SUPER_CHILD_GAP) + j;
  int64_t c1 = r % 1000000;
  double  c2 = (double)((r * 7919) % 1000) + (double)(r % 1000) / 1000.0;
  int64_t c4 = (r * 131) % 1000000000;
  double  val = (j < 10) ? 1e9 : 100.0 + (double)(child % 97);
  int     state = (int)(child % 2);
  int     flag = (j == 0) ? 1 : ((j == rowsPerChild - 1) ? 2 : 0);
  int32_t g = (int32_t)(r % 10000000);
  int n = snprintf(buf + *len, cap - *len,
                   "(%lld,%lld,%lld,%.3f,'dev-%lld',%lld,%.1f,%d,%d,%d)",
                   (long long)ts, (long long)r, (long long)c1, c2, (long long)(r % 1000),
                   (long long)c4, val, state, flag, g);
  *len += (size_t)n;
}

static const char *gConfigDir = NULL;

static TAOS *connectDb(const char *db) {
  if (gConfigDir != NULL) {
    taos_options(TSDB_OPTION_CONFIGDIR, gConfigDir);
  }
  TAOS *taos = taos_connect("localhost", "root", "taosdata", db, 0);
  if (taos == NULL) {
    fprintf(stderr, "connect failed: %s\n", taos_errstr(NULL));
  }
  return taos;
}

static int execSql(TAOS *taos, const char *sql, SWorker *w) {
  for (int attempt = 0; attempt < 3; ++attempt) {
    TAOS_RES *res = taos_query(taos, sql);
    int32_t   code = taos_errno(res);
    if (code == 0) {
      taos_free_result(res);
      return 0;
    }
    fprintf(stderr, "[t%d] sql failed code=0x%x msg=%s attempt=%d len=%zu\n", w->threadId, code,
            taos_errstr(res), attempt + 1, strlen(sql));
    taos_free_result(res);
    usleep(200000);
  }
  w->failed++;
  return -1;
}

/* ---------------- sub mode ---------------- */
static void *subWorker(void *arg) {
  SWorker *w = (SWorker *)arg;
  TAOS    *taos = connectDb(w->db);
  if (!taos) return NULL;

  int64_t rowsPerThread = w->totalRows / w->threadNum;
  int64_t begin = w->threadId * rowsPerThread;
  int64_t end = (w->threadId == w->threadNum - 1) ? w->totalRows : begin + rowsPerThread;

  size_t cap = (size_t)w->batch * 160 + 4096;
  char  *sql = malloc(cap);
  char  *row = malloc(512);
  if (!sql || !row) { fprintf(stderr, "oom\n"); exit(1); }

  int64_t t0 = nowMs();
  int64_t r = begin;
  while (r < end) {
    int64_t batchEnd = r + w->batch;
    if (batchEnd > end) batchEnd = end;
    size_t len = 0;
    int n = snprintf(sql, cap, "INSERT INTO %s VALUES ", w->childPrefix);
    len += (size_t)n;
    for (int64_t i = r; i < batchEnd; ++i) {
      int64_t c = i / ROWS_PER_CYCLE;
      int64_t j = i % ROWS_PER_CYCLE;
      int64_t ts = BASE_MS + c * CYCLE_MS + j;
      size_t rl = 0;
      fillCommon(row, 512, &rl, i, ts, c);
      memcpy(sql + len, row, rl);
      len += rl;
      if (i + 1 < batchEnd) sql[len++] = ',';
    }
    sql[len] = 0;
    if (execSql(taos, sql, w) != 0) break;
    w->doneRows += batchEnd - r;
    r = batchEnd;
  }
  int64_t elapsed = nowMs() - t0;
  fprintf(stderr, "[sub t%d] rows=%lld elapsed=%lldms rate=%.0f rows/s failed=%lld\n", w->threadId,
          (long long)w->doneRows, (long long)elapsed,
          elapsed > 0 ? (double)w->doneRows * 1000.0 / (double)elapsed : 0.0, (long long)w->failed);
  free(sql);
  free(row);
  taos_close(taos);
  return NULL;
}

/* ---------------- super mode ---------------- */
static void *superWorker(void *arg) {
  SWorker *w = (SWorker *)arg;
  TAOS    *taos = connectDb(w->db);
  if (!taos) return NULL;

  int64_t childrenPerThread = (w->endChild - w->startChild) / w->threadNum;
  int64_t begin = w->startChild + w->threadId * childrenPerThread;
  int64_t end = (w->threadId == w->threadNum - 1) ? w->endChild : begin + childrenPerThread;

  size_t cap = (size_t)w->batch * (128 + (size_t)w->rowsPerChild * 96) + 4096;
  char  *sql = malloc(cap);
  char  *row = malloc(512);
  if (!sql || !row) { fprintf(stderr, "oom\n"); exit(1); }

  int64_t t0 = nowMs();
  for (int64_t c0 = begin; c0 < end; c0 += w->batch) {
    int64_t c1 = c0 + w->batch;
    if (c1 > end) c1 = end;
    size_t len = 0;
    len += (size_t)snprintf(sql + len, cap - len, "INSERT INTO ");
    for (int64_t child = c0; child < c1; ++child) {
      len += (size_t)snprintf(sql + len, cap - len, "%s%lld USING %s TAGS(%lld) VALUES ",
                              w->childPrefix, (long long)child, w->stable, (long long)child);
      for (int64_t j = 0; j < w->rowsPerChild; ++j) {
        size_t rl = 0;
        fillSuperRow(row, 512, &rl, child, j, w->rowsPerChild);
        memcpy(sql + len, row, rl);
        len += rl;
        if (j + 1 < w->rowsPerChild) sql[len++] = ',';
      }
      if (child + 1 < c1) sql[len++] = ' ';
    }
    sql[len] = 0;
    if (execSql(taos, sql, w) != 0) break;
    w->doneRows += (c1 - c0) * w->rowsPerChild;
  }
  int64_t elapsed = nowMs() - t0;
  fprintf(stderr, "[super t%d] children=[%lld,%lld) rows=%lld elapsed=%lldms rate=%.0f rows/s failed=%lld\n",
          w->threadId, (long long)begin, (long long)end, (long long)w->doneRows,
          (long long)elapsed, elapsed > 0 ? (double)w->doneRows * 1000.0 / (double)elapsed : 0.0,
          (long long)w->failed);
  free(sql);
  free(row);
  taos_close(taos);
  return NULL;
}

/* ---------------- wins mode ---------------- */
static void *winsWorker(void *arg) {
  SWorker *w = (SWorker *)arg;
  TAOS    *taos = connectDb(w->db);
  if (!taos) return NULL;

  size_t cap = 256 * 1024;
  char  *sql = malloc(cap);
  if (!sql) { fprintf(stderr, "oom\n"); exit(1); }

  int64_t perThread = w->winsRows / w->threadNum;
  int64_t begin = w->threadId * perThread;
  int64_t end = (w->threadId == w->threadNum - 1) ? w->winsRows : begin + perThread;
  int64_t t0 = nowMs();
  for (int64_t s = begin; s < end; s += 1000) {
    int64_t e = s + 1000;
    if (e > end) e = end;
    size_t len = (size_t)snprintf(sql, cap, "INSERT INTO wins VALUES ");
    for (int64_t i = s; i < e; ++i) {
      int64_t start, stop;
      if (w->winsChildLayout) {
        start = BASE_MS + i * (w->rowsPerChild + SUPER_CHILD_GAP);
        stop = start + w->rowsPerChild - 1;
      } else {
        start = BASE_MS + i * CYCLE_MS;
        stop = start + ROWS_PER_CYCLE - 1;
      }
      len += (size_t)snprintf(sql + len, cap - len, "(%lld,%lld)", (long long)start, (long long)stop);
      if (i + 1 < e) sql[len++] = ',';
    }
    sql[len] = 0;
    if (execSql(taos, sql, w) != 0) break;
    w->doneRows += e - s;
  }
  int64_t elapsed = nowMs() - t0;
  fprintf(stderr, "[wins t%d] rows=%lld elapsed=%lldms failed=%lld\n", w->threadId,
          (long long)w->doneRows, (long long)elapsed, (long long)w->failed);
  free(sql);
  taos_close(taos);
  return NULL;
}

static void usage(const char *p) {
  fprintf(stderr,
          "usage: %s --mode sub|super|wins --db DB [--stable ST] [--prefix d] "
          "[--start-child N] [--end-child N] [--rows N] [--wins N] [--threads 8] [--batch N] "
          "[--rows-per-child N] [--wins-layout cycle|child] [--config-dir DIR]\n",
          p);
}

int main(int argc, char **argv) {
  const char *mode = NULL, *db = NULL, *stable = "st_super", *prefix = "d";
  int64_t startChild = 0, endChild = 0, totalRows = 0, winsRows = 100000;
  int threads = 8, batch = 0, rowsPerChildArg = 100;
  const char *winsLayout = "cycle";

  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--mode")) mode = argv[++i];
    else if (!strcmp(argv[i], "--db")) db = argv[++i];
    else if (!strcmp(argv[i], "--stable")) stable = argv[++i];
    else if (!strcmp(argv[i], "--prefix")) prefix = argv[++i];
    else if (!strcmp(argv[i], "--start-child")) startChild = atoll(argv[++i]);
    else if (!strcmp(argv[i], "--end-child")) endChild = atoll(argv[++i]);
    else if (!strcmp(argv[i], "--rows")) totalRows = atoll(argv[++i]);
    else if (!strcmp(argv[i], "--wins")) winsRows = atoll(argv[++i]);
    else if (!strcmp(argv[i], "--threads")) threads = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--batch")) batch = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--wins-layout")) winsLayout = argv[++i];
    else if (!strcmp(argv[i], "--rows-per-child")) rowsPerChildArg = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--config-dir")) gConfigDir = argv[++i];
    else { usage(argv[0]); return 1; }
  }
  if (!mode || !db) { usage(argv[0]); return 1; }

  SWorker *ws = calloc((size_t)threads, sizeof(SWorker));
  pthread_t *tids = calloc((size_t)threads, sizeof(pthread_t));
  int64_t t0 = nowMs();
  for (int i = 0; i < threads; ++i) {
    ws[i].db = db;
    ws[i].stable = stable;
    ws[i].childPrefix = prefix;
    ws[i].mode = !strcmp(mode, "sub") ? MODE_SUB : (!strcmp(mode, "super") ? MODE_SUPER : MODE_WINS);
    ws[i].startChild = startChild;
    ws[i].endChild = endChild;
    ws[i].totalRows = totalRows;
    ws[i].winsRows = winsRows;
    ws[i].threadId = i;
    ws[i].threadNum = threads;
    if (!strcmp(mode, "sub")) ws[i].batch = batch > 0 ? batch : 5000;
    else if (!strcmp(mode, "super")) ws[i].batch = batch > 0 ? batch : 50;
    else ws[i].batch = 1000;
    ws[i].winsChildLayout = !strcmp(winsLayout, "child");
    ws[i].rowsPerChild = rowsPerChildArg > 0 ? rowsPerChildArg : 100;
    pthread_create(&tids[i], NULL, !strcmp(mode, "sub") ? subWorker : (!strcmp(mode, "super") ? superWorker : winsWorker), &ws[i]);
  }
  int64_t total = 0, failed = 0;
  for (int i = 0; i < threads; ++i) {
    pthread_join(tids[i], NULL);
    total += ws[i].doneRows;
    failed += ws[i].failed;
  }
  int64_t elapsed = nowMs() - t0;
  fprintf(stderr, "TOTAL mode=%s rows=%lld elapsed=%lldms rate=%.0f rows/s failed=%lld\n", mode,
          (long long)total, (long long)elapsed, elapsed > 0 ? (double)total * 1000.0 / (double)elapsed : 0.0,
          (long long)failed);
  free(ws);
  free(tids);
  return failed == 0 ? 0 : 2;
}
