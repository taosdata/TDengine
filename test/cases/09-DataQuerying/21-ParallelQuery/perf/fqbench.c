/*
 * fqbench - run SQL files against TDengine and report wall time, rows, checksum.
 *
 * usage: fqbench --config-dir DIR --sql-file FILE [--runs 3] [--warmup 1]
 *                [--out out.csv] [--label MODE] [--db DB]
 *
 * SQL file: one SQL per line; blank lines and lines starting with '#' are ignored.
 * Lines may be prefixed with "id|" to name the statement.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <signal.h>
#include <unistd.h>

#include "taos.h"

static int64_t nowUs(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}

static uint64_t mix(uint64_t h, uint64_t v) {
  h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
  return h;
}

static int gNoChecksum = 0;
static long long gInversions = 0, gOrderChecked = 0, gPrevTs = -1;
static int64_t gFetchUs = 0, gLoopUs = 0, gFetches = 0, gBlocks = 0, gMaxFetchUs = 0;
static int64_t gT0 = 0;
static int gTrace = 0;
static int gDrop = 0; /* discard mode: count blocks/rows only, touch no column data */
static volatile long long gRowsNow = 0;
static int gSlowUs = -1; /* FQBENCH_SLOW_US: per-block consumer delay to provoke backpressure */

static void onAlarm(int sig) {
  (void)sig;
  fprintf(stderr, "[hang] blocks=%lld fetches=%lld rows=%lld\n", (long long)gBlocks,
          (long long)gFetches, gRowsNow);
  _exit(2);
}

typedef struct {
  int64_t  rows;
  uint64_t checksum;
  int32_t  code;
} SResult;

#define ADD_CHECKSUM(v) (out.checksum += ((uint64_t)(v) + 0x9e3779b97f4a7c15ULL) * 0xbf58476d1ce4e5b9ULL)

static SResult consume(TAOS_RES *res) {
  SResult out = {0};
  int          nf = taos_field_count(res);
  TAOS_FIELD  *fields = taos_fetch_fields(res);
  bool        *nulls = NULL;
  int          nullCap = 0;
  while (1) {
    TAOS_ROW rows = NULL;
    int64_t  ft0 = nowUs();
    int      n = taos_fetch_block(res, &rows);
    int64_t  ft1 = nowUs();
    gFetchUs += ft1 - ft0; gFetches++;
    if (ft1 - ft0 > gMaxFetchUs) gMaxFetchUs = ft1 - ft0;
    if (gTrace && n > 0) fprintf(stderr, "[blk] t=%lldus wait=%lldus n=%d\n", (long long)(ft1 - gT0), (long long)(ft1 - ft0), n);
    if (gTrace && n == 0) fprintf(stderr, "[end] t=%lldus\n", (long long)(ft1 - gT0));
    if (n < 0) {
      int32_t ec = taos_errno(res);
      if (ec == 0) ec = -1;
      fprintf(stderr, "fetch failed: 0x%x %s\n", ec, taos_errstr(res));
      out.rows = -1;
      out.code = ec;
      free(nulls);
      return out;
    }
    if (!gDrop && n > 0 && taos_field_count(res) > 0) {
      TAOS_FIELD* f0 = taos_fetch_fields(res);
      if (f0[0].type == TSDB_DATA_TYPE_TIMESTAMP) {
        int64_t* tv = (int64_t*)rows[0];
        for (int i = 0; i < n; ++i) {
          if (tv != NULL && gPrevTs >= 0 && tv[i] < gPrevTs) gInversions++;
          if (tv != NULL) gPrevTs = tv[i];
        }
        gOrderChecked += n;
      }
    }
    if (n == 0) {
      int32_t ec = taos_errno(res);
      if (ec != 0) {
        fprintf(stderr, "[end-err] 0x%x %s\n", ec, taos_errstr(res));
        out.code = ec;
      }
      break;
    }
    gBlocks++;
    if (gSlowUs < 0) {
      const char* slowEnv = getenv("FQBENCH_SLOW_US");
      gSlowUs = (slowEnv != NULL) ? atoi(slowEnv) : 0;
      if (gSlowUs < 0) gSlowUs = 0;
    }
    if (gSlowUs > 0) usleep((useconds_t)gSlowUs);
    if (gNoChecksum) {
      out.rows += n;
      gRowsNow = out.rows;
      gLoopUs += nowUs() - ft1;
      continue;
    }
    if (n > nullCap) {
      nulls = realloc(nulls, (size_t)n);
      nullCap = n;
    }
    for (int f = 0; f < nf; ++f) {
      int8_t t = fields[f].type;
      bool var = (t == TSDB_DATA_TYPE_BINARY || t == TSDB_DATA_TYPE_VARBINARY ||
                  t == TSDB_DATA_TYPE_NCHAR || t == TSDB_DATA_TYPE_JSON ||
                  t == TSDB_DATA_TYPE_GEOMETRY);
      char *base = (char *)rows[f];
      if (base == NULL) continue;
      int nr = n;
      if (taos_is_null_by_column(res, f, nulls, &nr) != 0 || nr < n) {
        for (int i = 0; i < n; ++i) nulls[i] = taos_is_null(res, i, f);
      }
      if (var) {
        int *offsets = taos_get_column_data_offset(res, f);
        if (offsets == NULL) continue;
        for (int i = 0; i < n; ++i) {
          if (nulls[i] || offsets[i] < 0) continue;
          int16_t len = *(int16_t *)(base + offsets[i]);
          ADD_CHECKSUM(len < 0 ? 0 : len);
        }
        continue;
      }
      switch (t) {
        case TSDB_DATA_TYPE_BOOL:
        case TSDB_DATA_TYPE_UTINYINT: {
          uint8_t *p = (uint8_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM(p[i]);
          break;
        }
        case TSDB_DATA_TYPE_TINYINT: {
          int8_t *p = (int8_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM((uint64_t)(int64_t)p[i]);
          break;
        }
        case TSDB_DATA_TYPE_USMALLINT: {
          uint16_t *p = (uint16_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM(p[i]);
          break;
        }
        case TSDB_DATA_TYPE_SMALLINT: {
          int16_t *p = (int16_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM((uint64_t)(int64_t)p[i]);
          break;
        }
        case TSDB_DATA_TYPE_UINT: {
          uint32_t *p = (uint32_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM(p[i]);
          break;
        }
        case TSDB_DATA_TYPE_INT: {
          int32_t *p = (int32_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM((uint64_t)(int64_t)p[i]);
          break;
        }
        case TSDB_DATA_TYPE_UBIGINT: {
          uint64_t *p = (uint64_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM(p[i]);
          break;
        }
        case TSDB_DATA_TYPE_BIGINT:
        case TSDB_DATA_TYPE_TIMESTAMP: {
          int64_t *p = (int64_t *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM((uint64_t)p[i]);
          break;
        }
        case TSDB_DATA_TYPE_FLOAT: {
          float *p = (float *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM((uint64_t)(int64_t)(p[i] * 1000.0));
          break;
        }
        case TSDB_DATA_TYPE_DOUBLE: {
          double *p = (double *)base;
          for (int i = 0; i < n; ++i) if (!nulls[i]) ADD_CHECKSUM((uint64_t)(int64_t)(p[i] * 1000.0));
          break;
        }
        default: break;
      }
    }
    out.rows += n;
    gLoopUs += nowUs() - ft1;
  }
  free(nulls);
  return out;
}

int main(int argc, char **argv) {
  const char *cfgDir = NULL, *sqlFile = NULL, *outFile = NULL, *label = "S", *dbName = NULL;
  int         runs = 3, warmup = 1, autoEnable = 0;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--config-dir")) cfgDir = argv[++i];
    else if (!strcmp(argv[i], "--sql-file")) sqlFile = argv[++i];
    else if (!strcmp(argv[i], "--out")) outFile = argv[++i];
    else if (!strcmp(argv[i], "--label")) label = argv[++i];
    else if (!strcmp(argv[i], "--runs")) runs = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--warmup")) warmup = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--db")) dbName = argv[++i];
    else if (!strcmp(argv[i], "--no-checksum")) gNoChecksum = 1;
    else if (!strcmp(argv[i], "--auto")) autoEnable = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--drop")) gDrop = 1;
    else if (!strcmp(argv[i], "--trace")) gTrace = 1;
    else {
      fprintf(stderr, "unknown arg %s\n", argv[i]);
      return 1;
    }
  }
  if (!sqlFile) {
    fprintf(stderr, "usage: %s --config-dir DIR --sql-file FILE [--runs 3] [--warmup 1] [--out CSV] [--label S] [--db DB]\n", argv[0]);
    return 1;
  }
  if (cfgDir) {
    taos_options(TSDB_OPTION_CONFIGDIR, cfgDir);
  }
  signal(SIGALRM, onAlarm);
  const char* timeoutEnv = getenv("FQBENCH_TIMEOUT");
  alarm(timeoutEnv ? atoi(timeoutEnv) : 12);
  if (autoEnable) {
    setConfRet cr = taos_set_config("queryParaAutoEnable 1");
    if (cr.retCode != 0) fprintf(stderr, "taos_set_config failed: %d %s\n", cr.retCode, cr.retMsg);
  }
  const char* hostEnv = getenv("FQBENCH_HOST");
  const char* portEnv = getenv("FQBENCH_PORT");
  const char* host = (hostEnv != NULL && hostEnv[0] != '\0') ? hostEnv : "localhost";
  uint16_t    port = (portEnv != NULL && portEnv[0] != '\0') ? (uint16_t)atoi(portEnv) : 0;
  TAOS *taos = taos_connect(host, "root", "taosdata", dbName, port);
  if (!taos) {
    fprintf(stderr, "connect failed: %s\n", taos_errstr(NULL));
    return 1;
  }

  FILE *in = fopen(sqlFile, "r");
  if (!in) { perror("sql file"); return 1; }
  FILE *out = outFile ? fopen(outFile, "a") : NULL;
  if (out) fprintf(out, "label,sql_id,run,elapsed_us,rows,checksum,status\n");

  char line[1 << 20];
  int  idx = 0;
  while (fgets(line, sizeof(line), in)) {
    char *p = line;
    while (*p == ' ' || *p == '\t') ++p;
    size_t len = strlen(p);
    while (len && (p[len - 1] == '\n' || p[len - 1] == '\r')) p[--len] = 0;
    if (len == 0 || p[0] == '#') continue;
    char *sql = p;
    char  idbuf[64];
    snprintf(idbuf, sizeof(idbuf), "q%d", idx);
    char *bar = strchr(p, '|');
    if (bar) { *bar = 0; sql = bar + 1; snprintf(idbuf, sizeof(idbuf), "%s", p); }
    ++idx;

    for (int run = -warmup; run < runs; ++run) {
      int64_t t0 = nowUs();
      fprintf(stderr, "[win] start=%lld\n", (long long)t0);
      gFetchUs = gLoopUs = gFetches = gBlocks = gMaxFetchUs = 0; gT0 = t0;
      TAOS_RES *res = taos_query(taos, sql);
      int64_t tQuery = nowUs();
      int32_t code = taos_errno(res);
      SResult r = {0};
      if (code == 0) {
        r = consume(res);
        if (r.code != 0) code = r.code;
      }
      int64_t tendUs = nowUs();
      fprintf(stderr, "[win] end=%lld\n", (long long)tendUs);
      int64_t elapsed = tendUs - t0;
      fprintf(stderr, "[order] checked=%lld inversions=%lld\n", gOrderChecked, gInversions);
      gInversions = 0; gOrderChecked = 0; gPrevTs = -1;
      fprintf(stderr, "[timing] wall=%lldus query=%lldus fetch=%lldus loop=%lldus fetches=%lld blocks=%lld maxfetch=%lldus\n",
              (long long)elapsed, (long long)(tQuery - t0), (long long)gFetchUs, (long long)gLoopUs,
              (long long)gFetches, (long long)gBlocks, (long long)gMaxFetchUs);
      if (code != 0) {
        fprintf(stderr, "[%s %s] ERROR 0x%x %s\n", label, idbuf, code, taos_errstr(res));
      }
      if (res) taos_free_result(res);
      if (run >= 0) {
        printf("%s,%s,%d,%lld,%lld,%llu,%s\n", label, idbuf, run, (long long)elapsed,
               (long long)r.rows, (unsigned long long)r.checksum, code == 0 ? "ok" : "error");
        if (out) fprintf(out, "%s,%s,%d,%lld,%lld,%llu,%s\n", label, idbuf, run, (long long)elapsed,
                         (long long)r.rows, (unsigned long long)r.checksum, code == 0 ? "ok" : "error");
        fflush(stdout);
        if (out) fflush(out);
      } else {
        fprintf(stderr, "[%s %s] warmup %lldus rows=%lld status=%s\n", label, idbuf, (long long)elapsed,
                (long long)r.rows, code == 0 ? "ok" : "error");
      }
      if (code != 0) break;
    }
  }
  fclose(in);
  if (out) fclose(out);
  taos_close(taos);
  return 0;
}
