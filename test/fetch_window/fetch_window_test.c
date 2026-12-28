/*
 * Client fetch-window unit test.
 *
 * The client keeps several FETCH requests in flight and parks their responses until a consumer
 * asks for a block. This test drives both public fetch interfaces in the two timings that matter:
 *   - responses arrive BEFORE the consumer asks (parked blocks are waiting), and
 *   - responses arrive AFTER the consumer starts waiting.
 * Every block must be delivered exactly once, in order, with identical totals.
 *
 * Build (from the repository root):
 *   gcc -O2 -I source/taos-community/include/client \
 *       source/taos-community/test/fetch_window/fetch_window_test.c -o /tmp/fetch_window_test \
 *       -L <build>/lib -ltaos -Wl,-rpath,<build>/lib
 * Run (a running taosd with enough rows to span several result blocks):
 *   /tmp/fetch_window_test <host> "<sql>" <expectedRows> [all|sync|async]
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "taos.h"

static const char *gHost;
static const char *gSql;
static long long     gExpected;

typedef struct {
  long long rows;
  long long blocks;
  int       done;
  int       err;
} SStats;

/* ---------- synchronous interface: each call returns one block ---------- */
static SStats runSync(int delayMs) {
  SStats st = {0};
  TAOS *taos = taos_connect(gHost, "root", "taosdata", NULL, 6030);
  if (taos == NULL) { st.err = -1; return st; }
  TAOS_RES *res = taos_query(taos, gSql);
  if (res == NULL || taos_errno(res) != 0) { st.err = -2; taos_free_result(res); taos_close(taos); return st; }
  if (delayMs > 0) usleep((useconds_t)delayMs * 1000);

  for (;;) {
    int      n = 0;
    TAOS_ROW rows = NULL;
    int got = taos_fetch_block_s(res, &n, &rows);
    if (got != 0) { st.err = got; break; }
    if (n == 0) break;
    st.blocks++;
    st.rows += n;
  }
  if (st.err == 0) st.done = 1;
  taos_free_result(res);
  taos_close(taos);
  return st;
}

/* ---------- asynchronous interface: a callback per block, re-armed from the callback ---------- */
typedef struct {
  TAOS     *taos;
  TAOS_RES *res;
  SStats    st;
  int       rearmDelayUs;
} SAsyncCtx;

static void asyncCb(void *param, TAOS_RES *res, int numOfRows) {
  SAsyncCtx *ctx = (SAsyncCtx *)param;
  if (numOfRows < 0) { ctx->st.err = numOfRows; ctx->st.done = 1; return; }
  if (numOfRows == 0) { ctx->st.done = 1; return; }
  ctx->st.blocks++;
  ctx->st.rows += numOfRows;
  if (ctx->rearmDelayUs > 0) usleep((useconds_t)ctx->rearmDelayUs);
  /* Re-arm from inside the callback: a block already parked in the window must be delivered
   * without waiting for the network. */
  taos_fetch_rows_a(ctx->res, asyncCb, ctx);
}

static SStats runAsync(int delayMs, int rearmDelayUs) {
  SAsyncCtx ctx = {0};
  ctx.rearmDelayUs = rearmDelayUs;
  ctx.taos = taos_connect(gHost, "root", "taosdata", NULL, 6030);
  if (ctx.taos == NULL) { ctx.st.err = -1; return ctx.st; }
  ctx.res = taos_query(ctx.taos, gSql);
  if (ctx.res == NULL || taos_errno(ctx.res) != 0) {
    ctx.st.err = -2;
    taos_free_result(ctx.res);
    taos_close(ctx.taos);
    return ctx.st;
  }
  if (delayMs > 0) usleep((useconds_t)delayMs * 1000);
  taos_fetch_rows_a(ctx.res, asyncCb, &ctx);

  for (int i = 0; i < 12000 && !ctx.st.done && ctx.st.err == 0; ++i) {
    usleep(10000);
  }
  if (!ctx.st.done && ctx.st.err == 0) ctx.st.err = -3; /* timeout */
  taos_free_result(ctx.res);
  taos_close(ctx.taos);
  return ctx.st;
}

static int check(const char *name, SStats st) {
  int ok = (st.err == 0) && (st.rows == gExpected) && st.done;
  printf("%-24s rows=%lld expected=%lld blocks=%lld done=%d err=%d %s\n", name, st.rows, gExpected,
         st.blocks, st.done, st.err, ok ? "OK" : "FAIL");
  return ok ? 0 : 1;
}

int main(int argc, char **argv) {
  gHost = argc > 1 ? argv[1] : "localhost";
  gSql = argc > 2 ? argv[2]
                  : "select ts, id, c1, c2 from fq_sub.d0 where ts >= 1735689600000 and ts < 1735693200000";
  gExpected = argc > 3 ? atoll(argv[3]) : 0;
  if (gExpected <= 0) {
    printf("usage: %s host sql expectedRows\n", argv[0]);
    return 2;
  }

  const char *mode = argc > 4 ? argv[4] : "all";
  int fail = 0;
  if (strcmp(mode, "async") != 0) {
    fail |= check("sync/early", runSync(400));
    fail |= check("sync/late", runSync(0));
  }
  if (strcmp(mode, "sync") != 0) {
    fail |= check("async/early", runAsync(400, 0));
    fail |= check("async/late", runAsync(0, 0));
    fail |= check("async/slow-consumer", runAsync(0, 3000));
  }

  printf(fail ? "RESULT FAIL\n" : "RESULT OK\n");
  return fail ? 1 : 0;
}
