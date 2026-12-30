/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

/*
 * taosreplay -- workload recording inspector and replayer (DS 6.17-6.24).
 *
 * A development tool, not a shipped product component: it is built from source by
 * whoever needs it and is deliberately absent from the install package (FS 4.10).
 *
 * It uses only public taos.h to talk to the target cluster, and only the shared wlr
 * format library to read recordings. That is the point of the split -- if replay
 * needed client internals, the recording format would not really be the contract
 * between recorder and replayer (DS 7.2).
 *
 * Exit codes (FS 4.12) are part of the interface, since operators script around
 * them:
 *   0  completed, no execution errors
 *   1  reserved for an uncategorized launcher/runtime failure
 *   2  input file, format, or argument error
 *   3  credentials missing or connection failed
 *   4  completed, but with API errors, skips, or incomplete input
 *   5  internal error
 */

#include "replayInt.h"
#include "tcrc32c.h"

#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static void replayPrintUsage(void) {
  (void)printf(
      "taosreplay -- TDengine workload recording inspector and replayer\n"
      "\n"
      "Usage:\n"
      "  taosreplay inspect --input <path> [--input <path>...] [--verbose]\n"
      "  taosreplay export  --input <path> [--input <path>...]\n"
      "                     [--format jsonl|csv] [--output <file>]\n"
      "  taosreplay replay  --input <path> [--input <path>...]\n"
      "                     [-u <user>] [-p <password>] [-h <host>] [-P <port>]\n"
      "                     [--endpoint-map <old-host[:port]=new-host[:port]>...]\n"
      "                     [--allow-incomplete] [--unfinished-timeout <seconds>]\n"
      "                     [--report-dir <path>] [--time-scale <factor>]\n"
      "                     [--allow-sync-overlap]\n"
      "                     [--start-time <iso|epoch|now>] [--repeat <n>]\n"
      "                     [--align-timestamps <interval>]\n"
      "                     [--drop-unchanged] [--drop-tolerance <abs>]\n"
      "                     [--skip-db <db>]... [--no-follow-clock]\n"
      "                     [--max-events <n>]\n"
      "\n"
      "Notes:\n"
      "  --input accepts a session directory or a single .wlr segment.\n"
      "  -u/--user defaults to root and -p/--password to taosdata; -p also accepts\n"
      "  an attached value (-pPASSWORD), like the taos CLI. They may be repeated as\n"
      "  matching -u/-p pairs to supply several recorded users. When -u is given\n"
      "  without -p, a matching TAOSREPLAY_USER_PASSWORD=user=password supplies the\n"
      "  password before the taosdata fallback. When neither -u nor -p is given,\n"
      "  TAOSREPLAY_USER_PASSWORD is required if set. Deprecated aliases accepted\n"
      "  with a warning: --target-host, --target-port, --user-password, and\n"
      "  --allow-async-overlap.\n"
      "  -h/--host defaults to localhost and -P/--port to 6030.\n"
      "  -h/--host and -P/--port are mutually exclusive with --endpoint-map.\n"
      "  --report-dir defaults to the current directory.\n"
      "  --unfinished-timeout defaults to 300 seconds; use 0 to disable the bound.\n"
      "  --time-scale 2 replays in half the recorded time (default 1).\n"
      "  --start-time reruns the recording on a shifted clock instead of its recorded\n"
      "  absolute timestamps: the recorded wall clock at the timeline origin (the moment\n"
      "  the recording began) maps onto --start-time, and every write keeps the offset\n"
      "  between its data timestamp and the wall clock when it was written. A real-time\n"
      "  sample therefore lands near the replay clock, while a backfilled or\n"
      "  out-of-order sample stays exactly as far behind the write instant as recorded.\n"
      "  Accepts an ISO date-time with an optional zone ('2026-12-16 00:00:00+08:00';\n"
      "  without a zone it is local time), an epoch integer of 10/13/16/19 digits\n"
      "  (s/ms/us/ns), or 'now' in any case, resolved when the replay actually starts.\n"
      "  Recordings without a usable wall clock fall back to anchoring the earliest\n"
      "  written timestamp on --start-time.\n"
      "  --align-timestamps <interval> (requires --start-time) rounds the global replay\n"
      "  shift to a multiple of <interval> (for example 60s, 1m, or 1h), and rounds the\n"
      "  per-round step up to a multiple of it, so timestamps that were aligned in the\n"
      "  recording stay aligned after rebasing. It does not move timestamps that were\n"
      "  not aligned in the first place. Every row is still moved by one constant\n"
      "  offset. With --start-time now the replay waits for the aligned start instant\n"
      "  before round 1, preserving each row's original data_ts - write_wall_ts offset\n"
      "  (unless --no-follow-clock is given).\n"
      "  --repeat N replays the session N times in one process. It defaults to 24 with\n"
      "  --start-time and to 1 without it; rounds advance by the recorded timeline\n"
      "  duration plus 1 ms, so each repetition replays the recording back-to-back on\n"
      "  the wall clock. Real-time data does not collide across rounds; recordings\n"
      "  whose data timestamps span more than the recorded timeline (for example\n"
      "  backfill data) can reuse primary keys from an earlier round. Without\n"
      "  --start-time the recorded times are used and only a\n"
      "  single round makes sense. Shifting applies to writes only (INSERT ... VALUES\n"
      "  and line-protocol payloads); recorded queries keep their own time window and\n"
      "  therefore match nothing once the data has been rebased. Keep the shifted\n"
      "  range inside the database KEEP window.\n"
      "  --drop-unchanged turns periodic polling into report by exception: a row of\n"
      "  INSERT ... VALUES whose fields other than the leading timestamp equal the\n"
      "  last row written to the same table is dropped, and a statement left with no\n"
      "  rows is not sent. --drop-tolerance <abs> (implies --drop-unchanged, default 0)\n"
      "  treats float values within that absolute distance of the last written value\n"
      "  as unchanged. Integers, strings, NULL and booleans compare exactly. Other\n"
      "  writes (STMT, schemaless, INSERT ... SELECT) pass through unfiltered.\n"
      "  Calls whose async completion overlapped a later call on the recorded thread\n"
      "  are replayed in recorded begin order. The overlap itself is NOT reproduced:\n"
      "  async APIs are reissued synchronously, so each call finishes before the next\n"
      "  begins. --allow-sync-overlap refuses such a session instead.\n"
      "  --skip-db <db> drops every call that targets <db>: a table reference naming\n"
      "  it as db.table or `db`.`table`, a USE db / select_db call, the fetch, free_result\n"
      "  and STMT calls that belong to a dropped call, and SQL statements that rely\n"
      "  on a connection whose recorded default database is skipped (statements\n"
      "  whose tables are all qualified with another database are kept; a failed\n"
      "  USE/select_db leaves the default database unchanged). The skipped\n"
      "  list always contains log: a recording carries the monitoring clients' own\n"
      "  writes, and replaying them only mixes another instance's log rows into the\n"
      "  target. Repeat the option to add more databases; --skip-db none replays\n"
      "  everything. Calls dropped this way are counted at load and never reach the\n"
      "  round loop.\n"
      "  --no-follow-clock keeps rounds back-to-back. By default, with --start-time\n"
      "  now, a round that would start ahead of the local clock waits for it first,\n"
      "  so the timeline does not drift further ahead from one round to the next.\n"
      "  Within a round --time-scale still releases timestamps ahead of the clock.\n"
      "  --max-events N loads up to N events instead of the default 20000000. The\n"
      "  cap is a memory budget, not a coverage guarantee: the event array costs a\n"
      "  few hundred bytes per event and every segment file is also held in memory\n"
      "  whole, so raise it only as far as the host can hold. Exceeding the cap\n"
      "  prints a WARNING, stops loading, and replays the prefix that was loaded.\n"
      "  A session with a real event gap is refused unless --allow-incomplete is\n"
      "  given. A session that merely has unfinished calls is NOT such a case: a\n"
      "  BEGIN without an END is how a hung call is recorded, and it replays normally.\n"
      "\n"
      "Exit codes: 0 ok, 1 reserved, 2 input/args, 3 credentials/connection, 4 completed with\n"
      "errors or skips, 5 internal error.\n");
}

typedef enum {
  REPLAY_OPT_INPUT = 0,
  REPLAY_OPT_TARGET_HOST,
  REPLAY_OPT_TARGET_PORT,
  REPLAY_OPT_ENDPOINT_MAP,
  /* Reserved: the former --user-password option. Kept so the enum check job sees
   * every existing value unchanged; -u/--user and -p/--password use the members
   * appended below. */
  REPLAY_OPT_USER_PASSWORD,
  REPLAY_OPT_ALLOW_INCOMPLETE,
  REPLAY_OPT_UNFINISHED_TIMEOUT,
  REPLAY_OPT_REPORT_DIR,
  REPLAY_OPT_VERBOSE,
  REPLAY_OPT_FORMAT,
  REPLAY_OPT_OUTPUT,
  REPLAY_OPT_TIME_SCALE,
  /* New members go here: the enum check job rejects a change to any existing value. */
  /* Reserved: the former --allow-async-overlap option; --allow-sync-overlap uses the
   * member appended below. */
  REPLAY_OPT_ALLOW_ASYNC_OVERLAP,
  REPLAY_OPT_REPEAT,
  REPLAY_OPT_START_TIME,
  REPLAY_OPT_DROP_UNCHANGED,
  REPLAY_OPT_DROP_TOLERANCE,
  REPLAY_OPT_SKIP_DB,
  REPLAY_OPT_NO_FOLLOW_CLOCK,
  REPLAY_OPT_MAX_EVENTS,
  REPLAY_OPT_USER,
  REPLAY_OPT_PASSWORD,
  REPLAY_OPT_ALLOW_SYNC_OVERLAP,
  REPLAY_OPT_LEGACY_USER_PASSWORD,
  REPLAY_OPT_LEGACY_ALLOW_ASYNC_OVERLAP,
  REPLAY_OPT_ALIGN_TIMESTAMPS,
} EReplayOptionId;

typedef struct {
  const char     *name;
  EReplayOptionId id;
  bool            takesValue;
  bool            replayOnly;
} SReplayOptionSpec;

static const SReplayOptionSpec kReplayOptionSpecs[] = {
    {"--input", REPLAY_OPT_INPUT, true, false},
    {"-h", REPLAY_OPT_TARGET_HOST, true, true},
    {"--host", REPLAY_OPT_TARGET_HOST, true, true},
    {"-P", REPLAY_OPT_TARGET_PORT, true, true},
    {"--port", REPLAY_OPT_TARGET_PORT, true, true},
    {"--endpoint-map", REPLAY_OPT_ENDPOINT_MAP, true, true},
    {"-u", REPLAY_OPT_USER, true, true},
    {"--user", REPLAY_OPT_USER, true, true},
    {"-p", REPLAY_OPT_PASSWORD, true, true},
    {"--password", REPLAY_OPT_PASSWORD, true, true},
    {"--allow-incomplete", REPLAY_OPT_ALLOW_INCOMPLETE, false, true},
    {"--allow-sync-overlap", REPLAY_OPT_ALLOW_SYNC_OVERLAP, false, true},
    {"--unfinished-timeout", REPLAY_OPT_UNFINISHED_TIMEOUT, true, true},
    {"--report-dir", REPLAY_OPT_REPORT_DIR, true, true},
    {"--verbose", REPLAY_OPT_VERBOSE, false, false},
    {"--format", REPLAY_OPT_FORMAT, true, false},
    {"--output", REPLAY_OPT_OUTPUT, true, false},
    {"--time-scale", REPLAY_OPT_TIME_SCALE, true, true},
    {"--repeat", REPLAY_OPT_REPEAT, true, true},
    {"--start-time", REPLAY_OPT_START_TIME, true, true},
    {"--align-timestamps", REPLAY_OPT_ALIGN_TIMESTAMPS, true, true},
    {"--drop-unchanged", REPLAY_OPT_DROP_UNCHANGED, false, true},
    {"--drop-tolerance", REPLAY_OPT_DROP_TOLERANCE, true, true},
    {"--skip-db", REPLAY_OPT_SKIP_DB, true, false},
    {"--no-follow-clock", REPLAY_OPT_NO_FOLLOW_CLOCK, false, true},
    {"--max-events", REPLAY_OPT_MAX_EVENTS, true, false},
    /* Deprecated compatibility aliases; accepted with a warning, not shown in help. */
    {"--target-host", REPLAY_OPT_TARGET_HOST, true, true},
    {"--target-port", REPLAY_OPT_TARGET_PORT, true, true},
    {"--user-password", REPLAY_OPT_LEGACY_USER_PASSWORD, true, true},
    {"--allow-async-overlap", REPLAY_OPT_LEGACY_ALLOW_ASYNC_OVERLAP, false, true},
};

static const SReplayOptionSpec *replayFindOptionSpec(const char *name) {
  int32_t i;
  for (i = 0; i < (int32_t)(sizeof(kReplayOptionSpecs) / sizeof(kReplayOptionSpecs[0])); ++i) {
    if (strcmp(name, kReplayOptionSpecs[i].name) == 0) return &kReplayOptionSpecs[i];
  }
  return NULL;
}

/* Does `token` start with a known option? Used to reject a missing value that was
 * followed by another option rather than a value. Understands the forms the parser
 * accepts: --name, --name=value and short attached values (-uroot, -pPASS). */
static bool replayTokenIsKnownOption(const char *token) {
  if (token == NULL) return false;
  if (strcmp(token, "--help") == 0 || strcmp(token, "-?") == 0) return true;
  if (replayFindOptionSpec(token) != NULL) return true;
  if (token[0] == '-' && token[1] != '\0' && token[1] != '-' && token[2] != '\0') {
    char shortName[3] = {token[0], token[1], '\0'};
    if (replayFindOptionSpec(shortName) != NULL) return true;
  }
  if (token[0] == '-' && token[1] == '-') {
    const char *eq = strchr(token, '=');
    if (eq != NULL) {
      size_t n = (size_t)(eq - token);
      if (n > 0 && n < 64) {
        char name[64];
        memcpy(name, token, n);
        name[n] = '\0';
        if (replayFindOptionSpec(name) != NULL) return true;
      }
    }
  }
  return false;
}

static bool replayParsePositiveDouble(const char *value, double *out) {
  if (value == NULL || value[0] == '\0') return false;
  const char *p = value;
  int64_t     whole = 0;
  int32_t     frac = 0;
  int32_t     fracDigits = 0;
  bool        haveDigit = false;
  if (*p == '+') ++p;
  while (*p >= '0' && *p <= '9') {
    whole = whole * 10 + (*p - '0');
    if (whole > 1000000) return false;
    haveDigit = true;
    ++p;
  }
  if (*p == '.') {
    ++p;
    while (*p >= '0' && *p <= '9') {
      if (fracDigits < 6) {
        frac = frac * 10 + (*p - '0');
        ++fracDigits;
      }
      haveDigit = true;
      ++p;
    }
  }
  if (!haveDigit || *p != '\0') return false;
  double f = (double)frac;
  for (int32_t i = 0; i < fracDigits; ++i) f /= 10.0;
  double v = (double)whole + f;
  if (!(v > 0.0)) return false;
  *out = v;
  return true;
}

static bool replayIsDecimal(const char *value) {
  if (value == NULL) return false;
  const unsigned char *p = (const unsigned char *)value;
  if (*p == 0) return false;
  if (strlen(value) > 10) return false;
  while (*p != 0) {
    if (*p < '0' || *p > '9') return false;
    ++p;
  }
  return true;
}

static bool replayIsUnsignedDecimalSyntax(const char *value) {
  if (value == NULL || value[0] == '\0') return false;
  for (const unsigned char *p = (const unsigned char *)value; *p != 0; ++p) {
    if (*p < '0' || *p > '9') return false;
  }
  return true;
}

static bool replayValidEndpointPart(const char *start, size_t length) {
  size_t hostLen = length;
  const char *portStart = NULL;
  char portText[16];
  int32_t port = 0;
  size_t i;

  if (start == NULL || length == 0) return false;
  if (start[0] == '[') {
    const char *close = (const char *)memchr(start, ']', length);
    if (close == NULL || close == start + 1) return false;
    for (i = 1; i < (size_t)(close - start); ++i) {
      if (start[i] == ' ' || start[i] == '\t' || start[i] == '\r' || start[i] == '\n') return false;
    }
    hostLen = (size_t)(close - start + 1);
    if (hostLen < length) {
      if (start[hostLen] != ':') return false;
      portStart = start + hostLen + 1;
    }
  } else {
    size_t colonCount = 0;
    size_t colon = 0;
    for (i = 0; i < length; ++i) {
      if (start[i] == ':') {
        colonCount++;
        colon = i;
      }
      if (start[i] == ' ' || start[i] == '\t' || start[i] == '\r' || start[i] == '\n') return false;
    }
    if (colonCount > 1) return true;
    if (colonCount == 1) {
      if (colon == 0 || colon + 1 == length) return false;
      hostLen = colon;
      portStart = start + colon + 1;
    }
  }
  if (hostLen == 0) return false;
  if (portStart == NULL) return true;
  size_t portLen = (size_t)(start + length - portStart);
  if (portLen >= sizeof(portText)) return false;
  memcpy(portText, portStart, portLen);
  portText[portLen] = '\0';
  return replayIsDecimal(portText) && taosStr2int32(portText, &port) == 0 && port > 0 && port <= 65535;
}

static bool replayValidEndpointMapping(const char *value) {
  const char *eq = strchr(value, '=');
  if (eq == NULL || eq == value || eq[1] == '\0') return false;
  if (strchr(eq + 1, '=') != NULL) return false;
  return replayValidEndpointPart(value, (size_t)(eq - value)) &&
         replayValidEndpointPart(eq + 1, strlen(eq + 1));
}

static void replayWarnDeprecatedOption(bool *warned, const char *oldName, const char *replacement) {
  if (!*warned) {
    (void)fprintf(stderr, "WARNING: %s is deprecated; use %s\n", oldName, replacement);
    *warned = true;
  }
}

static int32_t replayParseArgs(int argc, char **argv, SReplayOpts *opts) {
  bool    credentialsOnCommandLine = false;
  bool    warnedLegacyTargetHost = false;
  bool    warnedLegacyTargetPort = false;
  bool    warnedLegacyUserPassword = false;
  bool    warnedLegacyAllowAsyncOverlap = false;
  const char *cliUsers[REPLAY_MAX_CREDS];
  int32_t     cliUserCount = 0;
  const char *cliPasswords[REPLAY_MAX_CREDS];
  int32_t     cliPasswordCount = 0;
  /* Legacy --user-password values are split into a user copy plus the password tail
   * of argv. Static storage keeps the copied user names valid for the whole parse
   * result, like envUser below. */
  static char legacyUserBuf[REPLAY_MAX_CREDS][128];
  int32_t     legacyUserCount = 0;
  memset(opts, 0, sizeof(*opts));
  opts->unfinishedTimeoutSec = 300; /* DS 6.19.1 default */
  opts->targetPort = 0;             /* defaults to 6030 after parsing */
  opts->timeScale = 1.0;
  opts->allowAsyncOverlap = true;   /* --allow-sync-overlap restores the strict mode */
  opts->reportDir = ".";            /* report defaults to the current directory */
  /*
   * repeat stays 0 ("unset") until the input is parsed: --start-time turns an unset
   * repeat into 24 rounds, and without --start-time an unset repeat means one round.
   * Resolving it here would hide the difference between "not given" and "given 1".
   */
  opts->repeat = 0;

  if (argc < 2) {
    replayPrintUsage();
    return REPLAY_EXIT_INPUT;
  }

  if (strcmp(argv[1], "inspect") == 0) {
    opts->mode = REPLAY_MODE_INSPECT;
  } else if (strcmp(argv[1], "export") == 0) {
    opts->mode = REPLAY_MODE_EXPORT;
  } else if (strcmp(argv[1], "replay") == 0) {
    opts->mode = REPLAY_MODE_REPLAY;
  } else if (strcmp(argv[1], "--help") == 0 || strcmp(argv[1], "-?") == 0) {
    replayPrintUsage();
    return REPLAY_EXIT_OK;
  } else {
    (void)fprintf(stderr, "unknown command: %s\n\n", argv[1]);
    replayPrintUsage();
    return REPLAY_EXIT_INPUT;
  }

  for (int i = 2; i < argc; ++i) {
    const char *a = argv[i];
    if (strcmp(a, "--help") == 0 || strcmp(a, "-?") == 0) {
      /* Help is terminal regardless of its position. Keep the already parsed mode
       * only as an internal sentinel so main skips input loading and execution. */
      opts->mode = REPLAY_MODE_NONE;
      replayPrintUsage();
      return REPLAY_EXIT_OK;
    }
    /* Accept the taos CLI spellings as well: --name=value and short attached values
     * (-uroot, -pPASSWORD, -hHOST, -P6030) in addition to --name value / -u value. */
    const char *specName = a;
    const char *inlineValue = NULL;
    char        inlineName[64];
    if (strncmp(a, "--", 2) == 0) {
      const char *eq = strchr(a, '=');
      if (eq != NULL) {
        size_t n = (size_t)(eq - a);
        if (n == 0 || n >= sizeof(inlineName)) {
          (void)fprintf(stderr, "unknown or incomplete argument: %s\n", a);
          return REPLAY_EXIT_INPUT;
        }
        memcpy(inlineName, a, n);
        inlineName[n] = '\0';
        specName = inlineName;
        inlineValue = eq + 1;
      }
    } else if (a[0] == '-' && a[1] != '\0' && a[1] != '-' && a[2] != '\0') {
      inlineName[0] = a[0];
      inlineName[1] = a[1];
      inlineName[2] = '\0';
      specName = inlineName;
      inlineValue = a + 2;
    }
    const SReplayOptionSpec *spec = replayFindOptionSpec(specName);
    if (spec == NULL) {
      (void)fprintf(stderr, "unknown or incomplete argument: %s\n", a);
      return REPLAY_EXIT_INPUT;
    }
    /* Replay-only options are rejected by every other mode. Checking only INSPECT let
     * `export --time-scale 5 --host ...` through, where they were silently
     * ignored -- an operator would believe the speed-up or redirect had been applied. */
    if (opts->mode != REPLAY_MODE_REPLAY && spec->replayOnly) {
      (void)fprintf(stderr, "%s is only valid with replay\n", a);
      return REPLAY_EXIT_INPUT;
    }
    const char *value = NULL;
    if (spec->takesValue) {
      if (inlineValue != NULL) {
        if (inlineValue[0] == '\0') {
          (void)fprintf(stderr, "missing value for %s\n", a);
          return REPLAY_EXIT_INPUT;
        }
        value = inlineValue;
      } else {
        const char *next = (i + 1 < argc) ? argv[i + 1] : NULL;
        bool        nextIsOption = replayTokenIsKnownOption(next);
        if (next == NULL || next[0] == '\0' || nextIsOption) {
          (void)fprintf(stderr, "missing value for %s\n", a);
          return REPLAY_EXIT_INPUT;
        }
        value = argv[++i];
      }
    } else if (inlineValue != NULL) {
      (void)fprintf(stderr, "%s does not take a value\n", specName);
      return REPLAY_EXIT_INPUT;
    }

    switch (spec->id) {
      case REPLAY_OPT_INPUT:
        if (opts->inputCount >= REPLAY_MAX_INPUTS) {
          (void)fprintf(stderr, "too many --input arguments (max %d)\n", REPLAY_MAX_INPUTS);
          return REPLAY_EXIT_INPUT;
        }
        opts->inputs[opts->inputCount++] = value;
        break;
      case REPLAY_OPT_TARGET_HOST:
        if (strcmp(specName, "--target-host") == 0) {
          replayWarnDeprecatedOption(&warnedLegacyTargetHost, "--target-host", "-h/--host");
        }
        opts->targetHost = value;
        break;
      case REPLAY_OPT_TARGET_PORT: {
        if (strcmp(specName, "--target-port") == 0) {
          replayWarnDeprecatedOption(&warnedLegacyTargetPort, "--target-port", "-P/--port");
        }
        /* Range-checked rather than cast: a bare (uint16_t) cast turns 70000 into 4464
         * or a negative into a high port. This tool refuses to connect to an endpoint
         * it cannot resolve exactly, so silently rewriting the port would misdirect
         * replay. */
        int32_t port = 0;
        if (!replayIsDecimal(value) || taosStr2int32(value, &port) != 0 || port <= 0 ||
            port > 65535) {
          (void)fprintf(stderr, "invalid -P/--port '%s': expected 1-65535\n", value);
          return REPLAY_EXIT_INPUT;
        }
        opts->targetPort = (uint16_t)port;
        break;
      }
      case REPLAY_OPT_ENDPOINT_MAP: {
        if (opts->endpointMapCount >= REPLAY_MAX_MAPS) {
          (void)fprintf(stderr, "too many --endpoint-map arguments\n");
          return REPLAY_EXIT_INPUT;
        }
        if (!replayValidEndpointMapping(value)) {
          (void)fprintf(stderr,
                        "invalid --endpoint-map '%s': expected <old-host[:port]=new-host[:port]>\n",
                        value);
          return REPLAY_EXIT_INPUT;
        }
        opts->endpointMaps[opts->endpointMapCount++] = value;
        break;
      }
      case REPLAY_OPT_USER:
        if (cliUserCount >= REPLAY_MAX_CREDS) {
          (void)fprintf(stderr, "too many -u/--user arguments (max %d)\n", REPLAY_MAX_CREDS);
          return REPLAY_EXIT_INPUT;
        }
        if (value[0] == '\0') {
          (void)fprintf(stderr, "-u/--user needs a non-empty user name\n");
          return REPLAY_EXIT_INPUT;
        }
        cliUsers[cliUserCount++] = value;
        break;
      case REPLAY_OPT_PASSWORD:
        if (cliPasswordCount >= REPLAY_MAX_CREDS) {
          (void)fprintf(stderr, "too many -p/--password arguments (max %d)\n", REPLAY_MAX_CREDS);
          return REPLAY_EXIT_INPUT;
        }
        if (value[0] == '\0') {
          (void)fprintf(stderr, "-p/--password needs a non-empty password\n");
          return REPLAY_EXIT_INPUT;
        }
        cliPasswords[cliPasswordCount++] = value;
        credentialsOnCommandLine = true;
        break;
      case REPLAY_OPT_ALLOW_INCOMPLETE:
        opts->allowIncomplete = true;
        break;
      case REPLAY_OPT_ALLOW_SYNC_OVERLAP:
        opts->allowAsyncOverlap = false;
        break;
      case REPLAY_OPT_LEGACY_USER_PASSWORD: {
        replayWarnDeprecatedOption(&warnedLegacyUserPassword, "--user-password",
                                   "-u/--user and -p/--password");
        const char *eq = strchr(value, '=');
        if (eq == NULL || eq == value || eq[1] == '\0') {
          (void)fprintf(stderr,
                        "invalid --user-password '%s': expected <user=password>\n", value);
          return REPLAY_EXIT_INPUT;
        }
        size_t userLen = (size_t)(eq - value);
        if (userLen >= sizeof(legacyUserBuf[0])) {
          (void)fprintf(stderr, "--user-password user name is too long\n");
          return REPLAY_EXIT_INPUT;
        }
        if (cliUserCount >= REPLAY_MAX_CREDS || cliPasswordCount >= REPLAY_MAX_CREDS ||
            legacyUserCount >= REPLAY_MAX_CREDS) {
          (void)fprintf(stderr, "too many --user-password arguments (max %d)\n",
                        REPLAY_MAX_CREDS);
          return REPLAY_EXIT_INPUT;
        }
        memcpy(legacyUserBuf[legacyUserCount], value, userLen);
        legacyUserBuf[legacyUserCount][userLen] = '\0';
        cliUsers[cliUserCount++] = legacyUserBuf[legacyUserCount];
        cliPasswords[cliPasswordCount++] = eq + 1;
        legacyUserCount++;
        credentialsOnCommandLine = true;
        break;
      }
      case REPLAY_OPT_LEGACY_ALLOW_ASYNC_OVERLAP:
        replayWarnDeprecatedOption(&warnedLegacyAllowAsyncOverlap, "--allow-async-overlap",
                                   "the default allow behaviour (use --allow-sync-overlap to reject)");
        opts->allowAsyncOverlap = true;
        break;
      case REPLAY_OPT_USER_PASSWORD:
      case REPLAY_OPT_ALLOW_ASYNC_OVERLAP:
        /* Reserved enum values: retained for enum stability; no spec maps to them. */
        break;
      case REPLAY_OPT_UNFINISHED_TIMEOUT: {
        /* Validated like -P/--port rather than trusting atoi: "abc" and "" both
         * yield 0, which is a MEANINGFUL value here ("no timeout"), so a typo would
         * silently disable the bound instead of being rejected. */
        int32_t timeoutSec = 0;
        if (!replayIsUnsignedDecimalSyntax(value)) {
          (void)fprintf(stderr,
                        "invalid --unfinished-timeout '%s': expected decimal seconds (0 = no timeout)\n",
                        value);
          return REPLAY_EXIT_INPUT;
        }
        if (taosStr2int32(value, &timeoutSec) != 0 || timeoutSec < 0) {
          (void)fprintf(stderr,
                        "invalid --unfinished-timeout '%s': value is outside 0..%d seconds\n",
                        value, INT32_MAX);
          return REPLAY_EXIT_INPUT;
        }
        opts->unfinishedTimeoutSec = timeoutSec;
        break;
      }
      case REPLAY_OPT_REPORT_DIR:
        if (!taosIsDir(value)) {
          (void)fprintf(stderr, "--report-dir '%s' is not an existing directory\n", value);
          return REPLAY_EXIT_INPUT;
        }
        opts->reportDir = value;
        break;
      case REPLAY_OPT_VERBOSE:
        opts->verbose = true;
        break;
      case REPLAY_OPT_FORMAT:
        if (strcmp(value, "jsonl") != 0 && strcmp(value, "csv") != 0) {
          (void)fprintf(stderr, "invalid --format '%s': expected jsonl or csv\n", value);
          return REPLAY_EXIT_INPUT;
        }
        opts->exportFormat = value;
        break;
      case REPLAY_OPT_OUTPUT:
        opts->exportOutput = value;
        break;
      case REPLAY_OPT_TIME_SCALE: {
        double scale = 0.0;
        if (!replayParsePositiveDouble(value, &scale) || scale > 1000.0) {
          (void)fprintf(stderr, "invalid --time-scale '%s': expected a factor in (0, 1000]\n", value);
          return REPLAY_EXIT_INPUT;
        }
        opts->timeScale = scale;
        break;
      }
      case REPLAY_OPT_REPEAT: {
        int64_t n = 0;
        const char *p = value;
        if (*p == '\0') return REPLAY_EXIT_INPUT;
        while (*p >= '0' && *p <= '9') {
          n = n * 10 + (*p - '0');
          if (n > 100000) {
            (void)fprintf(stderr, "invalid --repeat '%s': expected 1..100000\n", value);
            return REPLAY_EXIT_INPUT;
          }
          ++p;
        }
        if (*p != '\0' || n <= 0) {
          (void)fprintf(stderr, "invalid --repeat '%s': expected 1..100000\n", value);
          return REPLAY_EXIT_INPUT;
        }
        opts->repeat = (int32_t)n;
        break;
      }
      case REPLAY_OPT_START_TIME: {
        int64_t startUs = 0;
        bool    isNow = false;
        if (!replayParseStartTime(value, &startUs, &isNow)) {
          (void)fprintf(stderr,
                        "invalid --start-time '%s': expected an ISO date-time, an epoch integer of "
                        "10/13/16/19 digits, or 'now'\n",
                        value);
          return REPLAY_EXIT_INPUT;
        }
        opts->haveStartTime = true;
        opts->startTimeIsNow = isNow;
        opts->startTimeUs = startUs;
        break;
      }
      case REPLAY_OPT_ALIGN_TIMESTAMPS: {
        int64_t intervalUs = 0;
        if (!replayParseAlignInterval(value, &intervalUs)) {
          (void)fprintf(stderr,
                        "invalid --align-timestamps '%s': expected a positive duration such as \n"
                        "60s, 1m, or 1h\n",
                        value);
          return REPLAY_EXIT_INPUT;
        }
        opts->alignTimestampsUs = intervalUs;
        break;
      }
      case REPLAY_OPT_DROP_UNCHANGED:
        opts->dropUnchanged = true;
        break;
      case REPLAY_OPT_DROP_TOLERANCE: {
        char  *end = NULL;
        double tol = taosStr2Double(value, &end);
        /* tol == tol rejects NaN; the upper bound keeps an exponent typo from turning
         * the filter into "drop every float". */
        if (end == value || *end != '\0' || !(tol == tol) || tol < 0.0 || tol > 1e12) {
          (void)fprintf(stderr, "invalid --drop-tolerance '%s': expected a non-negative number\n", value);
          return REPLAY_EXIT_INPUT;
        }
        opts->dropUnchanged = true;
        opts->dropTolerance = tol;
        break;
      }
      case REPLAY_OPT_SKIP_DB: {
        if (value == NULL || value[0] == '\0') {
          (void)fprintf(stderr, "--skip-db needs a database name (use 'none' to skip nothing)\n");
          return REPLAY_EXIT_INPUT;
        }
        if (opts->skipDbCount >= REPLAY_MAX_SKIP_DBS) {
          (void)fprintf(stderr, "too many --skip-db values (at most %d)\n", REPLAY_MAX_SKIP_DBS);
          return REPLAY_EXIT_INPUT;
        }
        opts->skipDbs[opts->skipDbCount++] = value;
        break;
      }
      case REPLAY_OPT_NO_FOLLOW_CLOCK:
        opts->noFollowClock = true;
        break;
      case REPLAY_OPT_MAX_EVENTS: {
        /* A raised cap only buys coverage with memory, so the value is a
         * positive count bounded by the ceiling rather than an open-ended int. */
        int32_t maxEvents = 0;
        if (!replayIsUnsignedDecimalSyntax(value) ||
            taosStr2int32(value, &maxEvents) != 0 || maxEvents <= 0 ||
            maxEvents > REPLAY_MAX_EVENTS_CEILING) {
          (void)fprintf(stderr,
                        "invalid --max-events '%s': expected 1..%d events (default %d)\n",
                        value, REPLAY_MAX_EVENTS_CEILING, REPLAY_MAX_EVENTS);
          return REPLAY_EXIT_INPUT;
        }
        opts->maxEvents = maxEvents;
        break;
      }
    }
  }

  {
    int32_t requested = opts->repeat;
    if (!replayResolveRepeat(opts->haveStartTime, requested, &opts->repeat)) {
      /* Without a start time every round would rewrite the recorded timestamps, which
       * is the overwrite behaviour the rebase exists to avoid. --repeat 1 stays allowed
       * so a script can pass it unconditionally. */
      (void)fprintf(stderr, "--repeat %d requires --start-time\n", requested);
      return REPLAY_EXIT_INPUT;
    }
  }

  if (opts->alignTimestampsUs > 0 && !opts->haveStartTime) {
    (void)fprintf(stderr, "--align-timestamps requires --start-time\n");
    return REPLAY_EXIT_INPUT;
  }

  if (opts->mode != REPLAY_MODE_EXPORT &&
      (opts->exportFormat != NULL || opts->exportOutput != NULL)) {
    (void)fprintf(stderr, "--format and --output are only valid with export\n");
    return REPLAY_EXIT_INPUT;
  }

  if (opts->inputCount == 0) {
    (void)fprintf(stderr, "at least one --input is required\n");
    return REPLAY_EXIT_INPUT;
  }

  /*
   * Mutually exclusive by design (DS 6.20): mixing a blanket redirect with
   * selective mapping leaves it ambiguous which wins, and the failure mode would be
   * some connections pointing at the recorded (possibly production) endpoint.
   */
  if ((opts->targetHost != NULL || opts->targetPort != 0) && opts->endpointMapCount > 0) {
    (void)fprintf(stderr, "-h/--host, -P/--port and --endpoint-map are mutually exclusive\n");
    return REPLAY_EXIT_INPUT;
  }

  /*
   * Default redirect target: the local node on the default port, matching the taos
   * CLI defaults. Applied after the explicit options were validated so --endpoint-map
   * still selects recorded-endpoint remapping instead of conflicting with an
   * implicit -h/--host.
   */
  if (opts->mode == REPLAY_MODE_REPLAY && opts->endpointMapCount == 0) {
    if (opts->targetHost == NULL) opts->targetHost = "localhost";
    if (opts->targetPort == 0) opts->targetPort = 6030;
  }

  if (opts->mode == REPLAY_MODE_REPLAY) {
    const char *envCred = getenv("TAOSREPLAY_USER_PASSWORD");
    static char envUser[128];
    const char *envPass = NULL;
    bool        envUsable = false;
    if (envCred != NULL) {
      const char *eq = strchr(envCred, '=');
      size_t      n = (eq != NULL) ? (size_t)(eq - envCred) : 0;
      if (eq != NULL && eq != envCred && eq[1] != '\0' && n < sizeof(envUser)) {
        memcpy(envUser, envCred, n);
        envUser[n] = '\0';
        envPass = eq + 1;
        envUsable = true;
      } else if (cliUserCount == 0 && cliPasswordCount == 0) {
        if (eq != NULL && eq != envCred && eq[1] != '\0') {
          (void)fprintf(stderr, "TAOSREPLAY_USER_PASSWORD user name is too long\n");
        } else {
          (void)fprintf(stderr,
                        "invalid TAOSREPLAY_USER_PASSWORD: expected <user=password>\n");
        }
        return REPLAY_EXIT_INPUT;
      }
    }

    if (cliUserCount > 0 || cliPasswordCount > 0) {
      if (cliUserCount == 0) {
        if (cliPasswordCount != 1) {
          (void)fprintf(stderr, "-p/--password requires a matching -u/--user\n");
          return REPLAY_EXIT_INPUT;
        }
        cliUsers[0] = "root";
        cliUserCount = 1;
      }
      if (cliPasswordCount != 0 && cliPasswordCount != cliUserCount) {
        (void)fprintf(stderr, "-u/--user and -p/--password must be given in matching pairs\n");
        return REPLAY_EXIT_INPUT;
      }
      for (int32_t i = 0; i < cliUserCount; ++i) {
        opts->users[i] = cliUsers[i];
        if (cliPasswordCount != 0) {
          opts->passwords[i] = cliPasswords[i];
        } else if (envUsable && strcmp(envUser, cliUsers[i]) == 0) {
          /* An explicit -u with no -p should still use the environment password when
           * it names that user, so scripts can keep secrets out of argv. */
          opts->passwords[i] = envPass;
        } else {
          opts->passwords[i] = "taosdata";
        }
      }
      opts->credCount = cliUserCount;
    } else if (envUsable) {
      opts->users[0] = envUser;
      opts->passwords[0] = envPass;
      opts->credCount = 1;
    }
    if (opts->credCount == 0) {
      /* Default credential: the tool runs against isolated test clusters, and requiring
       * the flags on every command made the common case needlessly verbose. */
      opts->users[0] = "root";
      opts->passwords[0] = "taosdata";
      opts->credCount = 1;
    }
    if (credentialsOnCommandLine) {
      /* A password supplied on the command line is visible in the process list and
       * shell history. Environment-provided credentials do not trigger this argv-
       * specific warning. */
      (void)fprintf(stderr,
                    "WARNING: command-line password options (-p/--password, --user-password)\n"
                    "         expose the password in the process list and shell history. Use an\n"
                    "         isolated test cluster; treat the credential as leaked.\n");
    }
  }

  return REPLAY_EXIT_OK;
}


/* Startup banner. A replay that runs for a long time should say up front what it
 * loaded and where it is about to write. It is also the only place the input
 * paths appear, which matters when an operator passes several directories or
 * re-runs a script days later. */
static void replayPrintStartup(const SReplayOpts *opts, const SReplaySession *session) {
  int32_t i;
  for (i = 0; i < opts->inputCount; ++i) {
    (void)printf("replay: input %d/%d: %s\n", i + 1, opts->inputCount, opts->inputs[i]);
  }

  int32_t calls = 0;
  for (i = 0; i < session->eventCount; ++i) {
    if (session->events[i].phase == WLR_PHASE_BEGIN) ++calls;
  }
  /* monoNs is nanoseconds; events with an unknown clock carry INT64_MAX and
   * sort to the end, so trim them the same way the inspect summary does. */
  int64_t spanNs = 0;
  int32_t first = 0;
  int32_t last = session->eventCount - 1;
  while (first <= last && session->events[first].monoNs == INT64_MAX) ++first;
  while (last >= first && session->events[last].monoNs == INT64_MAX) --last;
  if (first < last) spanNs = session->events[last].monoNs - session->events[first].monoNs;
  int64_t spanSec = spanNs / 1000000000;
  (void)printf("replay: loaded %d event(s) from %d segment(s): %d call(s), span %" PRId64
               "m%02" PRId64 "s\n",
               session->eventCount, session->bufferCount, calls, spanSec / 60, spanSec % 60);

  if (opts->targetHost != NULL) {
    (void)printf("replay: target %s:%u", opts->targetHost,
                 opts->targetPort != 0 ? opts->targetPort : 6030);
  } else if (opts->endpointMapCount > 0) {
    (void)printf("replay: target via %d endpoint map(s)", opts->endpointMapCount);
  } else {
    (void)printf("replay: target as recorded");
  }
  (void)printf(", %d credential(s), time scale %g, unfinished timeout %d s\n",
               opts->credCount, opts->timeScale > 0 ? opts->timeScale : 1.0,
               opts->unfinishedTimeoutSec);
  (void)fflush(stdout);
}

int main(int argc, char **argv) {
  SReplayOpts   opts;
  SReplaySession session;
  int32_t       code;

  /*
   * Initialise the OS-derived globals (cores, locale, charset, timezone) before any
   * taos API runs. The client normally does this from taosCreateLog, but only when its
   * own "log already created" latch is clear; in this process the latch is set before
   * the first connect, so the client skips it and its config pre-load then rejects
   * numOfCores=0 with "Out of range". osDefaultInit is the same entry point the
   * daemon uses, and it is safe to run once here.
   */
  (void)osDefaultInit();

  code = replayParseArgs(argc, argv, &opts);
  if (code != REPLAY_EXIT_OK) return code;
  if (opts.mode == REPLAY_MODE_NONE) return REPLAY_EXIT_OK; /* --help */

  taosResolveCRC();

  memset(&session, 0, sizeof(session));
  (void)printf("replay: loading %d input path(s)...\n", opts.inputCount);
  (void)fflush(stdout);
  int64_t loadStartNs = taosGetMonoTimestampNs();
  code = replayLoadInputs(&opts, &session);
  if (code != REPLAY_EXIT_OK) {
    replayFreeSession(&session);
    return code;
  }

  if (opts.mode == REPLAY_MODE_INSPECT) {
    bool complete = session.structurallyComplete && !session.sawFatal;
    replayPrintInspect(&opts, &session);
    replayFreeSession(&session);
    return complete ? REPLAY_EXIT_OK : REPLAY_EXIT_PARTIAL;
  }

  if (opts.mode == REPLAY_MODE_EXPORT) {
    bool complete = session.structurallyComplete && !session.sawFatal;
    code = replayPrintExport(&opts, &session);
    replayFreeSession(&session);
    if (code != REPLAY_EXIT_OK) return code;
    return complete ? REPLAY_EXIT_OK : REPLAY_EXIT_PARTIAL;
  }

  {
    int64_t loadMs = (taosGetMonoTimestampNs() - loadStartNs) / 1000000;
    (void)printf("replay: load finished in %" PRId64 ".%03" PRId64 " s\n", loadMs / 1000,
                 loadMs % 1000);
    replayPrintStartup(&opts, &session);
  }

  /*
   * Repetition runs inside this process so the session is parsed and sorted once.
   * Each round gets its own offset, and (when repeating) its own report directory so
   * a later round cannot overwrite the previous round's numbers.
   */
  {
    /*
     * --start-time reruns the recording on a shifted clock: the recorded wall clock
     * at the timeline origin maps onto --start-time, so every write keeps the offset
     * it had between its data timestamp and the wall clock when it was recorded
     * (data_ts - write_wall_ts). Late and out-of-order samples (a backfill, a delayed
     * upload) therefore stay exactly as far behind the replay clock as they were
     * recorded instead of pinning the earliest data timestamp to start-time and
     * pushing real-time samples into the future.
     *
     * The probe is one read-only pass over the write payloads: it detects a
     * recording with no rewritable timestamp, and supplies the rewritten write range
     * for the round banner. The load itself can take minutes, so "now" is resolved
     * here rather than at argument parsing.
     */
    int64_t dataMinUs = 0;
    int64_t dataMaxUs = 0;
    int64_t spanUs = 0;
    int64_t anchorUs = 0;
    int64_t cycleSpanUs = 0;
    if (opts.haveStartTime) {
      if (opts.startTimeIsNow) opts.startTimeUs = taosGetTimestampUs();
      int64_t probedMinUs = INT64_MAX;
      int64_t probedMaxUs = INT64_MIN;
      replayProbeWriteTimestamps(&session, &probedMinUs, &probedMaxUs);
      if (probedMinUs == INT64_MAX) {
        /* No write carries a rewritable timestamp, so there is nothing to anchor. The
         * round loop then falls back to the recorded times, which is honest: announcing
         * a start time the payloads do not honour would be worse than ignoring it. */
        (void)fprintf(stderr,
                      "replay: --start-time has no effect: the recording carries no rewritable write "
                      "timestamp\n");
        opts.haveStartTime = false;
      } else {
        dataMinUs = probedMinUs;
        dataMaxUs = probedMaxUs;
        spanUs = probedMaxUs - probedMinUs;
        if (session.haveWallOrigin) {
          anchorUs = session.wallOriginUs;
          cycleSpanUs = session.timelineSpanUs;
        } else {
          /* Old recordings without a wall clock keep the earliest-written-timestamp
           * anchor; otherwise there is nothing to map start-time onto. */
          (void)fprintf(stderr,
                        "replay: recording carries no wall clock; --start-time anchors on the "
                        "earliest written timestamp instead\n");
          anchorUs = dataMinUs;
          cycleSpanUs = spanUs;
        }
      }
      if (opts.haveStartTime && opts.startTimeIsNow && opts.alignTimestampsUs > 0 &&
          !opts.noFollowClock) {
        /* The write probe can take a long time on a large recording. Resolve now after
         * it so the aligned first round starts at the intended local-clock phase. */
        opts.startTimeUs = taosGetTimestampUs();
      }
    }

    /* 1 ms keeps the last write of one round strictly earlier than the first write of
     * the next, so a repetition never overwrites a single boundary row. */
    int64_t cycleUs = replayRoundCycleUs(cycleSpanUs);
    int64_t baseShiftUs = 0;
    int64_t replayStartUs = opts.startTimeUs;
    bool    waitForAlignedStart = false;
    if (opts.haveStartTime) {
      if (!replayCheckedSubI64(opts.startTimeUs, anchorUs, &baseShiftUs)) {
        (void)fprintf(stderr, "replay: replay time range overflows with --start-time\n");
        replayFreeSession(&session);
        return REPLAY_EXIT_INPUT;
      }
      if (opts.alignTimestampsUs > 0) {
        int64_t alignedStartUs = 0;
        int64_t alignedShiftUs = 0;
        int64_t alignedCycleUs = replayAlignCycleUs(cycleUs, opts.alignTimestampsUs);
        bool    wait = false;
        if (alignedCycleUs == INT64_MAX ||
            !replayPlanAlignedStart(opts.startTimeUs, anchorUs, opts.alignTimestampsUs,
                                    opts.startTimeIsNow, &alignedStartUs, &alignedShiftUs, &wait)) {
          (void)fprintf(stderr,
                        "replay: --align-timestamps range overflows the 64-bit timestamp range\n");
          replayFreeSession(&session);
          return REPLAY_EXIT_INPUT;
        }
        /* --align-timestamps only adjusts the constant replay shift and the round step.
         * Without the option the calculations below are exactly the original ones. */
        baseShiftUs = alignedShiftUs;
        replayStartUs = alignedStartUs;
        waitForAlignedStart = wait;
        cycleUs = alignedCycleUs;
      }
    }
    int32_t rounds = opts.repeat > 1 ? opts.repeat : 1;
    {
      int64_t lastRoundOffsetUs = 0;
      int64_t lastRoundShiftUs = baseShiftUs;
      int64_t lastRoundStartUs = replayStartUs;
      bool    rangeOk = true;
      if (opts.haveStartTime) {
        int64_t ignore = 0;
        if (rounds > 1) {
          rangeOk = replayCheckedMulI64((int64_t)(rounds - 1), cycleUs, &lastRoundOffsetUs) &&
                    replayCheckedAddI64(baseShiftUs, lastRoundOffsetUs, &lastRoundShiftUs) &&
                    replayCheckedAddI64(replayStartUs, lastRoundOffsetUs, &lastRoundStartUs);
        }
        if (rangeOk) {
          rangeOk = replayCheckedAddI64(dataMinUs, baseShiftUs, &ignore) &&
                    replayCheckedAddI64(dataMaxUs, lastRoundShiftUs, &ignore) &&
                    replayCheckedAddI64(dataMinUs, lastRoundShiftUs, &ignore) &&
                    replayCheckedAddI64(dataMaxUs, baseShiftUs, &ignore);
        }
        if (rangeOk && rounds > 1) {
          rangeOk = replayCheckedAddI64(lastRoundStartUs, cycleSpanUs, &ignore);
        }
      }
      if (!rangeOk) {
        (void)fprintf(stderr, "replay: replay time range overflows the 64-bit timestamp range\n");
        replayFreeSession(&session);
        return REPLAY_EXIT_INPUT;
      }
    }

    if (rounds > 1) {
      char first[40];
      char last[40];
      bool haveFirst = replayFormatLocalTime(replayStartUs, first, sizeof(first));
      bool haveLast = replayFormatLocalTime(replayStartUs + cycleSpanUs, last, sizeof(last));
      (void)printf("replay: %d rounds, replay clock %s%s%s%s, round step %" PRId64 "s\n", rounds,
                   haveFirst ? first : "?", haveLast ? " .. " : "", haveLast ? last : "",
                   cycleSpanUs > 0 ? " (recorded duration)" : " (no span)", cycleUs / 1000000);
    }

    if (opts.dropUnchanged) {
      opts.dedup = replayDedupCreate(opts.dropTolerance);
      if (opts.dedup == NULL) {
        replayFreeSession(&session);
        return REPLAY_EXIT_INTERNAL;
      }
      (void)printf("replay: dropping unchanged INSERT rows (float tolerance %g)\n", opts.dropTolerance);
    }

    /* Worst round outcome; returned once every round has had its turn. */
    code = REPLAY_EXIT_OK;

    for (int32_t round = 0; round < rounds; ++round) {
      /*
       * Keep repeated rounds from drifting ahead of the local clock.
       *
       * Every round advances the replay clock by the recorded timeline duration,
       * which is shorter than the wall time a round takes once --time-scale > 1.
       * Left unchecked, a run that repeats for a few days ends up ahead of real
       * time. Waiting until the clock reaches each round's planned start stops
       * that drift from accumulating; the in-round timeline still follows
       * --time-scale, so a compressed round can run ahead by up to its recorded
       * span. When the start anchor is "now" the anchor is ours to interpret,
       * so waiting is allowed. An explicit --start-time is left alone: the
       * operator asked for that instant, and waiting would turn
       * `--start-time 2030-01-01` into a hang.
       */
      if ((round > 0 || waitForAlignedStart) && opts.startTimeIsNow && !opts.noFollowClock) {
        int64_t waitUs =
            replayWallClockWaitUs(replayStartUs, cycleUs, round, taosGetTimestampUs());
        if (waitUs > 0) {
          if (waitUs >= 1000000) {
            (void)printf("replay: round %d/%d would start %" PRId64
                         " s ahead of the local clock; waiting (Ctrl+C stops the run)\n",
                         round + 1, rounds, waitUs / 1000000);
            (void)fflush(stdout);
          }
          /*
           * Sleep one second at a time rather than in one long taosUsleep: the
           * process stays responsive to Ctrl+C, and a long alignment wait keeps
           * telling the operator it is still alive.
           */
          int64_t remainingUs = waitUs;
          int64_t nextReportUs = 30 * INT64_C(1000000);
          while (remainingUs > 0) {
            int64_t sliceUs = remainingUs > INT64_C(1000000) ? INT64_C(1000000) : remainingUs;
            taosUsleep((int32_t)sliceUs);
            remainingUs -= sliceUs;
            if (waitUs >= INT64_C(2000000) && remainingUs > 0 &&
                waitUs - remainingUs >= nextReportUs) {
              (void)printf("replay: waiting for the local clock: %" PRId64 " s remaining\n",
                           (remainingUs + 999999) / 1000000);
              (void)fflush(stdout);
              nextReportUs += 30 * INT64_C(1000000);
            }
          }
        }
      }
      SReplayOpts roundOpts = opts;
      int64_t roundShiftUs = opts.haveStartTime ? baseShiftUs + (int64_t)round * cycleUs : 0;
      roundOpts.timeShiftUs = roundShiftUs;

      char *roundDir = NULL;
      {
        char    first[40];
        char    last[40];
        int64_t roundFirst = opts.haveStartTime ? replayStartUs + (int64_t)round * cycleUs : 0;
        bool    haveFirst = opts.haveStartTime && replayFormatLocalTime(roundFirst, first, sizeof(first));
        bool    haveLast =
            opts.haveStartTime && replayFormatLocalTime(roundFirst + cycleSpanUs, last, sizeof(last));
        if (haveFirst) {
          char wf[40];
          char wl[40];
          bool haveWf = replayFormatLocalTime(dataMinUs + roundShiftUs, wf, sizeof(wf));
          bool haveWl = replayFormatLocalTime(dataMaxUs + roundShiftUs, wl, sizeof(wl));
          (void)printf("replay: round %d/%d starting: replay clock %s%s%s, writes %s%s%s\n", round + 1,
                       rounds, first, haveLast ? " .. " : "", haveLast ? last : "", haveWf ? wf : "?",
                       haveWl ? " .. " : "", haveWl ? wl : "");
        } else {
          (void)printf("replay: round %d/%d starting: recorded timestamps\n", round + 1, rounds);
        }
        (void)fflush(stdout);
      }
      if (rounds > 1) {
        /* reportDir is initialized to "." during parsing; keep the round directory
         * under it as <report-dir>/round-<r>/. */
        const char *base = opts.reportDir;
        size_t      need = strlen(base) + 32;
        roundDir = (char *)taosMemoryMalloc(need);
        if (roundDir == NULL) {
          code = REPLAY_EXIT_INTERNAL;
          break;
        }
        (void)snprintf(roundDir, need, "%s/round-%d", base, round + 1);
        roundOpts.reportDir = roundDir;
        /*
         * Replay requires an existing --report-dir, so a repeated run has to create the
         * per-round directory itself; otherwise every round reports "cannot write
         * report" and the numbers are lost. An existing directory is fine.
         */
        (void)taosMulMkDir(roundDir);
      }
      int64_t roundStartNs = taosGetMonoTimestampNs();
      int32_t roundCode = replayExecute(&roundOpts, &session);
      int64_t roundMs = (taosGetMonoTimestampNs() - roundStartNs) / 1000000;
      taosMemoryFree(roundDir);
      (void)printf("replay: round %d/%d finished in %" PRId64 ".%01" PRId64
                   " s (exit code %d)\n",
                   round + 1, rounds, roundMs / 1000, (roundMs % 1000) / 100, roundCode);
      (void)fflush(stdout);
      if (roundCode == REPLAY_EXIT_OK) continue;
      /*
       * A round that finished with API errors or skipped calls (PARTIAL) is still a
       * completed round: a workload that touches one missing table would otherwise end
       * --repeat after its first round, which defeats the whole point of repeating.
       * Only failures that leave the process unable to continue stop the loop.
       */
      if (roundCode == REPLAY_EXIT_PARTIAL) {
        if (code == REPLAY_EXIT_OK) code = roundCode;
        continue;
      }
      code = roundCode;
      break;
    }
    replayDedupDestroy(opts.dedup);
    opts.dedup = NULL;
  }
  replayFreeSession(&session);
  return code;
}