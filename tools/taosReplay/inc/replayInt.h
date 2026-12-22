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

#ifndef TDENGINE_REPLAY_INT_H_
#define TDENGINE_REPLAY_INT_H_

#include <stdbool.h>
#include <stdint.h>

#define REPLAY_BEGIN_HASH_MULTIPLIER UINT64_C(1099511628211)

#include "os.h"
#include "wlrFormat.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Rounds a bare --start-time implies; see replayResolveRepeat. */
#define REPLAY_REPEAT_DEFAULT 24
/* Gap between the last write of one round and the first write of the next. */
#define REPLAY_ROUND_GAP_US INT64_C(1000)

#define REPLAY_MAX_INPUTS 32

/* Total segment files a run can load, shared across ALL --input paths (not per input).
 * The 8-segment-per-input factor is sizing headroom. Exceeding this hard global limit
 * aborts the complete load with REPLAY_EXIT_INPUT. */
#define REPLAY_MAX_SEGMENTS (REPLAY_MAX_INPUTS * 8)
#define REPLAY_MAX_MAPS   32
#define REPLAY_MAX_CREDS  32
/* Databases a run can skip (--skip-db). The list is tiny by construction: it
 * names system/monitoring databases, not user databases. */
#define REPLAY_MAX_SKIP_DBS 8
/* Default cap on loaded events. Reaching it no longer aborts the run: loading
 * stops, a WARNING is printed, and the accepted prefix is replayed, so an
 * oversized recording degrades into a shorter replay instead of a hard failure.
 *
 * This is still a MEMORY BUDGET, not a coverage guarantee. The array costs
 * sizeof(SReplayEvent) per event, so 20M events is ~7 GB of resident memory
 * (plus the segment buffers).
 *
 * Do not derive it from WLR_SEGMENT_ROTATE_SIZE: the recorder rotates on bytes, so a
 * segment of small frames holds far more events than the measured ~250 bytes/event
 * average -- a 1 GiB segment of minimum-size frames is ~32M events, and a session that
 * rotates into several segments accumulates in a single session, so the cap can be
 * reached long before the recording is large. Bounding the recorder by event count
 * as well is the real fix. */
#define REPLAY_MAX_EVENTS 20000000

/* Upper bound accepted by --max-events.
 *
 * Raising the cap trades resident memory for coverage, and the event array is
 * not the only cost: every segment file is held in memory whole as well. Beyond
 * this ceiling the run needs tens of GB just for the array, so a clean
 * REPLAY_CAP_NOMEM diagnosis would degrade into an OOM kill. */
#define REPLAY_MAX_EVENTS_CEILING 50000000


/* The raw schemaless family carries newline-separated text directly; the line family
 * wraps the same lines in a length-prefixed payload. One predicate so the replay path and
 * the --start-time probe can never disagree about which shape they hold. */
static inline bool replaySmlEventIsRaw(uint16_t apiType) {
  return apiType == WLR_API_SML_INSERT_RAW || apiType == WLR_API_SML_INSERT_RAW_WITH_REQID ||
         apiType == WLR_API_SML_INSERT_RAW_TTL || apiType == WLR_API_SML_INSERT_RAW_TTL_WITH_REQID ||
         apiType == WLR_API_SML_INSERT_RAW_TTL_WITH_REQID_TBNAME_KEY;
}

static inline bool replayPhaseTerminatesCall(uint16_t apiType, bool stmt2Async, uint16_t phase) {
  if (phase == WLR_PHASE_DONE) return true;
  if (phase != WLR_PHASE_RETURN) return false;
  return !(apiType == WLR_API_STMT2_EXEC && stmt2Async) &&
         apiType != WLR_API_QUERY_A && apiType != WLR_API_QUERY_A_WITH_REQID &&
         apiType != WLR_API_FETCH_ROWS_A && apiType != WLR_API_FETCH_RAW_BLOCK_A &&
         apiType != WLR_API_STMT2_BIND_PARAM_A && apiType != WLR_API_STMT2_BIND_PARAM_COLUMN_A;
}

/* Exit codes are interface, not implementation detail (FS 4.12). Code 1 is
 * deliberately reserved for uncategorized launcher/runtime failures; the tool
 * itself returns one of the classified values below. */
#define REPLAY_EXIT_OK       0
#define REPLAY_EXIT_INPUT    2
#define REPLAY_EXIT_CONN     3
#define REPLAY_EXIT_PARTIAL  4
#define REPLAY_EXIT_INTERNAL 5

typedef struct SReplayDedup SReplayDedup;

typedef enum {
  REPLAY_MODE_NONE = 0,
  REPLAY_MODE_INSPECT,
  REPLAY_MODE_REPLAY,
  REPLAY_MODE_EXPORT,
} EReplayMode;

/* All pointer fields borrow argv storage and must not be freed. The parser maintains
 * 0 <= inputCount <= REPLAY_MAX_INPUTS, 0 <= endpointMapCount <= REPLAY_MAX_MAPS,
 * and 0 <= credCount <= REPLAY_MAX_CREDS. */
typedef struct {
  EReplayMode mode;
  const char *inputs[REPLAY_MAX_INPUTS];
  int32_t     inputCount;
  /* Redirect target; defaults to localhost:6030 when no endpoint maps are given. */
  const char *targetHost;
  uint16_t    targetPort;
  const char *endpointMaps[REPLAY_MAX_MAPS];
  int32_t     endpointMapCount;
  /* Credentials from -u/--user and -p/--password (defaults root/taosdata), or from
   * TAOSREPLAY_USER_PASSWORD=user=password when neither option is given. When -u is
   * given without -p, a matching environment entry supplies the password before the
   * default taosdata fallback. */
  const char *users[REPLAY_MAX_CREDS];
  const char *passwords[REPLAY_MAX_CREDS];
  int32_t     credCount;
  /* Report directory; defaults to the current directory (.). */
  const char *reportDir;
  /* export mode: "jsonl" (default) or "csv"; NULL output means stdout. */
  const char *exportFormat;
  const char *exportOutput;
  /* replay pacing multiplier: >1 compresses waits, <1 stretches them. */
  double      timeScale;
  bool        allowIncomplete;
  /* Replay calls whose recorded async completion overlapped a later call on the same
   * thread, in recorded begin order. The overlap itself is not reproduced: the async
   * APIs are reissued synchronously, so each call completes before the next begins.
   * This is the default; --allow-sync-overlap clears it and restores the strict
   * behaviour that refuses such a session. */
  bool        allowAsyncOverlap;
  bool        verbose;
  int32_t     unfinishedTimeoutSec;
  /* Input event cap; 0 means REPLAY_MAX_EVENTS. --max-events raises it for a
   * recording that legitimately carries more events than the default budget. */
  int32_t     maxEvents;
  /*
   * Replay start time and repetition (DS 6.23).
   *
   * A recorded write carries the instant it happened, so replaying the same session
   * twice writes the same primary keys and the second pass overwrites the first.
   * --start-time replays the recording on a shifted clock: the recorded wall clock
   * at the timeline origin (wallOriginUs) maps to startTimeUs, so every write keeps
   * the offset it had between its data timestamp and the wall clock when it was
   * recorded (data_ts - write_wall_ts). Real-time samples therefore land near the
   * replay clock while backfilled or out-of-order samples stay exactly as far behind
   * the write instant as they were recorded.
   *
   * Round r (zero based) writes at
   *   startTimeUs + (recorded_ts - wallOriginUs) + r * (timelineSpanUs + 1ms)
   * where timelineSpanUs is the recorded timeline duration (the span pacing uses), so
   * each round replays the recording back-to-back on the wall clock. When the
   * recording carries no usable wall clock, --start-time falls back to anchoring the
   * earliest written timestamp on startTimeUs and stepping by the written span.
   *
   * The timeline step keeps real-time data from colliding across rounds. Backfilled
   * data whose timestamp span exceeds the recorded timeline can still land on a
   * primary key written by an earlier round; use fewer rounds or a recording without
   * such backfill when overwrite-free replays are required.
   */
  bool    haveStartTime;
  /* "now" is kept symbolic until the input is loaded, so the replay starts at the
   * instant the round actually begins rather than at argument parsing. */
  bool    startTimeIsNow;
  /* Resolved start instant, microseconds since the epoch; meaningful only with
   * haveStartTime. */
  int64_t startTimeUs;
  /* --align-timestamps interval in microseconds; 0 disables alignment. When set,
   * the global replay shift and the per-round step are rounded to multiples of this
   * interval, preserving the recorded timestamps' alignment (for example, a
   * minute-aligned recording stays on :00.000 seconds). */
  int64_t alignTimestampsUs;
  /* Rounds (>= 1): 24 by default with --start-time, otherwise 1. */
  int32_t repeat;
  /* Offset of the round currently executing; set by replayMain. 0 = as recorded. */
  int64_t timeShiftUs;
  /*
   * Report by exception (--drop-unchanged): a row of `INSERT ... VALUES` whose fields
   * other than the timestamp match the last row written to the same table is dropped.
   * dropTolerance is the absolute deadband for float literals. The filter state lives
   * in main and spans all rounds, so a repetition continues the same exception stream.
   */
  bool          dropUnchanged;
  double        dropTolerance;
  SReplayDedup *dedup;
  /*
   * Databases whose calls are dropped at load time (--skip-db, repeatable).
   * The skipped list always contains the default {"log"} and each --skip-db value
   * is added to it: recording a workload also records the monitoring clients
   * writing into the log database, and replaying those only muddies the target's
   * own log data. A single "none" entry disables skipping entirely, so nothing is
   * filtered.
   */
  const char *skipDbs[REPLAY_MAX_SKIP_DBS];
  int32_t     skipDbCount;
  /*
   * --no-follow-clock. With --start-time now the round loop waits for the local
   * clock before a round whose planned start is still in the future, so the replay
   * timeline does not drift further ahead from one round to the next. Set this to
   * keep rounds back-to-back (the old behaviour, useful when loading data as fast
   * as possible).
   */
  bool noFollowClock;
} SReplayOpts;

/*
 * One recorded event, flattened for replay.
 *
 * SReplaySession owns the event array. Every pointer field below is a read-only
 * borrow into one of that session's segment buffers; callers must not free or write
 * through it, and no event or borrowed pointer may be used after replayFreeSession.
 * replayFreeSession releases the event array and segment buffers together.
 *
 * All fields ending in Len are byte counts copied from the wire and exclude any
 * trailing NUL. Text therefore must be copied before passing it to a C-string API.
 */
typedef struct {
  /* Original accepted-event order before the cross-session time merge. It is the
   * final deterministic sort key when malformed input repeats every wire key. */
  int32_t loadOrdinal;
  /* Zero-based recording-session index assigned from the segment header identity.
   * Multiple explicit --input segments from one recording share this namespace. */
  int32_t  sessionIdx;
  /* Thread the call was made on during recording. One Worker Lane per distinct
   * value is what reproduces the original concurrency (DS 6.19). */
  uint64_t originTid;
  uint64_t eventSeq;
  uint64_t callId;
  uint64_t parentCallId;
  uint64_t connId;
  uint64_t stmtId;
  uint64_t resultId;
  uint16_t apiType;
  uint16_t phase;
  bool     stmt2Async;
  bool     stmtInitOptionsSet;
  uint8_t  stmtInitOptions;
  bool     haveMonoNs;
  /* Raw monotonic time while loading, then nanoseconds since the recording group's
   * single shared origin after all compatible sessions have been validated. */
  int64_t  monoNs;
  int64_t  wallNs;
  int64_t  reqid; /* query/STMT/SML variants that accept a request ID */
  int32_t  retCode;
  int64_t  affectedRows;
  int64_t  fetchRows;
  /* How many original fetch calls one recorded fetch event pair stands for. The
   * recorder folds all fetch calls on a result into one BEGIN/RETURN pair; a
   * missing tag means one call, which is what a 1.1 recording always carries. */
  int64_t  fetchCalls;
  bool     affectedRowsSet;
  bool     fetchRowsSet;
  bool     fetchCallsSet;
  const char *sql;
  uint32_t    sqlLen;
  const char *tbname; /* STMT set-table-name calls */
  uint32_t    tbnameLen;
  const uint8_t *bindBytes; /* STMT/STMT2 bind calls */
  uint32_t       bindLen;
  int32_t        bindColIdx;
  bool           bindColIdxSet;
  int32_t        bindTableCount;
  bool           bindTableCountSet;
  const uint8_t *tbnameList;    /* STMT2 BINDV table names (count+lengths+bytes) */
  uint32_t       tbnameListLen;
  const uint8_t *stmt2Tags;
  uint32_t       stmt2TagsLen;
  const char    *endpoint;
  uint32_t       endpointLen;
  uint16_t       port;
  const char    *user;
  uint32_t       userLen;
  const char    *db;
  uint32_t       dbLen;
  const uint8_t *connOptList;
  uint32_t       connOptListLen;
  bool           connOptListOmitted;
  int32_t        connOptType;
  bool           connOptTypeSet;
  const char    *connOptName;
  uint32_t       connOptNameLen;
  const char    *connOptValue;
  uint32_t       connOptValueLen;
  bool           connOptValueSet;
  const uint8_t *smlPayload; /* SML calls only */
  uint32_t       smlPayloadLen;
  int32_t        smlProtocol;
  int32_t        smlPrecision;
  /* TTL and tbname key are only meaningful for the ttl/tbname-key SML variants.
   * TTL 0 is the API's canonical "unset/no TTL" value, so an omitted tag and an
   * explicitly recorded zero are intentionally equivalent. A NULL key is unset. */
  int32_t        smlTtl;
  const char    *smlTbnameKey;
  uint32_t       smlTbnameKeyLen;
  bool           smlTbnameKeySet;
} SReplayEvent;

/* The cap is a memory budget: keep the arithmetic honest if SReplayEvent ever grows.
 * Deriving it from sizeof instead of a per-event byte count keeps the two numbers from
 * drifting apart silently, and keeps a field addition from breaking the build. */
typedef char replay_max_events_memory_check[
    (REPLAY_MAX_EVENTS * sizeof(SReplayEvent) <= (8ull << 30)) ? 1 : -1];

typedef struct {
  uint8_t *buf; /* whole segment contents; events alias into this */
  int64_t  len;
} SReplayBuffer;

/* Approximately 5.3 KiB with the current constants, with a compile-time 16 KiB
 * stack-safety ceiling enforced below. The main thread may place it on a normal
 * process stack; callers running with a deliberately restricted thread stack should
 * allocate it on the heap instead. replayLoadInputs requires a zero-initialized session.
 * replayFreeSession releases its owned storage and restores that state before the
 * object may be loaded again. */
typedef struct {
  SReplayBuffer buffers[REPLAY_MAX_SEGMENTS];
  int32_t       bufferCount;

  SReplayEvent *events;
  int32_t       eventCount;
  int32_t       eventCap;
  /* Event cap for this run: --max-events, or REPLAY_MAX_EVENTS by default. */
  int32_t       eventMax;

  /* Completeness, as observed while loading (DS 6.15.1). */
  bool structurallyComplete;
  /* Calls removed at load time because they target a skipped database
   * (--skip-db). They never reach the round loop, so they are counted here
   * rather than in the per-round report. */
  int32_t skippedDbCalls;
  int32_t skippedDbEvents;
  /* The event cap was reached, so the loaded events are only a prefix of the
   * input. This is NOT a defect: the prefix is replayed on purpose. */
  bool truncatedByCap;
  bool sawSessionStop;
  bool sawFatal;
  bool tornTail;
  int32_t unfinishedCalls;
  bool unfinishedCountKnown;
  int32_t sessionCount;
  /* Indexed by recording-session identity rather than --input ordinal. */
  uint64_t lastEventSeqBySession[REPLAY_MAX_INPUTS];
  bool haveEventSeqBySession[REPLAY_MAX_INPUTS];
  bool truncatedBySession[REPLAY_MAX_INPUTS];
  uint8_t sessionIdBySession[REPLAY_MAX_INPUTS][WLR_SESSION_ID_LEN];
  char clockDomainIdBySession[REPLAY_MAX_INPUTS][WLR_CLOCK_DOMAIN_ID_LEN];
  uint64_t pidBySession[REPLAY_MAX_INPUTS];
  int64_t processStartWallNsBySession[REPLAY_MAX_INPUTS];
  int64_t processStartMonoNsBySession[REPLAY_MAX_INPUTS];
  uint32_t lastSegmentIndexBySession[REPLAY_MAX_INPUTS];
  bool     haveSegmentIndexBySession[REPLAY_MAX_INPUTS];
  /* Recorded wall clock at the normalized timeline origin, microseconds since the
   * epoch, and whether any event (or the segment header fallback) carried a usable
   * wall clock. */
  int64_t wallOriginUs;
  bool    haveWallOrigin;
  /* Recorded timeline duration in microseconds (max normalized monoNs / 1000): the
   * round step that replays the recording back-to-back on the wall clock. */
  int64_t timelineSpanUs;
} SReplaySession;
#ifdef __cplusplus
static_assert(sizeof(SReplaySession) <= 16 * 1024, "SReplaySession exceeds stack-safety budget");
#else
_Static_assert(sizeof(SReplaySession) <= 16 * 1024, "SReplaySession exceeds stack-safety budget");
#endif

/* Effective event cap of a run. One definition so the loading loop and its
 * diagnostics can never disagree about which limit was hit. */
static inline int32_t replayEventLimit(const SReplaySession *session) {
  return session->eventMax > 0 ? session->eventMax : REPLAY_MAX_EVENTS;
}

/* replayInput.c */
/* Returns one of the REPLAY_EXIT_* codes defined above. */
int32_t replayLoadInputs(const SReplayOpts *opts, SReplaySession *session);
void    replayFreeSession(SReplaySession *session);
/*
 * Does `sql` name `db` as a qualifier ("db.tbl", "`db`.`tbl`") or in a leading
 * USE statement? Single-quoted literals are skipped, so a value such as
 * 'log.1' is not mistaken for a database reference. Exposed for the unit tests.
 */
bool replaySqlReferencesDb(const char *sql, uint32_t len, const char *db);
/*
 * Drop load-time calls that target a skipped database (--skip-db) and compact the
 * event array in place, following each connection's default database through
 * connect / select_db / USE and dropping the fetch/free/STMT calls that belong to a
 * dropped call. Returns 0, or -1 when bookkeeping memory cannot be allocated.
 * Exposed for the unit tests.
 */
int32_t replayDropSkippedDbCalls(SReplaySession *session, const SReplayOpts *opts);
void    replayPrintInspect(const SReplayOpts *opts, const SReplaySession *session);
/* Writes one JSONL/CSV record per event. Returns one of the REPLAY_EXIT_* codes. */
int32_t replayPrintExport(const SReplayOpts *opts, const SReplaySession *session);

/* replayExec.c */
int32_t replayExecute(const SReplayOpts *opts, SReplaySession *session);
/*
 * Measure the write timestamps this session would produce, in microseconds since the
 * epoch, and lower/raise *minUs/*maxUs accordingly (callers seed them with INT64_MAX
 * and INT64_MIN). Callers pass the true data range rather than the event wall-clock
 * range because --start-time anchors on the former: a client that backfills history
 * writes timestamps far away from the instant it called, and only those matter.
 */
void replayProbeWriteTimestamps(const SReplaySession *session, int64_t *minUs, int64_t *maxUs);

/* replayShift.c */
/*
 * Rewrite the timestamps of one replayed write so a repetition lands on new primary
 * keys instead of overwriting the previous round.
 *
 * Both helpers return a freshly allocated NUL-terminated buffer (outLen receives the
 * byte length excluding the NUL), or NULL when the payload needs no rewrite -- a
 * non-write statement, a payload with no shiftable timestamp, or shiftUs == 0. The
 * caller then keeps using the original buffer. Returning NULL for "unchanged" keeps
 * the common path free of extra copies.
 */
char *replayShiftSqlTimestamps(const char *sql, int32_t len, int64_t shiftUs, int32_t *outLen);
char *replayShiftSmlTimestamps(const char *payload, int32_t len, int32_t precision, int64_t shiftUs,
                               int32_t *outLen);
/* Single line of the SML char*[] form; same contract as above. */
char *replayShiftSmlLine(const char *line, int32_t len, int32_t precision, int64_t shiftUs,
                         int32_t *outLen);

/*
 * --start-time value: an ISO 8601 date-time ('YYYY-MM-DD[ T]HH:MM:SS[.frac][Z|+hh:mm]',
 * a bare date, timezone suffix optional and absent meaning local time), an epoch integer
 * of 10/13/16/19 digits (s/ms/us/ns), or the word "now" in any case, which is reported
 * through *isNow instead of being resolved here.
 */
bool replayParseStartTime(const char *text, int64_t *outUs, bool *isNow);
/* Format an instant as 'YYYY-MM-DD HH:MM:SS.mmm' in local time (banner output). */
bool replayFormatLocalTime(int64_t us, char *out, size_t outCap);

/*
 * Resolve --repeat against --start-time. Zero means "not given" and resolves to 24 when
 * an origin exists and to 1 otherwise; more than one round without an origin is
 * rejected, because every round would rewrite the recorded timestamps.
 */
bool replayResolveRepeat(bool haveStartTime, int32_t requested, int32_t *out);

/*
 * Round stepping. anchorUs is the recorded instant that maps onto startTimeUs
 * (wallOriginUs when the recording carries a wall clock, otherwise the earliest
 * written timestamp as a fallback) and spanUs is the recorded timeline length.
 * cycle = span + 1 ms, so the next round starts strictly after the previous round
 * ends; a zero span still advances by 1 ms. shift(r) = startTimeUs - anchorUs +
 * r * cycle, the single constant offset the rewrite helpers apply.
 */
int64_t replayRoundCycleUs(int64_t spanUs);
int64_t replayRoundShiftUs(int64_t startTimeUs, int64_t anchorUs, int64_t spanUs, int32_t round);
/*
 * Parse --align-timestamps: a positive integer with an optional unit suffix
 * (us, ms, s, m, h; no suffix means seconds). Returns microseconds in *outUs.
 */
bool    replayParseAlignInterval(const char *text, int64_t *outUs);
/* Round shiftUs to the nearest/next multiple of intervalUs and cycleUs up to the
 * next multiple of intervalUs. All return the input unchanged when intervalUs <= 0. */
int64_t replayAlignShiftUs(int64_t shiftUs, int64_t intervalUs);
int64_t replayAlignShiftUpUs(int64_t shiftUs, int64_t intervalUs);
int64_t replayAlignCycleUs(int64_t cycleUs, int64_t intervalUs);
/* Checked arithmetic used before waiting or writing a shifted replay range. */
bool    replayCheckedAddI64(int64_t a, int64_t b, int64_t *out);
bool    replayCheckedSubI64(int64_t a, int64_t b, int64_t *out);
bool    replayCheckedMulI64(int64_t a, int64_t b, int64_t *out);
/* Compute the aligned start/shift for --align-timestamps, rejecting overflow. */
bool replayPlanAlignedStart(int64_t rawStartUs, int64_t anchorUs, int64_t intervalUs, bool isNow,
                            int64_t *alignedStartUs, int64_t *alignedShiftUs,
                            bool *waitForAlignedStart);
/* Microseconds the round loop still has to wait before round `round` may start,
 * so that the round does not begin ahead of the local clock and the offset does
 * not accumulate across rounds. 0 means "start now". Only used when the anchor
 * came from --start-time now. */
int64_t replayWallClockWaitUs(int64_t startTimeUs, int64_t cycleUs, int32_t round, int64_t nowUs);

/* Probe only: lowest/highest rewritten timestamp of one write, in microseconds since
 * the epoch, following exactly the same rules as the rewrite helpers above. */
void replayProbeSqlTimestamps(const char *sql, int32_t len, int64_t *minUs, int64_t *maxUs);
void replayProbeSmlTimestamps(const char *payload, int32_t len, int32_t precision, int64_t *minUs,
                              int64_t *maxUs);
void replayProbeSmlLine(const char *line, int32_t len, int32_t precision, int64_t *minUs, int64_t *maxUs);

/*
 * Shift the TIMESTAMP columns of one recorded STMT/STMT2 bind payload and return a
 * freshly encoded blob (outLen receives its length), or NULL when the payload has no
 * shiftable timestamp column and the caller should bind the recorded bytes unchanged.
 *
 * The recording stores bound values as raw integers in the database precision, which is
 * not part of the bind call, so the unit is inferred from the magnitude of the column's
 * first non-null value (10/13/16/19 digits = s/ms/us/ns). A column whose values fit none
 * of those is left alone rather than shifted by a guessed factor. Only column values are
 * touched: tag payloads and table-name lists are not time series data.
 */
uint8_t *replayShiftBindTimestamps(const uint8_t *blob, uint32_t blobLen, int64_t shiftUs,
                                   uint32_t *outLen);

/* replayDedup.c */
typedef struct {
  int64_t rowsKept;
  int64_t rowsDropped;
  int64_t stmtsRewritten; /* some rows dropped, the rest sent */
  int64_t stmtsDropped;   /* every row dropped, nothing sent */
  int64_t tables;
} SReplayDedupStats;

SReplayDedup *replayDedupCreate(double tolerance);
void          replayDedupDestroy(SReplayDedup *d);
/*
 * Filter one statement. Returns a freshly allocated NUL-terminated rewrite holding only
 * the changed rows (outLen receives its length), or NULL when the statement is sent as
 * is: not a plain INSERT ... VALUES, nothing unchanged, or every row unchanged. The last
 * case sets *allDropped and the caller must not send anything. Thread safe.
 */
char *replayDedupSql(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *sql, int32_t len,
                     int32_t *outLen, bool *allDropped);
/*
 * Current database of a recorded connection, used to resolve bare table names. Set at
 * connect (empty when there is none), on a successful taos_select_db, and on a
 * successful USE statement through replayDedupNoteUse.
 */
void  replayDedupSetDb(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *db, int32_t dbLen);
void  replayDedupNoteUse(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *sql, int32_t len);
/* A statement dropped whole still has recorded fetch/free calls on its result. */
void  replayDedupNoteDroppedResult(SReplayDedup *d, int32_t sessionIdx, uint64_t resultId);
bool  replayDedupResultDropped(SReplayDedup *d, int32_t sessionIdx, uint64_t resultId, bool consume);
void  replayDedupGetStats(SReplayDedup *d, SReplayDedupStats *out);
/* Field comparison used by the filter, exposed for tests. */
bool  replayDedupFieldEqual(const char *a, int32_t aLen, const char *b, int32_t bLen, double tolerance);

#ifdef __cplusplus
}
#endif

#endif /* TDENGINE_REPLAY_INT_H_ */
