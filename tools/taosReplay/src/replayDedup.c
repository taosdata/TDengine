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
 * Report-by-exception filter for replayed writes (--drop-unchanged).
 *
 * A collector that polls on a fixed period writes every point every cycle, even when
 * nothing moved. A historian that reports by exception writes a point only when its
 * value differs from the last one it reported. This filter turns the former into the
 * latter: each row of an `INSERT ... VALUES` statement is compared with the last row
 * actually written to the same table, and dropped when every non-timestamp field is
 * unchanged.
 *
 * Comparison is against the last *kept* row, not the last seen one. With a tolerance
 * that is the deadband semantics: a slow drift still gets reported once it has moved
 * further than the tolerance from the reported value, instead of creeping forever in
 * sub-tolerance steps.
 *
 * Field rules:
 *   - the first field of a row is the primary timestamp and is never compared;
 *   - unquoted numbers compare by value; when either side is written as a float
 *     ('.', 'e' or 'E'), |a - b| <= tolerance counts as unchanged;
 *   - other unquoted tokens (NULL, true, false) compare case-insensitively;
 *   - quoted strings compare byte for byte.
 * A table whose clause header (column list, USING ... TAGS) differs from the last kept
 * row is treated as changed, so a different column set is never compared positionally.
 *
 * State is keyed by database and table, not by the table text alone: the same bare name
 * in two databases is two tables, and comparing one against the other would drop a real
 * change. A bare name takes the database the connection selected at connect, through
 * taos_select_db or through a successful USE. Unquoted identifiers are folded to lower
 * case and backticks are removed, so `t1`, T1 and t1 share one state.
 *
 * Anything that is not a plain `INSERT INTO t ... VALUES (...)` list -- INSERT ...
 * SELECT, FILE, or text the scanner does not fully understand -- is passed through
 * untouched and leaves the state alone.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "replayInt.h"

#define DEDUP_INITIAL_BUCKETS 4096
#define DEDUP_NUM_LITERAL_MAX 64
#define DEDUP_NAME_MAX        1024
#define DEDUP_NAME_SEP        '\x1f'

/* ------------------------------------------------------------- string map */

typedef struct SDedupEntry {
  struct SDedupEntry *next;
  uint64_t            hash;
  char               *key;
  int32_t             keyLen;
  /* Table entries: last kept clause header and row fields (fields 1..n, ts excluded),
   * stored back to back with their lengths. Result entries leave these empty. */
  char               *header;
  int32_t             headerLen;
  char               *fields;
  int32_t            *fieldLens;
  int32_t             fieldCount;
} SDedupEntry;

typedef struct {
  SDedupEntry **buckets;
  uint32_t      bucketCount;
  uint32_t      count;
} SDedupMap;

static uint64_t dedupHash(const char *p, int32_t n) {
  uint64_t h = UINT64_C(14695981039346656037);
  for (int32_t i = 0; i < n; ++i) {
    h ^= (uint8_t)p[i];
    h *= REPLAY_BEGIN_HASH_MULTIPLIER;
  }
  return h;
}

static bool dedupMapInit(SDedupMap *m) {
  m->buckets = (SDedupEntry **)taosMemoryCalloc(DEDUP_INITIAL_BUCKETS, sizeof(*m->buckets));
  m->bucketCount = (m->buckets != NULL) ? DEDUP_INITIAL_BUCKETS : 0;
  m->count = 0;
  return m->buckets != NULL;
}

static void dedupEntryFree(SDedupEntry *e) {
  taosMemoryFree(e->key);
  taosMemoryFree(e->header);
  taosMemoryFree(e->fields);
  taosMemoryFree(e->fieldLens);
  taosMemoryFree(e);
}

static void dedupMapDestroy(SDedupMap *m) {
  for (uint32_t b = 0; b < m->bucketCount; ++b) {
    SDedupEntry *e = m->buckets[b];
    while (e != NULL) {
      SDedupEntry *next = e->next;
      dedupEntryFree(e);
      e = next;
    }
  }
  taosMemoryFree(m->buckets);
  m->buckets = NULL;
  m->bucketCount = m->count = 0;
}

static SDedupEntry *dedupMapFind(const SDedupMap *m, const char *key, int32_t keyLen, uint64_t h) {
  if (m->bucketCount == 0) return NULL;
  SDedupEntry *e = m->buckets[h % m->bucketCount];
  for (; e != NULL; e = e->next) {
    if (e->hash == h && e->keyLen == keyLen && memcmp(e->key, key, (size_t)keyLen) == 0) return e;
  }
  return NULL;
}

static void dedupMapGrow(SDedupMap *m) {
  if (m->bucketCount > UINT32_MAX / 2) return;
  uint32_t      cap = m->bucketCount * 2;
  SDedupEntry **nb = (SDedupEntry **)taosMemoryCalloc(cap, sizeof(*nb));
  if (nb == NULL) return; /* keep the longer chains rather than fail the lookup */
  for (uint32_t b = 0; b < m->bucketCount; ++b) {
    SDedupEntry *e = m->buckets[b];
    while (e != NULL) {
      SDedupEntry *next = e->next;
      e->next = nb[e->hash % cap];
      nb[e->hash % cap] = e;
      e = next;
    }
  }
  taosMemoryFree(m->buckets);
  m->buckets = nb;
  m->bucketCount = cap;
}

/* Returns the existing entry or a new empty one; NULL only on allocation failure. */
static SDedupEntry *dedupMapUpsert(SDedupMap *m, const char *key, int32_t keyLen) {
  if (m->bucketCount == 0) return NULL;
  uint64_t     h = dedupHash(key, keyLen);
  SDedupEntry *e = dedupMapFind(m, key, keyLen, h);
  if (e != NULL) return e;
  e = (SDedupEntry *)taosMemoryCalloc(1, sizeof(*e));
  if (e == NULL) return NULL;
  e->key = (char *)taosMemoryMalloc((size_t)keyLen + 1u);
  if (e->key == NULL) {
    taosMemoryFree(e);
    return NULL;
  }
  memcpy(e->key, key, (size_t)keyLen);
  e->key[keyLen] = '\0';
  e->keyLen = keyLen;
  e->hash = h;
  if (m->count >= m->bucketCount) dedupMapGrow(m);
  e->next = m->buckets[h % m->bucketCount];
  m->buckets[h % m->bucketCount] = e;
  ++m->count;
  return e;
}

static bool dedupMapRemove(SDedupMap *m, const char *key, int32_t keyLen) {
  if (m->bucketCount == 0) return false;
  uint64_t      h = dedupHash(key, keyLen);
  SDedupEntry **link = &m->buckets[h % m->bucketCount];
  while (*link != NULL) {
    SDedupEntry *e = *link;
    if (e->hash == h && e->keyLen == keyLen && memcmp(e->key, key, (size_t)keyLen) == 0) {
      *link = e->next;
      dedupEntryFree(e);
      --m->count;
      return true;
    }
    link = &e->next;
  }
  return false;
}

/* ------------------------------------------------------------------ state */

struct SReplayDedup {
  double        tolerance;
  TdThreadMutex lock;
  SDedupMap     tables;
  /* Recorded result IDs of statements dropped whole; their fetch/free events have
   * nothing to act on and must not be reported as skipped. */
  SDedupMap     droppedResults;
  /* Current database per recorded connection, stored normalized in the entry header. */
  SDedupMap     connDbs;
  int64_t       rowsKept;
  int64_t       rowsDropped;
  int64_t       stmtsRewritten;
  int64_t       stmtsDropped;
};

SReplayDedup *replayDedupCreate(double tolerance) {
  SReplayDedup *d = (SReplayDedup *)taosMemoryCalloc(1, sizeof(*d));
  if (d == NULL) return NULL;
  d->tolerance = tolerance;
  if (!dedupMapInit(&d->tables) || !dedupMapInit(&d->droppedResults) || !dedupMapInit(&d->connDbs)) {
    dedupMapDestroy(&d->tables);
    dedupMapDestroy(&d->droppedResults);
    dedupMapDestroy(&d->connDbs);
    taosMemoryFree(d);
    return NULL;
  }
  if (taosThreadMutexInit(&d->lock, NULL) != 0) {
    dedupMapDestroy(&d->tables);
    dedupMapDestroy(&d->droppedResults);
    dedupMapDestroy(&d->connDbs);
    taosMemoryFree(d);
    return NULL;
  }
  return d;
}

void replayDedupDestroy(SReplayDedup *d) {
  if (d == NULL) return;
  dedupMapDestroy(&d->tables);
  dedupMapDestroy(&d->droppedResults);
  dedupMapDestroy(&d->connDbs);
  (void)taosThreadMutexDestroy(&d->lock);
  taosMemoryFree(d);
}

void replayDedupGetStats(SReplayDedup *d, SReplayDedupStats *out) {
  if (out == NULL) return;
  memset(out, 0, sizeof(*out));
  if (d == NULL) return;
  (void)taosThreadMutexLock(&d->lock);
  out->rowsKept = d->rowsKept;
  out->rowsDropped = d->rowsDropped;
  out->stmtsRewritten = d->stmtsRewritten;
  out->stmtsDropped = d->stmtsDropped;
  out->tables = (int64_t)d->tables.count;
  (void)taosThreadMutexUnlock(&d->lock);
}

static int32_t dedupResultKey(int32_t sessionIdx, uint64_t resultId, char *buf, size_t cap) {
  return snprintf(buf, cap, "%d:%" PRIu64, sessionIdx, resultId);
}

/* Same shape as a result key, in a separate map. */
static int32_t dedupConnKey(int32_t sessionIdx, uint64_t connId, char *buf, size_t cap) {
  return snprintf(buf, cap, "%d:%" PRIu64, sessionIdx, connId);
}

void replayDedupNoteDroppedResult(SReplayDedup *d, int32_t sessionIdx, uint64_t resultId) {
  if (d == NULL || resultId == 0) return;
  char    key[48];
  int32_t n = dedupResultKey(sessionIdx, resultId, key, sizeof(key));
  if (n <= 0 || (size_t)n >= sizeof(key)) return;
  (void)taosThreadMutexLock(&d->lock);
  (void)dedupMapUpsert(&d->droppedResults, key, n);
  (void)taosThreadMutexUnlock(&d->lock);
}

bool replayDedupResultDropped(SReplayDedup *d, int32_t sessionIdx, uint64_t resultId, bool consume) {
  if (d == NULL || resultId == 0) return false;
  char    key[48];
  int32_t n = dedupResultKey(sessionIdx, resultId, key, sizeof(key));
  if (n <= 0 || (size_t)n >= sizeof(key)) return false;
  bool found = false;
  (void)taosThreadMutexLock(&d->lock);
  if (consume) {
    found = dedupMapRemove(&d->droppedResults, key, n);
  } else {
    found = dedupMapFind(&d->droppedResults, key, n, dedupHash(key, n)) != NULL;
  }
  (void)taosThreadMutexUnlock(&d->lock);
  return found;
}

/* ---------------------------------------------------------------- scanner */

static bool dedupIsSpace(char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }

static bool dedupIsWordChar(char c) {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
}

static int32_t dedupSkipSpace(const char *s, int32_t i, int32_t n) {
  while (i < n && dedupIsSpace(s[i])) ++i;
  return i;
}

/* s[i] is an opening quote. Returns the index just past the closing quote, or -1 when
 * the literal is unterminated. String literals accept both '' doubling and backslash
 * escapes; identifiers in backticks take neither. */
static int32_t dedupSkipQuoted(const char *s, int32_t i, int32_t n) {
  char q = s[i++];
  while (i < n) {
    char c = s[i];
    if (q != '`' && c == '\\') {
      i += 2;
      continue;
    }
    ++i;
    if (c == q) {
      if (q != '`' && i < n && s[i] == q) {
        ++i;
        continue;
      }
      return i;
    }
  }
  return -1;
}

/* Case-insensitive keyword at s[i] with word boundaries on both sides. */
static bool dedupMatchKeyword(const char *s, int32_t i, int32_t n, const char *kw) {
  int32_t k = (int32_t)strlen(kw);
  if (i + k > n) return false;
  if (i > 0 && dedupIsWordChar(s[i - 1])) return false;
  for (int32_t j = 0; j < k; ++j) {
    char c = s[i + j];
    if (c >= 'A' && c <= 'Z') c = (char)(c - 'A' + 'a');
    if (c != kw[j]) return false;
  }
  return i + k >= n || !dedupIsWordChar(s[i + k]);
}

typedef struct {
  int32_t start;
  int32_t end; /* exclusive, includes both parentheses */
} SDedupRange;

typedef struct {
  SDedupRange table;
  SDedupRange header; /* from the end of the table name to just past VALUES */
  int32_t     rowFirst;
  int32_t     rowCount;
} SDedupClause;

typedef struct {
  SDedupClause *clauses;
  int32_t       clauseCount;
  int32_t       clauseCap;
  SDedupRange  *rows;
  int32_t       rowCount;
  int32_t       rowCap;
  int32_t       prefixEnd; /* just past INTO */
} SDedupParse;

static void dedupParseFree(SDedupParse *p) {
  taosMemoryFree(p->clauses);
  taosMemoryFree(p->rows);
  memset(p, 0, sizeof(*p));
}

static bool dedupGrow(void **arr, int32_t *cap, int32_t need, size_t elem) {
  if (need <= *cap) return true;
  int32_t nc = (*cap > 0) ? *cap : 16;
  while (nc < need) {
    if (nc > INT32_MAX / 2) return false;
    nc *= 2;
  }
  void *na = taosMemoryRealloc(*arr, (size_t)nc * elem);
  if (na == NULL) return false;
  *arr = na;
  *cap = nc;
  return true;
}

/* Index just past the ')' matching the '(' at s[i], or -1. */
static int32_t dedupSkipParens(const char *s, int32_t i, int32_t n) {
  int32_t depth = 0;
  while (i < n) {
    char c = s[i];
    if (c == '\'' || c == '"' || c == '`') {
      i = dedupSkipQuoted(s, i, n);
      if (i < 0) return -1;
      continue;
    }
    ++i;
    if (c == '(') {
      ++depth;
    } else if (c == ')') {
      if (--depth == 0) return i;
    }
  }
  return -1;
}

/* Table name: one or more backtick-quoted or bare parts joined by '.'. */
static int32_t dedupScanTableName(const char *s, int32_t i, int32_t n) {
  int32_t start = i;
  while (i < n) {
    if (s[i] == '`') {
      i = dedupSkipQuoted(s, i, n);
      if (i < 0) return -1;
    } else {
      while (i < n && !dedupIsSpace(s[i]) && s[i] != '(' && s[i] != ')' && s[i] != ',' && s[i] != '.' &&
             s[i] != '`' && s[i] != '\'' && s[i] != '"' && s[i] != ';') {
        ++i;
      }
    }
    if (i < n && s[i] == '.') {
      ++i;
      continue;
    }
    break;
  }
  return (i > start) ? i : -1;
}

/* Parse `INSERT INTO <clause>+` where every clause ends in a VALUES row list. Returns
 * false for any other shape; the caller then leaves the statement alone. */
static bool dedupParseInsert(const char *s, int32_t n, SDedupParse *p) {
  memset(p, 0, sizeof(*p));
  int32_t i = dedupSkipSpace(s, 0, n);
  if (!dedupMatchKeyword(s, i, n, "insert")) return false;
  i = dedupSkipSpace(s, i + 6, n);
  if (!dedupMatchKeyword(s, i, n, "into")) return false;
  i += 4;
  p->prefixEnd = i;

  while (true) {
    i = dedupSkipSpace(s, i, n);
    if (i >= n) break;
    if (s[i] == ';') {
      if (dedupSkipSpace(s, i + 1, n) != n) goto failed;
      break;
    }

    SDedupClause c;
    c.table.start = i;
    i = dedupScanTableName(s, i, n);
    if (i < 0) goto failed;
    c.table.end = i;
    c.header.start = i;

    /* Header: optional USING ... TAGS (...) and column list, up to VALUES. */
    bool sawValues = false;
    while (i < n) {
      char ch = s[i];
      if (ch == '\'' || ch == '"' || ch == '`') {
        i = dedupSkipQuoted(s, i, n);
        if (i < 0) goto failed;
        continue;
      }
      if (ch == '(') {
        i = dedupSkipParens(s, i, n);
        if (i < 0) goto failed;
        continue;
      }
      if (ch == ')' || ch == ';') goto failed;
      if (dedupMatchKeyword(s, i, n, "values")) {
        i += 6;
        sawValues = true;
        break;
      }
      if (dedupMatchKeyword(s, i, n, "select") || dedupMatchKeyword(s, i, n, "file")) goto failed;
      ++i;
    }
    if (!sawValues) goto failed;
    c.header.end = i;
    c.rowFirst = p->rowCount;
    c.rowCount = 0;

    while (true) {
      int32_t j = dedupSkipSpace(s, i, n);
      if (c.rowCount > 0 && j < n && s[j] == ',') j = dedupSkipSpace(s, j + 1, n);
      if (j >= n || s[j] != '(') break;
      int32_t end = dedupSkipParens(s, j, n);
      if (end < 0) goto failed;
      if (!dedupGrow((void **)&p->rows, &p->rowCap, p->rowCount + 1, sizeof(*p->rows))) goto failed;
      p->rows[p->rowCount].start = j;
      p->rows[p->rowCount].end = end;
      ++p->rowCount;
      ++c.rowCount;
      i = end;
    }
    if (c.rowCount == 0) goto failed;
    if (!dedupGrow((void **)&p->clauses, &p->clauseCap, p->clauseCount + 1, sizeof(*p->clauses))) goto failed;
    p->clauses[p->clauseCount++] = c;
  }
  if (p->clauseCount == 0) goto failed;
  return true;

failed:
  dedupParseFree(p);
  return false;
}

/* Split the inside of one row "(a, b, c)" into trimmed fields. Returns the field count,
 * or -1 when the row has more fields than the caller's arrays hold. */
static int32_t dedupSplitRow(const char *s, SDedupRange row, SDedupRange *fields, int32_t cap) {
  int32_t i = row.start + 1;
  int32_t end = row.end - 1;
  int32_t count = 0;
  int32_t fieldStart = i;
  int32_t depth = 0;
  while (true) {
    bool atEnd = (i >= end);
    if (!atEnd) {
      char c = s[i];
      if (c == '\'' || c == '"' || c == '`') {
        int32_t next = dedupSkipQuoted(s, i, end);
        i = (next < 0) ? end : next;
        continue;
      }
      if (c == '(') ++depth;
      if (c == ')') --depth;
    }
    if (atEnd || (s[i] == ',' && depth == 0)) {
      if (count >= cap) return -1;
      int32_t a = fieldStart;
      int32_t b = atEnd ? end : i;
      while (a < b && dedupIsSpace(s[a])) ++a;
      while (b > a && dedupIsSpace(s[b - 1])) --b;
      fields[count].start = a;
      fields[count].end = b;
      ++count;
      if (atEnd) break;
      fieldStart = i + 1;
    }
    ++i;
  }
  return count;
}

/*
 * Normalize a possibly qualified identifier the way the server resolves it: an unquoted
 * part is folded to lower case, a backtick-quoted part keeps its case without the quotes.
 * Parts are joined by DEDUP_NAME_SEP. Returns the length, or -1 when the text is not a
 * plain identifier or does not fit; the caller then keeps the row.
 */
static int32_t dedupNormalizeName(const char *s, int32_t n, char *out, int32_t cap, int32_t *parts) {
  int32_t i = 0;
  int32_t o = 0;
  int32_t np = 0;
  while (i < n) {
    if (np > 0) {
      if (o >= cap) return -1;
      out[o++] = DEDUP_NAME_SEP;
    }
    ++np;
    if (s[i] == '`') {
      int32_t j = dedupSkipQuoted(s, i, n);
      if (j < 0) return -1;
      int32_t len = j - i - 2;
      if (len <= 0 || o + len > cap) return -1;
      memcpy(out + o, s + i + 1, (size_t)len);
      o += len;
      i = j;
    } else {
      int32_t start = i;
      while (i < n && s[i] != '.' && s[i] != '`') {
        if (o >= cap) return -1;
        char c = s[i++];
        if (c >= 'A' && c <= 'Z') c = (char)(c - 'A' + 'a');
        out[o++] = c;
      }
      if (i == start) return -1;
    }
    if (i < n) {
      if (s[i] != '.') return -1;
      ++i;
      if (i == n) return -1;
    }
  }
  if (parts != NULL) *parts = np;
  return o;
}

/* `USE <db>` with an optional trailing ';'. */
static bool dedupParseUse(const char *s, int32_t n, SDedupRange *db) {
  int32_t i = dedupSkipSpace(s, 0, n);
  if (!dedupMatchKeyword(s, i, n, "use")) return false;
  i = dedupSkipSpace(s, i + 3, n);
  int32_t start = i;
  i = dedupScanTableName(s, i, n);
  if (i < 0) return false;
  int32_t end = i;
  i = dedupSkipSpace(s, i, n);
  if (i < n && s[i] == ';') i = dedupSkipSpace(s, i + 1, n);
  if (i != n) return false;
  db->start = start;
  db->end = end;
  return true;
}

/* Caller holds d->lock. An empty db means the connection has no current database. */
static void dedupSetDbLocked(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *db, int32_t dbLen) {
  char    key[48];
  int32_t n = dedupConnKey(sessionIdx, connId, key, sizeof(key));
  if (n <= 0 || (size_t)n >= sizeof(key)) return;
  char    norm[DEDUP_NAME_MAX];
  int32_t parts = 0;
  int32_t normLen = 0;
  if (db != NULL && dbLen > 0) normLen = dedupNormalizeName(db, dbLen, norm, (int32_t)sizeof(norm), &parts);
  SDedupEntry *e = dedupMapUpsert(&d->connDbs, key, n);
  if (e == NULL) return;
  taosMemoryFreeClear(e->header);
  /* A database name we cannot resolve must not alias another database's tables:
   * headerLen -1 makes every bare table on this connection unresolvable. */
  e->headerLen = -1;
  if (normLen < 0 || parts > 1) return;
  char *copy = (char *)taosMemoryMalloc((size_t)normLen + 1u);
  if (copy == NULL) return;
  e->header = copy;
  if (normLen > 0) memcpy(copy, norm, (size_t)normLen);
  copy[normLen] = '\0';
  e->headerLen = normLen;
}

void replayDedupSetDb(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *db, int32_t dbLen) {
  if (d == NULL) return;
  (void)taosThreadMutexLock(&d->lock);
  dedupSetDbLocked(d, sessionIdx, connId, db, dbLen);
  (void)taosThreadMutexUnlock(&d->lock);
}

void replayDedupNoteUse(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *sql, int32_t len) {
  if (d == NULL || sql == NULL || len <= 0) return;
  SDedupRange db;
  if (!dedupParseUse(sql, len, &db)) return;
  replayDedupSetDb(d, sessionIdx, connId, sql + db.start, db.end - db.start);
}

/*
 * Key of the table a clause writes: "<db><SEP><table>". A bare table name takes the
 * connection's current database. Returns -1 when the table cannot be resolved safely.
 * Caller holds d->lock.
 */
static int32_t dedupTableKey(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *s, SDedupRange table,
                             char *out, int32_t cap) {
  char    name[DEDUP_NAME_MAX];
  int32_t parts = 0;
  int32_t nameLen =
      dedupNormalizeName(s + table.start, table.end - table.start, name, (int32_t)sizeof(name), &parts);
  if (nameLen < 0 || parts > 2) return -1;
  if (parts == 2) {
    if (nameLen > cap) return -1;
    memcpy(out, name, (size_t)nameLen);
    return nameLen;
  }

  const char *db = "";
  int32_t     dbLen = 0;
  char        key[48];
  int32_t     n = dedupConnKey(sessionIdx, connId, key, sizeof(key));
  if (n <= 0 || (size_t)n >= sizeof(key)) return -1;
  const SDedupEntry *e = dedupMapFind(&d->connDbs, key, n, dedupHash(key, n));
  if (e != NULL) {
    if (e->headerLen < 0) return -1;
    if (e->header != NULL) {
      db = e->header;
      dbLen = e->headerLen;
    }
  }
  if (dbLen + 1 + nameLen > cap) return -1;
  if (dbLen > 0) memcpy(out, db, (size_t)dbLen);
  out[dbLen] = DEDUP_NAME_SEP;
  memcpy(out + dbLen + 1, name, (size_t)nameLen);
  return dbLen + 1 + nameLen;
}

/* ------------------------------------------------------------- comparison */

/* Exact comparison of two integer literals, without the precision loss of a double. */
static bool dedupIntegerEqual(const char *a, int32_t aLen, const char *b, int32_t bLen) {
  bool aNeg = aLen > 0 && a[0] == '-';
  bool bNeg = bLen > 0 && b[0] == '-';
  if (aLen > 0 && (a[0] == '+' || a[0] == '-')) {
    ++a;
    --aLen;
  }
  if (bLen > 0 && (b[0] == '+' || b[0] == '-')) {
    ++b;
    --bLen;
  }
  while (aLen > 1 && a[0] == '0') {
    ++a;
    --aLen;
  }
  while (bLen > 1 && b[0] == '0') {
    ++b;
    --bLen;
  }
  if (aLen != bLen || memcmp(a, b, (size_t)aLen) != 0) return false;
  bool zero = (aLen == 1 && a[0] == '0');
  return zero || aNeg == bNeg;
}

static bool dedupParseNumber(const char *p, int32_t n, double *value, bool *isFloat) {
  if (n <= 0 || n >= DEDUP_NUM_LITERAL_MAX) return false;
  char buf[DEDUP_NUM_LITERAL_MAX];
  memcpy(buf, p, (size_t)n);
  buf[n] = '\0';
  int32_t i = (buf[0] == '+' || buf[0] == '-') ? 1 : 0;
  bool    digits = false;
  bool    fl = false;
  for (; i < n; ++i) {
    char c = buf[i];
    if (c >= '0' && c <= '9') {
      digits = true;
    } else if (c == '.' || c == 'e' || c == 'E') {
      fl = true;
    } else if ((c == '+' || c == '-') && (buf[i - 1] == 'e' || buf[i - 1] == 'E')) {
      fl = true;
    } else {
      return false;
    }
  }
  if (!digits) return false;
  char  *endp = NULL;
  double v = taosStr2Double(buf, &endp);
  if (endp == NULL || *endp != '\0') return false;
  *value = v;
  *isFloat = fl;
  return true;
}

static bool dedupFieldEqual(const char *a, int32_t aLen, const char *b, int32_t bLen, double tolerance) {
  if (aLen == bLen && memcmp(a, b, (size_t)aLen) == 0) return true;
  bool aQuoted = aLen > 0 && (a[0] == '\'' || a[0] == '"');
  bool bQuoted = bLen > 0 && (b[0] == '\'' || b[0] == '"');
  if (aQuoted || bQuoted) return false;

  double av = 0;
  double bv = 0;
  bool   aFloat = false;
  bool   bFloat = false;
  bool   aNum = dedupParseNumber(a, aLen, &av, &aFloat);
  bool   bNum = dedupParseNumber(b, bLen, &bv, &bFloat);
  if (aNum && bNum) {
    if (!(aFloat || bFloat)) return dedupIntegerEqual(a, aLen, b, bLen);
    double diff = av - bv;
    if (diff < 0) diff = -diff;
    return diff <= tolerance;
  }
  if (aNum || bNum) return false;
  return aLen == bLen && strncasecmp(a, b, (size_t)aLen) == 0;
}

bool replayDedupFieldEqual(const char *a, int32_t aLen, const char *b, int32_t bLen, double tolerance) {
  return dedupFieldEqual(a, aLen, b, bLen, tolerance);
}

/* Is this row (fields 1..n) unchanged against the table's last kept row? */
static bool dedupRowUnchanged(const SDedupEntry *e, const char *s, SDedupRange header, const SDedupRange *fields,
                              int32_t fieldCount, double tolerance) {
  if (e->fields == NULL) return false;
  int32_t headerLen = header.end - header.start;
  if (e->headerLen != headerLen || memcmp(e->header, s + header.start, (size_t)headerLen) != 0) return false;
  if (e->fieldCount != fieldCount - 1) return false;
  const char *stored = e->fields;
  for (int32_t f = 1; f < fieldCount; ++f) {
    int32_t len = e->fieldLens[f - 1];
    if (!dedupFieldEqual(stored, len, s + fields[f].start, fields[f].end - fields[f].start, tolerance)) {
      return false;
    }
    stored += len;
  }
  return true;
}

static bool dedupRemember(SDedupEntry *e, const char *s, SDedupRange header, const SDedupRange *fields,
                          int32_t fieldCount) {
  int32_t headerLen = header.end - header.start;
  int32_t total = 0;
  for (int32_t f = 1; f < fieldCount; ++f) total += fields[f].end - fields[f].start;

  char    *nh = (char *)taosMemoryMalloc((size_t)headerLen + 1u);
  char    *nf = (char *)taosMemoryMalloc((size_t)total + 1u);
  int32_t *nl = (int32_t *)taosMemoryMalloc((size_t)(fieldCount > 1 ? fieldCount - 1 : 1) * sizeof(int32_t));
  if (nh == NULL || nf == NULL || nl == NULL) {
    taosMemoryFree(nh);
    taosMemoryFree(nf);
    taosMemoryFree(nl);
    return false;
  }
  memcpy(nh, s + header.start, (size_t)headerLen);
  int32_t off = 0;
  for (int32_t f = 1; f < fieldCount; ++f) {
    int32_t len = fields[f].end - fields[f].start;
    memcpy(nf + off, s + fields[f].start, (size_t)len);
    nl[f - 1] = len;
    off += len;
  }
  taosMemoryFree(e->header);
  taosMemoryFree(e->fields);
  taosMemoryFree(e->fieldLens);
  e->header = nh;
  e->headerLen = headerLen;
  e->fields = nf;
  e->fieldLens = nl;
  e->fieldCount = fieldCount - 1;
  return true;
}

/* ---------------------------------------------------------------- rewrite */

static bool dedupAppend(char **buf, int32_t *len, int32_t *cap, const char *p, int32_t n) {
  if (!dedupGrow((void **)buf, cap, *len + n + 1, 1)) return false;
  memcpy(*buf + *len, p, (size_t)n);
  *len += n;
  (*buf)[*len] = '\0';
  return true;
}

char *replayDedupSql(SReplayDedup *d, int32_t sessionIdx, uint64_t connId, const char *sql, int32_t len,
                     int32_t *outLen, bool *allDropped) {
  if (outLen != NULL) *outLen = 0;
  if (allDropped != NULL) *allDropped = false;
  if (d == NULL || sql == NULL || len <= 0) return NULL;

  SDedupParse p;
  if (!dedupParseInsert(sql, len, &p)) return NULL;

  bool *keep = (bool *)taosMemoryCalloc((size_t)p.rowCount, sizeof(bool));
  if (keep == NULL) {
    dedupParseFree(&p);
    return NULL;
  }

  enum { DEDUP_MAX_FIELDS = 4096 };
  SDedupRange *fields = (SDedupRange *)taosMemoryMalloc(DEDUP_MAX_FIELDS * sizeof(*fields));
  if (fields == NULL) {
    taosMemoryFree(keep);
    dedupParseFree(&p);
    return NULL;
  }

  int32_t kept = 0;
  int32_t dropped = 0;
  (void)taosThreadMutexLock(&d->lock);
  for (int32_t ci = 0; ci < p.clauseCount; ++ci) {
    const SDedupClause *c = &p.clauses[ci];
    char                key[DEDUP_NAME_MAX];
    int32_t             keyLen = dedupTableKey(d, sessionIdx, connId, sql, c->table, key, (int32_t)sizeof(key));
    SDedupEntry        *entry = (keyLen > 0) ? dedupMapUpsert(&d->tables, key, keyLen) : NULL;
    for (int32_t r = c->rowFirst; r < c->rowFirst + c->rowCount; ++r) {
      int32_t fc = dedupSplitRow(sql, p.rows[r], fields, DEDUP_MAX_FIELDS);
      /* Unsplittable rows and lost state are written: dropping data on doubt is the
       * one outcome this filter must never produce. */
      if (fc < 2 || entry == NULL) {
        keep[r] = true;
      } else if (dedupRowUnchanged(entry, sql, c->header, fields, fc, d->tolerance)) {
        keep[r] = false;
      } else {
        keep[r] = true;
        if (!dedupRemember(entry, sql, c->header, fields, fc)) {
          taosMemoryFreeClear(entry->fields);
          entry->fieldCount = 0;
        }
      }
      if (keep[r]) {
        ++kept;
      } else {
        ++dropped;
      }
    }
  }
  d->rowsKept += kept;
  d->rowsDropped += dropped;
  if (dropped > 0 && kept == 0) {
    ++d->stmtsDropped;
  } else if (dropped > 0) {
    ++d->stmtsRewritten;
  }
  (void)taosThreadMutexUnlock(&d->lock);
  taosMemoryFree(fields);

  char *out = NULL;
  if (dropped > 0 && kept == 0) {
    if (allDropped != NULL) *allDropped = true;
  } else if (dropped > 0) {
    int32_t olen = 0;
    int32_t ocap = 0;
    bool    ok = dedupAppend(&out, &olen, &ocap, sql, p.prefixEnd);
    for (int32_t ci = 0; ok && ci < p.clauseCount; ++ci) {
      const SDedupClause *c = &p.clauses[ci];
      bool                any = false;
      for (int32_t r = c->rowFirst; r < c->rowFirst + c->rowCount; ++r) any = any || keep[r];
      if (!any) continue;
      ok = dedupAppend(&out, &olen, &ocap, " ", 1) &&
           dedupAppend(&out, &olen, &ocap, sql + c->table.start, c->header.end - c->table.start);
      for (int32_t r = c->rowFirst; ok && r < c->rowFirst + c->rowCount; ++r) {
        if (!keep[r]) continue;
        ok = dedupAppend(&out, &olen, &ocap, " ", 1) &&
             dedupAppend(&out, &olen, &ocap, sql + p.rows[r].start, p.rows[r].end - p.rows[r].start);
      }
    }
    if (!ok) {
      /* Out of memory while rewriting: send the original statement, which still contains
       * every row. Those rows were counted as dropped above; put them back on the kept
       * side so the report matches what is actually written. The remembered values stay:
       * the original statement writes them, so a later identical value can still be dropped. */
      taosMemoryFreeClear(out);
      (void)taosThreadMutexLock(&d->lock);
      d->rowsDropped -= dropped;
      d->rowsKept += dropped;
      --d->stmtsRewritten;
      (void)taosThreadMutexUnlock(&d->lock);
    } else if (outLen != NULL) {
      *outLen = olen;
    }
  }

  taosMemoryFree(keep);
  dedupParseFree(&p);
  return out;
}
