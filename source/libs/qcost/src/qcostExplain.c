/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later, as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
 * without even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 */

/*
 * Parse the textual EXPLAIN / EXPLAIN ANALYZE result into operator samples.
 *
 * The server prints one operator per line, followed by indented property lines. EXPLAIN ANALYZE
 * adds an "Exec cost:" line at level+1. We keep a stack of the operators whose subtree is still
 * open, so an Exec cost line is attached to its parent operator even when children have already
 * been printed. Anything that does not match a known shape is ignored: calibration must never
 * change an EXPLAIN result or fail because a future field was added.
 */

#include "qcost.h"

#include <string.h>
#ifdef WINDOWS
#  define strcasecmp  _stricmp
#  define strncasecmp _strnicmp
#else
#  include <strings.h>  // strcasecmp / strncasecmp
#endif

#include "querynodes.h"

#define QCOST_EXPLAIN_STACK 32

typedef struct {
  int32_t level;
  int32_t opType;
  int64_t outputRows;
} SQCostExplainOp;

static const char *qcostSkipSpace(const char *p) {
  while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') {
    ++p;
  }
  return p;
}

/* Returns the indentation level and advances *pp past the optional "-> " marker. */
static int32_t qcostExplainLevel(const char **pp) {
  const char *p = *pp;
  int32_t     spaces = 0;
  while (*p == ' ') {
    ++spaces;
    ++p;
  }

  int32_t level;
  if (p[0] == '-' && p[1] == '>') {
    p += 2;
    while (*p == ' ') ++p;
    level = spaces / 3;
  } else {
    level = spaces >= 3 ? spaces / 3 - 1 : 0;
  }
  *pp = p;
  return level;
}

static bool qcostTokenBoundary(char c) {
  return c == '\0' || c == ' ' || c == '\t' || c == '(' || c == ',' || c == ')' || c == ':';
}

static bool qcostHasPrefix(const char *line, const char *prefix) {
  size_t len = strlen(prefix);
  return 0 == strncasecmp(line, prefix, len) && qcostTokenBoundary(line[len]);
}

static bool qcostIsPropertyLine(const char *line) {
  static const char *kProperties[] = {
      "Window:", "Sort Key", "Merge Key", "Merge ResBlocks", "Partition Keys",
      "Join Prim Cond", "Join Full Cond", "Join Col Cond", "Join Param",
  };
  for (size_t i = 0; i < sizeof(kProperties) / sizeof(kProperties[0]); ++i) {
    if (qcostHasPrefix(line, kProperties[i])) {
      return true;
    }
  }
  return false;
}

static int32_t qcostClassifyOperator(const char *line) {
  if (qcostIsPropertyLine(line)) {
    return 0;
  }

  static const struct {
    const char *prefix;
    int32_t     opType;
  } kPrefixes[] = {
      {"Table Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Table Merge Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Table Seq Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Tag Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"System Table Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Block Dist Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Last Row Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Virtual Table Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Federated Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Stream Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Table Count Scan", QUERY_NODE_LOGIC_PLAN_SCAN},
      {"Projection", QUERY_NODE_LOGIC_PLAN_PROJECT},
      {"Aggregate", QUERY_NODE_LOGIC_PLAN_AGG},
      {"GroupAggregate", QUERY_NODE_LOGIC_PLAN_AGG},
      {"Sort", QUERY_NODE_LOGIC_PLAN_SORT},
      {"Group Sort", QUERY_NODE_LOGIC_PLAN_SORT},
      {"Data Exchange", QUERY_NODE_LOGIC_PLAN_EXCHANGE},
      {"Exchange", QUERY_NODE_LOGIC_PLAN_EXCHANGE},
      {"Partition on Column", QUERY_NODE_LOGIC_PLAN_PARTITION},
      {"Interval on Column", QUERY_NODE_LOGIC_PLAN_WINDOW},
      {"Merge Interval on Column", QUERY_NODE_LOGIC_PLAN_WINDOW},
      {"Merge Aligned Interval on Column", QUERY_NODE_LOGIC_PLAN_WINDOW},
      {"Window", QUERY_NODE_LOGIC_PLAN_WINDOW},
      {"Indefinite Rows Function", QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC},
      {"Interp Function", QUERY_NODE_LOGIC_PLAN_INTERP_FUNC},
      {"Interp", QUERY_NODE_LOGIC_PLAN_INTERP_FUNC},
  };

  for (size_t i = 0; i < sizeof(kPrefixes) / sizeof(kPrefixes[0]); ++i) {
    if (qcostHasPrefix(line, kPrefixes[i].prefix)) {
      return kPrefixes[i].opType;
    }
  }

  if (0 == strncasecmp(line, "Merge", 5) && qcostTokenBoundary(line[5])) {
    return QUERY_NODE_LOGIC_PLAN_MERGE;
  }
  /* Join labels are "Inner Join", "Left ASOF Join", "Right Window Join", ... The property lines
   * "Join Prim Cond", "Join Full Cond", "Join Col Cond" and "Join Param" start with "Join" and
   * are excluded by the leading-space test. */
  if (strstr(line, " Join") != NULL && 0 != strncasecmp(line, "Join ", 5)) {
    return QUERY_NODE_LOGIC_PLAN_JOIN;
  }
  return 0;
}

static const char *qcostFindField(const char *line, const char *key) {
  size_t klen = strlen(key);
  const char *p = line;
  while ((p = strstr(p, key)) != NULL) {
    if (p == line || qcostTokenBoundary(p[-1]) || p[-1] == '=') {
      return p + klen;
    }
    p += klen;
  }
  return NULL;
}

/* Minimal decimal reader: [sign]digits[.digits][e[sign]digits]. The server prints at most a
 * double plus an optional parenthesised second value, so this covers every field we read. */
static bool qcostParseDecimal(const char *p, double *pOut, const char **ppEnd) {
  while (*p == ' ') ++p;
  bool negative = false;
  if (*p == '+' || *p == '-') {
    negative = (*p == '-');
    ++p;
  }

  bool   haveDigits = false;
  double value = 0.0;
  while (*p >= '0' && *p <= '9') {
    haveDigits = true;
    value = value * 10.0 + (double)(*p - '0');
    ++p;
  }
  if (*p == '.') {
    ++p;
    double scale = 0.1;
    while (*p >= '0' && *p <= '9') {
      haveDigits = true;
      value += (double)(*p - '0') * scale;
      scale *= 0.1;
      ++p;
    }
  }
  if (!haveDigits) {
    return false;
  }

  if (*p == 'e' || *p == 'E') {
    const char *expStart = p;
    ++p;
    bool expNegative = false;
    if (*p == '+' || *p == '-') {
      expNegative = (*p == '-');
      ++p;
    }
    int32_t exponent = 0;
    bool    haveExp = false;
    while (*p >= '0' && *p <= '9') {
      haveExp = true;
      if (exponent < 10000) {
        exponent = exponent * 10 + (*p - '0');
      }
      ++p;
    }
    if (haveExp) {
      for (int32_t i = 0; i < exponent; ++i) {
        value *= expNegative ? 0.1 : 10.0;
      }
    } else {
      p = expStart;
    }
  }

  *pOut = negative ? -value : value;
  *ppEnd = p;
  return true;
}

static bool qcostParseDoubleField(const char *line, const char *key, double *pOut) {
  const char *p = qcostFindField(line, key);
  if (p == NULL) {
    return false;
  }
  const char *end = NULL;
  return qcostParseDecimal(p, pOut, &end);
}

static bool qcostParseIntField(const char *line, const char *key, int64_t *pOut) {
  const char *p = qcostFindField(line, key);
  if (p == NULL) {
    return false;
  }
  while (*p == ' ') ++p;
  bool negative = false;
  if (*p == '+' || *p == '-') {
    negative = (*p == '-');
    ++p;
  }
  bool    haveDigits = false;
  int64_t value = 0;
  while (*p >= '0' && *p <= '9') {
    haveDigits = true;
    value = value * 10 + (*p - '0');
    ++p;
  }
  if (!haveDigits) {
    return false;
  }
  *pOut = negative ? -value : value;
  return true;
}

static int64_t qcostParseOutputRows(const char *line) {
  const char *p = line;
  while ((p = strstr(p, "rows=")) != NULL) {
    if (p == line || qcostTokenBoundary(p[-1]) || p[-1] == '(') {
      double      value = 0.0;
      const char *end = NULL;
      if (qcostParseDecimal(p + 5, &value, &end)) {
        return (int64_t)value;
      }
    }
    p += 5;
  }
  return 0;
}

static bool qcostParseExecSample(const char *line, const SQCostExplainOp *pOp, SQCostExplainSample *pOut) {
  double computeMs = 0.0;
  if (!qcostParseDoubleField(line, "compute=", &computeMs) || computeMs <= 0.0) {
    return false;
  }

  int64_t inputRows = 0;
  if (!qcostParseIntField(line, "input_rows_total=", &inputRows) &&
      !qcostParseIntField(line, "input_rows=", &inputRows)) {
    inputRows = 0;
  }
  if (inputRows < 1000) {
    // A small operator's timing is dominated by startup noise; the design excludes these from
    // coefficient calibration.
    return false;
  }

  int64_t outputRows = 0;
  if (!qcostParseIntField(line, "output_rows_total=", &outputRows) &&
      !qcostParseIntField(line, "output_rows=", &outputRows)) {
    outputRows = pOp->outputRows;
  }
  if (outputRows < 0) {
    outputRows = 0;
  }

  double startMs = 0.0;
  (void)qcostParseDoubleField(line, "start=", &startMs);
  double inputWaitMs = 0.0;
  double outputWaitMs = 0.0;
  (void)qcostParseDoubleField(line, "input_wait=", &inputWaitMs);
  (void)qcostParseDoubleField(line, "output_wait=", &outputWaitMs);

  pOut->opType = pOp->opType;
  pOut->inputRows = inputRows;
  pOut->outputRows = outputRows;
  pOut->usPerInputRow = computeMs * 1000.0 / (double)inputRows;
  pOut->selectivity = outputRows > 0 ? (double)outputRows / (double)inputRows : 0.0;
  pOut->startupUs = startMs > 0.0 ? startMs * 1000.0 : 0.0;
  pOut->waitRatio = (inputWaitMs + outputWaitMs) / computeMs;
  return true;
}

int32_t qcostExtractExplainSamples(const char *const *pLines, int32_t numOfLines,
                                   SQCostExplainSample *pOut, int32_t capacity) {
  if (pLines == NULL || pOut == NULL || numOfLines <= 0 || capacity <= 0) {
    return 0;
  }

  SQCostExplainOp stack[QCOST_EXPLAIN_STACK] = {0};
  int32_t          depth = 0;
  int32_t          count = 0;

  for (int32_t i = 0; i < numOfLines && count < capacity; ++i) {
    if (pLines[i] == NULL) {
      continue;
    }

    const char *p = pLines[i];
    int32_t     level = qcostExplainLevel(&p);
    if (level < 0) {
      level = 0;
    }

    if (0 == strncasecmp(p, "Exec cost:", 10)) {
      // Attach the measurement to the nearest open operator above this line.
      int32_t owner = -1;
      for (int32_t s = depth - 1; s >= 0; --s) {
        if (stack[s].level < level) {
          owner = s;
          break;
        }
      }
      if (owner >= 0 && qcostParseExecSample(p, &stack[owner], &pOut[count])) {
        ++count;
      }
      continue;
    }

    int32_t opType = qcostClassifyOperator(p);
    if (opType == 0) {
      continue;
    }

    while (depth > 0 && stack[depth - 1].level >= level) {
      --depth;
    }
    if (depth < QCOST_EXPLAIN_STACK) {
      stack[depth].level = level;
      stack[depth].opType = opType;
      stack[depth].outputRows = qcostParseOutputRows(p);
      ++depth;
    }
  }

  return count;
}
