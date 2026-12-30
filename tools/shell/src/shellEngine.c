/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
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

#define ALLOW_FORBID_FUNC
#define _BSD_SOURCE
#define _GNU_SOURCE
#define _XOPEN_SOURCE
#define _DEFAULT_SOURCE
#include "../../inc/pub.h"
#include "geosWrapper.h"
#include "shellAuto.h"
#include "shellInt.h"
#include <errno.h>
#ifndef WINDOWS
#include <sys/stat.h>
#endif

SShellObj shell = {0};

typedef struct {
  const char *sql;
  bool        vertical;
  tsem_t      sem;
  int64_t     numOfRows;  // the num of this batch
  int64_t     numOfAllRows;

  int32_t     numFields;
  TAOS_FIELD *fields;
  const TAOS_FIELD_E *extendedFields;
  int32_t     resultPrecision;
  timezone_t  tz;

  int32_t maxColNameLen;            // for vertical print
  int32_t width[TSDB_MAX_COLUMNS];  // for horizontal print

  uint64_t resShowMaxNum;
} tsDumpInfo;

static bool    shellIsEmptyCommand(const char *cmd);
static int32_t shellRunSingleCommand(char *command);
static void    shellRecordCommandToHistory(char *command);
static int32_t shellRunCommand(char *command, bool recordHistory);
static void    shellRunSingleCommandImp(char *command);
static char   *shellFormatTimestamp(char *buf, int32_t bufSize, int64_t val, int32_t precision, timezone_t tz);
static int64_t shellDumpResultToFile(const char *fname, TAOS_RES *tres,
                                     const tsDumpInfo *info);
static void    shellPrintNChar(const char *str, int32_t length, int32_t width);
static void    shellPrintGeometry(const unsigned char *str, int32_t length, int32_t width);
static void    shellVerticalPrintResult(TAOS_RES *tres, tsDumpInfo *dump_info);
static void    shellHorizontalPrintResult(TAOS_RES *tres, tsDumpInfo *dump_info);
static int64_t shellDumpResult(TAOS_RES *tres, char *fname, int32_t *error_no, bool vertical, const char *sql);
static void    shellReadHistory();
static void    shellWriteHistory();
static TdFilePtr shellOpenHistoryFile(const char *path, int32_t tdFileOptions);
static void    shellPrintError(TAOS_RES *tres, int64_t st);
static bool    shellIsCommentLine(char *line);
static void    shellSourceFile(const char *file);
static int32_t shellGetGrantInfo(char *buf, int32_t bufSize);

static void  shellCleanup(void *arg);
static void *shellCancelHandler(void *arg);
static void *shellThreadLoop(void *arg);
static bool  shellHasBinaryNonPrintable(const char *val, int32_t length);
static bool  shellBlobHasNonPrintable(const char *val, int32_t length);
static void  shellHexEncode(char *dst, const char *val, int32_t length);
static char *shellAllocHexString(const char *val, int32_t length);
static void  shellPrintHex(const char *val, int32_t length, int32_t width);
void shellPrintString(const char *str, int32_t width);

bool shellCmdkilled = false;

bool shellIsEmptyCommand(const char *cmd) {
  for (char c = *cmd++; c != 0; c = *cmd++) {
    if (c != ' ' && c != '\t' && c != ';') {
      return false;
    }
  }
  return true;
}

int32_t shellRunSingleCommand(char *command) {
  shellCmdkilled = false;

  if (shellIsEmptyCommand(command)) {
    return 0;
  }

  if (shellRegexMatch(command, "^[ \t]*(quit|q|exit)[ \t;]*$", REG_EXTENDED | REG_ICASE)) {
    return -1;
  }

  if (shellRegexMatch(command, "^[\t ]*clear[ \t;]*$", REG_EXTENDED | REG_ICASE)) {
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-result"
#ifndef TD_ASTRA
    (void)system("clear");
#else
    (void)printf("\033[2J\033[H");
#endif
#pragma GCC diagnostic pop
    return 0;
  }

  if (shellRegexMatch(command, "^[\t ]*set[ \t]+max_binary_display_width[ \t]+(default|[1-9][0-9]*)[ \t;]*$",
                      REG_EXTENDED | REG_ICASE)) {
    strtok(command, " \t");
    strtok(NULL, " \t");
    char *p = strtok(NULL, " \t");
    if (strncasecmp(p, "default", 7) == 0) {
      shell.args.displayWidth = SHELL_DEFAULT_MAX_BINARY_DISPLAY_WIDTH;
    } else {
      int32_t displayWidth = atoi(p);
      displayWidth = TRANGE(displayWidth, 1, 10 * 1024);
      shell.args.displayWidth = displayWidth;
    }
    return 0;
  }

  if (shellRegexMatch(command, "^[ \t]*subscribe[ \t;]", REG_EXTENDED | REG_ICASE) ||
      shellRegexMatch(command, "^[ \t]*subscribe$", REG_EXTENDED | REG_ICASE)) {
    shellSubscribe(command);
    return 0;
  }

  if (shellRegexMatch(command, "^[ \t]*source[\t ]+[^ ]+[ \t;]*$", REG_EXTENDED | REG_ICASE)) {
    /* If source file. */
    char *c_ptr = strtok(command, " ;");
    if (c_ptr == NULL) {
      shellRunSingleCommandImp(command);
      return 0;
    }
    c_ptr = strtok(NULL, " ;");
    if (c_ptr == NULL) {
      shellRunSingleCommandImp(command);
      return 0;
    }
    shellSourceFile(c_ptr);
    return 0;
  }
  shellRunSingleCommandImp(command);
  return 0;
}

void shellRecordCommandToHistory(char *command) {
  if (shellStatementHoldsCredential(command)) {
    // have password command forbid record to history because security
    return;
  }

  SShellHistory *pHistory = &shell.history;
  if (pHistory->hstart == pHistory->hend ||
      pHistory->hist[(pHistory->hend + SHELL_MAX_HISTORY_SIZE - 1) % SHELL_MAX_HISTORY_SIZE] == NULL ||
      strcmp(command, pHistory->hist[(pHistory->hend + SHELL_MAX_HISTORY_SIZE - 1) % SHELL_MAX_HISTORY_SIZE]) != 0) {
    if (pHistory->hist[pHistory->hend] != NULL) {
      taosMemoryFreeClear(pHistory->hist[pHistory->hend]);
    }
    pHistory->hist[pHistory->hend] = taosStrdup(command);

    pHistory->hend = (pHistory->hend + 1) % SHELL_MAX_HISTORY_SIZE;
    if (pHistory->hend == pHistory->hstart) {
      pHistory->hstart = (pHistory->hstart + 1) % SHELL_MAX_HISTORY_SIZE;
    }
  }
}

int32_t shellRunCommand(char *command, bool recordHistory) {
  if (shellIsEmptyCommand(command)) {
    return 0;
  }

  // add help or help;
  if (strncasecmp(command, "help", 4) == 0) {
    if (command[4] == ';' || command[4] == ' ' || command[4] == 0) {
      showHelp();
      return 0;
    }
  }

  char quote = 0, *cmd = command;
  for (char c = *command++; c != 0; c = *command++) {
    if (c == '\\' && (*command == '\'' || *command == '"' || *command == '`')) {
      command++;
      continue;
    }

    if (quote == c) {
      quote = 0;
    } else if (quote == 0 && (c == '\'' || c == '"' || c == '`')) {
      quote = c;
    } else if (c == ';' && quote == 0) {
      c = *command;
      *command = 0;
      // the credential filter has to see one statement at a time, a credential
      // statement hidden behind another statement must not reach the history file
      if (recordHistory) shellRecordCommandToHistory(cmd);
      if (shellRunSingleCommand(cmd) < 0) {
        return -1;
      }
      *command = c;
      cmd = command;
    }
  }

  // the last statement has already been recorded when the line ends with a ';'
  if (recordHistory && !shellIsEmptyCommand(cmd)) {
    shellRecordCommandToHistory(cmd);
  }
  return shellRunSingleCommand(cmd);
}

char *strendG(const char *pstr) {
  if (pstr == NULL) {
    return NULL;
  }

  size_t len = strlen(pstr);
  if (len < 4) {
    return NULL;
  }

  char *p = (char *)pstr + len - 2;
  if (strcmp(p, "\\G") == 0) {
    return p;
  }

  p = (char *)pstr + len - 3;
  if (strcmp(p, "\\G;") == 0) {
    return p;
  }

  return NULL;
}

static bool shellIsExtensionChar(char c) {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

// Length of the redirection target token starting at pToken. A quoted token
// ends with its closing quote; otherwise the token ends at a blank or ';'.
static size_t shellTokenLen(const char *pToken) {
  size_t len = 0;
  if (*pToken == '\'' || *pToken == '"' || *pToken == '`') {
    char quote = *pToken;
    ++len;
    while (pToken[len] != '\0' && pToken[len] != quote) {
      ++len;
    }
    if (pToken[len] == quote) {
      ++len;
    }
    return len;
  }
  while (pToken[len] != '\0' && pToken[len] != ';' && pToken[len] != ' ' && pToken[len] != '\t') {
    ++len;
  }
  return len;
}

// Is pWord a last path component with a file extension, e.g. `d0.csv`? The last
// dot separates the extension so that names with several dots (`out.2024.csv`)
// still count. The extension must contain at least two letters so that a
// qualified column with a short suffix (`t.n`) or a number with a fractional
// part (`2.5`) is still parsed as SQL.
static bool shellHasFileExtension(const char *pWord, size_t len) {
  size_t dot = 0;
  bool   hasDot = false;
  for (size_t i = 0; i < len; ++i) {
    if (pWord[i] == '.') {
      dot = i;
      hasDot = true;
    }
  }
  if (!hasDot || dot == 0 || len - dot - 1 < 2) {
    return false;
  }
  for (size_t i = dot + 1; i < len; ++i) {
    if (!shellIsExtensionChar(pWord[i])) {
      return false;
    }
  }
  return true;
}

// Does pPath look like a file name rather than a SQL operand? Only shapes that
// cannot be a right shift operand are accepted:
//   - a path: starting with '/', '\', '~/' or '.' (but not a number such as
//     `.5`), or a path whose last component has a file extension
//     (`dir/out.csv`);
//   - a name with a file extension (`out.csv`, `out.2024.csv`), even when its
//     first character is a digit (`2.csv`).
// Everything else is left to the parser: numbers and signed numbers, bare and
// qualified identifiers (`b`, `t.n`, `db.t.n`), function calls (`count(*)`),
// arithmetic (`b/2`) and parenthesized expressions.
static bool shellLooksLikeFileName(const char *pPath, size_t len) {
  if (len == 0) {
    return false;
  }
  char c0 = pPath[0];
  if (c0 >= '0' && c0 <= '9') {
    // A number is a right shift operand (`4 >> 2`, `4 >> 2.5`), a name that
    // starts with a digit but ends in a letter extension is still a file.
    return shellHasFileExtension(pPath, len);
  }
  if (c0 == '+' || c0 == '-' || c0 == '?' || c0 == '(' || c0 == '!') {
    return false;
  }
  if (c0 == '/' || c0 == '\\') {
    return true;
  }
  if (c0 == '~') {
    return len > 1 && (pPath[1] == '/' || pPath[1] == '\\');
  }
  if (c0 == '.') {
    return len > 1 && !(pPath[1] >= '0' && pPath[1] <= '9');
  }

  // Relative path with a directory separator: `dir/out.csv`. Requiring a file
  // extension on the last component keeps `b/2` a SQL division.
  size_t last = 0;
  for (size_t i = 0; i < len; ++i) {
    if (pPath[i] == '/' || pPath[i] == '\\') {
      last = i + 1;
    }
  }
  return shellHasFileExtension(pPath + last, len - last);
}

// Is the target token the last thing in the statement, ignoring trailing
// blanks, an optional ';' and trailing SQL comments? A `>>` in the middle of a
// statement is the SQL shift operator, e.g. `select (a >> b) from t` or
// `select a >> b + 1`.
static bool shellIsTrailingToken(const char *pTarget, size_t len) {
  const char *p = pTarget + len;
  for (;;) {
    while (*p == ' ' || *p == '\t') {
      ++p;
    }
    if (*p == ';') {
      ++p;
      continue;
    }
    if (p[0] == '-' && p[1] == '-') {
      return true;  // a line comment runs to the end of the statement
    }
    if (p[0] == '/' && p[1] == '*') {
      const char *end = strstr(p + 2, "*/");
      if (end == NULL) {
        return true;
      }
      p = end + 2;
      continue;
    }
    return *p == '\0';
  }
}

// Does the quoted target start like a number, i.e. is it a SQL string operand
// such as `select 8 >> '2'`?
static bool shellIsNumericStart(const char *pText, size_t len) {
  size_t i = 0;
  if (pText[0] == '+' || pText[0] == '-') {
    ++i;
  }
  if (i >= len) {
    return false;
  }
  if (pText[i] >= '0' && pText[i] <= '9') {
    return true;
  }
  return pText[i] == '.' && i + 1 < len && pText[i + 1] >= '0' && pText[i + 1] <= '9';
}

// `>>` is both the shell's output redirection and the SQL right shift operator.
// The target is treated as a file only when it is the last token of the
// statement and is either a quoted non-numeric name or looks like a file path
// (see shellLooksLikeFileName), so that `select 4 >> 2`, `select a >> b`,
// `select a >> b/2` and `select (a >> b) from t` are still sent to the server
// as SQL. Shifting by a trailing operand that looks like a file name
// (`order by a >> t.col`) can be kept as SQL by parenthesizing it
// (`a >> (t.col)`); redirecting to a file without an extension requires a
// quoted name or an explicit path such as `>> ./out`.
static bool shellIsRedirectTarget(const char *pTarget) {
  size_t len = shellTokenLen(pTarget);
  if (len == 0 || !shellIsTrailingToken(pTarget, len)) {
    return false;
  }

  char quote = pTarget[0];
  if (quote == '\'' || quote == '"') {
    if (len < 2 || pTarget[len - 1] != quote) {
      return false;
    }
    const char *pName = pTarget + 1;
    size_t nameLen = len - 2;
    // A quoted number is a SQL string operand (`select 8 >> '2'`), while any
    // other quoted text, including a quoted name with a file extension that
    // starts with a digit (`'2.csv'`), is a file name. This keeps the
    // documented `>> 'out.csv'` form working.
    return nameLen > 0 &&
           (!shellIsNumericStart(pName, nameLen) || shellHasFileExtension(pName, nameLen));
  }
  if (quote == '`') {
    // Back quotes delimit a SQL identifier, never a file name.
    return false;
  }
  return shellLooksLikeFileName(pTarget, len);
}

static char *shellFindRedirect(char *command) {
  char quote = '\0';
  for (char *p = command; *p != '\0'; ++p) {
    if (quote != '\0') {
      if (*p == quote) {
        quote = '\0';
      }
      continue;
    }
    if (*p == '\'' || *p == '"' || *p == '`') {
      quote = *p;
      continue;
    }
    // A '>>' inside a SQL comment is not a shell redirect. A line comment runs
    // to the end of the command, so nothing after it can redirect either.
    if (p[0] == '-' && p[1] == '-') {
      return NULL;
    }
    if (p[0] == '/' && p[1] == '*') {
      char *end = strstr(p + 2, "*/");
      if (end == NULL) {
        return NULL;
      }
      p = end + 1;
      continue;
    }
    if (p[0] == '>' && p[1] == '>') {
      char *pTarget = p + 2;
      while (*pTarget == ' ' || *pTarget == '\t') {
        ++pTarget;
      }
      if (shellIsRedirectTarget(pTarget)) {
        return p;
      }
      ++p;
    }
  }
  return NULL;
}

void shellRunSingleCommandImp(char *command) {
  int64_t st, et;
  char   *sptr = NULL;
  char   *cptr = NULL;
  char   *fname = NULL;
  bool    printMode = false;

  if ((sptr = shellFindRedirect(command)) != NULL) {
    fname = sptr + 2;
    while (*fname == ' ') fname++;
    *sptr = '\0';

    cptr = strstr(fname, ";");
    if (cptr != NULL) {
      *cptr = '\0';
    }
  }

  if ((sptr = strendG(command)) != NULL) {
    *sptr = '\0';
    printMode = true;  // When output to a file, the switch does not work.
  }

  st = taosGetTimestampUs();

  TAOS_RES *pSql = taos_query(shell.conn, command);
  if (taos_errno(pSql)) {
    shellPrintError(pSql, st);
    return;
  }

  if (shellRegexMatch(command, "^[[:space:]]*use[[:space:]]+[a-zA-Z0-9_]+[[:space:]]*;?[[:space:]]*$", REG_EXTENDED | REG_ICASE)) {
    (void)printf("Database changed.\r\n\r\n");

    // call back auto tab module
    callbackAutoTab(command, pSql, true);

    taos_free_result(pSql);

    return;
  }

  // pre string
  char *pre = "Query OK";
  if (shellRegexMatch(command, "^[[:space:]]*delete[[:space:]]+from[[:space:]]*.*", REG_EXTENDED | REG_ICASE)) {
    pre = "Delete OK";
  } else if (shellRegexMatch(command, "^[[:space:]]*insert[[:space:]]+into[[:space:]]*.*", REG_EXTENDED | REG_ICASE)) {
    pre = "Insert OK";
  } else if (shellRegexMatch(command, "^[[:space:]]*create[[:space:]]*.*", REG_EXTENDED | REG_ICASE)) {
    pre = "Create OK";
  } else if (shellRegexMatch(command, "^[[:space:]]*drop[[:space:]]*.*", REG_EXTENDED | REG_ICASE)) {
    pre = "Drop OK";
  }

  TAOS_FIELD *pFields = taos_fetch_fields(pSql);
  if (pFields != NULL) {  // select and show kinds of commands
    int32_t error_no = 0;

    int64_t numOfRows = shellDumpResult(pSql, fname, &error_no, printMode, command);
    if (numOfRows < 0) {
      taos_free_result(pSql);
      return;
    }

    et = taosGetTimestampUs();
    if (error_no == 0) {
      (void)printf("Query OK, %" PRId64 " row(s) in set (%.6fs)\r\n", numOfRows, (et - st) / 1E6);
    } else {
      (void)printf("Query interrupted (%s), %" PRId64 " row(s) in set (%.6fs)\r\n", tstrerror(error_no), numOfRows,
             (et - st) / 1E6);
    }
    taos_free_result(pSql);
  } else {
    int64_t num_rows_affacted = taos_affected_rows64(pSql);
    taos_free_result(pSql);
    et = taosGetTimestampUs();
    (void)printf("%s, %" PRId64 " row(s) affected (%.6fs)\r\n", pre, num_rows_affacted, (et - st) / 1E6);

    // call auto tab
    callbackAutoTab(command, NULL, false);
  }

  (void)printf("\r\n");
}

static int32_t shellColumnPrecision(const tsDumpInfo *info, int32_t col) {
  return info->extendedFields != NULL ? info->extendedFields[col].precision
                                     : info->resultPrecision;
}

char *shellFormatTimestamp(char *buf, int32_t bufSize, int64_t val, int32_t precision, timezone_t tz) {
  if (shell.args.is_raw_time) {
    (void)sprintf(buf, "%" PRId64, val);
    return buf;
  }

  time_t  tt;
  int32_t ms = 0;
  if (precision == TSDB_TIME_PRECISION_NANO) {
    tt = (time_t)(val / 1000000000);
    ms = val % 1000000000;
  } else if (precision == TSDB_TIME_PRECISION_MICRO) {
    tt = (time_t)(val / 1000000);
    ms = val % 1000000;
  } else {
    tt = (time_t)(val / 1000);
    ms = val % 1000;
  }

  if (tt <= 0 && ms < 0) {
    tt--;
    if (precision == TSDB_TIME_PRECISION_NANO) {
      ms += 1000000000;
    } else if (precision == TSDB_TIME_PRECISION_MICRO) {
      ms += 1000000;
    } else {
      ms += 1000;
    }
  }

  struct tm ptm = {0};
  if (taosLocalTime(&tt, &ptm, buf, bufSize, tz) == NULL) {
    return buf;
  }
  size_t pos = strftime(buf, 35, "%Y-%m-%d %H:%M:%S", &ptm);

  if (precision == TSDB_TIME_PRECISION_NANO) {
    (void)sprintf(buf + pos, ".%09d", ms);
  } else if (precision == TSDB_TIME_PRECISION_MICRO) {
    (void)sprintf(buf + pos, ".%06d", ms);
  } else {
    (void)sprintf(buf + pos, ".%03d", ms);
  }

  return buf;
}

char *shellDumpHexValue(char *buf, const char *val, int32_t length) {
  for (int32_t i = 0; i < length; i++) {
    (void)sprintf(buf + (i * 2), "%02X", (unsigned char)val[i]);
  }
  buf[length * 2] = 0;

  return buf;
}

void shellDumpFieldToFile(TdFilePtr pFile, const char *val, TAOS_FIELD *field,
                          int32_t length, int32_t precision, timezone_t tz) {
  if (val == NULL) {
    taosFprintfFile(pFile, "NULL");
    return;
  }

  char    quotationStr[2] = {'"', 0};
  int32_t width;

  int n = 0;
#define LENGTH 64
  char buf[LENGTH] = {0};
  switch (field->type) {
    case TSDB_DATA_TYPE_BOOL:
      taosFprintfFile(pFile, "%d", ((((int32_t)(*((char *)val))) == 1) ? 1 : 0));
      break;
    case TSDB_DATA_TYPE_TINYINT:
      taosFprintfFile(pFile, "%d", *((int8_t *)val));
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      taosFprintfFile(pFile, "%u", *((uint8_t *)val));
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      taosFprintfFile(pFile, "%d", *((int16_t *)val));
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      taosFprintfFile(pFile, "%u", *((uint16_t *)val));
      break;
    case TSDB_DATA_TYPE_INT:
      taosFprintfFile(pFile, "%d", *((int32_t *)val));
      break;
    case TSDB_DATA_TYPE_UINT:
      taosFprintfFile(pFile, "%u", *((uint32_t *)val));
      break;
    case TSDB_DATA_TYPE_BIGINT:
      taosFprintfFile(pFile, "%" PRId64, *((int64_t *)val));
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      taosFprintfFile(pFile, "%" PRIu64, *((uint64_t *)val));
      break;
    case TSDB_DATA_TYPE_FLOAT:
      width = SHELL_FLOAT_WIDTH;
      if (tsEnableScience) {
        taosFprintfFile(pFile, "%*.7e", width, GET_FLOAT_VAL(val));
      } else {
        n = tsnprintf(buf, LENGTH, "%*.7f", width, GET_FLOAT_VAL(val));
        if (n > SHELL_FLOAT_WIDTH) {
          taosFprintfFile(pFile, "%*.7e", width, GET_FLOAT_VAL(val));
        } else {
          taosFprintfFile(pFile, "%s", buf);
        }
      }
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      width = SHELL_DOUBLE_WIDTH;
      if (tsEnableScience) {
        (void)snprintf(buf, LENGTH, "%*.15e", width, GET_DOUBLE_VAL(val));
        taosFprintfFile(pFile, "%s", buf);
      } else {
        n = tsnprintf(buf, LENGTH, "%*.15f", width, GET_DOUBLE_VAL(val));
        if (n > SHELL_DOUBLE_WIDTH) {
          taosFprintfFile(pFile, "%*.15e", width, GET_DOUBLE_VAL(val));
        } else {
          taosFprintfFile(pFile, "%s", buf);
        }
      }
      break;
    case TSDB_DATA_TYPE_BINARY:
      if (shell.args.is_binary_as_hex && shellHasBinaryNonPrintable(val, length)) {
        char *tmp = shellAllocHexString(val, length);
        if (tmp == NULL) break;
        taosFprintfFile(pFile, "%s%s%s", quotationStr, tmp, quotationStr);
        taosMemoryFree(tmp);
        break;
      }
      /* falls through */ // printable binary handled as NCHAR/JSON
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_JSON: {
      int32_t bufIndex = 0;
      char   *tmp = (char *)taosMemoryCalloc(length * 2 + 1, 1);
      if (tmp == NULL) break;
      for (int32_t i = 0; i < length; i++) {
        tmp[bufIndex] = val[i];
        bufIndex++;
        if (val[i] == '\"') {
          tmp[bufIndex] = val[i];
          bufIndex++;
        }
      }
      tmp[bufIndex] = 0;

      taosFprintfFile(pFile, "%s%s%s", quotationStr, tmp, quotationStr);
      taosMemoryFree(tmp);
    } break;
    case TSDB_DATA_TYPE_VARBINARY: {
      void    *tmp = NULL;
      uint32_t size = 0;
      if (taosAscii2Hex(val, length, &tmp, &size) < 0) {
        break;
      }
      taosFprintfFile(pFile, "%s%s%s", quotationStr, tmp, quotationStr);
      taosMemoryFree(tmp);
      break;
    }
    case TSDB_DATA_TYPE_GEOMETRY: {
      char *tmp = (char *)taosMemoryCalloc(length * 2 + 1, 1);
      if (tmp == NULL) break;
      shellDumpHexValue(tmp, val, length);
      taosFprintfFile(pFile, "%s", tmp);
      taosMemoryFree(tmp);
      break;
    }
    case TSDB_DATA_TYPE_TIMESTAMP:
      shellFormatTimestamp(buf, sizeof(buf), *(int64_t *)val, precision, tz);
      taosFprintfFile(pFile, "%s%s%s", quotationStr, buf, quotationStr);
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_DECIMAL:
      taosFprintfFile(pFile, "%s", val);
      break;
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB: {
      int32_t bufIndex = 0;
      char   *tmp = NULL;

      if (shell.args.is_binary_as_hex || shellBlobHasNonPrintable(val, length)) {
        void    *data = NULL;
        uint32_t size = 0;
        if (taosAscii2Hex(val, length, &data, &size) < 0) {
          break;
        }
        taosFprintfFile(pFile, "%s%s%s", quotationStr, data, quotationStr);
        taosMemoryFree(data);
        break;
      }

      // Printable BLOB (e.g. SHOW XNODE TASKS parser / SHOW XNODE JOBS config) is
      // emitted as text with the same CSV quoting as NCHAR/JSON below.
      tmp = (char *)taosMemoryCalloc(length * 2 + 1, 1);
      if (tmp == NULL) break;
      for (int32_t i = 0; i < length; i++) {
        tmp[bufIndex] = val[i];
        bufIndex++;
        if (val[i] == '\"') {
          tmp[bufIndex] = val[i];
          bufIndex++;
        }
      }
      tmp[bufIndex] = 0;

      taosFprintfFile(pFile, "%s%s%s", quotationStr, tmp, quotationStr);
      taosMemoryFree(tmp);
      break;
    }
    default:
      break;
  }
}

int64_t shellDumpResultToFile(const char *fname, TAOS_RES *tres,
                             const tsDumpInfo *info) {
  char fullname[PATH_MAX] = {0};
  if (taosExpandDir(fname, fullname, PATH_MAX) != 0) {
    tstrncpy(fullname, fname, PATH_MAX);
  }

  TAOS_ROW row = taos_fetch_row(tres);
  if (row == NULL) {
    return 0;
  }

  TdFilePtr pFile = taosOpenFile(fullname, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_STREAM);
  if (pFile == NULL) {
    (void)fprintf(stderr, "failed to open file: %s\r\n", fullname);
    return -1;
  }

  for (int32_t col = 0; col < info->numFields; col++) {
    if (col > 0) {
      taosFprintfFile(pFile, ",");
    }
    taosFprintfFile(pFile, "%s", info->fields[col].name);
  }
  taosFprintfFile(pFile, "\r\n");

  int64_t numOfRows = 0;
  do {
    int32_t *length = taos_fetch_lengths(tres);
    for (int32_t i = 0; i < info->numFields; i++) {
      if (i > 0) {
        taosFprintfFile(pFile, ",");
      }
      int32_t precision = shellColumnPrecision(info, i);
      shellDumpFieldToFile(pFile, (const char *)row[i], info->fields + i,
                           length[i], precision, info->tz);
    }
    taosFprintfFile(pFile, "\r\n");

    numOfRows++;
    row = taos_fetch_row(tres);
  } while (row != NULL);

  taosCloseFile(&pFile);

  return numOfRows;
}

// Shared non-printable detection for binary-ish display decisions. allowWhitespace
// tolerates the whitespace chars that occur in display text (SHOW CREATE of virtual
// super tables embeds '\n' between clauses); any other control byte or invalid
// multibyte sequence still reports non-printable (callers route such values to hex).
static bool shellHasNonPrintableImpl(const char *val, int32_t length, bool allowWhitespace) {
  for (int32_t i = 0; i < length; i++) {
    unsigned char c = (unsigned char)val[i];

    if (c == 0x7F || (c < 0x20 && !(allowWhitespace && (c == '\n' || c == '\r' || c == '\t')))) {
      return true;
    }
  }

  int32_t pos = 0;
  while (pos < length) {
    TdWchar wc;
    int32_t remain = length - pos;
    int32_t bytes = taosMbToWchar(&wc, val + pos, TMIN(MB_CUR_MAX, remain));
    if (bytes <= 0) {
      return true;
    }

    if (wc == 0x7F || (wc >= 0x80 && wc <= 0x9F)) {
      return true;
    }

    // wcwidth() returns -1 for control chars, including the whitespace bytes that
    // allowWhitespace exempts — skip those here too, mirroring shellPrintNChar
    // (which special-cases '\t'/'\n'/'\r' before taking the width), or DDL text
    // embedding '\n' would still be routed to hex output.
    if (taosWcharWidth(wc) <= 0 && !(allowWhitespace && (wc == '\n' || wc == '\r' || wc == '\t'))) {
      return true;
    }

    pos += bytes;
  }

  return false;
}

static bool shellHasBinaryNonPrintable(const char *val, int32_t length) {
  return shellHasNonPrintableImpl(val, length, false);
}

// BLOB values may hold display text (e.g. the DDL of SHOW CREATE TABLE, which may
// embed '\n'): tolerate whitespace, everything else keeps the hex representation.
static bool shellBlobHasNonPrintable(const char *val, int32_t length) {
  return shellHasNonPrintableImpl(val, length, true);
}

static void shellHexEncode(char *dst, const char *val, int32_t length) {
  static const char hexMap[] = "0123456789ABCDEF";

  for (int32_t i = 0; i < length; i++) {
    unsigned char c = (unsigned char)val[i];
    dst[i * 2] = hexMap[c >> 4];
    dst[i * 2 + 1] = hexMap[c & 0x0F];
  }

  dst[length * 2] = 0;
}

static char *shellAllocHexString(const char *val, int32_t length) {
  int32_t hexLen = 2 + length * 2;
  char   *hexBuf = (char *)taosMemoryCalloc(1, hexLen + 1);
  if (hexBuf == NULL) {
    return NULL;
  }

  hexBuf[0] = '0';
  hexBuf[1] = 'x';
  shellHexEncode(hexBuf + 2, val, length);
  return hexBuf;
}

static void shellPrintHex(const char *val, int32_t length, int32_t width) {
  char *hexBuf = shellAllocHexString(val, length);
  if (hexBuf == NULL) return;

  shellPrintString(hexBuf, width > 0 ? width : 0);

  taosMemoryFree(hexBuf);
}

void shellPrintNChar(const char *str, int32_t length, int32_t width) {
  TdWchar tail[3];
  int32_t pos = 0, cols = 0, totalCols = 0, tailLen = 0;

  while (pos < length) {
    TdWchar wc;
    int32_t bytes = taosMbToWchar(&wc, str + pos, MB_CUR_MAX);
    if (bytes <= 0) {
      break;
    }

    if (pos + bytes > length) {
      break;
    }
    int w = 0;
    if (*(str + pos) == '\t' || *(str + pos) == '\n' || *(str + pos) == '\r') {
      w = bytes;
    } else {
      w = taosWcharWidth(wc);
    }
    pos += bytes;

    if (w <= 0) {
      continue;
    }

    if (width <= 0) {
      (void)printf("%lc", wc);
      continue;
    }

    totalCols += w;
    if (totalCols > width) {
      break;
    }
    if (totalCols <= (width - 3)) {
      (void)printf("%lc", wc);
      cols += w;
    } else {
      tail[tailLen] = wc;
      tailLen++;
    }
  }

  if (totalCols > width) {
    // width could be 1 or 2, so printf("...") cannot be used
    for (int32_t i = 0; i < 3; i++) {
      if (cols >= width) {
        break;
      }
      putchar('.');
      ++cols;
    }
  } else {
    for (int32_t i = 0; i < tailLen; i++) {
      (void)printf("%lc", tail[i]);
    }
    cols = totalCols;
  }

  for (; cols < width; cols++) {
    putchar(' ');
  }
}

void shellPrintString(const char *str, int32_t width) {
  int32_t len = strlen(str);

  if (width == 0) {
    (void)printf("%s", str);
  } else if (len > width) {
    if (width <= 3) {
      (void)printf("%.*s.", width - 1, str);
    } else {
      (void)printf("%.*s...", width - 3, str);
    }
  } else {
    (void)printf("%s%*.s", str, width - len, "");
  }
}

void shellPrintGeometry(const unsigned char *val, int32_t length, int32_t width) {
  if (length == 0) {  // empty value
    shellPrintString("", width);
    return;
  }

  int32_t code = TSDB_CODE_FAILED;

  code = initCtxAsText();
  if (code != TSDB_CODE_SUCCESS) {
    shellPrintString(getGeosErrMsg(code), width);
    return;
  }

  char *outputWKT = NULL;
  code = doAsText(val, length, &outputWKT);
  if (code != TSDB_CODE_SUCCESS) {
    shellPrintString(getGeosErrMsg(code), width);  // should NOT happen
    return;
  }

  shellPrintString(outputWKT, width);

  geosFreeBuffer(outputWKT);
}

void shellPrintField(const char *val, TAOS_FIELD *field, int32_t width,
                     int32_t length, int32_t precision, timezone_t tz) {
  if (val == NULL) {
    shellPrintString(TSDB_DATA_NULL_STR, width);
    return;
  }

  int n = 0;
#define LENGTH 64
  char buf[LENGTH] = {0};
  switch (field->type) {
    case TSDB_DATA_TYPE_BOOL:
      shellPrintString(((((int32_t)(*((char *)val))) == TSDB_FALSE) ? "false" : "true"), width);
      break;
    case TSDB_DATA_TYPE_TINYINT:
      (void)printf("%*d", width, *((int8_t *)val));
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      (void)printf("%*u", width, *((uint8_t *)val));
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      (void)printf("%*d", width, *((int16_t *)val));
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      (void)printf("%*u", width, *((uint16_t *)val));
      break;
    case TSDB_DATA_TYPE_INT:
      (void)printf("%*d", width, *((int32_t *)val));
      break;
    case TSDB_DATA_TYPE_UINT:
      (void)printf("%*u", width, *((uint32_t *)val));
      break;
    case TSDB_DATA_TYPE_BIGINT:
      (void)printf("%*" PRId64, width, taosGetInt64Aligned((int64_t *)val));
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      (void)printf("%*" PRIu64, width, taosGetUInt64Aligned((uint64_t *)val));
      break;
    case TSDB_DATA_TYPE_FLOAT:
      width = width >= LENGTH ? LENGTH - 1 : width;
      if (tsEnableScience) {
        (void)printf("%*.7e", width, taosGetFloatAligned((float *)val));
      } else {
        (void)snprintf(buf, LENGTH, "%*.*g", width, FLT_DIG, taosGetFloatAligned((float *)val));
        (void)printf("%s", buf);
      }
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      width = width >= LENGTH ? LENGTH - 1 : width;
      if (tsEnableScience) {
        (void)snprintf(buf, LENGTH, "%*.15e", width, taosGetDoubleAligned((double *)val));
        (void)printf("%s", buf);
      } else {
        (void)snprintf(buf, LENGTH, "%*.*g", width, DBL_DIG, taosGetDoubleAligned((double *)val));
        (void)printf("%*s", width, buf);
      }
      break;
    case TSDB_DATA_TYPE_VARBINARY: {
      void    *data = NULL;
      uint32_t size = 0;
      if (taosAscii2Hex(val, length, &data, &size) < 0) {
        break;
      }
      shellPrintNChar(data, size, width);
      taosMemoryFree(data);
      break;
    }
    case TSDB_DATA_TYPE_BINARY:
      if (shell.args.is_binary_as_hex && shellHasBinaryNonPrintable(val, length)) {
        shellPrintHex(val, length, width);
      } else {
        shellPrintNChar(val, length, width);
      }
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_JSON:
      shellPrintNChar(val, length, width);
      break;
    case TSDB_DATA_TYPE_GEOMETRY:
      shellPrintGeometry(val, length, width);
      break;
    case TSDB_DATA_TYPE_TIMESTAMP:
      shellFormatTimestamp(buf, sizeof(buf),
                           taosGetInt64Aligned((int64_t *)val), precision, tz);
      (void)printf("%s", buf);
      break;

    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB: {
      // Display text (e.g. the DDL of SHOW CREATE TABLE, which may embed '\n') is shown
      // as-is via the same shellPrintNChar path as VARCHAR/NCHAR, so embedded newlines
      // render exactly as they did when the DDL arrived as VARCHAR. Other binary content
      // keeps the pre-existing taosAscii2Hex ('\x'-prefixed) representation, consistent
      // with VARBINARY and the dump-to-file output. Unlike BINARY (where -H affects only
      // values containing non-printable bytes), -H forces hex even for display text, so
      // users keep the pre-BLOB-text always-hex view for byte-level inspection of
      // printable BLOBs.
      if (!shell.args.is_binary_as_hex && !shellBlobHasNonPrintable(val, length)) {
        shellPrintNChar(val, length, width);
        break;
      }
      void    *data = NULL;
      uint32_t size = 0;
      if (taosAscii2Hex(val, length, &data, &size) < 0) {
        break;
      }
      shellPrintNChar(data, size, width);
      taosMemoryFree(data);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL:
    case TSDB_DATA_TYPE_DECIMAL64:
      (void)printf("%*s", width, val);
    default:
      break;
  }
}

// show whole result for this query return true, like limit or describe
bool shellIsShowWhole(const char *sql) {
  // limit
  char * p = taosStrCaseStr(sql, " limit ");
  if (p != NULL) {
    // except subquery, like "select * from (select * from t limit 10) limit 3", only the last limit is valid
    char * p1 = taosStrCaseStr(p + 7, ")");
    if (p1 == NULL) {
      return true;
    }
    if (taosStrCaseStr(p1 + 1, " limit ")) {
      return true;
    }
  }
  // describe
  if (taosStrCaseStr(sql, "describe ") != NULL) {
    return true;
  }
  // desc
  if (taosStrCaseStr(sql, "desc ") != NULL) {
    return true;
  }
  // show
  if (taosStrCaseStr(sql, "show ") != NULL) {
    return true;
  }
  // explain
  if (taosStrCaseStr(sql, "explain ") != NULL) {
    return true;
  }

  return false;
}

bool shellIsShowQuery(const char *sql) {
  // todo refactor
  if (taosStrCaseStr(sql, "show ") != NULL) {
    return true;
  }

  return false;
}

static void init_dump_info(tsDumpInfo *dump_info, const char *sql,
                           bool vertical) {
  dump_info->sql = sql;
  dump_info->vertical = vertical;
  tsem_init(&dump_info->sem, 0, 0);
  dump_info->numOfAllRows = 0;

  dump_info->resShowMaxNum = UINT64_MAX;

  if (shell.args.commands == NULL && shell.args.file[0] == 0 && !shellIsShowWhole(dump_info->sql)) {
    dump_info->resShowMaxNum = SHELL_DEFAULT_RES_SHOW_NUM;
  }

  if (vertical) {
    dump_info->maxColNameLen = 0;
    for (int32_t col = 0; col < dump_info->numFields; col++) {
      int32_t len = (int32_t)strlen(dump_info->fields[col].name);
      if (len > dump_info->maxColNameLen) {
        dump_info->maxColNameLen = len;
      }
    }
  } else {
    for (int32_t col = 0; col < dump_info->numFields; col++) {
      int32_t precision = shellColumnPrecision(dump_info, col);
      dump_info->width[col] = shellCalcColWidth(dump_info->fields + col,
                                               precision);
    }
    // set an appropriate width for token and totp_secret display
    if (shellRegexMatch(sql, "^[\t ]*create[ \t]+token[ \t]+.*", REG_EXTENDED | REG_ICASE)) {
      dump_info->width[0] = TMAX(dump_info->width[0], SHELL_SHOW_TOKEN_DISPLAY_WIDTH);
    } else if (shellRegexMatch(sql, "^[\t ]*create[ \t]+totp_secret[ \t]+.*", REG_EXTENDED | REG_ICASE)) {
      dump_info->width[0] = TMAX(dump_info->width[0], SHELL_SHOW_TOTP_SECRET_DISPLAY_WIDTH);
    }
  }
}

void shellVerticalPrintResult(TAOS_RES *tres, tsDumpInfo *dump_info) {
  TAOS_ROW row = taos_fetch_row(tres);
  if (row == NULL) {
    (void)printf("\033[31mtaos_fetch_row failed.\033[0m\n");
    return;
  }

  int64_t numOfPintRows = dump_info->numOfAllRows;
  int     numOfPrintRowsThisOne = 0;

  while (row != NULL) {
    (void)printf("*************************** %" PRId64 ".row ***************************\r\n", numOfPintRows + 1);

    int32_t *length = taos_fetch_lengths(tres);

    for (int32_t i = 0; i < dump_info->numFields; i++) {
      TAOS_FIELD *field = dump_info->fields + i;

      // as in shellPrintHeader(), the column name is server supplied
      char    name[sizeof(field->name)] = {0};
      tstrncpy(name, field->name, sizeof(name));
      shellStripControlChars(name);

      int32_t padding = (int32_t)(dump_info->maxColNameLen - strlen(name));
      (void)printf("%*.s%s: ", padding, " ", name);

      int32_t precision = shellColumnPrecision(dump_info, i);
      shellPrintField((const char *)row[i], field, 0, length[i], precision,
                      dump_info->tz);
      putchar('\r');
      putchar('\n');
    }

    numOfPintRows++;
    numOfPrintRowsThisOne++;

    if (numOfPintRows == dump_info->resShowMaxNum) {
      (void)printf("\r\n");
      (void)printf(" Notice: The result shows only the first %d rows.\r\n", SHELL_DEFAULT_RES_SHOW_NUM);
      (void)printf("         You can use the `LIMIT` clause to get fewer result to show.\r\n");
      (void)printf("           Or use '>> <file>' to redirect the result to a file, e.g. '>> ./out'.\r\n");
      (void)printf("\r\n");
      (void)printf("         You can use Ctrl+C to stop the underway fetching.\r\n");
      (void)printf("\r\n");
      return;
    }

    if (numOfPrintRowsThisOne == dump_info->numOfRows) {
      return;
    }

    row = taos_fetch_row(tres);
  }
  return;
}

int32_t shellCalcColWidth(TAOS_FIELD *field, int32_t precision) {
  int32_t width = (int32_t)strlen(field->name);

  switch (field->type) {
    case TSDB_DATA_TYPE_NULL:
      return TMAX(4, width);  // null
    case TSDB_DATA_TYPE_BOOL:
      return TMAX(5, width);  // 'false'

    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_UTINYINT:
      return TMAX(4, width);  // '-127'

    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_USMALLINT:
      return TMAX(6, width);  // '-32767'

    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_UINT:
      return TMAX(11, width);  // '-2147483648'

    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return TMAX(21, width);  // '-9223372036854775807'

    case TSDB_DATA_TYPE_FLOAT:
      return TMAX(SHELL_FLOAT_WIDTH, width);

    case TSDB_DATA_TYPE_DOUBLE:
      return TMAX(SHELL_DOUBLE_WIDTH, width);

    case TSDB_DATA_TYPE_BINARY:
    case TSDB_DATA_TYPE_GEOMETRY:
      if (field->bytes > shell.args.displayWidth) {
        return TMAX(shell.args.displayWidth, width);
      } else {
        return TMAX(field->bytes + 2, width);
      }
    case TSDB_DATA_TYPE_VARBINARY: {
      int32_t bytes = field->bytes * 2 + 2;
      if (bytes > shell.args.displayWidth) {
        return TMAX(shell.args.displayWidth, width);
      } else {
        return TMAX(bytes + 2, width);
      }
    }
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_JSON: {
      uint16_t bytes = field->bytes * TSDB_NCHAR_SIZE;
      if (bytes > shell.args.displayWidth) {
        return TMAX(shell.args.displayWidth, width);
      } else {
        return TMAX(bytes + 2, width);
      }
    }

    case TSDB_DATA_TYPE_TIMESTAMP:
      if (shell.args.is_raw_time) {
        return TMAX(14, width);
      }
      if (precision == TSDB_TIME_PRECISION_NANO) {
        return TMAX(29, width);
      } else if (precision == TSDB_TIME_PRECISION_MICRO) {
        return TMAX(26, width);  // '2020-01-01 00:00:00.000000'
      } else {
        return TMAX(23, width);  // '2020-01-01 00:00:00.000'
      }
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB: {
      int32_t bytes = TSDB_MAX_BLOB_LEN;
      if (bytes > shell.args.displayWidth) {
        return TMAX(shell.args.displayWidth, width);
      } else {
        return TMAX(bytes + 2, width);
      }
    } break;

    case TSDB_DATA_TYPE_DECIMAL64:
      return TMAX(width, 20);
    case TSDB_DATA_TYPE_DECIMAL:
      return TMAX(width, 40);
    default:
      ASSERT(false);
  }

  return 0;
}

void shellPrintHeader(TAOS_FIELD *fields, int32_t *width, int32_t num_fields) {
  int32_t rowWidth = 0;
  for (int32_t col = 0; col < num_fields; col++) {
    TAOS_FIELD *field = fields + col;
    // the column name is copied verbatim from the server schema, so control
    // characters must be stripped before it reaches the terminal
    char    name[sizeof(field->name)] = {0};
    tstrncpy(name, field->name, sizeof(name));
    shellStripControlChars(name);

    int32_t     padding = (int32_t)(width[col] - strlen(name));
    int32_t     left = padding / 2;
    (void)printf(" %*.s%s%*.s |", left, " ", name, padding - left, " ");
    rowWidth += width[col] + 3;
  }

  putchar('\r');
  putchar('\n');
  for (int32_t i = 0; i < rowWidth; i++) {
    putchar('=');
  }
  putchar('\r');
  putchar('\n');
}

void shellHorizontalPrintResult(TAOS_RES *tres, tsDumpInfo *dump_info) {
  TAOS_ROW row = taos_fetch_row(tres);
  if (row == NULL) {
    (void)printf("\033[31mtaos_fetch_row failed.\033[0m\n");
    return;
  }

  int64_t numOfPintRows = dump_info->numOfAllRows;
  int     numOfPrintRowsThisOne = 0;
  if (numOfPintRows == 0) {
    shellPrintHeader(dump_info->fields, dump_info->width, dump_info->numFields);
  }

  while (row != NULL) {
    int32_t *length = taos_fetch_lengths(tres);
    for (int32_t i = 0; i < dump_info->numFields; i++) {
      int32_t precision = shellColumnPrecision(dump_info, i);
      putchar(' ');
      shellPrintField((const char *)row[i], dump_info->fields + i,
                      dump_info->width[i], length[i], precision,
                      dump_info->tz);
      putchar(' ');
      putchar('|');
    }
    putchar('\r');
    putchar('\n');

    numOfPintRows++;
    numOfPrintRowsThisOne++;

    if (numOfPintRows == dump_info->resShowMaxNum) {
      (void)printf("\r\n");
      (void)printf(" Notice: The result shows only the first %d rows.\r\n", SHELL_DEFAULT_RES_SHOW_NUM);
      if (shellIsShowQuery(dump_info->sql)) {
        (void)printf("         You can use '>> <file>' to redirect the result to a file, e.g. '>> ./out'.\r\n");
      } else {
        (void)printf("         You can use the `LIMIT` clause to get fewer result to show.\r\n");
        (void)printf("           Or use '>> <file>' to redirect the result to a file, e.g. '>> ./out'.\r\n");
      }
      (void)printf("\r\n");
      (void)printf("         You can use Ctrl+C to stop the underway fetching.\r\n");
      (void)printf("\r\n");
      return;
    }

    if (numOfPrintRowsThisOne == dump_info->numOfRows) {
      return;
    }

    row = taos_fetch_row(tres);
  }
  return;
}

void shellDumpResultCallback(void *param, TAOS_RES *tres, int num_of_rows) {
  tsDumpInfo *dump_info = (tsDumpInfo *)param;
  if (num_of_rows > 0) {
    dump_info->numOfRows = num_of_rows;
    if (dump_info->numOfAllRows < dump_info->resShowMaxNum) {
      if (dump_info->vertical) {
        shellVerticalPrintResult(tres, dump_info);
      } else {
        shellHorizontalPrintResult(tres, dump_info);
      }
    }
    dump_info->numOfAllRows += num_of_rows;
    if (!shellCmdkilled) {
      taos_fetch_rows_a(tres, shellDumpResultCallback, param);
    } else {
      tsem_post(&dump_info->sem);
    }
  } else {
    if (num_of_rows < 0 && num_of_rows != (int32_t)(TSDB_CODE_TSC_QUERY_KILLED)) {
      uError("async retrieve failed, code: 0x%08X, %s", (uint32_t)num_of_rows, tstrerror(num_of_rows));
    }
    tsem_post(&dump_info->sem);
  }
}

int64_t shellDumpResult(TAOS_RES *tres, char *fname, int32_t *error_no, bool vertical, const char *sql) {
  tsDumpInfo info = {
      .numFields = taos_num_fields(tres),
      .fields = taos_fetch_fields(tres),
      .extendedFields = taos_fetch_fields_e(tres),
      .tz = (timezone_t)taos_get_result_tz(tres),
  };
  if (info.extendedFields == NULL) {
    info.resultPrecision = taos_result_precision(tres);
  } else {
    for (int32_t col = 0; col < info.numFields; col++) {
      if (info.fields[col].type == TSDB_DATA_TYPE_TIMESTAMP &&
          (info.extendedFields[col].type != TSDB_DATA_TYPE_TIMESTAMP ||
           info.extendedFields[col].precision > TSDB_TIME_PRECISION_NANO)) {
        (void)fprintf(stderr, "Invalid timestamp precision for column %s.\n",
                      info.fields[col].name);
        return -1;
      }
    }
  }

  int64_t num_of_rows = 0;
  if (fname != NULL) {
    num_of_rows = shellDumpResultToFile(fname, tres, &info);
  } else if (!shellCmdkilled) {
    init_dump_info(&info, sql, vertical);
    taos_fetch_rows_a(tres, shellDumpResultCallback, &info);
    tsem_wait(&info.sem);
    num_of_rows = info.numOfAllRows;
  }

  *error_no = shellCmdkilled ? TSDB_CODE_TSC_QUERY_KILLED : taos_errno(tres);
  return num_of_rows;
}

/*
 * The history file holds every command line typed by the operator, so it is
 * created with owner only permissions (fopen would otherwise apply the process
 * umask, 0644 on most systems) and a file left behind with looser permissions by
 * an older version of the shell is tightened as well.
 */
static TdFilePtr shellOpenHistoryFile(const char *path, int32_t tdFileOptions) {
  int32_t   oldUmask = taosUmaskFile(0077);
  TdFilePtr pFile = taosOpenFile(path, tdFileOptions);
  taosUmaskFile(oldUmask);

#ifndef WINDOWS
  if (pFile != NULL && chmod(path, S_IRUSR | S_IWUSR) != 0) {
    uWarn("failed to change mode of history file %s to 0600, errno:%d", path, errno);
  }
#endif

  return pFile;
}

void shellReadHistory() {
  SShellHistory *pHistory = &shell.history;
  TdFilePtr      pFile = shellOpenHistoryFile(pHistory->file, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) return;

  char   *line = taosMemoryMalloc(tsMaxSQLLength + 1);
  int32_t read_size = 0;
  while ((read_size = taosGetsFile(pFile, tsMaxSQLLength, line)) > 0) {
    line[read_size - 1] = '\0';
    taosMemoryFree(pHistory->hist[pHistory->hend]);
    pHistory->hist[pHistory->hend] = taosStrdup(line);

    pHistory->hend = (pHistory->hend + 1) % SHELL_MAX_HISTORY_SIZE;

    if (pHistory->hend == pHistory->hstart) {
      pHistory->hstart = (pHistory->hstart + 1) % SHELL_MAX_HISTORY_SIZE;
    }
  }

  taosMemoryFreeClear(line);
  taosCloseFile(&pFile);
  int64_t file_size;
  if (taosStatFile(pHistory->file, &file_size, NULL, NULL) == 0 && file_size > SHELL_MAX_COMMAND_SIZE) {
    TdFilePtr pFile = shellOpenHistoryFile(pHistory->file, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_STREAM | TD_FILE_TRUNC);
    if (pFile == NULL) return;
    int32_t endIndex = pHistory->hstart;
    if (endIndex != 0) {
      endIndex = pHistory->hend;
    }
    for (int32_t i = (pHistory->hend + SHELL_MAX_HISTORY_SIZE - 1) % SHELL_MAX_HISTORY_SIZE; i != endIndex;) {
      taosFprintfFile(pFile, "%s\n", pHistory->hist[i]);
      i = (i + SHELL_MAX_HISTORY_SIZE - 1) % SHELL_MAX_HISTORY_SIZE;
    }
    taosFprintfFile(pFile, "%s\n", pHistory->hist[endIndex]);

    /* coverity[+retval] */
    taosFsyncFile(pFile);
    taosCloseFile(&pFile);
  }
  pHistory->hstart = pHistory->hend;
}

void shellWriteHistory() {
  SShellHistory *pHistory = &shell.history;
  if (pHistory->hend == pHistory->hstart) return;
  TdFilePtr pFile = shellOpenHistoryFile(pHistory->file, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_STREAM | TD_FILE_APPEND);
  if (pFile == NULL) return;

  for (int32_t i = pHistory->hstart; i != pHistory->hend;) {
    if (pHistory->hist[i] != NULL) {
      taosFprintfFile(pFile, "%s\n", pHistory->hist[i]);
      taosMemoryFree(pHistory->hist[i]);
      pHistory->hist[i] = NULL;
    }
    i = (i + 1) % SHELL_MAX_HISTORY_SIZE;
  }
  taosCloseFile(&pFile);
}

void shellCleanupHistory() {
  SShellHistory *pHistory = &shell.history;
  for (int32_t i = 0; i < SHELL_MAX_HISTORY_SIZE; ++i) {
    if (pHistory->hist[i] != NULL) {
      taosMemoryFree(pHistory->hist[i]);
      pHistory->hist[i] = NULL;
    }
  }
}

void shellPrintError(TAOS_RES *tres, int64_t st) {
  int code = taos_errno(tres);
  int64_t et = taosGetTimestampUs();

  // the error text may originate from the server response, strip control
  // characters so that it cannot carry terminal escape sequences
  char errInfo[1024] = {0};
  tstrncpy(errInfo, taos_errstr(tres), sizeof(errInfo));
  shellStripControlChars(errInfo);

  (void)printf("\r\nDB error: %s [0x%08X] (%.6fs)\r\n", errInfo, code, (et - st) / 1E6);
  taos_free_result(tres);

  // tip
  if (code == TSDB_CODE_MND_USER_PASSWORD_EXPIRED) {
    (void)fprintf(stdout, "******************** TIPS ********************\n");
    (void)fprintf(stdout, "Please reset your password using the `ALTER USER <user_name> PASS 'new_password'` command.\n");
    (void)fprintf(stdout, "**********************************************\n");
  }
}

bool shellIsCommentLine(char *line) {
  if (line == NULL) return true;
  return shellRegexMatch(line, "^[[:space:]]*#.*", REG_EXTENDED);
}

void shellSourceFile(const char *file) {
  int32_t read_len = 0;
  char   *cmd = taosMemoryCalloc(1, tsMaxSQLLength + 1);
  size_t  cmd_len = 0;
  char    fullname[PATH_MAX] = {0};
  char    sourceFileCommand[PATH_MAX + 8] = {0};

  if (taosExpandDir(file, fullname, PATH_MAX) != 0) {
    tstrncpy(fullname, file, PATH_MAX);
  }

  (void)sprintf(sourceFileCommand, "source %s;", fullname);
  shellRecordCommandToHistory(sourceFileCommand);

  TdFilePtr pFile = taosOpenFile(fullname, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    (void)fprintf(stderr, "failed to open file %s\r\n", fullname);
    taosMemoryFree(cmd);
    return;
  }

  char *line = taosMemoryMalloc(tsMaxSQLLength + 1);
  while ((read_len = taosGetsFile(pFile, tsMaxSQLLength, line)) > 0) {
    if (cmd_len + read_len >= tsMaxSQLLength) {
      (void)printf("read command line too long over 1M, ignore this line. cmd_len = %d read_len=%d \n", (int32_t)cmd_len,
             read_len);
      cmd_len = 0;
      memset(line, 0, tsMaxSQLLength + 1);
      continue;
    }
    line[--read_len] = '\0';

    // Strip a trailing CR (CRLF line ending) before the backslash-continuation
    // check below: with CRLF input the line otherwise ends with '\r' after the
    // backslash, so "select 1 \" fails to be recognised as a continuation and
    // the backslash is submitted as a bogus token.
    if (read_len > 0 && line[read_len - 1] == '\r') {
      line[--read_len] = '\0';
    }

    if (read_len == 0 || shellIsCommentLine(line)) {  // line starts with #
      continue;
    }

    if (line[read_len - 1] == '\\') {
      line[read_len - 1] = ' ';
      memcpy(cmd + cmd_len, line, read_len);
      cmd_len += read_len;
      continue;
    }

    memcpy(cmd + cmd_len, line, read_len);
    (void)printf("%s%s\r\n", shell.info.promptHeader, cmd);
    shellRunCommand(cmd, false);
    memset(cmd, 0, tsMaxSQLLength);
    cmd_len = 0;
  }

  taosMemoryFree(cmd);
  taosMemoryFreeClear(line);
  taosCloseFile(&pFile);
}

/*
 * Copy one result cell into a fixed size buffer. Both the cell length and the
 * declared column width come from the server and are bounded only by
 * TSDB_MAX_BINARY_LEN, so the copy length has to be clamped to the destination
 * here; the buffer is always NUL terminated and a NULL cell yields an empty
 * string instead of dereferencing a NULL pointer.
 */
static void shellCopyResultCell(char *dst, int32_t dstSize, const char *src, int32_t srcLen) {
  dst[0] = 0;

  if (src == NULL || srcLen <= 0) {
    return;
  }

  int32_t copyLen = TMIN(srcLen, dstSize - 1);
  memcpy(dst, src, copyLen);
  dst[copyLen] = 0;
}

int32_t shellGetGrantInfo(char *buf, int32_t bufSize) {
  int32_t verType = TSDB_VERSION_UNKNOWN;
  char    sinfo[256] = {0};
  tstrncpy(sinfo, taos_get_server_info(shell.conn), sizeof(sinfo));
  strtok(sinfo, "\r\n");
  shellStripControlChars(sinfo);

#ifndef TD_ASTRA
  char sql[] = "show grants";

  TAOS_RES *tres = taos_query(shell.conn, sql);

  int32_t code = taos_errno(tres);
  if (code != TSDB_CODE_SUCCESS) {
    if (code != TSDB_CODE_OPS_NOT_SUPPORT && code != TSDB_CODE_MND_NO_RIGHTS &&
        code != TSDB_CODE_PAR_PERMISSION_DENIED) {
      (void)fprintf(stderr, "Failed to check Server Edition, Reason:0x%04x:%s\r\n\r\n", code, taos_errstr(tres));
    }
    taos_free_result(tres);
    return verType;
  }

  if (tres == NULL) {
    (void)fprintf(stderr, "\r\nGrant information is null.\r\n");
    exit(0);
  }

  // the reply is indexed up to the third column below, so fewer columns than the
  // ins_grants result must not be accepted
  int32_t num_fields = taos_field_count(tres);
  if (num_fields < SHELL_GRANT_FIELD_CNT) {
    (void)fprintf(stderr, "\r\nInvalid grant information.\r\n");
    exit(0);
  }

  {
    TAOS_ROW row = taos_fetch_row(tres);
    if (row == NULL) {
      (void)fprintf(stderr, "\r\nFailed to get grant information from server. Abort.\r\n");
      exit(0);
    }

    int32_t  cellLength[SHELL_GRANT_FIELD_CNT] = {0};
    int32_t *lengths = taos_fetch_lengths(tres);
    if (lengths != NULL) {
      memcpy(cellLength, lengths, sizeof(cellLength));
    }

    char serverVersion[SHELL_GRANT_VERSION_LEN] = {0};
    char expiretime[SHELL_GRANT_EXPIRE_LEN] = {0};
    char expired[SHELL_GRANT_EXPIRE_LEN] = {0};

    shellCopyResultCell(serverVersion, sizeof(serverVersion), row[0], cellLength[0]);
    shellCopyResultCell(expiretime, sizeof(expiretime), row[1], cellLength[1]);
    shellCopyResultCell(expired, sizeof(expired), row[2], cellLength[2]);

    trimStr(serverVersion, "trial");

    if (strcmp(serverVersion, "community") == 0) {
      verType = TSDB_VERSION_OSS;
    } else if (strcmp(expiretime, "unlimited") == 0) {
      verType = TSDB_VERSION_ENTERPRISE;
      (void)snprintf(buf, bufSize, "Server is %s %s. License will never expire.\r\n", serverVersion, sinfo);
    } else {
      verType = TSDB_VERSION_ENTERPRISE;
      (void)snprintf(buf, bufSize, "Server is %s %s. License will expire at %s.\r\n", serverVersion, sinfo, expiretime);
    }

    taos_free_result(tres);
  }

  (void)fprintf(stdout, "\r\n");
#else
  verType = TSDB_VERSION_ENTERPRISE;
  (void)snprintf(buf, bufSize, "Server is %s %s. License will never expire.\r\n", TD_PRODUCT_NAME, sinfo);
#endif
  return verType;
}

#ifdef WINDOWS
BOOL shellQueryInterruptHandler(DWORD fdwCtrlType) {
  tsem_post(&shell.cancelSem);
  return TRUE;
}
#else
void shellQueryInterruptHandler(int32_t signum, void *sigInfo, void *context) { tsem_post(&shell.cancelSem); }
#endif

void shellCleanup(void *arg) { taosResetTerminalMode(); }

void *shellCancelHandler(void *arg) {
  setThreadName("shellCancelHandler");
  while (1) {
    if (shell.exit == true) {
      break;
    }

    if (tsem_wait(&shell.cancelSem) != 0) {
      taosMsleep(10);
      continue;
    }

    if (shell.conn) {
      shellCmdkilled = true;
      taos_kill_query(shell.conn);
    }

#ifdef WINDOWS
    (void)printf("\n%s", shell.info.promptHeader);
#endif
  }

  return NULL;
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wstringop-overflow"

void *shellThreadLoop(void *arg) {
  setThreadName("shellThreadLoop");
  taosGetOldTerminalMode();
  taosThreadCleanupPush(shellCleanup, NULL);

  do {
    char *command = taosMemoryMalloc(SHELL_MAX_COMMAND_SIZE);
    if (command == NULL) {
      (void)printf("failed to malloc command\r\n");
      break;
    }

    do {
      memset(command, 0, SHELL_MAX_COMMAND_SIZE);
      taosSetTerminalMode();

      if (shellReadCommand(command) != 0) {
        break;
      }

      taosResetTerminalMode();
    } while (shellRunCommand(command, true) == 0);

    taosMemoryFreeClear(command);
    shellWriteHistory();
    shellExit();
  } while (0);

  taosThreadCleanupPop(1);
  return NULL;
}

bool inputTotpCode(char *totpCode) {
  bool ret = true;
  (void)printf("Please enter your TOTP code:");
  if (scanf("%255s", totpCode) != 1) {
    (void)fprintf(stderr, "TOTP code reading error\n");
    ret = false;
  }
  if (EOF == getchar()) {
    // tip
    (void)fprintf(stdout, "getchar() return EOF\r\n");
  }
  return ret;
}

#pragma GCC diagnostic pop

TAOS *createConnect(SShellArgs *pArgs) {
  char     show[256] = "\0";
  char    *host = NULL;
  uint16_t port = 0;
  char    *user = NULL;
  char    *pwd = NULL;
  TAOS    *taos = NULL;

  // set mode
  if (pArgs->connMode != CONN_MODE_NATIVE && pArgs->dsn) {
    // websocket
    memcpy(show, pArgs->dsn, 20);
    memcpy(show + 20, "...", 3);
    memcpy(show + 23, pArgs->dsn + strlen(pArgs->dsn) - 10, 10);

    // connect dsn
    taos = taos_connect_with_dsn(pArgs->dsn);
  } else {
    host = (char *)pArgs->host;
    user = (char *)pArgs->user;
    pwd = pArgs->password;

    if (pArgs->port_inputted) {
      port = pArgs->port;
    } else {
      port = defaultPort(pArgs->connMode, pArgs->dsn);
    }

    (void)sprintf(show, "host:%s port:%d ", host, port);

    // connect normal
    if (pArgs->auth) {
      taos = taos_connect_auth(host, user, pArgs->auth, pArgs->database, port);
    } else {
#ifdef TD_ENTERPRISE
      if (strlen(pArgs->token) > 0) {
        // token
        (void)printf("Connect with token ...");
        taos = taos_connect_token(host, pArgs->token, pArgs->database, port);
        if (taos != NULL) {
          (void)printf("... [ OK ]\n");
          return taos;
        }
        (void)printf("... [ FAILED ]\n");
        return NULL;
      }
#endif
      taos = taos_connect(host, user, pwd, pArgs->database, port);
    }

    if (taos == NULL) {
      // failed
      int code = taos_errno(NULL);
      if (code == TSDB_CODE_MND_WRONG_TOTP_CODE) {
         // totp
        char totpCode[TSDB_USER_PASSWORD_LONGLEN];
        memset(totpCode, 0, sizeof(totpCode));
        if (inputTotpCode(totpCode)) {
          (void)printf("Connect with TOTP code:%s ...", totpCode);
          taos = taos_connect_totp(host, user, pwd, totpCode, pArgs->database, port);
          if (taos != NULL) {
            (void)printf("... [ OK ]\n");
            return taos;
          }
          (void)printf("... [ FAILED ]\n");
          return NULL;
        }
      }
      // token
    }
  }

  return taos;
}

int32_t shellExecute(int argc, char *argv[]) {
  int32_t code = 0;
  SShellArgs *pArgs = &shell.args;
  bool native = workingMode(pArgs->connMode, pArgs->dsn) == CONN_MODE_NATIVE;
  (void)printf(shell.info.clientVersion, shell.info.cusName,
               native ? STR_NATIVE : STR_WEBSOCKET, taos_get_client_info(),
               shell.info.cusName);
  fflush(stdout);

  shell.conn = createConnect(pArgs);

  if (shell.conn == NULL) {
    (void)printf("failed to connect to server, reason: %s [0x%08X]\n%s", taos_errstr(NULL), taos_errno(NULL),
           ERROR_CODE_DETAIL);
    fflush(stdout);
    return -1;
  }

  (void)taos_options_connection(shell.conn, TSDB_OPTION_CONNECTION_USER_APP, "taos");

  bool runOnce = pArgs->commands != NULL || pArgs->file[0] != 0;
  shellSetConn(shell.conn, runOnce);
  shellReadHistory();

  if (shell.args.is_bi_mode) {
    // need set bi mode
    (void)printf("Set BI mode is true.\n");
    taos_set_conn_mode(shell.conn, TAOS_CONN_MODE_BI, 1);
  }

  if (runOnce) {
    if (pArgs->commands != NULL) {
      (void)printf("%s%s\r\n", shell.info.promptHeader, pArgs->commands);
      char *cmd = taosStrdup(pArgs->commands);
      shellRunCommand(cmd, true);
      taosMemoryFree(cmd);
    }

    if (pArgs->file[0] != 0) {
      shellSourceFile(pArgs->file);
    }

    taos_close(shell.conn);

    shellWriteHistory();
    shellCleanupHistory();
    // Push the result out while this process is still in control of it: a
    // sanitizer runtime that is preloaded into the client ends the process with
    // _exit() and would otherwise discard whatever is still buffered here.
    fflush(stdout);
    return 0;
  }

  if ((code = tsem_init(&shell.cancelSem, 0, 0)) != 0) {
    (void)printf("failed to create cancel semaphore since %s\r\n", tstrerror(code));
    return code;
  }

  TdThread spid = {0};
  taosThreadCreate(&spid, NULL, shellCancelHandler, NULL);

  taosSetSignal(SIGTERM, shellQueryInterruptHandler);
  taosSetSignal(SIGHUP, shellQueryInterruptHandler);
  taosSetSignal(SIGINT, shellQueryInterruptHandler);

  char    buf[512] = {0};
  int32_t verType = shellGetGrantInfo(buf, sizeof(buf));
#ifndef WINDOWS
  printfIntroduction(verType);
#else
  if (verType == TSDB_VERSION_OSS) {
    showAD(false);
  }
#endif
  // printf version
  if (verType == TSDB_VERSION_ENTERPRISE || verType == TSDB_VERSION_CLOUD) {
    (void)printf("%s\n", buf);
  }

  while (1) {
    taosThreadCreate(&shell.pid, NULL, shellThreadLoop, NULL);
    taosThreadJoin(shell.pid, NULL);
    taosThreadClear(&shell.pid);
    if (shell.exit) {
      tsem_post(&shell.cancelSem);
      break;
    }
  }

  if (verType == TSDB_VERSION_OSS) {
    showAD(true);
  }

  taosThreadJoin(spid, NULL);

  shellCleanupHistory();
  taos_kill_query(shell.conn);
  taos_close(shell.conn);

  TAOS_RETURN(code);
}
