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

#ifndef PARSER_TEST_UTIL_H
#define PARSER_TEST_UTIL_H

#ifdef _WIN32
#include "osWindows.h"
#endif

#include <gtest/gtest.h>

#define ALLOW_FORBID_FUNC

#include "cmdnodes.h"
#include "querynodes.h"
#include "taoserror.h"
#include "tglobal.h"
#include "ttime.h"

namespace ParserTest {

class ParserTestBaseImpl;

enum ParserStage { PARSER_STAGE_PARSE = 1, PARSER_STAGE_TRANSLATE, PARSER_STAGE_CALC_CONST };

class ParserTestBase : public testing::Test {
 public:
  ParserTestBase();
  virtual ~ParserTestBase();

  void login(const std::string& user);
  void useDb(const std::string& acctId, const std::string& db);
  void run(const std::string& sql, int32_t expect = TSDB_CODE_SUCCESS, ParserStage checkStage = PARSER_STAGE_TRANSLATE);
  // Exec mode produced by the last successful internal parse/translate/
  // calculateConstant pipeline.  Used to assert the empty-result shortcut.
  int32_t getLastExecMode() const;
  // Error message written to SParseContext::pMsg by the last run/runAsyncOnly call.
  std::string getLastMsg() const;
  // Parse-only check (no translate/catalog). For grammar that cannot be
  // exercise through the full translate path in the unit-test mock catalog
  // (e.g. virtual tables), or when only the parse tree is of interest.
  void runParseOnly(const std::string& sql, int32_t expect = TSDB_CODE_SUCCESS);
  // Parse + collectMetaKey only; expects collectMetaKey() to return `expect`.
  void runCollectMetaKeyOnly(const std::string& sql, int32_t expect);
  // EXT tests need async-only mode because the sync translate path never consults
  // the SParseMetaCache (which is where mock EXT source/table meta lives).
  void runAsyncOnly(const std::string& sql, int32_t expect = TSDB_CODE_SUCCESS,
                    ParserStage checkStage = PARSER_STAGE_TRANSLATE);
  // Translates a CLONE of the parsed AST instead of the AST itself. Both the
  // view expansion path (clientView.c) and the prepared statement bind path
  // (qStmtBindParams) do exactly this, so a clone that loses parse time
  // fields turns a valid statement into a translate failure there.
  void runClonedAst(const std::string& sql, int32_t expect = TSDB_CODE_SUCCESS,
                    ParserStage checkStage = PARSER_STAGE_TRANSLATE);

  virtual void checkDdl(const SQuery* pQuery, ParserStage stage);

 private:
  std::unique_ptr<ParserTestBaseImpl> impl_;
};

class ParserDdlTest : public ParserTestBase {
 public:
  void setCheckDdlFunc(const std::function<void(const SQuery*, ParserStage)>& func) { checkDdl_ = func; }

  virtual void checkDdl(const SQuery* pQuery, ParserStage stage) {
    ASSERT_NE(pQuery, nullptr);
    ASSERT_NE(pQuery->pRoot, nullptr);
    if (nullptr != checkDdl_) {
      checkDdl_(pQuery, stage);
    }
  }

 private:
  std::function<void(const SQuery*, ParserStage)> checkDdl_;
};

extern bool g_dump;

// Idempotent; required before any code path that reaches tGetToken(), which
// otherwise reports every keyword as TK_NK_ILLEGAL.
extern void    initKeywordsTableOnce();
extern void    setAsyncFlag(const char* pArg);
extern bool    getAsyncFlag();
extern void    setLogLevel(const char* pArg);
extern int32_t getLogLevel();
extern void    setSkipSqlNum(const char* pArg);
extern void    setLimitSqlNum(const char* pArg);

}  // namespace ParserTest

#endif  // PARSER_TEST_UTIL_H
