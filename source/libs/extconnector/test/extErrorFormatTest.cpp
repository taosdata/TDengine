/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL-3.0"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
 * for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

// Unit tests for extFormatErrorDetail(): the shared user-visible rendering of
// the remote-side connector error detail used by the parser, catalog and
// virtual-table validation paths.

#include <gtest/gtest.h>

#include <cstring>
#include <string>

extern "C" {
#include "extConnector.h"
#include "extError.h"
#include "taoserror.h"
}

// SExtPushdownDiagnostic is encoded inside SQueryTableRsp and decoded by
// older nodes into this fixed-size array; growing it would make
// tDecodeCStrToN() reject a long remote message in a mixed-version cluster.
static_assert(sizeof(((SExtPushdownDiagnostic *)nullptr)->remoteMessage) == 512,
              "SExtPushdownDiagnostic.remoteMessage is a mixed-version wire field");

// SExtConnectorError crosses the dynamically loaded InfluxDB Arrow provider
// boundary; its trailing array is part of that provider ABI and must keep the
// historical 512-byte size.
static_assert(sizeof(((SExtConnectorError *)nullptr)->remoteMessage) == 512,
              "SExtConnectorError.remoteMessage is a provider-ABI field");

namespace {

void initError(SExtConnectorError *err, int8_t type, const char *source) {
  std::memset(err, 0, sizeof(*err));
  err->sourceType = type;
  std::strncpy(err->sourceName, source, sizeof(err->sourceName) - 1);
}

}  // namespace

TEST(ExtErrorFormat, nullErrorIsRejected) {
  char buf[64];
  std::memset(buf, 'x', sizeof(buf));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, extFormatErrorDetail(nullptr, buf, sizeof(buf)));
  EXPECT_STREQ("", buf);
}

TEST(ExtErrorFormat, emptyErrorIsRejected) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_MYSQL, "");
  char buf[64] = {0};
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_STREQ("", buf);
}

TEST(ExtErrorFormat, mysqlCarriesCodeAndMessage) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_MYSQL, "fq_src");
  err.remoteCode = 1146;
  std::strncpy(err.remoteMessage, "Table 'db.t' doesn't exist", sizeof(err.remoteMessage) - 1);
  err.remoteSqlstate[0] = '4';  // MySQL sqlstate must not be rendered

  char buf[512] = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_NE(nullptr, std::strstr(buf, "[source=fq_src, type=mysql, remote_code=1146"));
  EXPECT_NE(nullptr, std::strstr(buf, "remote_message=Table 'db.t' doesn't exist"));
  EXPECT_EQ(nullptr, std::strstr(buf, "remote_sqlstate"));
  EXPECT_EQ(nullptr, std::strstr(buf, "http_status"));
}

TEST(ExtErrorFormat, postgresRendersSqlstateOnly) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_POSTGRESQL, "pg_src");
  err.remoteCode = 999;  // not meaningful for PG
  std::strncpy(err.remoteSqlstate, "42P01", sizeof(err.remoteSqlstate) - 1);
  std::strncpy(err.remoteMessage, "relation \"t\" does not exist", sizeof(err.remoteMessage) - 1);

  char buf[512] = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_NE(nullptr, std::strstr(buf, "type=postgresql, remote_sqlstate=42P01"));
  EXPECT_EQ(nullptr, std::strstr(buf, "remote_code="));
  EXPECT_NE(nullptr, std::strstr(buf, "relation \"t\" does not exist"));
}

TEST(ExtErrorFormat, sqlserverAndOracleRenderBoth) {
  for (int8_t type : {EXT_SOURCE_SQLSERVER, EXT_SOURCE_ORACLE}) {
    SExtConnectorError err;
    initError(&err, type, "rel_src");
    err.remoteCode = 208;
    std::strncpy(err.remoteSqlstate, "42S02", sizeof(err.remoteSqlstate) - 1);
    std::strncpy(err.remoteMessage, "Invalid object name 't'", sizeof(err.remoteMessage) - 1);

    char buf[512] = {0};
    EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
    EXPECT_NE(nullptr, std::strstr(buf, "remote_code=208"));
    EXPECT_NE(nullptr, std::strstr(buf, "remote_sqlstate=42S02"));
  }
}

TEST(ExtErrorFormat, influxRendersHttpStatus) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_INFLUXDB, "influx_src");
  err.httpStatus = 401;
  err.remoteCode = 7;
  std::strncpy(err.remoteMessage, "unauthorized", sizeof(err.remoteMessage) - 1);

  char buf[512] = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_NE(nullptr, std::strstr(buf, "type=influxdb, http_status=401"));
  EXPECT_EQ(nullptr, std::strstr(buf, "remote_code="));
}

TEST(ExtErrorFormat, controlCharactersAreSanitized) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_MYSQL, "s");
  std::strncpy(err.remoteMessage, "line1\nline2\rline3\tend", sizeof(err.remoteMessage) - 1);

  char buf[512] = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_NE(nullptr, std::strstr(buf, "line1 line2 line3 end"));
  EXPECT_EQ(nullptr, std::strchr(buf, '\n'));
  EXPECT_EQ(nullptr, std::strchr(buf, '\r'));
}

TEST(ExtErrorFormat, longRemoteMessageKeepsFullDetailBuffer) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_MYSQL, "long_src");
  err.remoteCode = 1146;
  // The provider ABI field caps the raw message at 511 chars; the formatted
  // buffer (TSDB_EXT_ERR_MSG_LEN) must hold the prefix plus the whole message.
  std::string longMsg(sizeof(err.remoteMessage) - 1, 'm');
  std::strncpy(err.remoteMessage, longMsg.c_str(), sizeof(err.remoteMessage) - 1);

  char buf[TSDB_EXT_ERR_MSG_LEN] = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_NE(nullptr, std::strstr(buf, longMsg.c_str()));
  EXPECT_EQ(']', buf[std::strlen(buf) - 1]);
  EXPECT_EQ('\0', buf[sizeof(buf) - 1]);
}

TEST(ExtErrorFormat, diagnosticRemoteMessageFitsLegacyWireField) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_MYSQL, "long_src");
  std::string longMsg(900, 'm');
  std::strncpy(err.remoteMessage, longMsg.c_str(), sizeof(err.remoteMessage) - 1);

  SExtPushdownDiagnostic diag;
  std::memset(&diag, 0, sizeof(diag));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extBuildPushdownDiagnostic(TSDB_CODE_EXT_REMOTE_INTERNAL, &err, nullptr, &diag));
  EXPECT_LE(std::strlen(diag.remoteMessage), sizeof(diag.remoteMessage) - 1);
  EXPECT_EQ('m', diag.remoteMessage[0]);
}

TEST(ExtErrorFormat, truncationKeepsTerminatorAndBracket) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_MYSQL, "a_very_long_source_name_for_truncation");
  err.remoteCode = 1146;
  std::string longMsg(400, 'm');
  std::strncpy(err.remoteMessage, longMsg.c_str(), sizeof(err.remoteMessage) - 1);

  char buf[64];
  std::memset(buf, 'x', sizeof(buf));
  EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_EQ('\0', buf[sizeof(buf) - 1]);
  EXPECT_EQ(']', buf[sizeof(buf) - 2]);
  EXPECT_LT(std::strlen(buf), sizeof(buf));
}

TEST(ExtErrorFormat, sourceOnlyStillFormats) {
  SExtConnectorError err;
  initError(&err, EXT_SOURCE_MYSQL, "src_only");
  char buf[128] = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS, extFormatErrorDetail(&err, buf, sizeof(buf)));
  EXPECT_STREQ("[source=src_only, type=mysql]", buf);
}
