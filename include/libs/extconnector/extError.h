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

#ifndef _TD_EXT_ERROR_H_
#define _TD_EXT_ERROR_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "tmsg.h"

typedef struct SExtConnectorError SExtConnectorError;

bool    extIsRetryableCode(int32_t errCode);
int32_t extClassifyRemoteError(int32_t tdCode, const char* remoteSqlState, int32_t remoteCode,
                               int32_t httpStatus, const char* remoteMessage,
                               SExtPushdownDiagnostic* pDiag);
int32_t extBuildPushdownDiagnostic(int32_t tdCode, const SExtConnectorError* pErr,
                                   const char* generatedSql, SExtPushdownDiagnostic* pDiag);
int32_t extMapDiagnosticToCode(int32_t tdCode, const SExtPushdownDiagnostic* pDiag);
int32_t extFormatPushdownDiagnosticHint(const SExtPushdownDiagnostic* pDiag, char* pBuf, int32_t bufLen);

// Format the remote-side detail of a connector error into pBuf as a bracketed
// suffix, e.g.
//   "[source=s1, type=mysql, remote_code=1146, remote_message=Table '...' doesn't exist]"
// Only fields that apply to the source type are printed (MySQL: remote_code,
// PostgreSQL: remote_sqlstate, SQL Server / Oracle: both, InfluxDB:
// http_status); remote_message is printed whenever non-empty.  pBuf is always
// NUL-terminated.  Returns TSDB_CODE_SUCCESS when a detail was produced and
// TSDB_CODE_INVALID_PARA when pErr is NULL or carries no remote information.
int32_t extFormatErrorDetail(const SExtConnectorError* pErr, char* pBuf, int32_t bufLen);

#ifdef __cplusplus
}
#endif

#endif  // _TD_EXT_ERROR_H_
