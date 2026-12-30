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

#ifndef _TD_UTIL_HTTP_H_
#define _TD_UTIL_HTTP_H_

#include <stdint.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum { HTTP_GZIP, HTTP_FLAT } EHttpCompFlag;

int32_t taosSendHttpReport(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                           EHttpCompFlag flag);

int32_t taosSendHttpReportWithQID(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                  EHttpCompFlag flag, const char* qid);
int64_t taosInitHttpChan();
int32_t taosSendHttpReportByChan(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                 EHttpCompFlag flag, int64_t chanId, const char* qid);
void    taosDestroyHttpChan(int64_t chanId);

int32_t taosSendRecvHttpReportWithQID(const char* server, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                                      EHttpCompFlag flag, const char* qid, int64_t recvBufId);

// Callback for taosSendAsyncHttpGet. It is invoked exactly once on the HTTP event thread
// (or from channel teardown) with code == 0 and the response body (valid only during the
// callback), or with a non-zero error code and pRsp == NULL.
typedef void (*FAsyncHttpGetCb)(int32_t code, const char* pRsp, int32_t rspLen, void* param);

/*
 * Send an asynchronous HTTP GET over the transport HTTP event thread using libcurl, so the
 * caller never blocks on the network. URL parsing, http/https, host names, IPv4/IPv6 and
 * timeout behavior match the synchronous curl probe. When allowInternalUrl is false,
 * connections to private/internal addresses are rejected before connect. timeoutMs bounds
 * the whole transfer and defaults to 20000 when <= 0. Returns 0 once the request is
 * queued; a non-zero return means the callback will not be invoked.
 */
int32_t taosSendAsyncHttpGet(const char* url, int64_t timeoutMs, bool allowInternalUrl, FAsyncHttpGetCb cb,
                             void* param);

typedef struct {
  char    defaultAddr[256 + 1];
  char    cachedAddr[256 + 1];
  int64_t recvBufRid;
} STelemAddrMgmt;
int32_t taosTelemetryMgtInit(STelemAddrMgmt* mgt, char* defaultAddr);
void    taosTelemetryDestroy(STelemAddrMgmt* mgt);

// not safe for multi-thread, should be called in the same thread
int32_t taosSendTelemReport(STelemAddrMgmt* mgt, const char* uri, uint16_t port, char* pCont, int32_t contLen,
                            EHttpCompFlag flag);

#ifdef __cplusplus
}
#endif

#endif /*_TD_UTIL_UTIL_H_*/
