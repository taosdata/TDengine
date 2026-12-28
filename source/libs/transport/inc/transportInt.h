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

#ifndef _TD_TRANSPORT_INT_H_
#define _TD_TRANSPORT_INT_H_

#ifdef __cplusplus
extern "C" {
#endif

#ifndef TD_ASTRA_RPC
#include <uv.h>
#include "lz4.h"
#include "os.h"
#include "taoserror.h"
#include "tglobal.h"
#include "thash.h"
#include "tmsg.h"
#include "transLog.h"
#include "tref.h"
#include "trpc.h"
#include "tutil.h"
#else
#include "lz4.h"
#include "os.h"
#include "taoserror.h"
#include "tglobal.h"
#include "thash.h"
#include "tmsg.h"
#include "transLog.h"
#include "tref.h"
#include "trpc.h"
#include "tutil.h"
#endif

#ifndef TD_ASTRA_RPC
void* taosInitClient(uint32_t ip, uint32_t port, char* label, int numOfThreads, void* fp, void* pInit);
void* taosInitServer(uint32_t ip, uint32_t port, char* label, int numOfThreads, void* fp, void* pInit);

void taosCloseServer(void* arg);
void taosCloseClient(void* arg);

typedef struct {
  int      sessions;      // number of sessions allowed
  int      numOfThreads;  // number of threads to process incoming messages
  int      idleTime;      // milliseconds;
  uint16_t localPort;
  int8_t   connType;
  char     label[TSDB_LABEL_LEN];
  char     user[TSDB_UNI_LEN];  // meter ID
  char     identifier[128];     // token or user
  int32_t  compatibilityVer;
  int32_t  compressSize;  // -1: no compress, 0 : all data compressed, size: compress data if larger than size
  int8_t   encryption;    // encrypt or not

  int32_t retryMinInterval;  // retry init interval
  int32_t retryStepFactor;   // retry interval factor
  int32_t retryMaxInterval;  // retry max interval
  int32_t retryMaxTimeout;

  int32_t retryOnOverloadBaseInterval;   // base interval (ms) for overload retry, doubles each attempt
  int32_t retryOnOverloadTimeout; // max total duration (ms) for overload retry

  int32_t failFastThreshold;
  int32_t failFastInterval;

  int8_t notWaitAvaliableConn;  // 1: no delay, 0: delay

  void (*cfp)(void* parent, SRpcMsg*, SEpSet*);
  bool (*retry)(int32_t code, tmsg_t msgType);
  bool (*startTimer)(int32_t code, tmsg_t msgType);
  void (*destroyFp)(void* ahandle);
  bool (*failFastFp)(tmsg_t msgType);
  bool (*noDelayFp)(tmsg_t msgType);
  bool (*overloadRetryFp)(int32_t code, tmsg_t msgType);

  int32_t       connLimitNum;
  int8_t        connLimitLock;  // 0: no lock. 1. lock
  int8_t        supportBatch;   // 0: no batch, 1: support batch
  int32_t       shareConnLimit;
  int8_t        optBatchFetch;
  int32_t       timeToGetConn;
  int           index;
  void*         parent;
  void*         tcphandle;  // returned handle from TCP initialization
  int64_t       refId;
  int8_t        shareConn;
  int8_t        startReadTimer;
  int64_t       readTimeout;
  int8_t        ipv6;
  int8_t        enableSasl;
  TdThreadMutex mutex;

  int8_t enableSSL;

  // void* pSSLContext;  // SSL context for mTLS
  // void* pNewSSLContext;  // SSL context for mTLS update version  
  
  // int32_t loadTlsCount;   
  // int8_t tlsLoading;
  int8_t isToken;
  void *pTlsMgt;

  TdThreadMutex crcMutex;
  TdThreadCond  crcCond;
  int32_t       crcPending;
  int8_t        crcClosing;
  int8_t        crcInited;
} SRpcInfo;
#else
void* taosInitClient(uint32_t ip, uint32_t port, char* label, int numOfThreads, void* fp, void* shandle);
void* taosInitServer(uint32_t ip, uint32_t port, char* label, int numOfThreads, void* fp, void* shandle);

void taosCloseServer(void* arg);
void taosCloseClient(void* arg);

typedef struct {
  int      sessions;      // number of sessions allowed
  int      numOfThreads;  // number of threads to process incoming messages
  int      idleTime;      // milliseconds;
  uint16_t localPort;
  int8_t   connType;
  char     label[TSDB_LABEL_LEN];
  char     user[TSDB_UNI_LEN];  // meter ID
  int32_t  compatibilityVer;
  int32_t  compressSize;  // -1: no compress, 0 : all data compressed, size: compress data if larger than size
  int8_t   encryption;    // encrypt or not

  int32_t retryMinInterval;  // retry init interval
  int32_t retryStepFactor;   // retry interval factor
  int32_t retryMaxInterval;  // retry max interval
  int32_t retryMaxTimeout;

  int32_t retryOnOverloadBaseInterval;   // base interval (ms) for overload retry, doubles each attempt
  int32_t retryOnOverloadTimeout; // max total duration (ms) for overload retry

  int32_t failFastThreshold;
  int32_t failFastInterval;

  int8_t notWaitAvaliableConn;  // 1: no delay, 0: delay

  void (*cfp)(void* parent, SRpcMsg*, SEpSet*);
  bool (*retry)(int32_t code, tmsg_t msgType);
  bool (*startTimer)(int32_t code, tmsg_t msgType);
  void (*destroyFp)(void* ahandle);
  bool (*failFastFp)(tmsg_t msgType);
  bool (*noDelayFp)(tmsg_t msgType);
  bool (*overloadRetryFp)(int32_t code, tmsg_t msgType);

  int32_t       connLimitNum;
  int8_t        connLimitLock;  // 0: no lock. 1. lock
  int8_t        supportBatch;   // 0: no batch, 1: support batch
  int32_t       batchSize;
  int32_t       timeToGetConn;
  int           index;
  void*         parent;
  void*         tcphandle;  // returned handle from TCP initialization
  int64_t       refId;
  TdThreadMutex mutex;
  int16_t       type;

  TdThreadMutex sidMutx;
  SHashObj*     sidTable;

  TdThreadMutex seqMutex;
  int64_t       seq;
  SHashObj*     seqTable;
  int8_t        shareConnLimit;

  TdThreadMutex crcMutex;
  TdThreadCond  crcCond;
  int32_t       crcPending;
  int8_t        crcClosing;
  int8_t        crcInited;
} SRpcInfo;
#endif

#ifdef __cplusplus
}
#endif

#endif /*_TD_TRANSPORT_INT_H_*/
