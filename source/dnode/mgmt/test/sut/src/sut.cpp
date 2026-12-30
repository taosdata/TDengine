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

#include "sut.h"

void Testbase::InitLog(const char* path) {
  dDebugFlag = 143;
  vDebugFlag = 0;
  mDebugFlag = 143;
  cDebugFlag = 0;
  jniDebugFlag = 0;
  tmrDebugFlag = 135;
  uDebugFlag = 135;
  rpcDebugFlag = 143;
  qDebugFlag = 0;
  wDebugFlag = 0;
  sDebugFlag = 0;
  tsdbDebugFlag = 0;
  tsLogEmbedded = 1;
  tsAsyncLog = 0;

  taosRemoveDir(path);
  taosMkDir(path);
  tstrncpy(tsLogDir, path, PATH_MAX);

  taosGetSystemInfo();
  tsQueueMemoryAllowed = tsTotalMemoryKB * 0.06;
  tsApplyMemoryAllowed = tsTotalMemoryKB * 0.04;
  if (taosInitLog("taosdlog", 1, false) != 0) {
    printf("failed to init log file\n");
  }
}

void Testbase::Init(const char* path, int16_t port) {
  osDefaultInit();
  tsServerPort = port;
  strcpy(tsLocalFqdn, "localhost");
  snprintf(tsLocalEp, TSDB_EP_LEN, "%s:%u", tsLocalFqdn, tsServerPort);
  strcpy(tsFirst, tsLocalEp);
  tstrncpy(dataPath, path, sizeof(dataPath));
  strcpy(tsDataDir, path);
  taosRemoveDir(path);
  taosMkDir(path);
  // Embedded dnodes bypass taos.cfg. Keep their stream scratch files inside
  // each fixture's data directory so parallel tests never use the shared sink.
  int len = snprintf(tsTempDir, PATH_MAX, "%s/tmp", path);
  if (len < 0 || len >= PATH_MAX || taosEnsurePrivateDir(tsTempDir) != 0) {
    fprintf(stderr, "failed to prepare test temp directory for %s\n", path);
    exit(EXIT_FAILURE);
  }
  char logPath[PATH_MAX] = {0};
  len = snprintf(logPath, sizeof(logPath), "%s/log", path);
  if (len < 0 || len >= (int32_t)sizeof(logPath)) {
    fprintf(stderr, "failed to prepare test log directory for %s\n", path);
    exit(EXIT_FAILURE);
  }
  InitLog(logPath);

  if (!server.Start()) {
    printf("failed to start server, exit\n");
    exit(EXIT_FAILURE);
  };
  client.Init("root", "taosdata");
  showRsp = NULL;
}

void Testbase::Cleanup() {
  if (showRsp != NULL) {
    rpcFreeCont(showRsp);
    showRsp = NULL;
  }
  client.Cleanup();
  taosMsleep(10);
  server.Stop();
  dmCleanup();
  // Keep failed fixtures for diagnosis; passing fixtures can be removed only
  // after the server has stopped and dmCleanup has closed its log files.
  // Passed() is process-wide: conservatively retain fixtures if any suite in
  // this test binary fails, including when more suites are added in the future.
  if (::testing::UnitTest::GetInstance()->Passed() && !retainDataOnSuccess) {
    taosRemoveDir(dataPath);
    dataPath[0] = 0;
  } else if (::testing::UnitTest::GetInstance()->Passed()) {
    fprintf(stderr, "retaining test fixture for recovery: %s\n", dataPath);
  } else {
    fprintf(stderr, "retaining failed test fixture: %s\n", dataPath);
  }
}

void Testbase::Restart() {
  // server.Restart();
  client.Restart();
}

void Testbase::ServerStop() { server.Stop(); }
void Testbase::ServerStart() {
  if (!server.Start()) {
    fprintf(stderr, "failed to restart test server\n");
    exit(EXIT_FAILURE);
  }
}
void Testbase::ClientRestart() { client.Restart(); }

SRpcMsg* Testbase::SendReq(tmsg_t msgType, void* pCont, int32_t contLen) {
  SRpcMsg rpcMsg = {0};
  rpcMsg.pCont = pCont;
  rpcMsg.contLen = contLen;
  rpcMsg.msgType = msgType;

  return client.SendReq(&rpcMsg);
}

int32_t Testbase::SendShowReq(int8_t showType, const char* tb, const char* db) {
  SRetrieveTableReq retrieveReq = {0};
  strcpy(retrieveReq.db, db);
  strcpy(retrieveReq.tb, tb);

  int32_t contLen = tSerializeSRetrieveTableReq(NULL, 0, &retrieveReq);
  void*   pReq = rpcMallocCont(contLen);
  tSerializeSRetrieveTableReq(pReq, contLen, &retrieveReq);

  SRpcMsg* pRsp = SendReq(TDMT_MND_SYSTABLE_RETRIEVE, pReq, contLen);
  return ProcessShowRsp(pRsp, tb, db);
}

int32_t Testbase::ProcessShowRsp(SRpcMsg* pRsp, const char* tb, const char* db) {
  if (showRsp != NULL) {
    rpcFreeCont(showRsp);
    showRsp = NULL;
  }

  // RPC errors may have no body. Report them before decoding so callers that
  // only check GetShowRows() cannot mistake a failed request for an empty table.
  if (pRsp->code != 0) {
    int32_t code = pRsp->code;
    ADD_FAILURE() << "SendShowReq db:" << db << " table:" << tb << " code:" << code << " ("
                  << tstrerror(code) << ") contLen:" << pRsp->contLen;
    rpcFreeCont(pRsp->pCont);
    pRsp->pCont = nullptr;
    return code;
  }
  if (pRsp->pCont == nullptr || pRsp->contLen < (int32_t)sizeof(SRetrieveMetaTableRsp)) {
    ADD_FAILURE() << "SendShowReq db:" << db << " table:" << tb
                  << " invalid response body, contLen:" << pRsp->contLen;
    rpcFreeCont(pRsp->pCont);
    pRsp->pCont = nullptr;
    return TSDB_CODE_INVALID_MSG;
  }

  showRsp = (SRetrieveMetaTableRsp*)pRsp->pCont;
  pRsp->pCont = nullptr;  // owned by showRsp until the next show or Cleanup
  showRsp->handle = htobe64(showRsp->handle);  // show Id
  showRsp->useconds = htobe64(showRsp->useconds);
  showRsp->numOfRows = htonl(showRsp->numOfRows);
  showRsp->compLen = htonl(showRsp->compLen);
  return 0;
}

int32_t Testbase::GetShowRows() {
  if (showRsp != NULL) {
    return showRsp->numOfRows;
  } else {
    return 0;
  }
}
