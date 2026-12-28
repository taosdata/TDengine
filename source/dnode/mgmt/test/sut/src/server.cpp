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

void* serverLoop(void* param) {
  TestServer* server = (TestServer*)param;
  cfgInit(&tsCfg);

  if (dmInit() != 0) {
    server->exited.store(true);
    return NULL;
  }

  if (dmRun() != 0) {
    server->exited.store(true);
    return NULL;
  }

  dmCleanup();
  server->exited.store(true);
  return NULL;
}

bool TestServer::Start() {
  tstrncpy(tsVersionName, "trial", strlen("trial"));
  tsSkipKeyCheckMode = true;
  running = false;
  exited.store(false);
  TdThreadAttr thAttr;
  taosThreadAttrInit(&thAttr);
  taosThreadAttrSetDetachState(&thAttr, PTHREAD_CREATE_JOINABLE);
  int32_t code = taosThreadCreate(&threadId, &thAttr, serverLoop, this);
  taosThreadAttrDestroy(&thAttr);
  if (code != 0) {
    return false;
  }
  started = true;
  while (!dmReadyForTest()) {
    if (exited.load()) {
      taosThreadJoin(threadId, NULL);
      started = false;
      return false;
    }
    taosMsleep(500);
  }
  running = true;
  return running;
}

void TestServer::Stop() {
  if (!started) {
    return;
  }
  dmStop();
  taosThreadJoin(threadId, NULL);
  started = false;
  running = false;
}
