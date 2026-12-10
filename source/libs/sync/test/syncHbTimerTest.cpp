/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "syncTest.h"

// Keep the timer interval far away so the callback cannot run while the test
// is still inspecting the heartbeat timer data.
static const int32_t kHbTimerMS = 10 * 60 * 1000;
static const int32_t kStressIterations = 20000;

// A no-op callback is enough here: the timer must only exist, it never needs
// to send a real heartbeat.
static void hbTimerNoopCb(void* param, void* tmrId) {
  (void)param;
  (void)tmrId;
}

// Verify the reference contract that syncHbTimerStart() relies on:
// removing the timer manager's reference must not free the object while the
// caller still holds a reference acquired before the removal.
static void testHbTimerDataLifetime() {
  SSyncHbTimerData* pData = (SSyncHbTimerData*)taosMemoryCalloc(1, sizeof(SSyncHbTimerData));
  TD_ALWAYS_ASSERT(pData != NULL);

  int64_t rid = syncHbTimerDataAdd(pData);
  TD_ALWAYS_ASSERT(rid > 0);
  TD_ALWAYS_ASSERT(syncHbTimerDataAcquire(rid) == pData);

  // This is what syncHbTimerStop() does while syncHbTimerStart() is still
  // using the same object.
  syncHbTimerDataRemove(rid);
  TD_ALWAYS_ASSERT(syncHbTimerDataAcquire(rid) == NULL);
  TD_ALWAYS_ASSERT(pData->rid == rid);

  // Releasing the last reference frees pData.
  syncHbTimerDataRelease(pData);
  sInfo("hb timer data lifetime check passed, rid:%" PRId64, rid);
}

typedef struct SStressCtx {
  SSyncNode* pNode;
  bool       startTimer;
} SStressCtx;

static void* hbTimerStressThread(void* param) {
  SStressCtx* pCtx = (SStressCtx*)param;
  for (int32_t i = 0; i < kStressIterations; ++i) {
    if (pCtx->startTimer) {
      (void)syncNodeStartHeartbeatTimer(pCtx->pNode);
    } else {
      (void)syncNodeStopHeartbeatTimer(pCtx->pNode);
    }
    // Yield regularly so start and stop interleave instead of running in
    // long uninterrupted blocks.
    if ((i & 0x3f) == 0) {
      taosMsleep(1);
    }
  }
  return NULL;
}

// Repeat the interleaving from the ASAN report: the vnode management thread
// stops the heartbeat timer while a sync worker starts it after becoming
// leader.  Under ASAN the old code freed SSyncHbTimerData in the middle of
// syncHbTimerStart().
static void testHbTimerStartStopRace() {
  SSyncNode node = {0};
  node.vgId = 1234;
  node.rid = 1000001;
  node.peersNum = 1;
  node.totalReplicaNum = 1;
  node.hbBaseLine = kHbTimerMS;
  node.replicasId[0].addr = syncUtilAddr2U64("127.0.0.1", 7110);
  node.replicasId[0].vgId = node.vgId;
  node.peersId[0] = node.replicasId[0];

  SSyncTimer* pTimer = &node.peerHeartbeatTimerArr[0];
  pTimer->pTimer = NULL;
  pTimer->timerCb = hbTimerNoopCb;
  pTimer->timerMS = kHbTimerMS;
  pTimer->destId = node.replicasId[0];
  pTimer->timeStamp = taosGetTimestampMs();
  pTimer->hbDataRid = -1;
  atomic_store_64(&pTimer->logicClock, 0);

  SStressCtx startCtx = {0};
  SStressCtx stopCtx = {0};
  startCtx.pNode = &node;
  startCtx.startTimer = true;
  stopCtx.pNode = &node;
  stopCtx.startTimer = false;
  TdThread startTid = {0};
  TdThread stopTid = {0};
  (void)taosThreadCreate(&startTid, NULL, hbTimerStressThread, &startCtx);
  (void)taosThreadCreate(&stopTid, NULL, hbTimerStressThread, &stopCtx);
  (void)taosThreadJoin(startTid, NULL);
  (void)taosThreadJoin(stopTid, NULL);

  (void)syncNodeStopHeartbeatTimer(&node);
  sInfo("hb timer start/stop race check passed");
}

int main() {
  tsAsyncLog = 0;
  sDebugFlag = DEBUG_ERROR + DEBUG_WARN + DEBUG_SCREEN;

  int32_t ret = syncInit();
  TD_ALWAYS_ASSERT(ret == 0);

  testHbTimerDataLifetime();
  testHbTimerStartStopRace();

  syncCleanUp();
  return 0;
}
