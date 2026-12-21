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

#include <gtest/gtest.h>
#include <iostream>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wformat"
#pragma GCC diagnostic ignored "-Wint-to-pointer-cast"
#pragma GCC diagnostic ignored "-Wpointer-arith"

#include "os.h"
#include "tlog.h"
#if !defined(WINDOWS)
#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif
#include <signal.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

static int32_t globalVar = 0;

static void funcPtrKey(void *param) { taosMsleep(100); }

static void *funcPtr200(void *param) {
  TdThread thread = taosThreadSelf();

  TdThreadKey key = {0};
  taosThreadKeyCreate(&key, funcPtrKey);
  void *oldVal = taosThreadGetSpecific(key);
  taosThreadSetSpecific(key, oldVal);
  taosThreadKeyDelete(key);

  int32_t oldType = 0;
  taosThreadSetCancelType(-1, &oldType);
  taosThreadSetCancelType(0, &oldType);

  int32_t oldState = 0;
  taosThreadSetCancelState(-1, &oldState);
  taosThreadSetCancelState(0, &oldState);

  int32_t            policy;
  struct sched_param para;
  taosThreadGetSchedParam(thread, &policy, &para);
  taosThreadGetSchedParam(thread, NULL, &para);
  taosThreadGetSchedParam(thread, &policy, NULL);
  // taosThreadSetSchedParam(NULL, 0, &para);
  taosThreadSetSchedParam(thread, 0, &para);
  taosMsleep(200);

  return NULL;
}

static void *funcPtr501(void *param) {
  taosMsleep(500);
  TdThread thread = taosThreadSelf();
  return NULL;
}

static void *funcPtr502(void *param) {
  taosMsleep(500);
  TdThread thread = taosThreadSelf();
  return NULL;
}

static void *funcPtr503(void *param) {
  taosMsleep(500);
  TdThread thread = taosThreadSelf();
  return NULL;
}

static void *funcPtr504(void *param) {
  taosMsleep(500);
  TdThread thread = taosThreadSelf();
  return NULL;
}

static void *funcPtrExit1(void *param) {
  taosThreadExit(NULL);
  return NULL;
}

static void *funcPtrExit2(void *param) {
  taosThreadExit(&globalVar);
  return NULL;
}

TEST(osThreadTests, thread) {
  TdThread tid1 = {0};
  TdThread tid2 = {0};
  int32_t  reti = 0;

  reti = taosThreadCreate(NULL, NULL, funcPtr200, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadCreate(&tid1, NULL, NULL, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadCreate(&tid1, NULL, funcPtr200, NULL);
  EXPECT_EQ(reti, 0);
  taosMsleep(300);

  (void)taosThreadCancel(tid1);

  reti = taosThreadCreate(&tid2, NULL, funcPtr501, NULL);
  EXPECT_EQ(reti, 0);
  taosMsleep(1000);
  (void)taosThreadCancel(tid2);

  taosThreadDetach(tid1);
  reti = taosThreadCreate(&tid2, NULL, funcPtr502, NULL);
  EXPECT_EQ(reti, 0);
  reti = taosThreadDetach(tid2);

  reti = taosThreadEqual(tid1, tid2);
  EXPECT_NE(reti, 0);

  reti = taosThreadCreate(&tid2, NULL, funcPtrExit1, NULL);
  EXPECT_EQ(reti, 0);
  reti = taosThreadCreate(&tid2, NULL, funcPtrExit2, NULL);
  EXPECT_EQ(reti, 0);

  taosMsleep(1000);

  // reti = taosThreadCreate(&tid2, NULL, funcPtr503, NULL);
  // EXPECT_EQ(reti, 0);
  // taosThreadKill(tid2, SIGINT);

  int32_t            policy;
  struct sched_param para;
  taosThreadGetSchedParam(tid2, &policy, &para);
  taosThreadGetSchedParam(tid2, NULL, &para);
  taosThreadGetSchedParam(tid2, &policy, NULL);
  // taosThreadSetSchedParam(NULL, 0, &para);
  taosThreadSetSchedParam(tid2, 0, &para);

  TdThreadKey key = {0};
  taosThreadKeyCreate(&key, funcPtrKey);
  void *oldVal = taosThreadGetSpecific(key);
  taosThreadSetSpecific(key, oldVal);
  taosThreadKeyDelete(key);
}

TEST(osThreadTests, attr) {
  int32_t      reti = 0;
  TdThreadAttr attr = {0};
  int32_t      param = 0;

  reti = taosThreadAttrInit(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrDestroy(NULL);
  EXPECT_NE(reti, 0);

  (void)taosThreadAttrInit(&attr);

  reti = taosThreadAttrSetDetachState(&attr, PTHREAD_CREATE_JOINABLE);
  EXPECT_EQ(reti, 0);
  reti = taosThreadAttrSetDetachState(&attr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrSetDetachState(NULL, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetDetachState(NULL, &param);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetDetachState(&attr, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetDetachState(&attr, &param);
  EXPECT_EQ(reti, 0);

  reti = taosThreadAttrSetInheritSched(&attr, PTHREAD_INHERIT_SCHED);
  EXPECT_EQ(reti, 0);
  reti = taosThreadAttrSetInheritSched(&attr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrSetInheritSched(NULL, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetInheritSched(NULL, &param);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetInheritSched(&attr, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetInheritSched(&attr, &param);
  EXPECT_EQ(reti, 0);

  struct sched_param schedparam = {0};
  reti = taosThreadAttrGetSchedParam(&attr, &schedparam);
  EXPECT_EQ(reti, 0);
  reti = taosThreadAttrSetSchedParam(&attr, &schedparam);
  EXPECT_EQ(reti, 0);
  schedparam.sched_priority = -1;
  reti = taosThreadAttrSetSchedParam(&attr, &schedparam);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrSetSchedParam(NULL, &schedparam);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetSchedParam(NULL, &schedparam);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetSchedParam(&attr, NULL);
  EXPECT_NE(reti, 0);

  reti = taosThreadAttrSetSchedPolicy(&attr, SCHED_FIFO);
  EXPECT_EQ(reti, 0);
  reti = taosThreadAttrSetSchedPolicy(&attr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrSetSchedPolicy(NULL, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetSchedPolicy(NULL, &param);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetSchedPolicy(&attr, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetSchedPolicy(&attr, &param);
  EXPECT_EQ(reti, 0);

  reti = taosThreadAttrSetScope(&attr, PTHREAD_SCOPE_SYSTEM);
  EXPECT_EQ(reti, 0);
  reti = taosThreadAttrSetScope(&attr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrSetScope(NULL, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetScope(NULL, &param);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetScope(&attr, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetScope(&attr, &param);
  EXPECT_EQ(reti, 0);

  size_t stacksize;
  reti = taosThreadAttrGetStackSize(&attr, &stacksize);
  EXPECT_EQ(reti, 0);
  reti = taosThreadAttrSetStackSize(&attr, stacksize);
  EXPECT_EQ(reti, 0);
  reti = taosThreadAttrSetStackSize(&attr, 2048);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrSetStackSize(NULL, stacksize);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetStackSize(NULL, &stacksize);
  EXPECT_NE(reti, 0);
  reti = taosThreadAttrGetStackSize(&attr, NULL);
  EXPECT_NE(reti, 0);
}

TEST(osThreadTests, cond) {
  int32_t reti = 0;

  reti = taosThreadCondInit(NULL, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondDestroy(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondSignal(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondBroadcast(NULL);
  EXPECT_NE(reti, 0);

  TdThreadCond  cond{0};
  TdThreadMutex mutex = {0};
  reti = taosThreadCondWait(&cond, NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondWait(NULL, &mutex);
  EXPECT_NE(reti, 0);

  struct timespec abstime = {0};
  reti = taosThreadCondTimedWait(&cond, NULL, &abstime);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondTimedWait(NULL, &mutex, &abstime);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondTimedWait(&cond, &mutex, NULL);
  EXPECT_EQ(reti, 0);

  TdThreadCondAttr condattr = {0};
  (void)taosThreadCondAttrInit(&condattr);
  reti = taosThreadCondAttrInit(NULL);
  EXPECT_NE(reti, 0);
  int32_t pshared;
  reti = taosThreadCondAttrGetPshared(&condattr, &pshared);
  EXPECT_EQ(reti, 0);
  reti = taosThreadCondAttrSetPshared(&condattr, pshared);
  EXPECT_EQ(reti, 0);
  reti = taosThreadCondAttrSetPshared(&condattr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondAttrSetPshared(NULL, pshared);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondAttrGetPshared(NULL, &pshared);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondAttrGetPshared(&condattr, NULL);
  EXPECT_NE(reti, 0);

  reti = taosThreadCondAttrSetclock(NULL, -1);
  EXPECT_NE(reti, 0);

  reti = taosThreadCondAttrDestroy(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadCondAttrDestroy(&condattr);
  EXPECT_EQ(reti, 0);
}

TEST(osThreadTests, mutex) {
  int32_t       reti = 0;
  TdThreadMutex mutex;
  reti = taosThreadMutexInit(NULL, 0);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexInit(&mutex, 0);
  EXPECT_EQ(reti, 0);

  reti = taosThreadMutexTryLock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexTryLock(&mutex);
  EXPECT_EQ(reti, 0);
  reti = taosThreadMutexTryLock(&mutex);
  EXPECT_NE(reti, 0);

  reti = taosThreadMutexUnlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexUnlock(&mutex);
  EXPECT_EQ(reti, 0);

  reti = taosThreadMutexLock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexLock(&mutex);
  EXPECT_EQ(reti, 0);
  reti = taosThreadMutexUnlock(&mutex);
  EXPECT_EQ(reti, 0);

  reti = taosThreadMutexDestroy(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexDestroy(&mutex);
  EXPECT_EQ(reti, 0);
}

TEST(osThreadTests, mutexAttr) {
  int32_t           reti = 0;
  TdThreadMutexAttr mutexAttr;
  reti = taosThreadMutexAttrInit(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrInit(&mutexAttr);
  EXPECT_EQ(reti, 0);

  int32_t pshared;
  reti = taosThreadMutexAttrGetPshared(&mutexAttr, &pshared);
  EXPECT_EQ(reti, 0);
  reti = taosThreadMutexAttrSetPshared(&mutexAttr, pshared);
  EXPECT_EQ(reti, 0);
  reti = taosThreadMutexAttrSetPshared(&mutexAttr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrSetPshared(NULL, pshared);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrGetPshared(NULL, &pshared);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrGetPshared(&mutexAttr, NULL);
  EXPECT_NE(reti, 0);

  int32_t kind;
  reti = taosThreadMutexAttrGetType(&mutexAttr, &kind);
  EXPECT_EQ(reti, 0);
  reti = taosThreadMutexAttrSetType(&mutexAttr, kind);
  EXPECT_EQ(reti, 0);
  reti = taosThreadMutexAttrSetType(&mutexAttr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrSetType(NULL, kind);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrGetType(NULL, &kind);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrGetType(&mutexAttr, NULL);
  EXPECT_NE(reti, 0);

  reti = taosThreadMutexAttrDestroy(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadMutexAttrDestroy(&mutexAttr);
  EXPECT_EQ(reti, 0);
}

TEST(osThreadTests, rwlock) {
  int32_t        reti = 0;
  TdThreadRwlock rwlock = {0};
  reti = taosThreadRwlockInit(NULL, 0);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockInit(&rwlock, 0);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockTryRdlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockTryRdlock(&rwlock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockUnlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockUnlock(&rwlock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockRdlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockRdlock(&rwlock);
  EXPECT_EQ(reti, 0);
  reti = taosThreadRwlockUnlock(&rwlock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockDestroy(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockDestroy(&rwlock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockInit(NULL, 0);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockInit(&rwlock, 0);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockTryWrlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockTryWrlock(&rwlock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockUnlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockUnlock(&rwlock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockWrlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockWrlock(&rwlock);
  EXPECT_EQ(reti, 0);
  reti = taosThreadRwlockUnlock(&rwlock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadRwlockDestroy(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockDestroy(&rwlock);
  EXPECT_EQ(reti, 0);
}

/* Three-thread probe of the glibc default: a reader already inside, a writer
 * queued, then a new reader. Reader-prefer lets the new reader in. Writer-prefer
 * (PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP) makes a blocking Rdlock wait.
 * Also checks that a zero-filled lock is usable without Init, which Windows
 * callers rely on.
 *
 * Do not use TryWrlock to decide that the writer is queued. glibc trywrlock
 * returns EBUSY as soon as any reader holds the lock, before the writer thread
 * has entered wrlock. glibc tryrdlock returns EBUSY for writer-prefer only
 * after that writer has installed WRLOCKED (state #4). Windows TryRdlock
 * returns EBUSY only after nWriterWait > 0. A single sample therefore races
 * the writer thread and sees code==0. */
typedef struct {
  TdThreadRwlock *pLock;
  int32_t         stage;
  int32_t         writerEntered;
} SRwlockPreferArg;

static void *rwlockHoldReader(void *param) {
  SRwlockPreferArg *pArg = (SRwlockPreferArg *)param;
  if (taosThreadRwlockRdlock(pArg->pLock) != 0) {
    atomic_store_32(&pArg->stage, -1);
    return NULL;
  }
  atomic_store_32(&pArg->stage, 1);
  while (atomic_load_32(&pArg->stage) == 1) {
    taosMsleep(1);
  }
  (void)taosThreadRwlockUnlock(pArg->pLock);
  return NULL;
}

static void *rwlockWaitWriter(void *param) {
  SRwlockPreferArg *pArg = (SRwlockPreferArg *)param;
  while (atomic_load_32(&pArg->stage) < 1) {
    taosMsleep(1);
  }
  /* Publish only after the thread is about to block. The probe still waits
   * for TryRdlock to observe the queued writer; this flag is not enough. */
  atomic_store_32(&pArg->writerEntered, 1);
  if (taosThreadRwlockWrlock(pArg->pLock) != 0) {
    atomic_store_32(&pArg->stage, -1);
    return NULL;
  }
  (void)taosThreadRwlockUnlock(pArg->pLock);
  return NULL;
}

/* Writer-prefer: spin until TryRdlock fails, which is the first observation
 * that the writer is actually queued. Unlock every successful try so the
 * reader count does not hide the writer. Returns the failing code, or 0 on
 * timeout. */
static int32_t rwlockWaitWriterVisible(TdThreadRwlock *pLock) {
  int64_t startMs = taosGetTimestampMs();
  int32_t code = 0;

  for (;;) {
    code = taosThreadRwlockTryRdlock(pLock);
    if (code != 0) {
      return code;
    }
    if (taosThreadRwlockUnlock(pLock) != 0) {
      return 0;
    }
    if (taosGetTimestampMs() - startMs >= 2000) {
      return 0;
    }
    taosMsleep(1);
  }
}

static void rwlockPreferCheck(int32_t preferWriter, int32_t expectBlocked) {
  TdThreadRwlock     lock = {0};
  /* Linux TdThreadRwlockAttr is pthread_rwlockattr_t, not an int. Zero it;
   * only the writer-prefer path calls AttrInit. */
  TdThreadRwlockAttr attr;
  TdThread           readerTid = {0};
  TdThread           writerTid = {0};
  SRwlockPreferArg   arg = {0};
  int64_t            startMs = 0;
  int32_t            elapsedMs = 0;
  int32_t            code = 0;

  (void)memset(&attr, 0, sizeof(attr));
  if (preferWriter) {
    ASSERT_EQ(taosThreadRwlockAttrInit(&attr), 0);
    taosThreadRwlockAttrSetKindNP(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
    ASSERT_EQ(taosThreadRwlockInit(&lock, &attr), 0);
    ASSERT_EQ(taosThreadRwlockAttrDestroy(&attr), 0);
  } else {
    /* Zero-filled lock, no Init. Linux PTHREAD_RWLOCK_INITIALIZER and the
     * Windows SRWLOCK gate are both all-zero. */
    ASSERT_EQ(taosThreadRwlockTryRdlock(&lock), 0);
    ASSERT_EQ(taosThreadRwlockUnlock(&lock), 0);
  }

  arg.pLock = &lock;
  ASSERT_EQ(taosThreadCreate(&readerTid, NULL, rwlockHoldReader, &arg), 0);
  while (atomic_load_32(&arg.stage) < 1) {
    taosMsleep(1);
  }
  ASSERT_EQ(taosThreadCreate(&writerTid, NULL, rwlockWaitWriter, &arg), 0);

  startMs = taosGetTimestampMs();
  if (expectBlocked) {
    /* First failing TryRdlock is the proof the writer is queued. A single
     * sample before that returns 0 on both glibc and Windows. */
    code = rwlockWaitWriterVisible(&lock);
    EXPECT_NE(code, 0);
    atomic_store_32(&arg.stage, 3);
  } else {
    /* Reader-prefer never makes TryRdlock fail, so wait until the writer
     * thread has at least called Wrlock, then confirm a new reader still
     * gets in. The sleep covers the gap between the flag and the wrlock. */
    while (atomic_load_32(&arg.writerEntered) == 0) {
      ASSERT_LT(taosGetTimestampMs() - startMs, 2000);
      taosMsleep(1);
    }
    taosMsleep(50);
    code = taosThreadRwlockTryRdlock(&lock);
    EXPECT_EQ(code, 0);
    if (code == 0) {
      ASSERT_EQ(taosThreadRwlockUnlock(&lock), 0);
    }
    atomic_store_32(&arg.stage, 3);
  }
  elapsedMs = (int32_t)(taosGetTimestampMs() - startMs);
  EXPECT_LT(elapsedMs, 2000);

  ASSERT_EQ(taosThreadJoin(readerTid, NULL), 0);
  ASSERT_EQ(taosThreadJoin(writerTid, NULL), 0);
  ASSERT_EQ(taosThreadRwlockDestroy(&lock), 0);
}

TEST(osThreadTests, rwlockPrefer) {
  rwlockPreferCheck(0, 0);
  rwlockPreferCheck(1, 1);
}

/* bse/meta/wal pass &pLock->attr into Init. Init must read the kind before it
 * zeroes the lock, otherwise writer-prefer is silently dropped. */
TEST(osThreadTests, rwlockAttrInsideLock) {
  typedef struct {
    TdThreadRwlock     lock;
    TdThreadRwlockAttr attr;
  } SLockWithAttr;
  SLockWithAttr    obj;
  TdThread         readerTid = {0};
  TdThread         writerTid = {0};
  SRwlockPreferArg arg = {0};

  (void)memset(&obj, 0, sizeof(obj));
  ASSERT_EQ(taosThreadRwlockAttrInit(&obj.attr), 0);
  taosThreadRwlockAttrSetKindNP(&obj.attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
  ASSERT_EQ(taosThreadRwlockInit(&obj.lock, &obj.attr), 0);

  arg.pLock = &obj.lock;
  ASSERT_EQ(taosThreadCreate(&readerTid, NULL, rwlockHoldReader, &arg), 0);
  while (atomic_load_32(&arg.stage) < 1) {
    taosMsleep(1);
  }
  ASSERT_EQ(taosThreadCreate(&writerTid, NULL, rwlockWaitWriter, &arg), 0);
  /* Same race as rwlockPrefer: TryWrlock fails while readers remain, before
   * the writer is queued. Wait until TryRdlock itself sees the writer. */
  EXPECT_NE(rwlockWaitWriterVisible(&obj.lock), 0);
  atomic_store_32(&arg.stage, 3);
  ASSERT_EQ(taosThreadJoin(readerTid, NULL), 0);
  ASSERT_EQ(taosThreadJoin(writerTid, NULL), 0);
  ASSERT_EQ(taosThreadRwlockDestroy(&obj.lock), 0);
}

TEST(osThreadTests, rdlockAttr) {
  int32_t            reti = 0;
  TdThreadRwlockAttr rdlockAttr;
  reti = taosThreadRwlockAttrInit(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockAttrInit(&rdlockAttr);
  EXPECT_EQ(reti, 0);

  int32_t pshared;
  reti = taosThreadRwlockAttrGetPshared(&rdlockAttr, &pshared);
  EXPECT_EQ(reti, 0);
  reti = taosThreadRwlockAttrSetPshared(&rdlockAttr, pshared);
  EXPECT_EQ(reti, 0);
  reti = taosThreadRwlockAttrSetPshared(&rdlockAttr, -1);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockAttrSetPshared(NULL, pshared);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockAttrGetPshared(NULL, &pshared);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockAttrGetPshared(&rdlockAttr, NULL);
  EXPECT_NE(reti, 0);

  reti = taosThreadRwlockAttrDestroy(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadRwlockAttrDestroy(&rdlockAttr);
  EXPECT_EQ(reti, 0);
}

TEST(osThreadTests, rwlockZeroInitAndTryLock) {
#if defined(WINDOWS) || defined(__APPLE__) || defined(_TD_DARWIN_64)
  /* Custom implementations keep zero-filled never-initialized locks valid:
   * unlock must not crash. glibc's pthread_rwlock_unlock on an unheld or
   * uninitialized lock is undefined, so skip only the native POSIX path. */
  TdThreadRwlock *pUninit = (TdThreadRwlock *)taosMemoryCalloc(1, sizeof(TdThreadRwlock));
  ASSERT_NE(pUninit, nullptr);
  (void)taosThreadRwlockUnlock(pUninit);
  taosMemoryFree(pUninit);
#endif

  TdThreadRwlock *pLock = (TdThreadRwlock *)taosMemoryCalloc(1, sizeof(TdThreadRwlock));
  ASSERT_NE(pLock, nullptr);

  EXPECT_EQ(taosThreadRwlockTryRdlock(pLock), 0);
  EXPECT_NE(taosThreadRwlockTryWrlock(pLock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(pLock), 0);

  EXPECT_EQ(taosThreadRwlockTryWrlock(pLock), 0);
  EXPECT_NE(taosThreadRwlockTryRdlock(pLock), 0);
  EXPECT_NE(taosThreadRwlockTryWrlock(pLock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(pLock), 0);

  EXPECT_EQ(taosThreadRwlockRdlock(pLock), 0);
  EXPECT_EQ(taosThreadRwlockTryRdlock(pLock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(pLock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(pLock), 0);

  EXPECT_EQ(taosThreadRwlockDestroy(pLock), 0);
  taosMemoryFree(pLock);

#if defined(__APPLE__) || defined(_TD_DARWIN_64)
  TdThreadRwlock lock = {0};
  ASSERT_EQ(taosThreadRwlockInit(&lock, NULL), 0);
  EXPECT_NE(taosThreadRwlockUnlock(&lock), 0);
  EXPECT_EQ(taosThreadRwlockDestroy(&lock), 0);
#endif
}

#if defined(__APPLE__) || defined(_TD_DARWIN_64)
typedef struct {
  TdThreadRwlock  *pLock;
  int32_t volatile ready;
  int32_t volatile done;
  int32_t          ret;
} SRwlockDarwinArg;

static void *rwlockDarwinUnlockThread(void *param) {
  SRwlockDarwinArg *pArg = (SRwlockDarwinArg *)param;
  pArg->ret = taosThreadRwlockUnlock(pArg->pLock);
  atomic_store_32(&pArg->done, 1);
  return NULL;
}

static void *rwlockDarwinWrlockThread(void *param) {
  SRwlockDarwinArg *pArg = (SRwlockDarwinArg *)param;
  atomic_store_32(&pArg->ready, 1);
  pArg->ret = taosThreadRwlockWrlock(pArg->pLock);
  if (pArg->ret == 0) {
    pArg->ret = taosThreadRwlockUnlock(pArg->pLock);
  }
  atomic_store_32(&pArg->done, 1);
  return NULL;
}

TEST(osThreadTests, rwlockDarwinSemantics) {
  TdThreadRwlock lock = {0};
  ASSERT_EQ(taosThreadRwlockInit(&lock, NULL), 0);

  TdThreadRwlockAttr attr;
  ASSERT_EQ(taosThreadRwlockAttrInit(&attr), 0);
  EXPECT_NE(taosThreadRwlockAttrSetPshared(&attr, PTHREAD_PROCESS_SHARED), 0);
  EXPECT_EQ(taosThreadRwlockAttrDestroy(&attr), 0);

  /* Repeat Init on an idle lock succeeds like glibc and stays usable. */
  EXPECT_EQ(taosThreadRwlockInit(&lock, NULL), 0);
  EXPECT_EQ(taosThreadRwlockTryRdlock(&lock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(&lock), 0);

  /* Repeat Init while read-held returns 0 (glibc lenient reset): the lock is
   * reset to idle and usable again; the old read claim is dropped. */
  ASSERT_EQ(taosThreadRwlockRdlock(&lock), 0);
  EXPECT_EQ(taosThreadRwlockInit(&lock, NULL), 0);
  EXPECT_EQ(taosThreadRwlockTryWrlock(&lock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(&lock), 0);

  /* Destroy while read-held returns 0 and leaves the lock usable. */
  ASSERT_EQ(taosThreadRwlockRdlock(&lock), 0);
  EXPECT_EQ(taosThreadRwlockDestroy(&lock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(&lock), 0);
  EXPECT_EQ(taosThreadRwlockTryRdlock(&lock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(&lock), 0);

  /* Non-owner writer unlock fails; owner unlock succeeds. */
  ASSERT_EQ(taosThreadRwlockWrlock(&lock), 0);
  SRwlockDarwinArg arg;
  memset(&arg, 0, sizeof(arg));
  arg.pLock = &lock;
  TdThread tid;
  ASSERT_EQ(taosThreadCreate(&tid, NULL, rwlockDarwinUnlockThread, &arg), 0);
  ASSERT_EQ(taosThreadJoin(tid, NULL), 0);
  EXPECT_NE(arg.ret, 0);
  EXPECT_EQ(taosThreadRwlockUnlock(&lock), 0);

  /* Destroy while a writer is waiting returns 0 and keeps the lock usable. */
  ASSERT_EQ(taosThreadRwlockRdlock(&lock), 0);
  memset(&arg, 0, sizeof(arg));
  arg.pLock = &lock;
  ASSERT_EQ(taosThreadCreate(&tid, NULL, rwlockDarwinWrlockThread, &arg), 0);
  int64_t startMs = taosGetTimestampMs();
  while (atomic_load_32(&arg.ready) == 0 && taosGetTimestampMs() - startMs < 2000) {
    taosMsleep(1);
  }
  ASSERT_EQ(atomic_load_32(&arg.ready), 1);
  taosMsleep(5);
  EXPECT_EQ(taosThreadRwlockDestroy(&lock), 0);
  EXPECT_EQ(taosThreadRwlockUnlock(&lock), 0);
  ASSERT_EQ(taosThreadJoin(tid, NULL), 0);
  EXPECT_EQ(arg.ret, 0);
  EXPECT_EQ(taosThreadRwlockDestroy(&lock), 0);
}
#endif

#if !defined(WINDOWS)
typedef struct {
  TdThreadRwlock lock;
  int32_t         value;
  int32_t         check;
} SRwlockStressShared;

typedef struct {
  SRwlockStressShared *shared;
  int32_t              isWriter;
  int32_t              iterations;
  int32_t              ok;
  int32_t volatile     done;
} SRwlockStressArg;

static void rwlockSigurgHandler(int sig) { (void)sig; }

static void *rwlockStressWorker(void *param) {
  SRwlockStressArg    *pArg = (SRwlockStressArg *)param;
  SRwlockStressShared *pShared = pArg->shared;
  pArg->ok = 1;
  for (int32_t i = 0; i < pArg->iterations && pArg->ok; ++i) {
    if (pArg->isWriter) {
      if (taosThreadRwlockWrlock(&pShared->lock) != 0) {
        pArg->ok = 0;
        break;
      }
      pShared->value += 1;
      if ((i & 63) == 0) taosMsleep(1);
      pShared->check = pShared->value * 2;
      if (taosThreadRwlockUnlock(&pShared->lock) != 0) {
        pArg->ok = 0;
        break;
      }
    } else {
      if (taosThreadRwlockRdlock(&pShared->lock) != 0) {
        pArg->ok = 0;
        break;
      }
      int32_t v = pShared->value;
      int32_t c = pShared->check;
      if (c != v * 2) pArg->ok = 0;
      if (taosThreadRwlockUnlock(&pShared->lock) != 0) {
        pArg->ok = 0;
        break;
      }
    }
  }
  atomic_store_32(&pArg->done, 1);
  return NULL;
}

static int32_t rwlockStressRunChild(void) {
  const int32_t kWorkers = 6;
  const int32_t kWriterIters = 3000;
  const int32_t kReaderIters = 15000;

  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = rwlockSigurgHandler;
  sigemptyset(&sa.sa_mask);
  if (sigaction(SIGURG, &sa, NULL) != 0) return 10;

  SRwlockStressShared *pShared = (SRwlockStressShared *)taosMemoryCalloc(1, sizeof(SRwlockStressShared));
  SRwlockStressArg    *pArgs = (SRwlockStressArg *)taosMemoryCalloc(kWorkers, sizeof(SRwlockStressArg));
  TdThread            *pTids = (TdThread *)taosMemoryCalloc(kWorkers, sizeof(TdThread));
  if (pShared == NULL || pArgs == NULL || pTids == NULL) return 11;
  if (taosThreadRwlockInit(&pShared->lock, NULL) != 0) return 12;

  for (int32_t i = 0; i < kWorkers; ++i) {
    pArgs[i].shared = pShared;
    pArgs[i].isWriter = (i >= 4) ? 1 : 0;
    pArgs[i].iterations = pArgs[i].isWriter ? kWriterIters : kReaderIters;
    if (taosThreadCreate(&pTids[i], NULL, rwlockStressWorker, &pArgs[i]) != 0) return 13;
  }

  int64_t startMs = taosGetTimestampMs();
  bool    allDone = false;
  bool    timedOut = false;
  while (!allDone) {
    allDone = true;
    for (int32_t i = 0; i < kWorkers; ++i) {
      if (atomic_load_32(&pArgs[i].done) == 0) {
        allDone = false;
        (void)taosThreadKill(pTids[i], SIGURG);
      }
    }
    if (!allDone) {
      if (taosGetTimestampMs() - startMs > 20000) {
        timedOut = true;
        break;
      }
      taosMsleep(1);
    }
  }
  if (timedOut) return 14;

  for (int32_t i = 0; i < kWorkers; ++i) {
    if (taosThreadJoin(pTids[i], NULL) != 0) return 15;
    if (pArgs[i].ok == 0) return 16;
  }
  if (pShared->value != 2 * kWriterIters) return 17;
  if (pShared->check != pShared->value * 2) return 18;
  if (taosThreadRwlockDestroy(&pShared->lock) != 0) return 19;
  taosMemoryFree(pArgs);
  taosMemoryFree(pTids);
  taosMemoryFree(pShared);
  return 0;
}

static bool rwlockStressGetSelfPath(char *buf, size_t size) {
#if defined(__APPLE__) || defined(_TD_DARWIN_64)
  uint32_t len = (uint32_t)size;
  return _NSGetExecutablePath(buf, &len) == 0;
#else
  ssize_t n = readlink("/proc/self/exe", buf, size - 1);
  if (n <= 0 || (size_t)n >= size) return false;
  buf[n] = 0;
  return true;
#endif
}

extern char **environ;

TEST(osThreadTests, rwlockSignalStress) {
  /* Run the stress in a fresh filtered copy of this test binary so no threads
   * from earlier gtest cases exist at fork time. Build argv/envp before fork;
   * the child only calls async-signal-safe execve/_exit. A hang is still
   * bounded by alarm(30) in direct mode. */
  if (getenv("TD_RWLOCK_STRESS_DIRECT") == NULL) {
    char exePath[PATH_MAX] = {0};
    if (!rwlockStressGetSelfPath(exePath, sizeof(exePath))) {
      FAIL() << "failed to resolve test executable path";
      return;
    }
    size_t envCount = 0;
    while (environ[envCount] != NULL) envCount++;
    char **envp = (char **)taosMemoryCalloc(envCount + 2, sizeof(char *));
    char **argv = (char **)taosMemoryCalloc(3, sizeof(char *));
    if (envp == NULL || argv == NULL) {
      taosMemoryFree(argv);
      taosMemoryFree(envp);
      FAIL() << "failed to allocate execve argv/envp";
      return;
    }
    for (size_t i = 0; i < envCount; ++i) envp[i] = environ[i];
    envp[envCount] = (char *)"TD_RWLOCK_STRESS_DIRECT=1";
    envp[envCount + 1] = NULL;
    argv[0] = exePath;
    argv[1] = (char *)"--gtest_filter=osThreadTests.rwlockSignalStress";
    argv[2] = NULL;
    pid_t pid = fork();
    if (pid == 0) {
      execve(exePath, argv, envp);
      _exit(127);
    }
    int   status = 0;
    pid_t waited = (pid >= 0) ? waitpid(pid, &status, 0) : -1;
    taosMemoryFree(argv);
    taosMemoryFree(envp);
    ASSERT_GE(pid, 0);
    ASSERT_EQ(waited, pid);
    if (WIFSIGNALED(status)) {
      FAIL() << "child killed by signal " << WTERMSIG(status);
      return;
    }
    ASSERT_TRUE(WIFEXITED(status));
    if (WEXITSTATUS(status) == 127) {
      FAIL() << "execve failed for " << exePath;
      return;
    }
    EXPECT_EQ(WEXITSTATUS(status), 0);
    return;
  }

  alarm(30);
  _exit(rwlockStressRunChild());
}
#endif

TEST(osThreadTests, spinlock) {
  int32_t reti = 0;

  TdThreadSpinlock lock = {0};
  reti = taosThreadSpinInit(&lock, -1);
  EXPECT_EQ(reti, 0);
  reti = taosThreadSpinLock(&lock);
  EXPECT_EQ(reti, 0);
  reti = taosThreadSpinTrylock(&lock);
  EXPECT_NE(reti, 0);
  reti = taosThreadSpinUnlock(&lock);
  EXPECT_EQ(reti, 0);
  reti = taosThreadSpinDestroy(&lock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadSpinInit(&lock, -1);
  EXPECT_EQ(reti, 0);
  reti = taosThreadSpinTrylock(&lock);
  EXPECT_EQ(reti, 0);
  reti = taosThreadSpinUnlock(&lock);
  EXPECT_EQ(reti, 0);
  reti = taosThreadSpinDestroy(&lock);
  EXPECT_EQ(reti, 0);

  reti = taosThreadSpinInit(NULL, 0);
  EXPECT_NE(reti, 0);
  reti = taosThreadSpinLock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadSpinTrylock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadSpinUnlock(NULL);
  EXPECT_NE(reti, 0);
  reti = taosThreadSpinDestroy(NULL);
  EXPECT_NE(reti, 0);
}

TEST(osThreadTests, others) {
  taosThreadTestCancel();
  taosThreadClear(NULL);

  TdThread  tid1 = {0};
  TdThread  tid2 = {0};
  TdThread *thread = &tid1;
  taosResetPthread(NULL);
  taosResetPthread(thread);

  bool retb = taosComparePthread(tid1, tid2);
  EXPECT_TRUE(retb);

  int32_t ret32 = taosGetAppName(NULL, NULL);
  EXPECT_NE(ret32, 0);

  char    name[32] = {0};
  int32_t pid;
  ret32 = taosGetPIdByName(name, NULL);
  EXPECT_NE(ret32, 0);
  ret32 = taosGetPIdByName(NULL, &pid);
  EXPECT_NE(ret32, 0);

  ret32 = tsem_timewait(NULL, 124);
  EXPECT_NE(ret32, 0);
  ret32 = tsem_wait(NULL);
  EXPECT_NE(ret32, 0);
  ret32 = tsem2_init(NULL, 0, 0);
  EXPECT_NE(ret32, 0);
  ret32 = tsem_post(NULL);
  EXPECT_NE(ret32, 0);
  ret32 = tsem_destroy(NULL);
  EXPECT_NE(ret32, 0);
  ret32 = tsem2_post(NULL);
  EXPECT_NE(ret32, 0);
  ret32 = tsem2_destroy(NULL);
  EXPECT_NE(ret32, 0);
  ret32 = tsem2_wait(NULL);
  EXPECT_NE(ret32, 0);
  ret32 = tsem2_timewait(NULL, 128);
  EXPECT_NE(ret32, 0);
}