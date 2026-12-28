/*
 * Copyright (c) 2024 TAOS Data, Inc. <jhtao@taosdata.com>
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

#ifndef _BSD_SOURCE
#define _BSD_SOURCE
#endif
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#ifndef _XOPEN_SOURCE
#define _XOPEN_SOURCE
#endif
#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include <locale.h>
#ifdef __APPLE__
#include <xlocale.h>
#endif
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#include "os.h"
#include "tcompare.h"
#include "tconv.h"
#include "regexCancelTest.h"

#ifndef WINDOWS
// Keep the worker in C so pthread cleanup registration does not depend on
// C++ exception landing pads at every asynchronously cancellable instruction.
typedef struct {
  void            *charset;
  int8_t           started;
  bool             cleaned;
  bool             restored;
  bool             useMatcher;
  bool             failed;
  SRegexMatcher   *heldMatcher;
  locale_t         original;
} SRegexCancelTest;

static void regexCancelAbort(const char *call, int32_t code) {
  fprintf(stderr, "regex cancellation: %s failed, code:%d\n", call, code);
  abort();
}

static void regexCancelCleanup(void *arg) {
  SRegexCancelTest *state = (SRegexCancelTest *)arg;
  state->cleaned = true;
  // Asynchronous cancellation runs this handler in signal context. POSIX does
  // not guarantee that uselocale is async-signal-safe; this test relies on the
  // glibc/macOS implementations, which only access thread-local state here.
  state->restored = uselocale((locale_t)0) == state->original;
}

static void *regexCancelableWorker(void *arg) {
  SRegexCancelTest *state = (SRegexCancelTest *)arg;
  state->original = uselocale((locale_t)0);
  taosThreadCleanupPush(regexCancelCleanup, state);
  int32_t code = taosThreadSetCancelType(PTHREAD_CANCEL_ASYNCHRONOUS, NULL);
  if (code != 0) regexCancelAbort("taosThreadSetCancelType", code);
  atomic_store_8(&state->started, 1);
  if (state->charset == NULL) {
    // Exercise cancellation at ordinary instructions, without a function-call
    // landing pad or a deferred cancellation point to run the cleanup for us.
    for (;;) {
#ifndef __linux__
      taosThreadTestCancel();
#endif
    }
  }
  for (;;) {
    if (state->useMatcher) {
      // Acquire publishes directly into state->heldMatcher before restoring
      // cancellation, so the joined caller can return a handle left behind by
      // a pending asynchronous cancellation.
      if (taosRegexMatcherAcquire("^(.{1})$", 0, state->charset, &state->heldMatcher) == TSDB_CODE_SUCCESS &&
          state->heldMatcher != NULL) {
        if (taosRegexMatcherMatch(state->heldMatcher, "\xe4\xb8\xad") != 0) state->failed = true;
        // Clear the shared slot while cancellation is disabled so the join
        // cleanup cannot double-release a handle that is already returned.
        // Use the engine's order: switch to deferred before disabling, and
        // check both calls so a failure cannot leave the release unprotected.
        int32_t previousType = 0;
        int32_t previousCancel = 0;
        code = taosThreadSetCancelType(PTHREAD_CANCEL_DEFERRED, &previousType);
        if (code != 0) regexCancelAbort("taosThreadSetCancelType", code);
        code = taosThreadSetCancelState(PTHREAD_CANCEL_DISABLE, &previousCancel);
        if (code != 0) regexCancelAbort("taosThreadSetCancelState", code);
        SRegexMatcher *matcher = state->heldMatcher;
        state->heldMatcher = NULL;
        taosRegexMatcherRelease(matcher);
        // Restore both settings so the next iteration races cancellation again.
        code = taosThreadSetCancelState(previousCancel, NULL);
        if (code != 0) regexCancelAbort("taosThreadSetCancelState", code);
        code = taosThreadSetCancelType(previousType, NULL);
        if (code != 0) regexCancelAbort("taosThreadSetCancelType", code);
      } else {
        state->failed = true;
      }
    } else {
      (void)taosExecRegexMatchCharset("\xe4\xb8\xad", "^(.{1})$", state->charset);
    }
    taosThreadTestCancel();
  }
  taosThreadCleanupPop(1);
  return NULL;
}

static bool regexCancelLoop(bool useRegex, bool useMatcher) {
  if (useRegex) taosRegexSetPoolSize(1);
  void *charset = useRegex ? taosConvInit("UTF-8") : NULL;
  if (useRegex && charset == NULL) {
    fprintf(stderr, "regex cancellation: UTF-8 converter unavailable\n");
    return false;
  }
  // Warm up the single-slot pool before racing cancellation with borrowing.
  if (useRegex && taosExecRegexMatchCharset("\xe4\xb8\xad", "^(.{1})$", charset) != 0) {
    fprintf(stderr, "regex cancellation: pool warmup failed\n");
    return false;
  }
  int32_t liveBefore = taosRegexMatcherTestLiveCount();
  for (int iteration = 0; iteration < 128; ++iteration) {
    SRegexCancelTest state = {0};
    state.charset = charset;
    state.useMatcher = useMatcher;
    TdThread worker;
    int32_t code = taosThreadCreate(&worker, NULL, regexCancelableWorker, &state);
    if (code != 0) {
      fprintf(stderr, "regex cancellation: create failed, iteration:%d code:%d\n", iteration, code);
      return false;
    }
    while (!atomic_load_8(&state.started)) (void)sched_yield();
    for (int i = 0; i < iteration % 16; ++i) (void)sched_yield();
    code = taosThreadCancel(worker);
    if (code != 0) regexCancelAbort("taosThreadCancel", code);
    void *result = NULL;
    code = taosThreadJoin(worker, &result);
    if (code != 0) regexCancelAbort("taosThreadJoin", code);
    // A cancellation that lands after the handle was published leaves it for
    // the caller (this loop) to return; a leak inside the API has no handle
    // here and is caught by the live-count check below.
    if (state.heldMatcher != NULL) {
      taosRegexMatcherRelease(state.heldMatcher);
      state.heldMatcher = NULL;
    }
    if (!state.cleaned || !state.restored || state.failed) {
      fprintf(stderr, "regex cancellation: iteration:%d cleaned:%d restored:%d failed:%d\n",
              iteration, state.cleaned, state.restored, state.failed);
      return false;
    }
    if (useMatcher && taosRegexMatcherTestLiveCount() != liveBefore) {
      fprintf(stderr, "regex cancellation: leaked matcher handle, iteration:%d live:%d expected:%d\n",
              iteration, taosRegexMatcherTestLiveCount(), liveBefore);
      return false;
    }
    // Check slot/lock release after every cancellation, with a process deadline.
    if (useRegex && taosExecRegexMatchCharset("\xe4\xb8\xad", "^(.{1})$", charset) != 0) {
      fprintf(stderr, "regex cancellation: pool reuse failed, iteration:%d\n", iteration);
      return false;
    }
    if (useMatcher) {
      SRegexMatcher *matcher = NULL;
      if (taosRegexMatcherAcquire("^(.{1})$", 0, charset, &matcher) != TSDB_CODE_SUCCESS || matcher == NULL ||
          taosRegexMatcherMatch(matcher, "\xe4\xb8\xad") != 0) {
        fprintf(stderr, "regex cancellation: matcher reuse failed, iteration:%d\n", iteration);
        taosRegexMatcherRelease(matcher);
        return false;
      }
      taosRegexMatcherRelease(matcher);
      if (taosRegexMatcherTestLiveCount() != liveBefore) {
        fprintf(stderr, "regex cancellation: matcher reuse leaked handle, iteration:%d\n", iteration);
        return false;
      }
    }
  }
  return true;
}

bool regexCancelAndReusePool(bool useRegex) { return regexCancelLoop(useRegex, false); }

bool regexCancelMatcherAndReusePool(bool useRegex) { return regexCancelLoop(useRegex, true); }
#endif
