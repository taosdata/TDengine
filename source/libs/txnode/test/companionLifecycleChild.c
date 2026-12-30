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

#include <stdlib.h>
#include <string.h>
#include "uv.h"

enum {
  // Match XNODED_PRIVATE_KEY_CONFIG_EXIT_CODE in txnodeInt.h to verify that
  // configuration errors suppress restarts.
  HANDOFF_PRIVATE_KEY_CONFIG_EXIT_CODE = 78,
  HANDOFF_CHECK_FAILED_EXIT_CODE = 79,
};

static int checkHandoff(void) {
  char expected[4096];
  size_t size = sizeof(expected);
  int status = uv_os_getenv("TXNODE_TEST_EXPECTED_KEY", expected, &size);
  if (status == UV_ENOENT) return 0;
  if (status != 0) return HANDOFF_CHECK_FAILED_EXIT_CODE;
#ifdef WINDOWS
  char listener[128];
  size = sizeof(listener);
  if (uv_os_getenv("XNODED_LISTEN", listener, &size) != 0 || strcmp(listener, "127.0.0.1:6051") != 0) {
    return HANDOFF_CHECK_FAILED_EXIT_CODE;
  }
#endif
  char actual[4096];
  size = sizeof(actual);
  if (uv_os_getenv("XNODED_XNODE_DSN_PRIVATE_KEY_FILE", actual, &size) != 0 || strcmp(actual, expected) != 0) {
    return HANDOFF_CHECK_FAILED_EXIT_CODE;
  }
  uv_fs_t request = {0};
  int descriptor = uv_fs_open(NULL, &request, actual, 0, 0, NULL);
  uv_fs_req_cleanup(&request);
  if (descriptor < 0) return HANDOFF_CHECK_FAILED_EXIT_CODE;
  char content[32] = {0};
  uv_buf_t buffer = uv_buf_init(content, sizeof(content) - 1);
  int count = uv_fs_read(NULL, &request, descriptor, &buffer, 1, 0, NULL);
  uv_fs_req_cleanup(&request);
  int result = count > 0 && strcmp(content, "handoff-private-key") == 0
                   ? HANDOFF_PRIVATE_KEY_CONFIG_EXIT_CODE
                   : HANDOFF_CHECK_FAILED_EXIT_CODE;
  (void)uv_fs_close(NULL, &request, descriptor, NULL);
  uv_fs_req_cleanup(&request);
  return result;
}

static void timeout(uv_timer_t *timer) {
  (void)timer;
  exit(2);
}

int main(void) {
  int handoff = checkHandoff();
  if (handoff != 0) return handoff;
  uv_loop_t  loop;
  uv_pipe_t  pipe;
  uv_timer_t timer;
  if (uv_loop_init(&loop) != 0 || uv_pipe_init(&loop, &pipe, 1) != 0 || uv_pipe_open(&pipe, 0) != 0 ||
      uv_timer_init(&loop, &timer) != 0 || uv_timer_start(&timer, timeout, 15000, 0) != 0) {
    return 1;
  }
  (void)uv_run(&loop, UV_RUN_DEFAULT);
  return 0;
}
