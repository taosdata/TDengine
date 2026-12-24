/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

__declspec(dllimport) int td_colocated_dependency(void);

__declspec(dllexport) int td_colocated_driver_marker(void) {
  return td_colocated_dependency();
}
