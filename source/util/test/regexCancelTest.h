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

#ifndef _TD_REGEX_CANCEL_TEST_H_
#define _TD_REGEX_CANCEL_TEST_H_

#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

// Test-only helper. Runs 128 asynchronous cancellation probes and verifies that
// the worker cleanup ran and restored the thread locale. When useRegex is true,
// it also warms up the single-slot regex pool and checks the slot can be reused
// after every cancellation. Returns false on the first failed check.
bool regexCancelAndReusePool(bool useRegex);

// Test-only helper. Same cancellation probes as regexCancelAndReusePool, but the
// worker loops over taosRegexMatcherAcquire/Match/Release so cancellation can
// also land in the matcher handle lifecycle. Every iteration verifies both the
// per-call API and the matcher handle API remain usable afterwards.
bool regexCancelMatcherAndReusePool(bool useRegex);

#ifdef __cplusplus
}
#endif

#endif /* _TD_REGEX_CANCEL_TEST_H_ */
