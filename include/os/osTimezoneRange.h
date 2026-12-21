// Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This program is free software: you can use, redistribute, and/or modify
// it under the terms of the GNU Affero General Public License, version 3
// or later ("AGPL"), as published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful, but WITHOUT
// ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
// FITNESS FOR A PARTICULAR PURPOSE.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

#ifndef TDENGINE_OS_TIMEZONE_RANGE_H
#define TDENGINE_OS_TIMEZONE_RANGE_H

#include "os.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct STzOffsetRange {
  int64_t from;
  int64_t until;
  int64_t safeFrom;
  int64_t safeUntil;
} STzOffsetRange;

bool taosGetTimezoneRange(timezone_t zone, int64_t sec, STzOffsetRange* range);

#ifdef __cplusplus
}
#endif
#endif
