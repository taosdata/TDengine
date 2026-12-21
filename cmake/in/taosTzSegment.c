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

// Compile with tzcode so struct state stays private to this translation unit.
#include "localtime.c"
#include "taosTzSegment.h"

int taosTzSegment(void *rules, int64_t sec, int64_t *from, int64_t *until,
                  int64_t *safeFrom, int64_t *safeUntil) {
  const struct state *sp = rules;
  if (sizeof(time_t) != sizeof(int64_t) || !TYPE_SIGNED(time_t) || !sp ||
      !from || !until || !safeFrom || !safeUntil || leapcount(sp) ||
      sp->typecnt <= 0 || sec == INT64_MAX) {
    return 0;
  }

  // Match localsub's type 0 before the first transition and in fixed zones.
  int lo = 0;
  int hi = sp->timecnt;
  while (lo < hi) {
    int mid = lo + (hi - lo) / 2;
    if (sec < sp->ats[mid]) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  // Stop at the last explicit transition if tzcode extrapolates beyond it.
  if (lo == sp->timecnt && sp->goahead) {
    return 0;
  }

  int64_t offset = sp->ttis[lo ? sp->types[lo - 1] : 0].tt_utoff;
  int64_t minOffset = offset;
  int64_t maxOffset = offset;
  for (int i = 0; i < sp->typecnt; ++i) {
    int64_t value = sp->ttis[i].tt_utoff;
    if (value < minOffset) minOffset = value;
    if (value > maxOffset) maxOffset = value;
  }
  if (minOffset < -SECSPERDAY || maxOffset > SECSPERDAY) {
    return 0;
  }

  // A second UTC solution is sec + offset - otherOffset. Keep every
  // possible solution in the same segment to exclude repeated local times.
  int64_t begin = lo ? sp->ats[lo - 1] : INT64_MIN;
  int64_t end = lo < sp->timecnt ? sp->ats[lo] : INT64_MAX;
  int64_t left = maxOffset - offset;
  int64_t right = offset - minOffset;
  if (begin > INT64_MAX - left || end < INT64_MIN + right ||
      begin + left >= end - right) {
    return 0;
  }
  *from = begin;
  *until = end;
  *safeFrom = begin + left;
  *safeUntil = end - right;
  return 1;
}
