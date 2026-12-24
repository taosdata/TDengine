/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later, as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

#ifndef _TD_QCOST_INT_H_
#define _TD_QCOST_INT_H_

#include "qcost.h"
#include "tdef.h"

#define QCOST_CACHE_CAPACITY 4096
#define QCOST_CACHE_TTL_MS   (60 * 60 * 1000)  // 1 hour

typedef struct {
  char    dbFName[TSDB_DB_FNAME_LEN];
  int32_t vgId;
} SQCostCacheKey;

typedef struct {
  SQCostCacheKey   key;
  SQCostVgroupStats stats;
  int64_t          lastAccessMs;
} SQCostCacheEntry;

typedef struct {
  char     dbFName[TSDB_DB_FNAME_LEN];
  uint64_t tableId;
  int32_t  vgId;
  int32_t  scope;
} SQCostSummaryKey;

typedef struct {
  SQCostSummaryKey key;
  SQCostSummary    summary;
  int64_t          lastAccessMs;
} SQCostSummaryEntry;

#endif  // _TD_QCOST_INT_H_
