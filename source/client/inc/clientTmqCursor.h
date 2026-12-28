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

#ifndef TDENGINE_SOURCE_CLIENT_INC_CLIENTTMQCURSOR_H_
#define TDENGINE_SOURCE_CLIENT_INC_CLIENTTMQCURSOR_H_

#include <stdint.h>

#include "taos.h"
#include "tmsg.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
  int64_t      consumerId;
  int32_t      vgId;
  int32_t      epoch;
  char         group[TSDB_CGROUP_LEN];
  char         topic[TSDB_TOPIC_FNAME_LEN];
  STqOffsetVal offset;
} SMqCommitCursor;

int32_t tmqEncodeCommitCursor(const SMqCommitCursor* cursor, uint8_t** encoded,
                              int32_t* encodedLen);
int32_t tmqDecodeCommitCursor(const void* encoded, int32_t encodedLen,
                              SMqCommitCursor* cursor);
void    tmqDestroyCommitCursor(SMqCommitCursor* cursor);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_SOURCE_CLIENT_INC_CLIENTTMQCURSOR_H_
