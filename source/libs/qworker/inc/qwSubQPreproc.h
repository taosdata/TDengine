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

#ifndef TD_QW_SUBQ_PREPROC_H
#define TD_QW_SUBQ_PREPROC_H

#include "querynodes.h"
#include "tdatablock.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef enum EQWSubQPreprocAction {
  QW_SUBQ_PREPROC_PASS,
  QW_SUBQ_PREPROC_EMIT_BLOCK,
  QW_SUBQ_PREPROC_SKIP,
  QW_SUBQ_PREPROC_EARLY_STOP,
  // A fallback may have pending rows with a different schema. Send them before the borrowed input.
  QW_SUBQ_PREPROC_EMIT_AND_PASS,
} EQWSubQPreprocAction;

typedef struct SQWSubQPreproc SQWSubQPreproc;

static inline bool qwSubQPreprocSupported(ESubQueryType type) {
  // Legacy planners use COLUMN even when consumer equality depends on insertion order.
  return subqueryCanPreprocessColumn(type) || type == E_SUB_QUERY_ROWNUM;
}

int32_t qwSubQPreprocCreate(ESubQueryType type, SQWSubQPreproc** ppCtx);
void    qwSubQPreprocDestroy(SQWSubQPreproc** ppCtx);
int32_t qwSubQPreprocProcess(SQWSubQPreproc* pCtx, const SSDataBlock* pIn, EQWSubQPreprocAction* pAction,
                             SSDataBlock** ppOut, bool* pOwnOut);
int32_t qwSubQPreprocFlush(SQWSubQPreproc* pCtx, SSDataBlock** ppOut);

#ifdef __cplusplus
}
#endif
#endif
