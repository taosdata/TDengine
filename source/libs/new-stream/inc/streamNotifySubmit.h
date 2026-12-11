/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

#ifndef _TD_STREAM_NOTIFY_SUBMIT_H_
#define _TD_STREAM_NOTIFY_SUBMIT_H_

#include "executor.h"

#ifdef __cplusplus
extern "C" {
#endif

// Builds the single TDMT_VND_SUBMIT body for one unit: one fixed-target table frame addressed to
// target->vgId, carrying one row per unit row and never an auto-create request. pCols is the sink
// column schema as mnode assigned it; the row layout follows it, including the composite key.
// *ppBuf is allocated with rpcMallocCont() and owned by the caller.
int32_t streamNotifySubmitBuildReq(const SStreamNotifyTarget *pTarget, const SSchemaWrapper *pCols,
                                   const SStreamNotifyUnit *pUnit, void **ppBuf, int32_t *pLen);

// Opens the sink of one deployed task: keeps a deep copy of the target and column schema and
// resolves the endpoint of target->vgId once. Close with streamNotifySubmitClose().
int32_t streamNotifySubmitOpen(const SStreamNotifyTarget *pTarget, const SSchemaWrapper *pCols, void **ppContext);
void    streamNotifySubmitClose(void **ppContext);
// The FStreamNotifyUnitSubmit a persist context is opened with.
int32_t streamNotifySubmitUnit(void *pParam, const SStreamNotifyUnit *pUnit, int8_t *pResult);

#ifdef __cplusplus
}
#endif

#endif /*_TD_STREAM_NOTIFY_SUBMIT_H_*/
