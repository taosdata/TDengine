/*
 * Copyright (c) 2026 TAOS Data, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#ifndef _TD_CLIENT_TMQ_CQ_RESULT_H_
#define _TD_CLIENT_TMQ_CQ_RESULT_H_

#include "clientTmqCqQuery.h"

#ifdef __cplusplus
extern "C" {
#endif

SCqRspObj* tmqCqResultCreate(tmq_t* tmq, const SCqClientTopic* topic, const SCqFetchOutcome* outcome,
                             int64_t resultCommitOffset, bool hasResultCommitOffset,
                             bool retainSource);
void       tmqCqResultDestroy(SCqRspObj* result);
TAOS_RES*  tmqCqResultDelegate(TAOS_RES* result);
bool       tmqCqResultStopped(TAOS_RES* result);

#ifdef BUILD_TEST_SEAM
void tmqCqTestSetResultWrapFailures(int32_t count);
#endif

#ifdef __cplusplus
}
#endif

#endif
