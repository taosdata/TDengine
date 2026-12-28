/*
 * Copyright (c) 2026 TAOS Data, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#ifndef _TD_CLIENT_TMQ_CQ_QUERY_H_
#define _TD_CLIENT_TMQ_CQ_QUERY_H_

#include "clientTmq.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SCqQueryExecContext SCqQueryExecContext;

typedef enum ECqFetchOutcomeKind {
  CQ_FETCH_OUTCOME_NONE = 0,
  CQ_FETCH_OUTCOME_BATCH,
  CQ_FETCH_OUTCOME_BATCH_WITH_EOF,
  CQ_FETCH_OUTCOME_EOF,
  CQ_FETCH_OUTCOME_EMPTY_RESULT,
  CQ_FETCH_OUTCOME_WAIT,
  CQ_FETCH_OUTCOME_ERROR,
  CQ_FETCH_OUTCOME_CONTEXT_LOST,
} ECqFetchOutcomeKind;

struct SCqFetchOutcome {
  ECqFetchOutcomeKind kind;
  int32_t             code;
  TAOS_RES*           result;
  int8_t              execMode;
  int8_t              precision;
  int32_t             numOfResCols;
  int64_t             windowStart;
  int64_t             windowEnd;
  int64_t             queryGeneration;
  bool                ownsResult;
  bool                hasSemanticProof;
  bool                eof;
};

int32_t tmqCqCreateQueryContext(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                                int64_t windowEnd, int64_t queryGeneration,
                                SCqQueryExecContext** context);
int32_t tmqCqCreateQueryContextFromDefinition(const SCqDefinition* definition, int32_t accountId,
                                              const char* user, int64_t userId, bool isSuperUser,
                                              bool enableSysInfo, int64_t windowStart, int64_t windowEnd,
                                              int64_t queryGeneration, SCqQueryExecContext** context);
void tmqCqDestroyQueryContext(SCqQueryExecContext** context);
int32_t tmqCqApplyParseContext(SCqQueryExecContext* context, SParseContext* parseContext);
int32_t tmqCqPrepareQuery(SCqQueryExecContext* context, SQuery** query);
int8_t tmqCqGetExecutionMode(const SCqQueryExecContext* context);
TAOS_RES* tmqCqExecuteWindow(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                             int64_t windowEnd, int64_t queryGeneration);
void tmqCqFetchOutcomeReset(SCqFetchOutcome* outcome);
int32_t tmqCqExecuteWindowOutcome(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                                  int64_t windowEnd, int64_t queryGeneration,
                                  SCqFetchOutcome* outcome);
int32_t tmqCqExecuteWindowOutcomeLocked(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                                        int64_t windowEnd, int64_t queryGeneration, bool lockHeld,
                                        SCqFetchOutcome* outcome);
int32_t tmqCqWindowOutcomeStep(tmq_t* tmq, SCqClientTopic* topic, int64_t windowStart,
                               int64_t windowEnd, int64_t queryGeneration, int64_t waitMs,
                               SCqFetchOutcome* outcome);
void    tmqCqWindowOutcomeReset(SCqClientTopic* topic);
#ifdef BUILD_TEST_SEAM
TAOS_RES* tmqCqTestExecuteWindow(tmq_t* tmq, const char* topicName, int64_t windowStart,
                                 int64_t windowEnd, int64_t queryGeneration);
int32_t tmqCqTestExecuteWindowOutcome(tmq_t* tmq, const char* topicName, int64_t windowStart,
                                      int64_t windowEnd, int64_t queryGeneration,
                                      SCqFetchOutcome* outcome);
void tmqCqTestSetSyncSemInitFailure(int8_t enabled);
void tmqCqTestSetSyncSkipDispatch(int8_t enabled);
void tmqCqTestSetSyncWaitMs(int32_t waitMs);
void tmqCqTestSetSyncCallbackDelayMs(int32_t delayMs);
void tmqCqTestSetClosing(tmq_t* tmq, int8_t closing);
int32_t tmqCqTestRequestCount(tmq_t* tmq);
int32_t tmqCqTestSyncCallbackCount(void);
#endif

#ifdef __cplusplus
}
#endif

#endif
