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

#ifndef _TD_MND_XNODE_H_
#define _TD_MND_XNODE_H_

#include "mndInt.h"
#include "tjson.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef enum {
  XNODE_SHOW_OUTPUT_PLAINTEXT = 0,
  XNODE_SHOW_OUTPUT_MASKED = 1,
  XNODE_SHOW_OUTPUT_ENCRYPTED = 2,
} EXnodeShowOutputMode;

typedef enum {
  XNODED_CREATE,
  XNODED_CANCEL,
  XNODED_DROP,
  XNODED_DRAIN,
  XNODED_UNDRAIN,
  XNODED_STATUS,
  XNODED_TARGET_CHECK,
  XNODED_TASK_CHECK,
  XNODED_TASK_START,
  XNODED_TASK_STOP,
  XNODED_TASK_DROP,
  XNODED_TASK_CLEANUP,
  XNODED_REBALANCE_MANUAL,
  XNODED_REBALANCE_AUTO,
  XNODED_AGENT_ADD,
  XNODED_AGENT_DROP,
  XNODED_OP_COUNT,
  XNODED_TASK_PROPOSE,
  XNODED_CONTROL_CHANGED,
} EXnodedOp;

typedef struct {
  long        status;
  bool        isJson;
  const char *data;
  size_t      dataLen;
} SXnodedResponse;

typedef struct {
  int32_t xnodeId;
  int32_t taskId;
  int32_t jobId;
  int32_t agentId;
} SXnodedRequestTarget;

int32_t mndXnodedRequest(EXnodedOp op, const char *url, SXnodedRequestTarget target, int64_t timeout, const char *body,
                          SRpcMsg *pReq, SJson **ppJson);
int32_t mndHandleXnodedResponse(EXnodedOp op, SXnodedRequestTarget target, const SXnodedResponse *pRsp, SRpcMsg *pReq,
                                 SJson **ppJson);
int32_t mndRunXnodeWrite(SMnode *pMnode, FMndXnodeWrite writeFp, void *arg);
int32_t mndXnodeResolveShowMode(int32_t protection, int8_t requestMode, int8_t *effectiveMode);
bool    mndXnodeShowFilterMatches(int8_t filterType, int64_t filterValue, int32_t taskId, int32_t jobTaskId);
int32_t mndXnodeMaskDsnForShow(const char *dsn, int32_t dsnLen, char **masked, int32_t *maskedLen);
int32_t mndXnodeProjectJobConfigForShow(SShowObj *pShow, const char *config, int32_t configLen, char **projected,
                                        int32_t *projectedLen);
int32_t mndXnodeFinishShowProtection(SShowObj *pShow);
void    mndXnodeCleanupShowProtection(SShowObj *pShow);
int32_t mndXnodeProtectHttpTaskDsns(char **fromDsn, char **toDsn);

// Six-star write semantics for CREATE/ALTER XNODE TASK/JOB (xnodeDsnProtection=1).
// The numeric values are the C mapping of the stable cross-language six-star error
// registry; they must stay in one-to-one correspondence with the canonical IDs and
// are the only values tests may compare against the fixture error_id strings:
//   1 INPUT_TYPE_INVALID        <-> 40 SIXSTAR_INPUT_TYPE_INVALID
//   2 (retired, not reused)     <-> 41 SIXSTAR_PERCENT_ENCODING_INVALID (retired)
//   3 FIELD_AMBIGUOUS           <-> 42 SIXSTAR_FIELD_AMBIGUOUS
//   4 CREATE_MASKED             <-> 43 SIXSTAR_CREATE_MASKED
//   5 KEEP_MISSING              <-> 44 SIXSTAR_KEEP_MISSING
//   6 JOB_JSON_INVALID          <-> 45 SIXSTAR_JOB_JSON_INVALID
//   7 CONNECTION_CHANGED        <-> 46 SIXSTAR_CONNECTION_CHANGED
typedef enum {
  XNODE_SIXSTAR_ERROR_NONE = 0,
  XNODE_SIXSTAR_ERROR_INPUT_TYPE_INVALID = 1,
  XNODE_SIXSTAR_ERROR_FIELD_AMBIGUOUS = 3,
  XNODE_SIXSTAR_ERROR_CREATE_MASKED = 4,
  XNODE_SIXSTAR_ERROR_KEEP_MISSING = 5,
  XNODE_SIXSTAR_ERROR_JOB_JSON_INVALID = 6,
  XNODE_SIXSTAR_ERROR_CONNECTION_CHANGED = 7,
} EXnodeSixStarError;

typedef enum {
  XNODE_SIXSTAR_ROLE_USERINFO_PASSWORD = 0,
  XNODE_SIXSTAR_ROLE_QUERY_SENSITIVE = 1,
} EXnodeSixStarSlotRole;

// One sensitive field located inside a raw DSN. Wire key/value are spans of the
// scanned DSN (wireKeyOff is XNODE_SIXSTAR_WIRE_KEY_NONE for the userinfo
// password, which has no key); decoded/normalized copies are owned by the slot
// and freed by mndXnodeSixStarFreeSlots().
#define XNODE_SIXSTAR_WIRE_KEY_NONE (-1)
typedef struct {
  int32_t role;
  int32_t wireKeyOff;
  int32_t wireKeyLen;
  int32_t wireValueOff;
  int32_t wireValueLen;
  int32_t duplicateOrdinal;
  char   *decodedKey;
  int32_t decodedKeyLen;
  char   *normalizedKey;
  int32_t normalizedKeyLen;
  char   *decodedValue;
  int32_t decodedValueLen;
} SXnodeSixStarSlot;

// Three-state field: ptr == NULL means the whole field is omitted; ptr != NULL
// with len == 0 is a present but empty field, which is scanned and merged like
// any other value.
typedef struct {
  const char *ptr;
  int32_t     len;
} SXnodeSixStarField;

typedef enum {
  XNODE_SIXSTAR_DIRECTION_FROM = 0,
  XNODE_SIXSTAR_DIRECTION_TO = 1,
} EXnodeSixStarDirection;

// isJob selects which candidate/old field pairs are consumed: isJob == true
// merges only candidateConfig/oldConfig, isJob == false merges only
// candidateFrom/oldFrom and candidateTo/oldTo. Fields of the other direction
// are ignored and must be left zeroed by the caller. create selects the write
// stage: CREATE rejects any six-star marker (XNODE_SIXSTAR_ERROR_CREATE_MASKED),
// ALTER treats an exact "******" as KEEP and requires the corresponding
// committed old field (otherwise XNODE_SIXSTAR_ERROR_KEEP_MISSING).
typedef struct {
  bool              create;
  bool              protectionEnabled;
  bool              isJob;
  SXnodeSixStarField oldFrom;
  SXnodeSixStarField oldTo;
  SXnodeSixStarField oldConfig;
  SXnodeSixStarField candidateFrom;
  SXnodeSixStarField candidateTo;
  SXnodeSixStarField candidateConfig;
  int32_t           maxFromLen;
  int32_t           maxToLen;
  int32_t           maxConfigLen;
  int32_t           direction;
  int32_t           oldVia;
  int32_t           candidateVia;
} SXnodeSixStarMergeInput;

// Accepted merge result. Buffers are NUL-terminated, owned by the caller and
// released with mndXnodeSixStarMergeOutputFree(); a NULL pointer marks an
// omitted field.
typedef struct {
  char   *from;
  int32_t fromLen;
  char   *to;
  int32_t toLen;
  char   *config;
  int32_t configLen;
} SXnodeSixStarMergeOutput;

int32_t mndXnodeSixStarScanDsn(const char *dsn, int32_t dsnLen, SXnodeSixStarSlot **ppSlots, int32_t *pNumSlots,
                               int32_t *pSixStarError);
void    mndXnodeSixStarFreeSlots(SXnodeSixStarSlot *pSlots, int32_t numSlots);
// On failure the merge has already released and zeroed *pOutput, so the caller
// may still pass it to mndXnodeSixStarMergeOutputFree() without risking a
// double free.
int32_t mndXnodeSixStarMerge(const SXnodeSixStarMergeInput *pInput, SXnodeSixStarMergeOutput *pOutput,
                             int32_t *pSixStarError);
void    mndXnodeSixStarMergeOutputFree(SXnodeSixStarMergeOutput *pOutput);

#define TSDB_XNODE_VER_NUMBER    1
#define TSDB_XNODE_EXEC_VER      2
#define XNODE_PLAN_UNSET         (-1)

typedef enum {
  XNODE_TASK_TYPE_NORMAL = 0,
  XNODE_TASK_TYPE_REPLICA = 1,
} EXnodeTaskType;

typedef enum {
  XNODE_TASK_CHECK_RDB_PENDING = -1,
  XNODE_TASK_CHECK_CREATE_VALIDATED = -2,
} EXnodeTaskCheckStage;

int32_t mndXnodeCheckReservedReplicaParam(const char *dsn, int32_t len, const char **reservedParam);
int32_t mndXnodeCheckTaskType(SMCreateXnodeTaskReq *pCreate, int8_t *type, const char **reservedParam);
int32_t mndXnodeValidateTaskUpdate(const SXnodeTaskObj *pOld, const SMUpdateXnodeTaskReq *pUpdate,
                                   bool controllerRequest);
int32_t mndXnodeBuildHttpTaskBody(const SXnodeTaskObj *pObj, char **ppContStr);
bool    mndXnodeTaskControllerRequest(SMnode *pMnode, const SRpcMsg *pReq);
int32_t mndXnodePersistDeletionStatus(SMnode *pMnode, const SXnodeTaskObj *pObj, const char *status,
                                       const char *reason, int64_t version);

/* Desired state of an XNode task/job persisted in mnode and exposed via
 * SHOW ... desired_state. Only STOPPED and RUNNING are valid storage values;
 * UNKNOWN is only used as an in-memory fallback when decoding rows written by
 * older versions, and must never be written back to sdb raw.
 */
typedef enum {
  XNODE_TASK_DESIRED_STATE_UNKNOWN = 0,
  XNODE_TASK_DESIRED_STATE_STOPPED = 1,
  XNODE_TASK_DESIRED_STATE_RUNNING = 2,
} EXnodeTaskDesiredState;

int32_t mndInitXnode(SMnode* pMnode);
int32_t mndInitXnodeNotifier(SMnode *node);
void    mndCleanupXnodeNotifier(SMnode *node);
void    mndXnodeCommitted(SMnode *node, const SArray *actions);
void    mndCleanupXnode(SMnode* pMnode);
void    mndRetrieveTasks(SMnode* pMnode, SArray* pFc, SArray* pAd);
void    mndXnodeHandleBecomeLeader(SMnode* pMnode);
void    mndXnodeHandleBecomeNotLeader();
int32_t mndSetXnodeBlobColumn(SColumnInfoData* pColInfo, int32_t row, const char* data,
                              int32_t storedLen);
int32_t mndGetXnodeShowStatus(SXnodeObj* pObj, char* status, int32_t statusLen);

#ifdef __cplusplus
}
#endif

#endif /*_TD_MND_ANODE_H_*/
