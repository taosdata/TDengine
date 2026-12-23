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

#define _DEFAULT_SOURCE

#include "tmsg.h"
#include "tdTestSeam.h"
#include "tglobal.h"

#undef TD_MSG_NUMBER_
#undef TD_MSG_DICT_
#undef TD_MSG_RANGE_CODE_
#define TD_MSG_INFO_
#undef TD_MSG_TYPE_INFO_
#undef TD_MSG_SEG_CODE_
#include "tmsgdef.h"

#undef TD_MSG_NUMBER_
#undef TD_MSG_INFO_
#undef TD_MSG_TYPE_INFO_
#undef TD_MSG_RANGE_CODE_
#define TD_MSG_DICT_
#undef TD_MSG_SEG_CODE_
#include "tmsgdef.h"

#undef TD_MSG_NUMBER_
#undef TD_MSG_INFO_
#undef TD_MSG_TYPE_INFO_
#undef TD_MSG_DICT_
#undef TD_MSG_SEG_CODE_
#define TD_MSG_RANGE_CODE_
#include "tmsgdef.h"
#include "tversion.h"
#ifdef USE_LIBGSASL
#include <gsasl.h>
#endif

#include "streamMsg.h"
#include "tRealloc.h"
#include "tanalytics.h"
#include "tcol.h"
#include "tlog.h"
#include "tsha.h"

#if defined(WINDOWS)
#include <IPHlpApi.h>
#include <WS2tcpip.h>
#include <Winsock2.h>
#endif

// #define DECODESQL()                                                               \
//   do {                                                                            \
//     if (!tDecodeIsEnd(&decoder)) {                                                \
//       TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sqlLen));                       \
//       if (pReq->sqlLen > 0) {                                                     \
//         TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&pReq->sql, NULL)); \
//       }                                                                           \
//     }                                                                             \
//   } while (0)

// #define ENCODESQL()                                                                       \
//   do {                                                                                    \
//     TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sqlLen));                                  \
//     if (pReq->sqlLen > 0) {                                                               \
//       TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->sql, pReq->sqlLen)); \
//     }                                                                                     \
//   } while (0)

// #define FREESQL()                \
//   do {                           \
//     if (pReq->sql != NULL) {     \
//       taosMemoryFree(pReq->sql); \
//     }                            \
//     pReq->sql = NULL;            \
//   } while (0)

static int32_t tSerializeSMonitorParas(SEncoder *encoder, const SMonitorParas *pMonitorParas) {
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pMonitorParas->tsEnableMonitor));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pMonitorParas->tsMonitorInterval));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pMonitorParas->tsSlowLogScope));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pMonitorParas->tsSlowLogMaxLen));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pMonitorParas->tsSlowLogThreshold));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pMonitorParas->tsSlowLogThresholdTest));  // Obsolete
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, pMonitorParas->tsSlowLogExceptDb));
  return 0;
}

static int32_t tDeserializeSMonitorParas(SDecoder *decoder, SMonitorParas *pMonitorParas) {
  TAOS_CHECK_RETURN(tDecodeI8(decoder, (int8_t *)&pMonitorParas->tsEnableMonitor));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pMonitorParas->tsMonitorInterval));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pMonitorParas->tsSlowLogScope));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pMonitorParas->tsSlowLogMaxLen));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pMonitorParas->tsSlowLogThreshold));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pMonitorParas->tsSlowLogThresholdTest));  // Obsolete
  // tDecodeCStrTo() cannot tell a zero wire length (no payload) from an empty string: with wireLen == 0
  // at the end of the decode window it memcpy's the terminating NUL from one-past-end. The encoder
  // (tEncodeCStr) never emits wireLen == 0 for this char array, so decode the raw blob and require a
  // non-zero length, the array capacity as upper bound, and a trailing '\0' before copying.
  {
    uint8_t *pStr = NULL;
    uint32_t strLen = 0;
    TAOS_CHECK_RETURN(tDecodeBinary(decoder, &pStr, &strLen));
    if (strLen == 0 || strLen > sizeof(pMonitorParas->tsSlowLogExceptDb) ||
        pStr[strLen - 1] != '\0') {
      TAOS_RETURN(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pMonitorParas->tsSlowLogExceptDb, pStr, strLen);
  }
  return 0;
}

static int32_t tDecodeSVAlterTbReqCommon(SDecoder *pDecoder, SVAlterTbReq *pReq);
static int32_t tDecodeSBatchDeleteReqCommon(SDecoder *pDecoder, SBatchDeleteReq *pReq);
static int32_t tEncodeTableTSMAInfoRsp(SEncoder *pEncoder, const STableTSMAInfoRsp *pRsp);
static int32_t tDecodeTableTSMAInfoRsp(SDecoder *pDecoder, STableTSMAInfoRsp *pRsp);

static int32_t tEncodeSColRefFilterConds(SEncoder *pEncoder, const SColRef *pColRefs, int32_t nCols) {
  TAOS_CHECK_RETURN(tEncodeI32v(pEncoder, nCols));
  for (int32_t i = 0; i < nCols; ++i) {
    TAOS_CHECK_RETURN(tEncodeSColRefFilterCond(pEncoder, &pColRefs[i]));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeSColRefFilterConds(SDecoder *pDecoder, SColRef *pColRefs, int32_t nCols) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t nFilterConds = 0;
  TAOS_CHECK_RETURN(tDecodeI32v(pDecoder, &nFilterConds));
  if (nFilterConds != nCols) {
    return TSDB_CODE_INVALID_MSG;
  }

  for (int32_t i = 0; i < nCols; ++i) {
    SColRef *pColRef = &pColRefs[i];
    uint8_t *pBuf = NULL;
    TAOS_CHECK_EXIT(tDecodeSColRefFilterCondRaw(pDecoder, pColRef, &pBuf));
    if (pColRef->filterCondLen > 0) {
      pColRef->filterCondJson = taosMemoryMalloc((size_t)pColRef->filterCondLen + 1);
      if (NULL == pColRef->filterCondJson) {
        TAOS_CHECK_EXIT(terrno);
      }
      TAOS_MEMCPY(pColRef->filterCondJson, pBuf, pColRef->filterCondLen);
      pColRef->filterCondJson[pColRef->filterCondLen] = '\0';
    }
  }
  return TSDB_CODE_SUCCESS;

_exit:
  for (int32_t i = 0; i < nCols; ++i) {
    taosMemoryFreeClear(pColRefs[i].filterCondJson);
    pColRefs[i].filterCondLen = 0;
  }
  return code;
}

int32_t tInitSubmitMsgIter(const SSubmitReq *pMsg, SSubmitMsgIter *pIter) {
  if (pMsg == NULL) {
    return terrno = TSDB_CODE_TDB_SUBMIT_MSG_MSSED_UP;
  }

  pIter->totalLen = htonl(pMsg->length);
  pIter->numOfBlocks = htonl(pMsg->numOfBlocks);
  if (!(pIter->totalLen > 0)) {
    return terrno = TSDB_CODE_TDB_SUBMIT_MSG_MSSED_UP;
  }
  pIter->len = 0;
  pIter->pMsg = pMsg;
  if (pIter->totalLen <= sizeof(SSubmitReq)) {
    return terrno = TSDB_CODE_TDB_SUBMIT_MSG_MSSED_UP;
  }

  return 0;
}

int32_t tGetSubmitMsgNext(SSubmitMsgIter *pIter, SSubmitBlk **pPBlock) {
  if (!(pIter->len >= 0)) {
    return terrno = TSDB_CODE_INVALID_MSG_LEN;
  }

  if (pIter->len == 0) {
    pIter->len += sizeof(SSubmitReq);
  } else {
    if (pIter->len >= pIter->totalLen) {
      return terrno = TSDB_CODE_INVALID_MSG_LEN;
    }

    pIter->len += (sizeof(SSubmitBlk) + pIter->dataLen + pIter->schemaLen);
    if (!(pIter->len > 0)) {
      return terrno = TSDB_CODE_INVALID_MSG_LEN;
    }
  }

  if (pIter->len > pIter->totalLen) {
    *pPBlock = NULL;
    return terrno = TSDB_CODE_TDB_SUBMIT_MSG_MSSED_UP;
  }

  if (pIter->len == pIter->totalLen) {
    *pPBlock = NULL;
  } else {
    *pPBlock = (SSubmitBlk *)POINTER_SHIFT(pIter->pMsg, pIter->len);
    pIter->uid = htobe64((*pPBlock)->uid);
    pIter->suid = htobe64((*pPBlock)->suid);
    pIter->sversion = htonl((*pPBlock)->sversion);
    pIter->dataLen = htonl((*pPBlock)->dataLen);
    pIter->schemaLen = htonl((*pPBlock)->schemaLen);
    pIter->numOfRows = htonl((*pPBlock)->numOfRows);
  }
  return 0;
}

int32_t tInitSubmitBlkIter(SSubmitMsgIter *pMsgIter, SSubmitBlk *pBlock, SSubmitBlkIter *pIter) {
  if (pMsgIter->dataLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  pIter->totalLen = pMsgIter->dataLen;
  pIter->len = 0;
  pIter->row = (STSRow *)(pBlock->data + pMsgIter->schemaLen);
  return 0;
}

STSRow *tGetSubmitBlkNext(SSubmitBlkIter *pIter) {
  STSRow *row = pIter->row;

  if (pIter->len >= pIter->totalLen) {
    return NULL;
  } else {
    pIter->len += TD_ROW_LEN(row);
    if (pIter->len < pIter->totalLen) {
      pIter->row = POINTER_SHIFT(row, TD_ROW_LEN(row));
    }
    return row;
  }
}

int32_t tEncodeSEpSet(SEncoder *pEncoder, const SEpSet *pEp) {
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pEp->inUse));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pEp->numOfEps));
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; i++) {
    TAOS_CHECK_RETURN(tEncodeU16(pEncoder, pEp->eps[i].port));
    TAOS_CHECK_RETURN(tEncodeCStrWithLen(pEncoder, pEp->eps[i].fqdn, TSDB_FQDN_LEN));
  }
  return 0;
}

int32_t tDecodeSEpSet(SDecoder *pDecoder, SEpSet *pEp) {
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pEp->inUse));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pEp->numOfEps));
  if (pEp->numOfEps < 0 || pEp->numOfEps > TSDB_MAX_REPLICA || pEp->inUse < 0 ||
      pEp->inUse >= TSDB_MAX_REPLICA || (pEp->numOfEps > 0 && pEp->inUse >= pEp->numOfEps)) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; i++) {
    TAOS_CHECK_RETURN(tDecodeU16(pDecoder, &pEp->eps[i].port));
    TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pEp->eps[i].fqdn));
  }
  return 0;
}

int32_t tEncodeSQueryNodeAddr(SEncoder *pEncoder, SQueryNodeAddr *pAddr) {
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pAddr->nodeId));
  TAOS_CHECK_RETURN(tEncodeSEpSet(pEncoder, &pAddr->epSet));
  return 0;
}

int32_t tEncodeSQueryNodeLoad(SEncoder *pEncoder, SQueryNodeLoad *pLoad) {
  TAOS_CHECK_RETURN(tEncodeSQueryNodeAddr(pEncoder, &pLoad->addr));
  TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pLoad->load));
  return 0;
}

int32_t tDecodeSQueryNodeAddr(SDecoder *pDecoder, SQueryNodeAddr *pAddr) {
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pAddr->nodeId));
  TAOS_CHECK_RETURN(tDecodeSEpSet(pDecoder, &pAddr->epSet));
  return 0;
}

int32_t tDecodeSQueryNodeLoad(SDecoder *pDecoder, SQueryNodeLoad *pLoad) {
  TAOS_CHECK_RETURN(tDecodeSQueryNodeAddr(pDecoder, &pLoad->addr));
  TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pLoad->load));
  return 0;
}

int32_t taosEncodeSEpSet(void **buf, const SEpSet *pEp) {
  int32_t tlen = 0;
  tlen += taosEncodeFixedI8(buf, pEp->inUse);
  tlen += taosEncodeFixedI8(buf, pEp->numOfEps);
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; i++) {
    tlen += taosEncodeFixedU16(buf, pEp->eps[i].port);
    tlen += taosEncodeString(buf, pEp->eps[i].fqdn);
  }
  return tlen;
}

void *taosDecodeSEpSet(const void *buf, SEpSet *pEp) {
  buf = taosDecodeFixedI8(buf, &pEp->inUse);
  buf = taosDecodeFixedI8(buf, &pEp->numOfEps);
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; i++) {
    buf = taosDecodeFixedU16(buf, &pEp->eps[i].port);
    buf = taosDecodeStringTo(buf, pEp->eps[i].fqdn);
  }
  return (void *)buf;
}

int32_t tFormatQuerySubStatus(const SArray *pSubDesc, int32_t subPlanNum, int64_t createTimeMs,
                              char *pOut, int32_t cap, int32_t *pBuilt) {
  if (pOut == NULL || cap <= 0 || pBuilt == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t subNum = pSubDesc ? (int32_t)taosArrayGetSize(pSubDesc) : 0;
  if (subNum > subPlanNum) {
    subNum = subPlanNum;
  }

  int32_t offset = 0;
  int32_t built = 0;
  char    marker[sizeof(",...(+2147483647)")];
  int32_t markedOffset = 0;
  int32_t markedBuilt = 0;
  for (int32_t i = 0; i < subNum; ++i) {
    const SQuerySubDesc *pDesc = (const SQuerySubDesc *)taosArrayGet(pSubDesc, i);
    if (NULL == pDesc) {
      break;
    }

    char startBuf[32] = {0};
    if (pDesc->startTs > 0) {
      int64_t offsetMs = pDesc->startTs / 1000 - createTimeMs;
      if (offsetMs < 0) {
        offsetMs = 0;
      }
      (void)snprintf(startBuf, sizeof(startBuf), "+%" PRId64 "ms", offsetMs);
    } else {
      (void)snprintf(startBuf, sizeof(startBuf), "-");
    }

    // The largest possible entry (20-digit tid, 31-char state, 24-char offset
    // plus separators) stays well below this buffer, so the snprintf result is
    // always the exact encoded length.
    char    entry[160] = {0};
    int32_t entryLen = snprintf(entry, sizeof(entry), "%s%" PRIu64 ":%s:%s", built ? "," : "", pDesc->tid,
                                pDesc->status, startBuf);
    if (entryLen < 0 || entryLen >= (int32_t)sizeof(entry)) {
      return TSDB_CODE_INTERNAL_ERROR;
    }
    // Check the encoded length before appending so an entry is never split.
    if (offset + entryLen > cap) {
      break;
    }

    memcpy(pOut + offset, entry, entryLen);
    offset += entryLen;
    ++built;
    // Keep the longest complete prefix that leaves room for an omission count.
    // Use the whole payload if every entry fits, even at the exact byte limit.
    int32_t remaining = cap - offset;
    if (remaining >= (int32_t)sizeof(marker) - 1 ||
        snprintf(marker, sizeof(marker), ",...(+%d)", subPlanNum - built) <= remaining) {
      markedOffset = offset;
      markedBuilt = built;
    }
  }

  if (built < subPlanNum) {
    int32_t len = snprintf(marker, sizeof(marker), "%s...(+%d)", markedBuilt ? "," : "", subPlanNum - markedBuilt);
    if (len > 0 && len <= cap - markedOffset) {
      memcpy(pOut + markedOffset, marker, len);
      offset = markedOffset + len;
      built = markedBuilt;
    }
  }

  *pBuilt = built;
  return offset;
}

const char *queryPhaseStr(int32_t phase) {
  switch (phase) {
    /* Main phases: 0-9 */
    case QUERY_PHASE_NONE:     return "none";
    case QUERY_PHASE_PARSE:    return "parse";
    case QUERY_PHASE_CATALOG:  return "catalog";
    case QUERY_PHASE_PLAN:     return "plan";
    case QUERY_PHASE_SCHEDULE: return "schedule";
    case QUERY_PHASE_EXECUTE:  return "execute";
    case QUERY_PHASE_FETCH:    return "fetch";
    case QUERY_PHASE_DONE:
      return "done";
    /* SCHEDULE sub-phases: 4x */
    case QUERY_PHASE_SCHEDULE_ANALYSIS:       return "schedule/analysis";
    case QUERY_PHASE_SCHEDULE_PLANNING:       return "schedule/planning";
    case QUERY_PHASE_SCHEDULE_NODE_SELECTION: return "schedule/node_selection";

    /* EXECUTE sub-phases: 5x */
    case QUERY_PHASE_EXEC_DATA_QUERY:       return "execute/data_query";
    case QUERY_PHASE_EXEC_MERGE_QUERY:      return "execute/merge_query";
    case QUERY_PHASE_EXEC_WAITING_CHILDREN: return "execute/waiting";

    /* FETCH sub-phases: 6x */
    case QUERY_PHASE_FETCH_IN_PROGRESS: return "fetch/in_progress";
    case QUERY_PHASE_FETCH_RETURNED:    return "fetch/returned";

    default: return "unknown";
  }
}

static int32_t tSerializeSClientHbReq(SEncoder *pEncoder, const SClientHbReq *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pEncoder));
  TAOS_CHECK_RETURN(tEncodeSClientHbKey(pEncoder, &pReq->connKey));

  if (pReq->connKey.connType == CONN_TYPE__QUERY || pReq->connKey.connType == CONN_TYPE__TMQ) {
    TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pReq->app.appId));
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pReq->app.pid));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->app.name));
    TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pReq->app.startTime));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.numOfInsertsReq));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.numOfInsertRows));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.insertElapsedTime));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.insertBytes));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.fetchBytes));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.queryElapsedTime));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.numOfSlowQueries));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.totalRequests));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pReq->app.summary.currentRequests));

    int32_t queryNum = 0;
    if (pReq->query) {
      queryNum = 1;
      TAOS_CHECK_RETURN(tEncodeI32(pEncoder, queryNum));
      TAOS_CHECK_RETURN(tEncodeU32(pEncoder, pReq->query->connId));

      int32_t num = taosArrayGetSize(pReq->query->queryDesc);
      TAOS_CHECK_RETURN(tEncodeI32(pEncoder, num));

      for (int32_t i = 0; i < num; ++i) {
        SQueryDesc *desc = taosArrayGet(pReq->query->queryDesc, i);
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, desc->sql));
        TAOS_CHECK_RETURN(tEncodeU64(pEncoder, desc->queryId));
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, desc->useconds));
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, desc->stime));
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, desc->reqRid));
        TAOS_CHECK_RETURN(tEncodeI8(pEncoder, desc->stableQuery));
        TAOS_CHECK_RETURN(tEncodeI8(pEncoder, desc->isSubQuery));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, desc->fqdn));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, desc->subPlanNum));
        int32_t snum = desc->subDesc ? taosArrayGetSize(desc->subDesc) : 0;
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, snum));
        for (int32_t m = 0; m < snum; ++m) {
          SQuerySubDesc *sDesc = taosArrayGet(desc->subDesc, m);
          TAOS_CHECK_RETURN(tEncodeI64(pEncoder, sDesc->tid));
          TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, sDesc->status));
          TAOS_CHECK_RETURN(tEncodeI64(pEncoder, sDesc->startTs));
        }
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, desc->execPhase));
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, desc->phaseStartTime));
      }
    } else {
      TAOS_CHECK_RETURN(tEncodeI32(pEncoder, queryNum));
    }
  }

  int32_t kvNum = taosHashGetSize(pReq->info);
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, kvNum));
  void *pIter = taosHashIterate(pReq->info, NULL);
  while (pIter != NULL) {
    SKv *kv = pIter;
    TAOS_CHECK_RETURN(tEncodeSKv(pEncoder, kv));
    pIter = taosHashIterate(pReq->info, pIter);
  }
  TAOS_CHECK_RETURN(tEncodeU32(pEncoder, pReq->userIp));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->userApp));
  TAOS_CHECK_RETURN(tSerializeIpRange(pEncoder, (SIpRange *)&pReq->userDualIp));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->sVer));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->cInfo));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->user));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->tokenName));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pReq->passVer));

  tEndEncode(pEncoder);
  return 0;
}

// Decode a length-prefixed C string into a fixed-size array of SClientHbReq. tSerializeSClientHbReq()
// always writes these fields with tEncodeCStr() (wire length == strlen + 1 >= 1, trailing NUL), so a
// zero wire length can only come from a crafted message: tDecodeBinaryWithSize() then returns a
// one-past-end pointer for a field at the end of the frame and tDecodeCStrToN() copies one byte past
// the RPC content (CWE-125). A payload that exactly fills the destination without its own '\0' is
// likewise rejected. Deliberately not tDecodeCStrToFixed(): that helper accepts the zero length as an
// empty string, while here it is malformed.
static int32_t tDecodeClientHbCStr(SDecoder *pDecoder, char *pVal, uint32_t valSize) {
  uint8_t *pStr = NULL;
  uint32_t wireLen = 0;
  TAOS_CHECK_RETURN(tDecodeBinary(pDecoder, &pStr, &wireLen));
  if (wireLen == 0 || wireLen > valSize || pStr[wireLen - 1] != '\0') {
    TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pVal, pStr, wireLen);
  return 0;
}

static int32_t tDeserializeSClientHbReq(SDecoder *pDecoder, SClientHbReq *pReq) {
  int32_t code = 0;
  int32_t line = 0;
  pReq->passVer = -1;  // default: client did not report a password version
  TAOS_CHECK_RETURN(tStartDecode(pDecoder));
  TAOS_CHECK_RETURN(tDecodeSClientHbKey(pDecoder, &pReq->connKey));

  if (pReq->connKey.connType >= CONN_TYPE__MAX || pReq->connKey.connType < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TAOS_CHECK_GOTO(code, &line, _error);
  }

  if (pReq->connKey.connType == CONN_TYPE__QUERY || pReq->connKey.connType == CONN_TYPE__TMQ) {
    TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pReq->app.appId));
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pReq->app.pid));
    TAOS_CHECK_RETURN(tDecodeClientHbCStr(pDecoder, pReq->app.name, sizeof(pReq->app.name)));
    TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pReq->app.startTime));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.numOfInsertsReq));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.numOfInsertRows));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.insertElapsedTime));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.insertBytes));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.fetchBytes));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.queryElapsedTime));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.numOfSlowQueries));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.totalRequests));
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pReq->app.summary.currentRequests));

    int32_t queryNum = 0;
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &queryNum));
    if (queryNum) {
      pReq->query = taosMemoryCalloc(1, sizeof(*pReq->query));
      if (NULL == pReq->query) {
        code = terrno;
        TAOS_CHECK_GOTO(code, &line, _error);
      }
      code = tDecodeU32(pDecoder, &pReq->query->connId);
      TAOS_CHECK_GOTO(code, &line, _error);

      int32_t num = 0;
      code = tDecodeI32(pDecoder, &num);
      TAOS_CHECK_GOTO(code, &line, _error);

      if (num > 0) {
        pReq->query->queryDesc = taosArrayInit(num, sizeof(SQueryDesc));
        if (NULL == pReq->query->queryDesc) {
          code = terrno;
          TAOS_CHECK_GOTO(code, &line, _error);
        }

        for (int32_t i = 0; i < num; ++i) {
          SQueryDesc desc = {0};
          code = tDecodeClientHbCStr(pDecoder, desc.sql, sizeof(desc.sql));
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeU64(pDecoder, &desc.queryId);
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeI64(pDecoder, &desc.useconds);
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeI64(pDecoder, &desc.stime);
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeI64(pDecoder, &desc.reqRid);
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeI8(pDecoder, (int8_t *)&desc.stableQuery);
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeI8(pDecoder, (int8_t *)&desc.isSubQuery);
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeClientHbCStr(pDecoder, desc.fqdn, sizeof(desc.fqdn));
          TAOS_CHECK_GOTO(code, &line, _error);

          code = tDecodeI32(pDecoder, &desc.subPlanNum);
          TAOS_CHECK_GOTO(code, &line, _error);

          int32_t snum = 0;
          code = tDecodeI32(pDecoder, &snum);
          if (snum > 0) {
            desc.subDesc = taosArrayInit(snum, sizeof(SQuerySubDesc));
            if (NULL == desc.subDesc) {
              code = terrno;
              TAOS_CHECK_GOTO(code, &line, _error);
            }

            for (int32_t m = 0; m < snum; ++m) {
              SQuerySubDesc sDesc = {0};
              code = tDecodeI64(pDecoder, &sDesc.tid);
              TAOS_CHECK_GOTO(code, &line, _error);

              code = tDecodeClientHbCStr(pDecoder, sDesc.status, sizeof(sDesc.status));
              TAOS_CHECK_GOTO(code, &line, _error);

              code = tDecodeI64(pDecoder, &sDesc.startTs);
              TAOS_CHECK_GOTO(code, &line, _error);

              if (!taosArrayPush(desc.subDesc, &sDesc)) {
                code = terrno;
                TAOS_CHECK_GOTO(code, &line, _error);
              }
            }
          }

          if (!(desc.subPlanNum == taosArrayGetSize(desc.subDesc))) {
            code = TSDB_CODE_INVALID_MSG;
            TAOS_CHECK_GOTO(code, &line, _error);
          }

          if (!tDecodeIsEnd(pDecoder)) {
            desc.execPhase = QUERY_PHASE_NONE;
            desc.phaseStartTime = 0;
            code = tDecodeI32(pDecoder, &desc.execPhase);
            TAOS_CHECK_GOTO(code, &line, _error);
            code = tDecodeI64(pDecoder, &desc.phaseStartTime);
            TAOS_CHECK_GOTO(code, &line, _error);
          }
          if (!taosArrayPush(pReq->query->queryDesc, &desc)) {
            code = terrno;
            TAOS_CHECK_GOTO(code, &line, _error);
          }
        }
      }
    }
  }

  int32_t kvNum = 0;
  TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &kvNum), &line, _error);
  if (pReq->info == NULL) {
    pReq->info = taosHashInit(kvNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  }
  if (pReq->info == NULL) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &line, _error);
  }
  for (int32_t i = 0; i < kvNum; i++) {
    SKv kv = {0};
    TAOS_CHECK_GOTO(tDecodeSKv(pDecoder, &kv), &line, _error);

    int32_t code = taosHashPut(pReq->info, &kv.key, sizeof(kv.key), &kv, sizeof(kv));
    TAOS_CHECK_GOTO(terrno = code, &line, _error);
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_GOTO(tDecodeU32(pDecoder, &pReq->userIp), &line, _error);
    TAOS_CHECK_GOTO(tDecodeClientHbCStr(pDecoder, pReq->userApp, sizeof(pReq->userApp)), &line, _error);
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_GOTO(tDeserializeIpRange(pDecoder, (SIpRange *)&pReq->userDualIp, true), &line, _error);
    TAOS_CHECK_GOTO(tDecodeClientHbCStr(pDecoder, pReq->sVer, sizeof(pReq->sVer)), &line, _error);
    TAOS_CHECK_GOTO(tDecodeClientHbCStr(pDecoder, pReq->cInfo, sizeof(pReq->cInfo)), &line, _error);
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_GOTO(tDecodeClientHbCStr(pDecoder, pReq->user, sizeof(pReq->user)), &line, _error);
    TAOS_CHECK_GOTO(tDecodeClientHbCStr(pDecoder, pReq->tokenName, sizeof(pReq->tokenName)), &line, _error);
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &pReq->passVer), &line, _error);
  }
  tEndDecode(pDecoder);

_error:
  if (code != 0) {
    uError("tDeserializeSClientHbReq error, code:%d, line:%d, connType:%d", code, line, pReq->connKey.connType);
    tFreeClientHbReq(pReq);
  }
  return code;
}

static int32_t tSerializeSClientHbRsp(SEncoder *pEncoder, const SClientHbRsp *pRsp) {
  TAOS_CHECK_RETURN(tEncodeSClientHbKey(pEncoder, &pRsp->connKey));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->status));

  int32_t queryNum = 0;
  if (pRsp->query) {
    queryNum = 1;
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, queryNum));
    TAOS_CHECK_RETURN(tEncodeU32(pEncoder, pRsp->query->connId));
    TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pRsp->query->killRid));
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->query->totalDnodes));
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->query->onlineDnodes));
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->query->killConnection));
    TAOS_CHECK_RETURN(tEncodeSEpSet(pEncoder, &pRsp->query->epSet));
    int32_t num = taosArrayGetSize(pRsp->query->pQnodeList);
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, num));
    for (int32_t i = 0; i < num; ++i) {
      SQueryNodeLoad *pLoad = taosArrayGet(pRsp->query->pQnodeList, i);
      TAOS_CHECK_RETURN(tEncodeSQueryNodeLoad(pEncoder, pLoad));
    }
  } else {
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, queryNum));
  }

  int32_t kvNum = taosArrayGetSize(pRsp->info);
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, kvNum));
  for (int32_t i = 0; i < kvNum; i++) {
    SKv *kv = taosArrayGet(pRsp->info, i);
    TAOS_CHECK_RETURN(tEncodeSKv(pEncoder, kv));
  }

  return 0;
}

static int32_t tDeserializeSClientHbRsp(SDecoder *pDecoder, SClientHbRsp *pRsp) {
  int32_t code = 0;

  TAOS_CHECK_GOTO(tDecodeSClientHbKey(pDecoder, &pRsp->connKey), NULL, _error);
  TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &pRsp->status), NULL, _error);

  int32_t queryNum = 0;
  TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &queryNum), NULL, _error);
  if (queryNum) {
    pRsp->query = taosMemoryCalloc(1, sizeof(*pRsp->query));
    if (NULL == pRsp->query) {
      code = terrno;
      goto _error;
    }
    TAOS_CHECK_GOTO(tDecodeU32(pDecoder, &pRsp->query->connId), NULL, _error);
    TAOS_CHECK_GOTO(tDecodeU64(pDecoder, &pRsp->query->killRid), NULL, _error);
    TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &pRsp->query->totalDnodes), NULL, _error);
    TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &pRsp->query->onlineDnodes), NULL, _error);
    TAOS_CHECK_GOTO(tDecodeI8(pDecoder, &pRsp->query->killConnection), NULL, _error);
    TAOS_CHECK_GOTO(tDecodeSEpSet(pDecoder, &pRsp->query->epSet), NULL, _error);
    int32_t pQnodeNum = 0;
    TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &pQnodeNum), NULL, _error);
    if (pQnodeNum > 0) {
      pRsp->query->pQnodeList = taosArrayInit(pQnodeNum, sizeof(SQueryNodeLoad));
      if (NULL == pRsp->query->pQnodeList) {
        code = terrno;
        goto _error;
      }
      for (int32_t i = 0; i < pQnodeNum; ++i) {
        SQueryNodeLoad load = {0};
        TAOS_CHECK_GOTO(tDecodeSQueryNodeLoad(pDecoder, &load), NULL, _error);
        if (!taosArrayPush(pRsp->query->pQnodeList, &load)) {
          code = terrno;
          goto _error;
        }
      }
    }
  }

  int32_t kvNum = 0;
  TAOS_CHECK_GOTO(tDecodeI32(pDecoder, &kvNum), NULL, _error);
  pRsp->info = taosArrayInit(kvNum, sizeof(SKv));
  if (pRsp->info == NULL) {
    code = terrno;
    goto _error;
  }
  for (int32_t i = 0; i < kvNum; i++) {
    SKv kv = {0};
    TAOS_CHECK_GOTO(tDecodeSKv(pDecoder, &kv), NULL, _error);
    if (!taosArrayPush(pRsp->info, &kv)) {
      taosMemoryFreeClear(kv.value);  // not stored yet, so the cleanup below cannot reach it
      code = terrno;
      goto _error;
    }
  }

  return 0;

_error:
  tFreeClientHbRsp(pRsp);
  return code;
}

int32_t tSerializeSClientHbBatchReq(void *buf, int32_t bufLen, const SClientHbBatchReq *pBatchReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pBatchReq->reqId));

  int32_t reqNum = taosArrayGetSize(pBatchReq->reqs);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, reqNum));
  for (int32_t i = 0; i < reqNum; i++) {
    SClientHbReq *pReq = taosArrayGet(pBatchReq->reqs, i);
    TAOS_CHECK_EXIT(tSerializeSClientHbReq(&encoder, pReq));
  }

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pBatchReq->ipWhiteListVer));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSClientHbBatchReq(void *buf, int32_t bufLen, SClientHbBatchReq *pBatchReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pBatchReq->reqId));

  int32_t reqNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &reqNum));
  if (reqNum > 0) {
    pBatchReq->reqs = taosArrayInit(reqNum, sizeof(SClientHbReq));
    if (NULL == pBatchReq->reqs) {
      return terrno;
    }
  }
  for (int32_t i = 0; i < reqNum; i++) {
    SClientHbReq req = {0};
    TAOS_CHECK_EXIT(tDeserializeSClientHbReq(&decoder, &req));
    if (!taosArrayPush(pBatchReq->reqs, &req)) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pBatchReq->ipWhiteListVer));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSClientHbBatchRsp(void *buf, int32_t bufLen, const SClientHbBatchRsp *pBatchRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pBatchRsp->reqId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pBatchRsp->rspId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pBatchRsp->svrTimestamp));

  int32_t rspNum = taosArrayGetSize(pBatchRsp->rsps);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, rspNum));
  for (int32_t i = 0; i < rspNum; i++) {
    SClientHbRsp *pRsp = taosArrayGet(pBatchRsp->rsps, i);
    TAOS_CHECK_EXIT(tSerializeSClientHbRsp(&encoder, pRsp));
  }
  TAOS_CHECK_EXIT(tSerializeSMonitorParas(&encoder, &pBatchRsp->monitorParas));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pBatchRsp->enableAuditDelete));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pBatchRsp->enableStrongPass));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pBatchRsp->enableAuditSelect));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pBatchRsp->enableAuditInsert));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pBatchRsp->auditLevel));
  TAOS_CHECK_EXIT(tEncodeU32v(&encoder, pBatchRsp->flags));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSClientHbBatchRsp(void *buf, int32_t bufLen, SClientHbBatchRsp *pBatchRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pBatchRsp->reqId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pBatchRsp->rspId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pBatchRsp->svrTimestamp));

  int32_t rspNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &rspNum));
  if (pBatchRsp->rsps == NULL) {
    if ((pBatchRsp->rsps = taosArrayInit(rspNum, sizeof(SClientHbRsp))) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  for (int32_t i = 0; i < rspNum; i++) {
    SClientHbRsp rsp = {0};
    TAOS_CHECK_EXIT(tDeserializeSClientHbRsp(&decoder, &rsp));
    if (taosArrayPush(pBatchRsp->rsps, &rsp) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDeserializeSMonitorParas(&decoder, &pBatchRsp->monitorParas));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pBatchRsp->enableAuditDelete));
  } else {
    pBatchRsp->enableAuditDelete = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pBatchRsp->enableStrongPass));
  } else {
    pBatchRsp->enableStrongPass = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pBatchRsp->enableAuditSelect));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pBatchRsp->enableAuditInsert));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pBatchRsp->auditLevel));
  } else {
    pBatchRsp->enableAuditSelect = 0;
    pBatchRsp->enableAuditInsert = 0;
    pBatchRsp->auditLevel = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU32v(&decoder, &pBatchRsp->flags));
  } else {
    pBatchRsp->flags = 0;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMCreateStbReq(void *buf, int32_t bufLen, SMCreateStbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->source));
  for (int32_t i = 0; i < sizeof(pReq->reserved) / sizeof(int8_t); ++i) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->reserved[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->suid));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->delay1));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->delay2));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->watermark1));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->watermark2));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ttl));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->colVer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->tagVer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfColumns));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfTags));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfFuncs));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->commentLen));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ast1Len));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ast2Len));

  for (int32_t i = 0; i < pReq->numOfColumns; ++i) {
    SFieldWithOptions *pField = taosArrayGet(pReq->pColumns, i);
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pField->type));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pField->flags));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pField->bytes));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pField->name));
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, pField->compress));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pField->typeMod));
  }

  for (int32_t i = 0; i < pReq->numOfTags; ++i) {
    SField *pField = taosArrayGet(pReq->pTags, i);
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pField->type));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pField->flags));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pField->bytes));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pField->name));
  }

  for (int32_t i = 0; i < pReq->numOfFuncs; ++i) {
    const char *pFunc = taosArrayGet(pReq->pFuncs, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pFunc));
  }

  if (pReq->commentLen > 0) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->pComment));
  }
  if (pReq->ast1Len > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->pAst1, pReq->ast1Len));
  }
  if (pReq->ast2Len > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->pAst2, pReq->ast2Len));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->deleteMark1));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->deleteMark2));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->keep));

  ENCODESQL();

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->virtualStb));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->secureDelete));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->securityLevel));
  // batch meta txn ID
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));

  // VST inheritance
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->numParents));
  for (int32_t i = 0; i < pReq->numParents; ++i) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->parentStbFNames[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->ownColStart));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->ownTagStart));
  // RECORD_RECV_TIME, appended last for compatibility; a virtual super table does not support it
  if (!pReq->virtualStb) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->recordRecvTime));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCreateStbReq(void *buf, int32_t bufLen, SMCreateStbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char*    pStr = NULL;
  uint32_t wireLen = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // Same contract as tDeserializeSMAlterStbReq(): pReq->name is a NUL-terminated C string and
  // wireLen == 0 would make tDecodeCStrToN() read 1 byte past the end of the decode window
  // (CWE-125). tEncodeCStr() always emits at least the terminator, so reject empty payloads.
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->name) || pStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->name, pStr, wireLen);
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->source));
  for (int32_t i = 0; i < sizeof(pReq->reserved) / sizeof(int8_t); ++i) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->reserved[i]));
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->suid));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->delay1));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->delay2));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->watermark1));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->watermark2));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ttl));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->colVer));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->tagVer));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfColumns));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfTags));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfFuncs));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->commentLen));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ast1Len));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ast2Len));

  if ((pReq->pColumns = taosArrayInit(pReq->numOfColumns, sizeof(SFieldWithOptions))) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  if ((pReq->pTags = taosArrayInit(pReq->numOfTags, sizeof(SField))) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  if ((pReq->pFuncs = taosArrayInit(pReq->numOfFuncs, TSDB_FUNC_NAME_LEN)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < pReq->numOfColumns; ++i) {
    SFieldWithOptions field = {0};
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &field.type));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &field.flags));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &field.bytes));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, field.name, sizeof(field.name)));
    TAOS_CHECK_EXIT(tDecodeU32(&decoder, &field.compress));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &field.typeMod));
    if (taosArrayPush(pReq->pColumns, &field) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  for (int32_t i = 0; i < pReq->numOfTags; ++i) {
    SField field = {0};
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &field.type));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &field.flags));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &field.bytes));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, field.name, sizeof(field.name)));
    if (taosArrayPush(pReq->pTags, &field) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  for (int32_t i = 0; i < pReq->numOfFuncs; ++i) {
    char pFunc[TSDB_FUNC_NAME_LEN] = {0};
    // tDecodeCStrTo() bounds the copy against the decoded length only, never against the
    // destination, so a name longer than the buffer would overflow it. Bound it explicitly:
    // a name that does not fit is rejected instead of being silently truncated or overrun.
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pFunc, sizeof(pFunc)));
    if (taosArrayPush(pReq->pFuncs, pFunc) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  if (pReq->commentLen > 0) {
    pReq->pComment = taosMemoryMalloc(pReq->commentLen + 1);
    if (pReq->pComment == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->pComment, pReq->commentLen + 1));
    // tDecodeCStrToN() accepts a wire string whose declared length equals the destination size
    // without requiring a terminating NUL, but mndCheckStbComment() later trusts commentLen and
    // calls strlen() on it. Reject any frame whose comment is not terminated inside the allocation.
    if (memchr(pReq->pComment, '\0', (size_t)pReq->commentLen + 1) == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }

  if (pReq->ast1Len > 0) {
    pReq->pAst1 = taosMemoryMalloc(pReq->ast1Len);
    if (pReq->pAst1 == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->pAst1, pReq->ast1Len));
  }

  if (pReq->ast2Len > 0) {
    pReq->pAst2 = taosMemoryMalloc(pReq->ast2Len);
    if (pReq->pAst2 == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->pAst2, pReq->ast2Len));
  }

  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->deleteMark1));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->deleteMark2));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->keep));
  }

  DECODESQL();

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->virtualStb));
  } else {
    pReq->virtualStb = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->secureDelete));
  } else {
    pReq->secureDelete = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->securityLevel));
  } else {
    pReq->securityLevel = TSDB_DEFAULT_SECURITY_LEVEL;
  }
  // batch meta txn ID
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  }

  // VST inheritance
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->numParents));
    // numParents is read from untrusted client wire data; reject anything that would
    // overflow the fixed-size parentStbFNames[] array before the decode loop runs.
    if (pReq->numParents < 0 || pReq->numParents > TSDB_MAX_VST_PARENTS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < pReq->numParents; ++i) {
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->parentStbFNames[i], sizeof(pReq->parentStbFNames[i])));
    }
    TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->ownColStart));
    TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->ownTagStart));
  } else {
    pReq->numParents = 0;
  }

  // RECORD_RECV_TIME: absent in messages from older versions and for a virtual super table, means off
  if (!pReq->virtualStb && !tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->recordRecvTime));
  } else {
    pReq->recordRecvTime = RECV_TIME_OFF;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMCreateStbReq(SMCreateStbReq *pReq) {
  taosArrayDestroy(pReq->pColumns);
  taosArrayDestroy(pReq->pTags);
  taosArrayDestroy(pReq->pFuncs);
  taosMemoryFreeClear(pReq->pComment);
  taosMemoryFreeClear(pReq->pAst1);
  taosMemoryFreeClear(pReq->pAst2);
  FREESQL();
}

int32_t tSerializeSMDropStbReq(void *buf, int32_t bufLen, SMDropStbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->source));
  for (int32_t i = 0; i < sizeof(pReq->reserved) / sizeof(int8_t); ++i) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->reserved[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->suid));
  ENCODESQL();
  // batch meta txn ID
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropStbReq(void *buf, int32_t bufLen, SMDropStbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->source));
  for (int32_t i = 0; i < sizeof(pReq->reserved) / sizeof(int8_t); ++i) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->reserved[i]));
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->suid));

  DECODESQL();

  // batch meta txn ID
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMDropStbReq(SMDropStbReq *pReq) { FREESQL(); }

int32_t tSerializeSMAlterStbReq(void *buf, int32_t bufLen, SMAlterStbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->alterType));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfFields));

  // if (pReq->alterType == )
  for (int32_t i = 0; i < pReq->numOfFields; ++i) {
    if (pReq->alterType == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION) {
      SFieldWithOptions *pField = taosArrayGet(pReq->pFields, i);
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pField->type));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pField->bytes));
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pField->name));
      TAOS_CHECK_EXIT(tEncodeU32(&encoder, pField->compress));

    } else {
      SField *pField = taosArrayGet(pReq->pFields, i);
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pField->type));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pField->bytes));
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pField->name));
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ttl));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->commentLen));
  if (pReq->commentLen > 0) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->comment));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->keep));
  ENCODESQL();
  if (pReq->alterType == TSDB_ALTER_TABLE_ADD_COLUMN ||
      pReq->alterType == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION) {
    if (taosArrayGetSize(pReq->pTypeMods) > 0) {
      int8_t hasTypeMod = 1;
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, hasTypeMod));
      for (int32_t i = 0; i < pReq->pTypeMods->size; ++i) {
        const STypeMod *pTypeMod = taosArrayGet(pReq->pTypeMods, i);
        TAOS_CHECK_ERRNO(tEncodeI32(&encoder, *pTypeMod));
      }
    } else {
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, 0));
    }
  }
  if (pReq->alterType == TSDB_ALTER_TABLE_UPDATE_OPTIONS) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->secureDelete));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->securityLevel));
  }
  // batch meta txn ID
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  // VST inheritance: ADD/DROP BASE ON
  if (pReq->alterType == TSDB_ALTER_TABLE_ADD_BASE_ON || pReq->alterType == TSDB_ALTER_TABLE_DROP_BASE_ON) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->numParents));
    for (int32_t i = 0; i < pReq->numParents; ++i) {
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->parentStbFNames[i]));
    }
  }
  // RECORD_RECV_TIME, appended last for compatibility
  if (pReq->alterType == TSDB_ALTER_TABLE_UPDATE_OPTIONS) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->recordRecvTime));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMAlterStbReq(void *buf, int32_t bufLen, SMAlterStbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char*    pStr = NULL;
  uint32_t wireLen = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // pReq->name is a fixed-size array consumed as a NUL-terminated C string (mInfo %s,
  // mndAcquireDbByStb() -> tNameFromString() -> strlen()), so the payload must carry its
  // terminator. wireLen == 0 is rejected as well: when the field ends the decode window,
  // tDecodeBinary() yields a one-past-end pointer and tDecodeCStrToN() lets the len + 1 > valSize
  // check pass, then copies 1 byte from it (CWE-125). tEncodeCStr() never emits wireLen 0 for a
  // non-NULL name, so only a malformed frame is rejected here.
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->name) || pStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->name, pStr, wireLen);
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->alterType));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfFields));
  // Allocate the field array ONCE, with the element size chosen by alterType. The previous code
  // destroyed and re-created pFields on EVERY iteration for ADD_COLUMN_WITH_COMPRESS_OPTION, which
  // silently dropped all but the last field and left taosArrayGetSize(pFields) != numOfFields; the
  // mnode later indexed pFields by position and dereferenced NULL (mnode item 169, CWE-476).
  int32_t withCompressOpt = (pReq->alterType == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION);
  if (withCompressOpt) {
    pReq->pFields = taosArrayInit(pReq->numOfFields, sizeof(SFieldWithOptions));
  } else {
    pReq->pFields = taosArrayInit(pReq->numOfFields, sizeof(SField));
  }
  if (pReq->pFields == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < pReq->numOfFields; ++i) {
    if (withCompressOpt) {
      SFieldWithOptions field = {0};
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &field.type));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &field.bytes));
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, field.name, sizeof(field.name)));
      TAOS_CHECK_EXIT(tDecodeU32(&decoder, &field.compress));
      if (taosArrayPush(pReq->pFields, &field) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    } else {
      SField field = {0};
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &field.type));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &field.bytes));
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, field.name, sizeof(field.name)));
      if (taosArrayPush(pReq->pFields, &field) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ttl));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->commentLen));
  if (pReq->commentLen > 0) {
    pReq->comment = taosMemoryMalloc(pReq->commentLen + 1);
    if (pReq->comment == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->comment, pReq->commentLen + 1));
    // Same as tDeserializeSMCreateStbReq(): the shared mndCheckStbComment() calls strlen() on
    // this allocation, so the comment must be NUL terminated within the decoded bytes.
    if (memchr(pReq->comment, '\0', (size_t)pReq->commentLen + 1) == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->keep));
  }
  DECODESQL();
  if (!tDecodeIsEnd(&decoder) && (pReq->alterType == TSDB_ALTER_TABLE_ADD_COLUMN ||
                                  pReq->alterType == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION)) {
    int8_t hasTypeMod = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &hasTypeMod));
    if (hasTypeMod == 1) {
      pReq->pTypeMods = taosArrayInit(pReq->numOfFields, sizeof(STypeMod));
      if (!pReq->pTypeMods) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < pReq->numOfFields; ++i) {
        STypeMod typeMod = 0;
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &typeMod));
        if (taosArrayPush(pReq->pTypeMods, &typeMod) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }
  // Default to -1 (no change requested); only UPDATE_OPTIONS may decode actual values.
  pReq->secureDelete = -1;
  pReq->securityLevel = -1;
  if (pReq->alterType == TSDB_ALTER_TABLE_UPDATE_OPTIONS) {
    if (!tDecodeIsEnd(&decoder)) {
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->secureDelete));
    }
    if (!tDecodeIsEnd(&decoder)) {
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->securityLevel));
    }
  }
  // batch meta txn ID
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  }
  // VST inheritance: ADD/DROP BASE ON
  pReq->numParents = 0;
  if ((pReq->alterType == TSDB_ALTER_TABLE_ADD_BASE_ON || pReq->alterType == TSDB_ALTER_TABLE_DROP_BASE_ON) &&
      !tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->numParents));
    // numParents is read from untrusted client wire data; reject anything that would
    // overflow the fixed-size parentStbFNames[] array before the decode loop runs.
    if (pReq->numParents < 0 || pReq->numParents > TSDB_MAX_VST_PARENTS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < pReq->numParents; ++i) {
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->parentStbFNames[i], sizeof(pReq->parentStbFNames[i])));
    }
  }
  // -1: not specified in this ALTER
  if (pReq->alterType == TSDB_ALTER_TABLE_UPDATE_OPTIONS && !tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->recordRecvTime));
  } else {
    pReq->recordRecvTime = -1;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMAltertbReq(SMAlterStbReq *pReq) {
  taosArrayDestroy(pReq->pFields);
  pReq->pFields = NULL;
  taosMemoryFreeClear(pReq->comment);
  FREESQL();
  taosArrayDestroy(pReq->pTypeMods);
}

int32_t tSerializeSEpSet(void *buf, int32_t bufLen, const SEpSet *pEpset) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeSEpSet(&encoder, pEpset));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSEpSet(void *buf, int32_t bufLen, SEpSet *pEpset) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeSEpSet(&decoder, pEpset));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMCreateSmaReq(void *buf, int32_t bufLen, SMCreateSmaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->stb));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->intervalUnit));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->slidingUnit));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->timezone));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dstVgId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->interval));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->offset));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->sliding));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->watermark));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->maxDelay));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->exprLen));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->tagsFilterLen));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sqlLen));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->astLen));
  if (pReq->exprLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->expr, pReq->exprLen));
  }
  if (pReq->tagsFilterLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->tagsFilter, pReq->tagsFilterLen));
  }
  if (pReq->sqlLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->sql, pReq->sqlLen));
  }
  if (pReq->astLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->ast, pReq->astLen));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->deleteMark));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->lastTs));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->normSourceTbUid));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, taosArrayGetSize(pReq->pVgroupVerList)));

  for (int32_t i = 0; i < taosArrayGetSize(pReq->pVgroupVerList); ++i) {
    SVgroupVer *p = taosArrayGet(pReq->pVgroupVerList, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->vgId));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, p->ver));
  }
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->recursiveTsma));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->baseTsmaName));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->streamReqLen));
  if (pReq->streamReqLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->createStreamReq, pReq->streamReqLen));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dropStreamReqLen));
  if (pReq->dropStreamReqLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->dropStreamReq, pReq->dropStreamReqLen));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->uid));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCreateSmaReq(void *buf, int32_t bufLen, SMCreateSmaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->stb));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->intervalUnit));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->slidingUnit));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->timezone));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dstVgId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->interval));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->offset));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->sliding));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->watermark));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->maxDelay));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->exprLen));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->tagsFilterLen));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sqlLen));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->astLen));
  if (pReq->exprLen > 0) {
    uint64_t exprSize = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->expr, &exprSize));
    if (exprSize != (uint64_t)pReq->exprLen) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  if (pReq->tagsFilterLen > 0) {
    uint64_t tagsFilterSize = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->tagsFilter, &tagsFilterSize));
    if (tagsFilterSize != (uint64_t)pReq->tagsFilterLen) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  if (pReq->sqlLen > 0) {
    uint64_t sqlSize = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->sql, &sqlSize));
    if (sqlSize != (uint64_t)pReq->sqlLen) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  if (pReq->astLen > 0) {
    uint64_t astSize = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->ast, &astSize));
    if (astSize != (uint64_t)pReq->astLen) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->deleteMark));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->lastTs));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->normSourceTbUid));

  int32_t numOfVgVer;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfVgVer));
  if (numOfVgVer > 0) {
    pReq->pVgroupVerList = taosArrayInit(numOfVgVer, sizeof(SVgroupVer));
    if (pReq->pVgroupVerList == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t i = 0; i < numOfVgVer; ++i) {
      SVgroupVer v = {0};
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &v.vgId));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &v.ver));
      if (taosArrayPush(pReq->pVgroupVerList, &v) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->recursiveTsma));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->baseTsmaName));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->streamReqLen));
  if (pReq->streamReqLen > 0) {
    pReq->createStreamReq = taosMemoryMalloc(pReq->streamReqLen);
    if (pReq->createStreamReq == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->createStreamReq, pReq->streamReqLen));
  }
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dropStreamReqLen));
  if (pReq->dropStreamReqLen > 0) {
    pReq->dropStreamReq = taosMemoryMalloc(pReq->dropStreamReqLen);
    if (pReq->dropStreamReq == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->dropStreamReq, pReq->dropStreamReqLen));
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->uid));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMCreateSmaReq(SMCreateSmaReq *pReq) {
  taosMemoryFreeClear(pReq->expr);
  taosMemoryFreeClear(pReq->tagsFilter);
  taosMemoryFreeClear(pReq->sql);
  taosMemoryFreeClear(pReq->ast);
  taosMemoryFreeClear(pReq->createStreamReq);
  taosMemoryFreeClear(pReq->dropStreamReq);
  taosArrayDestroy(pReq->pVgroupVerList);
}

int32_t tSerializeSMDropSmaReq(void *buf, int32_t bufLen, SMDropSmaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dropStreamReqLen));
  if (pReq->dropStreamReqLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->dropStreamReq, pReq->dropStreamReqLen));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropSmaReq(void *buf, int32_t bufLen, SMDropSmaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dropStreamReqLen));
  if (pReq->dropStreamReqLen > 0) {
    pReq->dropStreamReq = taosMemoryMalloc(pReq->dropStreamReqLen);
    if (pReq->dropStreamReq == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    // dropStreamReq is a serialized binary blob (SMDropStreamReq), not a C string, and it is the
    // trailing field of the message. A zero wire length would leave the payload pointer one past
    // the decoded region and tDecodeCStrToN() would still copy one byte from there (CWE-125);
    // a shorter-than-declared blob would leave the tail of the buffer uninitialized while the
    // caller copies dropStreamReqLen bytes downstream. Require an exact, non-empty length.
    {
      uint8_t* pStr = NULL;
      uint32_t wireLen = 0;
      TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pStr, &wireLen));
      if (wireLen == 0 || wireLen != (uint32_t)pReq->dropStreamReqLen) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      TAOS_MEMCPY(pReq->dropStreamReq, pStr, wireLen);
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    tFreeSMDropSmaReq(pReq);
  }
  return code;
}

int32_t tSerializeSMCreateRsmaReq(void *buf, int32_t bufLen, SMCreateRsmaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tbFName));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->tbUid));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->uid));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->tbType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->intervalUnit));
  TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->nFuncs));
  for (int32_t i = 0; i < pReq->nFuncs; ++i) {
    TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->funcColIds[i]));
  }
  for (int32_t i = 0; i < pReq->nFuncs; ++i) {
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->funcIds[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->interval[0]));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->interval[1]));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->sql, pReq->sqlLen));
  }
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCreateRsmaReq(void *buf, int32_t bufLen, SMCreateRsmaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->tbFName));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->tbUid));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->uid));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->tbType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->intervalUnit));
  TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->nFuncs));
  if (pReq->nFuncs > 0) {
    pReq->funcColIds = taosMemoryMalloc(pReq->nFuncs * sizeof(col_id_t));
    pReq->funcIds = taosMemoryMalloc(pReq->nFuncs * sizeof(func_id_t));
    if (!pReq->funcColIds || !pReq->funcIds) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->funcColIds[i]));
    }
    for (int32_t i = 0; i < pReq->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->funcIds[i]));
    }
  }
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->interval[0]));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->interval[1]));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    pReq->sql = taosMemoryMalloc(pReq->sqlLen);
    if (pReq->sql == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    // sql is the trailing field and sqlLen is the declared capacity: require a non-empty wire
    // payload of exactly the declared length whose last byte is the NUL terminator. A zero wire
    // length yields a one-past-end pointer when the field ends the message, and tDecodeCStrToN()
    // would then read one byte past the RPC buffer (CWE-125).
    char    *sqlStr = NULL;
    uint32_t sqlWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&sqlStr, &sqlWireLen));
    if (sqlWireLen == 0 || sqlWireLen != (uint32_t)pReq->sqlLen || sqlStr[sqlWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->sql, sqlStr, sqlWireLen);
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMCreateRsmaReq(SMCreateRsmaReq *pReq) {
  taosMemoryFreeClear(pReq->funcIds);
  taosMemoryFreeClear(pReq->funcColIds);
  taosMemoryFreeClear(pReq->sql);
}

int32_t tSerializeSVCreateRsmaReq(void *buf, int32_t bufLen, SVCreateRsmaReq *pReq) {
  return tSerializeSMCreateRsmaReq(buf, bufLen, (SMCreateRsmaReq *)pReq);
}

int32_t tDeserializeSVCreateRsmaReq(void *buf, int32_t bufLen, SVCreateRsmaReq *pReq) {
  return tDeserializeSMCreateRsmaReq(buf, bufLen, (SMCreateRsmaReq *)pReq);
}

void tFreeSVCreateRsmaReq(SVCreateRsmaReq *pReq) { tFreeSMCreateRsmaReq((SMCreateRsmaReq *)pReq); }

int32_t tSerializeSVAlterRsmaReq(void *buf, int32_t bufLen, SVAlterRsmaReq *pReq) {
  return tSerializeSMCreateRsmaReq(buf, bufLen, (SMCreateRsmaReq *)pReq);
}

int32_t tDeserializeSVAlterRsmaReq(void *buf, int32_t bufLen, SVAlterRsmaReq *pReq) {
  return tDeserializeSMCreateRsmaReq(buf, bufLen, (SMCreateRsmaReq *)pReq);
}

void tFreeSVAlterRsmaReq(SVAlterRsmaReq *pReq) { tFreeSMCreateRsmaReq((SVAlterRsmaReq *)pReq); }

int32_t tSerializeSMAlterRsmaReq(void *buf, int32_t bufLen, SMAlterRsmaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->alterType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->tbType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->nFuncs));
  for (int32_t i = 0; i < pReq->nFuncs; ++i) {
    TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->funcColIds[i]));
  }
  for (int32_t i = 0; i < pReq->nFuncs; ++i) {
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->funcIds[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->sql, pReq->sqlLen));
  }
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMAlterRsmaReq(void *buf, int32_t bufLen, SMAlterRsmaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->name, sizeof(pReq->name)));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->alterType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->tbType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->nFuncs));
  if (pReq->nFuncs > 0) {
    pReq->funcColIds = taosMemoryMalloc(pReq->nFuncs * sizeof(col_id_t));
    pReq->funcIds = taosMemoryMalloc(pReq->nFuncs * sizeof(func_id_t));
    if (!pReq->funcColIds || !pReq->funcIds) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->funcColIds[i]));
    }
    for (int32_t i = 0; i < pReq->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->funcIds[i]));
    }
  }
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    uint8_t* pSql = NULL;
    uint32_t sqlWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pSql, &sqlWireLen));
    // sql is a length-prefixed heap buffer: the raw wire length must match the declared
    // sqlLen, and the payload must carry its terminating NUL, so downstream C string
    // consumers cannot read past the allocation.
    if (sqlWireLen != (uint32_t)pReq->sqlLen || sqlWireLen == 0 || pSql[sqlWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    pReq->sql = taosMemoryMalloc(pReq->sqlLen);
    if (pReq->sql == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_MEMCPY(pReq->sql, pSql, sqlWireLen);
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMAlterRsmaReq(SMAlterRsmaReq *pReq) {
  taosMemoryFreeClear(pReq->funcIds);
  taosMemoryFreeClear(pReq->funcColIds);
  taosMemoryFreeClear(pReq->sql);
}

int32_t tSerializeRsmaInfoRsp(void *buf, int32_t bufLen, SRsmaInfoRsp *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->id));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tbFName));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->version));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->tbType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->intervalUnit));
  TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->nFuncs));
  TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->nColNames));
  for (int32_t i = 0; i < pReq->nFuncs; ++i) {
    TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->funcColIds[i]));
  }
  for (int32_t i = 0; i < pReq->nFuncs; ++i) {
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->funcIds[i]));
  }
  for (int32_t i = 0; i < pReq->nColNames; ++i) {
    char *colName = *(char **)TARRAY_GET_ELEM(pReq->colNames, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, colName));
  }
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->interval[0]));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->interval[1]));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->ownerId));

  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeRsmaInfoRsp(void *buf, int32_t bufLen, SRsmaInfoRsp *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->id));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->tbFName));
  TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->version));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->tbType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->intervalUnit));
  TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->nFuncs));
  TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->nColNames));
  if (pReq->nFuncs > 0) {
    pReq->funcColIds = taosMemoryMalloc(pReq->nFuncs * sizeof(col_id_t));
    pReq->funcIds = taosMemoryMalloc(pReq->nFuncs * sizeof(func_id_t));
    if (!pReq->funcColIds || !pReq->funcIds) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->funcColIds[i]));
    }
    for (int32_t i = 0; i < pReq->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->funcIds[i]));
    }
  }
  if (pReq->nColNames > 0) {
    pReq->colNames = taosArrayInit(pReq->nColNames, sizeof(char *));
    if (!pReq->colNames) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->nColNames; ++i) {
      char colName[TSDB_COL_NAME_LEN + 1] = {0};
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, colName));
      char *pColName = taosStrdup(colName);
      if (pColName == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      if (taosArrayPush(pReq->colNames, &pColName) == NULL) {
        taosMemoryFree(pColName);
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->interval[0]));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->interval[1]));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->ownerId));
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeRsmaInfoRsp(SRsmaInfoRsp *pReq, bool deep) {
  if (pReq) {
    if (deep) {
      taosMemoryFreeClear(pReq->funcIds);
      taosMemoryFreeClear(pReq->funcColIds);
    }
    taosArrayDestroyP(pReq->colNames, NULL);
  }
}

int32_t tSerializeSMDropRsmaReq(void *buf, int32_t bufLen, SMDropRsmaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));

  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropRsmaReq(void *buf, int32_t bufLen, SMDropRsmaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVDropRsmaReq(void *buf, int32_t bufLen, SVDropRsmaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tbName));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->uid));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->tbUid));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->tbType));

  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVDropRsmaReq(void *buf, int32_t bufLen, SVDropRsmaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->tbName));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->uid));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->tbUid));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->tbType));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMDropSmaReq(SMDropSmaReq *pReq) { taosMemoryFreeClear(pReq->dropStreamReq); }

int32_t tSerializeSCreateTagIdxReq(void *buf, int32_t bufLen, SCreateTagIndexReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->stbName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->colName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->idxName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->idxType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igExists));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateTagIdxReq(void *buf, int32_t bufLen, SCreateTagIndexReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char*    pStr = NULL;
  uint32_t wireLen = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // All four fields are fixed-size arrays that mndProcessCreateIdxReq() uses as NUL-terminated C
  // strings (mInfo %s on idxName, mndAcquireDbByStb() -> tNameFromString() -> strlen() on stbName),
  // so the wire payload must carry its NUL terminator. tDecodeCStrToN() only looks for the
  // terminator when the payload exceeds the destination capacity: a payload that exactly fills the
  // array without a trailing '\0' leaves it unterminated and the downstream walk runs past the end
  // of the struct (CWE-125). wireLen == 0 must be rejected as well, because tDecodeBinary() then
  // yields a one-past-end pointer that must not be dereferenced.
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->dbFName) || pStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->dbFName, pStr, wireLen);
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->stbName) || pStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->stbName, pStr, wireLen);
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->colName) || pStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->colName, pStr, wireLen);
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->idxName) || pStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->idxName, pStr, wireLen);
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->idxType));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igExists));
  } else {
    pReq->igExists = 0;
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSDropTagIdxReq(void *buf, int32_t bufLen, SDropTagIndexReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMCreateFullTextReq(void *buf, int32_t bufLen, SMCreateFullTextReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCreateFullTextReq(void *buf, int32_t bufLen, SMCreateFullTextReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}
void tFreeSMCreateFullTextReq(SMCreateFullTextReq *pReq) {
  // impl later
  return;
}

int32_t tSerializeSNotifyReq(void *buf, int32_t bufLen, SNotifyReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->clusterId));

  int32_t nVgroup = taosArrayGetSize(pReq->pVloads);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, nVgroup));
  for (int32_t i = 0; i < nVgroup; ++i) {
    SVnodeLoadLite *vload = TARRAY_GET_ELEM(pReq->pVloads, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, vload->vgId));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, vload->nTimeSeries));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSNotifyReq(void *buf, int32_t bufLen, SNotifyReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->clusterId));
  int32_t nVgroup = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nVgroup));
  if (nVgroup > 0) {
    pReq->pVloads = taosArrayInit_s(sizeof(SVnodeLoadLite), nVgroup);
    if (!pReq->pVloads) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < nVgroup; ++i) {
      SVnodeLoadLite *vload = TARRAY_GET_ELEM(pReq->pVloads, i);
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &(vload->vgId)));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &(vload->nTimeSeries)));
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSNotifyReq(SNotifyReq *pReq) {
  if (pReq) {
    taosArrayDestroy(pReq->pVloads);
  }
}

int32_t tSerializeSStatusReq(void *buf, int32_t bufLen, SStatusReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  // status
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sver));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->dnodeVer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->clusterId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->rebootTime));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->updateTime));
  TAOS_CHECK_EXIT(tEncodeFloat(&encoder, pReq->numOfCores));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfSupportVnodes));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->numOfDiskCfg));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->memTotal));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->memAvail));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dnodeEp));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->machineId));

  // cluster cfg
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->clusterCfg.statusInterval));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->clusterCfg.checkTime));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->clusterCfg.timezone));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->clusterCfg.locale));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->clusterCfg.charset));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->clusterCfg.enableWhiteList));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->clusterCfg.encryptionKeyStat));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->clusterCfg.encryptionKeyChksum));

  // vnode loads
  int32_t vlen = (int32_t)taosArrayGetSize(pReq->pVloads);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, vlen));
  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad *pload = taosArrayGet(pReq->pVloads, i);
    int64_t     reserved = 0;
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pload->vgId));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pload->syncState));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pload->syncRestore));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pload->syncCanRead));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->cacheUsage));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->numOfTables));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->numOfTimeSeries));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->totalStorage));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->compStorage));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->pointsWritten));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pload->numOfCachedTables));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pload->learnerProgress));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->roleTimeMs));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->startTimeMs));
  }

  // mnode loads
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->mload.syncState));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->mload.syncRestore));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->qload.dnodeId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfProcessedQuery));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfProcessedCQuery));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfProcessedFetch));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfProcessedDrop));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfProcessedNotify));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfProcessedHb));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfProcessedDelete));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.cacheDataSize));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfQueryInQueue));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.numOfFetchInQueue));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.timeInQueryQueue));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->qload.timeInFetchQueue));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->statusSeq));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->mload.syncTerm));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->mload.roleTimeMs));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->clusterCfg.ttlChangeOnWrite));

  // vnode extra
  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad *pload = taosArrayGet(pReq->pVloads, i);
    int64_t     reserved = 0;
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->syncTerm));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, reserved));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, reserved));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, reserved));
  }

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->ipWhiteVer));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->analVer));
  TAOS_CHECK_EXIT(tSerializeSMonitorParas(&encoder, &pReq->clusterCfg.monitorParas));

  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad *pload = taosArrayGet(pReq->pVloads, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->syncAppliedIndex));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->syncCommitIndex));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timestamp));

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timestamp));

  // Encode buffer info
  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad *pload = taosArrayGet(pReq->pVloads, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->bufferSegmentUsed));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->bufferSegmentSize));
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->clusterCfg.statusIntervalMs));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeWhiteVer));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->auditDB));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->auditToken));

  vlen = (int32_t)taosArrayGetSize(pReq->pVloads);
  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad *pload = taosArrayGet(pReq->pVloads, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pload->snapSeq));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pload->syncTotalIndex));
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->auditEpSet.numOfEps));
  for (int32_t i = 0; i < pReq->auditEpSet.numOfEps; ++i) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->auditEpSet.eps[i].fqdn));
    TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->auditEpSet.eps[i].port));
    // do not need to encode InUse here, because inUse is not accurate at every time
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->auditVgId));

  // Encode snapshotSending per vnode (appended for backward compat)
  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad *pload = taosArrayGet(pReq->pVloads, i);
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pload->snapshotSending));
  }

  // txn keepalive queries
  int32_t txnQueryLen = (int32_t)taosArrayGetSize(pReq->pTxnActiveQueries);
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, txnQueryLen));
  for (int32_t i = 0; i < txnQueryLen; ++i) {
    STxnActiveQuery *pQuery = TARRAY_GET_ELEM(pReq->pTxnActiveQueries, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pQuery->txnId));
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pQuery->vgId));
  }

  // Encode per-target snapshot-send progress per vnode (appended for backward compat).
  // Appended at the very end: for each vnode, first encode the group count n, then encode n
  // {destDnodeId, total, transferred} entries.
  // An old mnode that cannot decode this does not affect the other fields.
  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad *pload = taosArrayGet(pReq->pVloads, i);
    int32_t     plen = (int32_t)taosArrayGetSize(pload->pSnapProgress);
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, plen));
    for (int32_t j = 0; j < plen; ++j) {
      SVnodeSnapProgress *pProg = taosArrayGet(pload->pSnapProgress, j);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pProg->destDnodeId));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pProg->snapTotalSize));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pProg->snapTransferredSize));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSStatusReq(void *buf, int32_t bufLen, SStatusReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  // status
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sver));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->dnodeVer));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->clusterId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->rebootTime));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->updateTime));
  TAOS_CHECK_EXIT(tDecodeFloat(&decoder, &pReq->numOfCores));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfSupportVnodes));
  TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->numOfDiskCfg));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->memTotal));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->memAvail));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dnodeEp));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->machineId));

  // cluster cfg
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->clusterCfg.statusInterval));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->clusterCfg.checkTime));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->clusterCfg.timezone));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->clusterCfg.locale));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->clusterCfg.charset));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->clusterCfg.enableWhiteList));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->clusterCfg.encryptionKeyStat));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->clusterCfg.encryptionKeyChksum));

  // vnode loads
  int32_t vlen = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vlen));
  pReq->pVloads = taosArrayInit(vlen, sizeof(SVnodeLoad));
  if (pReq->pVloads == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < vlen; ++i) {
    SVnodeLoad vload = {0};
    vload.syncTerm = -1;

    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vload.vgId));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &vload.syncState));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &vload.syncRestore));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &vload.syncCanRead));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.cacheUsage));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.numOfTables));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.numOfTimeSeries));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.totalStorage));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.compStorage));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.pointsWritten));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vload.numOfCachedTables));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vload.learnerProgress));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.roleTimeMs));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload.startTimeMs));
    if (taosArrayPush(pReq->pVloads, &vload) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  // mnode loads
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->mload.syncState));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->mload.syncRestore));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->qload.dnodeId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfProcessedQuery));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfProcessedCQuery));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfProcessedFetch));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfProcessedDrop));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfProcessedNotify));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfProcessedHb));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfProcessedDelete));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.cacheDataSize));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfQueryInQueue));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.numOfFetchInQueue));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.timeInQueryQueue));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->qload.timeInFetchQueue));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->statusSeq));

  pReq->mload.syncTerm = -1;
  pReq->mload.roleTimeMs = 0;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->mload.syncTerm));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->mload.roleTimeMs));
  }

  pReq->clusterCfg.ttlChangeOnWrite = false;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->clusterCfg.ttlChangeOnWrite));
  }

  // vnode extra
  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < vlen; ++i) {
      SVnodeLoad *pLoad = taosArrayGet(pReq->pVloads, i);
      int64_t     reserved = 0;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pLoad->syncTerm));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &reserved));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &reserved));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &reserved));
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->ipWhiteVer));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->analVer));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDeserializeSMonitorParas(&decoder, &pReq->clusterCfg.monitorParas));
  }

  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < vlen; ++i) {
      SVnodeLoad *pLoad = taosArrayGet(pReq->pVloads, i);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pLoad->syncAppliedIndex));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pLoad->syncCommitIndex));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timestamp));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timestamp));
  }

  // Decode buffer info
  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < vlen; ++i) {
      SVnodeLoad *pLoad = taosArrayGet(pReq->pVloads, i);
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pLoad->bufferSegmentUsed));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pLoad->bufferSegmentSize));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->clusterCfg.statusIntervalMs));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeWhiteVer));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->auditDB));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->auditToken));
  }

  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < vlen; ++i) {
      SVnodeLoad *vload = taosArrayGet(pReq->pVloads, i);
      if (vload == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }

      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vload->snapSeq));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &vload->syncTotalIndex));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &(pReq->auditEpSet.numOfEps)));
    int32_t numEps = pReq->auditEpSet.numOfEps;
    if (numEps < 0 || numEps > TSDB_MAX_REPLICA) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    for (int32_t i = 0; i < pReq->auditEpSet.numOfEps; ++i) {
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->auditEpSet.eps[i].fqdn));
      TAOS_CHECK_EXIT(tDecodeI16(&decoder, &(pReq->auditEpSet.eps[i].port)));
    }
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &(pReq->auditVgId)));
  }

  // Decode snapshotSending per vnode (backward compat guard)
  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < vlen; ++i) {
      SVnodeLoad *pLoad = taosArrayGet(pReq->pVloads, i);
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pLoad->snapshotSending));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    // txn keepalive queries
    int32_t nTxnQuery = 0;
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &nTxnQuery));
    if (nTxnQuery > 0) {
      if ((pReq->pTxnActiveQueries = taosArrayInit_s(sizeof(STxnActiveQuery), nTxnQuery))) {
        for (int32_t i = 0; i < nTxnQuery; ++i) {
          STxnActiveQuery *pQuery = TARRAY_GET_ELEM(pReq->pTxnActiveQueries, i);
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pQuery->txnId));
          TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pQuery->vgId));
        }
      }
    }
  }

  // Decode per-target snapshot-send progress per vnode (backward compat guard).
  // An old dnode does not send this segment; if tDecodeIsEnd is true, skip it and leave pSnapProgress NULL.
  // For each vnode, first decode the group count n, then decode n {destDnodeId, total, transferred}
  // entries and append them to pSnapProgress.
  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < vlen; ++i) {
      SVnodeLoad *pLoad = taosArrayGet(pReq->pVloads, i);
      int32_t     plen = 0;
      TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &plen));
      if (plen > 0) {
        pLoad->pSnapProgress = taosArrayInit(plen, sizeof(SVnodeSnapProgress));
        if (pLoad->pSnapProgress == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        for (int32_t j = 0; j < plen; ++j) {
          SVnodeSnapProgress prog = {0};
          TAOS_CHECK_EXIT(tDecodeI32(&decoder, &prog.destDnodeId));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &prog.snapTotalSize));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &prog.snapTransferredSize));
          if (taosArrayPush(pLoad->pSnapProgress, &prog) == NULL) {
            TAOS_CHECK_EXIT(terrno);
          }
        }
      }
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSVnodeLoadArray(SArray *pVloads) {
  // First free each SVnodeLoad's embedded per-target progress array pSnapProgress to avoid a memory leak, then destroy the outer array.
  // pSnapProgress is allocated in vnodeGetLoad(); every place that destroys an SVnodeLoad array must go through this helper.
  if (pVloads != NULL) {
    int32_t vlen = (int32_t)taosArrayGetSize(pVloads);
    for (int32_t i = 0; i < vlen; ++i) {
      SVnodeLoad *pLoad = taosArrayGet(pVloads, i);
      if (pLoad != NULL) {
        taosArrayDestroy(pLoad->pSnapProgress);
        pLoad->pSnapProgress = NULL;
      }
    }
  }
  taosArrayDestroy(pVloads);
}

void tFreeSStatusReq(SStatusReq *pReq) {
  // Reuse the shared helper so the embedded pSnapProgress arrays are freed together with the outer pVloads array.
  tFreeSVnodeLoadArray(pReq->pVloads);
  taosArrayDestroy(pReq->pTxnActiveQueries);
}

int32_t tSerializeSConfigReq(void *buf, int32_t bufLen, SConfigReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cver));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->forceReadConfig));
  if (pReq->forceReadConfig) {
    TAOS_CHECK_EXIT(tSerializeSConfigArray(&encoder, pReq->array));
  }
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSConfigReq(void *buf, int32_t bufLen, SConfigReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cver));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->forceReadConfig));
  if (pReq->forceReadConfig) {
    pReq->array = taosArrayInit(128, sizeof(SConfigItem));
    if (pReq->array == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDeserializeSConfigArray(&decoder, pReq->array));
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSConfigReq(SConfigReq *pReq) { taosArrayDestroy(pReq->array); }

int32_t tSerializeSConfigRsp(void *buf, int32_t bufLen, SConfigRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->forceReadConfig));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->isConifgVerified));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->isVersionVerified));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->cver));
  if ((!pRsp->isConifgVerified) || (!pRsp->isVersionVerified)) {
    TAOS_CHECK_EXIT(tSerializeSConfigArray(&encoder, pRsp->array));
  }
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSConfigRsp(void *buf, int32_t bufLen, SConfigRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->forceReadConfig));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->isConifgVerified));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->isVersionVerified));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->cver));
  if ((!pRsp->isConifgVerified) || (!pRsp->isVersionVerified)) {
    pRsp->array = taosArrayInit(128, sizeof(SConfigItem));
    TAOS_CHECK_EXIT(tDeserializeSConfigArray(&decoder, pRsp->array));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSConfigRsp(SConfigRsp *pRsp) { taosArrayDestroy(pRsp->array); }

int32_t tSerializeSKeySyncReq(void *buf, int32_t bufLen, SKeySyncReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->keyVersion));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->fingerprint));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKeySyncReq(void *buf, int32_t bufLen, SKeySyncReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->keyVersion));
  // fields below are absent when the peer runs an older version
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->fingerprint));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSKeySyncRsp(void *buf, int32_t bufLen, SKeySyncRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->keyVersion));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->needUpdate));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->encryptionKeyStatus));
  if (pRsp->needUpdate) {
    TAOS_CHECK_EXIT(tEncodeCStrWithLen(&encoder, pRsp->svrKey, ENCRYPT_KEY_LEN + 1));
    TAOS_CHECK_EXIT(tEncodeCStrWithLen(&encoder, pRsp->dbKey, ENCRYPT_KEY_LEN + 1));
    TAOS_CHECK_EXIT(tEncodeCStrWithLen(&encoder, pRsp->cfgKey, ENCRYPT_KEY_LEN + 1));
    TAOS_CHECK_EXIT(tEncodeCStrWithLen(&encoder, pRsp->metaKey, ENCRYPT_KEY_LEN + 1));
    TAOS_CHECK_EXIT(tEncodeCStrWithLen(&encoder, pRsp->dataKey, ENCRYPT_KEY_LEN + 1));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->algorithm));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->cfgAlgorithm));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->metaAlgorithm));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->createTime));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->svrKeyUpdateTime));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->dbKeyUpdateTime));
  }
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->confirmed));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->fingerprint));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKeySyncRsp(void *buf, int32_t bufLen, SKeySyncRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->keyVersion));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->needUpdate));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->encryptionKeyStatus));
  if (pRsp->needUpdate) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->svrKey));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->dbKey));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->cfgKey));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->metaKey));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->dataKey));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->algorithm));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->cfgAlgorithm));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->metaAlgorithm));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->createTime));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->svrKeyUpdateTime));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->dbKeyUpdateTime));
  }
  // fields below are absent when the peer runs an older version
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->confirmed));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->fingerprint));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDnodeInfoReq(void *buf, int32_t bufLen, SDnodeInfoReq *pReq) {
  int32_t  code = 0, lino = 0;
  int32_t  tlen = 0;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->machineId));

  tEndEncode(&encoder);

  tlen = encoder.pos;
_exit:
  tEncoderClear(&encoder);
  return code < 0 ? code : tlen;
}

int32_t tDeserializeSDnodeInfoReq(void *buf, int32_t bufLen, SDnodeInfoReq *pReq) {
  int32_t  code = 0, lino = 0;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->machineId, sizeof(pReq->machineId)));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSStatusRsp(void *buf, int32_t bufLen, SStatusRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  // status
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->dnodeVer));

  // dnode cfg
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->dnodeCfg.dnodeId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->dnodeCfg.clusterId));

  // dnode eps
  int32_t dlen = (int32_t)taosArrayGetSize(pRsp->pDnodeEps);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, dlen));
  for (int32_t i = 0; i < dlen; ++i) {
    SDnodeEp *pDnodeEp = taosArrayGet(pRsp->pDnodeEps, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pDnodeEp->id));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pDnodeEp->isMnode));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pDnodeEp->ep.fqdn));
    TAOS_CHECK_EXIT(tEncodeU16(&encoder, pDnodeEp->ep.port));
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->statusSeq));

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->ipWhiteVer));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->analVer));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->timeWhiteVer));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->auditDB));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->auditToken));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->auditEpSet.numOfEps));
  for (int32_t i = 0; i < pRsp->auditEpSet.numOfEps; ++i) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->auditEpSet.eps[i].fqdn));
    TAOS_CHECK_EXIT(tEncodeI16(&encoder, pRsp->auditEpSet.eps[i].port));
    // do not need to encode InUse here, because inUse is not accurate at every time
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->auditVgId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSStatusRsp(void *buf, int32_t bufLen, SStatusRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  // status
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->dnodeVer));

  // cluster cfg
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->dnodeCfg.dnodeId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->dnodeCfg.clusterId));

  // dnode eps
  int32_t dlen = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &dlen));
  pRsp->pDnodeEps = taosArrayInit(dlen, sizeof(SDnodeEp));
  if (pRsp->pDnodeEps == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < dlen; ++i) {
    SDnodeEp dnodeEp = {0};
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &dnodeEp.id));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &dnodeEp.isMnode));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, dnodeEp.ep.fqdn));
    TAOS_CHECK_EXIT(tDecodeU16(&decoder, &dnodeEp.ep.port));
    if (taosArrayPush(pRsp->pDnodeEps, &dnodeEp) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->statusSeq));

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->ipWhiteVer));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->analVer));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->timeWhiteVer));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->auditDB));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->auditToken));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &(pRsp->auditEpSet.numOfEps)));
    int32_t numEps = pRsp->auditEpSet.numOfEps;
    if (numEps < 0 || numEps > TSDB_MAX_REPLICA) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    for (int32_t i = 0; i < pRsp->auditEpSet.numOfEps; ++i) {
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->auditEpSet.eps[i].fqdn));
      TAOS_CHECK_EXIT(tDecodeI16(&decoder, &(pRsp->auditEpSet.eps[i].port)));
    }
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &(pRsp->auditVgId)));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSStatusRsp(SStatusRsp *pRsp) { taosArrayDestroy(pRsp->pDnodeEps); }

int32_t tSerializeSStatisReq(void *buf, int32_t bufLen, SStatisReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->contLen));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->pCont));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->type));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSStatisReq(void *buf, int32_t bufLen, SStatisReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->contLen));
  if (pReq->contLen > 0) {
    pReq->pCont = taosMemoryMalloc(pReq->contLen + 1);
    if (pReq->pCont == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->pCont, pReq->contLen + 1));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, (int8_t *)&pReq->type));
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSStatisReq(SStatisReq *pReq) { taosMemoryFreeClear(pReq->pCont); }

int32_t tSerializeSDropUserReq(void *buf, int32_t bufLen, SDropUserReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreNotExists));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropUserReq(void *buf, int32_t bufLen, SDropUserReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreNotExists));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropUserReq(SDropUserReq *pReq) { FREESQL(); }

int32_t tSerializeSCreateRoleReq(void *buf, int32_t bufLen, SCreateRoleReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->flag));
  ENCODESQL();
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateRoleReq(void *buf, int32_t bufLen, SCreateRoleReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &pReq->flag));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateRoleReq(SCreateRoleReq *pReq) { FREESQL(); }

int32_t tSerializeSDropRoleReq(void *buf, int32_t bufLen, SDropRoleReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->flag));

  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropRoleReq(void *buf, int32_t bufLen, SDropRoleReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &pReq->flag));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropRoleReq(SDropRoleReq *pReq) { FREESQL(); }

int32_t tSerializeSAlterRoleReq(void *buf, int32_t bufLen, SAlterRoleReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->alterType));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->objType));
  TAOS_CHECK_EXIT(tEncodeU32v(&encoder, pReq->flag));
  if (pReq->alterType == TSDB_ALTER_ROLE_ROLE) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->roleName));
  } else if (pReq->alterType == TSDB_ALTER_ROLE_PRIVILEGES) {
    TAOS_CHECK_EXIT(tEncodeU8(&encoder, PRIV_GROUP_CNT));
    for (int32_t i = 0; i < PRIV_GROUP_CNT; i++) {
      TAOS_CHECK_EXIT(tEncodeU64v(&encoder, pReq->privileges.privSet.set[i]));
    }
    int32_t nSelectCols = taosArrayGetSize(pReq->privileges.selectCols);
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, nSelectCols));
    for (int32_t i = 0; i < nSelectCols; i++) {
      SColNameFlag *pCol = TARRAY_GET_ELEM(pReq->privileges.selectCols, i);
      TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pCol->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pCol->colName));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pCol->flags));
    }
    int32_t nInsertCols = taosArrayGetSize(pReq->privileges.insertCols);
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, nInsertCols));
    for (int32_t i = 0; i < nInsertCols; i++) {
      SColNameFlag *pCol = TARRAY_GET_ELEM(pReq->privileges.insertCols, i);
      TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pCol->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pCol->colName));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pCol->flags));
    }
    int32_t nUpdateCols = taosArrayGetSize(pReq->privileges.updateCols);
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, nUpdateCols));
    for (int32_t i = 0; i < nUpdateCols; i++) {
      SColNameFlag *pCol = TARRAY_GET_ELEM(pReq->privileges.updateCols, i);
      TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pCol->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pCol->colName));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pCol->flags));
    }
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->privileges.cond, pReq->privileges.condLen));
  }
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->principal));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->objFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tblName));

  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterRoleReq(void *buf, int32_t bufLen, SAlterRoleReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, (int8_t *)&pReq->alterType));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, (int8_t *)&pReq->objType));
  TAOS_CHECK_EXIT(tDecodeU32v(&decoder, &pReq->flag));
  if (pReq->alterType == TSDB_ALTER_ROLE_ROLE) {
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->roleName, sizeof(pReq->roleName)));
  } else if (pReq->alterType == TSDB_ALTER_ROLE_PRIVILEGES) {
    uint8_t groupCnt = 0;
    TAOS_CHECK_EXIT(tDecodeU8(&decoder, (int8_t *)&groupCnt));
    for (int32_t i = 0; i < groupCnt; i++) {
      if (i < PRIV_GROUP_CNT) {
        TAOS_CHECK_EXIT(tDecodeU64v(&decoder, &pReq->privileges.privSet.set[i]));
      } else {
        uint64_t unused;
        TAOS_CHECK_EXIT(tDecodeU64v(&decoder, &unused));
      }
    }
    int32_t nSelectCols = 0;
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &nSelectCols));
    if (nSelectCols > 0) {
      pReq->privileges.selectCols = taosArrayInit_s(sizeof(SColNameFlag), nSelectCols);
      if (pReq->privileges.selectCols == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < nSelectCols; i++) {
        SColNameFlag *pCol = TARRAY_GET_ELEM(pReq->privileges.selectCols, i);
        TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pCol->colId));
        TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pCol->colName, sizeof(pCol->colName)));
        TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pCol->flags));
      }
    }
    int32_t nInsertCols = 0;
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &nInsertCols));
    if (nInsertCols > 0) {
      pReq->privileges.insertCols = taosArrayInit_s(sizeof(SColNameFlag), nInsertCols);
      if (pReq->privileges.insertCols == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < nInsertCols; i++) {
        SColNameFlag *pCol = TARRAY_GET_ELEM(pReq->privileges.insertCols, i);
        TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pCol->colId));
        TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pCol->colName, sizeof(pCol->colName)));
        TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pCol->flags));
      }
    }
    int32_t nUpdateCols = 0;
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &nUpdateCols));
    if (nUpdateCols > 0) {
      pReq->privileges.updateCols = taosArrayInit_s(sizeof(SColNameFlag), nUpdateCols);
      if (pReq->privileges.updateCols == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < nUpdateCols; i++) {
        SColNameFlag *pCol = TARRAY_GET_ELEM(pReq->privileges.updateCols, i);
        TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pCol->colId));
        TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pCol->colName, sizeof(pCol->colName)));
        TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pCol->flags));
      }
    }
    uint64_t condLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&pReq->privileges.cond, &condLen));
    pReq->privileges.condLen = condLen;
  } else if (pReq->alterType >= TSDB_ALTER_ROLE_MAX) {
    TAOS_CHECK_EXIT(TSDB_CODE_OPS_NOT_SUPPORT);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->principal, sizeof(pReq->principal)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->objFName, sizeof(pReq->objFName)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->tblName, sizeof(pReq->tblName)));

  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSAlterRoleReq(SAlterRoleReq *pReq) {
  if (pReq->alterType == TSDB_ALTER_ROLE_PRIVILEGES) {
    taosArrayDestroy(pReq->privileges.selectCols);
    taosArrayDestroy(pReq->privileges.insertCols);
    taosArrayDestroy(pReq->privileges.updateCols);
    taosMemoryFreeClear(pReq->privileges.cond);
    pReq->privileges.condLen = 0;
    pReq->privileges.selectCols = NULL;
    pReq->privileges.insertCols = NULL;
    pReq->privileges.updateCols = NULL;
  }
  FREESQL();
}

int32_t tSerializeSDropEncryptAlgrReq(void *buf, int32_t bufLen, SDropEncryptAlgrReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->algorithmId));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropEncryptAlgrReq(void *buf, int32_t bufLen, SDropEncryptAlgrReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->algorithmId, sizeof(pReq->algorithmId)));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropEncryptAlgrReq(SDropEncryptAlgrReq *pReq) { FREESQL(); }

int32_t tSerializeSAuditReq(void *buf, int32_t bufLen, SAuditReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->operation));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->table));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sqlLen));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->pSql));
  TAOS_CHECK_EXIT(tEncodeDouble(&encoder, pReq->duration));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->affectedRows));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAuditReq(void *buf, int32_t bufLen, SAuditReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->operation));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->table));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    pReq->pSql = taosMemoryMalloc(pReq->sqlLen + 1);
    if (pReq->pSql == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->pSql, pReq->sqlLen + 1));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeDouble(&decoder, &pReq->duration));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->affectedRows));
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSAuditReq(SAuditReq *pReq) { taosMemoryFreeClear(pReq->pSql); }

int32_t tSerializeSBatchAuditReq(void *buf, int32_t bufLen, SBatchAuditReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t nAudit = taosArrayGetSize(pReq->auditArr);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, nAudit));
  for (int32_t i = 0; i < nAudit; ++i) {
    SAuditReq *audit = TARRAY_GET_ELEM(pReq->auditArr, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, audit->operation));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, audit->db));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, audit->table));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, audit->sqlLen));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, audit->pSql));
    TAOS_CHECK_EXIT(tEncodeDouble(&encoder, audit->duration));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, audit->affectedRows));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBatchAuditReq(void *buf, int32_t bufLen, SBatchAuditReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t nAudit = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nAudit));
  if (nAudit > 0) {
    pReq->auditArr = taosArrayInit_s(sizeof(SAuditReq), nAudit);
    if (!pReq->auditArr) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < nAudit; ++i) {
      SAuditReq *pAudit = TARRAY_GET_ELEM(pReq->auditArr, i);
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pAudit->operation));
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pAudit->db));
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pAudit->table));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pAudit->sqlLen));
      if (pAudit->sqlLen > 0) {
        pAudit->pSql = taosMemoryMalloc(pAudit->sqlLen + 1);
        if (pAudit->pSql == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pAudit->pSql, pAudit->sqlLen + 1));
      }
      TAOS_CHECK_EXIT(tDecodeDouble(&decoder, &pAudit->duration));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pAudit->affectedRows));
    }
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBatchAuditReq(SBatchAuditReq *pReq) {
  if (pReq) {
    int32_t nAudit = taosArrayGetSize(pReq->auditArr);
    for (int32_t i = 0; i < nAudit; ++i) {
      SAuditReq *audit = TARRAY_GET_ELEM(pReq->auditArr, i);
      taosMemoryFreeClear(audit->pSql);
    }
    taosArrayDestroy(pReq->auditArr);
  }
}

SIpWhiteListDual *cloneIpWhiteList(const SIpWhiteListDual *src) {
  if (src == NULL) return NULL;

  int32_t sz = sizeof(SIpWhiteListDual) + src->num * sizeof(SIpRange);

  SIpWhiteListDual *pNew = taosMemoryCalloc(1, sz);
  if (pNew) {
    memcpy(pNew, src, sz);
  }
  return pNew;
}

int32_t cvtIpWhiteListToDual(SIpWhiteList *pWhiteList, SIpWhiteListDual **pWhiteListDual) {
  int32_t           code = 0;
  int32_t           lino = 0;
  SIpWhiteListDual *pList = NULL;
  SIpRange          p6 = {0};

  pList = taosMemoryCalloc(1, sizeof(SIpWhiteListDual) + sizeof(SIpRange) * (pWhiteList->num + 1));
  if (pList == NULL) {
    TAOS_CHECK_GOTO(terrno, &lino, _OVER);
  }
  pList->num = pWhiteList->num;
  for (int i = 0; i < pWhiteList->num; i++) {
    SIpV4Range *pIp4 = &(pWhiteList->pIpRange[i]);
    SIpRange   *pRange = &(pList->pIpRanges[i]);

    pRange->neg = 0;
    pRange->type = 0;
    memcpy(&pRange->ipV4, pIp4, sizeof(SIpV4Range));
  }

  code = createDefaultIp6Range(&p6);
  TAOS_CHECK_GOTO(code, &lino, _OVER);

  memcpy(pList->pIpRanges + pList->num, &p6, sizeof(SIpRange));
  pList->num++;

_OVER:
  if (code != 0) {
    taosMemoryFree(pList);
  } else {
    *pWhiteListDual = pList;
  }
  return code;
}

int32_t createDefaultIp6Range(SIpRange *pRange) {
  int32_t code = 0;
  SIpAddr add6 = {.type = 1, .ipv6 = {"::1"}, .mask = 128};
  return tIpStrToUint(&add6, pRange);
}

int32_t createDefaultIp4Range(SIpRange *pRange) {
  int32_t code = 0;
  SIpAddr add4 = {.type = 0, .ipv4 = {"127.0.0.1"}, .mask = 32};
  return tIpStrToUint(&add4, pRange);
}
int32_t cvtIpWhiteListDualToV4(SIpWhiteListDual *pWhiteListDual, SIpWhiteList **pWhiteList) {
  int32_t code = 0;

  int32_t       num = 0;
  SIpWhiteList *p = taosMemCalloc(1, sizeof(SIpWhiteList) + sizeof(SIpV4Range) * pWhiteListDual->num);
  if (p == NULL) {
    return terrno;
  }

  for (int32_t i = 0; i < pWhiteListDual->num; ++i) {
    SIpRange *pRange = &pWhiteListDual->pIpRanges[i];
    if (pRange->type == 0) {
      memcpy(&p->pIpRange[num], &pRange->ipV4, sizeof(SIpV4Range));
    }
    num++;
  }
  p->num = num;

  *pWhiteList = p;

  return code;
}

void initUserDefautSessCfg(SUserSessCfg *pCfg) {
  pCfg->sessPerUser = -1;
  pCfg->sessConnTime = -1;
  pCfg->sessConnIdleTime = -1;
  pCfg->sessMaxConcurrency = -1;
  pCfg->sessMaxCallVnodeNum = -1;
}
static int32_t tEncodeSessCfg(SEncoder *encoder, SUserSessCfg *pCfg) {
  int32_t code = 0;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tEncodeI32(encoder, pCfg->sessPerUser));
  TAOS_CHECK_EXIT(tEncodeI32(encoder, pCfg->sessConnTime));
  TAOS_CHECK_EXIT(tEncodeI32(encoder, pCfg->sessConnIdleTime));
  TAOS_CHECK_EXIT(tEncodeI32(encoder, pCfg->sessMaxConcurrency));
  TAOS_CHECK_EXIT(tEncodeI32(encoder, pCfg->sessMaxCallVnodeNum));
_exit:
  return code;
}

static int32_t tDecodeSessCfg(SDecoder *decoder, SUserSessCfg *pCfg) {
  int32_t code = 0;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &pCfg->sessPerUser));
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &pCfg->sessConnTime));
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &pCfg->sessConnIdleTime));
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &pCfg->sessMaxConcurrency));
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &pCfg->sessMaxCallVnodeNum));
_exit:
  return code;
}
void copyIpRange(SIpRange *pDst, const SIpRange *pSrc) {
  memset(pDst, 0, sizeof(*pDst));
  pDst->type = pSrc->type;
  pDst->neg = pSrc->neg;
  if (pSrc->type == 0) {
    memcpy(&pDst->ipV4, &pSrc->ipV4, sizeof(SIpV4Range));
  } else {
    memcpy(&pDst->ipV6, &pSrc->ipV6, sizeof(SIpV6Range));
  }
}

SDateTimeWhiteList *cloneDateTimeWhiteList(const SDateTimeWhiteList *src) {
  if (src == NULL) return NULL;

  int32_t sz = sizeof(SDateTimeWhiteList) + src->num * sizeof(SDateTimeWhiteListItem);

  SDateTimeWhiteList *pNew = taosMemoryCalloc(1, sz);
  if (pNew) {
    memcpy(pNew, src, sz);
  }
  return pNew;
}

// isTimeInDateTimeWhiteList checks if the given time is included in the whitelist.
// it returns true if:
//
// 1. all entries are positive and the time falls into any of the entries.
// 2. all entries are negative and the time does not fall into any of the entries.
// 3. there are both positive and negative entries, and the time falls into any
//    positive entry and does not fall into any negative entry.
//
// otherwise, it returns false.
//
// Note: tm is seconds since 1970-01-01 00:00:00 UTC, interpreted as local time,
//       can be obtained by taosGetTimestampSec().
//
// TODO: the whitelist entries are sorted, we can use binary search to optimize the performance.
bool isTimeInDateTimeWhiteList(const SDateTimeWhiteList *wl, int64_t tm) {
  if (wl == NULL || wl->num == 0) {
    return true;
  }

  bool hasWhite = false, inWhite = false;
  // convert tm to week seconds based on sys_localtime
  // week starts from Sunday (tm_wday = 0)
  time_t    t = (time_t)tm;
  struct tm ltm;
  if (taosLocalTime(&t, &ltm, NULL, 0, NULL) == NULL) {
    return false;
  }
  int32_t weekSec = ltm.tm_wday * 86400 + ltm.tm_hour * 3600 + ltm.tm_min * 60 + ltm.tm_sec;

  for (int32_t i = 0; i < wl->num; ++i) {
    const SDateTimeWhiteListItem *item = &wl->ranges[i];
    if (item->neg) {
      if (item->absolute) {
        if (tm >= item->start && tm < item->start + item->duration) {
          return false;
        }
      } else {
        if (weekSec >= item->start && weekSec < item->start + item->duration) {
          return false;
        }
      }
    } else if (!inWhite) {
      hasWhite = true;
      if (item->absolute) {
        if (tm >= item->start && tm < item->start + item->duration) {
          inWhite = true;
        }
      } else {
        if (weekSec >= item->start && weekSec < item->start + item->duration) {
          inWhite = true;
        }
      }
    }
  }

  return (!hasWhite) || inWhite;
}

int32_t tEncodeSDateTimeRange(SEncoder *pEncoder, const SDateTimeRange *pRange) {
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRange->neg));
  TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pRange->year));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRange->month));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRange->day));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRange->hour));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRange->minute));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRange->duration));
  return 0;
}

int32_t tDecodeSDateTimeRange(SDecoder *pDecoder, SDateTimeRange *pRange) {
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRange->neg));
  TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &pRange->year));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRange->month));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRange->day));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRange->hour));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRange->minute));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRange->duration));
  return 0;
}

int32_t tSerializeSCreateEncryptAlgrReq(void *buf, int32_t bufLen, SCreateEncryptAlgrReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->algorithmId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->desc));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->osslAlgrName));
  ENCODESQL();
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}
int32_t tDeserializeSCreateEncryptAlgrReq(void *buf, int32_t bufLen, SCreateEncryptAlgrReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->algorithmId, sizeof(pReq->algorithmId)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->name, sizeof(pReq->name)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->desc, sizeof(pReq->desc)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->type, sizeof(pReq->type)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->osslAlgrName, sizeof(pReq->osslAlgrName)));
  DECODESQL();

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}
void tFreeSCreateEncryptAlgrReq(SCreateEncryptAlgrReq *pReq) { FREESQL(); }

void tDeriveScramCred(const char *passHash, SScramCred *pScram) {
  memset(pScram, 0, sizeof(*pScram));
#ifdef USE_LIBGSASL
  char salt[TSDB_SCRAM_SALT_LEN] = {0};
  char saltedPassword[TSDB_SCRAM_KEY_LEN] = {0};
  char clientKey[TSDB_SCRAM_KEY_LEN] = {0};
  char serverKey[TSDB_SCRAM_KEY_LEN] = {0};
  char storedKey[TSDB_SCRAM_KEY_LEN] = {0};

  if (gsasl_nonce(salt, sizeof(salt)) != GSASL_OK) return;
  int rc = gsasl_scram_secrets_from_password(GSASL_HASH_SHA256, passHash, TSDB_SCRAM_DEFAULT_ITER,
                                              salt, sizeof(salt),
                                              saltedPassword, clientKey, serverKey, storedKey);
  if (rc != GSASL_OK) return;
  pScram->algo = TSDB_SCRAM_ALGO_SHA256;
  pScram->iter = TSDB_SCRAM_DEFAULT_ITER;
  pScram->saltLen = sizeof(salt);
  memcpy(pScram->salt, salt, sizeof(salt));
  memcpy(pScram->storedKey, storedKey, sizeof(storedKey));
  memcpy(pScram->serverKey, serverKey, sizeof(serverKey));
#endif
}

int32_t tSerializeSCreateUserReq(void *buf, int32_t bufLen, SCreateUserReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->createType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->superUser));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->sysInfo));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->enable));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->pass, sizeof(pReq->pass)));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isSimplePass));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isComplexPass));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isDefaultPass));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->passLen));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numIpRanges));
  for (int32_t i = 0; i < pReq->numIpRanges; ++i) {
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, 0));  // for backward compatibility
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, 0));  // for backward compatibility
  }
  ENCODESQL();
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isImport));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->createDb));

  for (int32_t i = 0; i < pReq->numIpRanges; ++i) {
    SIpRange *pRange = &pReq->pIpDualRanges[i];
    code = tSerializeIpRange(&encoder, pRange);
    TAOS_CHECK_EXIT(code);
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreExists));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->totpseed));

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->changepass));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->negIpRanges));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->negTimeRanges));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sessionPerUser));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->connectTime));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->connectIdleTime));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->callPerSession));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vnodePerCall));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->failedLoginAttempts));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordLifeTime));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordReuseTime));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordReuseMax));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordLockTime));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordGraceTime));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->inactiveAccountTime));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->allowTokenNum));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numTimeRanges));
  for (int32_t i = 0; i < pReq->numTimeRanges; ++i) {
    TAOS_CHECK_EXIT(tEncodeSDateTimeRange(&encoder, &pReq->pTimeRanges[i]));
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasSessionPerUser));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasConnectTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasConnectIdleTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasCallPerSession));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasVnodePerCall));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasFailedLoginAttempts));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordLifeTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordReuseTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordReuseMax));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordLockTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordGraceTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasInactiveAccountTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasAllowTokenNum));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasSecurityLevel));
  if (pReq->hasSecurityLevel) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->minSecLevel));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->maxSecLevel));
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->scram.algo));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->scram.iter));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->scram.saltLen));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->scram.salt, sizeof(pReq->scram.salt)));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->scram.storedKey, sizeof(pReq->scram.storedKey)));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->scram.serverKey, sizeof(pReq->scram.serverKey)));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateUserReq(void *buf, int32_t bufLen, SCreateUserReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->createType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->superUser));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->sysInfo));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enable));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  TAOS_CHECK_EXIT(tDecodeBinaryTo(&decoder, pReq->pass, sizeof(pReq->pass)));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isSimplePass));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isComplexPass));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isDefaultPass));
  TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->passLen));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numIpRanges));
  for (int32_t i = 0; i < pReq->numIpRanges; ++i) {
    uint32_t dummy;
    TAOS_CHECK_EXIT(tDecodeU32(&decoder, &dummy));  // for backward compatibility
    TAOS_CHECK_EXIT(tDecodeU32(&decoder, &dummy));  // for backward compatibility
  }
  DECODESQL();
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isImport));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->createDb));
  }

  if (!tDecodeIsEnd(&decoder)) {
    pReq->pIpDualRanges = taosMemoryMalloc(pReq->numIpRanges * sizeof(SIpRange));
    if (pReq->pIpDualRanges == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->numIpRanges; ++i) {
      SIpRange *pRange = &pReq->pIpDualRanges[i];
      code = tDeserializeIpRange(&decoder, pRange, true);
      TAOS_CHECK_EXIT(code);
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreExists));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->totpseed));

    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->changepass));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->negIpRanges));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->negTimeRanges));

    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sessionPerUser));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->connectTime));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->connectIdleTime));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->callPerSession));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vnodePerCall));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->failedLoginAttempts));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordLifeTime));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordReuseTime));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordReuseMax));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordLockTime));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordGraceTime));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->inactiveAccountTime));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->allowTokenNum));

    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numTimeRanges));
    pReq->pTimeRanges = taosMemoryMalloc(pReq->numTimeRanges * sizeof(SDateTimeRange));
    if (pReq->pTimeRanges == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->numTimeRanges; ++i) {
      TAOS_CHECK_EXIT(tDecodeSDateTimeRange(&decoder, &pReq->pTimeRanges[i]));
    }
  }

  if (tDecodeIsEnd(&decoder)) {
    pReq->hasSessionPerUser = 1;
    pReq->hasConnectTime = 1;
    pReq->hasConnectIdleTime = 1;
    pReq->hasCallPerSession = 1;
    pReq->hasVnodePerCall = 1;
    pReq->hasFailedLoginAttempts = 1;
    pReq->hasPasswordLifeTime = 1;
    pReq->hasPasswordReuseTime = 1;
    pReq->hasPasswordReuseMax = 1;
    pReq->hasPasswordLockTime = 1;
    pReq->hasPasswordGraceTime = 1;
    pReq->hasInactiveAccountTime = 1;
    pReq->hasAllowTokenNum = 1;
  } else {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasSessionPerUser));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasConnectTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasConnectIdleTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasCallPerSession));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasVnodePerCall));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasFailedLoginAttempts));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordLifeTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordReuseTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordReuseMax));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordLockTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordGraceTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasInactiveAccountTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasAllowTokenNum));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasSecurityLevel));
  }
  if (pReq->hasSecurityLevel) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->minSecLevel));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->maxSecLevel));
  } else {
    pReq->minSecLevel = TSDB_DEFAULT_USER_MIN_SECURITY_LEVEL;
    pReq->maxSecLevel = TSDB_DEFAULT_USER_MAX_SECURITY_LEVEL;
  }
  if (!tDecodeIsEnd(&decoder)) {
    uint8_t *pBin = NULL;
    uint32_t binLen = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->scram.algo));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->scram.iter));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->scram.saltLen));
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBin, &binLen));
    if (binLen == sizeof(pReq->scram.salt)) memcpy(pReq->scram.salt, pBin, binLen);
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBin, &binLen));
    if (binLen == sizeof(pReq->scram.storedKey)) memcpy(pReq->scram.storedKey, pBin, binLen);
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBin, &binLen));
    if (binLen == sizeof(pReq->scram.serverKey)) memcpy(pReq->scram.serverKey, pBin, binLen);
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

static int32_t getIpv4Range(SUpdateUserIpWhite *pReq, SIpV4Range **pIpRange, int32_t *num) {
  int32_t code = 0;
  if (pReq->numOfRange <= 0) {
    return code;
  }

  SIpV4Range *p = taosMemoryCalloc(1, pReq->numOfRange * sizeof(SIpV4Range));
  if (p == NULL) {
    return terrno;
  }

  int32_t cnt = 0;
  for (int32_t i = 0; i < pReq->numOfRange; i++) {
    SIpRange *pRange = &pReq->pIpDualRanges[i];
    if (pRange->type == 0) {
      SIpV4Range *pIp4 = (SIpV4Range *)&pRange->ipV4;
      memcpy(&p[cnt], pIp4, sizeof(SIpV4Range));
    } else {
      continue;
    }
  }

  *pIpRange = p;
  *num = cnt;

  return code;
}
int32_t tSerializeSUpdateIpWhite(void *buf, int32_t bufLen, SUpdateIpWhite *pReq) {
  SEncoder    encoder = {0};
  int32_t     code = 0;
  int32_t     lino;
  int32_t     tlen;
  int32_t     num = 0;
  SIpV4Range *p = NULL;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->ver));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfUser));
  for (int i = 0; i < pReq->numOfUser; i++) {
    SUpdateUserIpWhite *pUser = &(pReq->pUserIpWhite[i]);

    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pUser->ver));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pUser->user));

    TAOS_CHECK_EXIT(getIpv4Range(pUser, &p, &num));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
    for (int32_t i = 0; i < num; i++) {
      SIpV4Range *pRange = &p[i];
      TAOS_CHECK_EXIT(tEncodeU32(&encoder, pRange->ip));
      TAOS_CHECK_EXIT(tEncodeU32(&encoder, pRange->mask));
    }
    taosMemFreeClear(p);
  }

  tEndEncode(&encoder);

_exit:
  taosMemFreeClear(p);
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}
int32_t tDeserializeSUpdateIpWhite(void *buf, int32_t bufLen, SUpdateIpWhite *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // impl later
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->ver));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfUser));

  if ((pReq->pUserIpWhite = taosMemoryCalloc(1, sizeof(SUpdateUserIpWhite) * pReq->numOfUser)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int i = 0; i < pReq->numOfUser; i++) {
    SUpdateUserIpWhite *pUserWhite = &pReq->pUserIpWhite[i];
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pUserWhite->ver));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pUserWhite->user));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pUserWhite->numOfRange));

    if ((pUserWhite->pIpRanges = taosMemoryCalloc(1, pUserWhite->numOfRange * sizeof(SIpV4Range))) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int j = 0; j < pUserWhite->numOfRange; j++) {
      SIpV4Range *pRange = &pUserWhite->pIpRanges[j];
      TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pRange->ip));
      TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pRange->mask));
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}
void tFreeSUpdateIpWhiteReq(SUpdateIpWhite *pReq) {
  if (pReq == NULL) return;

  if (pReq->pUserIpWhite) {
    for (int i = 0; i < pReq->numOfUser; i++) {
      SUpdateUserIpWhite *pUserWhite = &pReq->pUserIpWhite[i];
      taosMemoryFree(pUserWhite->pIpRanges);
    }
  }
  taosMemoryFree(pReq->pUserIpWhite);
  return;
}

int32_t tSerializeIpRange(SEncoder *encoder, SIpRange *pRange) {
  int32_t lino;
  int32_t code = 0;

  TAOS_CHECK_EXIT(tEncodeI8(encoder, pRange->type));
  TAOS_CHECK_EXIT(tEncodeI8(encoder, pRange->neg));
  if (pRange->type == 0) {
    SIpV4Range *pIp4 = (SIpV4Range *)&pRange->ipV4;
    TAOS_CHECK_EXIT(tEncodeU32(encoder, pIp4->ip));
    TAOS_CHECK_EXIT(tEncodeU32(encoder, pIp4->mask));
  } else {
    SIpV6Range *pIp6 = (SIpV6Range *)&pRange->ipV6;
    TAOS_CHECK_EXIT(tEncodeU64(encoder, pIp6->addr[0]));
    TAOS_CHECK_EXIT(tEncodeU64(encoder, pIp6->addr[1]));
    TAOS_CHECK_EXIT(tEncodeU32(encoder, pIp6->mask));
  }
_exit:
  return code;
}

int32_t tDeserializeIpRange(SDecoder *decoder, SIpRange *pRange, bool supportNeg) {
  int32_t lino = 0;
  int32_t code = 0;

  TAOS_CHECK_EXIT(tDecodeI8(decoder, &pRange->type));
  if (supportNeg) {
    TAOS_CHECK_EXIT(tDecodeI8(decoder, &pRange->neg));
  } else {
    pRange->neg = 0;
  }
  if (pRange->type == 0) {
    SIpV4Range *pIp4 = (SIpV4Range *)&pRange->ipV4;
    TAOS_CHECK_EXIT(tDecodeU32(decoder, &pIp4->ip));
    TAOS_CHECK_EXIT(tDecodeU32(decoder, &pIp4->mask));
  } else {
    SIpV6Range *pIp6 = (SIpV6Range *)&pRange->ipV6;
    TAOS_CHECK_EXIT(tDecodeU64(decoder, &pIp6->addr[0]));
    TAOS_CHECK_EXIT(tDecodeU64(decoder, &pIp6->addr[1]));
    TAOS_CHECK_EXIT(tDecodeU32(decoder, &pIp6->mask));
  }
_exit:
  return code;
}
int32_t tSerializeSUpdateIpWhiteDual(void *buf, int32_t bufLen, SUpdateIpWhite *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->ver));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfUser));
  for (int i = 0; i < pReq->numOfUser; i++) {
    SUpdateUserIpWhite *pUser = &(pReq->pUserIpWhite[i]);

    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pUser->ver));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pUser->user));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pUser->numOfRange));
    for (int j = 0; j < pUser->numOfRange; j++) {
      SIpRange *pRange = &pUser->pIpDualRanges[j];
      TAOS_CHECK_EXIT(tSerializeIpRange(&encoder, pRange));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}
int32_t tDeserializeSUpdateIpWhiteDual(void *buf, int32_t bufLen, SUpdateIpWhite *pReq) {
  TD_SEAM_RET(tDeserializeSUpdateIpWhiteDual, int32_t (*)(void*, int32_t, SUpdateIpWhite*), (buf, bufLen, pReq));
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // impl later
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->ver));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfUser));

  if ((pReq->pUserIpWhite = taosMemoryCalloc(1, sizeof(SUpdateUserIpWhite) * pReq->numOfUser)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int i = 0; i < pReq->numOfUser; i++) {
    SUpdateUserIpWhite *pUserWhite = &pReq->pUserIpWhite[i];
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pUserWhite->ver));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pUserWhite->user));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pUserWhite->numOfRange));

    if ((pUserWhite->pIpRanges = taosMemoryCalloc(1, pUserWhite->numOfRange * sizeof(SIpRange))) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int j = 0; j < pUserWhite->numOfRange; j++) {
      SIpRange *pRange = &pUserWhite->pIpDualRanges[j];
      TAOS_CHECK_EXIT(tDeserializeIpRange(&decoder, pRange, true));
    }
  }

  tEndDecode(&decoder);
_exit:
  if (code < 0) {
    uError("Failed to deserialize SUpdateIpWhiteDual at line %d, code: %s", lino, tstrerror(code));
  }
  tDecoderClear(&decoder);
  return code;
}
void tFreeSUpdateIpWhiteDualReq(SUpdateIpWhite *pReq) {
  if (pReq == NULL) return;

  if (pReq->pUserIpWhite) {
    for (int i = 0; i < pReq->numOfUser; i++) {
      SUpdateUserIpWhite *pUserWhite = &pReq->pUserIpWhite[i];
      taosMemoryFree(pUserWhite->pIpDualRanges);
    }
  }
  taosMemoryFree(pReq->pUserIpWhite);
  return;
}

int32_t cloneSUpdateIpWhiteReq(SUpdateIpWhite *pReq, SUpdateIpWhite **pUpdateMsg) {
  int32_t code = 0;
  if (pReq == NULL) {
    return 0;
  }
  SUpdateIpWhite *pClone = taosMemoryCalloc(1, sizeof(SUpdateIpWhite));
  if (pClone == NULL) {
    return terrno;
  }

  pClone->numOfUser = pReq->numOfUser;
  pClone->ver = pReq->ver;
  pClone->pUserIpWhite = taosMemoryCalloc(1, sizeof(SUpdateUserIpWhite) * pReq->numOfUser);
  if (pClone->pUserIpWhite == NULL) {
    taosMemoryFree(pClone);
    return terrno;
  }

  for (int i = 0; i < pReq->numOfUser; i++) {
    SUpdateUserIpWhite *pNew = &pClone->pUserIpWhite[i];
    SUpdateUserIpWhite *pOld = &pReq->pUserIpWhite[i];

    pNew->ver = pOld->ver;
    memcpy(pNew->user, pOld->user, strlen(pOld->user));
    pNew->numOfRange = pOld->numOfRange;

    int32_t sz = pOld->numOfRange * sizeof(SIpRange);
    pNew->pIpDualRanges = taosMemoryCalloc(1, sz);
    if (pNew->pIpDualRanges == NULL) {
      code = terrno;
      break;
    }
    memcpy(pNew->pIpDualRanges, pOld->pIpDualRanges, sz);
  }
_return:
  if (code < 0) {
    tFreeSUpdateIpWhiteReq(pClone);
    taosMemoryFree(pClone);
  } else {
    *pUpdateMsg = pClone;
  }
  return code;
}
int32_t tSerializeRetrieveWhiteListReq(void *buf, int32_t bufLen, SRetrieveWhiteListReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->ver));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeRetrieveWhiteListReq(void *buf, int32_t bufLen, SRetrieveWhiteListReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->ver));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeRetrieveAnalyticAlgoReq(void *buf, int32_t bufLen, SRetrieveAnalyticsAlgoReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->analVer));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeRetrieveAnalyticAlgoReq(void *buf, int32_t bufLen, SRetrieveAnalyticsAlgoReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->analVer));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeRetrieveAnalyticAlgoRsp(void *buf, int32_t bufLen, SRetrieveAnalyticAlgoRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  int32_t numOfAlgos = 0;
  void   *pIter = taosHashIterate(pRsp->hash, NULL);
  while (pIter != NULL) {
    SAnalyticsUrl *pUrl = pIter;
    size_t         nameLen = 0;
    const char    *name = taosHashGetKey(pIter, &nameLen);
    if (nameLen > 0 && nameLen <= TSDB_ANALYTIC_ALGO_KEY_LEN && pUrl->urlLen > 0) {
      numOfAlgos++;
    }
    pIter = taosHashIterate(pRsp->hash, pIter);
  }

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->ver));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfAlgos));

  pIter = taosHashIterate(pRsp->hash, NULL);
  while (pIter != NULL) {
    SAnalyticsUrl *pUrl = pIter;
    size_t         nameLen = 0;
    const char    *name = taosHashGetKey(pIter, &nameLen);
    if (nameLen > 0 && pUrl->urlLen > 0) {
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, nameLen));
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)name, nameLen));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pUrl->anode));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pUrl->type));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pUrl->urlLen));
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pUrl->url, pUrl->urlLen));
    }
    pIter = taosHashIterate(pRsp->hash, pIter);
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeRetrieveAnalyticAlgoRsp(void *buf, int32_t bufLen, SRetrieveAnalyticAlgoRsp *pRsp) {
  TD_SEAM_RET(tDeserializeRetrieveAnalyticAlgoRsp, int32_t (*)(void*, int32_t, SRetrieveAnalyticAlgoRsp*), (buf, bufLen, pRsp));
  if (pRsp->hash == NULL) {
    pRsp->hash = taosHashInit(64, MurmurHash3_32, true, HASH_ENTRY_LOCK);
    if (pRsp->hash == NULL) {
      terrno = TSDB_CODE_OUT_OF_BUFFER;
      return terrno;
    }
  }

  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  int32_t       numOfAlgos = 0;
  int32_t       nameLen;
  int32_t       type;
  char          name[TSDB_ANALYTIC_ALGO_KEY_LEN];
  SAnalyticsUrl url = {0};

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->ver));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfAlgos));

  for (int32_t f = 0; f < numOfAlgos; ++f) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nameLen));
    if (nameLen <= 0 || nameLen > TSDB_ANALYTIC_ALGO_KEY_LEN) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, name));

    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &url.anode));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &type));
    url.type = (EAnalyAlgoType)type;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &url.urlLen));
    if (url.urlLen > 0) {
      TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&url.url, NULL) < 0);
    }

    char dstName[TSDB_ANALYTIC_ALGO_KEY_LEN + 1] = {0};
    (void)strntolower(dstName, name, nameLen);

    TAOS_CHECK_EXIT(taosHashPut(pRsp->hash, dstName, nameLen, &url, sizeof(SAnalyticsUrl)));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeRetrieveAnalyticAlgoRsp(SRetrieveAnalyticAlgoRsp *pRsp) {
  void *pIter = taosHashIterate(pRsp->hash, NULL);
  while (pIter != NULL) {
    SAnalyticsUrl *pUrl = (SAnalyticsUrl *)pIter;
    taosMemoryFree(pUrl->url);
    pIter = taosHashIterate(pRsp->hash, pIter);
  }
  taosHashCleanup(pRsp->hash);

  pRsp->hash = NULL;
}

void tFreeSCreateUserReq(SCreateUserReq *pReq) {
  FREESQL();
  taosMemoryFreeClear(pReq->pIpDualRanges);
  taosMemoryFreeClear(pReq->pTimeRanges);
}

int32_t tSerializeSAlterUserReq(void *buf, int32_t bufLen, SAlterUserReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->alterType));

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isView));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPassword));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasTotpseed));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasEnable));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasSysinfo));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasCreatedb));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasChangepass));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasSessionPerUser));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasConnectTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasConnectIdleTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasCallPerSession));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasVnodePerCall));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasFailedLoginAttempts));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordLifeTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordReuseTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordReuseMax));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordLockTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPasswordGraceTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasInactiveAccountTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasAllowTokenNum));

  if (pReq->hasEnable) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->enable));
  }
  if (pReq->hasSysinfo) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->sysinfo));
  }
  if (pReq->hasCreatedb) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->createdb));
  }
  if (pReq->hasChangepass) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->changepass));
  }

  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  if (pReq->hasPassword) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->pass, sizeof(pReq->pass)));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isSimplePass));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isComplexPass));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isDefaultPass));
    TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->passLen));
  }
  if (pReq->hasTotpseed) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->totpseed));
  }

  if (pReq->hasSessionPerUser) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sessionPerUser));
  }
  if (pReq->hasConnectTime) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->connectTime));
  }
  if (pReq->hasConnectIdleTime) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->connectIdleTime));
  }
  if (pReq->hasCallPerSession) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->callPerSession));
  }
  if (pReq->hasVnodePerCall) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vnodePerCall));
  }
  if (pReq->hasFailedLoginAttempts) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->failedLoginAttempts));
  }
  if (pReq->hasPasswordLifeTime) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordLifeTime));
  }
  if (pReq->hasPasswordReuseTime) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordReuseTime));
  }
  if (pReq->hasPasswordReuseMax) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordReuseMax));
  }
  if (pReq->hasPasswordLockTime) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordLockTime));
  }
  if (pReq->hasPasswordGraceTime) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->passwordGraceTime));
  }
  if (pReq->hasInactiveAccountTime) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->inactiveAccountTime));
  }
  if (pReq->hasAllowTokenNum) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->allowTokenNum));
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numIpRanges));
  if (pReq->numIpRanges > 0) {
    for (int32_t i = 0; i < pReq->numIpRanges; ++i) {
      SIpRange *pRange = pReq->pIpRanges + i;
      code = tSerializeIpRange(&encoder, pRange);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numDropIpRanges));
  if (pReq->numDropIpRanges > 0) {
    for (int32_t i = 0; i < pReq->numDropIpRanges; ++i) {
      SIpRange *pRange = pReq->pDropIpRanges + i;
      code = tSerializeIpRange(&encoder, pRange);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numTimeRanges));
  if (pReq->numTimeRanges > 0) {
    for (int32_t i = 0; i < pReq->numTimeRanges; ++i) {
      SDateTimeRange *pRange = pReq->pTimeRanges + i;
      code = tEncodeSDateTimeRange(&encoder, pRange);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numDropTimeRanges));
  if (pReq->numDropTimeRanges > 0) {
    for (int32_t i = 0; i < pReq->numDropTimeRanges; ++i) {
      SDateTimeRange *pRange = pReq->pDropTimeRanges + i;
      code = tEncodeSDateTimeRange(&encoder, pRange);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->objname));
  int32_t len = strlen(pReq->tabName);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, len));
  if (len > 0) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tabName));
  }
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->tagCond, pReq->tagCondLen));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, 0));  // obsolete
  ENCODESQL();
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasSecurityLevel));
  if (pReq->hasSecurityLevel) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->minSecLevel));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->maxSecLevel));
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->scram.algo));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->scram.iter));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->scram.saltLen));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->scram.salt, sizeof(pReq->scram.salt)));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->scram.storedKey, sizeof(pReq->scram.storedKey)));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->scram.serverKey, sizeof(pReq->scram.serverKey)));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterUserReq(void *buf, int32_t bufLen, SAlterUserReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->alterType));

  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isView));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPassword));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasTotpseed));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasEnable));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasSysinfo));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasCreatedb));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasChangepass));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasSessionPerUser));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasConnectTime));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasConnectIdleTime));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasCallPerSession));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasVnodePerCall));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasFailedLoginAttempts));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordLifeTime));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordReuseTime));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordReuseMax));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordLockTime));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPasswordGraceTime));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasInactiveAccountTime));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasAllowTokenNum));

  if (pReq->hasEnable) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enable));
  }
  if (pReq->hasSysinfo) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->sysinfo));
  }
  if (pReq->hasCreatedb) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->createdb));
  }
  if (pReq->hasChangepass) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->changepass));
  }

  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  if (pReq->hasPassword) {
    TAOS_CHECK_EXIT(tDecodeBinaryTo(&decoder, pReq->pass, sizeof(pReq->pass)));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isSimplePass));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isComplexPass));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isDefaultPass));
    TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->passLen));
  }
  if (pReq->hasTotpseed) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->totpseed));
  }

  if (pReq->hasSessionPerUser) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sessionPerUser));
  }
  if (pReq->hasConnectTime) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->connectTime));
  }
  if (pReq->hasConnectIdleTime) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->connectIdleTime));
  }
  if (pReq->hasCallPerSession) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->callPerSession));
  }
  if (pReq->hasVnodePerCall) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vnodePerCall));
  }
  if (pReq->hasFailedLoginAttempts) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->failedLoginAttempts));
  }
  if (pReq->hasPasswordLifeTime) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordLifeTime));
  }
  if (pReq->hasPasswordReuseTime) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordReuseTime));
  }
  if (pReq->hasPasswordReuseMax) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordReuseMax));
  }
  if (pReq->hasPasswordLockTime) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordLockTime));
  }
  if (pReq->hasPasswordGraceTime) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->passwordGraceTime));
  }
  if (pReq->hasInactiveAccountTime) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->inactiveAccountTime));
  }
  if (pReq->hasAllowTokenNum) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->allowTokenNum));
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numIpRanges));
  if (pReq->numIpRanges > 0) {
    pReq->pIpRanges = taosMemoryMalloc(pReq->numIpRanges * sizeof(SIpRange));
    if (pReq->pIpRanges == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->numIpRanges; ++i) {
      SIpRange *pRange = pReq->pIpRanges + i;
      code = tDeserializeIpRange(&decoder, pRange, true);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numDropIpRanges));
  if (pReq->numDropIpRanges > 0) {
    pReq->pDropIpRanges = taosMemoryMalloc(pReq->numDropIpRanges * sizeof(SIpRange));
    if (pReq->pDropIpRanges == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->numDropIpRanges; ++i) {
      SIpRange *pRange = pReq->pDropIpRanges + i;
      code = tDeserializeIpRange(&decoder, pRange, true);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numTimeRanges));
  if (pReq->numTimeRanges > 0) {
    pReq->pTimeRanges = taosMemoryMalloc(pReq->numTimeRanges * sizeof(SDateTimeRange));
    if (pReq->pTimeRanges == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->numTimeRanges; ++i) {
      SDateTimeRange *pRange = pReq->pTimeRanges + i;
      code = tDecodeSDateTimeRange(&decoder, pRange);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numDropTimeRanges));
  if (pReq->numDropTimeRanges > 0) {
    pReq->pDropTimeRanges = taosMemoryMalloc(pReq->numDropTimeRanges * sizeof(SDateTimeRange));
    if (pReq->pDropTimeRanges == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pReq->numDropTimeRanges; ++i) {
      SDateTimeRange *pRange = pReq->pDropTimeRanges + i;
      code = tDecodeSDateTimeRange(&decoder, pRange);
      TAOS_CHECK_EXIT(code);
    }
  }

  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->objname));

  int32_t len = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &len));
  if (len > 0) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->tabName));
  }

  uint64_t tagCondLen = 0;
  TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&pReq->tagCond, &tagCondLen));
  pReq->tagCondLen = tagCondLen;
  int64_t obsolete;
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &obsolete));
  DECODESQL();
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasSecurityLevel));
    if (pReq->hasSecurityLevel) {
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->minSecLevel));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->maxSecLevel));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    uint8_t *pBin = NULL;
    uint32_t binLen = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->scram.algo));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->scram.iter));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->scram.saltLen));
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBin, &binLen));
    if (binLen == sizeof(pReq->scram.salt)) memcpy(pReq->scram.salt, pBin, binLen);
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBin, &binLen));
    if (binLen == sizeof(pReq->scram.storedKey)) memcpy(pReq->scram.storedKey, pBin, binLen);
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBin, &binLen));
    if (binLen == sizeof(pReq->scram.serverKey)) memcpy(pReq->scram.serverKey, pBin, binLen);
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSAlterUserReq(SAlterUserReq *pReq) {
  taosMemoryFreeClear(pReq->tagCond);
  taosMemoryFree(pReq->pIpRanges);
  taosMemoryFree(pReq->pTimeRanges);
  taosMemoryFree(pReq->pDropIpRanges);
  taosMemoryFree(pReq->pDropTimeRanges);
  FREESQL();
}

int32_t tSerializeSCreateTokenReq(void *buf, int32_t bufLen, SCreateTokenReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->enable));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreExists));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ttl));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->provider));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->extraInfo));

  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateTokenReq(void *buf, int32_t bufLen, SCreateTokenReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enable));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreExists));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ttl));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->provider));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->extraInfo));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateTokenReq(SCreateTokenReq *pReq) { FREESQL(); }

int32_t tSerializeSCreateTokenResp(void *buf, int32_t bufLen, SCreateTokenRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->token));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateTokenResp(void *buf, int32_t bufLen, SCreateTokenRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->user));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->token));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateTokenResp(SCreateTokenRsp *pRsp) { return; }

int32_t tSerializeSAlterTokenReq(void *buf, int32_t bufLen, SAlterTokenReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasEnable));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasTtl));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasProvider));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasExtraInfo));

  if (pReq->hasEnable) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->enable));
  }

  if (pReq->hasTtl) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ttl));
  }

  if (pReq->hasProvider) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->provider));
  }

  if (pReq->hasExtraInfo) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->extraInfo));
  }

  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterTokenReq(void *buf, int32_t bufLen, SAlterTokenReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));

  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasEnable));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasTtl));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasProvider));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasExtraInfo));

  if (pReq->hasEnable) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enable));
  }

  if (pReq->hasTtl) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ttl));
  }

  if (pReq->hasProvider) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->provider));
  }

  if (pReq->hasExtraInfo) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->extraInfo));
  }

  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSAlterTokenReq(SAlterTokenReq *pReq) { FREESQL(); }

int32_t tSerializeSDropTokenReq(void *buf, int32_t bufLen, SDropTokenReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreNotExists));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropTokenReq(void *buf, int32_t bufLen, SDropTokenReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreNotExists));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropTokenReq(SDropTokenReq *pReq) { FREESQL(); }

int32_t tSerializeSCreateTotpSecretReq(void *buf, int32_t bufLen, SCreateTotpSecretReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateTotpSecretReq(void *buf, int32_t bufLen, SCreateTotpSecretReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->user, sizeof(pReq->user)));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateTotpSecretReq(SCreateTotpSecretReq *pReq) { FREESQL(); }

int32_t tSerializeSCreateTotpSecretRsp(void *buf, int32_t bufLen, SCreateTotpSecretRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->totpSecret));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateTotpSecretRsp(void *buf, int32_t bufLen, SCreateTotpSecretRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->user));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->totpSecret));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSGetUserAuthReq(void *buf, int32_t bufLen, SGetUserAuthReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSGetUserAuthReq(void *buf, int32_t bufLen, SGetUserAuthReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // pReq->user is a fixed-size array that the handler uses as a NUL-terminated C string (mTrace
  // %s, then mndAcquireUser() -> sdbGetkeySize() -> strlen()), so the wire payload must carry its
  // NUL terminator; otherwise that walk runs past the end of the array (CWE-125). wireLen == 0
  // also covers an empty encoding, for which tDecodeBinary() yields a one-past-end pointer that
  // must not be dereferenced.
  {
    char    *userStr = NULL;
    uint32_t userWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&userStr, &userWireLen));
    if (userWireLen == 0 || userWireLen > sizeof(pReq->user) || userStr[userWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->user, userStr, userWireLen);
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializePrivSysObjPolicies(SEncoder *pEncoder, SPrivSet *sysPriv, SHashObj *pHash) {
  int32_t code = 0, lino = 0;
  TAOS_CHECK_EXIT(tEncodeU8(pEncoder, PRIV_GROUP_CNT));
  for (int32_t i = 0; i < PRIV_GROUP_CNT; ++i) {
    TAOS_CHECK_EXIT(tEncodeU64v(pEncoder, sysPriv->set[i]));
  }
  size_t  klen = 0;
  int32_t nObjPrivs = taosHashGetSize(pHash);
  TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nObjPrivs));
  if (nObjPrivs > 0) {
    void *pIter = NULL;
    while ((pIter = taosHashIterate(pHash, pIter))) {
      char *objKey = taosHashGetKey(pIter, &klen);
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, objKey));
      SPrivSet *pPrivSet = &((SPrivObjPolicies *)pIter)->policy;
      for (int32_t i = 0; i < PRIV_GROUP_CNT; ++i) {
        TAOS_CHECK_EXIT(tEncodeU64v(pEncoder, ((SPrivSet *)pIter)->set[i]));
      }
    }
  }
_exit:
  return code;
}

int32_t tDeserializePrivSysObjPolicies(SDecoder *pDecoder, SPrivSet *sysPriv, SHashObj **pHash) {
  int32_t code = 0, lino = 0;

  uint8_t nPrivGroups = 0;
  TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &nPrivGroups));
  int32_t nRealGroups = nPrivGroups > PRIV_GROUP_CNT ? PRIV_GROUP_CNT : nPrivGroups;
  for (int32_t i = 0; i < nPrivGroups; ++i) {
    if (i < nRealGroups) {
      TAOS_CHECK_EXIT(tDecodeU64v(pDecoder, &sysPriv->set[i]));
    } else {
      uint64_t discard = 0;
      TAOS_CHECK_EXIT(tDecodeU64v(pDecoder, &discard));
    }
  }

  size_t  klen = 0;
  int32_t nObjPrivs = 0;
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nObjPrivs));
  if (nObjPrivs > 0) {
    if (!(*pHash = taosHashInit(nObjPrivs, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK))) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < nObjPrivs; ++i) {
      char objKey[TSDB_PRIV_MAX_KEY_LEN] = {0};
      TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, objKey));
      SPrivObjPolicies policies = {0};
      for (int32_t j = 0; j < nRealGroups; ++j) {
        if (j < nRealGroups) {
          TAOS_CHECK_EXIT(tDecodeU64v(pDecoder, &policies.policy.set[j]));
        } else {
          uint64_t discard = 0;
          TAOS_CHECK_EXIT(tDecodeU64v(pDecoder, &discard));
        }
      }
      TAOS_CHECK_EXIT(taosHashPut(*pHash, objKey, strlen(objKey) + 1, &policies, sizeof(SPrivObjPolicies)));
    }
  }
_exit:
  return code;
}

int32_t tSerializePrivTblPolicies(SEncoder *pEncoder, SHashObj *pHash) {
  int32_t code = 0, lino = 0;
  size_t  klen = 0, vlen = 0;
  int32_t nPolicies = taosHashGetSize((SHashObj *)pHash);
  TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nPolicies));
  if (nPolicies > 0) {
    void *pIter = NULL;
    while ((pIter = taosHashIterate((SHashObj *)pHash, pIter))) {
      char *tbKey = taosHashGetKey(pIter, &klen);
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, tbKey));
      if ((vlen = taosHashGetValueSize(pIter)) == 0) {
        TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, 0));
        continue;  // 1.*.* or 1.db.*
      }
      SPrivTblPolicies *pTblPolicies = (SPrivTblPolicies *)pIter;
      int32_t           nTblPolicies = taosArrayGetSize(pTblPolicies->policy);
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nTblPolicies));
      for (int32_t j = 0; j < nTblPolicies; ++j) {
        SPrivTblPolicy *pPolicy = (SPrivTblPolicy *)TARRAY_GET_ELEM(pTblPolicies->policy, j);
        TAOS_CHECK_EXIT(tEncodeI64v(pEncoder, pPolicy->updateUs));
        // encode columns
        int32_t nCols = taosArrayGetSize(pPolicy->cols);
        TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nCols));
        for (int32_t k = 0; k < nCols; ++k) {
          SColNameFlag *pCol = (SColNameFlag *)TARRAY_GET_ELEM(pPolicy->cols, k);
          TAOS_CHECK_EXIT(tEncodeI16v(pEncoder, pCol->colId));
          TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pCol->colName));
          TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pCol->flags));
        }
        // encode with clause
        TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pPolicy->condLen));
        if (pPolicy->condLen > 0) {  // the condLen contains the last '\0'
          TAOS_CHECK_EXIT(tEncodeCStrWithLen(pEncoder, pPolicy->cond, pPolicy->condLen - 1));
        }
      }
    }
  }
_exit:
  return code;
}

int32_t tDeserializePrivTblPolicies(SDecoder *pDecoder, SHashObj **pHash) {
  int32_t code = 0, lino = 0;
  size_t  klen = 0;
  int32_t nPolicies = 0;
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nPolicies));
  if (nPolicies > 0) {
    if (!(*pHash = taosHashInit(nPolicies, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK))) {
      TAOS_CHECK_EXIT(terrno);
    }
    taosHashSetFreeFp(*pHash, privTblPoliciesFree);
    for (int32_t i = 0; i < nPolicies; ++i) {
      char tbKey[TSDB_TABLE_FNAME_LEN] = {0};
      TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, tbKey));
      SPrivTblPolicies tblPolicies = {0};
      int32_t          nTblPolicies = 0;
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nTblPolicies));
      for (int32_t k = 0; k < nTblPolicies; ++k) {
        SPrivTblPolicy policy = {0};
        TAOS_CHECK_EXIT(tDecodeI64v(pDecoder, &policy.updateUs));
        // decode columns
        int32_t nCols = 0;
        TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nCols));
        if (nCols > 0) {
          if (!(policy.cols = taosArrayInit_s(sizeof(SColNameFlag), nCols))) {
            TAOS_CHECK_EXIT(terrno);
          }
          for (int32_t k = 0; k < nCols; ++k) {
            SColNameFlag *col = TARRAY_GET_ELEM(policy.cols, k);
            TAOS_CHECK_EXIT(tDecodeI16v(pDecoder, &col->colId));
            TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, col->colName));
            TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &col->flags));
          }
        }
        // decode with clause
        TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &policy.condLen));
        if (policy.condLen > 0) {
          TAOS_CHECK_EXIT(tDecodeCStrAlloc(pDecoder, &policy.cond));
        }
        if (!(tblPolicies.policy = taosArrayInit(nTblPolicies, sizeof(SPrivTblPolicy)))) {
          TAOS_CHECK_EXIT(terrno);
        }
        if (!taosArrayPush(tblPolicies.policy, &policy)) {
          TAOS_CHECK_EXIT(terrno);
        }
      }

      TAOS_CHECK_EXIT(taosHashPut(*pHash, tbKey, strlen(tbKey) + 1, &tblPolicies, sizeof(SPrivTblPolicies)));
    }
  }
_exit:
  return code;
}

int32_t tSerializeTokenStatuses(SEncoder *pEncoder, SHashObj *pHash) {
  int32_t code = 0, lino = 0;
  size_t  klen = 0, vlen = 0;
  int32_t nTokens = (pHash == NULL ? 0 : taosHashGetSize(pHash));
  TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nTokens));
  if (nTokens == 0) {
    return code;
  }

  void *pIter = NULL;
  while ((pIter = taosHashIterate((SHashObj *)pHash, pIter))) {
    char *name = taosHashGetKey(pIter, &klen);
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, name));

    STokenStatus *status = (STokenStatus *)pIter;
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, status->enabled));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, status->expireTime));
  }

_exit:
  return code;
}

int32_t tDeserializeTokenStatuses(SDecoder *pDecoder, SHashObj **pHash) {
  int32_t code = 0, lino = 0;
  size_t  klen = 0;
  int32_t nTokens = 0;
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nTokens));
  if (nTokens <= 0) {
    *pHash = NULL;
    return 0;
  }

  *pHash = taosHashInit(nTokens, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  if (*pHash == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < nTokens; ++i) {
    char name[TSDB_TOKEN_NAME_LEN] = {0};
    TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, name));
    STokenStatus status = {0};
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &status.enabled));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &status.expireTime));
    TAOS_CHECK_EXIT(taosHashPut(*pHash, name, strlen(name) + 1, &status, sizeof(STokenStatus)));
  }

_exit:
  return code;
}

int32_t tSerializeSGetUserAuthRspImpl(SEncoder *pEncoder, SGetUserAuthRsp *pRsp) {
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRsp->user));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->superAuth));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->sysInfo));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->enable));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->dropped));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->version));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->passVer));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->whiteListVer));
  TAOS_CHECK_RETURN(tEncodeSessCfg(pEncoder, &pRsp->sessCfg));
  TAOS_CHECK_RETURN(tEncodeI64v(pEncoder, pRsp->timeWhiteListVer));
  TAOS_CHECK_RETURN(tEncodeI64v(pEncoder, pRsp->userId));
  TAOS_CHECK_RETURN(tSerializePrivSysObjPolicies(pEncoder, &pRsp->sysPrivs, pRsp->objPrivs));
  TAOS_CHECK_RETURN(tSerializePrivTblPolicies(pEncoder, pRsp->selectTbs));
  TAOS_CHECK_RETURN(tSerializePrivTblPolicies(pEncoder, pRsp->insertTbs));
  TAOS_CHECK_RETURN(tSerializePrivTblPolicies(pEncoder, pRsp->deleteTbs));
  TAOS_CHECK_RETURN(tSerializeTokenStatuses(pEncoder, pRsp->tokens));
  TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pRsp->flags));
  int32_t nOwnedDbs = taosHashGetSize(pRsp->ownedDbs);
  TAOS_CHECK_RETURN(tEncodeI32v(pEncoder, nOwnedDbs));
  void *pIter = NULL;
  while ((pIter = taosHashIterate(pRsp->ownedDbs, pIter))) {
    char *key = taosHashGetKey(pIter, NULL);  // key: dbFName
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, key));
  }

  return 0;
}

int32_t tSerializeSGetUserAuthRsp(void *buf, int32_t bufLen, SGetUserAuthRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tSerializeSGetUserAuthRspImpl(&encoder, pRsp));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSGetUserAuthRspImpl(SDecoder *pDecoder, SGetUserAuthRsp *pRsp) {
  int32_t code = 0, lino = 0;
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRsp->user));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->superAuth));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->sysInfo));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->enable));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->dropped));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->version));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->passVer));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pRsp->whiteListVer));
  TAOS_CHECK_EXIT(tDecodeSessCfg(pDecoder, &pRsp->sessCfg));
  TAOS_CHECK_EXIT(tDecodeI64v(pDecoder, &pRsp->timeWhiteListVer));
  TAOS_CHECK_EXIT(tDecodeI64v(pDecoder, &pRsp->userId));
  TAOS_CHECK_EXIT(tDeserializePrivSysObjPolicies(pDecoder, &pRsp->sysPrivs, &pRsp->objPrivs));
  TAOS_CHECK_EXIT(tDeserializePrivTblPolicies(pDecoder, &pRsp->selectTbs));
  TAOS_CHECK_EXIT(tDeserializePrivTblPolicies(pDecoder, &pRsp->insertTbs));
  TAOS_CHECK_EXIT(tDeserializePrivTblPolicies(pDecoder, &pRsp->deleteTbs));
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDeserializeTokenStatuses(pDecoder, &pRsp->tokens));
    TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pRsp->flags));
    int32_t nOwnedDbs = 0;
    TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nOwnedDbs));
    if (nOwnedDbs > 0) {
      if (!pRsp->ownedDbs &&
          !(pRsp->ownedDbs =
                taosHashInit(nOwnedDbs, taosGetDefaultHashFunction(TSDB_DATA_TYPE_VARCHAR), 1, HASH_ENTRY_LOCK))) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < nOwnedDbs; ++i) {
        int32_t keyLen = 0;
        char   *key = NULL;
        TAOS_CHECK_EXIT(tDecodeCStrAndLen(pDecoder, &key, &keyLen));
        // Same empty-encoding case: taosHashPut copies keyLen + 1 bytes from key, which is a
        // one-past-end pointer when keyLen == 0, and an empty database name is not a valid key.
        if (keyLen == 0) {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        TAOS_CHECK_EXIT(taosHashPut(pRsp->ownedDbs, key, keyLen + 1, NULL, 0));
      }
    }
  } else {
    pRsp->tokens = NULL;
    pRsp->flags = 0;
    pRsp->ownedDbs = NULL;
  }

_exit:
  if (code < 0) {
    uError("tDeserializeSGetUserAuthRsp failed at line %d since: %s", lino, tstrerror(code));
    tFreeSGetUserAuthRsp(pRsp);
  }
  return code;
}

int32_t tDeserializeSGetUserAuthRsp(void *buf, int32_t bufLen, SGetUserAuthRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDeserializeSGetUserAuthRspImpl(&decoder, pRsp));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSGetUserAuthRsp(SGetUserAuthRsp *pRsp) {
  taosHashCleanup(pRsp->objPrivs);
  taosHashCleanup(pRsp->selectTbs);
  taosHashCleanup(pRsp->insertTbs);
  taosHashCleanup(pRsp->deleteTbs);
  taosHashCleanup(pRsp->tokens);
  taosHashCleanup(pRsp->ownedDbs);
  pRsp->objPrivs = NULL;
  pRsp->selectTbs = NULL;
  pRsp->insertTbs = NULL;
  pRsp->deleteTbs = NULL;
  pRsp->tokens = NULL;
  pRsp->ownedDbs = NULL;
}

int32_t tSerializeSGetUserWhiteListReq(void *buf, int32_t bufLen, SGetUserWhiteListReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSGetUserWhiteListReq(void *buf, int32_t bufLen, SGetUserWhiteListReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // pReq->user is a fixed-size array that the handlers use as a NUL-terminated C string (mTrace
  // %s, then mndAcquireUser() -> sdbGetkeySize() -> strlen()), so the wire payload must carry its
  // NUL terminator; otherwise that walk runs past the end of the array (CWE-125). wireLen == 0
  // also covers an empty encoding, for which tDecodeBinary() yields a one-past-end pointer that
  // must not be dereferenced.
  {
    char    *userStr = NULL;
    uint32_t userWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&userStr, &userWireLen));
    if (userWireLen == 0 || userWireLen > sizeof(pReq->user) || userStr[userWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->user, userStr, userWireLen);
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSGetUserIpWhiteListRsp(void *buf, int32_t bufLen, SGetUserIpWhiteListRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->user));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numWhiteLists));
  for (int i = 0; i < pRsp->numWhiteLists; ++i) {
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, pRsp->pWhiteLists[i].ip));
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, pRsp->pWhiteLists[i].mask));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSGetUserIpWhiteListRsp(void *buf, int32_t bufLen, SGetUserIpWhiteListRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->user));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numWhiteLists));
  pRsp->pWhiteLists = taosMemoryMalloc(pRsp->numWhiteLists * sizeof(SIpV4Range));
  if (pRsp->pWhiteLists == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < pRsp->numWhiteLists; ++i) {
    TAOS_CHECK_EXIT(tDecodeU32(&decoder, &(pRsp->pWhiteLists[i].ip)));
    TAOS_CHECK_EXIT(tDecodeU32(&decoder, &(pRsp->pWhiteLists[i].mask)));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}
void tFreeSGetUserIpWhiteListRsp(SGetUserIpWhiteListRsp *pRsp) { taosMemoryFree(pRsp->pWhiteLists); }

int32_t tSerializeSInstanceRegisterReq(void *buf, int32_t bufLen, SInstanceRegisterReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->id));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->desc));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->expire));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSInstanceRegisterReq(void *buf, int32_t bufLen, SInstanceRegisterReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->id));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->type));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->desc));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->expire));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSInstanceListReq(void *buf, int32_t bufLen, SInstanceListReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  tlen;
  int32_t  lino;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->filter_type));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSInstanceListReq(void *buf, int32_t bufLen, SInstanceListReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // filter_type is a fixed-size array that mndProcessInstanceList() uses as a NUL-terminated C
  // string (strlen/strncasecmp), so the wire payload must carry its NUL terminator. wireLen == 0
  // must be rejected as well: tDecodeBinary() then yields a one-past-end pointer when the field is
  // last in the message, and tDecodeCStrToN() would read one byte past the decoded region (CWE-125).
  {
    char    *pStr = NULL;
    uint32_t wireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&pStr, &wireLen));
    if (wireLen == 0 || wireLen > sizeof(pReq->filter_type) || pStr[wireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->filter_type, pStr, wireLen);
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSInstanceListRsp(void *buf, int32_t bufLen, SInstanceListRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  tlen;
  int32_t  lino;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->count));
  if (pRsp->ids != NULL) {
    for (int32_t i = 0; i < pRsp->count; i++) {
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->ids[i]));
    }
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSInstanceListRsp(void *buf, int32_t bufLen, SInstanceListRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char     idBuf[TSDB_INSTANCE_ID_LEN] = {0};

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->count));

  if (pRsp->count < 0) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }

  if (pRsp->count > 0) {
    pRsp->ids = taosMemoryCalloc(pRsp->count, sizeof(char *));
    if (pRsp->ids == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t i = 0; i < pRsp->count; i++) {
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, idBuf));
      pRsp->ids[i] = taosStrdup(idBuf);
      if (pRsp->ids[i] == NULL) {
        // Free already allocated strings on error
        for (int32_t j = 0; j < i; j++) {
          taosMemoryFree(pRsp->ids[j]);
        }
        taosMemoryFree(pRsp->ids);
        pRsp->ids = NULL;
        TAOS_CHECK_EXIT(terrno);
      }
    }
  } else {
    pRsp->ids = NULL;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSGetUserIpWhiteListDualRsp(void *buf, int32_t bufLen, SGetUserIpWhiteListRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->user));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numWhiteLists));
  for (int i = 0; i < pRsp->numWhiteLists; ++i) {
    SIpRange *range = &pRsp->pWhiteListsDual[i];
    TAOS_CHECK_EXIT(tSerializeIpRange(&encoder, range));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}
int32_t tDeserializeSGetUserIpWhiteListDualRsp(void *buf, int32_t bufLen, SGetUserIpWhiteListRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->user));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numWhiteLists));

  pRsp->pWhiteListsDual = taosMemoryMalloc(pRsp->numWhiteLists * sizeof(SIpRange));
  if (pRsp->pWhiteListsDual == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < pRsp->numWhiteLists; ++i) {
    SIpRange *range = &pRsp->pWhiteListsDual[i];
    TAOS_CHECK_EXIT(tDeserializeIpRange(&decoder, range, true));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tIpStrToUint(const SIpAddr *addr, SIpRange *range) {
  int32_t code = 0;
  range->type = addr->type;
  range->neg = 0;
  const char *buf = IP_ADDR_STR(addr);
  if (addr->type == 0) {
    struct in_addr taddr;
    if (inet_pton(AF_INET, buf, &taddr) <= 0) {
      code = TSDB_CODE_THIRDPARTY_ERROR;
    }

    SIpV4Range *ipv4 = &range->ipV4;
    ipv4->ip = taddr.s_addr;
    ipv4->mask = addr->mask;
  } else if (addr->type == 1) {
    struct in6_addr taddr;
    if (inet_pton(AF_INET6, buf, &(taddr)) <= 0) {
      code = TSDB_CODE_THIRDPARTY_ERROR;
    }

    SIpV6Range *ipv6 = &range->ipV6;
    memcpy(&ipv6->addr[0], taddr.s6_addr, 8);
    memcpy(&ipv6->addr[1], taddr.s6_addr + 8, 8);

    ipv6->mask = addr->mask;
  }
  return code;
}

int32_t tIpUintToStr(const SIpRange *range, SIpAddr *addr) {
  int32_t code = 0;
  addr->type = range->type;
  if (addr->type == 0) {
    struct in_addr taddr;
    memcpy(&taddr.s_addr, &range->ipV4.ip, sizeof(taddr.s_addr));
    if (inet_ntop(AF_INET, &taddr, addr->ipv4, sizeof(addr->ipv4)) == NULL) {
      code = TSDB_CODE_THIRDPARTY_ERROR;
    }
    addr->mask = range->ipV4.mask;
  } else {
    struct in6_addr taddr;
    memcpy(taddr.s6_addr, &range->ipV6.addr[0], 8);
    memcpy(taddr.s6_addr + 8, &range->ipV6.addr[1], 8);
    if (inet_ntop(AF_INET6, &taddr, addr->ipv6, sizeof(addr->ipv6)) == NULL) {
      code = TSDB_CODE_THIRDPARTY_ERROR;
    }
    addr->mask = range->ipV6.mask;
  }

  return code;
}
int32_t tIpRangeSetMask(SIpRange *range, int32_t mask) {
  if (range->type == 0) {
    SIpV4Range *p4 = (SIpV4Range *)&range->ipV4;
    if (mask < 0 || mask > 32) {
      return TSDB_CODE_PAR_INVALID_IP_RANGE;
    }
    p4->mask = mask;
  } else {
    SIpV6Range *p6 = (SIpV6Range *)&range->ipV6;
    if (mask < 0 || mask > 128) {
      return TSDB_CODE_PAR_INVALID_IP_RANGE;
    }
    p6->mask = mask;
  }
  return 0;
}

void tIpRangeSetDefaultMask(SIpRange *range) {
  if (range->type == 0) {
    SIpV4Range *p4 = (SIpV4Range *)&range->ipV4;
    p4->mask = 128;
  } else {
    SIpV6Range *p6 = (SIpV6Range *)&range->ipV6;
    p6->mask = 32;
  }
}
void tFreeSGetUserIpWhiteListDualRsp(SGetUserIpWhiteListRsp *pRsp) { taosMemoryFree(pRsp->pWhiteListsDual); }

bool isValidDateTimeRange(SDateTimeRange *pRange) {
  if (pRange->hour < 0 || pRange->hour > 23) {
    return false;
  }
  if (pRange->minute < 0 || pRange->minute > 59) {
    return false;
  }
  if (pRange->duration < 1) {
    return false;
  }

  if (pRange->month == -1) {
    if (pRange->day < 0 || pRange->day > 6) {
      return false;
    }
    if (pRange->duration > 7 * 24 * 60) {
      return false;
    }
  } else {
    if (pRange->year < 1970 || pRange->year > 9999) {
      return false;
    }
    if (pRange->month < 1 || pRange->month > 12) {
      return false;
    }
    if (pRange->day < 1) {
      return false;
    }
    int32_t days[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    if ((pRange->year % 4 == 0 && pRange->year % 100 != 0) || (pRange->year % 400 == 0)) {
      days[1] = 29;
    }
    if (pRange->day > days[pRange->month - 1]) {
      return false;
    }
  }

  return true;
}

void DateTimeRangeToWhiteListItem(SDateTimeWhiteListItem *dst, const SDateTimeRange *src) {
  if (src->month == -1) {
    dst->start = src->day * 86400 + src->hour * 3600 + src->minute * 60;
    dst->absolute = false;
  } else {
    struct tm t = {0};
    t.tm_year = src->year - 1900;
    t.tm_mon = src->month - 1;
    t.tm_mday = src->day;
    t.tm_hour = src->hour;
    t.tm_min = src->minute;
    dst->start = taosMktime(&t, NULL);
    dst->absolute = true;
  }
  dst->duration = src->duration * 60;
  dst->neg = (src->neg != 0);
}

bool isDateTimeWhiteListItemExpired(const SDateTimeWhiteListItem *item) {
  if (!item->absolute) {
    return false;
  }

  int64_t now = taosGetTimestampMs() / 1000;
  return now > (item->start + item->duration);
}

int32_t tSerializeSUserDateTimeWhiteList(void *buf, int32_t bufLen, SUserDateTimeWhiteList *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->user));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->ver));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numWhiteLists));

  for (int i = 0; i < pRsp->numWhiteLists; ++i) {
    SDateTimeWhiteListItem *range = &pRsp->pWhiteLists[i];
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, range->absolute));
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, range->neg));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, range->start));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, range->duration));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSUserDateTimeWhiteList(void *buf, int32_t bufLen, SUserDateTimeWhiteList *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->user));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->ver));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numWhiteLists));

  pRsp->pWhiteLists = taosMemoryMalloc(pRsp->numWhiteLists * sizeof(SDateTimeWhiteListItem));
  if (pRsp->pWhiteLists == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < pRsp->numWhiteLists; ++i) {
    SDateTimeWhiteListItem *range = &pRsp->pWhiteLists[i];
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &range->absolute));
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &range->neg));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &range->start));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &range->duration));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSUserDateTimeWhiteList(SUserDateTimeWhiteList *pRsp) { taosMemoryFree(pRsp->pWhiteLists); }

int32_t cloneSUserDateTimeWhiteList(const SUserDateTimeWhiteList *src, SUserDateTimeWhiteList *dest) {
  if (src == NULL || dest == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SUserDateTimeWhiteList *pNew = dest;
  pNew->ver = src->ver;
  tstrncpy(pNew->user, src->user, TSDB_USER_LEN);
  pNew->numWhiteLists = src->numWhiteLists;

  if (src->numWhiteLists > 0) {
    pNew->pWhiteLists = (SDateTimeWhiteListItem *)taosMemoryCalloc(src->numWhiteLists, sizeof(SDateTimeWhiteListItem));
    if (pNew->pWhiteLists == NULL) {
      return terrno;
    }
    memcpy(pNew->pWhiteLists, src->pWhiteLists, src->numWhiteLists * sizeof(SDateTimeWhiteListItem));
  } else {
    pNew->pWhiteLists = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tSerializeSRetrieveDateTimeWhiteListRsp(void *buf, int32_t bufLen, SRetrieveDateTimeWhiteListRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->ver));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfUser));
  for (int i = 0; i < pRsp->numOfUser; ++i) {
    SUserDateTimeWhiteList *pUser = &pRsp->pUsers[i];
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pUser->user));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pUser->ver));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pUser->numWhiteLists));

    for (int j = 0; j < pUser->numWhiteLists; ++j) {
      SDateTimeWhiteListItem *range = &pUser->pWhiteLists[j];
      TAOS_CHECK_EXIT(tEncodeBool(&encoder, range->absolute));
      TAOS_CHECK_EXIT(tEncodeBool(&encoder, range->neg));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, range->start));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, range->duration));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t cloneDataTimeWhiteListRsp(const SRetrieveDateTimeWhiteListRsp *src, SRetrieveDateTimeWhiteListRsp **dest) {
  int32_t code = 0;
  int32_t lino = 0;

  SRetrieveDateTimeWhiteListRsp *p = taosMemoryCalloc(1, sizeof(SRetrieveDateTimeWhiteListRsp));
  if (p == NULL) {
    return terrno;
  }

  p->ver = src->ver;
  p->numOfUser = src->numOfUser;
  p->pUsers = taosMemoryMalloc(src->numOfUser * sizeof(SUserDateTimeWhiteList));
  if (p->pUsers == NULL) {
    TAOS_CHECK_GOTO(terrno, &lino, _error);
  }

  for (int32_t i = 0; i < src->numOfUser; ++i) {
    const SUserDateTimeWhiteList *srcUser = &src->pUsers[i];
    SUserDateTimeWhiteList       *destUser = &p->pUsers[i];

    destUser->ver = srcUser->ver;
    tstrncpy(destUser->user, srcUser->user, sizeof(destUser->user));

    destUser->numWhiteLists = srcUser->numWhiteLists;

    destUser->pWhiteLists = taosMemoryMalloc(destUser->numWhiteLists * sizeof(SDateTimeWhiteListItem));
    if (destUser->pWhiteLists == NULL) {
      TAOS_CHECK_GOTO(terrno, &lino, _error);
    }
    memcpy(destUser->pWhiteLists, srcUser->pWhiteLists, destUser->numWhiteLists * sizeof(SDateTimeWhiteListItem));
  }

_error:
  if (code != 0) {
    tFreeSRetrieveDateTimeWhiteListRsp(p);
    taosMemFree(p);
    p = NULL;
  }

  *dest = p;
  return code;
}
int32_t tDeserializeSRetrieveDateTimeWhiteListRsp(void *buf, int32_t bufLen, SRetrieveDateTimeWhiteListRsp *pRsp) {
  TD_SEAM_RET(tDeserializeSRetrieveDateTimeWhiteListRsp, int32_t (*)(void*, int32_t, SRetrieveDateTimeWhiteListRsp*), (buf, bufLen, pRsp));
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->ver));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfUser));

  pRsp->pUsers = taosMemoryMalloc(pRsp->numOfUser * sizeof(SUserDateTimeWhiteList));
  if (pRsp->pUsers == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_MEMORY);
  }

  for (int32_t i = 0; i < pRsp->numOfUser; ++i) {
    SUserDateTimeWhiteList *pUser = pRsp->pUsers + i;
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pUser->user));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pUser->ver));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pUser->numWhiteLists));

    pUser->pWhiteLists = taosMemoryMalloc(pUser->numWhiteLists * sizeof(SDateTimeWhiteListItem));
    if (pUser->pWhiteLists == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_MEMORY);
    }
    for (int32_t j = 0; j < pUser->numWhiteLists; ++j) {
      SDateTimeWhiteListItem *range = &pUser->pWhiteLists[j];
      TAOS_CHECK_EXIT(tDecodeBool(&decoder, &range->absolute));
      TAOS_CHECK_EXIT(tDecodeBool(&decoder, &range->neg));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &range->start));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &range->duration));
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSRetrieveDateTimeWhiteListRsp(SRetrieveDateTimeWhiteListRsp *pRsp) {
  if (pRsp == NULL) {
    return;
  }
  if (pRsp->pUsers == NULL) {
    return;
  }
  for (int32_t i = 0; i < pRsp->numOfUser; ++i) {
    tFreeSUserDateTimeWhiteList(pRsp->pUsers + i);
  }
  taosMemoryFree(pRsp->pUsers);
}

int32_t tSerializeSMCfgClusterReq(void *buf, int32_t bufLen, SMCfgClusterReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->config));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->value));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCfgClusterReq(void *buf, int32_t bufLen, SMCfgClusterReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->config, sizeof(pReq->config)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->value, sizeof(pReq->value)));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMCfgClusterReq(SMCfgClusterReq *pReq) { FREESQL(); }

int32_t tSerializeSCreateDropMQSNodeReq(void *buf, int32_t bufLen, SMCreateQnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateDropMQSNodeReq(void *buf, int32_t bufLen, SMCreateQnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tEncodeSNodeEpSet(SEncoder *pEncoder, SNodeEpSet *pNode) {
  int32_t code = 0;
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pNode->nodeId));
  TAOS_CHECK_RETURN(tEncodeSEpSet(pEncoder, &pNode->epSet));

_exit:

  return code;
}

int32_t tDecodeSNodeEpSet(SDecoder *pDecoder, SNodeEpSet *pNode) {
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pNode->nodeId));
  TAOS_CHECK_RETURN(tDecodeSEpSet(pDecoder, &pNode->epSet));

  return 0;
}

int32_t tSerializeSDCreateSNodeReq(void *buf, int32_t bufLen, SDCreateSnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->snodeId));
  TAOS_CHECK_EXIT(tEncodeSNodeEpSet(&encoder, &pReq->leaders[0]));
  TAOS_CHECK_EXIT(tEncodeSNodeEpSet(&encoder, &pReq->leaders[1]));
  TAOS_CHECK_EXIT(tEncodeSNodeEpSet(&encoder, &pReq->replica));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDCreateSNodeReq(void *buf, int32_t bufLen, SDCreateSnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->snodeId));
  TAOS_CHECK_EXIT(tDecodeSNodeEpSet(&decoder, &pReq->leaders[0]));
  TAOS_CHECK_EXIT(tDecodeSNodeEpSet(&decoder, &pReq->leaders[1]));
  TAOS_CHECK_EXIT(tDecodeSNodeEpSet(&decoder, &pReq->replica));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMCreateQnodeReq(SMCreateQnodeReq *pReq) { FREESQL(); }

void tFreeSDCreateSnodeReq(SDCreateSnodeReq *pReq) { FREESQL(); }

void tFreeSDDropQnodeReq(SDDropQnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSDropDnodeReq(void *buf, int32_t bufLen, SDropDnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->fqdn));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->port));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->unsafe));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropDnodeReq(void *buf, int32_t bufLen, SDropDnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->fqdn));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->port));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->unsafe));
  } else {
    pReq->unsafe = false;
  }

  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropDnodeReq(SDropDnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSRestoreDnodeReq(void *buf, int32_t bufLen, SRestoreDnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->restoreType));
  ENCODESQL();
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  // parallel is a trailing optional field, appended after vgId
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->parallel));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSRestoreDnodeReq(void *buf, int32_t bufLen, SRestoreDnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->restoreType));
  DECODESQL();
  pReq->vgId = 0;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  }
  // parallel is a trailing optional field; older versions do not carry it, default 0 keeps backward compatibility
  pReq->parallel = 0;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->parallel));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSRestoreDnodeReq(SRestoreDnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSMCfgDnodeReq(void *buf, int32_t bufLen, SMCfgDnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->config));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->value));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCfgDnodeReq(void *buf, int32_t bufLen, SMCfgDnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->config, sizeof(pReq->config)));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->value, sizeof(pReq->value)));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMCfgDnodeReq(SMCfgDnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSMAlterEncryptKeyReq(void *buf, int32_t bufLen, SMAlterEncryptKeyReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->keyType));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->newKey));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMAlterEncryptKeyReq(void *buf, int32_t bufLen, SMAlterEncryptKeyReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->keyType));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->newKey, sizeof(pReq->newKey)));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMAlterEncryptKeyReq(SMAlterEncryptKeyReq *pReq) { FREESQL(); }

int32_t tSerializeSMAlterKeyExpirationReq(void *buf, int32_t bufLen, SMAlterKeyExpirationReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->days));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->strategy));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMAlterKeyExpirationReq(void *buf, int32_t bufLen, SMAlterKeyExpirationReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->days));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->strategy, sizeof(pReq->strategy)));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMAlterKeyExpirationReq(SMAlterKeyExpirationReq *pReq) { FREESQL(); }

int32_t tSerializeSDCfgDnodeReq(void *buf, int32_t bufLen, SDCfgDnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->version));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->config));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->value));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->alterType));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDCfgDnodeReq(void *buf, int32_t bufLen, SDCfgDnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->version));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->config));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->value));
  // Optional tail field: a pre-upgrade mnode does not send it. Default to the permissive
  // CFG_ALTER_ALL_DNODES so a rolling upgrade cannot start refusing legitimate global alters.
  pReq->alterType = CFG_ALTER_ALL_DNODES;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->alterType));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMCreateAnodeReq(void *buf, int32_t bufLen, SMCreateAnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->urlLen));
  if (pReq->urlLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->url, pReq->urlLen));
  }
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCreateAnodeReq(void *buf, int32_t bufLen, SMCreateAnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->urlLen));
  if (pReq->urlLen > 0) {
    uint64_t binLen = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->url, &binLen));
    if (binLen != (uint64_t)pReq->urlLen) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  } else if (pReq->urlLen < 0) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    tFreeSMCreateAnodeReq(pReq);
  }
  return code;
}

void tFreeSMCreateAnodeReq(SMCreateAnodeReq *pReq) {
  taosMemoryFreeClear(pReq->url);
  FREESQL();
}

int32_t tSerializeSMDropAnodeReq(void *buf, int32_t bufLen, SMDropAnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->anodeId));
  ENCODESQL();
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropAnodeReq(void *buf, int32_t bufLen, SMDropAnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->anodeId));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMDropAnodeReq(SMDropAnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSMUpdateAnodeReq(void *buf, int32_t bufLen, SMUpdateAnodeReq *pReq) {
  return tSerializeSMDropAnodeReq(buf, bufLen, pReq);
}

int32_t tDeserializeSMUpdateAnodeReq(void *buf, int32_t bufLen, SMUpdateAnodeReq *pReq) {
  return tDeserializeSMDropAnodeReq(buf, bufLen, pReq);
}

void tFreeSMUpdateAnodeReq(SMUpdateAnodeReq *pReq) { tFreeSMDropAnodeReq(pReq); }

int32_t tSerializeSMCreateBnodeReq(void *buf, int32_t bufLen, SMCreateBnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->bnodeProto));

  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMCreateBnodeReq(void *buf, int32_t bufLen, SMCreateBnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->bnodeProto));

  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMCreateBnodeReq(SMCreateBnodeReq *pReq) {
  // May free options
  FREESQL();
}

int32_t tSerializeSMDropBnodeReq(void *buf, int32_t bufLen, SMDropBnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropBnodeReq(void *buf, int32_t bufLen, SMDropBnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMDropBnodeReq(SMDropBnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSCreateDnodeReq(void *buf, int32_t bufLen, SCreateDnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->fqdn));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->port));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateDnodeReq(void *buf, int32_t bufLen, SCreateDnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->fqdn));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->port));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateDnodeReq(SCreateDnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSCreateFuncReq(void *buf, int32_t bufLen, SCreateFuncReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->funcType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->scriptType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->outputType));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->outputLen));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->bufSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->codeLen));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->signature));

  if (pReq->pCode != NULL) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->pCode, pReq->codeLen));
  }

  int32_t commentSize = 0;
  if (pReq->pComment != NULL) {
    commentSize = strlen(pReq->pComment) + 1;
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, commentSize));
  if (pReq->pComment != NULL) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->pComment));
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->orReplace));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateFuncReq(void *buf, int32_t bufLen, SCreateFuncReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->funcType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->scriptType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->outputType));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->outputLen));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->bufSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->codeLen));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->signature));

  if (pReq->codeLen > 0) {
    pReq->pCode = taosMemoryCalloc(1, pReq->codeLen);
    if (pReq->pCode == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->pCode, pReq->codeLen));
  }

  int32_t commentSize = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &commentSize));
  if (commentSize > 0) {
    pReq->pComment = taosMemoryCalloc(1, commentSize);
    if (pReq->pComment == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->pComment, commentSize));
    // tDecodeCStrToN() accepts a wire string that exactly fills the destination without
    // requiring a terminating NUL, but mndCreateFunc() later calls strlen() on this
    // exact-size allocation. Reject any frame whose comment is not terminated inside it.
    if (memchr(pReq->pComment, '\0', (size_t)commentSize) == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->orReplace));
  } else {
    pReq->orReplace = false;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateFuncReq(SCreateFuncReq *pReq) {
  taosMemoryFree(pReq->pCode);
  taosMemoryFree(pReq->pComment);
}

int32_t tSerializeSDropFuncReq(void *buf, int32_t bufLen, SDropFuncReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropFuncReq(void *buf, int32_t bufLen, SDropFuncReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->name, sizeof(pReq->name)));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSRetrieveFuncReq(void *buf, int32_t bufLen, SRetrieveFuncReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfFuncs));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreCodeComment));

  if (pReq->numOfFuncs != (int32_t)taosArrayGetSize(pReq->pFuncNames)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }
  for (int32_t i = 0; i < pReq->numOfFuncs; ++i) {
    char *fname = taosArrayGet(pReq->pFuncNames, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, fname));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSRetrieveFuncReq(void *buf, int32_t bufLen, SRetrieveFuncReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfFuncs));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, (int8_t *)&pReq->ignoreCodeComment));

  pReq->pFuncNames = taosArrayInit(pReq->numOfFuncs, TSDB_FUNC_NAME_LEN);
  if (pReq->pFuncNames == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < pReq->numOfFuncs; ++i) {
    char fname[TSDB_FUNC_NAME_LEN] = {0};
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, fname, sizeof(fname)));
    if (taosArrayPush(pReq->pFuncNames, fname) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSRetrieveFuncReq(SRetrieveFuncReq *pReq) { taosArrayDestroy(pReq->pFuncNames); }

int32_t tSerializeSRetrieveFuncRsp(void *buf, int32_t bufLen, SRetrieveFuncRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfFuncs));

  if (pRsp->numOfFuncs != (int32_t)taosArrayGetSize(pRsp->pFuncInfos)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }
  for (int32_t i = 0; i < pRsp->numOfFuncs; ++i) {
    SFuncInfo *pInfo = taosArrayGet(pRsp->pFuncInfos, i);

    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pInfo->name));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pInfo->funcType));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pInfo->scriptType));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pInfo->outputType));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->outputLen));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->bufSize));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pInfo->signature));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->codeSize));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->commentSize));
    if (pInfo->codeSize) {
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pInfo->pCode, pInfo->codeSize));
    }
    if (pInfo->commentSize) {
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pInfo->pComment));
    }
  }

  if (pRsp->numOfFuncs != (int32_t)taosArrayGetSize(pRsp->pFuncExtraInfos)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }
  for (int32_t i = 0; i < pRsp->numOfFuncs; ++i) {
    SFuncExtraInfo *extraInfo = taosArrayGet(pRsp->pFuncExtraInfos, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, extraInfo->funcVersion));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, extraInfo->funcCreatedTime));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSRetrieveFuncRsp(void *buf, int32_t bufLen, SRetrieveFuncRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfFuncs));
  if (pRsp->numOfFuncs <= 0 || pRsp->numOfFuncs > TSDB_FUNC_MAX_RETRIEVE) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  pRsp->pFuncInfos = taosArrayInit(pRsp->numOfFuncs, sizeof(SFuncInfo));
  if (pRsp->pFuncInfos == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < pRsp->numOfFuncs; ++i) {
    SFuncInfo fInfo = {0};
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, fInfo.name));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &fInfo.funcType));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &fInfo.scriptType));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &fInfo.outputType));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &fInfo.outputLen));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &fInfo.bufSize));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &fInfo.signature));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &fInfo.codeSize));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &fInfo.commentSize));
    if (fInfo.codeSize) {
      fInfo.pCode = taosMemoryCalloc(1, fInfo.codeSize);
      if (fInfo.pCode == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      code = tDecodeCStrToN(&decoder, fInfo.pCode, fInfo.codeSize);
      if (code != 0) {
        tFreeSFuncInfo(&fInfo);
        goto _exit;
      }
    }
    if (fInfo.commentSize) {
      fInfo.pComment = taosMemoryCalloc(1, fInfo.commentSize);
      if (fInfo.pComment == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      code = tDecodeCStrToN(&decoder, fInfo.pComment, fInfo.commentSize);
      if (code != 0) {
        tFreeSFuncInfo(&fInfo);
        goto _exit;
      }
    }

    if (taosArrayPush(pRsp->pFuncInfos, &fInfo) == NULL) {
      tFreeSFuncInfo(&fInfo);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  pRsp->pFuncExtraInfos = taosArrayInit(pRsp->numOfFuncs, sizeof(SFuncExtraInfo));
  if (pRsp->pFuncExtraInfos == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  if (tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < pRsp->numOfFuncs; ++i) {
      SFuncExtraInfo extraInfo = {0};
      if (taosArrayPush(pRsp->pFuncExtraInfos, &extraInfo) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  } else {
    for (int32_t i = 0; i < pRsp->numOfFuncs; ++i) {
      SFuncExtraInfo extraInfo = {0};
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &extraInfo.funcVersion));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &extraInfo.funcCreatedTime));
      if (taosArrayPush(pRsp->pFuncExtraInfos, &extraInfo) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    tFreeSRetrieveFuncRsp(pRsp);
    pRsp->pFuncInfos = NULL;
    pRsp->pFuncExtraInfos = NULL;
  }
  return code;
}

void tFreeSFuncInfo(SFuncInfo *pInfo) {
  if (NULL == pInfo) {
    return;
  }

  taosMemoryFree(pInfo->pCode);
  taosMemoryFree(pInfo->pComment);
}

void tFreeSRetrieveFuncRsp(SRetrieveFuncRsp *pRsp) {
  int32_t size = taosArrayGetSize(pRsp->pFuncInfos);
  for (int32_t i = 0; i < size; ++i) {
    SFuncInfo *pInfo = taosArrayGet(pRsp->pFuncInfos, i);
    tFreeSFuncInfo(pInfo);
  }
  taosArrayDestroy(pRsp->pFuncInfos);
  taosArrayDestroy(pRsp->pFuncExtraInfos);
}

int32_t tSerializeSTableCfgReq(void *buf, int32_t bufLen, STableCfgReq *pReq) {
  int32_t code = 0;
  int32_t lino;
  int32_t headLen = sizeof(SMsgHead);
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tbName));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSTableCfgReq(void *buf, int32_t bufLen, STableCfgReq *pReq) {
  int32_t headLen = sizeof(SMsgHead);
  if (buf == NULL || bufLen < headLen) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t   code = 0;
  int32_t   lino;
  SMsgHead *pHead = buf;
  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->tbName));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSTableCfgRsp(void *buf, int32_t bufLen, STableCfgRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->tbName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->stbName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfTags));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfColumns));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->tableType));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->delay1));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->delay2));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->watermark1));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->watermark2));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->ttl));

  int32_t numOfFuncs = taosArrayGetSize(pRsp->pFuncs);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfFuncs));
  for (int32_t i = 0; i < numOfFuncs; ++i) {
    const char *pFunc = taosArrayGet(pRsp->pFuncs, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pFunc));
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->commentLen));
  if (pRsp->commentLen > 0) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->pComment));
  }

  for (int32_t i = 0; i < pRsp->numOfColumns + pRsp->numOfTags; ++i) {
    SSchema *pSchema = &pRsp->pSchemas[i];
    TAOS_CHECK_EXIT(tEncodeSSchema(&encoder, pSchema));
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->tagsLen));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pRsp->pTags, pRsp->tagsLen));

  if (withExtSchema(pRsp->tableType)) {
    for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
      SSchemaExt *pSchemaExt = &pRsp->pSchemaExt[i];
      TAOS_CHECK_EXIT(tEncodeSSchemaExt(&encoder, pSchemaExt));
    }
  }

  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pRsp->flag));
  if (hasColRef(pRsp->tableType)) {
    for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
      SColRef *pColRef = &pRsp->pColRefs[i];
      TAOS_CHECK_EXIT(tEncodeSColRef(&encoder, pColRef));
    }

    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfTagRefs));
    for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
      SColRef *pTagRef = &pRsp->pTagRefs[i];
      TAOS_CHECK_EXIT(tEncodeSColRef(&encoder, pTagRef));
    }
  }

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->keep));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pRsp->ownerId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->secureDelete));

  // series entries (for virtual tables)
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfSeries));
  for (int32_t i = 0; i < pRsp->numOfSeries; ++i) {
    SSeriesEntry *p = &pRsp->pSeries[i];
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->alias));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->sourceName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->dbName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->measurementName));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->tagCondLen));
    if (p->tagCondLen > 0) {
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, p->tagCondJson));
    }
  }

  // VST inheritance
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->numParents));
  for (int8_t i = 0; i < pRsp->numParents; ++i) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->parentStbNames[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pRsp->ownColStart));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pRsp->ownTagStart));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfColumns));
  if (hasColRef(pRsp->tableType) && pRsp->numOfColumns > 0) {
    for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
      TAOS_CHECK_EXIT(tEncodeSColRefExt(&encoder, &pRsp->pColRefs[i]));
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfTagRefs));
  if (hasColRef(pRsp->tableType) && pRsp->numOfTagRefs > 0) {
    for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
      TAOS_CHECK_EXIT(tEncodeSColRefExt(&encoder, &pRsp->pTagRefs[i]));
    }
  }
  if (hasColRef(pRsp->tableType)) {
    TAOS_CHECK_EXIT(tEncodeSColRefFilterConds(&encoder, pRsp->pColRefs, pRsp->numOfColumns));
  }

  if (hasColRef(pRsp->tableType)) {
    TAOS_CHECK_EXIT(tEncodeVtableReferenceExt(&encoder, &pRsp->referenceExt));
  }
  // RECORD_RECV_TIME, appended last for compatibility; virtual tables (normal, child and
  // super) do not support the feature, so they do not carry it
  if (!hasColRef(pRsp->tableType) && !pRsp->virtualStb) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->recordRecvTime));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSTableCfgRsp(void *buf, int32_t bufLen, STableCfgRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  memset(&pRsp->referenceExt, 0, sizeof(pRsp->referenceExt));
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->tbName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->stbName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfTags));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfColumns));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->tableType));
  if (pRsp->numOfColumns <= 0 || pRsp->numOfColumns > TSDB_MAX_COLUMNS || pRsp->numOfTags < 0 ||
      pRsp->numOfTags > TSDB_MAX_TAGS) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->delay1));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->delay2));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->watermark1));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->watermark2));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->ttl));

  int32_t numOfFuncs = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfFuncs));
  if (numOfFuncs < 0 || numOfFuncs > TSDB_MAX_COLUMNS) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (numOfFuncs > 0) {
    pRsp->pFuncs = taosArrayInit(numOfFuncs, TSDB_FUNC_NAME_LEN);
    if (NULL == pRsp->pFuncs) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  for (int32_t i = 0; i < numOfFuncs; ++i) {
    char pFunc[TSDB_FUNC_NAME_LEN];
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pFunc));
    if (taosArrayPush(pRsp->pFuncs, pFunc) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->commentLen));
  if (pRsp->commentLen < -1 || pRsp->commentLen > TSDB_MAX_MSG_SIZE) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (pRsp->commentLen > 0) {
    uint64_t commentSize = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pRsp->pComment, &commentSize));
    if (pRsp->pComment == NULL || commentSize != (uint64_t)pRsp->commentLen + 1 ||
        memchr(pRsp->pComment, '\0', pRsp->commentLen) != NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  } else {
    pRsp->pComment = NULL;
  }

  int32_t totalCols = pRsp->numOfTags + pRsp->numOfColumns;
  pRsp->pSchemas = taosMemoryMalloc(sizeof(SSchema) * totalCols);
  if (pRsp->pSchemas == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < totalCols; ++i) {
    SSchema *pSchema = &pRsp->pSchemas[i];
    TAOS_CHECK_EXIT(tDecodeSSchema(&decoder, pSchema));
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->tagsLen));
  TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&pRsp->pTags, NULL));

  if (!tDecodeIsEnd(&decoder)) {
    if (withExtSchema(pRsp->tableType) && pRsp->numOfColumns > 0) {
      pRsp->pSchemaExt = taosMemoryMalloc(sizeof(SSchemaExt) * pRsp->numOfColumns);
      if (pRsp->pSchemaExt == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }

      for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
        SSchemaExt *pSchemaExt = &pRsp->pSchemaExt[i];
        TAOS_CHECK_EXIT(tDecodeSSchemaExt(&decoder, pSchemaExt));
      }
    } else {
      pRsp->pSchemaExt = NULL;
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU8(&decoder, &pRsp->flag));
    pRsp->numOfTagRefs = 0;
    pRsp->pTagRefs = NULL;
    if (hasColRef(pRsp->tableType) && pRsp->numOfColumns > 0) {
      pRsp->pColRefs = taosMemoryCalloc(pRsp->numOfColumns, sizeof(SColRef));
      if (pRsp->pColRefs == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }

      for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
        SColRef *pColRef = &pRsp->pColRefs[i];
        TAOS_CHECK_EXIT(tDecodeSColRef(&decoder, pColRef));
      }

      if (!tDecodeIsEnd(&decoder)) {
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfTagRefs));
        if (pRsp->numOfTagRefs < 0 || pRsp->numOfTagRefs > INT16_MAX) {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        if (pRsp->numOfTagRefs > 0) {
          pRsp->pTagRefs = taosMemoryCalloc(pRsp->numOfTagRefs, sizeof(SColRef));
          if (pRsp->pTagRefs == NULL) {
            TAOS_CHECK_EXIT(terrno);
          }

          for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
            SColRef *pTagRef = &pRsp->pTagRefs[i];
            TAOS_CHECK_EXIT(tDecodeSColRef(&decoder, pTagRef));
          }
        }
      }
    } else {
      pRsp->pColRefs = NULL;
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->keep));
  } else {
    pRsp->keep = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pRsp->ownerId));
  } else {
    pRsp->ownerId = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->secureDelete));
  } else {
    pRsp->secureDelete = 0;
  }

  pRsp->numOfSeries = 0;
  pRsp->pSeries = NULL;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfSeries));
    if (pRsp->numOfSeries > 0) {
      pRsp->pSeries = taosMemoryCalloc(pRsp->numOfSeries, sizeof(SSeriesEntry));
      if (!pRsp->pSeries) { TAOS_CHECK_EXIT(terrno); }
      for (int32_t i = 0; i < pRsp->numOfSeries; ++i) {
        SSeriesEntry *p = &pRsp->pSeries[i];
        TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, p->alias));
        TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, p->sourceName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, p->dbName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, p->measurementName));
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &p->tagCondLen));
        if (p->tagCondLen > 0) {
          TAOS_CHECK_EXIT(tDecodeCStrAlloc(&decoder, &p->tagCondJson));
        }
      }
    }
  }

  // VST inheritance
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->numParents));
    if (pRsp->numParents < 0 || pRsp->numParents > TSDB_MAX_VST_PARENTS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int8_t i = 0; i < pRsp->numParents; ++i) {
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->parentStbNames[i]));
    }
  } else {
    pRsp->numParents = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pRsp->ownColStart));
    TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pRsp->ownTagStart));
  } else {
    pRsp->ownColStart = 0;
    pRsp->ownTagStart = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    int32_t nColExts = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nColExts));
    if (nColExts != pRsp->numOfColumns) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (hasColRef(pRsp->tableType) && pRsp->numOfColumns > 0) {
      for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
        TAOS_CHECK_EXIT(tDecodeSColRefExt(&decoder, &pRsp->pColRefs[i]));
      }
    }

    int32_t nTagExts = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nTagExts));
    if (nTagExts != pRsp->numOfTagRefs) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (hasColRef(pRsp->tableType) && pRsp->numOfTagRefs > 0) {
      for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
        TAOS_CHECK_EXIT(tDecodeSColRefExt(&decoder, &pRsp->pTagRefs[i]));
      }
    }
  }
  if (hasColRef(pRsp->tableType) && !tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeSColRefFilterConds(&decoder, pRsp->pColRefs, pRsp->numOfColumns));
  }

  if (hasColRef(pRsp->tableType) && !tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeVtableReferenceExt(&decoder, &pRsp->referenceExt));
  }
  if (!tDecodeIsEnd(&decoder) && !hasColRef(pRsp->tableType) && !pRsp->virtualStb) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->recordRecvTime));
  } else {
    pRsp->recordRecvTime = RECV_TIME_OFF;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSTableCfgRsp(STableCfgRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  taosMemoryFreeClear(pRsp->pComment);
  taosMemoryFreeClear(pRsp->pSchemas);
  taosMemoryFreeClear(pRsp->pSchemaExt);
  tFreeSColRefArray(pRsp->pColRefs, pRsp->numOfColumns);
  taosMemoryFreeClear(pRsp->pColRefs);
  tFreeSColRefArray(pRsp->pTagRefs, pRsp->numOfTagRefs);
  taosMemoryFreeClear(pRsp->pTagRefs);
  taosMemoryFreeClear(pRsp->pTags);
  if (pRsp->pSeries) {
    for (int32_t i = 0; i < pRsp->numOfSeries; i++) {
      taosMemoryFreeClear(pRsp->pSeries[i].tagCondJson);
    }
    taosMemoryFreeClear(pRsp->pSeries);
  }

  tFreeVtableReferenceExt(&pRsp->referenceExt);
  taosArrayDestroy(pRsp->pFuncs);
}

int32_t tSerializeSVstLeavesReq(void *buf, int32_t bufLen, SVstLeavesReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->suid));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVstLeavesReq(void *buf, int32_t bufLen, SVstLeavesReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->suid));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVstLeavesRsp(void *buf, int32_t bufLen, SVstLeavesRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numLeaves));
  for (int32_t i = 0; i < pRsp->numLeaves; ++i) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->pLeaves[i].dbFName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->pLeaves[i].stbName));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->pLeaves[i].suid));
  }
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVstLeavesRsp(void *buf, int32_t bufLen, SVstLeavesRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numLeaves));
  if (pRsp->numLeaves < 0 || pRsp->numLeaves > TSDB_MAX_VST_LEAVES) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (pRsp->numLeaves > 0) {
    pRsp->pLeaves = taosMemoryCalloc(pRsp->numLeaves, sizeof(SVstLeafInfo));
    if (NULL == pRsp->pLeaves) {
      code = terrno;
      goto _exit;
    }
    for (int32_t i = 0; i < pRsp->numLeaves; ++i) {
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->pLeaves[i].dbFName));
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->pLeaves[i].stbName));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->pLeaves[i].suid));
    }
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  if (code) {
    taosMemoryFreeClear(pRsp->pLeaves);
  }
  return code;
}

void tFreeSVstLeavesRsp(SVstLeavesRsp *pRsp) {
  if (pRsp) {
    taosMemoryFreeClear(pRsp->pLeaves);
  }
}

int32_t tSerializeSCreateDbReq(void *buf, int32_t bufLen, SCreateDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfVgroups));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfStables));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->buffer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pageSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pages));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysPerFile));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->minRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->maxRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->walLevel));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->precision));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->compression));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->replications));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->strict));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->cacheLast));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->schemaless));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRetentionPeriod));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->walRetentionSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRollPeriod));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->walSegmentSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sstTrigger));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->hashPrefix));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->hashSuffix));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreExist));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfRetensions));
  for (int32_t i = 0; i < pReq->numOfRetensions; ++i) {
    SRetention *pRetension = taosArrayGet(pReq->pRetensions, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRetension->freq));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRetension->keep));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRetension->freqUnit));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRetension->keepUnit));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->tsdbPageSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->keepTimeOffset));

  ENCODESQL();

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->withArbitrator));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->encryptAlgorithm));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssChunkSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssKeepLocal));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ssCompact));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dnodeListStr));

  // auto-compact parameters
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->compactInterval));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->compactStartTime));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->compactEndTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->compactTimeOffset));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->encryptAlgrName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isAudit));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->secureDelete));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastShardBits));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->allowDrop));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->securityLevel));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateDbReq(void *buf, int32_t bufLen, SCreateDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfVgroups));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfStables));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->buffer));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pageSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pages));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysPerFile));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->minRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->maxRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->walLevel));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->precision));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->compression));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->replications));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->strict));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->cacheLast));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->schemaless));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRetentionPeriod));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->walRetentionSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRollPeriod));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->walSegmentSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sstTrigger));
  TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->hashPrefix));
  TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->hashSuffix));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreExist));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfRetensions));
  pReq->pRetensions = taosArrayInit(pReq->numOfRetensions, sizeof(SRetention));
  if (pReq->pRetensions == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < pReq->numOfRetensions; ++i) {
    SRetention rentension = {0};
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &rentension.freq));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &rentension.keep));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &rentension.freqUnit));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &rentension.keepUnit));
    if (taosArrayPush(pReq->pRetensions, &rentension) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->tsdbPageSize));

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->keepTimeOffset));
  } else {
    pReq->keepTimeOffset = TSDB_DEFAULT_KEEP_TIME_OFFSET;
  }

  DECODESQL();

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->withArbitrator));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->encryptAlgorithm));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssChunkSize));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssKeepLocal));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ssCompact));
  } else {
    pReq->withArbitrator = TSDB_DEFAULT_DB_WITH_ARBITRATOR;
    pReq->encryptAlgorithm = TSDB_DEFAULT_ENCRYPT_ALGO;
    pReq->ssChunkSize = TSDB_DEFAULT_SS_CHUNK_SIZE;
    pReq->ssKeepLocal = TSDB_DEFAULT_SS_KEEP_LOCAL;
    pReq->ssCompact = TSDB_DEFAULT_SS_COMPACT;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dnodeListStr));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->compactInterval));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->compactStartTime));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->compactEndTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->compactTimeOffset));
  } else {
    pReq->compactInterval = TSDB_DEFAULT_COMPACT_INTERVAL;
    pReq->compactStartTime = TSDB_DEFAULT_COMPACT_START_TIME;
    pReq->compactEndTime = TSDB_DEFAULT_COMPACT_END_TIME;
    pReq->compactTimeOffset = TSDB_DEFAULT_COMPACT_TIME_OFFSET;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->encryptAlgrName, sizeof(pReq->encryptAlgrName)));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isAudit));
  } else {
    pReq->encryptAlgrName[0] = '\0';
    pReq->isAudit = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->secureDelete));
  } else {
    pReq->secureDelete = TSDB_DEFAULT_DB_SECURE_DELETE;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastShardBits));
  } else {
    pReq->cacheLastShardBits = -1;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->allowDrop));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->securityLevel));
  } else {
    pReq->allowDrop = pReq->isAudit ? TSDB_MIN_DB_ALLOW_DROP : TSDB_DEFAULT_DB_ALLOW_DROP;
    pReq->securityLevel = TSDB_DEFAULT_SECURITY_LEVEL;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateDbReq(SCreateDbReq *pReq) {
  taosArrayDestroy(pReq->pRetensions);
  pReq->pRetensions = NULL;
  FREESQL();
}

int32_t tSerializeSAlterDbReq(void *buf, int32_t bufLen, SAlterDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->buffer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pageSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pages));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysPerFile));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->walLevel));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->strict));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->cacheLast));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->replications));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->sstTrigger));

  // 1st modification
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->minRows));
  // 2nd modification
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRetentionPeriod));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRetentionSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->keepTimeOffset));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssKeepLocal));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ssCompact));

  ENCODESQL();
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->withArbitrator));
  // auto compact config
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->compactInterval));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->compactStartTime));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->compactEndTime));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->compactTimeOffset));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->encryptAlgrName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isAudit));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->allowDrop));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->secureDelete));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastShardBits));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->securityLevel));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->parallel));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->maxRows));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterDbReq(void *buf, int32_t bufLen, SAlterDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->buffer));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pageSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pages));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysPerFile));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->walLevel));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->strict));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->cacheLast));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->replications));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->sstTrigger));

  // 1st modification
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->minRows));
  } else {
    pReq->minRows = -1;
  }

  // 2nd modification
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRetentionPeriod));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRetentionSize));
  } else {
    pReq->walRetentionPeriod = -1;
    pReq->walRetentionSize = -1;
  }
  pReq->keepTimeOffset = TSDB_DEFAULT_KEEP_TIME_OFFSET;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->keepTimeOffset));
  }

  pReq->ssKeepLocal = TSDB_DEFAULT_SS_KEEP_LOCAL;
  pReq->ssCompact = TSDB_DEFAULT_SS_COMPACT;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssKeepLocal));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ssCompact));
  }

  DECODESQL();
  pReq->withArbitrator = TSDB_DEFAULT_DB_WITH_ARBITRATOR;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->withArbitrator));
  }

  // auto compact config
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->compactInterval));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->compactStartTime));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->compactEndTime));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->compactTimeOffset));
  } else {
    pReq->compactInterval = TSDB_DEFAULT_COMPACT_INTERVAL;
    pReq->compactStartTime = TSDB_DEFAULT_COMPACT_START_TIME;
    pReq->compactEndTime = TSDB_DEFAULT_COMPACT_END_TIME;
    pReq->compactTimeOffset = TSDB_DEFAULT_COMPACT_TIME_OFFSET;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->encryptAlgrName, sizeof(pReq->encryptAlgrName)));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isAudit));
  } else {
    pReq->encryptAlgrName[0] = '\0';
    pReq->isAudit = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->allowDrop));
  } else {
    pReq->allowDrop = -1;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->secureDelete));
  } else {
    pReq->secureDelete = -1;
  } 

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastShardBits));
  } else {
    pReq->cacheLastShardBits = -1;
  }
  if(!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->securityLevel));
  } else {
    pReq->securityLevel = -1;
  }

  pReq->parallel = 0;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->parallel));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->maxRows));
  } else {
    pReq->maxRows = -1;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSAlterDbReq(SAlterDbReq *pReq) { FREESQL(); }

int32_t tSerializeSDropDbReq(void *buf, int32_t bufLen, SDropDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreNotExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropDbReq(void *buf, int32_t bufLen, SDropDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreNotExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropDbReq(SDropDbReq *pReq) { FREESQL(); }

int32_t tSerializeSDropDbRsp(void *buf, int32_t bufLen, SDropDbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->db));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->uid));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropDbRsp(void *buf, int32_t bufLen, SDropDbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->db));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->uid));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSUseDbReq(void *buf, int32_t bufLen, SUseDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->dbId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgVersion));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfTable));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->stateTs));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSUseDbReq(void *buf, int32_t bufLen, SUseDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->dbId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgVersion));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfTable));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->stateTs));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVSubTablesReq(void *buf, int32_t bufLen, SVSubTablesReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->suid));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVSubTablesReq(void *buf, int32_t bufLen, SVSubTablesReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->suid));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

SVctRefContent *tVctRefContentAlloc(int32_t numOfColRefs, int32_t numOfTagRefs, uint64_t arenaBytes) {
  if (numOfColRefs < 0 || numOfTagRefs < 0 || arenaBytes > UINT32_MAX) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  int64_t bufLen = (int64_t)sizeof(SVctRefContent) +
                   (int64_t)(numOfColRefs + numOfTagRefs) * (int64_t)sizeof(SRefColEntry) + (int64_t)arenaBytes;
  if (bufLen > INT32_MAX) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  SVctRefContent *pContent = taosMemoryCalloc(1, (size_t)bufLen);
  if (NULL == pContent) {
    return NULL;
  }

  pContent->numOfColRefs = numOfColRefs;
  pContent->numOfTagRefs = numOfTagRefs;
  pContent->bufLen = (int32_t)bufLen;
  return pContent;
}

uint32_t tVctRefContentPutStr(SVctRefContent *pContent, uint32_t *pArenaPos, const char *str) {
  if (NULL == str || '\0' == str[0]) {
    return 0;
  }

  size_t   len = strlen(str) + 1;
  uint32_t arenaStart = (uint32_t)sizeof(SVctRefContent) +
                        (uint32_t)(pContent->numOfColRefs + pContent->numOfTagRefs) * (uint32_t)sizeof(SRefColEntry);
  uint32_t dst = arenaStart + *pArenaPos;
  if ((size_t)dst + len > (size_t)pContent->bufLen) {
    return 0;  // defensive only: the arena is pre-sized by construction
  }

  memcpy((char *)pContent + dst, str, len);
  *pArenaPos += (uint32_t)len;
  return dst;
}

static SVctRefContent *vctRefKeyContent(const void *key) {
  SVctRefContent *content = NULL;
  memcpy(&content, key, sizeof(content));
  return content;
}

static uint32_t vctRefHash(const char *key, uint32_t len) {
  (void)len;
  const SVctRefContent *content = vctRefKeyContent(key);
  return MurmurHash3_32((const char *)content, (uint32_t)content->bufLen);
}

static int32_t vctRefEqual(const void *a, const void *b, size_t len) {
  (void)len;
  const SVctRefContent *left = vctRefKeyContent(a);
  const SVctRefContent *right = vctRefKeyContent(b);
  if (left->bufLen != right->bufLen) return 1;
  return memcmp(left, right, (size_t)left->bufLen);
}

SHashObj *tVctRefIndexCreate(void) {
  SHashObj *index = taosHashInit(64, vctRefHash, false, HASH_NO_LOCK);
  if (index != NULL) taosHashSetEqualFp(index, vctRefEqual);
  return index;
}

int32_t tVctRefContentDedup(SHashObj *index, SVCTableRefCols *table) {
  if (index == NULL || table == NULL || table->pContent == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SVctRefContent *content = table->pContent;
  void *found = taosHashGet(index, &content, sizeof(content));
  if (found == NULL) {
    return taosHashPut(index, &content, sizeof(content), NULL, 0);
  }

  SVctRefContent *kept = vctRefKeyContent(taosHashGetKey(found, NULL));
  if (kept != content) {
    taosMemoryFree(content);
    table->pContent = kept;
  }
  return TSDB_CODE_SUCCESS;
}

void vctRefColToInfo(const SVCTableRefCols *pTb, const SRefColEntry *pEntry, SRefColInfo *pInfo) {
  memset(pInfo, 0, sizeof(*pInfo));
  pInfo->colId = pEntry->colId;
  tstrncpy(pInfo->refDbName, vctRefStr(pTb, pEntry->dbOff), TSDB_DB_NAME_LEN);
  tstrncpy(pInfo->refTableName, vctRefStr(pTb, pEntry->tbOff), TSDB_TABLE_NAME_LEN);
  tstrncpy(pInfo->refColName, vctRefStr(pTb, pEntry->colOff), TSDB_COL_NAME_LEN);
  tstrncpy(pInfo->refSourceName, vctRefStr(pTb, pEntry->srcOff), TSDB_EXT_SOURCE_NAME_LEN);
  tstrncpy(pInfo->refSchemaName, vctRefStr(pTb, pEntry->schemaOff), TSDB_EXT_SOURCE_SCHEMA_LEN);
  pInfo->bindingKind = pEntry->bindingKind;
  tstrncpy(pInfo->referenceAlias, vctRefStr(pTb, pEntry->aliasOff), sizeof(pInfo->referenceAlias));
  tstrncpy(pInfo->timeColumn, vctRefStr(pTb, pEntry->timeOff), sizeof(pInfo->timeColumn));
  pInfo->hasFilterCond = (pEntry->flags & VCT_REF_FLAG_HAS_FILTER_COND) != 0;
}

static uint32_t vctRefColArenaBytes(const SRefColInfo *pRef) {
  uint32_t bytes = 0;
  if (pRef->refDbName[0] != '\0') {
    bytes += (uint32_t)strlen(pRef->refDbName) + 1;
  }
  if (pRef->refTableName[0] != '\0') {
    bytes += (uint32_t)strlen(pRef->refTableName) + 1;
  }
  if (pRef->refColName[0] != '\0') {
    bytes += (uint32_t)strlen(pRef->refColName) + 1;
  }
  if (pRef->refSourceName[0] != '\0') {
    bytes += (uint32_t)strlen(pRef->refSourceName) + 1;
  }
  if (pRef->refSchemaName[0] != '\0') {
    bytes += (uint32_t)strlen(pRef->refSchemaName) + 1;
  }
  if (pRef->referenceAlias[0]) bytes += (uint32_t)strlen(pRef->referenceAlias) + 1;
  if (pRef->timeColumn[0]) bytes += (uint32_t)strlen(pRef->timeColumn) + 1;
  return bytes;
}

static void vctFillRefEntry(SVctRefContent *pContent, uint32_t *pArenaPos, SRefColEntry *pEntry,
                            const SRefColInfo *pRef) {
  pEntry->colId = pRef->colId;
  pEntry->flags = pRef->hasFilterCond ? VCT_REF_FLAG_HAS_FILTER_COND : 0;
  pEntry->dbOff = tVctRefContentPutStr(pContent, pArenaPos, pRef->refDbName);
  pEntry->tbOff = tVctRefContentPutStr(pContent, pArenaPos, pRef->refTableName);
  pEntry->colOff = tVctRefContentPutStr(pContent, pArenaPos, pRef->refColName);
  pEntry->srcOff = tVctRefContentPutStr(pContent, pArenaPos, pRef->refSourceName);
  pEntry->schemaOff = tVctRefContentPutStr(pContent, pArenaPos, pRef->refSchemaName);
  pEntry->bindingKind = pRef->bindingKind;
  pEntry->aliasOff = tVctRefContentPutStr(pContent, pArenaPos, pRef->referenceAlias);
  pEntry->timeOff = tVctRefContentPutStr(pContent, pArenaPos, pRef->timeColumn);
}

SVCTableRefCols *tVctRefRecordNew(uint64_t uid, int32_t numOfSrcTbls, int32_t numOfColRefs,
                                        int32_t numOfTagRefs, SVctRefContent *pContent) {
  SVCTableRefCols *pTb = taosMemoryCalloc(1, sizeof(SVCTableRefCols));
  if (NULL == pTb) {
    return NULL;
  }

  pTb->pContent = pContent;
  pTb->uid = uid;
  pTb->numOfSrcTbls = numOfSrcTbls;
  pTb->numOfColRefs = numOfColRefs;
  pTb->numOfTagRefs = numOfTagRefs;
  return pTb;
}

SVCTableRefCols *tBuildSVCTableRefCols(uint64_t uid, int32_t numOfSrcTbls, const SRefColInfo *pColRefs,
                                       int32_t numOfColRefs, const SRefColInfo *pTagRefs, int32_t numOfTagRefs) {
  uint64_t arenaBytes = 0;
  for (int32_t i = 0; i < numOfColRefs; ++i) {
    arenaBytes += vctRefColArenaBytes(&pColRefs[i]);
  }
  for (int32_t i = 0; i < numOfTagRefs; ++i) {
    arenaBytes += vctRefColArenaBytes(&pTagRefs[i]);
  }

  SVctRefContent *pContent = tVctRefContentAlloc(numOfColRefs, numOfTagRefs, arenaBytes);
  if (NULL == pContent) {
    return NULL;
  }

  uint32_t arenaPos = 0;
  for (int32_t i = 0; i < numOfColRefs; ++i) {
    vctFillRefEntry(pContent, &arenaPos, vctContentColAt(pContent, i), &pColRefs[i]);
  }
  for (int32_t i = 0; i < numOfTagRefs; ++i) {
    vctFillRefEntry(pContent, &arenaPos, vctContentTagAt(pContent, i), &pTagRefs[i]);
  }

  SVCTableRefCols *pTb = tVctRefRecordNew(uid, numOfSrcTbls, numOfColRefs, numOfTagRefs, pContent);
  if (NULL == pTb) {
    taosMemoryFree(pContent);
    return NULL;
  }
  return pTb;
}

int32_t tSerializeSVSubTablesRspImpl(SEncoder *pEncoder, SVSubTablesRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->vgId));
  int32_t numOfTables = taosArrayGetSize(pRsp->pTables);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numOfTables));
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTb->uid));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTb->numOfSrcTbls));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTb->numOfColRefs));
    for (int32_t n = 0; n < pTb->numOfColRefs; ++n) {
      SRefColEntry *pEntry = vctColRefAt(pTb, n);
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pEntry->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->dbOff)));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->tbOff)));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->colOff)));
    }
  }

  // Tag ref section appended for backward compatibility
  // Format: numOfEntries, then per entry: uid + numOfTagRefs + tagRef data
  int32_t numTagRefEntries = 0;
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    if (pTb->numOfTagRefs > 0) numTagRefEntries++;
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numTagRefEntries));
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    if (pTb->numOfTagRefs > 0) {
      TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTb->uid));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTb->numOfTagRefs));
      for (int32_t n = 0; n < pTb->numOfTagRefs; ++n) {
        SRefColEntry *pEntry = vctTagRefAt(pTb, n);
        TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pEntry->colId));
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->dbOff)));
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->tbOff)));
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->colOff)));
      }
    }
  }

  // Ref source-name section appended for backward compatibility (external sources).
  // Format: numEntries, then per entry: uid + isTag + colId + refSourceName.
  int32_t numRefSrcEntries = 0;
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    for (int32_t n = 0; n < pTb->numOfColRefs + pTb->numOfTagRefs; ++n) {
      if (0 != vctColRefAt(pTb, n)->srcOff) numRefSrcEntries++;
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numRefSrcEntries));
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    for (int32_t n = 0; n < pTb->numOfColRefs; ++n) {
      SRefColEntry *pEntry = vctColRefAt(pTb, n);
      if (0 == pEntry->srcOff) continue;
      TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTb->uid));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, 0));
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pEntry->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->srcOff)));
    }
    for (int32_t n = 0; n < pTb->numOfTagRefs; ++n) {
      SRefColEntry *pEntry = vctTagRefAt(pTb, n);
      if (0 == pEntry->srcOff) continue;
      TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTb->uid));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, 1));
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pEntry->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->srcOff)));
    }
  }
  // Saved-filter presence follows the existing table/column order; no condition payload is needed here.
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    for (int32_t n = 0; n < pTb->numOfColRefs; ++n) {
      TAOS_CHECK_EXIT(tEncodeBool(pEncoder, (vctColRefAt(pTb, n)->flags & VCT_REF_FLAG_HAS_FILTER_COND) != 0));
    }
  }
  // Ref schema-name section appended for backward compatibility (SQL Server
  // five-part refs).  Format: numEntries, then per entry: uid + isTag + colId + refSchemaName.
  int32_t numRefSchemaEntries = 0;
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    for (int32_t n = 0; n < pTb->numOfColRefs + pTb->numOfTagRefs; ++n) {
      if (0 != vctColRefAt(pTb, n)->schemaOff) numRefSchemaEntries++;
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numRefSchemaEntries));
  for (int32_t i = 0; i < numOfTables; ++i) {
    SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
    for (int32_t n = 0; n < pTb->numOfColRefs; ++n) {
      SRefColEntry *pEntry = vctColRefAt(pTb, n);
      if (0 == pEntry->schemaOff) continue;
      TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTb->uid));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, 0));
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pEntry->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->schemaOff)));
    }
    for (int32_t n = 0; n < pTb->numOfTagRefs; ++n) {
      SRefColEntry *pEntry = vctTagRefAt(pTb, n);
      if (0 == pEntry->schemaOff) continue;
      TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTb->uid));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, 1));
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pEntry->colId));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->schemaOff)));
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numOfTables));
  for (int32_t i = 0; i < numOfTables; ++i) {
    const SVCTableRefCols* pTb = taosArrayGetP(pRsp->pTables, i);
    TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTb->uid));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTb->rversion));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTb->numOfColRefs));
    for (int32_t n = 0; n < pTb->numOfColRefs; ++n) {
      const SRefColEntry* pEntry = vctColRefAt(pTb, n);
      TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pEntry->colId));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pEntry->bindingKind));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->aliasOff)));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, vctRefStr(pTb, pEntry->timeOff)));
    }
  }
_exit:

  return code;
}

int32_t tSerializeSVSubTablesRsp(void *buf, int32_t bufLen, SVSubTablesRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tSerializeSVSubTablesRspImpl(&encoder, pRsp));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

typedef struct SVctTblSizing {
  uint64_t uid;
  uint64_t arenaBytes;
  int32_t  numOfColRefs;
  int32_t  numOfTagRefs;
} SVctTblSizing;

// Decode one length-prefixed wire string and require its payload to end with '\0'.
// tDecodeCStrAndLen() only validates the length prefix against the message bounds and subtracts
// one from it; a payload whose last byte is not the terminator would reach strlen() in
// tVctRefContentPutStr() and read past the message buffer (CWE-125). A zero wire length returns
// the shared empty string (len == 0, str[0] == '\0') and is accepted.
static int32_t vctDecodeRefString(SDecoder *pDecoder, char **pStr, uint32_t *pLen) {
  char    *str = NULL;
  uint32_t len = 0;

  TAOS_CHECK_RETURN(tDecodeCStrAndLen(pDecoder, &str, &len));
  if (str[len] != '\0') {
    TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  }
  if (pStr) *pStr = str;
  if (pLen) *pLen = len;
  return TSDB_CODE_SUCCESS;
}

// Consume one wire-format ref (colId + 3 strings), accounting the arena bytes.
static int32_t vctDecodeRefSizing(SDecoder *pDecoder, uint64_t *pArenaBytes) {
  int16_t  colId = 0;
  uint32_t len = 0;

  TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &colId));
  for (int32_t n = 0; n < 3; ++n) {
    TAOS_CHECK_RETURN(vctDecodeRefString(pDecoder, NULL, &len));
    *pArenaBytes += (uint64_t)len + 1;
  }
  return TSDB_CODE_SUCCESS;
}

// Decode one wire-format ref into a compact entry, appending its strings.
static int32_t vctDecodeRefEntry(SDecoder *pDecoder, SVctRefContent *pContent, uint32_t *pArenaPos,
                                 SRefColEntry *pEntry) {
  char *str = NULL;

  TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &pEntry->colId));
  TAOS_CHECK_RETURN(vctDecodeRefString(pDecoder, &str, NULL));
  pEntry->dbOff = tVctRefContentPutStr(pContent, pArenaPos, str);
  TAOS_CHECK_RETURN(vctDecodeRefString(pDecoder, &str, NULL));
  pEntry->tbOff = tVctRefContentPutStr(pContent, pArenaPos, str);
  TAOS_CHECK_RETURN(vctDecodeRefString(pDecoder, &str, NULL));
  pEntry->colOff = tVctRefContentPutStr(pContent, pArenaPos, str);
  return TSDB_CODE_SUCCESS;
}

static int32_t vctDecodeReferenceTail(SDecoder* pDecoder, SVSubTablesRsp* pRsp,
                                      SVctTblSizing* pSizing, uint32_t* pArenaPos,
                                      SHashObj* pUidIdx, int32_t numOfTables, bool sizeOnly) {
  int32_t numRecords = 0;
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &numRecords));
  if (numRecords != numOfTables) return TSDB_CODE_INVALID_MSG;
  for (int32_t i = 0; i < numRecords; ++i) {
    uint64_t uid = 0;
    int32_t version = 0;
    int32_t numCols = 0;
    TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &uid));
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &version));
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &numCols));
    int32_t* pIdx = taosHashGet(pUidIdx, &uid, sizeof(uid));
    if (pIdx == NULL || *pIdx != i || numCols != pSizing[i].numOfColRefs) return TSDB_CODE_INVALID_MSG;
    SVCTableRefCols* pTb = sizeOnly ? NULL : taosArrayGetP(pRsp->pTables, i);
    if (pTb != NULL) pTb->rversion = version;
    for (int32_t n = 0; n < numCols; ++n) {
      SVtableRuntimeBinding binding = {0};
      TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &binding.colId));
      TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &binding.bindingKind));
      TAOS_CHECK_RETURN(tDecodeCStrToFixed(pDecoder, binding.referenceAlias, sizeof(binding.referenceAlias)));
      TAOS_CHECK_RETURN(tDecodeCStrToFixed(pDecoder, binding.timeColumn, sizeof(binding.timeColumn)));
      if (binding.bindingKind < VTABLE_BINDING_LEGACY || binding.bindingKind > VTABLE_BINDING_SERIES) {
        return TSDB_CODE_INVALID_MSG;
      }
      if (sizeOnly) {
        if (binding.referenceAlias[0]) pSizing[i].arenaBytes += strlen(binding.referenceAlias) + 1;
        if (binding.timeColumn[0]) pSizing[i].arenaBytes += strlen(binding.timeColumn) + 1;
      } else {
        SRefColEntry* pEntry = vctColRefAt(pTb, n);
        if (pEntry->colId != binding.colId) return TSDB_CODE_INVALID_MSG;
        pEntry->bindingKind = binding.bindingKind;
        pEntry->aliasOff = tVctRefContentPutStr(pTb->pContent, &pArenaPos[i], binding.referenceAlias);
        pEntry->timeOff = tVctRefContentPutStr(pTb->pContent, &pArenaPos[i], binding.timeColumn);
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tDeserializeSVSubTablesRspImpl(SDecoder *pDecoder, SVSubTablesRsp *pRsp) {
  int32_t        code = 0;
  int32_t        lino;
  int32_t        numOfTables = 0;
  int32_t        savedPos = 0;
  SVctTblSizing *pSizing = NULL;
  uint32_t      *pArenaPos = NULL;
  SHashObj      *pUidIdx = NULL;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->vgId));
  savedPos = pDecoder->pos;

  // Pass 1: size every table block (entry count + string arena) without
  // allocating any per-ref memory, and index the table uids for the appended
  // tag-ref / ref-source-name sections.
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfTables));
  if (numOfTables > 0) {
    pSizing = taosMemoryCalloc(numOfTables, sizeof(SVctTblSizing));
    pArenaPos = taosMemoryCalloc(numOfTables, sizeof(uint32_t));
    pUidIdx = taosHashInit(numOfTables, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    if (NULL == pSizing || NULL == pArenaPos || NULL == pUidIdx) {
      code = terrno;
      goto _exit;
    }

    for (int32_t i = 0; i < numOfTables; ++i) {
      int32_t numOfSrcTbls = 0;
      TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pSizing[i].uid));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfSrcTbls));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pSizing[i].numOfColRefs));
      if (pSizing[i].numOfColRefs < 0) {
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      for (int32_t n = 0; n < pSizing[i].numOfColRefs; ++n) {
        TAOS_CHECK_EXIT(vctDecodeRefSizing(pDecoder, &pSizing[i].arenaBytes));
      }
      if (NULL == taosHashGet(pUidIdx, &pSizing[i].uid, sizeof(uint64_t))) {
        TAOS_CHECK_EXIT(taosHashPut(pUidIdx, &pSizing[i].uid, sizeof(uint64_t), &i, sizeof(i)));
      }
    }

    // Tag ref section: only present in newer versions
    if (!tDecodeIsEnd(pDecoder)) {
      int32_t numTagRefEntries = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numTagRefEntries));
      for (int32_t e = 0; e < numTagRefEntries; ++e) {
        uint64_t uid = 0;
        int32_t  numOfTagRefs = 0;
        int32_t *pIdx = NULL;
        uint64_t dummyArena = 0;
        TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &uid));
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfTagRefs));
        if (numOfTagRefs < 0) {
          code = TSDB_CODE_INVALID_MSG;
          goto _exit;
        }
        pIdx = (int32_t *)taosHashGet(pUidIdx, &uid, sizeof(uid));
        if (NULL != pIdx && numOfTagRefs > 0) {
          pSizing[*pIdx].numOfTagRefs = numOfTagRefs;
          for (int32_t n = 0; n < numOfTagRefs; ++n) {
            TAOS_CHECK_EXIT(vctDecodeRefSizing(pDecoder, &pSizing[*pIdx].arenaBytes));
          }
        } else {
          // Skip tag ref data if table not found or no tagRefs
          for (int32_t n = 0; n < numOfTagRefs; ++n) {
            TAOS_CHECK_EXIT(vctDecodeRefSizing(pDecoder, &dummyArena));
          }
        }
      }
    }

    // Ref source-name section: only present in newer versions
    if (!tDecodeIsEnd(pDecoder)) {
      int32_t numRefSrcEntries = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numRefSrcEntries));
      for (int32_t e = 0; e < numRefSrcEntries; ++e) {
        uint64_t uid = 0;
        int8_t   isTag = 0;
        int16_t  colId = 0;
        char    *srcName = NULL;
        uint32_t len = 0;
        int32_t *pIdx = NULL;
        TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &uid));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &isTag));
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &colId));
        TAOS_CHECK_EXIT(vctDecodeRefString(pDecoder, &srcName, &len));
        pIdx = (int32_t *)taosHashGet(pUidIdx, &uid, sizeof(uid));
        if (NULL != pIdx) {
          pSizing[*pIdx].arenaBytes += (uint64_t)len + 1;
        }
      }
    }

    // Saved-filter presence section: fixed-size, consume only (pass 2 reads the values).
    if (!tDecodeIsEnd(pDecoder)) {
      for (int32_t i = 0; i < numOfTables; ++i) {
        for (int32_t n = 0; n < pSizing[i].numOfColRefs; ++n) {
          bool dummy = false;
          TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &dummy));
        }
      }
    }

    // Ref schema-name section: only present in newer versions
    if (!tDecodeIsEnd(pDecoder)) {
      int32_t numRefSchemaEntries = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numRefSchemaEntries));
      for (int32_t e = 0; e < numRefSchemaEntries; ++e) {
        uint64_t uid = 0;
        int8_t   isTag = 0;
        int16_t  colId = 0;
        char    *schemaName = NULL;
        uint32_t len = 0;
        int32_t *pIdx = NULL;
        TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &uid));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &isTag));
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &colId));
        TAOS_CHECK_EXIT(vctDecodeRefString(pDecoder, &schemaName, &len));
        pIdx = (int32_t *)taosHashGet(pUidIdx, &uid, sizeof(uid));
        if (NULL != pIdx) {
          pSizing[*pIdx].arenaBytes += (uint64_t)len + 1;
        }
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(vctDecodeReferenceTail(pDecoder, pRsp, pSizing, pArenaPos, pUidIdx, numOfTables, true));
  }

  // Pass 2: allocate each block exactly once, then fill entries and strings.
  pDecoder->pos = savedPos;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfTables));
  if (numOfTables > 0) {
    pRsp->pTables = taosArrayInit(numOfTables, POINTER_BYTES);
    if (NULL == pRsp->pTables) {
      code = terrno;
      goto _exit;
    }

    for (int32_t i = 0; i < numOfTables; ++i) {
      uint64_t uid = 0;
      int32_t  numOfSrcTbls = 0;
      int32_t  numOfColRefs = 0;
      TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &uid));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfSrcTbls));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfColRefs));
      // Pass 1 already validated and recorded this table; never let a second
      // read disagree with the sizing the allocation was based on.
      if (numOfColRefs != pSizing[i].numOfColRefs) {
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      SVctRefContent *pContent = tVctRefContentAlloc(numOfColRefs, pSizing[i].numOfTagRefs, pSizing[i].arenaBytes);
      if (NULL == pContent) {
        code = terrno;
        goto _exit;
      }
      SVCTableRefCols *pTb = tVctRefRecordNew(uid, numOfSrcTbls, numOfColRefs, pSizing[i].numOfTagRefs, pContent);
      if (NULL == pTb) {
        code = terrno;
        taosMemoryFree(pContent);
        goto _exit;
      }
      if (NULL == taosArrayPush(pRsp->pTables, &pTb)) {
        code = terrno;
        taosMemoryFree(pContent);
        taosMemoryFree(pTb);
        goto _exit;
      }
      for (int32_t n = 0; n < numOfColRefs; ++n) {
        TAOS_CHECK_EXIT(vctDecodeRefEntry(pDecoder, pContent, &pArenaPos[i], vctContentColAt(pContent, n)));
      }
    }

    // Tag ref section: only present in newer versions
    if (!tDecodeIsEnd(pDecoder)) {
      int32_t numTagRefEntries = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numTagRefEntries));
      for (int32_t e = 0; e < numTagRefEntries; ++e) {
        uint64_t uid = 0;
        int32_t  numOfTagRefs = 0;
        int32_t *pIdx = NULL;
        uint64_t dummyArena = 0;
        TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &uid));
        TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfTagRefs));
        if (numOfTagRefs < 0) {
          code = TSDB_CODE_INVALID_MSG;
          goto _exit;
        }
        pIdx = (int32_t *)taosHashGet(pUidIdx, &uid, sizeof(uid));
        if (NULL != pIdx) {
          // Fill exactly the entry count validated and sized in pass 1; a wire
          // value disagreeing with it would index past the entry array.
          if (numOfTagRefs != pSizing[*pIdx].numOfTagRefs) {
            code = TSDB_CODE_INVALID_MSG;
            goto _exit;
          }
          SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, *pIdx);
          for (int32_t n = 0; n < pSizing[*pIdx].numOfTagRefs; ++n) {
            TAOS_CHECK_EXIT(
                vctDecodeRefEntry(pDecoder, pTb->pContent, &pArenaPos[*pIdx], vctContentTagAt(pTb->pContent, n)));
          }
        } else {
          // Skip tag ref data if table not found or no tagRefs
          for (int32_t n = 0; n < numOfTagRefs; ++n) {
            TAOS_CHECK_EXIT(vctDecodeRefSizing(pDecoder, &dummyArena));
          }
        }
      }
    }

    // Ref source-name section: only present in newer versions
    if (!tDecodeIsEnd(pDecoder)) {
      int32_t numRefSrcEntries = 0;
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numRefSrcEntries));
      for (int32_t e = 0; e < numRefSrcEntries; ++e) {
        uint64_t uid = 0;
        int8_t   isTag = 0;
        int16_t  colId = 0;
        char    *srcName = NULL;
        uint32_t len = 0;
        int32_t *pIdx = NULL;
        TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &uid));
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &isTag));
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &colId));
        TAOS_CHECK_EXIT(vctDecodeRefString(pDecoder, &srcName, &len));
        pIdx = (int32_t *)taosHashGet(pUidIdx, &uid, sizeof(uid));
        if (NULL == pIdx) {
          continue;
        }
        SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, *pIdx);
        SVctRefContent *pContent = pTb->pContent;
        int32_t nRefs = isTag ? pTb->numOfTagRefs : pTb->numOfColRefs;
        for (int32_t n = 0; n < nRefs; ++n) {
          SRefColEntry *pEntry = isTag ? vctContentTagAt(pContent, n) : vctContentColAt(pContent, n);
          if (pEntry->colId == colId) {
            pEntry->srcOff = tVctRefContentPutStr(pContent, &pArenaPos[*pIdx], srcName);
            break;
          }
        }
      }
    }
  }

  // Saved-filter presence section: one bool per col ref, in table/column order.
  if (!tDecodeIsEnd(pDecoder)) {
    for (int32_t i = 0; i < taosArrayGetSize(pRsp->pTables); ++i) {
      SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
      for (int32_t n = 0; n < pTb->numOfColRefs; ++n) {
        bool hasFilterCond = false;
        TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &hasFilterCond));
        if (hasFilterCond) {
          vctColRefAt(pTb, n)->flags |= VCT_REF_FLAG_HAS_FILTER_COND;
        }
      }
    }
  }

  // Ref schema-name section: only present in newer versions
  if (!tDecodeIsEnd(pDecoder)) {
    int32_t numRefSchemaEntries = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numRefSchemaEntries));
    for (int32_t e = 0; e < numRefSchemaEntries; ++e) {
      uint64_t uid = 0;
      int8_t   isTag = 0;
      int16_t  colId = 0;
      char    *schemaName = NULL;
      uint32_t len = 0;
      int32_t *pIdx = NULL;
      TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &uid));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &isTag));
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &colId));
      TAOS_CHECK_EXIT(vctDecodeRefString(pDecoder, &schemaName, &len));
      pIdx = (NULL == pUidIdx) ? NULL : (int32_t *)taosHashGet(pUidIdx, &uid, sizeof(uid));
      if (NULL == pIdx) {
        continue;
      }
      SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, *pIdx);
      SVctRefContent *pContent = pTb->pContent;
      int32_t nRefs = isTag ? pTb->numOfTagRefs : pTb->numOfColRefs;
      for (int32_t n = 0; n < nRefs; ++n) {
        SRefColEntry *pEntry = isTag ? vctContentTagAt(pContent, n) : vctContentColAt(pContent, n);
        if (pEntry->colId == colId) {
          pEntry->schemaOff = tVctRefContentPutStr(pContent, &pArenaPos[*pIdx], schemaName);
          break;
        }
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(vctDecodeReferenceTail(pDecoder, pRsp, pSizing, pArenaPos, pUidIdx, numOfTables, false));
  }

  if (numOfTables > 0) {
    // Index only fully decoded blocks so their contents remain immutable.
    SHashObj *pContentHash = tVctRefIndexCreate();
    if (NULL == pContentHash) {
      code = terrno;
      goto _exit;
    }
    int32_t numInArray = taosArrayGetSize(pRsp->pTables);
    for (int32_t i = 0; i < numInArray; ++i) {
      SVCTableRefCols *pTb = (SVCTableRefCols *)taosArrayGetP(pRsp->pTables, i);
      if (NULL == pTb || NULL == pTb->pContent) {
        continue;
      }
      // Decoding can still succeed with an unshared block on insertion failure.
      (void)tVctRefContentDedup(pContentHash, pTb);
    }
    taosHashCleanup(pContentHash);
  }
_exit:
  if (TSDB_CODE_SUCCESS != code) {
    // Records pushed so far (with their content blocks) belong to no one
    // else; release them here so callers can just propagate the error.
    tDestroySVSubTablesRsp(pRsp);
  }
  taosMemoryFree(pSizing);
  taosMemoryFree(pArenaPos);
  taosHashCleanup(pUidIdx);

  return code;
}

int32_t tDeserializeSVSubTablesRsp(void *buf, int32_t bufLen, SVSubTablesRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDeserializeSVSubTablesRspImpl(&decoder, pRsp));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tDestroySVSubTablesRsp(void *rsp) {
  if (NULL == rsp) {
    return;
  }

  SVSubTablesRsp *pRsp = (SVSubTablesRsp *)rsp;
  if (NULL == pRsp->pTables) {
    return;
  }

  // Records are freed per table; content blocks are shared between tables
  // with the same ref pattern, so each unique content must be freed exactly
  // once. On hash failure contents leak rather than risk a double free.
  SHashObj *pFreed = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  int32_t  num = taosArrayGetSize(pRsp->pTables);
  for (int32_t i = 0; i < num; ++i) {
    SVCTableRefCols *pTb = *(SVCTableRefCols **)taosArrayGet(pRsp->pTables, i);
    if (NULL == pTb) {
      continue;
    }
    if (NULL != pTb->pContent && NULL != pFreed &&
        NULL == taosHashGet(pFreed, &pTb->pContent, sizeof(pTb->pContent))) {
      if (0 == taosHashPut(pFreed, &pTb->pContent, sizeof(pTb->pContent), &pTb->pContent, sizeof(pTb->pContent))) {
        taosMemoryFree(pTb->pContent);
      }
    }
    taosMemoryFree(pTb);
  }
  taosHashCleanup(pFreed);

  taosArrayDestroy(pRsp->pTables);
  pRsp->pTables = NULL;
}

int32_t tSerializeSVStbRefDbsReq(void *buf, int32_t bufLen, SVStbRefDbsReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->suid));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVStbRefDbsReq(void *buf, int32_t bufLen, SVStbRefDbsReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->suid));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVStbRefDbsRspImpl(SEncoder *pEncoder, SVStbRefDbsRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->vgId));
  int32_t numOfDbs = taosArrayGetSize(pRsp->pDbs);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numOfDbs));
  for (int32_t i = 0; i < numOfDbs; ++i) {
    char *pDbName = (char *)taosArrayGetP(pRsp->pDbs, i);
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pDbName));
  }

  int32_t numOfExtSources = taosArrayGetSize(pRsp->pExtSources);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numOfExtSources));
  for (int32_t i = 0; i < numOfExtSources; ++i) {
    char *pSource = (char *)taosArrayGetP(pRsp->pExtSources, i);
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pSource));
  }

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->numOfColRefs));
  for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
    SRefColInfo* pRef = &pRsp->pColRefCols[i];
    TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pRef->colId));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refDbName));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refTableName));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refColName));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refSourceName));
  }

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->numOfTagRefs));
  for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
    SRefColInfo* pRef = &pRsp->pTagRefCols[i];
    TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pRef->colId));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refDbName));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refTableName));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refColName));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refSourceName));
  }

  // Schema section appended for backward compatibility (SQL Server five-part
  // refs): numEntries, then per entry: position in the col/tag ref list +
  // isTag flag + schema name.  Older decoders stop before this section.
  int32_t numOfSchemaEntries = 0;
  for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
    if (pRsp->pColRefCols[i].refSchemaName[0] != '\0') {
      numOfSchemaEntries++;
    }
  }
  for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
    if (pRsp->pTagRefCols[i].refSchemaName[0] != '\0') {
      numOfSchemaEntries++;
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, numOfSchemaEntries));
  for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
    SRefColInfo* pRef = &pRsp->pColRefCols[i];
    if (pRef->refSchemaName[0] == '\0') {
      continue;
    }
    TAOS_CHECK_EXIT(tEncodeI16(pEncoder, (int16_t)i));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, 0));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refSchemaName));
  }
  for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
    SRefColInfo* pRef = &pRsp->pTagRefCols[i];
    if (pRef->refSchemaName[0] == '\0') {
      continue;
    }
    TAOS_CHECK_EXIT(tEncodeI16(pEncoder, (int16_t)i));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, 1));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->refSchemaName));
  }

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->numOfColRefs));
  for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
    const SRefColInfo* pRef = &pRsp->pColRefCols[i];
    TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pRef->colId));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRef->bindingKind));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->referenceAlias));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->timeColumn));
    TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pRef->referenceUid));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRef->expectedRversion));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRef->referenceVgId));
    TAOS_CHECK_EXIT(tEncodeSEpSet(pEncoder, &pRef->referenceEpSet));
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRef->referenceDbFName));
  }
_exit:

  return code;
}

int32_t tSerializeSVStbRefDbsRsp(void *buf, int32_t bufLen, SVStbRefDbsRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tSerializeSVStbRefDbsRspImpl(&encoder, pRsp));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVStbRefDbsRspImpl(SDecoder *pDecoder, SVStbRefDbsRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->vgId));
  int32_t numOfDbs = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfDbs));
  if (numOfDbs > 0) {
    pRsp->pDbs = taosArrayInit(numOfDbs, sizeof(void *));
    if (NULL == pRsp->pDbs) {
      code = terrno;
      return code;
    }

    for (int32_t i = 0; i < numOfDbs; ++i) {
      char *tbName;
      TAOS_CHECK_EXIT(tDecodeCStrAlloc(pDecoder, &tbName));
      if (taosArrayPush(pRsp->pDbs, &tbName) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t numOfExtSources = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfExtSources));
    if (numOfExtSources > 0) {
      pRsp->pExtSources = taosArrayInit(numOfExtSources, sizeof(void *));
      if (NULL == pRsp->pExtSources) {
        code = terrno;
        return code;
      }

      for (int32_t i = 0; i < numOfExtSources; ++i) {
        char *pSource;
        TAOS_CHECK_EXIT(tDecodeCStrAlloc(pDecoder, &pSource));
        if (taosArrayPush(pRsp->pExtSources, &pSource) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->numOfColRefs));
    if (pRsp->numOfColRefs > 0) {
      pRsp->pColRefCols = taosMemoryCalloc(pRsp->numOfColRefs, sizeof(SRefColInfo));
      if (NULL == pRsp->pColRefCols) {
        code = terrno;
        return code;
      }

      for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
        SRefColInfo* pRef = &pRsp->pColRefCols[i];
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pRef->colId));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refDbName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refTableName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refColName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refSourceName));
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->numOfTagRefs));
    if (pRsp->numOfTagRefs > 0) {
      pRsp->pTagRefCols = taosMemoryCalloc(pRsp->numOfTagRefs, sizeof(SRefColInfo));
      if (NULL == pRsp->pTagRefCols) {
        code = terrno;
        return code;
      }

      for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
        SRefColInfo* pRef = &pRsp->pTagRefCols[i];
        TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pRef->colId));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refDbName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refTableName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refColName));
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRef->refSourceName));
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t numOfSchemaEntries = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &numOfSchemaEntries));
    for (int32_t i = 0; i < numOfSchemaEntries; ++i) {
      int16_t idx = 0;
      int8_t  isTag = 0;
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &idx));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &isTag));
      SRefColInfo* pRefs = isTag ? pRsp->pTagRefCols : pRsp->pColRefCols;
      int32_t      num = isTag ? pRsp->numOfTagRefs : pRsp->numOfColRefs;
      if (idx >= 0 && idx < num && NULL != pRefs) {
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRefs[idx].refSchemaName));
      } else {
        char discard[TSDB_EXT_SOURCE_SCHEMA_LEN] = {0};
        TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, discard));
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t count = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &count));
    if (count != pRsp->numOfColRefs) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    for (int32_t i = 0; i < count; ++i) {
      SRefColInfo* pRef = &pRsp->pColRefCols[i];
      col_id_t colId = 0;
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &colId));
      if (colId != pRef->colId) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRef->bindingKind));
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->referenceAlias, sizeof(pRef->referenceAlias)));
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->timeColumn, sizeof(pRef->timeColumn)));
      TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pRef->referenceUid));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRef->expectedRversion));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRef->referenceVgId));
      TAOS_CHECK_EXIT(tDecodeSEpSet(pDecoder, &pRef->referenceEpSet));
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->referenceDbFName, sizeof(pRef->referenceDbFName)));
    }
  }
_exit:

  return code;
}

int32_t tDeserializeSVStbRefDbsRsp(void *buf, int32_t bufLen, SVStbRefDbsRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDeserializeSVStbRefDbsRspImpl(&decoder, pRsp));

  tEndDecode(&decoder);

_exit:

  tDecoderClear(&decoder);
  return code;
}

void tDestroySVStbRefDbsRsp(void *rsp) {
  if (NULL == rsp) {
    return;
  }

  SVStbRefDbsRsp *pRsp = (SVStbRefDbsRsp *)rsp;

  taosArrayDestroyP(pRsp->pDbs, (FDelete)taosMemFree);
  taosArrayDestroyP(pRsp->pExtSources, (FDelete)taosMemFree);
  taosMemoryFreeClear(pRsp->pColRefCols);
  tFreeSColRefArray(pRsp->pResolvedColRefs, pRsp->numOfColRefs);
  taosMemoryFreeClear(pRsp->pResolvedColRefs);
  pRsp->numOfColRefs = 0;
  taosMemoryFreeClear(pRsp->pTagRefCols);
  pRsp->numOfTagRefs = 0;
}

int32_t tSerializeSVTagCondReq(void *buf, int32_t bufLen, SVTagCondReq *pReq) {
  int32_t  headLen = sizeof(SMsgHead);
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->uid));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos + headLen;
    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen);
    }
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVTagCondReq(void *buf, int32_t bufLen, SVTagCondReq *pReq) {
  int32_t  headLen = sizeof(SMsgHead);
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->uid));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVTagCondRsp(void *buf, int32_t bufLen, SVTagCondRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  int32_t  tlen;
  int32_t  num = 0;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  num = taosArrayGetSize(pRsp->pEntries);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  for (int32_t i = 0; i < num; ++i) {
    SVTagCondEntry *pEntry = (SVTagCondEntry *)taosArrayGet(pRsp->pEntries, i);
    TAOS_CHECK_EXIT(tEncodeI16(&encoder, pEntry->colId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pEntry->tagCondLen));
    if (pEntry->tagCondLen > 0) {
      if (pEntry->tagCondJson == NULL) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pEntry->tagCondJson, pEntry->tagCondLen));
    }
  }

  num = taosArrayGetSize(pRsp->pFilterConds);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  for (int32_t i = 0; i < num; ++i) {
    SVtbColFilterCond *pCond = (SVtbColFilterCond *)taosArrayGet(pRsp->pFilterConds, i);
    TSDB_CHECK_NULL(pCond, code, lino, _exit, TSDB_CODE_INVALID_MSG);
    if (pCond->filterCondLen < 0 || (pCond->filterCondLen > 0 && NULL == pCond->filterCondJson)) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_MSG, lino, _exit);
    }
    TAOS_CHECK_EXIT(tEncodeI16(&encoder, pCond->colId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pCond->filterCondLen));
    if (pCond->filterCondLen > 0) {
      TAOS_CHECK_EXIT(
          tEncodeBinary(&encoder, (const uint8_t *)pCond->filterCondJson, pCond->filterCondLen));
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->rversion));
  num = taosArrayGetSize(pRsp->pBindings);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  for (int32_t i = 0; i < num; ++i) {
    const SVtableRuntimeBinding* pBinding = taosArrayGet(pRsp->pBindings, i);
    TAOS_CHECK_EXIT(tEncodeI16(&encoder, pBinding->colId));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pBinding->bindingKind));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pBinding->referenceAlias));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pBinding->timeColumn));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  if (code != TSDB_CODE_SUCCESS) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVTagCondRsp(void *buf, int32_t bufLen, SVTagCondRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  int32_t  num = 0;

  pRsp->rversion = 0;
  pRsp->numOfBindings = 0;
  pRsp->pBindings = NULL;
  pRsp->numOfFilterConds = 0;
  pRsp->pFilterConds = NULL;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  pRsp->numOfRefs = num;
  if (num > 0) {
    pRsp->pEntries = taosArrayInit(num, sizeof(SVTagCondEntry));
    if (NULL == pRsp->pEntries) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < num; ++i) {
      SVTagCondEntry entry = {0};
      uint8_t*       pBuf = NULL;
      uint32_t       len = 0;
      TAOS_CHECK_EXIT(tDecodeI16(&decoder, &entry.colId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &entry.tagCondLen));
      if (entry.tagCondLen < 0) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (entry.tagCondLen > 0) {
        TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBuf, &len));
        if ((int32_t)len != entry.tagCondLen) {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        entry.tagCondJson = taosMemoryMalloc((size_t)entry.tagCondLen + 1);
        if (entry.tagCondJson == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        TAOS_MEMCPY(entry.tagCondJson, pBuf, entry.tagCondLen);
        entry.tagCondJson[entry.tagCondLen] = '\0';
      }
      if (taosArrayPush(pRsp->pEntries, &entry) == NULL) {
        taosMemoryFree(entry.tagCondJson);
        TAOS_CHECK_EXIT(terrno);
      }
      entry.tagCondJson = NULL;
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
    if (num < 0) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_MSG, lino, _exit);
    }
    pRsp->numOfFilterConds = num;
    if (num > 0) {
      pRsp->pFilterConds = taosArrayInit(num, sizeof(SVtbColFilterCond));
      TSDB_CHECK_NULL(pRsp->pFilterConds, code, lino, _exit, terrno);
      for (int32_t i = 0; i < num; ++i) {
        SVtbColFilterCond entry = {0};
        uint8_t          *pBuf = NULL;
        uint32_t          len = 0;
        TAOS_CHECK_EXIT(tDecodeI16(&decoder, &entry.colId));
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &entry.filterCondLen));
        if (entry.filterCondLen < 0) {
          TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_MSG, lino, _exit);
        }
        if (entry.filterCondLen > 0) {
          TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pBuf, &len));
          if ((int32_t)len != entry.filterCondLen) {
            TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_MSG, lino, _exit);
          }
          entry.filterCondJson = taosMemoryMalloc((size_t)entry.filterCondLen + 1);
          TSDB_CHECK_NULL(entry.filterCondJson, code, lino, _exit, terrno);
          TAOS_MEMCPY(entry.filterCondJson, pBuf, entry.filterCondLen);
          entry.filterCondJson[entry.filterCondLen] = '\0';
        }
        void *pResult = taosArrayPush(pRsp->pFilterConds, &entry);
        if (NULL == pResult) {
          taosMemoryFreeClear(entry.filterCondJson);
        }
        TSDB_CHECK_NULL(pResult, code, lino, _exit, terrno);
      }
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->rversion));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfBindings));
    if (pRsp->numOfBindings < 0 || pRsp->numOfBindings > TSDB_MAX_COLUMNS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    pRsp->pBindings = taosArrayInit(pRsp->numOfBindings, sizeof(SVtableRuntimeBinding));
    if (pRsp->pBindings == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < pRsp->numOfBindings; ++i) {
      SVtableRuntimeBinding binding = {0};
      TAOS_CHECK_EXIT(tDecodeI16(&decoder, &binding.colId));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &binding.bindingKind));
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, binding.referenceAlias, sizeof(binding.referenceAlias)));
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, binding.timeColumn, sizeof(binding.timeColumn)));
      if (binding.bindingKind < VTABLE_BINDING_LEGACY || binding.bindingKind > VTABLE_BINDING_SERIES) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (taosArrayPush(pRsp->pBindings, &binding) == NULL) TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  if (code) {
    tDestroySVTagCondRsp(pRsp);
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  tDecoderClear(&decoder);
  return code;
}

void tDestroySVTagCondRsp(void *rsp) {
  if (NULL == rsp) {
    return;
  }

  SVTagCondRsp *pRsp = (SVTagCondRsp *)rsp;
  if (pRsp->pEntries) {
    int32_t num = taosArrayGetSize(pRsp->pEntries);
    for (int32_t i = 0; i < num; ++i) {
      SVTagCondEntry *pEntry = (SVTagCondEntry *)taosArrayGet(pRsp->pEntries, i);
      taosMemoryFreeClear(pEntry->tagCondJson);
    }
    taosArrayDestroy(pRsp->pEntries);
    pRsp->pEntries = NULL;
  }
  pRsp->numOfRefs = 0;

  if (pRsp->pFilterConds) {
    int32_t num = taosArrayGetSize(pRsp->pFilterConds);
    for (int32_t i = 0; i < num; ++i) {
      SVtbColFilterCond *pCond = (SVtbColFilterCond *)taosArrayGet(pRsp->pFilterConds, i);
      taosMemoryFreeClear(pCond->filterCondJson);
    }
    taosArrayDestroy(pRsp->pFilterConds);
    pRsp->pFilterConds = NULL;
  }
  taosArrayDestroy(pRsp->pBindings);
  pRsp->pBindings = NULL;
  pRsp->numOfBindings = 0;
  pRsp->numOfFilterConds = 0;
}

int32_t tSerializeSQnodeListReq(void *buf, int32_t bufLen, SQnodeListReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->rowNum));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSQnodeListReq(void *buf, int32_t bufLen, SQnodeListReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->rowNum));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDnodeListReq(void *buf, int32_t bufLen, SDnodeListReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->rowNum));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tSerializeSServerVerReq(void *buf, int32_t bufLen, SServerVerReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->useless));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tSerializeSServerVerRsp(void *buf, int32_t bufLen, SServerVerRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->ver));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSServerVerRsp(void *buf, int32_t bufLen, SServerVerRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->ver));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSQnodeListRsp(void *buf, int32_t bufLen, SQnodeListRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  int32_t num = taosArrayGetSize(pRsp->qnodeList);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  for (int32_t i = 0; i < num; ++i) {
    SQueryNodeLoad *pLoad = taosArrayGet(pRsp->qnodeList, i);
    TAOS_CHECK_EXIT(tEncodeSQueryNodeLoad(&encoder, pLoad));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSQnodeListRsp(void *buf, int32_t bufLen, SQnodeListRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  if (NULL == pRsp->qnodeList) {
    pRsp->qnodeList = taosArrayInit(num, sizeof(SQueryNodeLoad));
    if (NULL == pRsp->qnodeList) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  for (int32_t i = 0; i < num; ++i) {
    SQueryNodeLoad load = {0};
    TAOS_CHECK_EXIT(tDecodeSQueryNodeLoad(&decoder, &load));
    if (taosArrayPush(pRsp->qnodeList, &load) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSQnodeListRsp(SQnodeListRsp *pRsp) { taosArrayDestroy(pRsp->qnodeList); }

int32_t tSerializeSDnodeListRsp(void *buf, int32_t bufLen, SDnodeListRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  int32_t num = taosArrayGetSize(pRsp->dnodeList);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  for (int32_t i = 0; i < num; ++i) {
    SDNodeAddr *pAddr = taosArrayGet(pRsp->dnodeList, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pAddr->nodeId));
    TAOS_CHECK_EXIT(tEncodeSEpSet(&encoder, &pAddr->epSet));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDnodeListRsp(void *buf, int32_t bufLen, SDnodeListRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  if (NULL == pRsp->dnodeList) {
    pRsp->dnodeList = taosArrayInit(num, sizeof(SDNodeAddr));
    if (NULL == pRsp->dnodeList) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  for (int32_t i = 0; i < num; ++i) {
    SDNodeAddr addr = {0};
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &addr.nodeId));
    TAOS_CHECK_EXIT(tDecodeSEpSet(&decoder, &addr.epSet));
    if (taosArrayPush(pRsp->dnodeList, &addr) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDnodeListRsp(SDnodeListRsp *pRsp) { taosArrayDestroy(pRsp->dnodeList); }

int32_t tSerializeSCompactDbReq(void *buf, int32_t bufLen, SCompactDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeRange.skey));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeRange.ekey));
  ENCODESQL();

  // encode vgroup list
  int32_t numOfVgroups = taosArrayGetSize(pReq->vgroupIds);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfVgroups));
  if (numOfVgroups > 0) {
    for (int32_t i = 0; i < numOfVgroups; ++i) {
      int64_t vgid = *(int64_t *)taosArrayGet(pReq->vgroupIds, i);
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, vgid));
    }
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->metaOnly));

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCompactDbReq(void *buf, int32_t bufLen, SCompactDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeRange.skey));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeRange.ekey));
  DECODESQL();

  // decode vgroup list
  if (!tDecodeIsEnd(&decoder)) {
    int32_t numOfVgroups = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfVgroups));
    if (numOfVgroups > 0) {
      pReq->vgroupIds = taosArrayInit(numOfVgroups, sizeof(int64_t));
      if (NULL == pReq->vgroupIds) {
        TAOS_CHECK_EXIT(terrno);
      }

      for (int32_t i = 0; i < numOfVgroups; ++i) {
        int64_t vgid;
        TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &vgid));
        if (taosArrayPush(pReq->vgroupIds, &vgid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->metaOnly));
  } else {
    pReq->metaOnly = false;
  }

  pReq->force = false;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCompactDbReq(SCompactDbReq *pReq) {
  FREESQL();
  taosArrayDestroy(pReq->vgroupIds);
  pReq->vgroupIds = NULL;
}

int32_t tSerializeSCompactDbRsp(void *buf, int32_t bufLen, SCompactDbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->compactId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->bAccepted));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCompactDbRsp(void *buf, int32_t bufLen, SCompactDbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->compactId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->bAccepted));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSKillCompactReq(void *buf, int32_t bufLen, SKillCompactReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->compactId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));
  ENCODESQL();

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKillCompactReq(void *buf, int32_t bufLen, SKillCompactReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->compactId));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  }
  DECODESQL();

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSKillCompactReq(SKillCompactReq *pReq) { FREESQL(); }

int32_t tSerializeSBackupReq(void *buf, int32_t bufLen, SBackupReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->backupRoot));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isFull));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->backupChainId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPassword));
  if (pReq->hasPassword) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->password, sizeof(pReq->password)));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->parallel));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupReq(void *buf, int32_t bufLen, SBackupReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->backupRoot));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isFull));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->backupChainId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbName));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPassword));
  if (pReq->hasPassword) {
    TAOS_CHECK_EXIT(tDecodeBinaryTo(&decoder, pReq->password, sizeof(pReq->password)));
  } else {
    memset(pReq->password, 0, sizeof(pReq->password));
  }
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->parallel));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBackupReq(SBackupReq *pReq) { FREESQL(); }

int32_t tSerializeSBackupRsp(void *buf, int32_t bufLen, SBackupRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->chainId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->backupId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->bAccepted));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupRsp(void *buf, int32_t bufLen, SBackupRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->chainId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->backupId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->bAccepted));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSKillBackupReq(void *buf, int32_t bufLen, SKillBackupReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->backupId));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKillBackupReq(void *buf, int32_t bufLen, SKillBackupReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->backupId));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSKillBackupReq(SKillBackupReq *pReq) { FREESQL(); }

int32_t tSerializeSBackupDnodeReq(void *buf, int32_t bufLen, SBackupDnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->chainId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->backupId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->backupRoot));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isFull));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hasPassword));
  if (pReq->hasPassword) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->password, sizeof(pReq->password)));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->parallel));
  int32_t numOfDnodes = pReq->dnodes == NULL ? 0 : taosArrayGetSize(pReq->dnodes);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfDnodes));
  for (int32_t i = 0; i < numOfDnodes; ++i) {
    SBackupDnodeInfo *pInfo = taosArrayGet(pReq->dnodes, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->id));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pInfo->isSnode));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pInfo->isMnode));
  }
  int32_t numOfStreamSnodes = pReq->streamSnodes == NULL ? 0 : taosArrayGetSize(pReq->streamSnodes);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfStreamSnodes));
  for (int32_t i = 0; i < numOfStreamSnodes; ++i) {
    SBackupStreamSnodeInfo *pInfo = taosArrayGet(pReq->streamSnodes, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pInfo->streamId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->snodeDnodeId));
  }
  int32_t numOfVgroups = pReq->vgroups == NULL ? 0 : taosArrayGetSize(pReq->vgroups);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfVgroups));
  for (int32_t i = 0; i < numOfVgroups; ++i) {
    SBackupVgroupInfo *pInfo = taosArrayGet(pReq->vgroups, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->vgId));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pInfo->dbUid));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pInfo->dbName));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pInfo->numOfDnodes));
    if (pInfo->numOfDnodes < 0 || pInfo->numOfDnodes > tListLen(pInfo->dnodeIds)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t j = 0; j < pInfo->numOfDnodes; ++j) {
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->dnodeIds[j]));
    }
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupDnodeReq(void *buf, int32_t bufLen, SBackupDnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->chainId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->backupId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->backupRoot));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isFull));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbName));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hasPassword));
  if (pReq->hasPassword) {
    TAOS_CHECK_EXIT(tDecodeBinaryTo(&decoder, pReq->password, sizeof(pReq->password)));
  } else {
    memset(pReq->password, 0, sizeof(pReq->password));
  }
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->parallel));
  int32_t numOfDnodes = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfDnodes));
  if (numOfDnodes < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (numOfDnodes > 0) {
    pReq->dnodes = taosArrayInit(numOfDnodes, sizeof(SBackupDnodeInfo));
    if (pReq->dnodes == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < numOfDnodes; ++i) {
      SBackupDnodeInfo info = {0};
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &info.id));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &info.isSnode));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &info.isMnode));
      if (info.id <= 0 || (info.isSnode != 0 && info.isSnode != 1) || (info.isMnode != 0 && info.isMnode != 1)) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (taosArrayPush(pReq->dnodes, &info) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  int32_t numOfStreamSnodes = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfStreamSnodes));
  if (numOfStreamSnodes < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (numOfStreamSnodes > 0) {
    pReq->streamSnodes = taosArrayInit(numOfStreamSnodes, sizeof(SBackupStreamSnodeInfo));
    if (pReq->streamSnodes == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < numOfStreamSnodes; ++i) {
      SBackupStreamSnodeInfo info = {0};
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info.streamId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &info.snodeDnodeId));
      if (taosArrayPush(pReq->streamSnodes, &info) == NULL) TAOS_CHECK_EXIT(terrno);
    }
  }
  int32_t numOfVgroups = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfVgroups));
  if (numOfVgroups < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (numOfVgroups > 0) {
    pReq->vgroups = taosArrayInit(numOfVgroups, sizeof(SBackupVgroupInfo));
    if (pReq->vgroups == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < numOfVgroups; ++i) {
      SBackupVgroupInfo info = {0};
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &info.vgId));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info.dbUid));
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, info.dbName));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &info.numOfDnodes));
      if (info.numOfDnodes < 0 || info.numOfDnodes > TSDB_MAX_REPLICA) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      for (int32_t j = 0; j < info.numOfDnodes; ++j) {
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &info.dnodeIds[j]));
      }
      if (taosArrayPush(pReq->vgroups, &info) == NULL) TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  if (code != 0) tFreeSBackupDnodeReq(pReq);
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBackupDnodeReq(SBackupDnodeReq *pReq) {
  if (pReq == NULL) return;
  taosArrayDestroy(pReq->dnodes);
  pReq->dnodes = NULL;
  taosArrayDestroy(pReq->streamSnodes);
  pReq->streamSnodes = NULL;
  taosArrayDestroy(pReq->vgroups);
  pReq->vgroups = NULL;
}

int32_t tSerializeSBackupProgressReq(void *buf, int32_t bufLen, SBackupProgressReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->chainId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->backupId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupProgressReq(void *buf, int32_t bufLen, SBackupProgressReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->chainId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->backupId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBackupProgressRsp(void *buf, int32_t bufLen, SBackupProgressRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->chainId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->backupId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->finished));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->totalSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->totalVgroups));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->finishedVgroups));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->code));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupProgressRsp(void *buf, int32_t bufLen, SBackupProgressRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->chainId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->backupId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->finished));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->totalSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->totalVgroups));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->finishedVgroups));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->code));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBackupMetaReq(void *buf, int32_t bufLen, SBackupMetaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->chainId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->backupId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupMetaReq(void *buf, int32_t bufLen, SBackupMetaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->chainId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->backupId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBackupMetaRsp(void *buf, int32_t bufLen, SBackupMetaRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->sdbEndVersion));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfFiles));
  if (pRsp->numOfFiles < 0 || pRsp->numOfFiles > tListLen(pRsp->files)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  for (int32_t i = 0; i < pRsp->numOfFiles; ++i) {
    const SBackupFile *pFile = &pRsp->files[i];
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pFile->relPath));
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (uint8_t *)pFile->data, pFile->dataLen));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupMetaRsp(void *buf, int32_t bufLen, SBackupMetaRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->sdbEndVersion));

  int32_t nFiles = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &nFiles));
  if (nFiles < 0 || nFiles > (int32_t)tListLen(pRsp->files)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  pRsp->numOfFiles = 0;
  for (int32_t i = 0; i < nFiles; ++i) {
    SBackupFile *pFile = &pRsp->files[i];
    uint64_t     len = 0;
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pFile->relPath));
    TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, &pFile->data, &len));
    pFile->dataLen = (int32_t)len;
    pRsp->numOfFiles++;
  }
  tEndDecode(&decoder);

_exit:
  if (code != 0) tFreeSBackupMetaRsp(pRsp);
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBackupMetaRsp(SBackupMetaRsp *pRsp) {
  if (pRsp == NULL) return;
  for (int32_t i = 0; i < pRsp->numOfFiles; ++i) {
    taosMemoryFreeClear(pRsp->files[i].data);
  }
  pRsp->numOfFiles = 0;
}

int32_t tSerializeSBackupVgroupLeaderReq(void *buf, int32_t bufLen, SBackupVgroupLeaderReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0, tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->chainId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->backupId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  tEndEncode(&encoder);
_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupVgroupLeaderReq(void *buf, int32_t bufLen, SBackupVgroupLeaderReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->chainId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->backupId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBackupVgroupLeaderRsp(void *buf, int32_t bufLen, SBackupVgroupLeaderRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0, tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->leaderDnodeId));
  TAOS_CHECK_EXIT(tEncodeSEpSet(&encoder, &pRsp->leaderEpSet));
  tEndEncode(&encoder);
_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupVgroupLeaderRsp(void *buf, int32_t bufLen, SBackupVgroupLeaderRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->leaderDnodeId));
  TAOS_CHECK_EXIT(tDecodeSEpSet(&decoder, &pRsp->leaderEpSet));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBackupSnodeReq(void *buf, int32_t bufLen, SBackupSnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0, tlen = 0;
  int32_t  numOfStreams = pReq->streamIds == NULL ? 0 : taosArrayGetSize(pReq->streamIds);
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfStreams));
  for (int32_t i = 0; i < numOfStreams; ++i) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, *(int64_t *)taosArrayGet(pReq->streamIds, i)));
  }
  tEndEncode(&encoder);
_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupSnodeReq(void *buf, int32_t bufLen, SBackupSnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0, numOfStreams = 0;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  if (pReq->dnodeId <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfStreams));
  if (numOfStreams < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (numOfStreams > 0) {
    pReq->streamIds = taosArrayInit(numOfStreams, sizeof(int64_t));
    if (pReq->streamIds == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < numOfStreams; ++i) {
      int64_t streamId = 0;
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &streamId));
      if (taosArrayPush(pReq->streamIds, &streamId) == NULL) TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);
_exit:
  if (code != 0) tFreeSBackupSnodeReq(pReq);
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBackupSnodeReq(SBackupSnodeReq *pReq) {
  if (pReq == NULL) return;
  taosArrayDestroy(pReq->streamIds);
  pReq->streamIds = NULL;
}

int32_t tSerializeSBackupSnodeRsp(void *buf, int32_t bufLen, SBackupSnodeRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0, tlen = 0;
  int32_t  numOfFiles = pRsp->files == NULL ? 0 : taosArrayGetSize(pRsp->files);
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfFiles));
  for (int32_t i = 0; i < numOfFiles; ++i) {
    SBackupFile *pFile = taosArrayGet(pRsp->files, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pFile->relPath));
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pFile->data, pFile->dataLen));
  }
  tEndEncode(&encoder);
_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupSnodeRsp(void *buf, int32_t bufLen, SBackupSnodeRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0, numOfFiles = 0;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfFiles));
  if (numOfFiles < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (numOfFiles > 0) {
    pRsp->files = taosArrayInit(numOfFiles, sizeof(SBackupFile));
    if (pRsp->files == NULL) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < numOfFiles; ++i) {
      SBackupFile file = {0};
      uint64_t    len = 0;
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, file.relPath));
      TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, &file.data, &len));
      if (len > INT32_MAX) {
        taosMemoryFreeClear(file.data);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      file.dataLen = (int32_t)len;
      if (taosArrayPush(pRsp->files, &file) == NULL) {
        taosMemoryFreeClear(file.data);
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  tEndDecode(&decoder);
_exit:
  if (code != 0) tFreeSBackupSnodeRsp(pRsp);
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBackupSnodeRsp(SBackupSnodeRsp *pRsp) {
  if (pRsp == NULL) return;
  if (pRsp->files != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(pRsp->files); ++i) {
      SBackupFile *pFile = taosArrayGet(pRsp->files, i);
      taosMemoryFreeClear(pFile->data);
    }
  }
  taosArrayDestroy(pRsp->files);
  pRsp->files = NULL;
}

int32_t tSerializeSMndCheckColRefReq(void *buf, int32_t bufLen, SMndCheckColRefReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0, tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tbFName));
  // colId is a col_id_t (int16_t); use the symmetric I16 codec like every other col_id_t field
  // in this file. Encoding it as I32 would pad the wire format and let an out-of-range value be
  // silently truncated on decode instead of rejected.
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->colId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->colName));
  tEndEncode(&encoder);
_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMndCheckColRefReq(void *buf, int32_t bufLen, SMndCheckColRefReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // tbFName/colName are fixed-size arrays, so bound each decode against its own field and reject
  // a message whose strings do not fit instead of writing past the end of the array.
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->tbFName, sizeof(pReq->tbFName)));
  TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->colId));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->colName, sizeof(pReq->colName)));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMndCheckColRefRsp(void *buf, int32_t bufLen, SMndCheckColRefRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0, tlen = 0;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->code));
  tEndEncode(&encoder);
_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMndCheckColRefRsp(void *buf, int32_t bufLen, SMndCheckColRefRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->code));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVnodeSyncCommitReq(void *buf, int32_t bufLen, SVnodeSyncCommitReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  tEndEncode(&encoder);

_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVnodeSyncCommitReq(void *buf, int32_t bufLen, SVnodeSyncCommitReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBackupVnodeSnapReq(void *buf, int32_t bufLen, SBackupVnodeSnapReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->chainId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->backupId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isFull));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->op));
  if (!pReq->isFull) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->baseVersion));
    if (pReq->op == BACKUP_VNODE_SNAP_BEGIN) {
      if (pReq->fileSets == NULL || pReq->fileSetsLen == 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->fileSets, pReq->fileSetsLen));
    }
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupVnodeSnapReq(void *buf, int32_t bufLen, SBackupVnodeSnapReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->chainId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->backupId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isFull));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->op));
  pReq->baseVersion = 0;
  pReq->fileSets = NULL;
  pReq->fileSetsLen = 0;
  if (!pReq->isFull) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->baseVersion));
    if (pReq->op == BACKUP_VNODE_SNAP_BEGIN) {
      TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pReq->fileSets, &pReq->fileSetsLen));
      if (pReq->fileSetsLen == 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBackupVnodeSnapRsp(void *buf, int32_t bufLen, SBackupVnodeSnapRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->vgId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->snapshotIndex));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->eof));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pRsp->data, pRsp->dataLen));
  tEndEncode(&encoder);

_exit:
  tlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBackupVnodeSnapRsp(void *buf, int32_t bufLen, SBackupVnodeSnapRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->vgId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->snapshotIndex));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->eof));
  uint64_t dataLen = 0;
  TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, &pRsp->data, &dataLen));
  if (dataLen > INT32_MAX) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  pRsp->dataLen = (int32_t)dataLen;
  tEndDecode(&decoder);

_exit:
  if (code != 0) tFreeSBackupVnodeSnapRsp(pRsp);
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBackupVnodeSnapRsp(SBackupVnodeSnapRsp *pRsp) {
  if (pRsp == NULL) return;
  taosMemoryFreeClear(pRsp->data);
  pRsp->dataLen = 0;
}

int32_t tSerializeSUseDbRspImp(SEncoder *pEncoder, const SUseDbRsp *pRsp) {
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRsp->db));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->uid));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->vgVersion));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->vgNum));
  TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pRsp->hashPrefix));
  TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pRsp->hashSuffix));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->hashMethod));

  for (int32_t i = 0; i < pRsp->vgNum; ++i) {
    SVgroupInfo *pVgInfo = taosArrayGet(pRsp->pVgroupInfos, i);
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pVgInfo->vgId));
    TAOS_CHECK_RETURN(tEncodeU32(pEncoder, pVgInfo->hashBegin));
    TAOS_CHECK_RETURN(tEncodeU32(pEncoder, pVgInfo->hashEnd));
    TAOS_CHECK_RETURN(tEncodeSEpSet(pEncoder, &pVgInfo->epSet));
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pVgInfo->numOfTable));
  }

  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->errCode));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->stateTs));
  TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pRsp->flags));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->precision));
  return 0;
}

int32_t tSerializeSUseDbRsp(void *buf, int32_t bufLen, const SUseDbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tSerializeSUseDbRspImp(&encoder, pRsp));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tSerializeSDbHbRspImp(SEncoder *pEncoder, const SDbHbRsp *pRsp) {
  if (pRsp->useDbRsp) {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, 1));
    TAOS_CHECK_RETURN(tSerializeSUseDbRspImp(pEncoder, pRsp->useDbRsp));
  } else {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, 0));
  }

  if (pRsp->cfgRsp) {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, 1));
    TAOS_CHECK_RETURN(tSerializeSDbCfgRspImpl(pEncoder, pRsp->cfgRsp));
  } else {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, 0));
  }

  if (pRsp->pTsmaRsp) {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, 1));
    TAOS_CHECK_RETURN(tEncodeTableTSMAInfoRsp(pEncoder, pRsp->pTsmaRsp));
  } else {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, 0));
  }
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->dbTsmaVersion));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRsp->db));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->dbId));
  return 0;
}

int32_t tSerializeSDbHbBatchRsp(void *buf, int32_t bufLen, SDbHbBatchRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t numOfBatch = taosArrayGetSize(pRsp->pArray);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfBatch));
  for (int32_t i = 0; i < numOfBatch; ++i) {
    SDbHbRsp *pDbRsp = taosArrayGet(pRsp->pArray, i);
    TAOS_CHECK_EXIT(tSerializeSDbHbRspImp(&encoder, pDbRsp));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSUseDbRspImp(SDecoder *pDecoder, SUseDbRsp *pRsp) {
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pRsp->db));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pRsp->uid));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->vgVersion));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->vgNum));
  TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &pRsp->hashPrefix));
  TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &pRsp->hashSuffix));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->hashMethod));

  if (pRsp->vgNum > 0) {
    pRsp->pVgroupInfos = taosArrayInit(pRsp->vgNum, sizeof(SVgroupInfo));
    if (pRsp->pVgroupInfos == NULL) {
      TAOS_CHECK_RETURN(terrno);
    }

    for (int32_t i = 0; i < pRsp->vgNum; ++i) {
      SVgroupInfo vgInfo = {0};
      TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &vgInfo.vgId));
      TAOS_CHECK_RETURN(tDecodeU32(pDecoder, &vgInfo.hashBegin));
      TAOS_CHECK_RETURN(tDecodeU32(pDecoder, &vgInfo.hashEnd));
      TAOS_CHECK_RETURN(tDecodeSEpSet(pDecoder, &vgInfo.epSet));
      TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &vgInfo.numOfTable));
      if (taosArrayPush(pRsp->pVgroupInfos, &vgInfo) == NULL) {
        TAOS_CHECK_RETURN(terrno);
      }
    }
  }

  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->errCode));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pRsp->stateTs));
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeU8(pDecoder, &pRsp->flags));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->precision));
  }
  return 0;
}

int32_t tDeserializeSUseDbRsp(void *buf, int32_t bufLen, SUseDbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDeserializeSUseDbRspImp(&decoder, pRsp));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSDbHbRspImp(SDecoder *decoder, SDbHbRsp *pRsp) {
  int8_t flag = 0;
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &flag));
  if (flag) {
    pRsp->useDbRsp = taosMemoryCalloc(1, sizeof(SUseDbRsp));
    if (NULL == pRsp->useDbRsp) {
      TAOS_CHECK_RETURN(terrno);
    }
    TAOS_CHECK_RETURN(tDeserializeSUseDbRspImp(decoder, pRsp->useDbRsp));
  }
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &flag));
  if (flag) {
    pRsp->cfgRsp = taosMemoryCalloc(1, sizeof(SDbCfgRsp));
    if (NULL == pRsp->cfgRsp) {
      TAOS_CHECK_RETURN(terrno);
    }
    TAOS_CHECK_RETURN(tDeserializeSDbCfgRspImpl(decoder, pRsp->cfgRsp));
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &flag));
    if (flag) {
      pRsp->pTsmaRsp = taosMemoryCalloc(1, sizeof(STableTSMAInfoRsp));
      if (!pRsp->pTsmaRsp) {
        TAOS_CHECK_RETURN(terrno);
      }
      TAOS_CHECK_RETURN(tDecodeTableTSMAInfoRsp(decoder, pRsp->pTsmaRsp));
    }
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->dbTsmaVersion));
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, pRsp->db));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &pRsp->dbId));
  }

  return 0;
}

int32_t tDeserializeSDbHbBatchRsp(void *buf, int32_t bufLen, SDbHbBatchRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t numOfBatch = taosArrayGetSize(pRsp->pArray);
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfBatch));

  pRsp->pArray = taosArrayInit(numOfBatch, sizeof(SDbHbRsp));
  if (pRsp->pArray == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < numOfBatch; ++i) {
    SDbHbRsp rsp = {0};
    TAOS_CHECK_EXIT(tDeserializeSDbHbRspImp(&decoder, &rsp));

    if (taosArrayPush(pRsp->pArray, &rsp) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSUsedbRsp(SUseDbRsp *pRsp) { taosArrayDestroy(pRsp->pVgroupInfos); }

void tFreeSDbHbRsp(SDbHbRsp *pDbRsp) {
  if (NULL == pDbRsp) {
    return;
  }

  if (pDbRsp->useDbRsp) {
    tFreeSUsedbRsp(pDbRsp->useDbRsp);
    taosMemoryFree(pDbRsp->useDbRsp);
  }

  if (pDbRsp->cfgRsp) {
    tFreeSDbCfgRsp(pDbRsp->cfgRsp);
    taosMemoryFree(pDbRsp->cfgRsp);
  }
  if (pDbRsp->pTsmaRsp) {
    tFreeTableTSMAInfoRsp(pDbRsp->pTsmaRsp);
    taosMemoryFree(pDbRsp->pTsmaRsp);
  }
}

void tFreeSDbHbBatchRsp(SDbHbBatchRsp *pRsp) {
  int32_t numOfBatch = taosArrayGetSize(pRsp->pArray);
  for (int32_t i = 0; i < numOfBatch; ++i) {
    SDbHbRsp *pDbRsp = taosArrayGet(pRsp->pArray, i);
    tFreeSDbHbRsp(pDbRsp);
  }

  taosArrayDestroy(pRsp->pArray);
}

int32_t tSerializeSUserAuthBatchRsp(void *buf, int32_t bufLen, SUserAuthBatchRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t numOfBatch = taosArrayGetSize(pRsp->pArray);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfBatch));
  for (int32_t i = 0; i < numOfBatch; ++i) {
    SGetUserAuthRsp *pUserAuthRsp = taosArrayGet(pRsp->pArray, i);
    TAOS_CHECK_EXIT(tSerializeSGetUserAuthRspImpl(&encoder, pUserAuthRsp));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSUserAuthBatchRsp(void *buf, int32_t bufLen, SUserAuthBatchRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t numOfBatch = taosArrayGetSize(pRsp->pArray);
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfBatch));

  pRsp->pArray = taosArrayInit(numOfBatch, sizeof(SGetUserAuthRsp));
  if (pRsp->pArray == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < numOfBatch; ++i) {
    SGetUserAuthRsp rsp = {0};
    TAOS_CHECK_EXIT(tDeserializeSGetUserAuthRspImpl(&decoder, &rsp));
    if (taosArrayPush(pRsp->pArray, &rsp) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSUserAuthBatchRsp(SUserAuthBatchRsp *pRsp) {
  int32_t numOfBatch = taosArrayGetSize(pRsp->pArray);
  for (int32_t i = 0; i < numOfBatch; ++i) {
    SGetUserAuthRsp *pUserAuthRsp = taosArrayGet(pRsp->pArray, i);
    tFreeSGetUserAuthRsp(pUserAuthRsp);
  }

  taosArrayDestroy(pRsp->pArray);
}

int32_t tSerializeSDbCfgReq(void *buf, int32_t bufLen, SDbCfgReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDbCfgReq(void *buf, int32_t bufLen, SDbCfgReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char*    dbStr = NULL;
  uint32_t dbWireLen = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&dbStr, &dbWireLen));
  if (dbWireLen == 0 || dbWireLen > sizeof(pReq->db) || dbStr[dbWireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->db, dbStr, dbWireLen);
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSTrimDbReq(void *buf, int32_t bufLen, STrimDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->maxSpeed));
  ENCODESQL();
  int32_t numOfVgroups = taosArrayGetSize(pReq->vgroupIds);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfVgroups));
  if (numOfVgroups > 0) {
    for (int32_t i = 0; i < numOfVgroups; ++i) {
      int64_t vgid = *(int64_t *)taosArrayGet(pReq->vgroupIds, i);
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, vgid));
    }
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->tw.skey));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->tw.ekey));
  TAOS_CHECK_EXIT(tEncodeU32v(&encoder, pReq->flags));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSTrimDbReq(void *buf, int32_t bufLen, STrimDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->maxSpeed));
  DECODESQL();
  if (!tDecodeIsEnd(&decoder)) {
    int32_t numOfVgroups = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfVgroups));
    if (numOfVgroups > 0) {
      pReq->vgroupIds = taosArrayInit(numOfVgroups, sizeof(int64_t));
      if (NULL == pReq->vgroupIds) {
        TAOS_CHECK_EXIT(terrno);
      }

      for (int32_t i = 0; i < numOfVgroups; ++i) {
        int64_t vgid;
        TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &vgid));
        if (taosArrayPush(pReq->vgroupIds, &vgid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->tw.skey));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->tw.ekey));
    TAOS_CHECK_EXIT(tDecodeU32v(&decoder, &pReq->flags));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVndSetKeepVersionReq(void *buf, int32_t bufLen, SVndSetKeepVersionReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->keepVersion));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVndSetKeepVersionReq(void *buf, int32_t bufLen, SVndSetKeepVersionReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->keepVersion));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSTrimDbReq(STrimDbReq *pReq) {
  FREESQL();
  taosArrayDestroy(pReq->vgroupIds);
  pReq->vgroupIds = NULL;
}

int32_t tSerializeSVTrimDbReq(void *buf, int32_t bufLen, SVTrimDbReq *pReq) {
  return tSerializeSCompactVnodeReq(buf, bufLen, (SCompactVnodeReq *)pReq);
}

int32_t tDeserializeSVTrimDbReq(void *buf, int32_t bufLen, SVTrimDbReq *pReq) {
  return tDeserializeSCompactVnodeReq(buf, bufLen, (SCompactVnodeReq *)pReq);
}

int32_t tSerializeSSsMigrateDbReq(void *buf, int32_t bufLen, SSsMigrateDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSsMigrateDbReq(void *buf, int32_t bufLen, SSsMigrateDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->db, sizeof(pReq->db)));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSSsMigrateDbRsp(void *buf, int32_t bufLen, SSsMigrateDbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->ssMigrateId));
  TAOS_CHECK_EXIT(tEncodeBool(&encoder, pRsp->bAccepted));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSsMigrateDbRsp(void *buf, int32_t bufLen, SSsMigrateDbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->ssMigrateId));
  TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pRsp->bAccepted));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

// Request & Response serialization for TDMT_VND_LIST_SSMIGATE_FILESETS
int32_t tSerializeSListSsMigrateFileSetsReq(void *buf, int32_t bufLen, SListSsMigrateFileSetsReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssMigrateId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSListSsMigrateFileSetsReq(void *buf, int32_t bufLen, SListSsMigrateFileSetsReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssMigrateId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSListSsMigrateFileSetsRsp(void *buf, int32_t bufLen, SListSsMigrateFileSetsRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->ssMigrateId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->vgId));
  int32_t numFs = pRsp->pFileSets ? taosArrayGetSize(pRsp->pFileSets) : 0;
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numFs));
  for (int32_t i = 0; i < numFs; ++i) {
    int32_t *fid = taosArrayGet(pRsp->pFileSets, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, *fid));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSListSsMigrateFileSetsRsp(void *buf, int32_t bufLen, SListSsMigrateFileSetsRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  numFs = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->ssMigrateId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->vgId));

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numFs));
  if (numFs > 0) {
    pRsp->pFileSets = taosArrayInit(numFs, sizeof(int32_t));
    if (pRsp->pFileSets == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  for (int32_t i = 0; i < numFs; ++i) {
    int32_t fid = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &fid));
    if (taosArrayPush(pRsp->pFileSets, &fid) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    taosArrayDestroy(pRsp->pFileSets);
    pRsp->pFileSets = NULL;
  }
  return code;
}

void tFreeSListSsMigrateFileSetsRsp(SListSsMigrateFileSetsRsp *pRsp) {
  if (pRsp->pFileSets) {
    taosArrayDestroy(pRsp->pFileSets);
    pRsp->pFileSets = NULL;
  }
}

// Request & Response serialization for TDMT_VND_SSMIGATE_FILESET
int32_t tSerializeSSsMigrateFileSetReq(void *buf, int32_t bufLen, SSsMigrateFileSetReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssMigrateId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->nodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->fid));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->startTimeSec));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSsMigrateFileSetReq(void *buf, int32_t bufLen, SSsMigrateFileSetReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssMigrateId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->nodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->fid));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->startTimeSec));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSSsMigrateFileSetRsp(void *buf, int32_t bufLen, SSsMigrateFileSetRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->ssMigrateId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->nodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->fid));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSsMigrateFileSetRsp(void *buf, int32_t bufLen, SSsMigrateFileSetRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->ssMigrateId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->nodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->fid));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

// Request and response serialization for TDMT_VND_QUERY_SSMIGRATE_PROGRESS and TDMT_VND_FOLLOWER_SSMIGRATE
int tSerializeSSsMigrateProgress(void *buf, int32_t bufLen, SSsMigrateProgress *pProgress) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pProgress->ssMigrateId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pProgress->nodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pProgress->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pProgress->fid));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pProgress->state));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int tDeserializeSSsMigrateProgress(void *buf, int32_t bufLen, SSsMigrateProgress *pProgress) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pProgress->ssMigrateId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pProgress->nodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pProgress->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pProgress->fid));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pProgress->state));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

// Request for TDMT_MND_KILL_SSMIGRATE
int32_t tSerializeSKillSsMigrateReq(void *buf, int32_t bufLen, SKillSsMigrateReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssMigrateId));
  ENCODESQL();

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKillSsMigrateReq(void *buf, int32_t bufLen, SKillSsMigrateReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssMigrateId));
  DECODESQL();

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSKillSsMigrateReq(SKillSsMigrateReq *pReq) { FREESQL(); }

// Request for TDMT_VND_KILL_SSMIGRATE
int32_t tSerializeSVnodeKillSsMigrateReq(void *buf, int32_t bufLen, SVnodeKillSsMigrateReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssMigrateId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}
int32_t tSerializeSMndSetVgroupKeepVersionReq(void *buf, int32_t bufLen, SMndSetVgroupKeepVersionReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->keepVersion));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVnodeKillSsMigrateReq(void *buf, int32_t bufLen, SVnodeKillSsMigrateReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssMigrateId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSMndSetVgroupKeepVersionReq(void *buf, int32_t bufLen, SMndSetVgroupKeepVersionReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->keepVersion));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVDropTtlTableReq(void *buf, int32_t bufLen, SVDropTtlTableReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->timestampSec));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ttlDropMaxCount));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->nUids));
  for (int32_t i = 0; i < pReq->nUids; ++i) {
    tb_uid_t *pTbUid = taosArrayGet(pReq->pTbUids, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, *pTbUid));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVDropTtlTableReq(void *buf, int32_t bufLen, SVDropTtlTableReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->timestampSec));
  pReq->ttlDropMaxCount = INT32_MAX;
  pReq->nUids = 0;
  pReq->pTbUids = NULL;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ttlDropMaxCount));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->nUids));

    if (pReq->nUids > 0) {
      pReq->pTbUids = taosArrayInit(pReq->nUids, sizeof(tb_uid_t));
      if (pReq->pTbUids == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }

    tb_uid_t tbUid = 0;
    for (int32_t i = 0; i < pReq->nUids; ++i) {
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &tbUid));
      if (taosArrayPush(pReq->pTbUids, &tbUid) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDbCfgRspImpl(SEncoder *encoder, const SDbCfgRsp *pRsp) {
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, pRsp->db));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, pRsp->dbId));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->cfgVersion));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->numOfVgroups));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->numOfStables));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->buffer));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->cacheSize));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->pageSize));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->pages));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->daysPerFile));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->daysToKeep0));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->daysToKeep1));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->daysToKeep2));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->minRows));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->maxRows));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->walFsyncPeriod));
  TAOS_CHECK_RETURN(tEncodeI16(encoder, pRsp->hashPrefix));
  TAOS_CHECK_RETURN(tEncodeI16(encoder, pRsp->hashSuffix));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->walLevel));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->precision));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->compression));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->replications));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->strict));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->cacheLast));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->tsdbPageSize));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->walRetentionPeriod));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->walRollPeriod));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, pRsp->walRetentionSize));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, pRsp->walSegmentSize));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->numOfRetensions));
  for (int32_t i = 0; i < pRsp->numOfRetensions; ++i) {
    SRetention *pRetension = taosArrayGet(pRsp->pRetensions, i);
    TAOS_CHECK_RETURN(tEncodeI64(encoder, pRetension->freq));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, pRetension->keep));
    TAOS_CHECK_RETURN(tEncodeI8(encoder, pRetension->freqUnit));
    TAOS_CHECK_RETURN(tEncodeI8(encoder, pRetension->keepUnit));
  }
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->schemaless));
  TAOS_CHECK_RETURN(tEncodeI16(encoder, pRsp->sstTrigger));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->keepTimeOffset));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->withArbitrator));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->encryptAlgr));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->ssChunkSize));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->ssKeepLocal));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->ssCompact));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->hashMethod));
  TAOS_CHECK_RETURN(tEncodeI32v(encoder, pRsp->compactInterval));
  TAOS_CHECK_RETURN(tEncodeI32v(encoder, pRsp->compactStartTime));
  TAOS_CHECK_RETURN(tEncodeI32v(encoder, pRsp->compactEndTime));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->compactTimeOffset));
  TAOS_CHECK_RETURN(tEncodeU8(encoder, pRsp->flags));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, pRsp->algorithmsId));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->isAudit));
  TAOS_CHECK_RETURN(tEncodeI64v(encoder, pRsp->ownerId));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, pRsp->secureDelete));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, pRsp->cacheShardBits));


  return 0;
}

int32_t tSerializeSDbCfgRsp(void *buf, int32_t bufLen, const SDbCfgRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tSerializeSDbCfgRspImpl(&encoder, pRsp));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDbCfgRspImpl(SDecoder *decoder, SDbCfgRsp *pRsp) {
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, pRsp->db));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &pRsp->dbId));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->cfgVersion));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->numOfVgroups));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->numOfStables));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->buffer));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->cacheSize));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->pageSize));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->pages));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->daysPerFile));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->daysToKeep0));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->daysToKeep1));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->daysToKeep2));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->minRows));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->maxRows));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->walFsyncPeriod));
  TAOS_CHECK_RETURN(tDecodeI16(decoder, &pRsp->hashPrefix));
  TAOS_CHECK_RETURN(tDecodeI16(decoder, &pRsp->hashSuffix));
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->walLevel));
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->precision));
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->compression));
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->replications));
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->strict));
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->cacheLast));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->tsdbPageSize));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->walRetentionPeriod));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->walRollPeriod));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &pRsp->walRetentionSize));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &pRsp->walSegmentSize));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->numOfRetensions));
  if (pRsp->numOfRetensions < 0 || pRsp->numOfRetensions > TSDB_RETENTION_MAX) {
    TAOS_CHECK_RETURN(TSDB_CODE_INVALID_MSG);
  }
  if (pRsp->numOfRetensions > 0) {
    pRsp->pRetensions = taosArrayInit(pRsp->numOfRetensions, sizeof(SRetention));
    if (pRsp->pRetensions == NULL) {
      TAOS_CHECK_RETURN(terrno);
    }
  }

  for (int32_t i = 0; i < pRsp->numOfRetensions; ++i) {
    SRetention rentension = {0};
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &rentension.freq));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &rentension.keep));
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &rentension.freqUnit));
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &rentension.keepUnit));
    if (rentension.freqUnit == 0 || rentension.keepUnit == 0 || strchr("smhdw", rentension.freqUnit) == NULL ||
        strchr("smhdw", rentension.keepUnit) == NULL) {
      return TSDB_CODE_INVALID_MSG;
    }
    if (taosArrayPush(pRsp->pRetensions, &rentension) == NULL) {
      TAOS_CHECK_RETURN(terrno);
    }
  }
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->schemaless));
  TAOS_CHECK_RETURN(tDecodeI16(decoder, &pRsp->sstTrigger));
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->keepTimeOffset));
  } else {
    pRsp->keepTimeOffset = TSDB_DEFAULT_KEEP_TIME_OFFSET;
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->withArbitrator));
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->encryptAlgr));
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->ssChunkSize));
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->ssKeepLocal));
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->ssCompact));
  } else {
    pRsp->withArbitrator = TSDB_DEFAULT_DB_WITH_ARBITRATOR;
    pRsp->encryptAlgr = TSDB_DEFAULT_ENCRYPT_ALGO;
    pRsp->ssChunkSize = TSDB_DEFAULT_SS_CHUNK_SIZE;
    pRsp->ssKeepLocal = TSDB_DEFAULT_SS_KEEP_LOCAL;
    pRsp->ssCompact = TSDB_DEFAULT_SS_COMPACT;
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->hashMethod));
  } else {
    pRsp->hashMethod = 1;  // default value
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI32v(decoder, &pRsp->compactInterval));
    TAOS_CHECK_RETURN(tDecodeI32v(decoder, &pRsp->compactStartTime));
    TAOS_CHECK_RETURN(tDecodeI32v(decoder, &pRsp->compactEndTime));
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->compactTimeOffset));
  } else {
    pRsp->compactInterval = TSDB_DEFAULT_COMPACT_INTERVAL;
    pRsp->compactStartTime = TSDB_DEFAULT_COMPACT_START_TIME;
    pRsp->compactEndTime = TSDB_DEFAULT_COMPACT_END_TIME;
    pRsp->compactTimeOffset = TSDB_DEFAULT_COMPACT_TIME_OFFSET;
  }

  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeU8(decoder, &pRsp->flags));
  } else {
    pRsp->isMount = 0;
    pRsp->allowDrop = TSDB_DEFAULT_DB_ALLOW_DROP;
    pRsp->securityLevel = TSDB_DEFAULT_SECURITY_LEVEL;
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, pRsp->algorithmsId));
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->isAudit));
    TAOS_CHECK_RETURN(tDecodeI64v(decoder, &pRsp->ownerId));
  } else {
    pRsp->algorithmsId[0] = '\0';
    pRsp->isAudit = 0;
    pRsp->ownerId = 0;
  }
  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &pRsp->secureDelete));
  } else {
    pRsp->secureDelete = TSDB_DEFAULT_DB_SECURE_DELETE;
  }

  if (!tDecodeIsEnd(decoder)) {
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &pRsp->cacheShardBits));
  } else {
    pRsp->cacheShardBits = -1;
  }

  return 0;
}

int32_t tDeserializeSDbCfgRsp(void *buf, int32_t bufLen, SDbCfgRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDeserializeSDbCfgRspImpl(&decoder, pRsp));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDbCfgRsp(SDbCfgRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  taosArrayDestroy(pRsp->pRetensions);
}

int32_t tSerializeSUserIndexReq(void *buf, int32_t bufLen, SUserIndexReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->indexFName));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSUserIndexReq(void *buf, int32_t bufLen, SUserIndexReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char    *idxStr = NULL;
  uint32_t idxWireLen = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&idxStr, &idxWireLen));
  if (idxWireLen == 0 || idxWireLen > sizeof(pReq->indexFName) || idxStr[idxWireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->indexFName, idxStr, idxWireLen);
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSUserIndexRsp(void *buf, int32_t bufLen, const SUserIndexRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->tblFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->colName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->indexType));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->indexExts));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSUserIndexRsp(void *buf, int32_t bufLen, SUserIndexRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->tblFName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->colName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->indexType));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->indexExts));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSTableIndexReq(void *buf, int32_t bufLen, STableIndexReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tbFName));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSTableIndexReq(void *buf, int32_t bufLen, STableIndexReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char    *tbStr = NULL;
  uint32_t tbWireLen = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&tbStr, &tbWireLen));
  if (tbWireLen == 0 || tbWireLen > sizeof(pReq->tbFName) || tbStr[tbWireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->tbFName, tbStr, tbWireLen);
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSTableIndexInfo(SEncoder *pEncoder, STableIndexInfo *pInfo) {
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pInfo->intervalUnit));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pInfo->slidingUnit));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pInfo->interval));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pInfo->offset));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pInfo->sliding));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pInfo->dstTbUid));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pInfo->dstVgId));
  TAOS_CHECK_RETURN(tEncodeSEpSet(pEncoder, &pInfo->epSet));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pInfo->expr));
  return 0;
}

int32_t tSerializeSTableIndexRsp(void *buf, int32_t bufLen, const STableIndexRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->tbName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pRsp->suid));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->version));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->indexSize));
  int32_t num = taosArrayGetSize(pRsp->pIndex);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  if (num > 0) {
    for (int32_t i = 0; i < num; ++i) {
      STableIndexInfo *pInfo = (STableIndexInfo *)taosArrayGet(pRsp->pIndex, i);
      TAOS_CHECK_EXIT(tSerializeSTableIndexInfo(&encoder, pInfo));
    }
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

void tFreeSerializeSTableIndexRsp(STableIndexRsp *pRsp) {
  if (pRsp->pIndex != NULL) {
    tFreeSTableIndexRsp(pRsp);
    pRsp->pIndex = NULL;
  }
}

int32_t tDeserializeSTableIndexInfo(SDecoder *pDecoder, STableIndexInfo *pInfo) {
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pInfo->intervalUnit));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pInfo->slidingUnit));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pInfo->interval));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pInfo->offset));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pInfo->sliding));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pInfo->dstTbUid));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pInfo->dstVgId));
  TAOS_CHECK_RETURN(tDecodeSEpSet(pDecoder, &pInfo->epSet));
  TAOS_CHECK_RETURN(tDecodeCStrAlloc(pDecoder, &pInfo->expr));
  return 0;
}

int32_t tDeserializeSTableIndexRsp(void *buf, int32_t bufLen, STableIndexRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->tbName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRsp->suid));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->version));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->indexSize));
  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  if (num > 0) {
    pRsp->pIndex = taosArrayInit(num, sizeof(STableIndexInfo));
    if (NULL == pRsp->pIndex) {
      TAOS_CHECK_EXIT(terrno);
    }
    STableIndexInfo info;
    for (int32_t i = 0; i < num; ++i) {
      TAOS_CHECK_EXIT(tDeserializeSTableIndexInfo(&decoder, &info));
      if (NULL == taosArrayPush(pRsp->pIndex, &info)) {
        taosMemoryFree(info.expr);
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSTableIndexInfo(void *info) {
  if (NULL == info) {
    return;
  }

  STableIndexInfo *pInfo = (STableIndexInfo *)info;

  taosMemoryFree(pInfo->expr);
}

int32_t tSerializeSShowVariablesReq(void *buf, int32_t bufLen, SShowVariablesReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->opType));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->valLen));
  if (pReq->valLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->val, pReq->valLen));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSShowVariablesReq(void *buf, int32_t bufLen, SShowVariablesReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->opType));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->valLen));

  if (pReq->valLen > 0) {
    // valLen + 1 must not wrap in uint32 (valLen == 0xFFFFFFFF would make calloc(0) succeed and
    // turn the copy below into a heap overflow), and the allocation must stay bounded.
    if (pReq->valLen > TSDB_MAX_MSG_SIZE) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    pReq->val = taosMemoryCalloc(1, pReq->valLen + 1);
    if (pReq->val == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    // val is consumed downstream as a NUL-terminated C string (rawStrPatternMatch -> strlen), so
    // the decoded buffer must always carry its terminator. wireLen == 0 must be rejected:
    // tDecodeBinary() then yields a one-past-end pointer when the field is last in the message,
    // and tDecodeCStrToN() would copy one byte past the decoded region (CWE-125). In-tree clients
    // encode wireLen == valLen without a NUL and rely on the calloc zero tail; a NUL-inclusive
    // wireLen == valLen + 1 is accepted only when its last byte is NUL.
    char    *pStr = NULL;
    uint32_t wireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&pStr, &wireLen));
    if (wireLen == 0 || (uint64_t)wireLen > (uint64_t)pReq->valLen + 1 ||
        ((uint64_t)wireLen == (uint64_t)pReq->valLen + 1 && pStr[wireLen - 1] != '\0')) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->val, pStr, wireLen);
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSShowVariablesReq(SShowVariablesReq *pReq) {
  if (NULL != pReq && NULL != pReq->val) {
    taosMemoryFree(pReq->val);
    pReq->val = NULL;
  }
}

int32_t tEncodeSVariablesInfo(SEncoder *pEncoder, SVariablesInfo *pInfo) {
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pInfo->name));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pInfo->value));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pInfo->scope));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pInfo->category));
  return 0;
}

int32_t tDecodeSVariablesInfo(SDecoder *pDecoder, SVariablesInfo *pInfo) {
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pInfo->name));
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pInfo->value));
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pInfo->scope));
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pInfo->category));
  return 0;
}

int32_t tSerializeSShowVariablesRsp(void *buf, int32_t bufLen, SShowVariablesRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  int32_t varNum = taosArrayGetSize(pRsp->variables);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, varNum));
  for (int32_t i = 0; i < varNum; ++i) {
    SVariablesInfo *pInfo = taosArrayGet(pRsp->variables, i);
    TAOS_CHECK_EXIT(tEncodeSVariablesInfo(&encoder, pInfo));
  }

  for (int32_t i = 0; i < varNum; ++i) {
    SVariablesInfo *pInfo = taosArrayGet(pRsp->variables, i);
    TAOS_CHECK_RETURN(tEncodeCStr(&encoder, pInfo->info));
  }

  for (int32_t i = 0; i < varNum; ++i) {
    SVariablesInfo *pInfo = taosArrayGet(pRsp->variables, i);
    if (NULL == pInfo) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pInfo->reboot));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSShowVariablesRsp(void *buf, int32_t bufLen, SShowVariablesRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  int32_t varNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &varNum));
  if (varNum > 0) {
    pRsp->variables = taosArrayInit(varNum, sizeof(SVariablesInfo));
    if (NULL == pRsp->variables) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < varNum; ++i) {
      SVariablesInfo info = {0};
      TAOS_CHECK_EXIT(tDecodeSVariablesInfo(&decoder, &info));
      if (NULL == taosArrayPush(pRsp->variables, &info)) {
        TAOS_CHECK_EXIT(terrno);
      }
    }

    if (!tDecodeIsEnd(&decoder)) {
      for (int32_t i = 0; i < varNum; ++i) {
        SVariablesInfo *pInfo = taosArrayGet(pRsp->variables, i);
        TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pInfo->info));
      }
    }

    if (!tDecodeIsEnd(&decoder)) {
      for (int32_t i = 0; i < varNum; ++i) {
        SVariablesInfo *pInfo = taosArrayGet(pRsp->variables, i);
        if (NULL == pInfo) {
          TAOS_CHECK_EXIT(terrno);
        }
        TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pInfo->reboot));
      }
    }
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSShowVariablesRsp(SShowVariablesRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  taosArrayDestroy(pRsp->variables);
}

int32_t tSerializeSShowReq(void *buf, int32_t bufLen, SShowReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->payloadLen));
  if (pReq->payloadLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->payload, pReq->payloadLen));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

void tFreeSShowReq(SShowReq *pReq) { taosMemoryFreeClear(pReq->payload); }

int32_t tSerializeSRetrieveTableReq(void *buf, int32_t bufLen, SRetrieveTableReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  code = tValidateSRetrieveTableReq(pReq);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->showId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tb));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->filterTb));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->compactId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->withFull));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->xnodeDsnOutputMode));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->xnodeRetrieveFilterType));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->xnodeRetrieveFilterValue));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->colMaskSet));
  if (pReq->colMaskSet) {
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->colMask, sizeof(pReq->colMask)));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSRetrieveTableReq(void *buf, int32_t bufLen, SRetrieveTableReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  if (pReq == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->showId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->tb));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->filterTb));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->compactId));
  } else {
    pReq->compactId = -1;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, (int8_t *)&pReq->withFull));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  }
  // Appended fields: tolerate absence so that senders from before these fields existed stay
  // decodable during a rolling upgrade. Consumers validate the values via tValidateSRetrieveTableReq.
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->xnodeDsnOutputMode));
  } else {
    pReq->xnodeDsnOutputMode = XNODE_DSN_OUTPUT_DEFAULT;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->xnodeRetrieveFilterType));
  } else {
    pReq->xnodeRetrieveFilterType = XNODE_RETRIEVE_FILTER_NONE;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->xnodeRetrieveFilterValue));
  } else {
    pReq->xnodeRetrieveFilterValue = 0;
  }
  pReq->colMaskSet = 0;
  (void)memset(pReq->colMask, 0, sizeof(pReq->colMask));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->colMaskSet));
    if (pReq->colMaskSet) {
      TAOS_CHECK_EXIT(tDecodeBinaryTo(&decoder, pReq->colMask, sizeof(pReq->colMask)));
    }
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

enum { TMSG_TABLE_META_REFERENCE_MARKER = 0x52454631 };

static int32_t tEncodeSTableMetaRsp(SEncoder *pEncoder, STableMetaRsp *pRsp) {
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRsp->tbName));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRsp->stbName));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRsp->dbFName));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->dbId));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->numOfTags));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->numOfColumns));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->precision));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->tableType));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->sversion));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->tversion));
  TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pRsp->suid));
  TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pRsp->tuid));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->vgId));
  for (int32_t i = 0; i < pRsp->numOfColumns + pRsp->numOfTags; ++i) {
    SSchema *pSchema = &pRsp->pSchemas[i];
    TAOS_CHECK_RETURN(tEncodeSSchema(pEncoder, pSchema));
  }

  if (withExtSchema(pRsp->tableType)) {
    for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
      SSchemaExt *pSchemaExt = &pRsp->pSchemaExt[i];
      TAOS_CHECK_RETURN(tEncodeSSchemaExt(pEncoder, pSchemaExt));
    }
  }

  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->virtualStb));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->numOfColRefs));
  if (hasColRef(pRsp->tableType)) {
    for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
      SColRef *pColRef = &pRsp->pColRefs[i];
      TAOS_CHECK_RETURN(tEncodeSColRef(pEncoder, pColRef));
    }
  }
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->rversion));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->ownerId));
  TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pRsp->flag));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->secureDelete));

  // Encode tag references (new field)
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->numOfTagRefs));
  if (hasTagRef(pRsp->tableType) && pRsp->numOfTagRefs > 0) {
    for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
      SColRef *pTagRef = &pRsp->pTagRefs[i];
      TAOS_CHECK_RETURN(tEncodeSColRef(pEncoder, pTagRef));
    }
  }

  // Encode series
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->numOfSeries));
  if (pRsp->numOfSeries > 0) {
    for (int32_t i = 0; i < pRsp->numOfSeries; ++i) {
      SSeriesEntry *p = &pRsp->pSeries[i];
      TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, p->alias));
      TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, p->sourceName));
      TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, p->dbName));
      TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, p->measurementName));
      TAOS_CHECK_RETURN(tEncodeI32(pEncoder, p->tagCondLen));
      if (p->tagCondLen > 0) {
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, p->tagCondJson));
      }
    }
  }

  // Encode hasInheritors (VST inheritance)
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->hasInheritors));

  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->numOfColRefs));
  if (hasColRef(pRsp->tableType) && pRsp->numOfColRefs > 0) {
    for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
      TAOS_CHECK_RETURN(tEncodeSColRefExt(pEncoder, &pRsp->pColRefs[i]));
    }
  }
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pRsp->numOfTagRefs));
  if (hasColRef(pRsp->tableType) && pRsp->numOfTagRefs > 0) {
    for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
      TAOS_CHECK_RETURN(tEncodeSColRefExt(pEncoder, &pRsp->pTagRefs[i]));
    }
  }
  if (hasColRef(pRsp->tableType)) {
    TAOS_CHECK_RETURN(tEncodeSColRefFilterConds(pEncoder, pRsp->pColRefs, pRsp->numOfColRefs));
  }

  if (hasColRef(pRsp->tableType)) {
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, TMSG_TABLE_META_REFERENCE_MARKER));
    TAOS_CHECK_RETURN(tEncodeVtableReferenceExt(pEncoder, &pRsp->referenceExt));
  }
  // RECORD_RECV_TIME, appended last for compatibility; virtual tables (normal, child and super)
  // do not support the feature, so they do not carry it
  if (!hasColRef(pRsp->tableType) && !pRsp->virtualStb) {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->recordRecvTime));
  }
  return 0;
}

typedef struct {
  const uint8_t *p;
  const uint8_t *end;
} STableMetaFrameCursor;

static int32_t tableMetaScanFixed(STableMetaFrameCursor *pCursor, size_t size, const uint8_t **ppValue) {
  if (size > (size_t)(pCursor->end - pCursor->p)) return TSDB_CODE_INVALID_MSG;
  if (ppValue != NULL) *ppValue = pCursor->p;
  pCursor->p += size;
  return TSDB_CODE_SUCCESS;
}

static int32_t tableMetaScanI32(STableMetaFrameCursor *pCursor, int32_t *pValue) {
  const uint8_t *p = NULL;
  TAOS_CHECK_RETURN(tableMetaScanFixed(pCursor, sizeof(*pValue), &p));
  memcpy(pValue, p, sizeof(*pValue));
  return TSDB_CODE_SUCCESS;
}

static int32_t tableMetaScanVarint(STableMetaFrameCursor *pCursor, int32_t bits, uint32_t *pValue) {
  const int32_t maxWidth = bits == 16 ? 3 : 5;
  uint32_t      value = 0;
  int32_t       width = 0;

  for (; width < maxWidth; ++width) {
    if (pCursor->p == pCursor->end) return TSDB_CODE_INVALID_MSG;
    const uint8_t byte = *pCursor->p++;
    const uint8_t payload = byte & 0x7f;
    if (width == maxWidth - 1 && payload > (bits == 16 ? 0x03 : 0x0f)) return TSDB_CODE_INVALID_MSG;
    value |= (uint32_t)payload << (7 * width);
    if ((byte & 0x80) == 0) {
      if (width > 0 && payload == 0) return TSDB_CODE_INVALID_MSG;
      if (pValue != NULL) *pValue = value;
      return TSDB_CODE_SUCCESS;
    }
  }

  return TSDB_CODE_INVALID_MSG;
}

static int32_t tableMetaScanCStr(STableMetaFrameCursor *pCursor, size_t destinationSize, int32_t expectedLen) {
  uint32_t length = 0;
  TAOS_CHECK_RETURN(tableMetaScanVarint(pCursor, 32, &length));
  if (length == 0 || length > destinationSize || length > (uint32_t)(pCursor->end - pCursor->p)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (expectedLen >= 0 && (uint32_t)expectedLen != length) return TSDB_CODE_INVALID_MSG;
  if (pCursor->p[length - 1] != '\0' || memchr(pCursor->p, '\0', length - 1) != NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  pCursor->p += length;
  return TSDB_CODE_SUCCESS;
}

static int32_t tableMetaScanColRefs(STableMetaFrameCursor *pCursor, int32_t count, bool *pHasRefs) {
  for (int32_t i = 0; i < count; ++i) {
    const uint8_t *pHasRef = NULL;
    TAOS_CHECK_RETURN(tableMetaScanFixed(pCursor, sizeof(int8_t), &pHasRef));
    TAOS_CHECK_RETURN(tableMetaScanFixed(pCursor, sizeof(int16_t), NULL));
    if (*pHasRef > 1) return TSDB_CODE_INVALID_MSG;
    if (pHasRefs != NULL) pHasRefs[i] = *pHasRef == 1;
    if (*pHasRef == 1) {
      TAOS_CHECK_RETURN(tableMetaScanCStr(pCursor, TSDB_DB_NAME_LEN, -1));
      TAOS_CHECK_RETURN(tableMetaScanCStr(pCursor, TSDB_TABLE_NAME_LEN, -1));
      TAOS_CHECK_RETURN(tableMetaScanCStr(pCursor, TSDB_COL_NAME_LEN, -1));
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tableMetaScanColRefCond(STableMetaFrameCursor *pCursor, bool hasRef) {
  int32_t declaredLen = 0;
  TAOS_CHECK_RETURN(tableMetaScanI32(pCursor, &declaredLen));
  if (declaredLen < 0 || declaredLen >= INT32_MAX || declaredLen > TSDB_MAX_MSG_SIZE ||
      (!hasRef && declaredLen > 0)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (declaredLen > 0) {
    uint32_t encodedLen = 0;
    TAOS_CHECK_RETURN(tableMetaScanVarint(pCursor, 32, &encodedLen));
    if (encodedLen != (uint32_t)declaredLen) return TSDB_CODE_INVALID_MSG;
    TAOS_CHECK_RETURN(tableMetaScanFixed(pCursor, encodedLen, NULL));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tableMetaScanColRefExts(STableMetaFrameCursor *pCursor, int32_t count, const bool *pHasRefs) {
  for (int32_t i = 0; i < count; ++i) {
    if (!pHasRefs[i]) continue;
    TAOS_CHECK_RETURN(tableMetaScanFixed(pCursor, sizeof(int8_t), NULL));
    TAOS_CHECK_RETURN(tableMetaScanCStr(pCursor, TSDB_EXT_SOURCE_NAME_LEN, -1));
    TAOS_CHECK_RETURN(tableMetaScanCStr(pCursor, TSDB_EXT_SOURCE_SCHEMA_LEN, -1));
    TAOS_CHECK_RETURN(tableMetaScanColRefCond(pCursor, true));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tableMetaScanFrame(const void *buf, int32_t bufLen) {
  if (buf == NULL || bufLen < (int32_t)sizeof(int32_t) || bufLen > TSDB_MAX_MSG_SIZE) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t frameLen = 0;
  memcpy(&frameLen, buf, sizeof(frameLen));
  if (frameLen < 0 || frameLen != bufLen - (int32_t)sizeof(frameLen)) return TSDB_CODE_INVALID_MSG;

  STableMetaFrameCursor cursor = {
      .p = (const uint8_t *)buf + sizeof(frameLen),
      .end = (const uint8_t *)buf + bufLen,
  };
  TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_TABLE_NAME_LEN, -1));
  TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_TABLE_NAME_LEN, -1));
  TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_DB_FNAME_LEN, -1));
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int64_t), NULL));

  int32_t numOfTags = 0;
  int32_t numOfColumns = 0;
  TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &numOfTags));
  TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &numOfColumns));
  if (numOfTags < 0 || numOfTags > TSDB_MAX_TAGS || numOfColumns < 0 || numOfColumns > TSDB_MAX_COLUMNS ||
      numOfColumns > INT32_MAX - numOfTags) {
    return TSDB_CODE_INVALID_MSG;
  }

  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int8_t), NULL));
  const uint8_t *pTableType = NULL;
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int8_t), &pTableType));
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int32_t) * 2 + sizeof(uint64_t) * 2 + sizeof(int32_t), NULL));

  const int32_t totalCols = numOfColumns + numOfTags;
  const int32_t maxSchemaBytes = TSDB_MAX_BLOB_LEN + BLOBSTR_HEADER_SIZE;
  if ((size_t)totalCols > (size_t)(cursor.end - cursor.p) / 5) return TSDB_CODE_INVALID_MSG;
  for (int32_t i = 0; i < totalCols; ++i) {
    TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int8_t) * 2, NULL));
    uint32_t rawBytes = 0;
    TAOS_CHECK_RETURN(tableMetaScanVarint(&cursor, 32, &rawBytes));
    const int32_t bytes = (int32_t)((rawBytes >> 1) ^ (uint32_t)-(int32_t)(rawBytes & 1));
    if (bytes <= 0 || bytes > maxSchemaBytes) return TSDB_CODE_INVALID_MSG;
    TAOS_CHECK_RETURN(tableMetaScanVarint(&cursor, 16, NULL));
    TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_COL_NAME_LEN, -1));
  }

  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  if (withExtSchema((int8_t)*pTableType)) {
    if ((size_t)numOfColumns > (size_t)(cursor.end - cursor.p) / 9) return TSDB_CODE_INVALID_MSG;
    for (int32_t i = 0; i < numOfColumns; ++i) {
      TAOS_CHECK_RETURN(tableMetaScanVarint(&cursor, 16, NULL));
      TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(uint32_t) + sizeof(int32_t), NULL));
    }
  }

  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  const uint8_t *pVirtualStb = NULL;
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int8_t), &pVirtualStb));
  int32_t numOfColRefs = 0;
  bool    colHasRefs[TSDB_MAX_COLUMNS] = {0};
  TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &numOfColRefs));
  if (numOfColRefs < 0 || numOfColRefs > numOfColumns) return TSDB_CODE_INVALID_MSG;
  if (hasColRef((int8_t)*pTableType)) {
    TAOS_CHECK_RETURN(tableMetaScanColRefs(&cursor, numOfColRefs, colHasRefs));
  }

  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int32_t), NULL));
  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int64_t), NULL));
  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(uint8_t), NULL));
  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int8_t), NULL));

  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  int32_t numOfTagRefs = 0;
  TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &numOfTagRefs));
  const bool   tableHasTagRefs = hasTagRef((int8_t)*pTableType);
  const size_t minEncodedColRefSize = sizeof(int8_t) + sizeof(int16_t);
  if (numOfTagRefs < 0 ||
      (tableHasTagRefs &&
       (numOfTagRefs > INT16_MAX || (size_t)numOfTagRefs > (size_t)(cursor.end - cursor.p) / minEncodedColRefSize)) ||
      (!tableHasTagRefs && numOfTagRefs > numOfTags)) {
    return TSDB_CODE_INVALID_MSG;
  }
  const STableMetaFrameCursor tagRefsCursor = cursor;
  if (tableHasTagRefs) {
    TAOS_CHECK_RETURN(tableMetaScanColRefs(&cursor, numOfTagRefs, NULL));
  }

  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  int32_t numOfSeries = 0;
  TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &numOfSeries));
  const size_t minEncodedSeriesSize = 4 * 2 + sizeof(int32_t);
  if (numOfSeries < 0 || (size_t)numOfSeries > SIZE_MAX / sizeof(SSeriesEntry) ||
      (size_t)numOfSeries > (size_t)(cursor.end - cursor.p) / minEncodedSeriesSize) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < numOfSeries; ++i) {
    TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_COL_NAME_LEN, -1));
    TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_EXT_SOURCE_NAME_LEN, -1));
    TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_DB_NAME_LEN, -1));
    TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, TSDB_TABLE_NAME_LEN, -1));
    int32_t declaredLen = 0;
    TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &declaredLen));
    if (declaredLen < 0 || declaredLen >= INT32_MAX || declaredLen > TSDB_MAX_MSG_SIZE) {
      return TSDB_CODE_INVALID_MSG;
    }
    if (declaredLen > 0) TAOS_CHECK_RETURN(tableMetaScanCStr(&cursor, (size_t)declaredLen, declaredLen));
  }

  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int8_t), NULL));
  if (cursor.p == cursor.end) return TSDB_CODE_SUCCESS;

  int32_t numOfColExts = 0;
  TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &numOfColExts));
  if (numOfColExts != numOfColRefs) return TSDB_CODE_INVALID_MSG;
  if (hasColRef((int8_t)*pTableType)) {
    TAOS_CHECK_RETURN(tableMetaScanColRefExts(&cursor, numOfColExts, colHasRefs));
  }
  int32_t numOfTagExts = 0;
  TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &numOfTagExts));
  if (numOfTagExts != numOfTagRefs) return TSDB_CODE_INVALID_MSG;
  if (hasColRef((int8_t)*pTableType)) {
    bool *tagHasRefs = NULL;
    if (numOfTagRefs > 0) {
      tagHasRefs = taosMemoryCalloc(numOfTagRefs, sizeof(*tagHasRefs));
      if (tagHasRefs == NULL) return terrno;
    }

    STableMetaFrameCursor tagRefsScanCursor = tagRefsCursor;
    int32_t               code = tableMetaScanColRefs(&tagRefsScanCursor, numOfTagRefs, tagHasRefs);
    if (code == TSDB_CODE_SUCCESS) {
      code = tableMetaScanColRefExts(&cursor, numOfTagExts, tagHasRefs);
    }
    taosMemoryFree(tagHasRefs);
    TAOS_CHECK_RETURN(code);
  }

  if (hasColRef((int8_t)*pTableType) && cursor.p != cursor.end) {
    uint32_t rawCount = 0;
    TAOS_CHECK_RETURN(tableMetaScanVarint(&cursor, 32, &rawCount));
    if (rawCount != (uint32_t)numOfColRefs * 2) return TSDB_CODE_INVALID_MSG;
    for (int32_t i = 0; i < numOfColRefs; ++i) {
      TAOS_CHECK_RETURN(tableMetaScanColRefCond(&cursor, colHasRefs[i]));
    }
  }

  if (hasColRef((int8_t)*pTableType) && cursor.p != cursor.end) {
    int32_t marker = 0;
    TAOS_CHECK_RETURN(tableMetaScanI32(&cursor, &marker));
    if (marker != TMSG_TABLE_META_REFERENCE_MARKER) return TSDB_CODE_INVALID_MSG;
    SDecoder extensionDecoder = {0};
    SVtableReferenceExt ext = {0};
    tDecoderInit(&extensionDecoder, (uint8_t*)cursor.p, (int32_t)(cursor.end - cursor.p));
    int32_t code = tDecodeVtableReferenceExt(&extensionDecoder, &ext);
    bool complete = extensionDecoder.pos == extensionDecoder.size;
    tFreeVtableReferenceExt(&ext);
    tDecoderClear(&extensionDecoder);
    TAOS_CHECK_RETURN(code);
    return complete ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
  }
  // RECORD_RECV_TIME: one trailing int8 appended last for non-virtual tables
  if (!hasColRef((int8_t)*pTableType) && !*pVirtualStb && cursor.p != cursor.end) {
    TAOS_CHECK_RETURN(tableMetaScanFixed(&cursor, sizeof(int8_t), NULL));
  }
  return cursor.p == cursor.end ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
}

// On failure, pRsp may contain allocated members. The caller must free them
// with tFreeSTableMetaRsp; the decoder does not own these allocations.
static int32_t tDecodeSTableMetaRsp(SDecoder *pDecoder, STableMetaRsp *pRsp) {
  memset(&pRsp->referenceExt, 0, sizeof(pRsp->referenceExt));
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pRsp->tbName));
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pRsp->stbName));
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pRsp->dbFName));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pRsp->dbId));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->numOfTags));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->numOfColumns));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->precision));
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->tableType));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->sversion));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->tversion));
  TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pRsp->suid));
  TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pRsp->tuid));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->vgId));

  if (pRsp->numOfColumns < 0 || pRsp->numOfColumns > TSDB_MAX_COLUMNS || pRsp->numOfTags < 0 ||
      pRsp->numOfTags > TSDB_MAX_TAGS ||
      (pRsp->numOfColumns == 0 && (pRsp->tableType != TSDB_CHILD_TABLE || pRsp->numOfTags != 0))) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t totalCols = pRsp->numOfTags + pRsp->numOfColumns;
  if (totalCols > 0) {
    pRsp->pSchemas = taosMemoryMalloc(sizeof(SSchema) * totalCols);
    if (pRsp->pSchemas == NULL) {
      TAOS_CHECK_RETURN(terrno);
    }

    for (int32_t i = 0; i < totalCols; ++i) {
      SSchema *pSchema = &pRsp->pSchemas[i];
      TAOS_CHECK_RETURN(tDecodeSSchema(pDecoder, pSchema));
    }
  } else {
    pRsp->pSchemas = NULL;
  }

  if (!tDecodeIsEnd(pDecoder)) {
    if (withExtSchema(pRsp->tableType) && pRsp->numOfColumns > 0) {
      pRsp->pSchemaExt = taosMemoryMalloc(sizeof(SSchemaExt) * pRsp->numOfColumns);
      if (pRsp->pSchemaExt == NULL) {
        TAOS_CHECK_RETURN(terrno);
      }

      for (int32_t i = 0; i < pRsp->numOfColumns; ++i) {
        SSchemaExt *pSchemaExt = &pRsp->pSchemaExt[i];
        TAOS_CHECK_RETURN(tDecodeSSchemaExt(pDecoder, pSchemaExt));
      }
    } else {
      pRsp->pSchemaExt = NULL;
    }
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->virtualStb));
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->numOfColRefs));
    if (hasColRef(pRsp->tableType) &&
        (pRsp->numOfColRefs < 0 || pRsp->numOfColRefs > pRsp->numOfColumns)) {
      uError("invalid numOfColRefs:%d, numOfColumns:%d in table meta rsp", pRsp->numOfColRefs,
             pRsp->numOfColumns);
      TAOS_CHECK_RETURN(TSDB_CODE_INVALID_MSG);
    }
    if (hasColRef(pRsp->tableType) && pRsp->numOfColRefs > 0) {
      pRsp->pColRefs = taosMemoryCalloc(pRsp->numOfColRefs, sizeof(SColRef));
      if (pRsp->pColRefs == NULL) {
        TAOS_CHECK_RETURN(terrno);
      }

      for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
        SColRef *pColRef = &pRsp->pColRefs[i];
        TAOS_CHECK_RETURN(tDecodeSColRef(pDecoder, pColRef));
      }
    } else {
      pRsp->pColRefs = NULL;
    }
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->rversion));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pRsp->ownerId));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeU8(pDecoder, &pRsp->flag));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->secureDelete));
  } else {
    pRsp->secureDelete = 0;
  }

  // Decode tag references (new field, backward compatible)
  pRsp->numOfTagRefs = 0;
  pRsp->pTagRefs = NULL;
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->numOfTagRefs));
    if (hasTagRef(pRsp->tableType) && pRsp->numOfTagRefs > 0) {
      pRsp->pTagRefs = taosMemoryCalloc(pRsp->numOfTagRefs, sizeof(SColRef));
      if (pRsp->pTagRefs == NULL) {
        TAOS_CHECK_RETURN(terrno);
      }

      for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
        SColRef *pTagRef = &pRsp->pTagRefs[i];
        TAOS_CHECK_RETURN(tDecodeSColRef(pDecoder, pTagRef));
      }
    }
  }

  // Decode series (new field, backward compatible)
  pRsp->numOfSeries = 0;
  pRsp->pSeries = NULL;
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pRsp->numOfSeries));
    if (pRsp->numOfSeries > 0) {
      pRsp->pSeries = taosMemoryCalloc(pRsp->numOfSeries, sizeof(SSeriesEntry));
      if (pRsp->pSeries == NULL) {
        TAOS_CHECK_RETURN(terrno);
      }
      for (int32_t i = 0; i < pRsp->numOfSeries; ++i) {
        SSeriesEntry *p = &pRsp->pSeries[i];
        TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, p->alias));
        TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, p->sourceName));
        TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, p->dbName));
        TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, p->measurementName));
        TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &p->tagCondLen));
        if (p->tagCondLen > 0) {
          p->tagCondJson = taosMemoryMalloc(p->tagCondLen + 1);
          if (p->tagCondJson == NULL) {
            TAOS_CHECK_RETURN(terrno);
          }
          TAOS_CHECK_RETURN(tDecodeCStrToN(pDecoder, p->tagCondJson, p->tagCondLen + 1));
        }
      }
    }
  }

  // Decode hasInheritors (VST inheritance, backward compatible)
  pRsp->hasInheritors = 0;
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->hasInheritors));
  }

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t nColExts = 0;
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &nColExts));
    if (nColExts != pRsp->numOfColRefs) {
      TAOS_CHECK_RETURN(TSDB_CODE_INVALID_MSG);
    }
    if (hasColRef(pRsp->tableType) && pRsp->numOfColRefs > 0) {
      for (int32_t i = 0; i < pRsp->numOfColRefs; ++i) {
        TAOS_CHECK_RETURN(tDecodeSColRefExt(pDecoder, &pRsp->pColRefs[i]));
      }
    }

    int32_t nTagExts = 0;
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &nTagExts));
    if (nTagExts != pRsp->numOfTagRefs) {
      TAOS_CHECK_RETURN(TSDB_CODE_INVALID_MSG);
    }
    if (hasColRef(pRsp->tableType) && pRsp->numOfTagRefs > 0) {
      for (int32_t i = 0; i < pRsp->numOfTagRefs; ++i) {
        TAOS_CHECK_RETURN(tDecodeSColRefExt(pDecoder, &pRsp->pTagRefs[i]));
      }
    }
  }
  if (hasColRef(pRsp->tableType) && !tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeSColRefFilterConds(pDecoder, pRsp->pColRefs, pRsp->numOfColRefs));
  }

  if (hasColRef(pRsp->tableType) && !tDecodeIsEnd(pDecoder)) {
    // Metadata is also embedded without a separate frame in create/alter replies
    // and heartbeat batches. Older replies can continue with an enclosing field.
    int32_t marker = 0;
    if (TD_CODER_REMAIN_CAPACITY(pDecoder) >= sizeof(marker)) {
      memcpy(&marker, TD_CODER_CURRENT(pDecoder), sizeof(marker));
    }
    if (marker == TMSG_TABLE_META_REFERENCE_MARKER) {
      TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &marker));
      TAOS_CHECK_RETURN(tDecodeVtableReferenceExt(pDecoder, &pRsp->referenceExt));
    }
  }
  if (!tDecodeIsEnd(pDecoder) && !hasColRef(pRsp->tableType) && !pRsp->virtualStb) {
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pRsp->recordRecvTime));
  } else {
    pRsp->recordRecvTime = 0;
  }
  return 0;
}

int32_t tSerializeSTableMetaRsp(void *buf, int32_t bufLen, STableMetaRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeSTableMetaRsp(&encoder, pRsp));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tSerializeSSTbHbRsp(void *buf, int32_t bufLen, SSTbHbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t numOfMeta = taosArrayGetSize(pRsp->pMetaRsp);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfMeta));
  for (int32_t i = 0; i < numOfMeta; ++i) {
    STableMetaRsp *pMetaRsp = taosArrayGet(pRsp->pMetaRsp, i);
    TAOS_CHECK_EXIT(tEncodeSTableMetaRsp(&encoder, pMetaRsp));
  }

  int32_t numOfIndex = taosArrayGetSize(pRsp->pIndexRsp);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfIndex));
  for (int32_t i = 0; i < numOfIndex; ++i) {
    STableIndexRsp *pIndexRsp = taosArrayGet(pRsp->pIndexRsp, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pIndexRsp->tbName));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pIndexRsp->dbFName));
    TAOS_CHECK_EXIT(tEncodeU64(&encoder, pIndexRsp->suid));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pIndexRsp->version));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pIndexRsp->indexSize));
    int32_t num = taosArrayGetSize(pIndexRsp->pIndex);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
    for (int32_t j = 0; j < num; ++j) {
      STableIndexInfo *pInfo = (STableIndexInfo *)taosArrayGet(pIndexRsp->pIndex, j);
      TAOS_CHECK_EXIT(tSerializeSTableIndexInfo(&encoder, pInfo));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSTableMetaRsp(void *buf, int32_t bufLen, STableMetaRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  TAOS_CHECK_EXIT(tableMetaScanFrame(buf, bufLen));
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeSTableMetaRsp(&decoder, pRsp));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSSTbHbRsp(void *buf, int32_t bufLen, SSTbHbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t numOfMeta = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfMeta));
  pRsp->pMetaRsp = taosArrayInit(numOfMeta, sizeof(STableMetaRsp));
  if (pRsp->pMetaRsp == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < numOfMeta; ++i) {
    STableMetaRsp tableMetaRsp = {0};
    code = tDecodeSTableMetaRsp(&decoder, &tableMetaRsp);
    if (code != 0) {
      tFreeSTableMetaRsp(&tableMetaRsp);
      goto _exit;
    }
    if (taosArrayPush(pRsp->pMetaRsp, &tableMetaRsp) == NULL) {
      tFreeSTableMetaRsp(&tableMetaRsp);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  int32_t numOfIndex = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfIndex));

  pRsp->pIndexRsp = taosArrayInit(numOfIndex, sizeof(STableIndexRsp));
  if (pRsp->pIndexRsp == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < numOfIndex; ++i) {
    STableIndexRsp tableIndexRsp = {0};
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, tableIndexRsp.tbName));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, tableIndexRsp.dbFName));
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &tableIndexRsp.suid));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &tableIndexRsp.version));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &tableIndexRsp.indexSize));
    int32_t num = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
    if (num > 0) {
      tableIndexRsp.pIndex = taosArrayInit(num, sizeof(STableIndexInfo));
      if (NULL == tableIndexRsp.pIndex) {
        TAOS_CHECK_EXIT(terrno);
      }
      STableIndexInfo info;
      for (int32_t j = 0; j < num; ++j) {
        TAOS_CHECK_EXIT(tDeserializeSTableIndexInfo(&decoder, &info));
        if (NULL == taosArrayPush(tableIndexRsp.pIndex, &info)) {
          taosMemoryFree(info.expr);
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
    if (taosArrayPush(pRsp->pIndexRsp, &tableIndexRsp) == NULL) {
      taosArrayDestroyEx(tableIndexRsp.pIndex, tFreeSTableIndexInfo);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSTableMetaRsp(void *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  STableMetaRsp *p = (STableMetaRsp *)pRsp;
  tFreeVtableReferenceExt(&p->referenceExt);
  taosMemoryFreeClear(p->pSchemas);
  taosMemoryFreeClear(p->pSchemaExt);
  tFreeSColRefArray(p->pColRefs, p->numOfColRefs);
  taosMemoryFreeClear(p->pColRefs);
  tFreeSColRefArray(p->pTagRefs, p->numOfTagRefs);
  taosMemoryFreeClear(p->pTagRefs);
  if (p->pSeries) {
    for (int32_t i = 0; i < p->numOfSeries; i++) {
      taosMemoryFreeClear(p->pSeries[i].tagCondJson);
    }
    taosMemoryFreeClear(p->pSeries);
  }
}

void tFreeSTableIndexRsp(void *info) {
  if (NULL == info) {
    return;
  }

  STableIndexRsp *pInfo = (STableIndexRsp *)info;

  taosArrayDestroyEx(pInfo->pIndex, tFreeSTableIndexInfo);
}

void tFreeSSTbHbRsp(SSTbHbRsp *pRsp) {
  int32_t numOfMeta = taosArrayGetSize(pRsp->pMetaRsp);
  for (int32_t i = 0; i < numOfMeta; ++i) {
    STableMetaRsp *pMetaRsp = taosArrayGet(pRsp->pMetaRsp, i);
    tFreeSTableMetaRsp(pMetaRsp);
  }

  taosArrayDestroy(pRsp->pMetaRsp);

  int32_t numOfIndex = taosArrayGetSize(pRsp->pIndexRsp);
  for (int32_t i = 0; i < numOfIndex; ++i) {
    STableIndexRsp *pIndexRsp = taosArrayGet(pRsp->pIndexRsp, i);
    tFreeSTableIndexRsp(pIndexRsp);
  }

  taosArrayDestroy(pRsp->pIndexRsp);
}

int32_t tSerializeSTableInfoReq(void *buf, int32_t bufLen, STableInfoReq *pReq) {
  int32_t headLen = sizeof(SMsgHead);
  int32_t code = 0;
  int32_t lino;
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->tbName));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->option));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->autoCreateCtb));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSTableInfoReq(void *buf, int32_t bufLen, STableInfoReq *pReq) {
  int32_t   headLen = sizeof(SMsgHead);
  if (buf == NULL || bufLen < headLen) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t   code = 0;
  int32_t   lino;
  SMsgHead *pHead = buf;
  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->tbName));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU8(&decoder, &pReq->option));
  } else {
    pReq->option = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU8(&decoder, &pReq->autoCreateCtb));
  } else {
    pReq->autoCreateCtb = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMDropTopicReq(void *buf, int32_t bufLen, SMDropTopicReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  ENCODESQL();
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropTopicReq(void *buf, int32_t bufLen, SMDropTopicReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  DECODESQL();
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMDropTopicReq(SMDropTopicReq *pReq) { FREESQL(); }

int32_t tSerializeSMReloadTopicReq(void *buf, int32_t bufLen, SMReloadTopicReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  ENCODESQL();

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMReloadTopicReq(void *buf, int32_t bufLen, SMReloadTopicReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMReloadTopicReq(SMReloadTopicReq *pReq) { FREESQL(); }

int32_t tSerializeSMDropCgroupReq(void *buf, int32_t bufLen, SMDropCgroupReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->topic));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->cgroup));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropCgroupReq(void *buf, int32_t bufLen, SMDropCgroupReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // topic/cgroup are fixed-size arrays that mndProcessDropCgroupReq() uses as NUL-terminated C
  // strings (snprintf("%s%s%s", cgroup, ":", topic), then mError/mInfo and strcmp() once the
  // subscription is resolved), so each wire payload must carry its NUL terminator; otherwise that
  // walk runs past the end of the struct (CWE-125). wireLen == 0 is rejected as well:
  // tDecodeBinary() then yields a one-past-end pointer that must not be dereferenced.
  {
    char    *topicStr = NULL;
    uint32_t topicWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&topicStr, &topicWireLen));
    if (topicWireLen == 0 || topicWireLen > sizeof(pReq->topic) || topicStr[topicWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->topic, topicStr, topicWireLen);
  }
  {
    char    *cgroupStr = NULL;
    uint32_t cgroupWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&cgroupStr, &cgroupWireLen));
    if (cgroupWireLen == 0 || cgroupWireLen > sizeof(pReq->cgroup) || cgroupStr[cgroupWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->cgroup, cgroupStr, cgroupWireLen);
  }
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSCMCreateTopicReq(void *buf, int32_t bufLen, const SCMCreateTopicReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igExists));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->subType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->withMeta));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->subDbName));
  if (TOPIC_SUB_TYPE__DB == pReq->subType) {
  } else {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->subStbName));
    if (pReq->ast && strlen(pReq->ast) > 0) {
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, strlen(pReq->ast)));
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->ast));
    } else {
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, 0));
    }
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, strlen(pReq->sql)));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->sql));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->reload));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

static int32_t tDecodeSubscribeI32(SDecoder *decoder, int32_t *value) {
  uint8_t *data = NULL;
  TAOS_CHECK_RETURN(tDecodeBinaryWithSize(decoder, sizeof(*value), &data));
  if (taosDecodeFixedI32(data, value) != data + sizeof(*value)) {
    return TSDB_CODE_INVALID_MSG;
  }
  return 0;
}

static int32_t tDecodeSubscribeString(SDecoder *decoder, char *value, uint32_t capacity) {
  uint64_t length = 0;
  for (int32_t index = 0; index < 10; ++index) {
    uint8_t byte = 0;
    TAOS_CHECK_RETURN(tDecodeU8(decoder, &byte));
    if (index == 9 && byte > 1) {
      return TSDB_CODE_INVALID_MSG;
    }
    length |= (uint64_t)(byte & 0x7f) << (7 * index);
    if ((byte & 0x80) == 0) {
      if (length >= capacity || length > decoder->size - decoder->pos) {
        return TSDB_CODE_INVALID_MSG;
      }
      TAOS_CHECK_RETURN(tDecodeFixed(decoder, value, (uint32_t)length));
      value[length] = '\0';
      return 0;
    }
  }
  return TSDB_CODE_INVALID_MSG;
}

int32_t tDeserializeSCMSubscribeReq(void *buf, SCMSubscribeReq *pReq, int32_t len) {
  if (pReq == NULL || buf == NULL || len <= 0) {
    uError("TMQ subscribe decode rejected invalid arguments, payload length:%d", len);
    return TSDB_CODE_INVALID_MSG;
  }

  enum { MAX_SUBSCRIBE_TOPICS = 10000, SUBSCRIBE_OPTION_BYTES = 9 };
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  int32_t  topicNum = 0;
  uint8_t *consumerId = NULL;
  pReq->topicNames = NULL;
  tDecoderInit(&decoder, buf, len);

  TAOS_CHECK_EXIT(tDecodeBinaryWithSize(&decoder, sizeof(pReq->consumerId), &consumerId));
  if (taosDecodeFixedI64(consumerId, &pReq->consumerId) != consumerId + sizeof(pReq->consumerId)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeSubscribeString(&decoder, pReq->cgroup, sizeof(pReq->cgroup)));
  TAOS_CHECK_EXIT(tDecodeSubscribeString(&decoder, pReq->clientId, sizeof(pReq->clientId)));
  TAOS_CHECK_EXIT(tDecodeSubscribeI32(&decoder, &topicNum));
  if (topicNum < 0 || topicNum > MAX_SUBSCRIBE_TOPICS ||
      decoder.size - decoder.pos < SUBSCRIBE_OPTION_BYTES ||
      topicNum > decoder.size - decoder.pos - SUBSCRIBE_OPTION_BYTES) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  pReq->topicNames = taosArrayInit(topicNum, sizeof(char *));
  if (pReq->topicNames == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t index = 0; index < topicNum; ++index) {
    char topic[TSDB_TOPIC_FNAME_LEN] = {0};
    TAOS_CHECK_EXIT(tDecodeSubscribeString(&decoder, topic, sizeof(topic)));
    char *name = taosStrdup(topic);
    if (name == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    if (taosArrayPush(pReq->topicNames, &name) == NULL) {
      taosMemoryFree(name);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->withTbName));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->autoCommit));
  TAOS_CHECK_EXIT(tDecodeSubscribeI32(&decoder, &pReq->autoCommitInterval));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->resetOffsetCfg));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enableReplay));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enableBatchMeta));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeSubscribeI32(&decoder, &pReq->sessionTimeoutMs));
    TAOS_CHECK_EXIT(tDecodeSubscribeI32(&decoder, &pReq->maxPollIntervalMs));
    TAOS_CHECK_EXIT(tDecodeSubscribeString(&decoder, pReq->user, sizeof(pReq->user)));
    TAOS_CHECK_EXIT(tDecodeSubscribeString(&decoder, pReq->fqdn, sizeof(pReq->fqdn)));
  } else {
    pReq->sessionTimeoutMs = DEFAULT_SESSION_TIMEOUT;
    pReq->maxPollIntervalMs = DEFAULT_MAX_POLL_INTERVAL;
    pReq->user[0] = '\0';
    pReq->fqdn[0] = '\0';
  }

_exit:
  if (code != 0) {
    uError("TMQ subscribe decode failed, payload length:%d, offset:%u, topics:%d, code:0x%x(%s)",
           len, decoder.pos, topicNum, code, tstrerror(code));
    taosArrayDestroyP(pReq->topicNames, NULL);
    pReq->topicNames = NULL;
  } else {
    uDebug("TMQ subscribe decoded, payload length:%d, topics:%d", len, topicNum);
  }
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSCMCreateTopicReq(void *buf, int32_t bufLen, SCMCreateTopicReq *pReq) {
  int32_t  sqlLen = 0;
  int32_t  astLen = 0;
  int32_t  code = 0;
  int32_t  lino;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igExists));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->subType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->withMeta));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->subDbName));
  if (TOPIC_SUB_TYPE__DB == pReq->subType) {
  } else {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->subStbName));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &astLen));
    if (astLen > 0) {
      pReq->ast = taosMemoryCalloc(1, astLen + 1);
      if (pReq->ast == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->ast, astLen + 1));
      // tDecodeCStrToN() accepts a wire string whose declared length fills the destination
      // exactly without requiring a terminating NUL, but processAst() later parses ast as a
      // C string. Reject any frame whose ast is not terminated inside the allocation.
      if (memchr(pReq->ast, '\0', (size_t)astLen + 1) == NULL) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
    }
  }
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &sqlLen));
  if (sqlLen > 0) {
    pReq->sql = taosMemoryCalloc(1, sqlLen + 1);
    if (pReq->sql == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->sql, sqlLen + 1));
    // tDecodeCStrToN() accepts a wire string whose declared length fills the destination
    // exactly without requiring a terminating NUL, but mndProcessCreateTopicReq() and
    // mndCreateTopic() hand sql to %s formatting and to strlen()/taosStrdup(). Reject any
    // frame whose sql is not terminated inside the allocation.
    if (memchr(pReq->sql, '\0', (size_t)sqlLen + 1) == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->reload));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCMCreateTopicReq(SCMCreateTopicReq *pReq) {
  taosMemoryFreeClear(pReq->sql);
  if (TOPIC_SUB_TYPE__DB != pReq->subType) {
    taosMemoryFreeClear(pReq->ast);
  }
}

int32_t tSerializeSConnectReq(void *buf, int32_t bufLen, SConnectReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->connType));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pid));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->app));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeCStrWithLen(&encoder, pReq->passwd, TSDB_PASSWORD_LEN));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->startTime));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->sVer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->totpCode));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->token));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->connectTime));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->signature, sizeof(pReq->signature)));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->saslToken));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSConnectReq(void *buf, int32_t bufLen, SConnectReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->connType));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pid));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->app));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->passwd));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->startTime));
  // Check the client version from version 3.0.3.0
  if (tDecodeIsEnd(&decoder)) {
    tDecoderClear(&decoder);
    TAOS_CHECK_EXIT(TSDB_CODE_VERSION_NOT_COMPATIBLE);
  }
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->sVer));
  // Check the client version from version 3.4.0.0
  if (tDecodeIsEnd(&decoder)) {
    tDecoderClear(&decoder);
    TAOS_CHECK_EXIT(TSDB_CODE_VERSION_NOT_COMPATIBLE);
  }
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->totpCode));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->token));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->connectTime));
  TAOS_CHECK_EXIT(tDecodeBinaryTo(&decoder, pReq->signature, sizeof(pReq->signature)));
  // SASL one-time token (optional trailing field; absent from older clients)
  // pReq->saslToken is a fixed-size array used as a NUL-terminated C string downstream, so the
  // wire payload must carry its NUL terminator. wireLen == 0 must be rejected as well: for an
  // empty encoding tDecodeBinary() yields a one-past-end pointer when the field is last in the
  // message, and tDecodeCStrToN() would read one byte past the decoded region (CWE-125).
  if (!tDecodeIsEnd(&decoder)) {
    char    *saslStr = NULL;
    uint32_t saslWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&saslStr, &saslWireLen));
    if (saslWireLen == 0 || saslWireLen > sizeof(pReq->saslToken) || saslStr[saslWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->saslToken, saslStr, saslWireLen);
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSSaslStepReq(void *buf, int32_t bufLen, SSaslStepReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mech));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->authId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->sVer));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->data, pReq->dataLen));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSaslStepReq(void *buf, int32_t bufLen, SSaslStepReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  uint64_t len = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->mech));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->authId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->sVer));
  TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&pReq->data, &len));
  pReq->dataLen = (int32_t)len;
  // The payload is fed to gsasl_step64(), which treats it as a NUL-terminated base64 C string. The
  // wire bytes are attacker-controlled and tDecodeBinaryAlloc allocates exactly `len` bytes with no
  // terminator, so append one defensively to prevent a read past the allocation.
  if (pReq->data != NULL) {
    uint8_t *pNulTerm = taosMemoryRealloc(pReq->data, len + 1);
    if (pNulTerm == NULL) TAOS_CHECK_EXIT(terrno);
    pNulTerm[len] = 0;
    pReq->data = pNulTerm;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSSaslStepReq(SSaslStepReq *pReq) {
  if (pReq == NULL) return;
  taosMemoryFreeClear(pReq->data);
}

int32_t tSerializeSSaslStepRsp(void *buf, int32_t bufLen, SSaslStepRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->authId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->done));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pRsp->data, pRsp->dataLen));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->authToken));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSaslStepRsp(void *buf, int32_t bufLen, SSaslStepRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  uint64_t len = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->authId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->done));
  TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&pRsp->data, &len));
  pRsp->dataLen = (int32_t)len;
  // Consumed by gsasl_step64()/taosStrdup() as a NUL-terminated C string; the peer-supplied bytes are
  // not guaranteed to end in NUL, so append one to prevent a read past the exact-size allocation.
  if (pRsp->data != NULL) {
    uint8_t *pNulTerm = taosMemoryRealloc(pRsp->data, len + 1);
    if (pNulTerm == NULL) TAOS_CHECK_EXIT(terrno);
    pNulTerm[len] = 0;
    pRsp->data = pNulTerm;
  }
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->authToken));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSSaslStepRsp(SSaslStepRsp *pRsp) {
  if (pRsp == NULL) return;
  taosMemoryFreeClear(pRsp->data);
}

static void tCalculateConnectReqSignature(const SConnectReq *pReq, char *signature) {
  char buf[2048];
  int  n = snprintf(buf, sizeof(buf), "%d|%d|%d|%s|%s|%s|%s|%" PRId64 "|%" PRId64 "|%s|%s", pReq->connType, pReq->pid,
                    pReq->totpCode, pReq->app, pReq->db, pReq->user, pReq->token, pReq->startTime, pReq->connectTime,
                    pReq->sVer, td_edition_signature_salt);
  tSHA1(signature, buf, n);
}

void tSignConnectReq(SConnectReq *pReq) { tCalculateConnectReqSignature(pReq, pReq->signature); }

int32_t tVerifyConnectReqSignature(const SConnectReq *pReq) {
  int64_t timeDiff = taosGetTimestampMs() - pReq->connectTime;
  if (timeDiff < 0) {
    timeDiff = -timeDiff;
  }
  if (timeDiff > 10 * 60 * 1000) {
    return TSDB_CODE_INVALID_MSG;
  }
  char expectedSig[sizeof(pReq->signature)] = {0};
  tCalculateConnectReqSignature(pReq, expectedSig);
  if (memcmp(expectedSig, pReq->signature, sizeof(pReq->signature)) != 0) {
    return TSDB_CODE_INVALID_SIGNATURE;
  }
  return 0;
}

int32_t tSerializeSConnectRsp(void *buf, int32_t bufLen, SConnectRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->acctId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->clusterId));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pRsp->connId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->dnodeNum));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->superUser));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->sysInfo));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->connType));
  TAOS_CHECK_EXIT(tEncodeSEpSet(&encoder, &pRsp->epSet));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->svrTimestamp));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->sVer));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->sDetailVer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->passVer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->authVer));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->whiteListVer));
  TAOS_CHECK_EXIT(tSerializeSMonitorParas(&encoder, &pRsp->monitorParas));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->enableAuditDelete));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->enableAuditSelect));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->enableAuditInsert));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->auditLevel));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->timeWhiteListVer));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->tokenName));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->userId));
  TAOS_CHECK_EXIT(tEncodeU32v(&encoder, pRsp->flags));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSConnectRsp(void *buf, int32_t bufLen, SConnectRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->acctId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->clusterId));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pRsp->connId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->dnodeNum));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->superUser));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->sysInfo));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->connType));
  TAOS_CHECK_EXIT(tDecodeSEpSet(&decoder, &pRsp->epSet));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->svrTimestamp));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->sVer));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->sDetailVer));

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->passVer));
  } else {
    pRsp->passVer = 0;
  }
  // since 3.0.7.0
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->authVer));
  } else {
    pRsp->authVer = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->whiteListVer));
  } else {
    pRsp->whiteListVer = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDeserializeSMonitorParas(&decoder, &pRsp->monitorParas));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->enableAuditDelete));
  } else {
    pRsp->enableAuditDelete = 0;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->enableAuditSelect));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->enableAuditInsert));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->auditLevel));

    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->timeWhiteListVer));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->user));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->tokenName));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->userId));
  } else {
    pRsp->enableAuditSelect = 0;
    pRsp->enableAuditInsert = 0;
    pRsp->auditLevel = 0;
    pRsp->timeWhiteListVer = 0;
    pRsp->user[0] = 0;
    pRsp->tokenName[0] = 0;
    pRsp->userId = 0;
  }

  if(!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU32v(&decoder, &pRsp->flags));
  } else {
    pRsp->flags = 0;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMTimerMsg(void *buf, int32_t bufLen, SMTimerReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->reserved));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tSerializeDropOrphanTaskMsg(void *buf, int32_t bufLen, SMStreamDropOrphanMsg *pMsg) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t size = taosArrayGetSize(pMsg->pList);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, size));

  for (int32_t i = 0; i < size; i++) {
    SOrphanTask *pTask = taosArrayGet(pMsg->pList, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pTask->streamId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pTask->taskId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pTask->nodeId));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeDropOrphanTaskMsg(void *buf, int32_t bufLen, SMStreamDropOrphanMsg *pMsg) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));

  if (num > 0) {
    pMsg->pList = taosArrayInit(num, sizeof(SOrphanTask));
    if (NULL == pMsg->pList) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < num; ++i) {
      SOrphanTask info = {0};
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &info.streamId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &info.taskId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &info.nodeId));

      if (taosArrayPush(pMsg->pList, &info) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tDestroyDropOrphanTaskMsg(SMStreamDropOrphanMsg *pMsg) {
  if (pMsg == NULL) {
    return;
  }

  taosArrayDestroy(pMsg->pList);
}

int32_t tEncodeSReplica(SEncoder *pEncoder, SReplica *pReplica) {
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pReplica->id));
  TAOS_CHECK_RETURN(tEncodeU16(pEncoder, pReplica->port));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReplica->fqdn));
  return 0;
}

int32_t tDecodeSReplica(SDecoder *pDecoder, SReplica *pReplica) {
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pReplica->id));
  TAOS_CHECK_RETURN(tDecodeU16(pDecoder, &pReplica->port));

  // tEncodeSReplica() always writes the fqdn with tEncodeCStr(), i.e. wireLen == strlen + 1 >= 1
  // and a trailing NUL. Decode the raw blob and validate it here: tDecodeCStrTo() accepts a zero
  // wireLen, which makes tDecodeBinaryWithSize() hand back a one-past-end pointer and
  // tDecodeCStrToN() copy one byte past the RPC frame (CWE-125).
  uint8_t *pFqdn = NULL;
  uint32_t fqdnLen = 0;
  TAOS_CHECK_RETURN(tDecodeBinary(pDecoder, &pFqdn, &fqdnLen));
  if (fqdnLen == 0 || fqdnLen > sizeof(pReplica->fqdn) || pFqdn[fqdnLen - 1] != '\0') {
    TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReplica->fqdn, pFqdn, fqdnLen);
  return 0;
}

int32_t tSerializeSCreateVnodeReq(void *buf, int32_t bufLen, SCreateVnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->dbUid));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgVersion));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfStables));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->buffer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pageSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pages));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysPerFile));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->minRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->maxRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->hashBegin));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->hashEnd));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->hashMethod));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->walLevel));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->precision));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->compression));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->strict));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->cacheLast));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->replica));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->selfIndex));
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; ++i) {
    SReplica *pReplica = &pReq->replicas[i];
    TAOS_CHECK_EXIT(tEncodeSReplica(&encoder, pReplica));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfRetensions));
  for (int32_t i = 0; i < pReq->numOfRetensions; ++i) {
    SRetention *pRetension = taosArrayGet(pReq->pRetensions, i);
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRetension->freq));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRetension->keep));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRetension->freqUnit));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRetension->keepUnit));
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->isTsma));
  if (pReq->isTsma) {
    uint32_t tsmaLen = (uint32_t)(htonl(((SMsgHead *)pReq->pTsma)->contLen));
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->pTsma, tsmaLen));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRetentionPeriod));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->walRetentionSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRollPeriod));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->walSegmentSize));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->sstTrigger));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->hashPrefix));
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->hashSuffix));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->tsdbPageSize));
  for (int32_t i = 0; i < 6; ++i) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->reserved[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->learnerReplica));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->learnerSelfIndex));
  for (int32_t i = 0; i < TSDB_MAX_LEARNER_REPLICA; ++i) {
    SReplica *pReplica = &pReq->learnerReplicas[i];
    TAOS_CHECK_EXIT(tEncodeSReplica(&encoder, pReplica));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->changeVersion));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->keepTimeOffset));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->encryptAlgorithm));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssChunkSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssKeepLocal));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ssCompact));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->encryptAlgrName));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->flags));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->secureDelete));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastShardBits));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateVnodeReq(void *buf, int32_t bufLen, SCreateVnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->dbUid));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgVersion));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfStables));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->buffer));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pageSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pages));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysPerFile));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->minRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->maxRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->hashBegin));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->hashEnd));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->hashMethod));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->walLevel));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->precision));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->compression));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->strict));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->cacheLast));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->replica));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->selfIndex));
  // replica/selfIndex come from the wire and are used as loop bounds and indices over the fixed-size
  // replicas[TSDB_MAX_REPLICA] array and over SSyncCfg.nodeInfo, so bound them to the array sizes here
  if (!tsdbReplicaCfgInRange(pReq->replica, pReq->selfIndex, TSDB_MAX_REPLICA)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; ++i) {
    SReplica *pReplica = &pReq->replicas[i];
    TAOS_CHECK_EXIT(tDecodeSReplica(&decoder, pReplica));
  }
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfRetensions));
  pReq->pRetensions = taosArrayInit(pReq->numOfRetensions, sizeof(SRetention));
  if (pReq->pRetensions == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < pReq->numOfRetensions; ++i) {
    SRetention rentension = {0};
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &rentension.freq));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &rentension.keep));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &rentension.freqUnit));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &rentension.keepUnit));
    if (taosArrayPush(pReq->pRetensions, &rentension) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->isTsma));
  if (pReq->isTsma) {
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&pReq->pTsma, NULL));
  }

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRetentionPeriod));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->walRetentionSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRollPeriod));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->walSegmentSize));
  TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->sstTrigger));
  TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->hashPrefix));
  TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->hashSuffix));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->tsdbPageSize));
  for (int32_t i = 0; i < 6; ++i) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->reserved[i]));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->learnerReplica));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->learnerSelfIndex));
    if (!tsdbReplicaCfgInRange(pReq->learnerReplica, pReq->learnerSelfIndex, TSDB_MAX_LEARNER_REPLICA)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < TSDB_MAX_LEARNER_REPLICA; ++i) {
      SReplica *pReplica = &pReq->learnerReplicas[i];
      TAOS_CHECK_EXIT(tDecodeSReplica(&decoder, pReplica));
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->changeVersion));
  }
  pReq->keepTimeOffset = TSDB_DEFAULT_KEEP_TIME_OFFSET;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->keepTimeOffset));
  }
  pReq->encryptAlgorithm = TSDB_DEFAULT_ENCRYPT_ALGO;
  pReq->ssChunkSize = TSDB_DEFAULT_SS_CHUNK_SIZE;
  pReq->ssKeepLocal = TSDB_DEFAULT_SS_KEEP_LOCAL;
  pReq->ssCompact = TSDB_DEFAULT_SS_COMPACT;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->encryptAlgorithm));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssChunkSize));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssKeepLocal));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ssCompact));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->encryptAlgrName, sizeof(pReq->encryptAlgrName)));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU8(&decoder, &pReq->flags));
  } else {
    pReq->isAudit = 0;
    pReq->allowDrop = TSDB_DEFAULT_DB_ALLOW_DROP;
    pReq->securityLevel = TSDB_DEFAULT_SECURITY_LEVEL;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->secureDelete));
  } else {
    pReq->secureDelete = TSDB_DEFAULT_DB_SECURE_DELETE;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastShardBits));
  } else {
    pReq->cacheLastShardBits = -1;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tFreeSCreateVnodeReq(SCreateVnodeReq *pReq) {
  taosArrayDestroy(pReq->pRetensions);
  pReq->pRetensions = NULL;
  return 0;
}

int32_t tSerializeSQueryCompactProgressReq(void *buf, int32_t bufLen, SQueryCompactProgressReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->compactId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSQueryCompactProgressReq(void *buf, int32_t bufLen, SQueryCompactProgressReq *pReq) {
  int32_t  headLen = sizeof(SMsgHead);
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, ((uint8_t *)buf) + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->compactId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSQueryCompactProgressRsp(void *buf, int32_t bufLen, SQueryCompactProgressRsp *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->compactId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numberFileset));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->finished));
  // 1. add progress and remaining time
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->progress));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->remainingTime));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}
int32_t tDeserializeSQueryCompactProgressRsp(void *buf, int32_t bufLen, SQueryCompactProgressRsp *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->compactId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numberFileset));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->finished));
  // 1. decode progress and remaining time
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->progress));
    TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->remainingTime));
  } else {
    pReq->progress = 0;
    pReq->remainingTime = 0;
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDnodeQueryCompactProgressReq(void *buf, int32_t bufLen,
                                                 SDnodeQueryCompactProgressReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->compactId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDnodeQueryCompactProgressReq(void *buf, int32_t bufLen,
                                                   SDnodeQueryCompactProgressReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (uint8_t *)buf + sizeof(SMsgHead), bufLen - sizeof(SMsgHead));

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->compactId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDnodeQueryCompactProgressRsp(void *buf, int32_t bufLen,
                                                 SDnodeQueryCompactProgressRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfVnodes));
  for (int32_t i = 0; i < pRsp->numOfVnodes; i++) {
    SQueryCompactProgressRsp *p = &pRsp->vnodeProgress[i];
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->compactId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->vgId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->dnodeId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->numberFileset));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, p->finished));
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, p->progress));
    TAOS_CHECK_EXIT(tEncodeI64v(&encoder, p->remainingTime));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDnodeQueryCompactProgressRsp(void *buf, int32_t bufLen,
                                                   SDnodeQueryCompactProgressRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfVnodes));

  if (pRsp->numOfVnodes > 0) {
    pRsp->vnodeProgress = taosMemoryCalloc(pRsp->numOfVnodes, sizeof(SQueryCompactProgressRsp));
    if (pRsp->vnodeProgress == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
    for (int32_t i = 0; i < pRsp->numOfVnodes; i++) {
      SQueryCompactProgressRsp *p = &pRsp->vnodeProgress[i];
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &p->compactId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &p->vgId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &p->dnodeId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &p->numberFileset));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &p->finished));
      TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &p->progress));
      TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &p->remainingTime));
    }
  } else {
    pRsp->vnodeProgress = NULL;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDnodeQueryCompactProgressRsp(SDnodeQueryCompactProgressRsp *pRsp) {
  if (pRsp == NULL) return;
  taosMemoryFreeClear(pRsp->vnodeProgress);
}

int32_t tSerializeSDropVnodeReq(void *buf, int32_t bufLen, SDropVnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->dbUid));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  for (int32_t i = 0; i < 8; ++i) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->reserved[i]));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropVnodeReq(void *buf, int32_t bufLen, SDropVnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->dbUid));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  for (int32_t i = 0; i < 8; ++i) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->reserved[i]));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}
int32_t tSerializeSDropIdxReq(void *buf, int32_t bufLen, SDropIndexReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->colName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->stb));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->stbUid));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->dbUid));
  for (int32_t i = 0; i < 8; ++i) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->reserved[i]));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropIdxReq(void *buf, int32_t bufLen, SDropIndexReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->colName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->stb));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->stbUid));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->dbUid));
  for (int32_t i = 0; i < 8; ++i) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->reserved[i]));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSCompactVnodeReq(void *buf, int32_t bufLen, SCompactVnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->dbUid));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->compactStartTime));

  // 1.1 add tw.skey and tw.ekey
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->tw.skey));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->tw.ekey));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->compactId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->metaOnly));

  TAOS_CHECK_EXIT(tEncodeU16v(&encoder, pReq->flags));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCompactVnodeReq(void *buf, int32_t bufLen, SCompactVnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->dbUid));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->compactStartTime));

  // 1.1
  if (tDecodeIsEnd(&decoder)) {
    pReq->tw.skey = TSKEY_MIN;
    pReq->tw.ekey = TSKEY_MAX;
  } else {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->tw.skey));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->tw.ekey));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->compactId));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->metaOnly));
  } else {
    pReq->metaOnly = false;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU16v(&decoder, &pReq->flags));
  } else {
    pReq->optrType = TSDB_OPTR_NORMAL;
    pReq->triggerType = TSDB_TRIGGER_MANUAL;
  }

  pReq->force = 0;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVKillCompactReq(void *buf, int32_t bufLen, SVKillCompactReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->compactId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVKillCompactReq(void *buf, int32_t bufLen, SVKillCompactReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  SDecoder decoder = {0};

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->compactId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSAlterVnodeConfigReq(void *buf, int32_t bufLen, SAlterVnodeConfigReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  SEncoder encoder = {0};

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgVersion));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->buffer));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pageSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->pages));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysPerFile));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->walLevel));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->strict));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->cacheLast));
  for (int32_t i = 0; i < 7; ++i) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->reserved[i]));
  }

  // 1st modification
  TAOS_CHECK_EXIT(tEncodeI16(&encoder, pReq->sttTrigger));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->minRows));
  // 2nd modification
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRetentionPeriod));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->walRetentionSize));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->keepTimeOffset));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->ssKeepLocal));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ssCompact));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->allowDrop));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->secureDelete));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->cacheLastShardBits));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->securityLevel));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->maxRows));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterVnodeConfigReq(void *buf, int32_t bufLen, SAlterVnodeConfigReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgVersion));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->buffer));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pageSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->pages));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastSize));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysPerFile));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep0));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep1));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->daysToKeep2));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walFsyncPeriod));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->walLevel));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->strict));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->cacheLast));
  for (int32_t i = 0; i < 7; ++i) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->reserved[i]));
  }

  // 1st modification
  if (tDecodeIsEnd(&decoder)) {
    pReq->sttTrigger = -1;
    pReq->minRows = -1;
  } else {
    TAOS_CHECK_EXIT(tDecodeI16(&decoder, &pReq->sttTrigger));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->minRows));
  }

  // 2n modification
  if (tDecodeIsEnd(&decoder)) {
    pReq->walRetentionPeriod = -1;
    pReq->walRetentionSize = -1;
  } else {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRetentionPeriod));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->walRetentionSize));
  }
  pReq->keepTimeOffset = TSDB_DEFAULT_KEEP_TIME_OFFSET;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->keepTimeOffset));
  }

  pReq->ssKeepLocal = TSDB_DEFAULT_SS_KEEP_LOCAL;
  pReq->ssCompact = TSDB_DEFAULT_SS_COMPACT;
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->ssKeepLocal) < 0);
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ssCompact) < 0);
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->allowDrop) < 0);
  } else {
    pReq->allowDrop = TSDB_DEFAULT_DB_ALLOW_DROP;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->secureDelete));
  } else {
    pReq->secureDelete = TSDB_DEFAULT_DB_SECURE_DELETE;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->cacheLastShardBits));
  } else {
    pReq->cacheLastShardBits = -1;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->securityLevel));
  } else {
    pReq->securityLevel = TSDB_DEFAULT_SECURITY_LEVEL;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->maxRows));
  } else {
    pReq->maxRows = -1;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSAlterVnodeReplicaReq(void *buf, int32_t bufLen, SAlterVnodeReplicaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->strict));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->selfIndex));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->replica));
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; ++i) {
    SReplica *pReplica = &pReq->replicas[i];
    TAOS_CHECK_EXIT(tEncodeSReplica(&encoder, pReplica));
  }
  for (int32_t i = 0; i < 8; ++i) {
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->reserved[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->learnerSelfIndex));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->learnerReplica));
  for (int32_t i = 0; i < TSDB_MAX_LEARNER_REPLICA; ++i) {
    SReplica *pReplica = &pReq->learnerReplicas[i];
    TAOS_CHECK_EXIT(tEncodeSReplica(&encoder, pReplica));
  }
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->changeVersion));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->electBaseLine));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterVnodeReplicaReq(void *buf, int32_t bufLen, SAlterVnodeReplicaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->strict));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->selfIndex));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->replica));
  // replica/selfIndex are used as loop bounds and indices over replicas[TSDB_MAX_REPLICA] and over
  // SSyncCfg.nodeInfo by every consumer of this request (vnodeAlterReplica, syncBuildConfigFromReq, ...)
  if (!tsdbReplicaCfgInRange(pReq->replica, pReq->selfIndex, TSDB_MAX_REPLICA)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; ++i) {
    SReplica *pReplica = &pReq->replicas[i];
    TAOS_CHECK_EXIT(tDecodeSReplica(&decoder, pReplica));
  }
  for (int32_t i = 0; i < 8; ++i) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->reserved[i]));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->learnerSelfIndex));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->learnerReplica));
    if (!tsdbReplicaCfgInRange(pReq->learnerReplica, pReq->learnerSelfIndex, TSDB_MAX_LEARNER_REPLICA)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < TSDB_MAX_LEARNER_REPLICA; ++i) {
      SReplica *pReplica = &pReq->learnerReplicas[i];
      TAOS_CHECK_EXIT(tDecodeSReplica(&decoder, pReplica));
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->changeVersion));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->electBaseLine));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDisableVnodeWriteReq(void *buf, int32_t bufLen, SDisableVnodeWriteReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->disable));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDisableVnodeWriteReq(void *buf, int32_t bufLen, SDisableVnodeWriteReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->disable));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSAlterVnodeHashRangeReq(void *buf, int32_t bufLen, SAlterVnodeHashRangeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->srcVgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dstVgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->hashBegin));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->hashEnd));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->changeVersion));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->reserved));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterVnodeHashRangeReq(void *buf, int32_t bufLen, SAlterVnodeHashRangeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->srcVgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dstVgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->hashBegin));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->hashEnd));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->changeVersion));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->reserved));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSAlterVnodeConfirmRsp(void *buf, int32_t bufLen, SAlterVnodeConfirmRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->dnodeId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterVnodeConfirmRsp(void *buf, int32_t bufLen, SAlterVnodeConfirmRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->dnodeId));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSKillQueryReq(void *buf, int32_t bufLen, SKillQueryReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->queryStrId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKillQueryReq(void *buf, int32_t bufLen, SKillQueryReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  char*    pStr = NULL;
  uint32_t wireLen = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // queryStrId is a fixed-size array used as a NUL-terminated C string downstream, so the wire
  // payload must carry its NUL terminator. wireLen == 0 must be rejected as well: for an empty
  // encoding tDecodeBinary() yields a one-past-end pointer when the field is last in the
  // message, and tDecodeCStrToN() would read one byte past the decoded region (CWE-125).
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > sizeof(pReq->queryStrId) || pStr[wireLen - 1] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pReq->queryStrId, pStr, wireLen);
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSKillConnReq(void *buf, int32_t bufLen, SKillConnReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->connId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKillConnReq(void *buf, int32_t bufLen, SKillConnReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->connId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSKillTransReq(void *buf, int32_t bufLen, SKillTransReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->transId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKillTransReq(void *buf, int32_t bufLen, SKillTransReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->transId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

// ============================================================================
// Meta Transaction Messages (BEGIN/COMMIT/ROLLBACK)
// ============================================================================

int32_t tSerializeSMTransReq(void *buf, int32_t bufLen, SMTransReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->msgType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->clientStage));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->connId));

  // pVgSet: client-tracked participant VGroups
  int32_t vgNum = tSimpleHashGetSize(pReq->pVgSet);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, vgNum));
  if (vgNum > 0) {
    int32_t iter = 0;
    void   *pData = NULL;
    while ((pData = tSimpleHashIterate(pReq->pVgSet, pData, &iter))) {
      int32_t vgId = *(int32_t *)tSimpleHashGetKey(pData, NULL);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, vgId));
    }
  }

  // dbFName: participating DB fullName (for replicated txn COMMIT/ROLLBACK)
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

void tFreeSMTransReq(SMTransReq *pReq) {
  if (pReq == NULL) return;
  tSimpleHashCleanup(pReq->pVgSet);
  pReq->pVgSet = NULL;
}

// VNode register txn to MNode
int32_t tSerializeSMndTxnRegReq(void *buf, int32_t bufLen, SMndTxnRegReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMndTxnRegReq(void *buf, int32_t bufLen, SMndTxnRegReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMndTxnRegRsp(void *buf, int32_t bufLen, SMndTxnRegRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->code));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->txnId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMndTxnRegRsp(void *buf, int32_t bufLen, SMndTxnRegRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->code));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->txnId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVTxnCommitReq(void *buf, int32_t bufLen, SVTxnCommitReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->term));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVTxnCommitReq(void *buf, int32_t bufLen, SVTxnCommitReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->term));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVTxnRollbackReq(void *buf, int32_t bufLen, SVTxnRollbackReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->term));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->reason));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVTxnRollbackReq(void *buf, int32_t bufLen, SVTxnRollbackReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->term));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->reason));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSMTransReq(void *buf, int32_t bufLen, SMTransReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->msgType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->clientStage));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->connId));

  // pVgSet (backward-compatible)
  pReq->pVgSet = NULL;
  if (!tDecodeIsEnd(&decoder)) {
    int32_t vgNum = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vgNum));
    if (vgNum > 0) {
      pReq->pVgSet = tSimpleHashInit(vgNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
      if (pReq->pVgSet == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < vgNum; ++i) {
        int32_t vgId = 0;
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &vgId));
        int8_t dummy = 0;
        if (tSimpleHashPut(pReq->pVgSet, &vgId, sizeof(vgId), &dummy, sizeof(dummy)) != 0) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }
  // dbFName (backward-compatible: only present in newer clients)
  pReq->dbFName[0] = '\0';
  if (!tDecodeIsEnd(&decoder)) {
    char    *pStr = NULL;
    uint32_t wireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&pStr, &wireLen));
    if (wireLen > 0) {
      if (pStr[wireLen - 1] != '\0') {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      tstrncpy(pReq->dbFName, pStr, TSDB_DB_FNAME_LEN);
    }
  }
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBalanceVgroupReq(void *buf, int32_t bufLen, SBalanceVgroupReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->useless));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBalanceVgroupReq(void *buf, int32_t bufLen, SBalanceVgroupReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->useless));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBalanceVgroupReq(SBalanceVgroupReq *pReq) { FREESQL(); }

int32_t tSerializeSFlushMnodeReq(void *buf, int32_t bufLen, SFlushMnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino, tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->useless));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSFlushMnodeReq(void *buf, int32_t bufLen, SFlushMnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino;
  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->useless));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSFlushMnodeReq(SFlushMnodeReq *pReq) { (void)pReq; }

int32_t tSerializeSAssignLeaderReq(void *buf, int32_t bufLen, SAssignLeaderReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->useless));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAssignLeaderReq(void *buf, int32_t bufLen, SAssignLeaderReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->useless));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSAssignLeaderReq(SAssignLeaderReq *pReq) { FREESQL(); }

int32_t tSerializeSBalanceVgroupLeaderReq(void *buf, int32_t bufLen, SBalanceVgroupLeaderReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->reserved));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  ENCODESQL();
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBalanceVgroupLeaderReq(void *buf, int32_t bufLen, SBalanceVgroupLeaderReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->reserved));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  }
  DECODESQL();
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSBalanceVgroupLeaderReq(SBalanceVgroupLeaderReq *pReq) { FREESQL(); }

int32_t tSerializeSMergeVgroupReq(void *buf, int32_t bufLen, SMergeVgroupReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId1));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId2));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMergeVgroupReq(void *buf, int32_t bufLen, SMergeVgroupReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId1));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId2));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSRedistributeVgroupReq(void *buf, int32_t bufLen, SRedistributeVgroupReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId1));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId2));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId3));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSRedistributeVgroupReq(void *buf, int32_t bufLen, SRedistributeVgroupReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId1));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId2));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId3));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSRedistributeVgroupReq(SRedistributeVgroupReq *pReq) { FREESQL(); }

int32_t tSerializeSSplitVgroupReq(void *buf, int32_t bufLen, SSplitVgroupReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeBool(&encoder, pReq->force));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSplitVgroupReq(void *buf, int32_t bufLen, SSplitVgroupReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pReq->force));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSCloseVnodeReq(void *buf, int32_t bufLen, SCloseVnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCloseVnodeReq(void *buf, int32_t bufLen, SCloseVnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCloseVnodeReq(SCloseVnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSOpenVnodeReq(void *buf, int32_t bufLen, SOpenVnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSOpenVnodeReq(void *buf, int32_t bufLen, SOpenVnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSOpenVnodeReq(SOpenVnodeReq *pReq) { FREESQL(); }

int32_t tSerializeSForceBecomeFollowerReq(void *buf, int32_t bufLen, SForceBecomeFollowerReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tSerializeSDCreateMnodeReq(void *buf, int32_t bufLen, SDCreateMnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->replica));
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; ++i) {
    SReplica *pReplica = &pReq->replicas[i];
    TAOS_CHECK_EXIT(tEncodeSReplica(&encoder, pReplica));
  }
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->learnerReplica));
  for (int32_t i = 0; i < TSDB_MAX_LEARNER_REPLICA; ++i) {
    SReplica *pReplica = &pReq->learnerReplicas[i];
    TAOS_CHECK_EXIT(tEncodeSReplica(&encoder, pReplica));
  }
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->lastIndex));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->encrypted));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDCreateMnodeReq(void *buf, int32_t bufLen, SDCreateMnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->replica));
  // replica is used as a loop bound and as an index over replicas[]/nodeRoles[] by the mnode mgmt
  // layer (mmProcessCreateReq), so bound it to the fixed-size arrays before it leaves the wire
  if (!tsdbReplicaCfgInRange(pReq->replica, -1, TSDB_MAX_REPLICA)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; ++i) {
    SReplica *pReplica = &pReq->replicas[i];
    TAOS_CHECK_EXIT(tDecodeSReplica(&decoder, pReplica));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->learnerReplica));
    // learnerReplica is likewise used as a loop bound and as an index offset by mmProcessCreateReq
    if (!tsdbReplicaCfgInRange(pReq->learnerReplica, -1, TSDB_MAX_LEARNER_REPLICA)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < TSDB_MAX_LEARNER_REPLICA; ++i) {
      SReplica *pReplica = &pReq->learnerReplicas[i];
      TAOS_CHECK_EXIT(tDecodeSReplica(&decoder, pReplica));
    }
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->lastIndex));
    // For backward compatibility: encrypted field is optional
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->encrypted));
  } else {
    pReq->encrypted = 0;  // Default to false for old requests
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVArbHeartBeatReq(void *buf, int32_t bufLen, SVArbHeartBeatReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->arbToken));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->arbTerm));

  int32_t size = taosArrayGetSize(pReq->hbMembers);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, size));
  for (int32_t i = 0; i < size; i++) {
    SVArbHbReqMember *pMember = taosArrayGet(pReq->hbMembers, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMember->vgId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMember->hbSeq));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVArbHeartBeatReq(void *buf, int32_t bufLen, SVArbHeartBeatReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  if ((pReq->arbToken = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->arbToken, TSDB_ARB_TOKEN_SIZE));
  // tDecodeCStrToN() accepts a wire string whose declared length equals the destination size
  // without requiring a terminating NUL, but vmProcessArbHeartBeatReq() later calls strlen() on
  // this allocation. Reject a token that is not terminated inside the allocation.
  if (memchr(pReq->arbToken, '\0', TSDB_ARB_TOKEN_SIZE) == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->arbTerm));

  if ((pReq->hbMembers = taosArrayInit(16, sizeof(SVArbHbReqMember))) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  int32_t size = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &size));
  for (int32_t i = 0; i < size; i++) {
    SVArbHbReqMember member = {0};
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &member.vgId));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &member.hbSeq));
    if (taosArrayPush(pReq->hbMembers, &member) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    tFreeSVArbHeartBeatReq(pReq);
  }
  return code;
}

void tFreeSVArbHeartBeatReq(SVArbHeartBeatReq *pReq) {
  if (!pReq) return;
  taosMemoryFreeClear(pReq->arbToken);
  taosArrayDestroy(pReq->hbMembers);
  pReq->hbMembers = NULL;
}

int32_t tSerializeSVArbHeartBeatRsp(void *buf, int32_t bufLen, SVArbHeartBeatRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->arbToken));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->dnodeId));
  int32_t sz = taosArrayGetSize(pRsp->hbMembers);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, sz));
  for (int32_t i = 0; i < sz; i++) {
    SVArbHbRspMember *pMember = taosArrayGet(pRsp->hbMembers, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMember->vgId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMember->hbSeq));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pMember->memberToken));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVArbHeartBeatRsp(void *buf, int32_t bufLen, SVArbHeartBeatRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->arbToken));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->dnodeId));
  int32_t sz = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &sz));
  if ((pRsp->hbMembers = taosArrayInit(sz, sizeof(SVArbHbRspMember))) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < sz; i++) {
    SVArbHbRspMember hbMember = {0};
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &hbMember.vgId));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &hbMember.hbSeq));
    TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, hbMember.memberToken));
    if (taosArrayPush(pRsp->hbMembers, &hbMember) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSVArbHeartBeatRsp(SVArbHeartBeatRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }
  taosArrayDestroy(pRsp->hbMembers);
}

int32_t tSerializeSVArbCheckSyncReq(void *buf, int32_t bufLen, SVArbCheckSyncReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->arbToken));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->arbTerm));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->member0Token));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->member1Token));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

// Decode an arbitrator token into its fixed-size, NUL-terminated buffer. tEncodeCStr() always
// writes strlen+1 >= 1 bytes for a non-NULL token, so a zero wire length can only come from a
// crafted message; reject it up front because tDecodeBinary() then returns a one-past-end pointer
// for a field at the end of the message, which tDecodeCStrToN() would dereference (CWE-125).
// Deliberately not tDecodeCStrToFixed(): that helper accepts the zero length as an empty string,
// while here it is rejected as malformed. The other checks match that helper - the terminator
// must be inside the TSDB_ARB_TOKEN_SIZE allocation and the payload must fit it.
static int32_t tDecodeArbToken(SDecoder *decoder, char *pToken) {
  char    *pStr = NULL;
  uint32_t wireLen = 0;
  TAOS_CHECK_RETURN(tDecodeBinary(decoder, (uint8_t **)&pStr, &wireLen));
  if (wireLen == 0 || wireLen > TSDB_ARB_TOKEN_SIZE || pStr[wireLen - 1] != '\0') {
    TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  }
  TAOS_MEMCPY(pToken, pStr, wireLen);
  return 0;
}

int32_t tDeserializeSVArbCheckSyncReq(void *buf, int32_t bufLen, SVArbCheckSyncReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  if ((pReq->arbToken = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  // Each token must fit its TSDB_ARB_TOKEN_SIZE allocation and carry its own NUL terminator;
  // see tDecodeArbToken().
  TAOS_CHECK_EXIT(tDecodeArbToken(&decoder, pReq->arbToken));
  // Same wire-decode contract as tDeserializeSVArbHeartBeatReq(): vnodeProcessArbCheckSyncReq()
  // prints this token with %s, so it must be NUL terminated inside its allocation.
  if (memchr(pReq->arbToken, '\0', TSDB_ARB_TOKEN_SIZE) == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->arbTerm));
  if ((pReq->member0Token = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeArbToken(&decoder, pReq->member0Token));
  if (memchr(pReq->member0Token, '\0', TSDB_ARB_TOKEN_SIZE) == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if ((pReq->member1Token = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeArbToken(&decoder, pReq->member1Token));
  if (memchr(pReq->member1Token, '\0', TSDB_ARB_TOKEN_SIZE) == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    tFreeSVArbCheckSyncReq(pReq);
  }
  return code;
}

void tFreeSVArbCheckSyncReq(SVArbCheckSyncReq *pRsp) {
  if (NULL == pRsp) {
    return;
  }
  taosMemoryFreeClear(pRsp->arbToken);
  taosMemoryFreeClear(pRsp->member0Token);
  taosMemoryFreeClear(pRsp->member1Token);
}

int32_t tSerializeSVArbCheckSyncRsp(void *buf, int32_t bufLen, SVArbCheckSyncRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->arbToken));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->member0Token));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->member1Token));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->errCode));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVArbCheckSyncRsp(void *buf, int32_t bufLen, SVArbCheckSyncRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  if ((pRsp->arbToken = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pRsp->arbToken, TSDB_ARB_TOKEN_SIZE));
  if ((pRsp->member0Token = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pRsp->member0Token, TSDB_ARB_TOKEN_SIZE));
  if ((pRsp->member1Token = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pRsp->member1Token, TSDB_ARB_TOKEN_SIZE));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->errCode));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSVArbCheckSyncRsp(SVArbCheckSyncRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }
  taosMemoryFreeClear(pRsp->arbToken);
  taosMemoryFreeClear(pRsp->member0Token);
  taosMemoryFreeClear(pRsp->member1Token);
}

int32_t tSerializeSVAuditRecordReq(void *buf, int32_t bufLen, SVAuditRecordReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;
  int32_t  tlen = 0;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->data));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVAuditRecordReq(void *buf, int32_t bufLen, SVAuditRecordReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino = 0;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&(pReq->data), NULL));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSVAuditRecordReq(SVAuditRecordReq *pReq) {
  if (NULL == pReq) {
    return;
  }
  taosMemoryFreeClear(pReq->data);
}

int32_t tSerializeSVArbSetAssignedLeaderReq(void *buf, int32_t bufLen, SVArbSetAssignedLeaderReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->arbToken));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->arbTerm));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->memberToken));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->force));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVArbSetAssignedLeaderReq(void *buf, int32_t bufLen, SVArbSetAssignedLeaderReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  if ((pReq->arbToken = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  {
    // Decode the raw wire blob first: a zero-length field carries no payload, so a
    // tDecodeCStrToN() call would read one byte past the decode window when this token is the
    // last field of the message. A legal encoder always emits strlen + 1 bytes (>= 1, NUL
    // terminated), so reject anything else before touching the payload.
    uint8_t *pTok = NULL;
    uint32_t tokLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pTok, &tokLen));
    if (tokLen == 0 || tokLen > TSDB_ARB_TOKEN_SIZE || pTok[tokLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->arbToken, pTok, tokLen);
  }
  // Same wire-decode contract as tDeserializeSVArbHeartBeatReq(): arbToken/memberToken are
  // printed with %s in syncBecomeAssignedLeader(), so both must be NUL terminated.
  if (memchr(pReq->arbToken, '\0', TSDB_ARB_TOKEN_SIZE) == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->arbTerm));
  if ((pReq->memberToken = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  {
    // See arbToken above: memberToken may be the last field when the optional force flag is
    // omitted, which is exactly the wireLen == 0 one-past-end read this rejects.
    uint8_t *pTok = NULL;
    uint32_t tokLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pTok, &tokLen));
    if (tokLen == 0 || tokLen > TSDB_ARB_TOKEN_SIZE || pTok[tokLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->memberToken, pTok, tokLen);
  }
  if (memchr(pReq->memberToken, '\0', TSDB_ARB_TOKEN_SIZE) == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->force));
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSVArbSetAssignedLeaderReq(SVArbSetAssignedLeaderReq *pReq) {
  if (NULL == pReq) {
    return;
  }
  taosMemoryFreeClear(pReq->arbToken);
  taosMemoryFreeClear(pReq->memberToken);
}

int32_t tSerializeSVArbSetAssignedLeaderRsp(void *buf, int32_t bufLen, SVArbSetAssignedLeaderRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->arbToken));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->memberToken));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->vgId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVArbSetAssignedLeaderRsp(void *buf, int32_t bufLen, SVArbSetAssignedLeaderRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  if ((pRsp->arbToken = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pRsp->arbToken, TSDB_ARB_TOKEN_SIZE));
  if ((pRsp->memberToken = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pRsp->memberToken, TSDB_ARB_TOKEN_SIZE));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->vgId));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    tFreeSVArbSetAssignedLeaderRsp(pRsp);
  }
  return code;
}

void tFreeSVArbSetAssignedLeaderRsp(SVArbSetAssignedLeaderRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }
  taosMemoryFreeClear(pRsp->arbToken);
  taosMemoryFreeClear(pRsp->memberToken);
}

int32_t tSerializeSMArbUpdateGroupBatchReq(void *buf, int32_t bufLen, SMArbUpdateGroupBatchReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t sz = taosArrayGetSize(pReq->updateArray);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, sz));

  for (int32_t i = 0; i < sz; i++) {
    SMArbUpdateGroup *pGroup = taosArrayGet(pReq->updateArray, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pGroup->vgId));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pGroup->dbUid));
    for (int j = 0; j < TSDB_ARB_GROUP_MEMBER_NUM; j++) {
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pGroup->members[j].dnodeId));
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pGroup->members[j].token));
    }
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pGroup->isSync));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pGroup->assignedLeader.dnodeId));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pGroup->assignedLeader.token));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pGroup->version));
  }

  for (int32_t i = 0; i < sz; i++) {
    SMArbUpdateGroup *pGroup = taosArrayGet(pReq->updateArray, i);
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, pGroup->assignedLeader.acked));
  }

  for (int32_t i = 0; i < sz; i++) {
    SMArbUpdateGroup *pGroup = taosArrayGet(pReq->updateArray, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pGroup->code));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pGroup->updateTimeMs));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMArbUpdateGroupBatchReq(void *buf, int32_t bufLen, SMArbUpdateGroupBatchReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  int32_t sz = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &sz));

  SArray *updateArray = taosArrayInit(sz, sizeof(SMArbUpdateGroup));
  if (!updateArray) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < sz; i++) {
    SMArbUpdateGroup group = {0};
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &group.vgId));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &group.dbUid));
    for (int j = 0; j < TSDB_ARB_GROUP_MEMBER_NUM; j++) {
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &group.members[j].dnodeId));
      if ((group.members[j].token = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, group.members[j].token, TSDB_ARB_TOKEN_SIZE));
    }
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &group.isSync));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &group.assignedLeader.dnodeId));
    if ((group.assignedLeader.token = taosMemoryMalloc(TSDB_ARB_TOKEN_SIZE)) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, group.assignedLeader.token, TSDB_ARB_TOKEN_SIZE));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &group.version));
    group.assignedLeader.acked = false;

    if (taosArrayPush(updateArray, &group) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < sz; i++) {
      SMArbUpdateGroup *pGroup = taosArrayGet(updateArray, i);
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pGroup->assignedLeader.acked));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < sz; i++) {
      SMArbUpdateGroup *pGroup = taosArrayGet(updateArray, i);
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pGroup->code));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pGroup->updateTimeMs));
    }
  }

  pReq->updateArray = updateArray;

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMArbUpdateGroupBatchReq(SMArbUpdateGroupBatchReq *pReq) {
  if (NULL == pReq || NULL == pReq->updateArray) {
    return;
  }

  int32_t sz = taosArrayGetSize(pReq->updateArray);
  for (int32_t i = 0; i < sz; i++) {
    SMArbUpdateGroup *pGroup = taosArrayGet(pReq->updateArray, i);
    for (int j = 0; j < TSDB_ARB_GROUP_MEMBER_NUM; j++) {
      taosMemoryFreeClear(pGroup->members[j].token);
    }
    taosMemoryFreeClear(pGroup->assignedLeader.token);
  }
  taosArrayDestroy(pReq->updateArray);
}

int32_t tSerializeSServerStatusRsp(void *buf, int32_t bufLen, SServerStatusRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->statusCode));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->details));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSServerStatusRsp(void *buf, int32_t bufLen, SServerStatusRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->statusCode));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->details));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSExplainRsp(void *buf, int32_t bufLen, SExplainRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfPlans));
  for (int32_t i = 0; i < pRsp->numOfPlans; ++i) {
    const SExplainExecInfo *info = &pRsp->subplanInfo[i];
    TAOS_CHECK_EXIT(tEncodeU64(&encoder, info->numOfRows));
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, info->verboseLen));
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, info->verboseInfo, info->verboseLen));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->execCreate));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->execStart));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->execFirstRow));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->execLastRow));
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, info->execTimes));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->execElapsed));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->inputWaitElapsed));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, info->outputWaitElapsed));
    TAOS_CHECK_EXIT(tEncodeU64(&encoder, info->inputRows));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, info->vgId));
  }
  for (int32_t i = 0; i < pRsp->numOfPlans; ++i) {
    const SExplainExecInfo* info = &pRsp->subplanInfo[i];
    TAOS_CHECK_EXIT(tEncodeU32(&encoder, info->correlationStatNum));
    for (uint32_t j = 0; j < info->correlationStatNum; ++j) {
      const SExplainCorrelationStat* stat = &info->pCorrelationStats[j];
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, stat->templateId));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, stat->inputRows));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, stat->calls));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, stat->elapsedUs));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSExplainRsp(void *buf, int32_t bufLen, SExplainRsp *pRsp) {
  if (bufLen < 0) return TSDB_CODE_INVALID_MSG;
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfPlans));
  // Each plan has fixed timing and row-count fields in addition to the verbose payload.
  if (pRsp->numOfPlans < 0 || pRsp->numOfPlans > bufLen / 80) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (pRsp->numOfPlans > 0) {
    pRsp->subplanInfo = taosMemoryCalloc(pRsp->numOfPlans, sizeof(SExplainExecInfo));
    if (pRsp->subplanInfo == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  for (int32_t i = 0; i < pRsp->numOfPlans; ++i) {
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRsp->subplanInfo[i].numOfRows));
    TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pRsp->subplanInfo[i].verboseLen));
    uint64_t verboseSize = 0;
    TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, &pRsp->subplanInfo[i].verboseInfo, &verboseSize));
    if (verboseSize != pRsp->subplanInfo[i].verboseLen) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->subplanInfo[i].execCreate));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->subplanInfo[i].execStart));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->subplanInfo[i].execFirstRow));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->subplanInfo[i].execLastRow));
    TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pRsp->subplanInfo[i].execTimes));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->subplanInfo[i].execElapsed));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->subplanInfo[i].inputWaitElapsed));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->subplanInfo[i].outputWaitElapsed));
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pRsp->subplanInfo[i].inputRows));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->subplanInfo[i].vgId));
  }
  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < pRsp->numOfPlans; ++i) {
      SExplainExecInfo* info = &pRsp->subplanInfo[i];
      TAOS_CHECK_EXIT(tDecodeU32(&decoder, &info->correlationStatNum));
      if (info->correlationStatNum > 0) {
        info->pCorrelationStats = taosMemoryCalloc(info->correlationStatNum, sizeof(SExplainCorrelationStat));
        if (NULL == info->pCorrelationStats) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
      for (uint32_t j = 0; j < info->correlationStatNum; ++j) {
        SExplainCorrelationStat* stat = &info->pCorrelationStats[j];
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &stat->templateId));
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &stat->inputRows));
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &stat->calls));
        TAOS_CHECK_EXIT(tDecodeI64(&decoder, &stat->elapsedUs));
      }
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSExplainRsp(SExplainRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  if (pRsp->subplanInfo == NULL) {
    return;
  }
  for (int32_t i = 0; i < pRsp->numOfPlans; ++i) {
    SExplainExecInfo *pExec = pRsp->subplanInfo + i;
    taosMemoryFree(pExec->verboseInfo);
    taosMemoryFree(pExec->pCorrelationStats);
  }

  taosMemoryFreeClear(pRsp->subplanInfo);
}

int32_t tSerializeSBatchReq(void *buf, int32_t bufLen, SBatchReq *pReq) {
  int32_t code = 0;
  int32_t lino;
  int32_t headLen = sizeof(SMsgHead);
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t num = taosArrayGetSize(pReq->pMsgs);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  for (int32_t i = 0; i < num; ++i) {
    SBatchMsg *pMsg = taosArrayGet(pReq->pMsgs, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMsg->msgIdx));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMsg->msgType));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMsg->msgLen));
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pMsg->msg, pMsg->msgLen));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSBatchReq(void *buf, int32_t bufLen, SBatchReq *pReq) {
  int32_t   headLen = sizeof(SMsgHead);
  if (buf == NULL || bufLen < headLen) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t   code = 0;
  int32_t   lino;
  SMsgHead *pHead = buf;

  // [Security fix for finding item 224] Validate the input buffer before writing the
  // SMsgHead back into it. A nested innermost blob of 0 bytes (tDecodeBinaryAlloc returns
  // NULL) or < sizeof(SMsgHead) bytes would otherwise dereference NULL / write OOB here.
  if (buf == NULL || bufLen < (int32_t)sizeof(SMsgHead)) {
    return TSDB_CODE_INVALID_MSG;
  }

  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  if (num <= 0) {
    pReq->pMsgs = NULL;
    tEndDecode(&decoder);
    tDecoderClear(&decoder);
    return 0;
  }

  pReq->pMsgs = taosArrayInit(num, sizeof(SBatchMsg));
  if (NULL == pReq->pMsgs) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < num; ++i) {
    SBatchMsg msg = {0};
    uint64_t  msgLen = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &msg.msgIdx));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &msg.msgType));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &msg.msgLen));
    TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, &msg.msg, &msgLen));
    // msgLen is an independent wire integer while msg is sized by the embedded binary.
    // Consumers decode msg bounded by msgLen (see smGetSingleStreamProgress and
    // smDispatchStreamTriggerRsp), so a larger msgLen would read past the allocation.
    // tSerializeSBatchReq always writes the binary with exactly msgLen bytes, and every
    // batched request carries a body, so an empty blob (msg == NULL) is rejected as well.
    if (msg.msg == NULL || msg.msgLen <= 0 || (uint64_t)msg.msgLen != msgLen) {
      taosMemoryFreeClear(msg.msg);
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (NULL == taosArrayPush(pReq->pMsgs, &msg)) {
      taosMemoryFreeClear(msg.msg);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSBatchRsp(void *buf, int32_t bufLen, SBatchRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t num = taosArrayGetSize(pRsp->pRsps);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
  for (int32_t i = 0; i < num; ++i) {
    SBatchRspMsg *pMsg = taosArrayGet(pRsp->pRsps, i);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMsg->reqType));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMsg->msgIdx));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMsg->msgLen));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pMsg->rspCode));
    TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pMsg->msg, pMsg->msgLen));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSBatchRsp(void *buf, int32_t bufLen, SBatchRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  if (num <= 0) {
    pRsp->pRsps = NULL;
    tEndDecode(&decoder);

    tDecoderClear(&decoder);
    return 0;
  }

  pRsp->pRsps = taosArrayInit(num, sizeof(SBatchRspMsg));
  if (NULL == pRsp->pRsps) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < num; ++i) {
    SBatchRspMsg msg = {0};
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &msg.reqType));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &msg.msgIdx));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &msg.msgLen));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &msg.rspCode));
    uint64_t msgBinLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, &msg.msg, &msgBinLen));
    if ((uint64_t)msg.msgLen != msgBinLen) {
      taosMemoryFree(msg.msg);
      msg.msg = NULL;
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (NULL == taosArrayPush(pRsp->pRsps, &msg)) {
      taosMemoryFree(msg.msg);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    taosArrayDestroyEx(pRsp->pRsps, tFreeSBatchRspMsg);
    pRsp->pRsps = NULL;
  }
  return code;
}

int32_t tSerializeSMqAskEpReq(void *buf, int32_t bufLen, SMqAskEpReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->consumerId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->epoch));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->cgroup));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMqAskEpReq(void *buf, int32_t bufLen, SMqAskEpReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->consumerId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->epoch));
  // cgroup is the last, fixed-size field: cgroup[] is handed to C string consumers as-is, so bound
  // the decode against the array and require the payload to carry its own '\0' terminator.
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->cgroup, sizeof(pReq->cgroup)));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tDestroySMqHbRsp(SMqHbRsp *pRsp) { taosArrayDestroy(pRsp->topicPrivileges); }

int32_t tSerializeSMqHbRsp(void *buf, int32_t bufLen, SMqHbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t sz = taosArrayGetSize(pRsp->topicPrivileges);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, sz));
  for (int32_t i = 0; i < sz; ++i) {
    STopicPrivilege *privilege = (STopicPrivilege *)taosArrayGet(pRsp->topicPrivileges, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, privilege->topic));
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, privilege->noPrivilege));
  }

  if (tEncodeI32(&encoder, pRsp->debugFlag) < 0) return -1;
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMqHbRsp(void *buf, int32_t bufLen, SMqHbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t sz = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &sz));
  if (sz > 0) {
    pRsp->topicPrivileges = taosArrayInit(sz, sizeof(STopicPrivilege));
    if (NULL == pRsp->topicPrivileges) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < sz; ++i) {
      STopicPrivilege *data = taosArrayReserve(pRsp->topicPrivileges, 1);
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, data->topic));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &data->noPrivilege));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    if (tDecodeI32(&decoder, &pRsp->debugFlag) < 0) return -1;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tDestroySMqHbReq(SMqHbReq *pReq) {
  for (int i = 0; i < taosArrayGetSize(pReq->topics); i++) {
    TopicOffsetRows *vgs = taosArrayGet(pReq->topics, i);
    if (vgs) taosArrayDestroy(vgs->offsetRows);
  }
  taosArrayDestroy(pReq->topics);
}

int32_t tSerializeSMqHbReq(void *buf, int32_t bufLen, SMqHbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->consumerId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->epoch));

  int32_t sz = taosArrayGetSize(pReq->topics);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, sz));
  for (int32_t i = 0; i < sz; ++i) {
    TopicOffsetRows *vgs = (TopicOffsetRows *)taosArrayGet(pReq->topics, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, vgs->topicName));
    int32_t szVgs = taosArrayGetSize(vgs->offsetRows);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, szVgs));
    for (int32_t j = 0; j < szVgs; ++j) {
      OffsetRows *offRows = taosArrayGet(vgs->offsetRows, j);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, offRows->vgId));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, offRows->rows));
      TAOS_CHECK_EXIT(tEncodeSTqOffsetVal(&encoder, &offRows->offset));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, offRows->ever));
    }
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->pollFlag));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMqHbReq(void *buf, int32_t bufLen, SMqHbReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->consumerId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->epoch));
  int32_t sz = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &sz));
  if (sz > 0) {
    pReq->topics = taosArrayInit(sz, sizeof(TopicOffsetRows));
    if (NULL == pReq->topics) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < sz; ++i) {
      TopicOffsetRows *data = taosArrayReserve(pReq->topics, 1);
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, data->topicName));
      int32_t szVgs = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &szVgs));
      if (szVgs > 0) {
        data->offsetRows = taosArrayInit(szVgs, sizeof(OffsetRows));
        if (NULL == data->offsetRows) {
          TAOS_CHECK_EXIT(terrno);
        }
        for (int32_t j = 0; j < szVgs; ++j) {
          OffsetRows *offRows = taosArrayReserve(data->offsetRows, 1);
          TAOS_CHECK_EXIT(tDecodeI32(&decoder, &offRows->vgId));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &offRows->rows));
          TAOS_CHECK_EXIT(tDecodeSTqOffsetVal(&decoder, &offRows->offset));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &offRows->ever));
        }
      }
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->pollFlag));
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDownstreamSourceNode(SEncoder *pEncoder, SDownstreamSourceNode *pSource) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSQueryNodeAddr(pEncoder, &pSource->addr));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pSource->clientId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pSource->taskId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pSource->sId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pSource->execId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pSource->fetchMsgType));
  TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pSource->localExec));
  TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pSource->allowFollowerRead));

_exit:

  return code;
}

#define MAX_CORRELATION_PARAM_COUNT 1024
#define MAX_CORRELATION_PARAM_BYTES (16 * 1024 * 1024)

static bool correlationTypeEqual(const SDataType* pA, const SDataType* pB) {
  return pA->type == pB->type && pA->precision == pB->precision && pA->scale == pB->scale &&
         pA->bytes == pB->bytes;
}

static bool correlationTypeValid(const SDataType* pType) {
  if (!isValidDataType(pType->type) || pType->type == TSDB_DATA_TYPE_NULL || pType->bytes <= 0 ||
      pType->bytes > MAX_CORRELATION_PARAM_BYTES) {
    return false;
  }
  if (!IS_VAR_DATA_TYPE(pType->type) && pType->bytes != tDataTypes[pType->type].bytes) {
    return false;
  }
  if (IS_DECIMAL_TYPE(pType->type) &&
      (pType->precision < TSDB_DECIMAL_MIN_PRECISION ||
       pType->precision > (TSDB_DATA_TYPE_DECIMAL64 == pType->type ? TSDB_DECIMAL64_MAX_PRECISION
                                                              : TSDB_DECIMAL128_MAX_PRECISION) ||
       pType->scale > pType->precision)) {
    return false;
  }
  return true;
}

int32_t tValidateCorrelationParams(const SArray* pDefs, const SArray* pValues) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (NULL == pDefs && NULL == pValues) {
    goto _return;
  }
  QUERY_CHECK_CONDITION(NULL != pDefs && NULL != pValues, code, lino, _return, TSDB_CODE_INVALID_MSG);
  QUERY_CHECK_CONDITION(pDefs->elemSize == sizeof(SCorrelationParamDef) &&
                            pValues->elemSize == sizeof(SCorrelationWireValue),
                        code, lino, _return, TSDB_CODE_INVALID_MSG);
  int32_t count = taosArrayGetSize(pDefs);
  QUERY_CHECK_CONDITION(count <= MAX_CORRELATION_PARAM_COUNT && count == taosArrayGetSize(pValues), code, lino,
                        _return, TSDB_CODE_INVALID_MSG);
  for (int32_t i = 0; i < count; ++i) {
    const SCorrelationParamDef* pDef = taosArrayGet(pDefs, i);
    QUERY_CHECK_NULL(pDef, code, lino, _return, TSDB_CODE_INVALID_MSG);
    QUERY_CHECK_CONDITION(pDef->paramId >= 0 && correlationTypeValid(&pDef->dataType), code, lino, _return,
                          TSDB_CODE_INVALID_MSG);
    for (int32_t j = 0; j < i; ++j) {
      const SCorrelationParamDef* pPrior = taosArrayGet(pDefs, j);
      QUERY_CHECK_NULL(pPrior, code, lino, _return, TSDB_CODE_INVALID_MSG);
      QUERY_CHECK_CONDITION(pPrior->paramId != pDef->paramId, code, lino, _return, TSDB_CODE_INVALID_MSG);
    }

    const SCorrelationWireValue* pMatch = NULL;
    for (int32_t j = 0; j < count; ++j) {
      const SCorrelationWireValue* pValue = taosArrayGet(pValues, j);
      QUERY_CHECK_NULL(pValue, code, lino, _return, TSDB_CODE_INVALID_MSG);
      if (pValue->paramId != pDef->paramId) {
        continue;
      }
      QUERY_CHECK_CONDITION(NULL == pMatch, code, lino, _return, TSDB_CODE_INVALID_MSG);
      pMatch = pValue;
    }
    QUERY_CHECK_NULL(pMatch, code, lino, _return, TSDB_CODE_INVALID_MSG);
    QUERY_CHECK_CONDITION(correlationTypeEqual(&pDef->dataType, &pMatch->dataType) &&
                              pMatch->dataLen >= 0 && pMatch->dataLen <= MAX_CORRELATION_PARAM_BYTES &&
                              (!pMatch->isNull || (0 == pMatch->dataLen && NULL == pMatch->pData)) &&
                              (pMatch->isNull ||
                               (pMatch->dataLen > 0 && NULL != pMatch->pData &&
                                (IS_VAR_DATA_TYPE(pDef->dataType.type)
                                     ? pMatch->dataLen <= pDef->dataType.bytes
                                     : pMatch->dataLen == pDef->dataType.bytes))),
                          code, lino, _return, TSDB_CODE_INVALID_MSG);
    const size_t dataLen = (size_t)pMatch->dataLen;
    if (!pMatch->isNull && (IS_STR_DATA_TYPE(pDef->dataType.type) ||
                            TSDB_DATA_TYPE_GEOMETRY == pDef->dataType.type)) {
      // The payload can point into a wire frame at any byte offset.
      VarDataLenT len = 0;
      QUERY_CHECK_CONDITION(dataLen >= sizeof(len), code, lino, _return, TSDB_CODE_INVALID_MSG);
      memcpy(&len, pMatch->pData, sizeof(len));
      QUERY_CHECK_CONDITION(len == dataLen - sizeof(len), code, lino, _return, TSDB_CODE_INVALID_MSG);
    }
    if (!pMatch->isNull && IS_STR_DATA_BLOB(pDef->dataType.type)) {
      BlobDataLenT len = 0;
      QUERY_CHECK_CONDITION(dataLen >= sizeof(len), code, lino, _return, TSDB_CODE_INVALID_MSG);
      memcpy(&len, pMatch->pData, sizeof(len));
      QUERY_CHECK_CONDITION(len == dataLen - sizeof(len), code, lino, _return, TSDB_CODE_INVALID_MSG);
    }
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tEncodeCorrelationType(SEncoder* pEncoder, const SDataType* pType) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tEncodeU8(pEncoder, pType->type));
  TAOS_CHECK_EXIT(tEncodeU8(pEncoder, pType->precision));
  TAOS_CHECK_EXIT(tEncodeU8(pEncoder, pType->scale));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pType->bytes));

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tDecodeCorrelationType(SDecoder* pDecoder, SDataType* pType) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pType->type));
  TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pType->precision));
  TAOS_CHECK_EXIT(tDecodeU8(pDecoder, &pType->scale));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pType->bytes));

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tEncodeCorrelationName(SEncoder* pEncoder, const char* pName, size_t capacity) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  size_t  len = strnlen(pName, capacity);
  QUERY_CHECK_CONDITION(len < capacity, code, lino, _exit, TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(tEncodeCStrWithLen(pEncoder, pName, len));

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tDecodeCorrelationName(SDecoder* pDecoder, char* pName, size_t capacity) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  char*    pWire = NULL;
  uint32_t wireLen = 0;
  TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, (uint8_t**)&pWire, &wireLen));
  QUERY_CHECK_NULL(pWire, code, lino, _exit, TSDB_CODE_INVALID_MSG);
  // wireLen == 0 is never produced by tEncodeCorrelationName()/tEncodeCStrWithLen(), which always
  // write the trailing '\0' (empty string is wireLen == 1). tDecodeBinary() leaves pWire at the
  // decoded region end for a zero length, so a field at the end of the frame becomes a one-past-end
  // pointer; reading pWire[wireLen] then runs past the exact-sized RPC buffer (CWE-125).
  QUERY_CHECK_CONDITION(wireLen > 0 && wireLen <= capacity && '\0' == pWire[wireLen - 1] &&
                            NULL == memchr(pWire, '\0', wireLen - 1),
                        code, lino, _exit, TSDB_CODE_INVALID_MSG);
  memcpy(pName, pWire, wireLen);

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tEncodeCorrelationExecution(SEncoder* pEncoder, const SCorrelationExecution* pCtx) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->rootExecutionId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->rootQueryId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->rootClientId));
  TAOS_CHECK_EXIT(tEncodeU32(pEncoder, pCtx->executionGeneration));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->parentQueryId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->parentClientId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->parentTaskId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->parentSeriesId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pCtx->parentExecId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pCtx->templateId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pCtx->callOrdinal));
  TAOS_CHECK_EXIT(tEncodeCorrelationName(pEncoder, pCtx->user, sizeof(pCtx->user)));
  TAOS_CHECK_EXIT(tEncodeCorrelationName(pEncoder, pCtx->dbFName, sizeof(pCtx->dbFName)));
  TAOS_CHECK_EXIT(tEncodeCorrelationName(pEncoder, pCtx->timezoneName, sizeof(pCtx->timezoneName)));
  TAOS_CHECK_EXIT(tEncodeCorrelationName(pEncoder, pCtx->charsetName, sizeof(pCtx->charsetName)));

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tDecodeCorrelationExecution(SDecoder* pDecoder, SCorrelationExecution* pCtx) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->rootExecutionId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->rootQueryId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->rootClientId));
  TAOS_CHECK_EXIT(tDecodeU32(pDecoder, &pCtx->executionGeneration));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->parentQueryId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->parentClientId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->parentTaskId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->parentSeriesId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pCtx->parentExecId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pCtx->templateId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pCtx->callOrdinal));
  TAOS_CHECK_EXIT(tDecodeCorrelationName(pDecoder, pCtx->user, sizeof(pCtx->user)));
  TAOS_CHECK_EXIT(tDecodeCorrelationName(pDecoder, pCtx->dbFName, sizeof(pCtx->dbFName)));
  TAOS_CHECK_EXIT(tDecodeCorrelationName(pDecoder, pCtx->timezoneName, sizeof(pCtx->timezoneName)));
  TAOS_CHECK_EXIT(tDecodeCorrelationName(pDecoder, pCtx->charsetName, sizeof(pCtx->charsetName)));

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tEncodeCorrelationParams(SEncoder* pEncoder, const SArray* pDefs, const SArray* pValues) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t count = taosArrayGetSize(pDefs);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const SCorrelationParamDef* pDef = taosArrayGet(pDefs, i);
    QUERY_CHECK_NULL(pDef, code, lino, _exit, TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pDef->paramId));
    TAOS_CHECK_EXIT(tEncodeCorrelationType(pEncoder, &pDef->dataType));
  }
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, taosArrayGetSize(pValues)));
  for (int32_t i = 0; i < count; ++i) {
    const SCorrelationWireValue* pValue = taosArrayGet(pValues, i);
    QUERY_CHECK_NULL(pValue, code, lino, _exit, TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pValue->paramId));
    TAOS_CHECK_EXIT(tEncodeCorrelationType(pEncoder, &pValue->dataType));
    TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pValue->isNull));
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pValue->dataLen));
    TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pValue->pData, pValue->dataLen));
  }

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tDecodeCorrelationParamsImpl(SDecoder* pDecoder, int32_t count, SArray** ppDefs, SArray** ppValues,
                                            bool skip) {
  // Validate skipped parameters using borrowed wire values, including type and length checks.
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  uint8_t* pPendingData = NULL;
  if (count > 0 && *ppDefs == NULL) {
    *ppDefs = taosArrayInit(count, sizeof(SCorrelationParamDef));
    QUERY_CHECK_NULL(*ppDefs, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < count; ++i) {
    SCorrelationParamDef def = {0};
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &def.paramId));
    TAOS_CHECK_EXIT(tDecodeCorrelationType(pDecoder, &def.dataType));
    QUERY_CHECK_NULL(taosArrayPush(*ppDefs, &def), code, lino, _exit, terrno);
  }
  int32_t valueCount = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &valueCount));
  QUERY_CHECK_CONDITION(valueCount == count, code, lino, _exit, TSDB_CODE_INVALID_MSG);
  if (count > 0 && *ppValues == NULL) {
    *ppValues = taosArrayInit(count, sizeof(SCorrelationWireValue));
    QUERY_CHECK_NULL(*ppValues, code, lino, _exit, terrno);
  }
  for (int32_t i = 0; i < count; ++i) {
    SCorrelationWireValue value = {0};
    uint8_t* pWireData = NULL;
    uint32_t decodedLen = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &value.paramId));
    TAOS_CHECK_EXIT(tDecodeCorrelationType(pDecoder, &value.dataType));
    TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &value.isNull));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &value.dataLen));
    QUERY_CHECK_CONDITION(value.dataLen >= 0 && value.dataLen <= MAX_CORRELATION_PARAM_BYTES, code, lino, _exit,
                          TSDB_CODE_INVALID_MSG);
    QUERY_CHECK_CONDITION(value.isNull ? 0 == value.dataLen : value.dataLen > 0, code, lino, _exit,
                          TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pWireData, &decodedLen));
    QUERY_CHECK_CONDITION(decodedLen == value.dataLen, code, lino, _exit, TSDB_CODE_INVALID_MSG);
    if (skip) {
      value.pData = decodedLen ? pWireData : NULL;
    } else if (decodedLen > 0) {
      value.pData = taosMemoryMalloc(decodedLen);
      QUERY_CHECK_NULL(value.pData, code, lino, _exit, terrno);
      pPendingData = value.pData;
      memcpy(value.pData, pWireData, decodedLen);
    }
    QUERY_CHECK_NULL(taosArrayPush(*ppValues, &value), code, lino, _exit, terrno);
    pPendingData = NULL;
  }
  TAOS_CHECK_EXIT(tValidateCorrelationParams(*ppDefs, *ppValues));

_exit:
  taosMemoryFree(pPendingData);
  if (TSDB_CODE_SUCCESS != code) {
    uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Skipped values borrow their payload from the frame. Only their descriptors need scratch storage.
static int32_t tSkipCorrelationParams(SDecoder* decoder, int32_t count) {
  enum { inlineCapacity = 16 };
  SCorrelationParamDef defs[inlineCapacity];
  SCorrelationWireValue values[inlineCapacity];
  SArray defArray = {.capacity = inlineCapacity, .elemSize = sizeof(defs[0]), .pData = defs};
  SArray valueArray = {.capacity = inlineCapacity, .elemSize = sizeof(values[0]), .pData = values};
  bool useHeap = count > inlineCapacity;
  SArray* pDefs = useHeap ? NULL : &defArray;
  SArray* pValues = useHeap ? NULL : &valueArray;
  int32_t code = tDecodeCorrelationParamsImpl(decoder, count, &pDefs, &pValues, true);
  if (useHeap) {
    taosArrayDestroy(pDefs);
    taosArrayDestroy(pValues);
  }
  return code;
}

int32_t tSerializeSSubQueryMsg(void *buf, int32_t bufLen, SSubQueryMsg *pReq) {
  int32_t code = 0;
  int32_t lino;
  int32_t headLen = sizeof(SMsgHead);
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->sId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->queryId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->refId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->execId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->msgMask));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->subQType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->taskType));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->explain));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->needFetch));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->compress));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    TAOS_CHECK_EXIT(tEncodeCStrWithLen(&encoder, pReq->sql, pReq->sqlLen));
  }
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->msgLen));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (uint8_t *)pReq->msg, pReq->msgLen));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->clientId));

  int32_t subEndpointNum = taosArrayGetSize(pReq->subEndPoints);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, subEndpointNum));
  for (int32_t i = 0; i < subEndpointNum; ++i) {
    SDownstreamSourceNode *pSource = taosArrayGetP(pReq->subEndPoints, i);
    TAOS_CHECK_EXIT(tSerializeSDownstreamSourceNode(&encoder, pSource));
  }

  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->firstDayOfWeek));

  // batch meta txn: txnId for same-txn visibility
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->txnId));

  // Indexed tail keeps the fixed-size legacy endpoint elements unchanged.
  bool hasCorrelation = (0 != pReq->correlation.rootExecutionId);
  bool hasTemplates = (0 != pReq->correlationTemplatesLen);
  bool hasTimeInit = (0 != pReq->correlationTimeInitLen);
  int32_t nodeCount = taosArrayGetSize(pReq->pCorrelationNodeList);
  bool hasNodeList = hasTemplates && nodeCount > 0;
  if (hasCorrelation) {
    if (0 == pReq->correlation.rootQueryId || 0 == pReq->correlation.executionGeneration ||
        pReq->correlation.templateId < -1 ||
        TSDB_CODE_SUCCESS != tValidateCorrelationParams(pReq->pCorrelationParamDefs, pReq->pCorrelationParamValues)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  } else if (NULL != pReq->pCorrelationParamDefs || NULL != pReq->pCorrelationParamValues) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (hasTemplates && (NULL == pReq->pCorrelationTemplates || pReq->correlationTemplatesLen > MAX_CORRELATION_PARAM_BYTES)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (hasTimeInit && (!hasCorrelation || NULL == pReq->pCorrelationTimeInit ||
                      pReq->correlationTimeInitLen > MAX_CORRELATION_PARAM_BYTES)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (nodeCount > MAX_CORRELATION_PARAM_COUNT || (nodeCount > 0 && !hasTemplates)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  int32_t producerNum = 0;
  for (int32_t i = 0; i < subEndpointNum; ++i) {
    SDownstreamSourceNode* pSource = taosArrayGetP(pReq->subEndPoints, i);
    if (hasCorrelation && 0 == pSource->producerQueryId) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (pSource->producerQueryId != 0 && (hasCorrelation || pSource->producerQueryId != pReq->queryId)) {
      ++producerNum;
    }
  }
  if (producerNum > 0 || hasCorrelation || hasTemplates || hasTimeInit || hasNodeList) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, producerNum));
    for (int32_t i = 0; i < subEndpointNum; ++i) {
      SDownstreamSourceNode* pSource = taosArrayGetP(pReq->subEndPoints, i);
      if (pSource->producerQueryId == 0 || (!hasCorrelation && pSource->producerQueryId == pReq->queryId)) {
        continue;
      }
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, i));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, pSource->producerQueryId));
    }
  }
  if (hasCorrelation || hasTemplates || hasTimeInit || hasNodeList) {
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, 1));  // Correlation tail version.
    TAOS_CHECK_EXIT(tEncodeI8(&encoder, (hasCorrelation ? 1 : 0) | (hasTemplates ? 2 : 0) | (hasTimeInit ? 4 : 0) |
                                        (hasNodeList ? 8 : 0)));
    if (hasCorrelation) {
      TAOS_CHECK_EXIT(tEncodeCorrelationExecution(&encoder, &pReq->correlation));
      TAOS_CHECK_EXIT(tEncodeCorrelationParams(&encoder, pReq->pCorrelationParamDefs, pReq->pCorrelationParamValues));
    }
    if (hasTemplates) {
      TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->correlationTemplatesLen));
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (uint8_t*)pReq->pCorrelationTemplates, pReq->correlationTemplatesLen));
    }
    if (hasTimeInit) {
      TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->correlationTimeInitLen));
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (uint8_t*)pReq->pCorrelationTimeInit, pReq->correlationTimeInitLen));
    }
    if (hasNodeList) {
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, nodeCount));
      for (int32_t i = 0; i < nodeCount; ++i) {
        TAOS_CHECK_EXIT(tEncodeSQueryNodeLoad(&encoder, taosArrayGet(pReq->pCorrelationNodeList, i)));
      }
    }
  }
  if (pReq->allowFollowerRead) {
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, true));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSDownstreamSourceNode(SDecoder *pDecoder, SDownstreamSourceNode *pSource) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSQueryNodeAddr(pDecoder, &pSource->addr));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pSource->clientId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pSource->taskId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pSource->sId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pSource->execId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pSource->fetchMsgType));
  TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pSource->localExec));
  TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pSource->allowFollowerRead));
  pSource->type = QUERY_NODE_DOWNSTREAM_SOURCE;

_exit:

  return code;
}

int32_t tDeserializeSSubQueryMsg(void *buf, int32_t bufLen, SSubQueryMsg *pReq) {
  return tDeserializeSSubQueryMsgExt(buf, bufLen, pReq, 0);
}

int32_t tDeserializeSSubQueryMsgExt(void *buf, int32_t bufLen, SSubQueryMsg *pReq, uint32_t skipFlags) {
  const bool skipEndpoints = (skipFlags & TSDB_SUBQ_DEC_SKIP_ENDPOINTS) != 0;
  const bool skipCorrelation = (skipFlags & TSDB_SUBQ_DEC_SKIP_CORRELATION) != 0;
  uint8_t inlineSeen[32] = {0};
  uint8_t *seen = inlineSeen;
  int32_t producerNum = 0;
  int32_t   code = 0;
  int32_t   lino;
  int32_t   headLen = sizeof(SMsgHead);
  if (NULL == buf || NULL == pReq || bufLen < headLen + (int32_t)sizeof(int32_t)) {
    return TSDB_CODE_INVALID_MSG;
  }
  // The vnode and qworker inspect the same RPC buffer. Its routing header belongs to the transport.

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);
  int32_t frameLen = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &frameLen));
  if (frameLen < 0 || frameLen != bufLen - headLen - (int32_t)sizeof(int32_t)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  // The exact frame length was validated above. Decode directly inside this frame.

  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->sId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->queryId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->refId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->execId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->msgMask));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->subQType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->taskType));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->explain));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->needFetch));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->compress));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    uint8_t *sql = NULL;
    uint32_t len = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &sql, &len));
    if (len != (uint64_t)pReq->sqlLen + 1 || sql[len - 1] != 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    if (skipFlags & TSDB_SUBQ_DEC_SKIP_SQL) {
      pReq->sqlLen = 0;
    } else {
      pReq->sql = taosMemoryMalloc(len);
      if (!pReq->sql) TAOS_CHECK_EXIT(terrno);
      memcpy(pReq->sql, sql, len);
    }
  }
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->msgLen));
  uint8_t *msg = NULL;
  uint32_t len = 0;
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &msg, &len));
  if (len != pReq->msgLen) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (skipFlags & TSDB_SUBQ_DEC_SKIP_MSG) {
    pReq->msgLen = 0;
  } else if (len > 0) {
    pReq->msg = taosMemoryMalloc(len);
    if (!pReq->msg) TAOS_CHECK_EXIT(terrno);
    memcpy(pReq->msg, msg, len);
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->clientId));
  } else {
    pReq->clientId = 0;
  }

  int32_t subEndpointNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &subEndpointNum));
  if (subEndpointNum < 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  pReq->hasSubEndpoints = subEndpointNum > 0;
  if (skipEndpoints) {
    for (int32_t i = 0; i < subEndpointNum; ++i) {
      SDownstreamSourceNode source = {0};
      TAOS_CHECK_EXIT(tDeserializeSDownstreamSourceNode(&decoder, &source));
    }
  } else if (subEndpointNum > 0) {
    pReq->subEndPoints = taosArrayInit(subEndpointNum, POINTER_BYTES);
    if (NULL == pReq->subEndPoints) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < subEndpointNum; ++i) {
      SDownstreamSourceNode **ppSource = taosArrayReserve(pReq->subEndPoints, 1);
      if (NULL == ppSource) {
        TAOS_CHECK_EXIT(terrno);
      }
      *ppSource = taosMemoryCalloc(1, sizeof(SDownstreamSourceNode));
      if (NULL == *ppSource) {
        TAOS_CHECK_EXIT(terrno);
      }
      TAOS_CHECK_EXIT(tDeserializeSDownstreamSourceNode(&decoder, *ppSource));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->firstDayOfWeek));
  } else {
    /* field added in this branch; no old messages exist  -  default to epoch alignment */
    pReq->firstDayOfWeek = tsDefaultFirstDayOfWeek;
  }

  // batch meta txn: txnId for same-txn visibility
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }

  // A single remaining byte is the optional follower-read flag, including
  // after producer overrides when there is no correlation payload.
  if (decoder.size - decoder.pos > 1) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &producerNum));
    if (producerNum < 0 || producerNum > subEndpointNum) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (skipEndpoints && producerNum && subEndpointNum > (int32_t)sizeof(inlineSeen) * 8) {
      // The writer emits indices in order. Only an out-of-order producer list
      // needs a larger bitmap to preserve legacy duplicate-index validation.
      SDecoder probe = decoder;
      int32_t previous = -1;
      seen = NULL;
      for (int32_t i = 0; i < producerNum; ++i) {
        int32_t index = 0;
        uint64_t id = 0;
        TAOS_CHECK_EXIT(tDecodeI32(&probe, &index));
        TAOS_CHECK_EXIT(tDecodeU64(&probe, &id));
        if (index <= previous) {
          seen = taosMemoryCalloc(((size_t)subEndpointNum + 7) / 8, 1);
          if (!seen) TAOS_CHECK_EXIT(terrno);
          break;
        }
        previous = index;
      }
    }
    for (int32_t i = 0; i < producerNum; ++i) {
      int32_t index = -1;
      uint64_t producerQueryId = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &index));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &producerQueryId));
      if (index < 0 || index >= subEndpointNum || 0 == producerQueryId) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (skipEndpoints) {
        if (seen) {
          uint8_t bit = 1U << (index % 8);
          if (seen[index / 8] & bit) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          seen[index / 8] |= bit;
        }
        continue;
      }
      SDownstreamSourceNode* pSource = taosArrayGetP(pReq->subEndPoints, index);
      if (0 != pSource->producerQueryId) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      pSource->producerQueryId = producerQueryId;
    }
  }
  if (decoder.size - decoder.pos > 1) {
    int8_t version = 0;
    int8_t flags = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &version));
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &flags));
    if (version != 1 || flags <= 0 || (flags & ~15) != 0 || ((flags & 4) && !(flags & 1)) ||
        ((flags & 8) && !(flags & 2))) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (flags & 1) {
      TAOS_CHECK_EXIT(tDecodeCorrelationExecution(&decoder, &pReq->correlation));
      if (0 == pReq->correlation.rootExecutionId || 0 == pReq->correlation.rootQueryId ||
          0 == pReq->correlation.executionGeneration ||
          pReq->correlation.templateId < -1) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      int32_t count = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
      if (count < 0 || count > MAX_CORRELATION_PARAM_COUNT) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (skipCorrelation) {
        TAOS_CHECK_EXIT(tSkipCorrelationParams(&decoder, count));
      } else {
        TAOS_CHECK_EXIT(tDecodeCorrelationParamsImpl(&decoder, count, &pReq->pCorrelationParamDefs,
                                                    &pReq->pCorrelationParamValues, false));
      }
      if (producerNum != subEndpointNum) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      if (skipCorrelation) memset(&pReq->correlation, 0, sizeof(pReq->correlation));
    }
    if (flags & 2) {
      uint8_t* pWire = NULL;
      uint32_t decodedLen = 0;
      TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->correlationTemplatesLen));
      if (0 == pReq->correlationTemplatesLen || pReq->correlationTemplatesLen > MAX_CORRELATION_PARAM_BYTES) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pWire, &decodedLen));
      if (decodedLen != pReq->correlationTemplatesLen) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (skipCorrelation) {
        pReq->correlationTemplatesLen = 0;
      } else {
        pReq->pCorrelationTemplates = taosMemoryMalloc(decodedLen);
        if (NULL == pReq->pCorrelationTemplates) {
          TAOS_CHECK_EXIT(terrno);
        }
        memcpy(pReq->pCorrelationTemplates, pWire, decodedLen);
      }
    }
    if (flags & 4) {
      uint8_t* pWire = NULL;
      uint32_t decodedLen = 0;
      TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->correlationTimeInitLen));
      if (0 == pReq->correlationTimeInitLen || pReq->correlationTimeInitLen > MAX_CORRELATION_PARAM_BYTES) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      TAOS_CHECK_EXIT(tDecodeBinary(&decoder, &pWire, &decodedLen));
      if (decodedLen != pReq->correlationTimeInitLen) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (skipCorrelation) {
        pReq->correlationTimeInitLen = 0;
      } else {
        pReq->pCorrelationTimeInit = taosMemoryMalloc(decodedLen);
        if (NULL == pReq->pCorrelationTimeInit) {
          TAOS_CHECK_EXIT(terrno);
        }
        memcpy(pReq->pCorrelationTimeInit, pWire, decodedLen);
      }
    }
    if (flags & 8) {
      int32_t count = 0;
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &count));
      if (count <= 0 || count > MAX_CORRELATION_PARAM_COUNT) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (!skipCorrelation) {
        pReq->pCorrelationNodeList = taosArrayInit(count, sizeof(SQueryNodeLoad));
        if (!pReq->pCorrelationNodeList) TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < count; ++i) {
        SQueryNodeLoad node = {0};
        TAOS_CHECK_EXIT(tDecodeSQueryNodeLoad(&decoder, &node));
        if (!skipCorrelation && NULL == taosArrayPush(pReq->pCorrelationNodeList, &node)) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pReq->allowFollowerRead));
  } else {
    pReq->allowFollowerRead = false;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }


_exit:
  if (seen != inlineSeen) taosMemoryFree(seen);
  tDecoderClear(&decoder);
  if (code != 0) {
    tFreeSSubQueryMsg(pReq);
  }
  return code;
}

void tFreeSSubQueryMsg(SSubQueryMsg *pReq) {
  if (NULL == pReq) {
    return;
  }

  taosMemoryFreeClear(pReq->sql);
  taosMemoryFreeClear(pReq->msg);
  taosArrayDestroyP(pReq->subEndPoints, NULL);
  pReq->subEndPoints = NULL;
  taosArrayDestroy(pReq->pCorrelationParamDefs);
  pReq->pCorrelationParamDefs = NULL;
  if (NULL != pReq->pCorrelationParamValues) {
    for (int32_t i = 0; i < taosArrayGetSize(pReq->pCorrelationParamValues); ++i) {
      SCorrelationWireValue* pValue = taosArrayGet(pReq->pCorrelationParamValues, i);
      taosMemoryFree(pValue->pData);
    }
    taosArrayDestroy(pReq->pCorrelationParamValues);
    pReq->pCorrelationParamValues = NULL;
  }
  taosMemoryFreeClear(pReq->pCorrelationTemplates);
  taosMemoryFreeClear(pReq->pCorrelationTimeInit);
  taosArrayDestroy(pReq->pCorrelationNodeList);
  pReq->pCorrelationNodeList = NULL;
}

static int32_t tEncodeForeignScanFilter(SEncoder* pEncoder, uint64_t scanParamId,
                                        int32_t filterCondLen, const char* filterCondJson) {
  if (filterCondLen < 0 || (filterCondLen > 0 && filterCondJson == NULL)) {
    return TSDB_CODE_INVALID_PARA;
  }

  TAOS_CHECK_RETURN(tEncodeU64(pEncoder, scanParamId));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, filterCondLen));
  if (filterCondLen > 0) {
    TAOS_CHECK_RETURN(tEncodeBinary(pEncoder, (const uint8_t *)filterCondJson, filterCondLen));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeForeignScanFilter(SDecoder* pDecoder, uint64_t* pScanParamId,
                                        int32_t* pFilterCondLen, char** pFilterCondJson) {
  uint8_t* pBuf = NULL;
  uint32_t len = 0;

  *pFilterCondJson = NULL;
  TAOS_CHECK_RETURN(tDecodeU64(pDecoder, pScanParamId));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, pFilterCondLen));
  if (*pFilterCondLen < 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (*pFilterCondLen == 0) {
    return TSDB_CODE_SUCCESS;
  }

  TAOS_CHECK_RETURN(tDecodeBinary(pDecoder, &pBuf, &len));
  if (len != (uint32_t)*pFilterCondLen) {
    return TSDB_CODE_INVALID_MSG;
  }
  *pFilterCondJson = taosMemoryMalloc((size_t)*pFilterCondLen + 1);
  if (*pFilterCondJson == NULL) {
    return terrno;
  }
  TAOS_MEMCPY(*pFilterCondJson, pBuf, *pFilterCondLen);
  (*pFilterCondJson)[*pFilterCondLen] = '\0';
  return TSDB_CODE_SUCCESS;
}

/*
 * Encode one foreign table entry used by a batch FederatedScan parameter.
 *
 * @param pEncoder Destination encoder.
 * @param pTable Foreign table entry to encode.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code.
 */
static int32_t tEncodeSForeignTableInfo(SEncoder* pEncoder, const SForeignTableInfo* pTable, bool withSchema) {
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pTable->dbName));
  if (withSchema) {
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pTable->schemaName));
  }
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pTable->tableName));
  size_t colSize = taosArrayGetSize(pTable->colMap);
  if (colSize > TSDB_MAX_COLUMNS) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t colNum = (int32_t)colSize;
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, colNum));
  for (int32_t i = 0; i < colNum; ++i) {
    SColIdNameKV* pCol = taosArrayGet(pTable->colMap, i);
    if (pCol == NULL) {
      return terrno;
    }
    TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pCol->colId));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pCol->colName));
  }
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pTable->dstPrecision));
  TAOS_CHECK_RETURN(tEncodeBool(pEncoder, pTable->tagCond != NULL && pTable->tagCondLen > 0));
  if (pTable->tagCond != NULL && pTable->tagCondLen > 0) {
    TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pTable->tagCondLen));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pTable->tagCond));
  }
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pTable->rowLimit));
  if (pTable->pPushedCond != NULL &&
      (pTable->pPushedCondJson == NULL || pTable->pPushedCondJson[0] == '\0')) {
    return TSDB_CODE_INVALID_PARA;
  }
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pTable->pPushedCondJson != NULL ? pTable->pPushedCondJson : ""));
  TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pTable->virtualChildUid));
  TAOS_CHECK_RETURN(tEncodeForeignScanFilter(pEncoder, pTable->scanParamId,
                                             pTable->filterCondLen, pTable->filterCondJson));
  return TSDB_CODE_SUCCESS;
}

/*
 * Decode one foreign table entry and initialize all owned members.
 *
 * @param pDecoder Source decoder.
 * @param pTable Output foreign table entry.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code.
 */
static int32_t tDecodeSForeignTableInfo(SDecoder* pDecoder, SForeignTableInfo* pTable, bool withSchema) {
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pTable->dbName));
  if (withSchema) {
    TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pTable->schemaName));
  }
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pTable->tableName));
  int32_t colNum = 0;
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &colNum));
  if (colNum < 0 || colNum > TSDB_MAX_COLUMNS) {
    return TSDB_CODE_INVALID_MSG;
  }
  pTable->colMap = taosArrayInit(colNum, sizeof(SColIdNameKV));
  if (pTable->colMap == NULL) {
    return terrno;
  }
  for (int32_t i = 0; i < colNum; ++i) {
    SColIdNameKV col = {0};
    TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &col.colId));
    TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, col.colName));
    if (taosArrayPush(pTable->colMap, &col) == NULL) {
      return terrno;
    }
  }
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pTable->dstPrecision));
  bool hasTagCond = false;
  TAOS_CHECK_RETURN(tDecodeBool(pDecoder, &hasTagCond));
  if (hasTagCond) {
    TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pTable->tagCondLen));
    TAOS_CHECK_RETURN(tDecodeCStrAlloc(pDecoder, &pTable->tagCond));
  }
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pTable->rowLimit));
  TAOS_CHECK_RETURN(tDecodeCStrAlloc(pDecoder, &pTable->pPushedCondJson));
  TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pTable->virtualChildUid));
  TAOS_CHECK_RETURN(tDecodeForeignScanFilter(pDecoder, &pTable->scanParamId,
                                             &pTable->filterCondLen, &pTable->filterCondJson));
  return TSDB_CODE_SUCCESS;
}

static void tDestroyDecodedSForeignTableInfo(void* pData) {
  SForeignTableInfo* pTable = pData;
  if (pTable == NULL) {
    return;
  }

  taosArrayDestroy(pTable->colMap);
  taosMemoryFree(pTable->tagCond);
  taosMemoryFree(pTable->filterCondJson);
  taosMemoryFree(pTable->pPushedCondJson);
}

enum {
  // Legacy payloads store colNum here. Values past the valid column limit mark
  // explicit headers without colliding with a valid legacy message:
  //   V2 - parameter type / colNum / batchNum, no schema anywhere.
  //   V3 - V2 plus an explicit schema segment (param level, and per table for
  //        batch payloads). An old decoder reads V3 as an out-of-range colNum
  //        and rejects the message cleanly instead of misaligning the stream.
  TMSG_FEDERATED_SCAN_CODEC_V2_MARKER = TSDB_MAX_COLUMNS + 1,
  TMSG_FEDERATED_SCAN_CODEC_V3_MARKER = TSDB_MAX_COLUMNS + 2,
  TMSG_FEDERATED_SCAN_CODEC_V4_MARKER = TSDB_MAX_COLUMNS + 3,
  TMSG_MIN_FOREIGN_TABLE_WIRE_BYTES = 40,
};

int32_t tSerializeSOperatorParam(SEncoder *pEncoder, SOperatorParam *pOpParam) {
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pOpParam->opType));
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pOpParam->downstreamIdx));
  TAOS_CHECK_RETURN(tEncodeBool(pEncoder, pOpParam->reUse));

  switch (pOpParam->opType) {
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE: {
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN: {
      STagScanOperatorParam *pTagScan = (STagScanOperatorParam *)pOpParam->value;
      TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pTagScan->vcUid));
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN: {
      SSysTableScanOperatorParam* pSysScan = (SSysTableScanOperatorParam*)pOpParam->value;
      int32_t                     reqNum = pSysScan->pVtbRefReqs ? taosArrayGetSize(pSysScan->pVtbRefReqs) : 0;

      TAOS_CHECK_RETURN(tEncodeI32(pEncoder, reqNum));
      for (int32_t i = 0; i < reqNum; ++i) {
        SSysTableScanVtbRefReq* pReq = taosArrayGet(pSysScan->pVtbRefReqs, i);
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pReq->vgId));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->dbName));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->tbName));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->colName));
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN: {
      STableScanOperatorParam *pScan = (STableScanOperatorParam *)pOpParam->value;

      TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pScan->paramType));
      switch (pScan->paramType) {
        case DYN_TYPE_SCAN_PARAM: {
          TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pScan->tableSeq));

          // uid list
          int32_t uidNum = taosArrayGetSize(pScan->pUidList);
          TAOS_CHECK_RETURN(tEncodeI32(pEncoder, uidNum));
          for (int32_t m = 0; m < uidNum; ++m) {
            int64_t *pUid = taosArrayGet(pScan->pUidList, m);
            TAOS_CHECK_RETURN(tEncodeI64(pEncoder, *pUid));
          }

          // org table info
          if (pScan->pOrgTbInfo) {
            TAOS_CHECK_RETURN(tEncodeBool(pEncoder, true));
            TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pScan->pOrgTbInfo->vgId));
            TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pScan->pOrgTbInfo->tbName));
            int32_t num = taosArrayGetSize(pScan->pOrgTbInfo->colMap);
            TAOS_CHECK_RETURN(tEncodeI32(pEncoder, num));
            for (int32_t i = 0; i < num; ++i) {
              SColIdNameKV *pColKV = taosArrayGet(pScan->pOrgTbInfo->colMap, i);
              TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pColKV->colId));
              TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pColKV->colName));
            }
            TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pScan->pOrgTbInfo->srcPrecision));
            TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pScan->pOrgTbInfo->dstPrecision));
          } else {
            TAOS_CHECK_RETURN(tEncodeBool(pEncoder, false));
          }

          TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pScan->window.skey));
          TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pScan->window.ekey));
          TAOS_CHECK_RETURN(tEncodeBool(pEncoder, pScan->isNewParam));
          TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pScan->groupid));

          // batch table info
          int32_t orgTbInfoNum = taosArrayGetSize(pScan->pBatchTbInfo);
          TAOS_CHECK_RETURN(tEncodeI32(pEncoder, orgTbInfoNum));
          for (int32_t m = 0; m < orgTbInfoNum; ++m) {
            SOrgTbInfo *pInfo = taosArrayGet(pScan->pBatchTbInfo, m);
            if (pInfo == NULL) {
              TAOS_CHECK_RETURN(terrno);
            }
            TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pInfo->vgId));
            TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pInfo->tbName));
            int32_t num = taosArrayGetSize(pInfo->colMap);
            TAOS_CHECK_RETURN(tEncodeI32(pEncoder, num));
            for (int32_t i = 0; i < num; ++i) {
              SColIdNameKV *pColKV = taosArrayGet(pInfo->colMap, i);
              if (pColKV == NULL) {
                TAOS_CHECK_RETURN(terrno);
              }
            TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pColKV->colId));
            TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pColKV->colName));
            }
            TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pInfo->srcPrecision));
            TAOS_CHECK_RETURN(tEncodeU8(pEncoder, pInfo->dstPrecision));
          }

          // tag list
          int32_t tagNum = taosArrayGetSize(pScan->pTagList);
          TAOS_CHECK_RETURN(tEncodeI32(pEncoder, tagNum));
          for (int32_t m = 0; m < tagNum; ++m) {
            STagVal *pTag = taosArrayGet(pScan->pTagList, m);
            if (pTag == NULL) {
              TAOS_CHECK_RETURN(terrno);
            }
            TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pTag->cid));
            TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pTag->type));
            if (IS_VAR_DATA_TYPE(pTag->type)) {
              // The existing decoder maps a zero-length binary to pData == NULL,
              // which is the runtime representation of a NULL variable tag.
              uint32_t len = pTag->pData == NULL ? 0 : pTag->nData;
              TAOS_CHECK_RETURN(tEncodeBinary(pEncoder, pTag->pData, len));
            } else {
              TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pTag->i64));
            }
          }

          // scan type
          TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pScan->dynType));
          break;
        }
        case NOTIFY_TYPE_SCAN_PARAM: {
          // notify info
          TAOS_CHECK_RETURN(tEncodeBool(pEncoder, pScan->notifyToProcess));
          TAOS_CHECK_RETURN(tEncodeI64(pEncoder, (int64_t)(pScan->notifyTs)));
          TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pScan->groupid));
          TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pScan->notifyPhase));
          TAOS_CHECK_RETURN(tEncodeU64(pEncoder,
                                      pScan->notifyScanGroupId));
          break;
        }
        default:
          TAOS_CHECK_RETURN(TSDB_CODE_INVALID_PARA);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN: {
      SForeignScanOperatorParam *pFsParam = (SForeignScanOperatorParam *)pOpParam->value;
      TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->sourceName));
      TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->dbName));
      TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->tableName));

      size_t colSize = taosArrayGetSize(pFsParam->colMap);
      size_t batchSize = taosArrayGetSize(pFsParam->pBatchTables);
      if (colSize > TSDB_MAX_COLUMNS || batchSize > INT32_MAX) {
        return TSDB_CODE_INVALID_PARA;
      }
      int32_t colNum = (int32_t)colSize;
      int32_t batchNum = (int32_t)batchSize;

      // The schema segment was added after the base 3.4.4 layout.  Keep
      // emitting the original payload when no schema is present so older
      // peers can still decode it; use the V3 header only when a schema has
      // to be carried.
      bool withSchema = ('\0' != pFsParam->schemaName[0]);
      for (int32_t i = 0; i < batchNum && !withSchema; ++i) {
        SForeignTableInfo* pTable = taosArrayGet(pFsParam->pBatchTables, i);
        if (pTable != NULL && '\0' != pTable->schemaName[0]) {
          withSchema = true;
        }
      }

      bool withReferences = pFsParam->bindingKind != VTABLE_BINDING_LEGACY;
      for (int32_t i = 0; i < batchNum; ++i) {
        const SForeignTableInfo* pTable = taosArrayGet(pFsParam->pBatchTables, i);
        if (NULL != pTable && pTable->bindingKind != VTABLE_BINDING_LEGACY) withReferences = true;
      }
      withSchema = withSchema || withReferences;

      if (pFsParam->paramType == FOREIGN_SCAN_PARAM_BATCH) {
        if (colNum != 0 || batchNum <= 0) {
          return TSDB_CODE_INVALID_PARA;
        }
        TAOS_CHECK_RETURN(tEncodeI32(
            pEncoder, withReferences ? TMSG_FEDERATED_SCAN_CODEC_V4_MARKER
                        : withSchema ? TMSG_FEDERATED_SCAN_CODEC_V3_MARKER
                                     : TMSG_FEDERATED_SCAN_CODEC_V2_MARKER));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pFsParam->paramType));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, colNum));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, batchNum));
        if (withSchema) {
          TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->schemaName));
        }
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pFsParam->sourceMetaVersion));
        TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pFsParam->dstPrecision));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pFsParam->groupId));
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pFsParam->window.skey));
        TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pFsParam->window.ekey));
        TAOS_CHECK_RETURN(tEncodeBool(pEncoder, pFsParam->isNewParam));
        for (int32_t i = 0; i < batchNum; ++i) {
          SForeignTableInfo* pTable = taosArrayGet(pFsParam->pBatchTables, i);
          if (pTable == NULL) {
            return terrno;
          }
          TAOS_CHECK_RETURN(tEncodeSForeignTableInfo(pEncoder, pTable, withSchema));
        }
        if (withReferences) {
          for (int32_t i = 0; i < batchNum; ++i) {
            const SForeignTableInfo* pTable = taosArrayGet(pFsParam->pBatchTables, i);
            TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pTable->bindingKind));
            TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pTable->referenceAlias));
            TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pTable->timeColumn));
            TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pTable->referenceUid));
            TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pTable->expectedRversion));
          }
        }

        break;
      }
      if (pFsParam->paramType != FOREIGN_SCAN_PARAM_SINGLE || batchNum != 0) {
        return TSDB_CODE_INVALID_PARA;
      }

      if (withSchema) {
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, withReferences ? TMSG_FEDERATED_SCAN_CODEC_V4_MARKER
                                                             : TMSG_FEDERATED_SCAN_CODEC_V3_MARKER));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pFsParam->paramType));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, colNum));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, 0));  // batchNum
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->schemaName));
      } else {
        // Original single-table layout: colNum directly after tableName.
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, colNum));
      }
      for (int32_t i = 0; i < colNum; ++i) {
        SColIdNameKV *pColKV = taosArrayGet(pFsParam->colMap, i);
        if (pColKV == NULL) {
          TAOS_CHECK_RETURN(terrno);
        }
        TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pColKV->colId));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pColKV->colName));
      }
      TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pFsParam->dstPrecision));
      if (pFsParam->tagCond != NULL && pFsParam->tagCondLen > 0) {
        TAOS_CHECK_RETURN(tEncodeBool(pEncoder, true));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pFsParam->tagCondLen));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->tagCond));
      } else {
        TAOS_CHECK_RETURN(tEncodeBool(pEncoder, false));
      }
      TAOS_CHECK_RETURN(tEncodeForeignScanFilter(pEncoder, pFsParam->scanParamId,
                                                 pFsParam->filterCondLen,
                                                 pFsParam->filterCondJson));
      if (withReferences) {
        TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pFsParam->bindingKind));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->referenceAlias));
        TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pFsParam->timeColumn));
        TAOS_CHECK_RETURN(tEncodeU64(pEncoder, pFsParam->referenceUid));
        TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pFsParam->expectedRversion));
      }
      break;
    }
    default:
      return TSDB_CODE_INVALID_PARA;
  }

  int32_t n = taosArrayGetSize(pOpParam->pChildren);
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, n));
  for (int32_t i = 0; i < n; ++i) {
    SOperatorParam *pChild = *(SOperatorParam **)taosArrayGet(pOpParam->pChildren, i);
    TAOS_CHECK_RETURN(tSerializeSOperatorParam(pEncoder, pChild));
  }

  return 0;
}

static int32_t tDeserializeSOperatorParamDepth(SDecoder *pDecoder, SOperatorParam *pOpParam, int32_t depth) {
  if (depth >= TSDB_MAX_OPERATOR_PARAM_DEPTH) {
    return TSDB_CODE_INVALID_MSG;
  }

  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, (int32_t *)&pOpParam->opType));
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pOpParam->downstreamIdx));
  TAOS_CHECK_RETURN(tDecodeBool(pDecoder, &pOpParam->reUse));

  switch (pOpParam->opType) {
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE: {
      pOpParam->value = NULL;
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN: {
      pOpParam->value = taosMemoryMalloc(sizeof(STagScanOperatorParam));
      if (NULL == pOpParam->value) {
        TAOS_CHECK_RETURN(terrno);
      }
      STagScanOperatorParam *pTagScan = pOpParam->value;
      TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pTagScan->vcUid));
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN: {
      pOpParam->value = taosMemoryCalloc(1, sizeof(SSysTableScanOperatorParam));
      if (NULL == pOpParam->value) {
        TAOS_CHECK_RETURN(terrno);
      }

      SSysTableScanOperatorParam* pSysScan = pOpParam->value;
      int32_t                     reqNum = 0;
      TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &reqNum));
      if (reqNum > 0) {
        pSysScan->pVtbRefReqs = taosArrayInit(reqNum, sizeof(SSysTableScanVtbRefReq));
        if (NULL == pSysScan->pVtbRefReqs) {
          TAOS_CHECK_RETURN(terrno);
        }

        for (int32_t i = 0; i < reqNum; ++i) {
          SSysTableScanVtbRefReq req = {0};
          TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &req.vgId));
          TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, req.dbName));
          TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, req.tbName));
          TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, req.colName));
          if (taosArrayPush(pSysScan->pVtbRefReqs, &req) == NULL) {
            TAOS_CHECK_RETURN(terrno);
          }
        }
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN: {
      pOpParam->value = taosMemoryCalloc(1, sizeof(STableScanOperatorParam));
      if (NULL == pOpParam->value) {
        TAOS_CHECK_RETURN(terrno);
      }
      STableScanOperatorParam *pScan = pOpParam->value;

      TAOS_CHECK_RETURN(tDecodeI32(pDecoder, (int32_t *)&pScan->paramType));
      switch (pScan->paramType) {
        case DYN_TYPE_SCAN_PARAM: {
          TAOS_CHECK_RETURN(tDecodeI8(pDecoder, (int8_t *)&pScan->tableSeq));

          // uid list
          int32_t uidNum = 0;
          int64_t uid = 0;
          TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &uidNum));
          if (uidNum > 0) {
            pScan->pUidList = taosArrayInit(uidNum, sizeof(int64_t));
            if (NULL == pScan->pUidList) {
              TAOS_CHECK_RETURN(terrno);
            }

            for (int32_t m = 0; m < uidNum; ++m) {
              TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &uid));
              if (taosArrayPush(pScan->pUidList, &uid) == NULL) {
                TAOS_CHECK_RETURN(terrno);
              }
            }
          } else {
            pScan->pUidList = NULL;
          }

          // org table info
          bool hasTbInfo = false;
          TAOS_CHECK_RETURN(tDecodeBool(pDecoder, &hasTbInfo));
          if (hasTbInfo) {
            pScan->pOrgTbInfo = taosMemoryCalloc(1, sizeof(SOrgTbInfo));
            if (NULL == pScan->pOrgTbInfo) {
              TAOS_CHECK_RETURN(terrno);
            }
            TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pScan->pOrgTbInfo->vgId));
            TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pScan->pOrgTbInfo->tbName));
            int32_t num = 0;
            TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &num));
            // Each column takes at least colId (int16) + an empty CStr length prefix (1 byte).
            if (num < 0 || (uint32_t)num > TD_CODER_REMAIN_CAPACITY(pDecoder) / (sizeof(int16_t) + 1)) {
              TAOS_CHECK_RETURN(TSDB_CODE_INVALID_MSG);
            }
            pScan->pOrgTbInfo->colMap = taosArrayInit(num, sizeof(SColIdNameKV));
            if (NULL == pScan->pOrgTbInfo->colMap) {
              TAOS_CHECK_RETURN(terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY);
            }
            for (int32_t i = 0; i < num; ++i) {
              SColIdNameKV pColKV;
              TAOS_CHECK_RETURN(tDecodeI16(pDecoder, (int16_t *)&(pColKV.colId)));
              TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pColKV.colName));
              if (taosArrayPush(pScan->pOrgTbInfo->colMap, &pColKV) == NULL) {
                TAOS_CHECK_RETURN(terrno);
              }
            }
            TAOS_CHECK_RETURN(tDecodeU8(pDecoder, &pScan->pOrgTbInfo->srcPrecision));
            if (!tDecodeIsEnd(pDecoder)) {
              TAOS_CHECK_RETURN(tDecodeU8(pDecoder, &pScan->pOrgTbInfo->dstPrecision));
            }
          } else {
            pScan->pOrgTbInfo = NULL;
          }

          TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pScan->window.skey));
          TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pScan->window.ekey));
          TAOS_CHECK_RETURN(tDecodeBool(pDecoder, &pScan->isNewParam));
          TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pScan->groupid));

          // batch table info
          int32_t orgTbInfoNum = 0;
          TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &orgTbInfoNum));
          if (orgTbInfoNum > 0) {
            pScan->pBatchTbInfo = taosArrayInit(orgTbInfoNum, sizeof(SOrgTbInfo));
            if (NULL == pScan->pBatchTbInfo) {
              TAOS_CHECK_RETURN(terrno);
            }
            for (int32_t m = 0; m < orgTbInfoNum; ++m) {
              SOrgTbInfo info = {.srcPrecision = UINT8_MAX, .dstPrecision = UINT8_MAX};
              TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &info.vgId));
              TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, info.tbName));
              int32_t num = 0;
              TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &num));
              info.colMap = taosArrayInit(num, sizeof(SColIdNameKV));
              if (NULL == info.colMap) {
                TAOS_CHECK_RETURN(terrno);
              }
              for (int32_t i = 0; i < num; ++i) {
                SColIdNameKV pColKV;
                TAOS_CHECK_RETURN(tDecodeI16(pDecoder, (int16_t *)&(pColKV.colId)));
                TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pColKV.colName));
                if (taosArrayPush(info.colMap, &pColKV) == NULL) {
                  TAOS_CHECK_RETURN(terrno);
                }
              }
              TAOS_CHECK_RETURN(tDecodeU8(pDecoder, &info.srcPrecision));
              if (!tDecodeIsEnd(pDecoder)) {
                TAOS_CHECK_RETURN(tDecodeU8(pDecoder, &info.dstPrecision));
              }
              if (taosArrayPush(pScan->pBatchTbInfo, &info) == NULL) {
                TAOS_CHECK_RETURN(terrno);
              }
            }
          } else {
            pScan->pBatchTbInfo = NULL;
          }

          // tag list
          int32_t tagNum = 0;
          TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &tagNum));
          if (tagNum > 0) {
            pScan->pTagList = taosArrayInit(tagNum, sizeof(STagVal));
            if (NULL == pScan->pTagList) {
              TAOS_CHECK_RETURN(terrno);
            }
            for (int32_t m = 0; m < tagNum; ++m) {
              STagVal pTag = {0};
              TAOS_CHECK_RETURN(tDecodeI16(pDecoder, (int16_t *)&pTag.cid));
              TAOS_CHECK_RETURN(tDecodeI8(pDecoder, (int8_t *)&pTag.type));
              if (IS_VAR_DATA_TYPE(pTag.type)) {
                TAOS_CHECK_RETURN(tDecodeBinaryAlloc(pDecoder, (void **)&pTag.pData, (uint64_t *)&pTag.nData));
              } else {
                TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pTag.i64));
              }
              if (taosArrayPush(pScan->pTagList, &pTag) == NULL) {
                TAOS_CHECK_RETURN(terrno);
              }
            }
          } else {
            pScan->pTagList = NULL;
          }

          // scan type
          TAOS_CHECK_RETURN(tDecodeI32(pDecoder, (int32_t *)&pScan->dynType));
          break;
        }
        case NOTIFY_TYPE_SCAN_PARAM: {
          // notify info
          TAOS_CHECK_RETURN(tDecodeBool(pDecoder, &pScan->notifyToProcess));
          TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pScan->notifyTs));
          TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pScan->groupid));
          TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pScan->notifyPhase));
          TAOS_CHECK_RETURN(tDecodeU64(pDecoder,
                                      &pScan->notifyScanGroupId));
          break;
        }
        default:
          TAOS_CHECK_RETURN(TSDB_CODE_INVALID_PARA);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN: {
      pOpParam->value = taosMemoryCalloc(1, sizeof(SForeignScanOperatorParam));
      if (NULL == pOpParam->value) {
        TAOS_CHECK_RETURN(terrno);
      }
      SForeignScanOperatorParam *pFsParam = pOpParam->value;
      pFsParam->paramType = FOREIGN_SCAN_PARAM_SINGLE;
      TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pFsParam->sourceName));
      TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pFsParam->dbName));
      TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pFsParam->tableName));

      int32_t wireHeader = 0;
      int32_t paramType = FOREIGN_SCAN_PARAM_SINGLE;
      int32_t colNum = 0;
      int32_t batchNum = 0;
      bool    withSchema = false;
      bool    withReferences = false;
      TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &wireHeader));
      if (wireHeader == TMSG_FEDERATED_SCAN_CODEC_V2_MARKER ||
          wireHeader == TMSG_FEDERATED_SCAN_CODEC_V3_MARKER ||
          wireHeader == TMSG_FEDERATED_SCAN_CODEC_V4_MARKER) {
        withReferences = wireHeader == TMSG_FEDERATED_SCAN_CODEC_V4_MARKER;
        withSchema = withReferences || wireHeader == TMSG_FEDERATED_SCAN_CODEC_V3_MARKER;
        TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &paramType));
        TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &colNum));
        TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &batchNum));
        if (withSchema) {
          TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pFsParam->schemaName));
        }
      } else {
        // Original single-table payload: colNum directly after tableName.
        colNum = wireHeader;
      }

      if (paramType != FOREIGN_SCAN_PARAM_SINGLE && paramType != FOREIGN_SCAN_PARAM_BATCH) {
        return TSDB_CODE_INVALID_MSG;
      }
      if (colNum < 0 || colNum > TSDB_MAX_COLUMNS || batchNum < 0) {
        return TSDB_CODE_INVALID_MSG;
      }
      if ((paramType == FOREIGN_SCAN_PARAM_SINGLE && batchNum != 0) ||
          (paramType == FOREIGN_SCAN_PARAM_BATCH && (colNum != 0 || batchNum == 0))) {
        return TSDB_CODE_INVALID_MSG;
      }
      if (paramType == FOREIGN_SCAN_PARAM_BATCH &&
          (uint32_t)batchNum >
              TD_CODER_REMAIN_CAPACITY(pDecoder) /
                  TMSG_MIN_FOREIGN_TABLE_WIRE_BYTES) {
        return TSDB_CODE_INVALID_MSG;
      }

      pFsParam->paramType = (EForeignScanParamType)paramType;
      if (pFsParam->paramType == FOREIGN_SCAN_PARAM_BATCH) {
        TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pFsParam->sourceMetaVersion));
        TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pFsParam->dstPrecision));
        TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pFsParam->groupId));
        TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pFsParam->window.skey));
        TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pFsParam->window.ekey));
        TAOS_CHECK_RETURN(tDecodeBool(pDecoder, &pFsParam->isNewParam));
        SArray* pBatchTables = taosArrayInit(batchNum, sizeof(SForeignTableInfo));
        if (pBatchTables == NULL) {
          TAOS_CHECK_RETURN(terrno);
        }
        for (int32_t i = 0; i < batchNum; ++i) {
          SForeignTableInfo table = {0};
          int32_t code = tDecodeSForeignTableInfo(pDecoder, &table, withSchema);
          if (code != TSDB_CODE_SUCCESS) {
            tDestroyDecodedSForeignTableInfo(&table);
            taosArrayDestroyEx(pBatchTables,
                               tDestroyDecodedSForeignTableInfo);
            TAOS_CHECK_RETURN(code);
          }
          if (taosArrayPush(pBatchTables, &table) == NULL) {
            code = terrno;
            tDestroyDecodedSForeignTableInfo(&table);
            taosArrayDestroyEx(pBatchTables,
                               tDestroyDecodedSForeignTableInfo);
            TAOS_CHECK_RETURN(code);
          }
        }
        pFsParam->pBatchTables = pBatchTables;
        if (withReferences) {
          for (int32_t i = 0; i < batchNum; ++i) {
            SForeignTableInfo* pTable = taosArrayGet(pBatchTables, i);
            TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pTable->bindingKind));
            TAOS_CHECK_RETURN(tDecodeCStrToFixed(pDecoder, pTable->referenceAlias, sizeof(pTable->referenceAlias)));
            TAOS_CHECK_RETURN(tDecodeCStrToFixed(pDecoder, pTable->timeColumn, sizeof(pTable->timeColumn)));
            TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pTable->referenceUid));
            TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pTable->expectedRversion));
            if (pTable->bindingKind < VTABLE_BINDING_LEGACY || pTable->bindingKind > VTABLE_BINDING_SERIES ||
                (VTABLE_BINDING_REFERENCE == pTable->bindingKind &&
                 ('\0' == pTable->referenceAlias[0] || '\0' == pTable->timeColumn[0] || pTable->referenceUid == 0))) {
              return TSDB_CODE_INVALID_MSG;
            }
          }
        }
        break;
      }
      pFsParam->colMap = taosArrayInit(colNum, sizeof(SColIdNameKV));
      if (NULL == pFsParam->colMap) {
        TAOS_CHECK_RETURN(terrno);
      }
      for (int32_t i = 0; i < colNum; ++i) {
        SColIdNameKV colKV = {0};
        TAOS_CHECK_RETURN(tDecodeI16(pDecoder, (int16_t *)&(colKV.colId)));
        TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, colKV.colName));
        if (taosArrayPush(pFsParam->colMap, &colKV) == NULL) {
          TAOS_CHECK_RETURN(terrno);
        }
      }
      TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pFsParam->dstPrecision));
      bool hasTagCond = false;
      TAOS_CHECK_RETURN(tDecodeBool(pDecoder, &hasTagCond));
      if (hasTagCond) {
        TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pFsParam->tagCondLen));
        TAOS_CHECK_RETURN(tDecodeCStrAlloc(pDecoder, &pFsParam->tagCond));
      } else {
        pFsParam->tagCond = NULL;
        pFsParam->tagCondLen = 0;
      }
      TAOS_CHECK_RETURN(tDecodeForeignScanFilter(pDecoder, &pFsParam->scanParamId,
                                                 &pFsParam->filterCondLen,
                                                 &pFsParam->filterCondJson));
      if (withReferences) {
        TAOS_CHECK_RETURN(tDecodeI8(pDecoder, &pFsParam->bindingKind));
        TAOS_CHECK_RETURN(tDecodeCStrToFixed(pDecoder, pFsParam->referenceAlias, sizeof(pFsParam->referenceAlias)));
        TAOS_CHECK_RETURN(tDecodeCStrToFixed(pDecoder, pFsParam->timeColumn, sizeof(pFsParam->timeColumn)));
        TAOS_CHECK_RETURN(tDecodeU64(pDecoder, &pFsParam->referenceUid));
        TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pFsParam->expectedRversion));
        if (pFsParam->bindingKind < VTABLE_BINDING_LEGACY || pFsParam->bindingKind > VTABLE_BINDING_SERIES ||
            (VTABLE_BINDING_REFERENCE == pFsParam->bindingKind &&
             ('\0' == pFsParam->referenceAlias[0] || '\0' == pFsParam->timeColumn[0] || pFsParam->referenceUid == 0))) {
          return TSDB_CODE_INVALID_MSG;
        }
      }
      break;
    }
    default: {
      return TSDB_CODE_INVALID_PARA;
    }
  }

  int32_t childrenNum = 0;
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &childrenNum));

  if (childrenNum > 0) {
    pOpParam->pChildren = taosArrayInit(childrenNum, POINTER_BYTES);
    if (NULL == pOpParam->pChildren) {
      TAOS_CHECK_RETURN(terrno);
    }
    for (int32_t i = 0; i < childrenNum; ++i) {
      SOperatorParam *pChild = taosMemoryCalloc(1, sizeof(SOperatorParam));
      if (NULL == pChild) {
        TAOS_CHECK_RETURN(terrno);
      }
      TAOS_CHECK_RETURN(tDeserializeSOperatorParamDepth(pDecoder, pChild, depth + 1));
      if (taosArrayPush(pOpParam->pChildren, &pChild) == NULL) {
        TAOS_CHECK_RETURN(terrno);
      }
    }
  } else {
    pOpParam->pChildren = NULL;
  }

  return 0;
}

int32_t tDeserializeSOperatorParam(SDecoder *pDecoder, SOperatorParam *pOpParam) {
  return tDeserializeSOperatorParamDepth(pDecoder, pOpParam, 0);
}

void destroySOrgTbInfo(void *info) {
  SOrgTbInfo *pOrgTbInfo = (SOrgTbInfo *)info;
  if (pOrgTbInfo) {
    taosArrayDestroy(pOrgTbInfo->colMap);
  }
}

void destroySForeignSourceInfo(void *info) {
  SForeignSourceInfo *pFsInfo = (SForeignSourceInfo *)info;
  if (pFsInfo) {
    taosArrayDestroy(pFsInfo->colMap);
    taosMemoryFreeClear(pFsInfo->tagCond);
    taosMemoryFreeClear(pFsInfo->filterCondJson);
  }
}

static const SStreamContextPolicyEntry *tFindFetchContextPolicyEntry(const SStreamContextPolicy *pPolicy, int64_t gid,
                                                                     int32_t paramIndex) {
  int32_t low = 0;
  int32_t high = taosArrayGetSize(pPolicy == NULL ? NULL : pPolicy->pEntries) - 1;
  while (low <= high) {
    const int32_t                    mid = low + (high - low) / 2;
    const SStreamContextPolicyEntry *pEntry = taosArrayGet(pPolicy->pEntries, mid);
    if (pEntry == NULL) return NULL;
    if (pEntry->gid == gid && pEntry->paramIndex == paramIndex) return pEntry;
    if (pEntry->gid < gid || (pEntry->gid == gid && pEntry->paramIndex < paramIndex)) {
      low = mid + 1;
    } else {
      high = mid - 1;
    }
  }
  return NULL;
}

typedef struct {
  int64_t gid;
  int32_t paramIndex;
  int32_t reserved;
} SFetchContextParamKey;

typedef struct {
  int32_t layerIndex;
  int8_t  triggerType;
  int8_t  reserved[3];
  TSKEY   openingTs;
  int64_t nativeDiscriminator;
} SFetchContextLineageScopeKey;

typedef struct {
  int64_t                      gid;
  int32_t                      scopeCount;
  int32_t                      reserved;
  SFetchContextLineageScopeKey scopes[STREAM_WINDOW_MAX_LAYERS - 1];
} SFetchContextLineageKey;

typedef struct {
  int32_t vgId;
  int32_t readInfoIndex;
} SFetchContextReadKey;

typedef struct {
  int32_t index;
  int32_t count;
} SFetchContextIndexValue;

typedef struct {
  SSHashObj *pParams;
  SSHashObj *pParamLineages;
  SSHashObj *pBindingLineages;
  SSHashObj *pBindingsByRead;
  SSHashObj *pBindingsByIndex;
  SSHashObj *pAncestorGids;
} SFetchContextIndex;

static SFetchContextParamKey tMakeFetchContextParamKey(int64_t gid, int32_t paramIndex) {
  SFetchContextParamKey key = {0};
  key.gid = gid;
  key.paramIndex = paramIndex;
  return key;
}

static SFetchContextReadKey tMakeFetchContextReadKey(int32_t vgId, int32_t readInfoIndex) {
  SFetchContextReadKey key = {0};
  key.vgId = vgId;
  key.readInfoIndex = readInfoIndex;
  return key;
}

static int32_t tMakeFetchContextLineageKey(int64_t gid, const SWindowLineage *pLineage, SFetchContextLineageKey *pKey) {
  if (pKey == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pKey, 0, sizeof(*pKey));
  pKey->gid = gid;
  pKey->scopeCount = taosArrayGetSize(pLineage == NULL ? NULL : pLineage->pScopes);
  if (pKey->scopeCount <= 0 || pKey->scopeCount >= STREAM_WINDOW_MAX_LAYERS) return TSDB_CODE_INVALID_PARA;
  for (int32_t i = 0; i < pKey->scopeCount; ++i) {
    const SScopeInstanceId *pScope = taosArrayGet(pLineage->pScopes, i);
    if (pScope == NULL) return TSDB_CODE_INVALID_PARA;
    pKey->scopes[i].layerIndex = pScope->layerIndex;
    pKey->scopes[i].triggerType = pScope->triggerType;
    pKey->scopes[i].openingTs = pScope->openingTs;
    pKey->scopes[i].nativeDiscriminator = pScope->nativeDiscriminator;
  }
  return TSDB_CODE_SUCCESS;
}

static void tCleanupFetchContextIndex(SFetchContextIndex *pIndex) {
  if (pIndex == NULL) return;
  tSimpleHashCleanup(pIndex->pParams);
  tSimpleHashCleanup(pIndex->pParamLineages);
  tSimpleHashCleanup(pIndex->pBindingLineages);
  tSimpleHashCleanup(pIndex->pBindingsByRead);
  tSimpleHashCleanup(pIndex->pBindingsByIndex);
  tSimpleHashCleanup(pIndex->pAncestorGids);
  memset(pIndex, 0, sizeof(*pIndex));
}

static int32_t tIncrementFetchContextCount(SSHashObj *pHash, const void *pKey, size_t keyLen, int32_t index) {
  SFetchContextIndexValue *pValue = tSimpleHashGet(pHash, pKey, keyLen);
  if (pValue != NULL) {
    ++pValue->count;
    return TSDB_CODE_SUCCESS;
  }
  SFetchContextIndexValue value = {.index = index, .count = 1};
  return tSimpleHashPut(pHash, pKey, keyLen, &value, sizeof(value));
}

static int32_t tBuildFetchContextIndex(const SStreamAncestorContext *pContext, SFetchContextIndex *pIndex) {
  if (pContext == NULL || pIndex == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pIndex, 0, sizeof(*pIndex));
  const int32_t paramCount = taosArrayGetSize(pContext->pParamContexts);
  const int32_t bindingCount = taosArrayGetSize(pContext->pReadScopeBindings);
  pIndex->pParams = tSimpleHashInit(paramCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pIndex->pParamLineages = tSimpleHashInit(paramCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pIndex->pBindingLineages = tSimpleHashInit(bindingCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pIndex->pBindingsByRead = tSimpleHashInit(bindingCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pIndex->pBindingsByIndex = tSimpleHashInit(bindingCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  pIndex->pAncestorGids = tSimpleHashInit(paramCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (pIndex->pParams == NULL || pIndex->pParamLineages == NULL || pIndex->pBindingLineages == NULL ||
      pIndex->pBindingsByRead == NULL || pIndex->pBindingsByIndex == NULL || pIndex->pAncestorGids == NULL) {
    int32_t code = terrno;
    tCleanupFetchContextIndex(pIndex);
    return code;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paramCount; ++i) {
    const SStreamAncestorParamContext *pParam = taosArrayGet(pContext->pParamContexts, i);
    const SFetchContextParamKey paramKey = tMakeFetchContextParamKey(pParam->leafIdentity.gid, pParam->paramIndex);
    TAOS_CHECK_GOTO(tSimpleHashPut(pIndex->pParams, &paramKey, sizeof(paramKey), &i, sizeof(i)), NULL, _exit);
    SFetchContextLineageKey lineageKey = {0};
    TAOS_CHECK_GOTO(tMakeFetchContextLineageKey(pParam->leafIdentity.gid, &pParam->leafIdentity.lineage, &lineageKey),
                    NULL, _exit);
    TAOS_CHECK_GOTO(tIncrementFetchContextCount(pIndex->pParamLineages, &lineageKey, sizeof(lineageKey), i), NULL,
                    _exit);
    const int8_t present = 1;
    TAOS_CHECK_GOTO(tSimpleHashPut(pIndex->pAncestorGids, &pParam->leafIdentity.gid, sizeof(pParam->leafIdentity.gid),
                                   &present, sizeof(present)),
                    NULL, _exit);
  }

  for (int32_t i = 0; i < bindingCount; ++i) {
    const SStreamReadScopeBinding *pBinding = taosArrayGet(pContext->pReadScopeBindings, i);
    const SFetchContextReadKey     readKey = tMakeFetchContextReadKey(pBinding->vgId, pBinding->readInfoIndex);
    TAOS_CHECK_GOTO(tSimpleHashPut(pIndex->pBindingsByRead, &readKey, sizeof(readKey), &i, sizeof(i)), NULL, _exit);
    TAOS_CHECK_GOTO(tIncrementFetchContextCount(pIndex->pBindingsByIndex, &pBinding->readInfoIndex,
                                                sizeof(pBinding->readInfoIndex), i),
                    NULL, _exit);
    SFetchContextLineageKey lineageKey = {0};
    TAOS_CHECK_GOTO(tMakeFetchContextLineageKey(pBinding->scope.gid, &pBinding->scope.lineage, &lineageKey), NULL,
                    _exit);
    TAOS_CHECK_GOTO(tIncrementFetchContextCount(pIndex->pBindingLineages, &lineageKey, sizeof(lineageKey), i), NULL,
                    _exit);
  }
  return TSDB_CODE_SUCCESS;

_exit:
  tCleanupFetchContextIndex(pIndex);
  return code;
}

static int32_t tValidateFetchBindingProjection(const SStreamRuntimeFuncInfo *pInfo, const SStreamContextPolicy *pPolicy,
                                               const SStreamAncestorContext *pContext,
                                               const SFetchContextIndex     *pIndex) {
  const int32_t readCount = taosArrayGetSize(pInfo->curGrpRead);
  if (pContext == NULL || taosArrayGetSize(pContext->pReadScopeBindings) != readCount) {
    return TSDB_CODE_INVALID_MSG;
  }

  for (int32_t i = 0; i < readCount; ++i) {
    const SSTriggerGroupReadInfo  *pRead = taosArrayGet(pInfo->curGrpRead, i);
    const SFetchContextIndexValue *pBindingValue = tSimpleHashGet(pIndex->pBindingsByIndex, &i, sizeof(i));
    const SStreamReadScopeBinding *pMatch = pBindingValue == NULL || pBindingValue->count != 1
                                                ? NULL
                                                : taosArrayGet(pContext->pReadScopeBindings, pBindingValue->index);
    if (pRead == NULL || pMatch == NULL || pMatch->scope.gid != pRead->gid) return TSDB_CODE_INVALID_MSG;

    SFetchContextLineageKey lineageKey = {0};
    if (tMakeFetchContextLineageKey(pMatch->scope.gid, &pMatch->scope.lineage, &lineageKey) != TSDB_CODE_SUCCESS) {
      return TSDB_CODE_INVALID_MSG;
    }
    const SFetchContextIndexValue *pParamValue =
        tSimpleHashGet(pIndex->pParamLineages, &lineageKey, sizeof(lineageKey));
    if (pParamValue == NULL || pParamValue->count != 1) return TSDB_CODE_INVALID_MSG;
    const SStreamAncestorParamContext *pParam = taosArrayGet(pContext->pParamContexts, pParamValue->index);
    const SStreamContextPolicyEntry   *pEntry =
        pParam == NULL ? NULL : tFindFetchContextPolicyEntry(pPolicy, pParam->leafIdentity.gid, pParam->paramIndex);
    if (pEntry == NULL || pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) return TSDB_CODE_INVALID_MSG;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pPolicy->pEntries); ++i) {
    const SStreamContextPolicyEntry *pEntry = taosArrayGet(pPolicy->pEntries, i);
    if (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) return TSDB_CODE_INVALID_MSG;
    const SFetchContextParamKey        paramKey = tMakeFetchContextParamKey(pEntry->gid, pEntry->paramIndex);
    const int32_t                     *pParamIndex = tSimpleHashGet(pIndex->pParams, &paramKey, sizeof(paramKey));
    const SStreamAncestorParamContext *pParam =
        pParamIndex == NULL ? NULL : taosArrayGet(pContext->pParamContexts, *pParamIndex);
    if (pParam == NULL) return TSDB_CODE_INVALID_MSG;
    SFetchContextLineageKey lineageKey = {0};
    if (tMakeFetchContextLineageKey(pParam->leafIdentity.gid, &pParam->leafIdentity.lineage, &lineageKey) !=
            TSDB_CODE_SUCCESS ||
        tSimpleHashGet(pIndex->pBindingLineages, &lineageKey, sizeof(lineageKey)) == NULL) {
      return TSDB_CODE_INVALID_MSG;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool tFetchReadHasAncestorDependency(const SFetchContextIndex *pIndex, int64_t gid) {
  return pIndex != NULL && tSimpleHashGet(pIndex->pAncestorGids, &gid, sizeof(gid)) != NULL;
}

static int32_t tValidateFetchCurrentReadBindings(const SStreamRuntimeFuncInfo *pInfo,
                                                 const SStreamAncestorContext *pContext,
                                                 const SFetchContextIndex     *pIndex) {
  const int32_t readCount = taosArrayGetSize(pInfo->curGrpRead);
  const int32_t bindingCount = taosArrayGetSize(pContext == NULL ? NULL : pContext->pReadScopeBindings);
  int32_t       expectedCount = 0;
  for (int32_t i = 0; i < readCount; ++i) {
    const SSTriggerGroupReadInfo *pRead = taosArrayGet(pInfo->curGrpRead, i);
    if (pRead == NULL) return TSDB_CODE_INVALID_MSG;
    if (!tFetchReadHasAncestorDependency(pIndex, pRead->gid)) continue;

    ++expectedCount;
    const SFetchContextIndexValue *pBindingValue = tSimpleHashGet(pIndex->pBindingsByIndex, &i, sizeof(i));
    const SStreamReadScopeBinding *pMatch = pBindingValue == NULL || pBindingValue->count != 1
                                                ? NULL
                                                : taosArrayGet(pContext->pReadScopeBindings, pBindingValue->index);
    if (pMatch == NULL || pMatch->scope.gid != pRead->gid) return TSDB_CODE_INVALID_MSG;
  }
  return expectedCount == bindingCount ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
}

static int32_t tValidateFetchGroupReadBindings(const SStreamRuntimeFuncInfo *pInfo,
                                               const SStreamAncestorContext *pContext,
                                               const SFetchContextIndex     *pIndex) {
  const int32_t bindingCount = taosArrayGetSize(pContext == NULL ? NULL : pContext->pReadScopeBindings);
  if (pInfo->pGroupReadInfos == NULL) return bindingCount == 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;

  int32_t expectedCount = 0;
  int32_t iter = 0;
  void   *px = tSimpleHashIterate(pInfo->pGroupReadInfos, NULL, &iter);
  while (px != NULL) {
    const int32_t vgId = *(int32_t *)tSimpleHashGetKey(px, NULL);
    const SArray *pInfos = *(SArray **)px;
    for (int32_t i = 0; i < taosArrayGetSize(pInfos); ++i) {
      const SSTriggerGroupReadInfo *pRead = taosArrayGet(pInfos, i);
      if (pRead == NULL) return TSDB_CODE_INVALID_MSG;
      if (!tFetchReadHasAncestorDependency(pIndex, pRead->gid)) continue;

      ++expectedCount;
      const SFetchContextReadKey     readKey = tMakeFetchContextReadKey(vgId, i);
      const int32_t                 *pBindingIndex = tSimpleHashGet(pIndex->pBindingsByRead, &readKey, sizeof(readKey));
      const SStreamReadScopeBinding *pBinding =
          pBindingIndex == NULL ? NULL : taosArrayGet(pContext->pReadScopeBindings, *pBindingIndex);
      if (pBinding == NULL || pBinding->scope.gid != pRead->gid) {
        return TSDB_CODE_INVALID_MSG;
      }
    }
    px = tSimpleHashIterate(pInfo->pGroupReadInfos, px, &iter);
  }
  return expectedCount == bindingCount ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
}

static int32_t tValidateFetchGroupCalcProjection(const SStreamRuntimeFuncInfo *pInfo,
                                                 const SStreamContextPolicy   *pPolicy) {
  int32_t                 expectedCount = 0;
  int32_t                 iter = 0;
  SSTriggerGroupCalcInfo *pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, NULL, &iter);
  while (pCalcInfo != NULL) {
    int64_t *pGid = tSimpleHashGetKey(pCalcInfo, NULL);
    for (int32_t i = 0; i < taosArrayGetSize(pCalcInfo->pParams); ++i) {
      if (tFindFetchContextPolicyEntry(pPolicy, *pGid, i) == NULL) return TSDB_CODE_INVALID_MSG;
      ++expectedCount;
    }
    pCalcInfo = tSimpleHashIterate(pInfo->pGroupCalcInfos, pCalcInfo, &iter);
  }
  return taosArrayGetSize(pPolicy->pEntries) == expectedCount ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_MSG;
}

static int32_t tValidateFetchContextProjection(SStreamRuntimeFuncInfo *pInfo, const SStreamContextPolicy *pPolicy,
                                               const SStreamAncestorContext *pContext) {
  if (pInfo == NULL || tAdmitStreamContext(pPolicy, pContext, true) != TSDB_CODE_SUCCESS) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t            code = TSDB_CODE_SUCCESS;
  SFetchContextIndex index = {0};
  if (pContext != NULL) {
    code = tBuildFetchContextIndex(pContext, &index);
    if (code != TSDB_CODE_SUCCESS) return TSDB_CODE_INVALID_MSG;
  }

  if (!pInfo->isMultiGroupCalc) {
    int32_t paramCount = taosArrayGetSize(pInfo->pStreamPesudoFuncVals);
    if (paramCount == 0) paramCount = 1;
    if (taosArrayGetSize(pPolicy->pEntries) != paramCount) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    if (taosArrayGetSize(pContext == NULL ? NULL : pContext->pReadScopeBindings) != 0) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    for (int32_t i = 0; i < paramCount; ++i) {
      const int32_t paramIndex = pInfo->pStreamPesudoFuncVals == NULL ? pInfo->curIdx : i;
      if (tFindFetchContextPolicyEntry(pPolicy, pInfo->groupId, paramIndex) == NULL) {
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
    }
    goto _exit;
  }

  if (pInfo->curGrpRead != NULL) {
    if (pInfo->pGroupCalcInfos == NULL) {
      code = tValidateFetchBindingProjection(pInfo, pPolicy, pContext, &index);
      goto _exit;
    }
    code = tValidateFetchGroupCalcProjection(pInfo, pPolicy);
    goto _exit;
  }

  if (pInfo->pGroupCalcInfos != NULL) {
    code = tValidateFetchGroupCalcProjection(pInfo, pPolicy);
    if (code == TSDB_CODE_SUCCESS) code = tValidateFetchGroupReadBindings(pInfo, pContext, &index);
    goto _exit;
  }

  if (taosArrayGetSize(pPolicy->pEntries) != 1) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  const SStreamContextPolicyEntry *pEntry = taosArrayGet(pPolicy->pEntries, 0);
  if (pEntry == NULL || pEntry->paramIndex != pInfo->curIdx) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  if (pEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR &&
      taosArrayGetSize(pContext == NULL ? NULL : pContext->pReadScopeBindings) != 1) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  pInfo->groupId = pEntry->gid;

_exit:
  tCleanupFetchContextIndex(&index);
  return code;
}

static SSysTableScanOperatorParam *tFetchSysScanParam(const SResFetchReq *req) {
  const SOperatorParam *op = req->pOpParam;
  return op != NULL && op->opType == QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN ? op->value : NULL;
}

// The base operator param remains readable by older nodes, which skip this diagnostic frame.
static int32_t tEncodeVtbRefColumns(SEncoder *encoder, const SResFetchReq *req) {
  SSysTableScanOperatorParam *param = tFetchSysScanParam(req);
  SArray                     *lookups = param ? param->pVtbRefReqs : NULL;
  if (!lookups || lookups->elemSize != sizeof(SStreamVtbRefReq) || lookups->size == 0) return TSDB_CODE_SUCCESS;
  TAOS_CHECK_RETURN(tStartEncodeStreamTailFrame(encoder, SRES_FETCH_VTB_REF_COLUMNS_FRAME_MAGIC, 1, 0));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, taosArrayGetSize(lookups)));
  for (int32_t i = 0; i < taosArrayGetSize(lookups); ++i) {
    const SStreamVtbRefReq *lookup = taosArrayGet(lookups, i);
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, lookup->virtualColName));
  }
  tEndEncodeStreamTailFrame(encoder);
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeVtbRefColumns(SStreamTailFrameDecoder *frame, SResFetchReq *req) {
  SSysTableScanOperatorParam *param = tFetchSysScanParam(req);
  SArray                     *lookups = param ? param->pVtbRefReqs : NULL;
  if (frame->version != 1 || frame->flags != 0 || !lookups || lookups->elemSize != sizeof(SSysTableScanVtbRefReq))
    return TSDB_CODE_INVALID_MSG;
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(&frame->payloadDecoder, &count));
  if (count <= 0 || count != taosArrayGetSize(lookups)) return TSDB_CODE_INVALID_MSG;
  SArray *named = taosArrayInit_s(sizeof(SStreamVtbRefReq), count);
  if (!named) return terrno;
  for (int32_t i = 0; i < count; ++i) {
    SStreamVtbRefReq *lookup = taosArrayGet(named, i);
    lookup->req = *(SSysTableScanVtbRefReq *)taosArrayGet(lookups, i);
    int32_t code = tDecodeCStrToFixed(&frame->payloadDecoder, lookup->virtualColName, sizeof(lookup->virtualColName));
    if (code || !lookup->virtualColName[0]) {
      taosArrayDestroy(named);
      return code ? code : TSDB_CODE_INVALID_MSG;
    }
  }
  taosArrayDestroy(lookups);
  param->pVtbRefReqs = named;
  return TSDB_CODE_SUCCESS;
}

static int32_t tEncodeSResFetchReq(void *buf, int32_t bufLen, SResFetchReq *pReq, bool needStreamRtInfo,
                                   bool needStreamGrpInfo, const SStreamContextPolicy *pContextPolicy,
                                   const SStreamAncestorContext       *pAncestorContext,
                                   const SStreamContextFrames         *pContextFrames,
                                   const SStreamFetchContextSelection *pSelection) {
  int32_t code = 0;
  int32_t lino;
  int32_t                 headLen = sizeof(SMsgHead);
  SEncoder                encoder = {0};
  const bool              effectiveNeedStreamGrpInfo = needStreamGrpInfo;
  if (pReq->reuseReader && !pReq->reset) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->sId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->queryId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->srcTaskId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->blockIdx));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->execId));
  if (pReq->pOpParam) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, 1));
    TAOS_CHECK_EXIT(tSerializeSOperatorParam(&encoder, pReq->pOpParam));
  } else {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, 0));
  }
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->clientId));
  if (pReq->pStRtFuncInfo) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, 1));
    TAOS_CHECK_EXIT(
        tSerializeStRtFuncInfo(&encoder, pReq->pStRtFuncInfo, needStreamRtInfo, effectiveNeedStreamGrpInfo));
  } else {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, 0));
  }
  TAOS_CHECK_EXIT(tEncodeBool(&encoder, pReq->reset));
  TAOS_CHECK_EXIT(tEncodeBool(&encoder, pReq->dynTbname));
  TAOS_CHECK_EXIT(tEncodeBool(&encoder, pReq->forceFetchCompleted));

  if (pContextFrames != NULL && pSelection != NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }
  if (pSelection != NULL) {
    TAOS_CHECK_EXIT(tEncodeStreamFetchContext(&encoder, pSelection));
  } else if (pContextFrames != NULL) {
    if (pContextFrames->size <= 0 || pContextFrames->pData == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
    }
    TAOS_CHECK_EXIT(tEncodeFixed(&encoder, pContextFrames->pData, pContextFrames->size));
  } else {
    if (pContextPolicy != NULL) {
      TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_CONTEXT_POLICY_FRAME_MAGIC,
                                                  STREAM_CONTEXT_POLICY_FRAME_VERSION, 0));
      TAOS_CHECK_EXIT(tEncodeStreamContextPolicy(&encoder, pContextPolicy));
      tEndEncodeStreamTailFrame(&encoder);
    }
    if (pAncestorContext != NULL) {
      TAOS_CHECK_EXIT(
          tStartEncodeStreamTailFrame(&encoder, STREAM_ANCESTOR_FRAME_MAGIC, STREAM_ANCESTOR_FRAME_VERSION, 0));
      TAOS_CHECK_EXIT(tEncodeStreamAncestorContext(&encoder, pAncestorContext));
      tEndEncodeStreamTailFrame(&encoder);
    }
  }
  if (pReq->reuseReader) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_FETCH_RESET_MODE_FRAME_MAGIC,
                                                STREAM_FETCH_RESET_MODE_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, true));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pReq->phase2Rescan) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_TWO_PASS_RESCAN_FRAME_MAGIC,
                                                STREAM_TWO_PASS_RESCAN_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, true));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pReq->readerGroupMode) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_READER_GROUP_MODE_FRAME_MAGIC,
                                                STREAM_READER_GROUP_MODE_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, true));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pReq->readerDimensionBatch) {
    if (!pReq->readerGroupMode || pReq->readerFetchId == 0 || pReq->dynTbname || pReq->pOpParam != NULL ||
        pReq->pStRtFuncInfo == NULL || !pReq->pStRtFuncInfo->isMultiGroupCalc) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
    }
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_READER_DIMENSION_BATCH_FRAME_MAGIC,
                                                STREAM_READER_DIMENSION_BATCH_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeU8(&encoder, 1));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pReq->runnerEogBatch) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_RUNNER_EOG_BATCH_FRAME_MAGIC,
                                                STREAM_RUNNER_EOG_BATCH_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeU8(&encoder, 1));
    tEndEncodeStreamTailFrame(&encoder);
  }
  if (pReq->pStRtFuncInfo != NULL && pReq->pStRtFuncInfo->externalWindowNeedsPrevRow) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_EXTERNAL_WINDOW_PREV_FRAME_MAGIC,
                                                STREAM_EXTERNAL_WINDOW_PREV_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, true));
    tEndEncodeStreamTailFrame(&encoder);
  }

  if (pReq->readerFetchId != 0) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, STREAM_READER_FETCH_ID_FRAME_MAGIC,
                                                STREAM_READER_FETCH_ID_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->readerFetchId));
    tEndEncodeStreamTailFrame(&encoder);
  }
  TAOS_CHECK_EXIT(tEncodeVtbRefColumns(&encoder, pReq));
  if (pReq->allowFollowerRead) {
    TAOS_CHECK_EXIT(tStartEncodeStreamTailFrame(&encoder, SRES_FETCH_FOLLOWER_READ_FRAME_MAGIC,
                                                SRES_FETCH_FOLLOWER_READ_FRAME_VERSION, 0));
    TAOS_CHECK_EXIT(tEncodeBool(&encoder, true));
    tEndEncodeStreamTailFrame(&encoder);
  }

  TAOS_CHECK_EXIT(tEncodeStreamRuntimePrevWindowFrame(&encoder, pReq->pStRtFuncInfo, needStreamRtInfo,
                                                       effectiveNeedStreamGrpInfo));
  if (pReq->pStRtFuncInfo != NULL) {
    const SStreamRuntimeFuncInfo* pInfo = pReq->pStRtFuncInfo;
    SSHashObj* pGroups = pInfo->isMultiGroupCalc && needStreamRtInfo ? pInfo->pGroupCalcInfos : NULL;
    int64_t epoch = pGroups == NULL ? tStreamDerivativeLogEpoch(pInfo) : pInfo->derivativeLogEpoch;
    TAOS_CHECK_EXIT(tEncodeStreamDerivativeLogFrame(&encoder, epoch, pGroups));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tSerializeSResFetchReq(void *buf, int32_t bufLen, SResFetchReq *pReq, bool needStreamRtInfo,
                               bool needStreamGrpInfo) {
  SStreamContextPolicy   *pProjectedPolicy = NULL;
  SStreamAncestorContext *pProjectedContext = NULL;
  int32_t code = tProjectStreamCalcContextForFetch(pReq->pStRtFuncInfo, needStreamRtInfo, needStreamGrpInfo,
                                                   &pProjectedPolicy, &pProjectedContext);
  if (code == TSDB_CODE_SUCCESS) {
    code = tEncodeSResFetchReq(buf, bufLen, pReq, needStreamRtInfo, needStreamGrpInfo, pProjectedPolicy,
                               pProjectedContext, NULL, NULL);
  }
  tDestroyStreamContextPolicy(&pProjectedPolicy);
  tDestroyStreamAncestorContext(&pProjectedContext);
  return code;
}

static int32_t tDeserializeSResFetchReqImpl(void *buf, int32_t bufLen, SResFetchReq *pReq, bool retainContextFrames) {
  int32_t code = 0;
  int32_t lino;
  int32_t headLen = sizeof(SMsgHead);
  if (buf == NULL || bufLen < headLen) {
    return TSDB_CODE_INVALID_MSG;
  }

  SStreamContextPolicy   *pContextPolicy = NULL;
  SStreamAncestorContext *pAncestorContext = NULL;
  int32_t                 policyFrameStart = -1;
  int32_t                 policyFrameLength = 0;
  int32_t                 policyPayloadStart = -1;
  int32_t                 ancestorFrameStart = -1;
  int32_t                 ancestorFrameLength = 0;
  int32_t                 ancestorPayloadStart = -1;
  SArray                 *pPolicyRefs = NULL;
  SArray                 *pParamRefs = NULL;
  SArray                 *pBindingRefs = NULL;

  if (buf == NULL || pReq == NULL || bufLen < headLen + (int32_t)sizeof(int32_t)) return TSDB_CODE_INVALID_MSG;
  pReq->pContextFrames = NULL;
  pReq->readerFetchId = 0;

  SMsgHead *pHead = buf;
  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->sId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->queryId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->srcTaskId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->blockIdx));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->execId));

  int32_t paramNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &paramNum));
  if (paramNum > 0) {
    // A later decode failure leaves this object on the request for the common
    // cleanup path. Zero-initialize it so every nullable-owned field is safe to
    // inspect even when a nested allocation fails before it is decoded.
    pReq->pOpParam = taosMemoryCalloc(1, sizeof(*pReq->pOpParam));
    if (NULL == pReq->pOpParam) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDeserializeSOperatorParam(&decoder, pReq->pOpParam));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->clientId));
  } else {
    pReq->clientId = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    int32_t hasStRtFuncInfo = 0;
    TAOS_CHECK_ERRNO(tDecodeI32(&decoder, &hasStRtFuncInfo));
    if (hasStRtFuncInfo > 0) {
      pReq->pStRtFuncInfo = taosMemoryCalloc(1, sizeof(SStreamRuntimeFuncInfo));
      if (NULL == pReq->pStRtFuncInfo) {
        TAOS_CHECK_EXIT(terrno);
      }
      TAOS_CHECK_EXIT(tDeserializeStRtFuncInfo(&decoder, pReq->pStRtFuncInfo));
    }
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pReq->reset));
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pReq->dynTbname));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeBool(&decoder, &pReq->forceFetchCompleted));
  }

  bool policySeen = false;
  bool ancestorSeen = false;
  bool resetModeSeen = false;
  bool twoPassSeen = false;
  bool prevWindowSeen = false;
  bool readerGroupModeSeen = false;
  bool readerDimensionBatchSeen = false;
  bool runnerEogBatchSeen = false;
  bool externalWindowPrevSeen = false;
  pReq->readerGroupMode = false;
  pReq->readerDimensionBatch = false;
  pReq->runnerEogBatch = false;
  if (pReq->pStRtFuncInfo != NULL) {
    // Only SResFetchReq makes its strict capability frame authoritative and
    // force-overrides the base-runtime copy. Generic tDeserializeStRtFuncInfo()
    // callers preserve the value encoded in the base runtime object.
    pReq->pStRtFuncInfo->externalWindowNeedsPrevRow = false;
  }
  bool followerReadSeen = false;
  bool derivativeLogSeen = false;
  while (!tDecodeIsEnd(&decoder)) {
    SStreamTailFrameDecoder frame = {0};
    const int32_t           frameStart = decoder.pos;
    TAOS_CHECK_EXIT(tDecodeNextStreamTailFrame(&decoder, &frame));
    if (frame.magic == STREAM_DERIVATIVE_LOG_FRAME_MAGIC) {
      if (derivativeLogSeen || pReq->pStRtFuncInfo == NULL) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      derivativeLogSeen = true;
      code = tDecodeStreamDerivativeLogFrame(&frame, &pReq->pStRtFuncInfo->derivativeLogEpoch,
                                             pReq->pStRtFuncInfo->pGroupCalcInfos);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_READER_FETCH_ID_FRAME_MAGIC) {
      if (pReq->readerFetchId != 0 || frame.version != STREAM_READER_FETCH_ID_FRAME_VERSION || frame.flags != 0) {
        tFinishDecodeStreamTailFrame(&frame, false);
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      code = tDecodeU64(&frame.payloadDecoder, &pReq->readerFetchId);
      if (code == TSDB_CODE_SUCCESS && pReq->readerFetchId != 0) {
        code = tFinishDecodeStreamTailFrame(&frame, true);
      } else {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_CONTEXT_POLICY_FRAME_MAGIC) {
      if (policySeen || ancestorSeen || frame.version != STREAM_CONTEXT_POLICY_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      policySeen = true;
      policyPayloadStart = (int32_t)(frame.payloadDecoder.data - decoder.data);
      code = retainContextFrames
                 ? tDecodeStreamContextPolicyWithOffsets(&frame.payloadDecoder, &pContextPolicy, &pPolicyRefs)
                 : tDecodeStreamContextPolicy(&frame.payloadDecoder, &pContextPolicy);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      policyFrameStart = frameStart;
      policyFrameLength = decoder.pos - frameStart;
      continue;
    }
    if (frame.magic == STREAM_ANCESTOR_FRAME_MAGIC) {
      if (ancestorSeen || frame.version != STREAM_ANCESTOR_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      ancestorSeen = true;
      ancestorPayloadStart = (int32_t)(frame.payloadDecoder.data - decoder.data);
      code = retainContextFrames ? tDecodeStreamAncestorContextWithOffsets(&frame.payloadDecoder, &pAncestorContext,
                                                                           &pParamRefs, &pBindingRefs)
                                 : tDecodeStreamAncestorContext(&frame.payloadDecoder, &pAncestorContext);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      ancestorFrameStart = frameStart;
      ancestorFrameLength = decoder.pos - frameStart;
      continue;
    }
    if (frame.magic == STREAM_FETCH_RESET_MODE_FRAME_MAGIC) {
      if (resetModeSeen || frame.version != STREAM_FETCH_RESET_MODE_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      resetModeSeen = true;
      code = tDecodeBool(&frame.payloadDecoder, &pReq->reuseReader);
      if (code == TSDB_CODE_SUCCESS && pReq->reuseReader)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == SRES_FETCH_VTB_REF_COLUMNS_FRAME_MAGIC) {
      code = tDecodeVtbRefColumns(&frame, pReq);
      int32_t finishCode = tFinishDecodeStreamTailFrame(&frame, code == TSDB_CODE_SUCCESS);
      TAOS_CHECK_EXIT(code);
      TAOS_CHECK_EXIT(finishCode);
      continue;
    }
    if (frame.magic == SRES_FETCH_FOLLOWER_READ_FRAME_MAGIC) {
      if (followerReadSeen || frame.version != SRES_FETCH_FOLLOWER_READ_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      followerReadSeen = true;
      code = tDecodeBool(&frame.payloadDecoder, &pReq->allowFollowerRead);
      if (code == TSDB_CODE_SUCCESS && pReq->allowFollowerRead)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_TWO_PASS_RESCAN_FRAME_MAGIC) {
      if (twoPassSeen || frame.version != STREAM_TWO_PASS_RESCAN_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      twoPassSeen = true;
      code = tDecodeBool(&frame.payloadDecoder, &pReq->phase2Rescan);
      if (code == TSDB_CODE_SUCCESS && pReq->phase2Rescan)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_PREV_WINDOW_FRAME_MAGIC) {
      if (prevWindowSeen || frame.version != STREAM_PREV_WINDOW_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      prevWindowSeen = true;
      code = tDecodeStreamRuntimePrevWindowFrame(&frame.payloadDecoder, pReq->pStRtFuncInfo);
      if (code == TSDB_CODE_SUCCESS)
        code = tFinishDecodeStreamTailFrame(&frame, true);
      else
        tFinishDecodeStreamTailFrame(&frame, false);
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_READER_GROUP_MODE_FRAME_MAGIC) {
      if (readerGroupModeSeen || frame.version != STREAM_READER_GROUP_MODE_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      readerGroupModeSeen = true;
      uint8_t enabled = 0;
      code = tDecodeU8(&frame.payloadDecoder, &enabled);
      if (code == TSDB_CODE_SUCCESS && enabled == 1) {
        pReq->readerGroupMode = true;
        code = tFinishDecodeStreamTailFrame(&frame, true);
      } else {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_READER_DIMENSION_BATCH_FRAME_MAGIC) {
      if (readerDimensionBatchSeen || frame.version != STREAM_READER_DIMENSION_BATCH_FRAME_VERSION ||
          frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      readerDimensionBatchSeen = true;
      uint8_t enabled = 0;
      code = tDecodeU8(&frame.payloadDecoder, &enabled);
      if (code == TSDB_CODE_SUCCESS && enabled == 1) {
        pReq->readerDimensionBatch = true;
        code = tFinishDecodeStreamTailFrame(&frame, true);
      } else {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_RUNNER_EOG_BATCH_FRAME_MAGIC) {
      if (runnerEogBatchSeen || frame.version != STREAM_RUNNER_EOG_BATCH_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      runnerEogBatchSeen = true;
      uint8_t enabled = 0;
      code = tDecodeU8(&frame.payloadDecoder, &enabled);
      if (code == TSDB_CODE_SUCCESS && enabled == 1) {
        pReq->runnerEogBatch = true;
        code = tFinishDecodeStreamTailFrame(&frame, true);
      } else {
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    if (frame.magic == STREAM_EXTERNAL_WINDOW_PREV_FRAME_MAGIC) {
      if (externalWindowPrevSeen || pReq->pStRtFuncInfo == NULL ||
          frame.version != STREAM_EXTERNAL_WINDOW_PREV_FRAME_VERSION || frame.flags != 0) {
        code = TSDB_CODE_INVALID_MSG;
        tFinishDecodeStreamTailFrame(&frame, false);
        goto _exit;
      }
      externalWindowPrevSeen = true;
      bool needsPrevRow = false;
      code = tDecodeBool(&frame.payloadDecoder, &needsPrevRow);
      if (code == TSDB_CODE_SUCCESS && needsPrevRow) {
        code = tFinishDecodeStreamTailFrame(&frame, true);
        if (code == TSDB_CODE_SUCCESS) {
          pReq->pStRtFuncInfo->externalWindowNeedsPrevRow = true;
        }
      } else {
        if (code == TSDB_CODE_SUCCESS) {
          code = TSDB_CODE_INVALID_MSG;
        }
        tFinishDecodeStreamTailFrame(&frame, false);
      }
      TAOS_CHECK_EXIT(code);
      continue;
    }
    TAOS_CHECK_EXIT(tFinishDecodeStreamTailFrame(&frame, false));
  }
  if (pReq->reuseReader && !pReq->reset) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  if (pReq->readerDimensionBatch &&
      (!pReq->readerGroupMode || pReq->readerFetchId == 0 || pReq->dynTbname || pReq->pOpParam != NULL ||
       pReq->pStRtFuncInfo == NULL || !pReq->pStRtFuncInfo->isMultiGroupCalc ||
       (pReq->reset && pReq->pStRtFuncInfo->pGroupCalcInfos == NULL) ||
       (!pReq->reset &&
        (pContextPolicy != NULL || pAncestorContext != NULL || pReq->pStRtFuncInfo->pGroupCalcInfos != NULL ||
         pReq->pStRtFuncInfo->pGroupReadInfos != NULL || pReq->pStRtFuncInfo->curGrpRead != NULL)))) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  if ((pContextPolicy != NULL || pAncestorContext != NULL) && pReq->pStRtFuncInfo == NULL) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  if (pReq->readerDimensionBatch && pReq->reset) {
    SStreamRuntimeFuncInfo dimension = *pReq->pStRtFuncInfo;
    dimension.pContextPolicy = pContextPolicy;
    dimension.pAncestorContext = pAncestorContext;
    code = tValidateStreamDimensionReaderContext(&dimension, pContextPolicy != NULL);
    if (code != TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
  } else if (pContextPolicy != NULL || pAncestorContext != NULL) {
    code = tValidateFetchContextProjection(pReq->pStRtFuncInfo, pContextPolicy, pAncestorContext);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if (pReq->pStRtFuncInfo != NULL) {
    pReq->pStRtFuncInfo->pContextPolicy = pContextPolicy;
    pContextPolicy = NULL;
    pReq->pStRtFuncInfo->pAncestorContext = pAncestorContext;
    pAncestorContext = NULL;
  }
  if (retainContextFrames && pReq->reset && pReq->pStRtFuncInfo != NULL && pReq->pStRtFuncInfo->isMultiGroupCalc &&
      pReq->pStRtFuncInfo->pGroupCalcInfos != NULL && pReq->pStRtFuncInfo->pGroupReadInfos != NULL) {
    tTryRetainStreamContextFrames(&decoder, policyFrameStart, policyFrameLength, ancestorFrameStart,
                                  ancestorFrameLength, pReq->pStRtFuncInfo->pContextPolicy,
                                  pReq->pStRtFuncInfo->pAncestorContext, &pPolicyRefs, policyPayloadStart, &pParamRefs,
                                  &pBindingRefs, ancestorPayloadStart, &pReq->pContextFrames);
  }

  tEndDecode(&decoder);

_exit:
  taosArrayDestroy(pPolicyRefs);
  taosArrayDestroy(pParamRefs);
  taosArrayDestroy(pBindingRefs);
  tDestroyStreamContextPolicy(&pContextPolicy);
  tDestroyStreamAncestorContext(&pAncestorContext);
  tDecoderClear(&decoder);
  return code;
}

int32_t tDeserializeSResFetchReq(void *buf, int32_t bufLen, SResFetchReq *pReq) {
  return tDeserializeSResFetchReqImpl(buf, bufLen, pReq, false);
}

int32_t tDeserializeSResFetchReqWithContextFrames(void *buf, int32_t bufLen, SResFetchReq *pReq) {
  return tDeserializeSResFetchReqImpl(buf, bufLen, pReq, true);
}

int32_t tBuildStreamRunnerFetchReq(SResFetchReq *pReq, const SStreamContextFrames *pFrames, void **ppBuf,
                                   int32_t *pLen) {
  if (ppBuf != NULL) *ppBuf = NULL;
  if (pLen != NULL) *pLen = 0;
  if (pReq == NULL || ppBuf == NULL || pLen == NULL || !pReq->reset || pReq->pStRtFuncInfo == NULL ||
      !pReq->pStRtFuncInfo->isMultiGroupCalc || pReq->pStRtFuncInfo->pGroupCalcInfos == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = tValidateStreamCalcContextForFetch(pReq->pStRtFuncInfo, true, false);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pFrames != NULL && (pFrames->pContextPolicy != pReq->pStRtFuncInfo->pContextPolicy ||
                          pFrames->pAncestorContext != pReq->pStRtFuncInfo->pAncestorContext)) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t len = tEncodeSResFetchReq(NULL, 0, pReq, true, false, pReq->pStRtFuncInfo->pContextPolicy,
                                    pReq->pStRtFuncInfo->pAncestorContext, pFrames, NULL);
  if (len < 0) return len;
  void *pBuf = taosMemoryMalloc(len);
  if (pBuf == NULL) return terrno;
  code = tEncodeSResFetchReq(pBuf, len, pReq, true, false, pReq->pStRtFuncInfo->pContextPolicy,
                             pReq->pStRtFuncInfo->pAncestorContext, pFrames, NULL);
  if (code < 0) {
    taosMemoryFree(pBuf);
    return code;
  }
  *ppBuf = pBuf;
  *pLen = code;
  return TSDB_CODE_SUCCESS;
}

int32_t tBuildStreamReaderFetchReq(SResFetchReq *pReq, void **ppBuf, int32_t *pLen) {
  if (ppBuf != NULL) *ppBuf = NULL;
  if (pLen != NULL) *pLen = 0;
  if (pReq == NULL || ppBuf == NULL || pLen == NULL || pReq->readerFetchId == 0 || pReq->pOpParam != NULL ||
      pReq->pStRtFuncInfo == NULL || !pReq->pStRtFuncInfo->isMultiGroupCalc) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pReq->readerDimensionBatch && (!pReq->readerGroupMode || pReq->dynTbname)) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t                       code = TSDB_CODE_SUCCESS;
  SStreamReaderFetchView view = {0};
  void                         *pBuf = NULL;
  const SStreamRuntimeFuncInfo *pSource = pReq->pStRtFuncInfo;
  if (pReq->reset) {
    if (pReq->readerDimensionBatch) {
      if (BIT_FLAG_TEST_MASK(pSource->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN)) {
        return TSDB_CODE_INVALID_PARA;
      }
      view.runtime = *pSource;
      view.runtime.pGroupReadInfos = NULL;
      view.runtime.pGroupCalcOrder = NULL;
      view.runtime.curGrpRead = NULL;
      view.runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
      view.runtime.curGrpCalc = NULL;
      view.borrowedDimensionBatch = true;
      code = tValidateStreamDimensionReaderContext(&view.runtime, false);
    } else {
      code = tPrepareStreamReaderFetchView(pSource, pReq->header.vgId, &view);
    }
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  } else {
    view.runtime.isMultiGroupCalc = pSource->isMultiGroupCalc;
    view.runtime.stbPartByTbname = pSource->stbPartByTbname;
    view.runtime.curWindow = pSource->curWindow;
    view.runtime.curIdx = pSource->curIdx;
    view.runtime.sessionId = pSource->sessionId;
    view.runtime.streamGen = pSource->streamGen;
    view.runtime.withExternalWindow = pSource->withExternalWindow;
    view.runtime.externalWindowNeedsPrevRow = pSource->externalWindowNeedsPrevRow;
    view.runtime.triggerType = pSource->triggerType;
    view.runtime.isWindowTrigger = pSource->isWindowTrigger;
    view.runtime.precision = pSource->precision;
  }
  SResFetchReq request = *pReq;
  request.pStRtFuncInfo = &view.runtime;
  request.pContextFrames = NULL;
  int32_t len = tEncodeSResFetchReq(NULL, 0, &request, request.reset, request.reset && !request.readerDimensionBatch,
                                    view.runtime.pContextPolicy, view.runtime.pAncestorContext, NULL, NULL);
  if (len < 0) {
    code = len;
    goto _exit;
  }
  pBuf = taosMemoryMalloc(len);
  if (pBuf == NULL) {
    code = terrno;
    goto _exit;
  }
  code = tEncodeSResFetchReq(pBuf, len, &request, request.reset, request.reset && !request.readerDimensionBatch,
                             view.runtime.pContextPolicy, view.runtime.pAncestorContext, NULL, NULL);
  if (code < 0) goto _exit;
  *ppBuf = pBuf;
  *pLen = code;
  pBuf = NULL;
  code = TSDB_CODE_SUCCESS;

_exit:
  taosMemoryFree(pBuf);
  tClearStreamReaderFetchView(&view);
  return code;
}

int32_t tBuildStreamPreparedFetchReq(SResFetchReq *pReq, const SStreamRuntimeFuncInfo *pBatch,
                                     const SStreamFetchContextSelection *pSelection, void **ppBuf, int32_t *pLen) {
  if (ppBuf != NULL) *ppBuf = NULL;
  if (pLen != NULL) *pLen = 0;
  if (pReq == NULL || pBatch == NULL || pSelection == NULL || ppBuf == NULL || pLen == NULL ||
      pReq->pStRtFuncInfo == NULL || !pReq->reset || pReq->pOpParam != NULL || pReq->pContextFrames != NULL ||
      !pBatch->isMultiGroupCalc || pBatch->pGroupReadInfos == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  const bool nodeRequest = pReq->pStRtFuncInfo == pBatch;
  if ((pReq->readerDimensionBatch && (!pReq->readerGroupMode || pReq->dynTbname || pReq->readerFetchId == 0)) ||
      (nodeRequest && !pReq->readerDimensionBatch &&
       (pReq->readerFetchId == 0 || pReq->header.vgId != pBatch->curNodeId)) ||
      (!nodeRequest && (pReq->pStRtFuncInfo->isMultiGroupCalc || pReq->readerFetchId != 0))) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!nodeRequest) {
    const SStreamRuntimeFuncInfo *pCurrent = pReq->pStRtFuncInfo;
    const SSTriggerGroupCalcInfo *pCalc =
        tSimpleHashGet(pBatch->pGroupCalcInfos, &pCurrent->groupId, sizeof(pCurrent->groupId));
    if (pCalc == NULL || pBatch->groupId != pCurrent->groupId || pBatch->curGrpCalc != pCalc ||
        pBatch->pStreamPesudoFuncVals != pCalc->pParams || pBatch->pStreamPartColVals != pCalc->pGroupColVals ||
        pCurrent->curGrpCalc != pCalc || pCurrent->pStreamPesudoFuncVals != pCalc->pParams ||
        pCurrent->pStreamPartColVals != pCalc->pGroupColVals || pCurrent->rollupTbCount != pCalc->rollupTbCount ||
        pCurrent->createTable != &pCalc->createTable || pCurrent->pGroupCalcInfos != pBatch->pGroupCalcInfos ||
        pCurrent->pGroupReadInfos != pBatch->pGroupReadInfos || pCurrent->pContextPolicy == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }
  }

  int32_t                code = TSDB_CODE_SUCCESS;
  void                  *pBuf = NULL;
  SStreamReaderFetchView view = {0};
  code = tPrepareStreamFetchRuntimeView(pSelection, pBatch, pReq->pStRtFuncInfo, &view);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if (pReq->readerDimensionBatch != view.borrowedDimensionBatch) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }
  if (view.borrowedDimensionBatch) {
    code = tValidateStreamDimensionReaderContext(&view.runtime, true);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  SResFetchReq request = *pReq;
  request.pStRtFuncInfo = &view.runtime;
  request.pContextFrames = NULL;
  int32_t len =
      tEncodeSResFetchReq(NULL, 0, &request, true, !view.borrowedDimensionBatch, NULL, NULL, NULL, pSelection);
  if (len < 0) {
    code = len;
    goto _exit;
  }
  pBuf = taosMemoryMalloc(len);
  if (pBuf == NULL) {
    code = terrno;
    goto _exit;
  }
  code = tEncodeSResFetchReq(pBuf, len, &request, true, !view.borrowedDimensionBatch, NULL, NULL, NULL, pSelection);
  if (code < 0) goto _exit;
  *ppBuf = pBuf;
  *pLen = code;
  pBuf = NULL;
  code = TSDB_CODE_SUCCESS;

_exit:
  taosMemoryFree(pBuf);
  tClearStreamReaderFetchView(&view);
  return code;
}

void tDestroySResFetchReq(SResFetchReq *pReq) {
  if (pReq != NULL) {
    (void)tDestroyStRtFuncInfo(pReq->pStRtFuncInfo);
    taosMemoryFree(pReq->pStRtFuncInfo);
    tDestroyStreamContextFrames(&pReq->pContextFrames);
  }
}

int32_t tSerializeSMqPollReq(void *buf, int32_t bufLen, SMqPollReq *pReq) {
  int32_t headLen = sizeof(SMsgHead);
  int32_t code = 0;
  int32_t lino;
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->subKey));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->withTbName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->useSnapshot));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->epoch));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->reqId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->consumerId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeout));
  TAOS_CHECK_EXIT(tEncodeSTqOffsetVal(&encoder, &pReq->reqOffset));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->enableReplay));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->sourceExcluded));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->enableBatchMeta));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->rawData));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->minPollRows));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->startTs));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->head.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSMqPollReq(void *buf, int32_t bufLen, SMqPollReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  int32_t  headLen = sizeof(SMsgHead);
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->subKey, sizeof(pReq->subKey)));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->withTbName));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->useSnapshot));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->epoch));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->reqId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->consumerId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeout));
  TAOS_CHECK_EXIT(tDecodeSTqOffsetVal(&decoder, &pReq->reqOffset));

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enableReplay));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->sourceExcluded));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->enableBatchMeta));
  } else {
    pReq->enableBatchMeta = false;
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->rawData));
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->minPollRows));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->startTs));
  } else {
    pReq->startTs = 0;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tDestroySMqPollReq(SMqPollReq *pReq) {
  tOffsetDestroy(&pReq->reqOffset);
  if (pReq->uidHash != NULL) {
    taosHashCleanup(pReq->uidHash);
    pReq->uidHash = NULL;
  }
}
int32_t tSerializeSTaskDropReq(void *buf, int32_t bufLen, STaskDropReq *pReq) {
  int32_t code = 0;
  int32_t lino;
  int32_t tlen;
  int32_t headLen = sizeof(SMsgHead);
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->sId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->queryId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->refId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->execId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->clientId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSTaskDropReq(void *buf, int32_t bufLen, STaskDropReq *pReq) {
  int32_t headLen = sizeof(SMsgHead);
  if (buf == NULL || bufLen < headLen) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t code = 0;
  int32_t lino;

  SMsgHead *pHead = buf;
  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->sId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->queryId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->refId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->execId));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->clientId));
  } else {
    pReq->clientId = 0;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSTaskNotifyReq(void *buf, int32_t bufLen, STaskNotifyReq *pReq) {
  int32_t code = 0;
  int32_t lino;
  int32_t tlen;
  int32_t headLen = sizeof(SMsgHead);
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->sId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->queryId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->refId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->execId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->clientId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSTaskNotifyReq(void *buf, int32_t bufLen, STaskNotifyReq *pReq) {
  int32_t headLen = sizeof(SMsgHead);
  if (buf == NULL || bufLen < headLen) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t code = 0;
  int32_t lino;

  SMsgHead *pHead = buf;
  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->sId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->queryId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->refId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->execId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, (int32_t *)&pReq->type));
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->clientId));
  } else {
    pReq->clientId = 0;
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSQueryTableRsp(void *buf, int32_t bufLen, SQueryTableRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->code));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->affectedRows));
  int32_t tbNum = taosArrayGetSize(pRsp->tbVerInfo);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, tbNum));
  if (tbNum > 0) {
    for (int32_t i = 0; i < tbNum; ++i) {
      STbVerInfo *pVer = taosArrayGet(pRsp->tbVerInfo, i);
      TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pVer->tbFName));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVer->sversion));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVer->tversion));
    }
  }

  if (tbNum > 0) {
    for (int32_t i = 0; i < tbNum; ++i) {
      STbVerInfo *pVer = taosArrayGet(pRsp->tbVerInfo, i);
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVer->rversion));
    }
  }

  // backward-compat field: extErrMsg (optional, only written when non-NULL)
  int8_t hasExtErrMsg = (pRsp->extErrMsg != NULL) ? 1 : 0;
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, hasExtErrMsg));
  if (hasExtErrMsg) {
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->extErrMsg));
  }

  int8_t hasExtPushdownDiag = (pRsp->extPushdownDiag != NULL) ? 1 : 0;
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, hasExtPushdownDiag));
  if (hasExtPushdownDiag) {
    TAOS_CHECK_EXIT(tEncodeSExtPushdownDiagnostic(&encoder, pRsp->extPushdownDiag));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSQueryTableRsp(void *buf, int32_t bufLen, SQueryTableRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->code));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->affectedRows));
  int32_t tbNum = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &tbNum));
  if (tbNum > 0) {
    pRsp->tbVerInfo = taosArrayInit(tbNum, sizeof(STbVerInfo));
    if (NULL == pRsp->tbVerInfo) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < tbNum; i++) {
      STbVerInfo tbVer;
      TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, tbVer.tbFName));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &tbVer.sversion));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &tbVer.tversion));
      tbVer.rversion = 1;
      if (NULL == taosArrayPush(pRsp->tbVerInfo, &tbVer)) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    if (tbNum > 0) {
      for (int32_t i = 0; i < tbNum; i++) {
        STbVerInfo *pVer = taosArrayGet(pRsp->tbVerInfo, i);
        if (NULL == pVer) {
          TAOS_CHECK_EXIT(terrno);
        }
        TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pVer->rversion));
      }
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    int8_t hasExtErrMsg = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &hasExtErrMsg));
    if (hasExtErrMsg) {
      TAOS_CHECK_EXIT(tDecodeCStrAlloc(&decoder, &pRsp->extErrMsg));
    }
  }

  if (!tDecodeIsEnd(&decoder)) {
    int8_t hasExtPushdownDiag = 0;
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &hasExtPushdownDiag));
    if (hasExtPushdownDiag) {
      pRsp->extPushdownDiag = taosMemoryCalloc(1, sizeof(SExtPushdownDiagnostic));
      if (NULL == pRsp->extPushdownDiag) {
        TAOS_CHECK_EXIT(terrno);
      }
      TAOS_CHECK_EXIT(tDecodeSExtPushdownDiagnostic(&decoder, pRsp->extPushdownDiag));
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSSchedulerHbReq(void *buf, int32_t bufLen, SSchedulerHbReq *pReq) {
  int32_t code = 0;
  int32_t lino;
  int32_t tlen;
  int32_t headLen = sizeof(SMsgHead);
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->clientId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->epId.nodeId));
  TAOS_CHECK_EXIT(tEncodeU16(&encoder, pReq->epId.ep.port));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->epId.ep.fqdn));
  if (pReq->taskAction) {
    int32_t num = taosArrayGetSize(pReq->taskAction);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
    for (int32_t i = 0; i < num; ++i) {
      STaskAction *action = taosArrayGet(pReq->taskAction, i);
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, action->queryId));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, action->taskId));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, action->action));
    }
  } else {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, 0));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }
    return tlen + headLen;
  }
}

int32_t tDeserializeSSchedulerHbReq(void *buf, int32_t bufLen, SSchedulerHbReq *pReq) {
  int32_t   headLen = sizeof(SMsgHead);
  if (buf == NULL || bufLen < headLen) {
    return TSDB_CODE_INVALID_MSG;
  }

  SMsgHead *pHead = buf;
  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;
  int32_t code = 0;
  int32_t lino;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->clientId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->epId.nodeId));
  TAOS_CHECK_EXIT(tDecodeU16(&decoder, &pReq->epId.ep.port));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->epId.ep.fqdn));
  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  if (num > 0) {
    pReq->taskAction = taosArrayInit(num, sizeof(STaskStatus));
    if (NULL == pReq->taskAction) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < num; ++i) {
      STaskAction action = {0};
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &action.queryId));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &action.taskId));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &action.action));
      if (taosArrayPush(pReq->taskAction, &action) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  } else {
    pReq->taskAction = NULL;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSSchedulerHbReq(SSchedulerHbReq *pReq) { taosArrayDestroy(pReq->taskAction); }

int32_t tSerializeSSchedulerHbRsp(void *buf, int32_t bufLen, SSchedulerHbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->epId.nodeId));
  TAOS_CHECK_EXIT(tEncodeU16(&encoder, pRsp->epId.ep.port));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->epId.ep.fqdn));
  if (pRsp->taskStatus) {
    int32_t num = taosArrayGetSize(pRsp->taskStatus);
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, num));
    for (int32_t i = 0; i < num; ++i) {
      STaskStatus *status = taosArrayGet(pRsp->taskStatus, i);
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, status->queryId));
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, status->taskId));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, status->refId));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, status->subJobId));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, status->execId));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, status->status));
    }
    for (int32_t i = 0; i < num; ++i) {
      STaskStatus *status = taosArrayGet(pRsp->taskStatus, i);
      TAOS_CHECK_EXIT(tEncodeU64(&encoder, status->clientId));
    }
  } else {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, 0));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSSchedulerHbRsp(void *buf, int32_t bufLen, SSchedulerHbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->epId.nodeId));
  TAOS_CHECK_EXIT(tDecodeU16(&decoder, &pRsp->epId.ep.port));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->epId.ep.fqdn));
  int32_t num = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &num));
  if (num > 0) {
    pRsp->taskStatus = taosArrayInit(num, sizeof(STaskStatus));
    if (NULL == pRsp->taskStatus) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < num; ++i) {
      STaskStatus status = {0};
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &status.queryId));
      TAOS_CHECK_EXIT(tDecodeU64(&decoder, &status.taskId));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &status.refId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &status.subJobId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &status.execId));
      TAOS_CHECK_EXIT(tDecodeI8(&decoder, &status.status));
      if (taosArrayPush(pRsp->taskStatus, &status) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
    if (!tDecodeIsEnd(&decoder)) {
      for (int32_t i = 0; i < num; ++i) {
        STaskStatus *status = taosArrayGet(pRsp->taskStatus, i);
        TAOS_CHECK_EXIT(tDecodeU64(&decoder, &status->clientId));
      }
    }
  } else {
    pRsp->taskStatus = NULL;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSSchedulerHbRsp(SSchedulerHbRsp *pRsp) { taosArrayDestroy(pRsp->taskStatus); }

int tEncodeSVCreateTbBatchRsp(SEncoder *pCoder, const SVCreateTbBatchRsp *pRsp) {
  int32_t        nRsps = taosArrayGetSize(pRsp->pArray);
  SVCreateTbRsp *pCreateRsp;

  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI32v(pCoder, nRsps));
  for (int32_t i = 0; i < nRsps; i++) {
    pCreateRsp = taosArrayGet(pRsp->pArray, i);
    TAOS_CHECK_RETURN(tEncodeSVCreateTbRsp(pCoder, pCreateRsp));
  }

  tEndEncode(pCoder);
  return 0;
}

int tDecodeSVCreateTbBatchRsp(SDecoder *pCoder, SVCreateTbBatchRsp *pRsp) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeI32v(pCoder, &pRsp->nRsps));
  pRsp->pRsps = (SVCreateTbRsp *)tDecoderMalloc(pCoder, (int64_t)pRsp->nRsps * sizeof(*pRsp->pRsps));
  if (pRsp->pRsps == NULL) {
    TAOS_CHECK_RETURN(terrno);
  }
  for (int32_t i = 0; i < pRsp->nRsps; i++) {
    TAOS_CHECK_RETURN(tDecodeSVCreateTbRsp(pCoder, pRsp->pRsps + i));
  }

  tEndDecode(pCoder);
  return 0;
}

int32_t tEncodeTSma(SEncoder *pCoder, const STSma *pSma) {
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pSma->version));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pSma->intervalUnit));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pSma->slidingUnit));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pSma->timezoneInt));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pSma->dstVgId));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pSma->indexName));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pSma->exprLen));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pSma->tagsFilterLen));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pSma->indexUid));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pSma->tableUid));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pSma->dstTbUid));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pSma->dstTbName));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pSma->interval));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pSma->offset));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pSma->sliding));
  if (pSma->exprLen > 0) {
    TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pSma->expr));
  }
  if (pSma->tagsFilterLen > 0) {
    TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pSma->tagsFilter));
  }

  TAOS_CHECK_RETURN(tEncodeSSchemaWrapper(pCoder, &pSma->schemaRow));
  TAOS_CHECK_RETURN(tEncodeSSchemaWrapper(pCoder, &pSma->schemaTag));

  return 0;
}

int32_t tDecodeTSma(SDecoder *pCoder, STSma *pSma, bool deepCopy) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pSma->version));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pSma->intervalUnit));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pSma->slidingUnit));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pSma->timezoneInt));
  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pSma->dstVgId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pCoder, pSma->indexName));
  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pSma->exprLen));
  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pSma->tagsFilterLen));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSma->indexUid));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSma->tableUid));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSma->dstTbUid));
  if (deepCopy) {
    TAOS_CHECK_EXIT(tDecodeCStrAlloc(pCoder, &pSma->dstTbName));
  } else {
    TAOS_CHECK_EXIT(tDecodeCStr(pCoder, &pSma->dstTbName));
  }

  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSma->interval));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSma->offset));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSma->sliding));
  if (pSma->exprLen > 0) {
    if (deepCopy) {
      TAOS_CHECK_EXIT(tDecodeCStrAlloc(pCoder, &pSma->expr));
    } else {
      TAOS_CHECK_EXIT(tDecodeCStr(pCoder, &pSma->expr));
    }
  } else {
    pSma->expr = NULL;
  }
  if (pSma->tagsFilterLen > 0) {
    if (deepCopy) {
      TAOS_CHECK_EXIT(tDecodeCStrAlloc(pCoder, &pSma->tagsFilter));
    } else {
      TAOS_CHECK_EXIT(tDecodeCStr(pCoder, &pSma->tagsFilter));
    }
  } else {
    pSma->tagsFilter = NULL;
  }
  // only needed in dstVgroup
  TAOS_CHECK_EXIT(tDecodeSSchemaWrapperEx(pCoder, &pSma->schemaRow));
  TAOS_CHECK_EXIT(tDecodeSSchemaWrapperEx(pCoder, &pSma->schemaTag));

_exit:
  return code;
}

int32_t tEncodeSVCreateTSmaReq(SEncoder *pCoder, const SVCreateTSmaReq *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeTSma(pCoder, pReq));
  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSVCreateTSmaReq(SDecoder *pCoder, SVCreateTSmaReq *pReq) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeTSma(pCoder, pReq, false));
  tEndDecode(pCoder);
  return 0;
}

int32_t tEncodeSVDropTSmaReq(SEncoder *pCoder, const SVDropTSmaReq *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->indexUid));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->indexName));

  tEndEncode(pCoder);
  return 0;
}

int32_t tSerializeSVDeleteReq(void *buf, int32_t bufLen, SVDeleteReq *pReq) {
  int32_t code = 0;
  int32_t lino;
  int32_t headLen = sizeof(SMsgHead);
  if (buf != NULL) {
    buf = (char *)buf + headLen;
    bufLen -= headLen;
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->sId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->queryId));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->taskId));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pReq->sqlLen));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->sql));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, pReq->msg, pReq->phyLen));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->source));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pReq->clientId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->secureDelete));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tEncoderClear(&encoder);
    return code;
  } else {
    int32_t tlen = encoder.pos;
    tEncoderClear(&encoder);

    if (buf != NULL) {
      SMsgHead *pHead = (SMsgHead *)((char *)buf - headLen);
      pHead->vgId = htonl(pReq->header.vgId);
      pHead->contLen = htonl(tlen + headLen);
    }

    return tlen + headLen;
  }
}

int32_t tDeserializeSVDeleteReq(void *buf, int32_t bufLen, SVDeleteReq *pReq) {
  int32_t   code = 0;
  int32_t   lino;
  int32_t   headLen = sizeof(SMsgHead);
  SMsgHead *pHead = buf;
  pHead->vgId = pReq->header.vgId;
  pHead->contLen = pReq->header.contLen;

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->sId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->queryId));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->taskId));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pReq->sqlLen));
  pReq->sql = taosMemoryCalloc(1, pReq->sqlLen + 1);
  if (NULL == pReq->sql) {
    TAOS_CHECK_EXIT(terrno);
  }
  TAOS_CHECK_EXIT(tDecodeCStrToN(&decoder, pReq->sql, pReq->sqlLen + 1));
  uint64_t msgLen = 0;
  TAOS_CHECK_EXIT(tDecodeBinaryAlloc(&decoder, (void **)&pReq->msg, &msgLen));
  pReq->phyLen = msgLen;

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->source));
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pReq->clientId));
  } else {
    pReq->clientId = 0;
  }
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->secureDelete));
  } else {
    pReq->secureDelete = 0;
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    taosMemoryFreeClear(pReq->sql);
    taosMemoryFreeClear(pReq->msg);
    pReq->phyLen = 0;
  }
  return code;
}

int32_t tEncodeSVDeleteRsp(SEncoder *pCoder, const SVDeleteRsp *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->affectedRows));
  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSVDeleteRsp(SDecoder *pCoder, SVDeleteRsp *pReq) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->affectedRows));
  tEndDecode(pCoder);
  return 0;
}

int32_t tEncodeSRSmaParam(SEncoder *pCoder, const SRSmaParam *pRSmaParam) {
  int32_t code = 0, lino = 0;
  if (pRSmaParam->name && pRSmaParam->name[0] != '\0') {
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pRSmaParam->name));
  } else {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pRSmaParam->uid));
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pRSmaParam->intervalUnit));
  TAOS_CHECK_EXIT(tEncodeI64v(pCoder, pRSmaParam->interval[0]));
  TAOS_CHECK_EXIT(tEncodeI64v(pCoder, pRSmaParam->interval[1]));
  TAOS_CHECK_EXIT(tEncodeI16v(pCoder, pRSmaParam->nFuncs));
  if (pRSmaParam->nFuncs > 0) {
    if (pRSmaParam->funcColIds == NULL || pRSmaParam->funcIds == NULL) {
      TAOS_CHECK_EXIT(terrno = EINVAL);
    }
    for (int16_t i = 0; i < pRSmaParam->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tEncodeI16v(pCoder, pRSmaParam->funcColIds[i]));
      TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pRSmaParam->funcIds[i]));
    }
  }
_exit:
  return code;
}

int32_t tDecodeSRSmaParam(SDecoder *pCoder, SRSmaParam *pRSmaParam) {
  int32_t code = 0, lino = 0;
  // pRSmaParam->name is kept in the super table entry as a C string and later walked by
  // tEncodeSRSmaParam() -> tEncodeCStr() -> strlen() when the entry is persisted, so the wire
  // payload must carry its NUL terminator; otherwise that walk runs past the end of the RPC
  // buffer (CWE-125). rsmaNameLen == 0 also covers an empty encoding, for which the decoder
  // yields a one-past-end pointer that must not be dereferenced.
  char    *pRsmaName = NULL;
  uint32_t rsmaNameLen = 0;
  TAOS_CHECK_EXIT(tDecodeCStrAndLen(pCoder, &pRsmaName, &rsmaNameLen));
  if (rsmaNameLen == 0 || pRsmaName[rsmaNameLen] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  pRSmaParam->name = pRsmaName;
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pRSmaParam->uid));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, (int8_t *)&pRSmaParam->intervalUnit));
  TAOS_CHECK_EXIT(tDecodeI64v(pCoder, &pRSmaParam->interval[0]));
  TAOS_CHECK_EXIT(tDecodeI64v(pCoder, &pRSmaParam->interval[1]));
  TAOS_CHECK_EXIT(tDecodeI16v(pCoder, &pRSmaParam->nFuncs));
  if (pRSmaParam->nFuncs > 0) {
    pRSmaParam->funcColIds = (col_id_t *)tDecoderMalloc(pCoder, (int64_t)pRSmaParam->nFuncs * sizeof(col_id_t));
    pRSmaParam->funcIds = (func_id_t *)tDecoderMalloc(pCoder, (int64_t)pRSmaParam->nFuncs * sizeof(func_id_t));
    if (pRSmaParam->funcColIds == NULL || pRSmaParam->funcIds == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int16_t i = 0; i < pRSmaParam->nFuncs; ++i) {
      TAOS_CHECK_EXIT(tDecodeI16v(pCoder, &pRSmaParam->funcColIds[i]));
      TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pRSmaParam->funcIds[i]));
    }
  }

_exit:
  return code;
}

void tFreeSColRefArray(SColRef* pColRef, int32_t nCols) {
  if (pColRef == NULL) return;
  for (int32_t i = 0; i < nCols; i++) {
    taosMemoryFreeClear(pColRef[i].tagCondJson);
    taosMemoryFreeClear(pColRef[i].filterCondJson);
  }
}

const SVtableBindingLink* tVtableBindingForColumn(const SVtableReferenceExt* pExt, col_id_t colId) {
  if (pExt == NULL) return NULL;
  for (int32_t i = 0; i < pExt->nBindings; ++i) {
    if (pExt->pBindings[i].colId == colId) return &pExt->pBindings[i];
  }
  return NULL;
}

const SReferenceEntry* tVtableReferenceForColumn(const SVtableReferenceExt* pExt, col_id_t colId) {
  const SVtableBindingLink* pLink = tVtableBindingForColumn(pExt, colId);
  if (pLink == NULL || pLink->bindingKind != VTABLE_BINDING_REFERENCE) return NULL;
  for (int32_t i = 0; i < pExt->nReferences; ++i) {
    if (strcmp(pExt->pReferences[i].alias, pLink->alias) == 0) return &pExt->pReferences[i];
  }
  return NULL;
}

void tFreeVtableReferenceExt(SVtableReferenceExt* pExt) {
  if (pExt == NULL) return;
  taosMemoryFree(pExt->pReferences);
  taosMemoryFree(pExt->pBindings);
  taosMemoryFree(pExt->pDeclarations);
  memset(pExt, 0, sizeof(*pExt));
}

static int32_t validateVtableReferenceExt(const SVtableReferenceExt* pExt) {
  int32_t referenceDeclarations = 0;
  if (pExt->nReferences < 0 || pExt->nReferences > TSDB_MAX_VTABLE_REFERENCES ||
      pExt->nBindings < 0 || pExt->nBindings > TSDB_MAX_COLUMNS ||
      pExt->nDeclarations < pExt->nReferences ||
      pExt->nDeclarations > TSDB_MAX_COLUMNS + TSDB_MAX_VTABLE_REFERENCES ||
      (pExt->nReferences && pExt->pReferences == NULL) ||
      (pExt->nBindings && pExt->pBindings == NULL) ||
      (pExt->nDeclarations && pExt->pDeclarations == NULL)) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < pExt->nDeclarations; ++i) {
    const SVtableDeclOrder* pDecl = &pExt->pDeclarations[i];
    if (pDecl->alias[0] == 0 ||
        (pDecl->bindingKind != VTABLE_BINDING_REFERENCE && pDecl->bindingKind != VTABLE_BINDING_SERIES)) {
      return TSDB_CODE_INVALID_MSG;
    }
    if (pDecl->bindingKind == VTABLE_BINDING_REFERENCE) ++referenceDeclarations;
    for (int32_t j = 0; j < i; ++j) {
      if (strcmp(pDecl->alias, pExt->pDeclarations[j].alias) == 0) return TSDB_CODE_INVALID_MSG;
    }
  }
  if (referenceDeclarations != pExt->nReferences) return TSDB_CODE_INVALID_MSG;
  for (int32_t i = 0; i < pExt->nReferences; ++i) {
    const SReferenceEntry* pRef = &pExt->pReferences[i];
    bool found = false;
    if (pRef->alias[0] == 0 || pRef->sourceName[0] == 0 ||
        pRef->objectName[0] == 0 || pRef->timeColumn[0] == 0) return TSDB_CODE_INVALID_MSG;
    for (int32_t j = 0; j < i; ++j) {
      if (strcmp(pRef->alias, pExt->pReferences[j].alias) == 0) return TSDB_CODE_INVALID_MSG;
    }
    for (int32_t j = 0; j < pExt->nDeclarations; ++j) {
      const SVtableDeclOrder* pDecl = &pExt->pDeclarations[j];
      if (pDecl->bindingKind == VTABLE_BINDING_REFERENCE && strcmp(pDecl->alias, pRef->alias) == 0) found = true;
    }
    if (!found) return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < pExt->nBindings; ++i) {
    const SVtableBindingLink* pLink = &pExt->pBindings[i];
    bool found = false;
    if (pLink->colId < 0 || pLink->alias[0] == 0) return TSDB_CODE_INVALID_MSG;
    for (int32_t j = 0; j < i; ++j) {
      if (pLink->colId == pExt->pBindings[j].colId) return TSDB_CODE_INVALID_MSG;
    }
    for (int32_t j = 0; j < pExt->nDeclarations; ++j) {
      const SVtableDeclOrder* pDecl = &pExt->pDeclarations[j];
      if (pDecl->bindingKind == pLink->bindingKind && strcmp(pDecl->alias, pLink->alias) == 0) found = true;
    }
    if (!found || (pLink->bindingKind == VTABLE_BINDING_REFERENCE &&
                   tVtableReferenceForColumn(pExt, pLink->colId) == NULL)) return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tCloneVtableReferenceExt(const SVtableReferenceExt* pSrc, SVtableReferenceExt* pDst) {
  SVtableReferenceExt copy = {0};
  TAOS_CHECK_RETURN(validateVtableReferenceExt(pSrc));
  if (pSrc->nReferences) {
    copy.pReferences = taosMemoryMalloc(pSrc->nReferences * sizeof(SReferenceEntry));
    if (copy.pReferences == NULL) goto oom;
    memcpy(copy.pReferences, pSrc->pReferences, pSrc->nReferences * sizeof(SReferenceEntry));
  }
  if (pSrc->nBindings) {
    copy.pBindings = taosMemoryMalloc(pSrc->nBindings * sizeof(SVtableBindingLink));
    if (copy.pBindings == NULL) goto oom;
    memcpy(copy.pBindings, pSrc->pBindings, pSrc->nBindings * sizeof(SVtableBindingLink));
  }
  if (pSrc->nDeclarations) {
    copy.pDeclarations = taosMemoryMalloc(pSrc->nDeclarations * sizeof(SVtableDeclOrder));
    if (copy.pDeclarations == NULL) goto oom;
    memcpy(copy.pDeclarations, pSrc->pDeclarations, pSrc->nDeclarations * sizeof(SVtableDeclOrder));
  }
  copy.nReferences = pSrc->nReferences;
  copy.nBindings = pSrc->nBindings;
  copy.nDeclarations = pSrc->nDeclarations;
  *pDst = copy;
  return TSDB_CODE_SUCCESS;
oom:
  tFreeVtableReferenceExt(&copy);
  return terrno;
}

int32_t tEncodeVtableReferenceExt(SEncoder* pEncoder, const SVtableReferenceExt* pExt) {
  TAOS_CHECK_RETURN(validateVtableReferenceExt(pExt));
  TAOS_CHECK_RETURN(tEncodeI32v(pEncoder, pExt->nReferences));
  for (int32_t i = 0; i < pExt->nReferences; ++i) {
    const SReferenceEntry* pRef = &pExt->pReferences[i];
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRef->alias));
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRef->sourceType));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRef->sourceName));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRef->dbName));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRef->schemaName));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRef->objectName));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pRef->timeColumn));
  }
  TAOS_CHECK_RETURN(tEncodeI32v(pEncoder, pExt->nBindings));
  for (int32_t i = 0; i < pExt->nBindings; ++i) {
    const SVtableBindingLink* pLink = &pExt->pBindings[i];
    TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pLink->colId));
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pLink->bindingKind));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pLink->alias));
  }
  TAOS_CHECK_RETURN(tEncodeI32v(pEncoder, pExt->nDeclarations));
  for (int32_t i = 0; i < pExt->nDeclarations; ++i) {
    TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pExt->pDeclarations[i].bindingKind));
    TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pExt->pDeclarations[i].alias));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tDecodeVtableReferenceExt(SDecoder* pDecoder, SVtableReferenceExt* pExt) {
  int32_t code = 0;
  int32_t lino = 0;
  SVtableReferenceExt result = {0};
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &result.nReferences));
  if (result.nReferences < 0 || result.nReferences > TSDB_MAX_VTABLE_REFERENCES) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (result.nReferences) {
    result.pReferences = taosMemoryCalloc(result.nReferences, sizeof(SReferenceEntry));
    if (result.pReferences == NULL) TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < result.nReferences; ++i) {
    SReferenceEntry* pRef = &result.pReferences[i];
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->alias, sizeof(pRef->alias)));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRef->sourceType));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->sourceName, sizeof(pRef->sourceName)));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->dbName, sizeof(pRef->dbName)));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->schemaName, sizeof(pRef->schemaName)));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->objectName, sizeof(pRef->objectName)));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pRef->timeColumn, sizeof(pRef->timeColumn)));
  }
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &result.nBindings));
  if (result.nBindings < 0 || result.nBindings > TSDB_MAX_COLUMNS) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (result.nBindings) {
    result.pBindings = taosMemoryCalloc(result.nBindings, sizeof(SVtableBindingLink));
    if (result.pBindings == NULL) TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < result.nBindings; ++i) {
    SVtableBindingLink* pLink = &result.pBindings[i];
    TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &pLink->colId));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pLink->bindingKind));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pLink->alias, sizeof(pLink->alias)));
  }
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &result.nDeclarations));
  if (result.nDeclarations < 0 || result.nDeclarations > TSDB_MAX_COLUMNS + TSDB_MAX_VTABLE_REFERENCES) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (result.nDeclarations) {
    result.pDeclarations = taosMemoryCalloc(result.nDeclarations, sizeof(SVtableDeclOrder));
    if (result.pDeclarations == NULL) TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < result.nDeclarations; ++i) {
    SVtableDeclOrder* pDecl = &result.pDeclarations[i];
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pDecl->bindingKind));
    TAOS_CHECK_EXIT(tDecodeCStrToFixed(pDecoder, pDecl->alias, sizeof(pDecl->alias)));
  }
  TAOS_CHECK_EXIT(validateVtableReferenceExt(&result));
  *pExt = result;
  return TSDB_CODE_SUCCESS;
_exit:
  tFreeVtableReferenceExt(&result);
  return code;
}

int32_t tEncodeSSeriesWrapper(SEncoder* pCoder, const SSeriesWrapper* pWrapper) {
  int32_t code = 0;
  int32_t lino;
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->nSeries));
  for (int32_t i = 0; i < pWrapper->nSeries; i++) {
    SSeriesEntry* p = &pWrapper->pSeries[i];
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, p->alias));
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, p->sourceName));
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, p->dbName));
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, p->measurementName));
    // Always emit tagCondLen so the decoder can read it unconditionally.
    TAOS_CHECK_EXIT(tEncodeI32(pCoder, p->tagCondLen));
    if (p->tagCondLen > 0) {
      TAOS_CHECK_EXIT(tEncodeBinary(pCoder, (const uint8_t*)p->tagCondJson, p->tagCondLen));
    }
  }
_exit:
  return code;
}

int32_t tDecodeSSeriesWrapper(SDecoder* pDecoder, SSeriesWrapper* pWrapper) {
  int32_t code = 0;
  int32_t lino;
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pWrapper->nSeries));
  // nSeries is wire-controlled and later used to size/index pSeries: reject negative counts.
  if (pWrapper->nSeries < 0) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (pWrapper->nSeries > 0) {
    pWrapper->pSeries = taosMemoryCalloc(pWrapper->nSeries, sizeof(SSeriesEntry));
    if (!pWrapper->pSeries) { TAOS_CHECK_EXIT(terrno); }
    for (int32_t i = 0; i < pWrapper->nSeries; i++) {
      SSeriesEntry* p = &pWrapper->pSeries[i];
      TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, p->alias));
      TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, p->sourceName));
      TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, p->dbName));
      TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, p->measurementName));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &p->tagCondLen));
      if (p->tagCondLen > 0) {
        uint8_t* tmpBuf = NULL;
        uint32_t tmpLen = 0;
        TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &tmpBuf, &tmpLen));
        if ((int32_t)tmpLen != p->tagCondLen) {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        p->tagCondJson = taosMemoryMalloc(p->tagCondLen + 1);
        if (p->tagCondJson == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        TAOS_MEMCPY(p->tagCondJson, tmpBuf, p->tagCondLen);
        p->tagCondJson[p->tagCondLen] = '\0';
      }
    }
  } else {
    pWrapper->pSeries = NULL;
  }
_exit:
  if (code) { tFreeSSeriesWrapper(pWrapper); }
  return code;
}

void tFreeSSeriesWrapper(SSeriesWrapper* pWrapper) {
  if (!pWrapper || !pWrapper->pSeries) return;
  for (int32_t i = 0; i < pWrapper->nSeries; i++) {
    taosMemoryFreeClear(pWrapper->pSeries[i].tagCondJson);
  }
  taosMemoryFreeClear(pWrapper->pSeries);
  pWrapper->nSeries = 0;
}

static int32_t tEncodeSColRefWrapperBase(SEncoder *pCoder, const SColRef *pColRef) {
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pColRef->hasRef));
  TAOS_CHECK_RETURN(tEncodeI16v(pCoder, pColRef->id));
  if (pColRef->hasRef) {
    TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pColRef->refDbName));
    TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pColRef->refTableName));
    TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pColRef->refColName));
  }
  return 0;
}

static int32_t tDecodeSColRefWrapperBase(SDecoder *pDecoder, SColRef *pColRef) {
  pColRef->tagCondLen = 0;
  pColRef->tagCondJson = NULL;
  pColRef->filterCondLen = 0;
  pColRef->filterCondJson = NULL;
  pColRef->refType = 0;
  pColRef->refSourceName[0] = '\0';
  pColRef->refSchemaName[0] = '\0';
  TAOS_CHECK_RETURN(tDecodeI8(pDecoder, (int8_t *)&pColRef->hasRef));
  TAOS_CHECK_RETURN(tDecodeI16v(pDecoder, &pColRef->id));
  if (pColRef->hasRef) {
    TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pColRef->refDbName));
    TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pColRef->refTableName));
    TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pColRef->refColName));
  }
  return 0;
}

static int32_t tEncodeSColRefWrapperLegacy(SEncoder *pCoder, const SColRefWrapper *pWrapper) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->nCols));
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->version));
  for (int32_t i = 0; i < pWrapper->nCols; i++) {
    SColRef *p = &pWrapper->pColRef[i];
    TAOS_CHECK_EXIT(tEncodeSColRefWrapperBase(pCoder, p));
  }

  // Encode tag references (new field, appended for backward compatibility)
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->nTagRefs));
  for (int32_t i = 0; i < pWrapper->nTagRefs; i++) {
    SColRef *p = &pWrapper->pTagRef[i];
    TAOS_CHECK_EXIT(tEncodeSColRefWrapperBase(pCoder, p));
  }

_exit:
  return code;
}

static int32_t tEncodeSColRefWrapperTail(SEncoder *pCoder, const SColRefWrapper *pWrapper) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->nCols));
  for (int32_t i = 0; i < pWrapper->nCols; i++) {
    TAOS_CHECK_EXIT(tEncodeSColRefExt(pCoder, &pWrapper->pColRef[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->nTagRefs));
  for (int32_t i = 0; i < pWrapper->nTagRefs; i++) {
    TAOS_CHECK_EXIT(tEncodeSColRefExt(pCoder, &pWrapper->pTagRef[i]));
  }

_exit:
  return code;
}

int32_t tEncodeSColRefWrapper(SEncoder *pCoder, const SColRefWrapper *pWrapper) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSColRefWrapperLegacy(pCoder, pWrapper));
  TAOS_CHECK_EXIT(tEncodeSColRefWrapperTail(pCoder, pWrapper));
  TAOS_CHECK_EXIT(tEncodeSColRefFilterConds(pCoder, pWrapper->pColRef, pWrapper->nCols));

_exit:
  return code;
}

static int32_t tDecodeSColRefWrapperLegacyEx(SDecoder *pDecoder, SColRefWrapper *pWrapper) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pWrapper->nCols));
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pWrapper->version));

  pWrapper->pColRef = (SColRef *)taosMemoryCalloc(pWrapper->nCols, sizeof(SColRef));
  if (pWrapper->pColRef == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int i = 0; i < pWrapper->nCols; i++) {
    SColRef *p = &pWrapper->pColRef[i];
    TAOS_CHECK_EXIT(tDecodeSColRefWrapperBase(pDecoder, p));
  }

  // Decode tag references (new field, backward compatible - check if data remains)
  pWrapper->nTagRefs = 0;
  pWrapper->pTagRef = NULL;
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pWrapper->nTagRefs));
    if (pWrapper->nTagRefs > 0) {
      pWrapper->pTagRef = (SColRef *)taosMemoryCalloc(pWrapper->nTagRefs, sizeof(SColRef));
      if (pWrapper->pTagRef == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }

      for (int i = 0; i < pWrapper->nTagRefs; i++) {
        SColRef *p = &pWrapper->pTagRef[i];
        TAOS_CHECK_EXIT(tDecodeSColRefWrapperBase(pDecoder, p));
      }
    }
  }

_exit:
  return code;
}

static int32_t tDecodeSColRefWrapperTail(SDecoder *pDecoder, SColRefWrapper *pWrapper) {
  int32_t code = 0;
  int32_t lino;

  if (!tDecodeIsEnd(pDecoder)) {
    int32_t nColExts = 0;
    TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nColExts));
    if (nColExts != pWrapper->nCols) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < nColExts; i++) {
      TAOS_CHECK_EXIT(tDecodeSColRefExt(pDecoder, &pWrapper->pColRef[i]));
    }

    int32_t nTagExts = 0;
    TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nTagExts));
    if (nTagExts != pWrapper->nTagRefs) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < nTagExts; i++) {
      TAOS_CHECK_EXIT(tDecodeSColRefExt(pDecoder, &pWrapper->pTagRef[i]));
    }
  }

_exit:
  return code;
}

int32_t tDecodeSColRefWrapperEx(SDecoder *pDecoder, SColRefWrapper *pWrapper) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSColRefWrapperLegacyEx(pDecoder, pWrapper));
  TAOS_CHECK_EXIT(tDecodeSColRefWrapperTail(pDecoder, pWrapper));
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeSColRefFilterConds(pDecoder, pWrapper->pColRef, pWrapper->nCols));
  }

_exit:
  if (code) {
    tFreeSColRefArray(pWrapper->pColRef, pWrapper->nCols);
    tFreeSColRefArray(pWrapper->pTagRef, pWrapper->nTagRefs);
    taosMemoryFree(pWrapper->pColRef);
    taosMemoryFree(pWrapper->pTagRef);
  }
  return code;
}

int32_t tEncodeSColCmprWrapper(SEncoder *pCoder, const SColCmprWrapper *pWrapper) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->nCols));
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pWrapper->version));
  for (int32_t i = 0; i < pWrapper->nCols; i++) {
    SColCmpr *p = &pWrapper->pColCmpr[i];
    TAOS_CHECK_EXIT(tEncodeI16v(pCoder, p->id));
    TAOS_CHECK_EXIT(tEncodeU32(pCoder, p->alg));
  }

_exit:
  return code;
}

static int32_t tDecodeSColCmprWrapperImpl(SDecoder *pDecoder, SColCmprWrapper *pWrapper, bool decoderMalloc) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pWrapper->nCols));
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pWrapper->version));

  pWrapper->pColCmpr = decoderMalloc ? (SColCmpr *)tDecoderMalloc(pDecoder, (int64_t)pWrapper->nCols * sizeof(SColCmpr))
                                     : (SColCmpr *)taosMemoryCalloc(pWrapper->nCols, sizeof(SColCmpr));
  if (pWrapper->pColCmpr == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < pWrapper->nCols; i++) {
    SColCmpr *p = &pWrapper->pColCmpr[i];
    TAOS_CHECK_EXIT(tDecodeI16v(pDecoder, &p->id));
    TAOS_CHECK_EXIT(tDecodeU32(pDecoder, &p->alg));
  }

_exit:
  if (code && !decoderMalloc) {
    taosMemoryFreeClear(pWrapper->pColCmpr);
  }
  return code;
}

int32_t tDecodeSColCmprWrapperEx(SDecoder *pDecoder, SColCmprWrapper *pWrapper) {
  return tDecodeSColCmprWrapperImpl(pDecoder, pWrapper, true);
}

static int32_t tDecodeSColCmprWrapperAlloc(SDecoder *pDecoder, SColCmprWrapper *pWrapper) {
  return tDecodeSColCmprWrapperImpl(pDecoder, pWrapper, false);
}

static int32_t tEncodeSExtSchema(SEncoder *pCoder, const SExtSchema *pExtSchema) {
  int32_t code = 0, lino;
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pExtSchema->typeMod));

_exit:
  return code;
}

int32_t tDecodeSExtSchema(SDecoder *pCoder, SExtSchema *pExtSchema) {
  int32_t code = 0, lino;
  TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pExtSchema->typeMod));

_exit:
  return code;
}

static int32_t tEncodeSExtSchemas(SEncoder *pCoder, const SExtSchema *pExtSchemas, int32_t nCol) {
  int32_t code = 0, lino;
  for (int32_t i = 0; i < nCol; ++i) {
    TAOS_CHECK_EXIT(tEncodeSExtSchema(pCoder, pExtSchemas + i));
  }

_exit:
  return code;
}

static int32_t tDecodeSExtSchemas(SDecoder *pCoder, SExtSchema **ppExtSchema, int32_t nCol) {
  int32_t code = 0, lino;
  *ppExtSchema = tDecoderMalloc(pCoder, (int64_t)nCol * sizeof(SExtSchema));
  if (!*ppExtSchema) TAOS_CHECK_EXIT(terrno);
  for (int32_t i = 0; i < nCol; ++i) {
    TAOS_CHECK_EXIT(tDecodeSExtSchema(pCoder, (*ppExtSchema) + i));
  }

_exit:
  return code;
}

static int32_t tDecodeSExtSchemasAlloc(SDecoder *pCoder, SExtSchema **ppExtSchema, int32_t nCol) {
  int32_t code = 0, lino;

  *ppExtSchema = (SExtSchema *)taosMemoryCalloc(nCol, sizeof(SExtSchema));
  if (*ppExtSchema == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < nCol; ++i) {
    TAOS_CHECK_EXIT(tDecodeSExtSchema(pCoder, (*ppExtSchema) + i));
  }

_exit:
  if (code) {
    taosMemoryFreeClear(*ppExtSchema);
  }
  return code;
}

int tEncodeSVCreateStbReq(SEncoder *pCoder, const SVCreateStbReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pCoder));

  TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pReq->suid));
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->rollup));
  TAOS_CHECK_EXIT(tEncodeSSchemaWrapper(pCoder, &pReq->schemaRow));
  TAOS_CHECK_EXIT(tEncodeSSchemaWrapper(pCoder, &pReq->schemaTag));
  if (pReq->rollup) {
    TAOS_CHECK_EXIT(tEncodeSRSmaParam(pCoder, &pReq->rsmaParam));
  }

  TAOS_CHECK_EXIT(tEncodeI32(pCoder, pReq->alterOriDataLen));
  if (pReq->alterOriDataLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(pCoder, pReq->alterOriData, pReq->alterOriDataLen));
  }
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->source));

  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->colCmpred));
  TAOS_CHECK_EXIT(tEncodeSColCmprWrapper(pCoder, &pReq->colCmpr));
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pReq->keep));
  if (pReq->pExtSchemas) {
    TAOS_CHECK_EXIT(tEncodeI8(pCoder, 1));
    TAOS_CHECK_EXIT(tEncodeSExtSchemas(pCoder, pReq->pExtSchemas, pReq->schemaRow.nCols));
  } else {
    TAOS_CHECK_EXIT(tEncodeI8(pCoder, 0));
  }
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->virtualStb));
  TAOS_CHECK_EXIT(tEncodeI64v(pCoder, pReq->ownerId));
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->secureDelete));
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->securityLevel));
  // batch-meta-txn: txnId for VNode-side PRE_CREATE marking
  TAOS_CHECK_EXIT(tEncodeU64v(pCoder, pReq->txnId));

  // VST inheritance
  // Guard numParents before indexing the fixed-size parentSuids[]/parentStbFNames[]
  // arrays, so a corrupt in-memory SStbObj is rejected here rather than leaking
  // adjacent memory into the WAL/TMQ byte stream.
  if (pReq->numParents < 0 || pReq->numParents > TSDB_MAX_VST_PARENTS) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
  }
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->numParents));
  for (int32_t i = 0; i < pReq->numParents; ++i) {
    TAOS_CHECK_EXIT(tEncodeI64(pCoder, pReq->parentSuids[i]));
  }
  TAOS_CHECK_EXIT(tEncodeI16(pCoder, pReq->ownColStart));
  TAOS_CHECK_EXIT(tEncodeI16(pCoder, pReq->ownTagStart));
  // parent full names (appended for TMQ meta replay; tDecodeIsEnd-guarded on read)
  for (int32_t i = 0; i < pReq->numParents; ++i) {
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pReq->parentStbFNames[i]));
  }
  if (pReq->preserveTxnAcrossTerms) TAOS_CHECK_EXIT(tEncodeBool(pCoder, pReq->preserveTxnAcrossTerms));

  tEndEncode(pCoder);

_exit:
  return code;
}

int tDecodeSVCreateStbReq(SDecoder *pCoder, SVCreateStbReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pCoder));

  // pReq->name is used as a C string by the apply path (metaCheckCreateSuperTableReq() calls
  // strlen() on it), so the wire payload must carry its NUL terminator; otherwise that walk
  // runs past the end of the RPC buffer (CWE-125). This decoder also serves ALTER STB.
  uint32_t nameLen = 0;
  TAOS_CHECK_EXIT(tDecodeCStrAndLen(pCoder, &pReq->name, &nameLen));
  if (nameLen == 0 || pReq->name[nameLen] != '\0') {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->suid));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->rollup));
  TAOS_CHECK_EXIT(tDecodeSSchemaWrapperEx(pCoder, &pReq->schemaRow));
  TAOS_CHECK_EXIT(tDecodeSSchemaWrapperEx(pCoder, &pReq->schemaTag));
  if (pReq->rollup) {
    TAOS_CHECK_EXIT(tDecodeSRSmaParam(pCoder, &pReq->rsmaParam));
  }

  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pReq->alterOriDataLen));
  if (pReq->alterOriDataLen > 0) {
    TAOS_CHECK_EXIT(tDecodeBinary(pCoder, (uint8_t **)&pReq->alterOriData, NULL));
  }
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->source));

    if (!tDecodeIsEnd(pCoder)) {
      TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->colCmpred));
    }
    if (!tDecodeIsEnd(pCoder)) {
      TAOS_CHECK_EXIT(tDecodeSColCmprWrapperEx(pCoder, &pReq->colCmpr));
    }
    if (!tDecodeIsEnd(pCoder)) {
      TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->keep));
    }
    if (!tDecodeIsEnd(pCoder)) {
      int8_t hasExtSchema = 0;
      TAOS_CHECK_EXIT(tDecodeI8(pCoder, &hasExtSchema));
      if (hasExtSchema) {
        TAOS_CHECK_EXIT(tDecodeSExtSchemas(pCoder, &pReq->pExtSchemas, pReq->schemaRow.nCols));
      }
    }
  }
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->virtualStb));
  }
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI64v(pCoder, &pReq->ownerId));
  }
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->secureDelete));
  } else {
    pReq->secureDelete = 0;
  }
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->securityLevel));
  } else {
    pReq->securityLevel = 0;
  }

  // batch-meta-txn: txnId for VNode-side PRE_CREATE marking
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeU64v(pCoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }

  // VST inheritance
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->numParents));
    // numParents is read from untrusted wire/WAL data; reject anything that would
    // overflow the fixed-size parentSuids[]/parentStbFNames[] arrays.
    if (pReq->numParents < 0 || pReq->numParents > TSDB_MAX_VST_PARENTS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    for (int32_t i = 0; i < pReq->numParents; ++i) {
      TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->parentSuids[i]));
    }
    TAOS_CHECK_EXIT(tDecodeI16(pCoder, &pReq->ownColStart));
    TAOS_CHECK_EXIT(tDecodeI16(pCoder, &pReq->ownTagStart));
    // parent full names: appended later for TMQ meta replay. Older encoders stop
    // after ownTagStart, so guard each read; leave names empty when absent.
    for (int32_t i = 0; i < pReq->numParents; ++i) {
      if (tDecodeIsEnd(pCoder)) break;
      TAOS_CHECK_EXIT(tDecodeCStrToFixed(pCoder, pReq->parentStbFNames[i], sizeof(pReq->parentStbFNames[i])));
    }
  } else {
    pReq->numParents = 0;
  }

  pReq->preserveTxnAcrossTerms = false;
  if (!tDecodeIsEnd(pCoder)) TAOS_CHECK_EXIT(tDecodeBool(pCoder, &pReq->preserveTxnAcrossTerms));

  tEndDecode(pCoder);

_exit:
  return code;
}

int tEncodeSVCreateTbReq(SEncoder *pCoder, const SVCreateTbReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pCoder));

  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pReq->flags));
  TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pReq->uid));
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pReq->btime));
  TAOS_CHECK_EXIT(tEncodeI32(pCoder, pReq->ttl));
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeI32(pCoder, pReq->commentLen));
  if (pReq->commentLen > 0) {
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pReq->comment));
  }

  if (pReq->type == TSDB_CHILD_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pReq->ctb.stbName));
    TAOS_CHECK_EXIT(tEncodeU8(pCoder, pReq->ctb.tagNum));
    TAOS_CHECK_EXIT(tEncodeI64(pCoder, pReq->ctb.suid));
    TAOS_CHECK_EXIT(tEncodeTag(pCoder, (const STag *)pReq->ctb.pTag));
    int32_t len = taosArrayGetSize(pReq->ctb.tagName);
    TAOS_CHECK_EXIT(tEncodeI32(pCoder, len));
    for (int32_t i = 0; i < len; i++) {
      char *name = taosArrayGet(pReq->ctb.tagName, i);
      TAOS_CHECK_EXIT(tEncodeCStr(pCoder, name));
    }
  } else if (pReq->type == TSDB_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    TAOS_CHECK_EXIT(tEncodeSSchemaWrapper(pCoder, &pReq->ntb.schemaRow));
  } else {
    return TSDB_CODE_INVALID_MSG;
  }
  // ENCODESQL

  TAOS_CHECK_EXIT(tEncodeI32(pCoder, pReq->sqlLen));
  if (pReq->sqlLen > 0) {
    TAOS_CHECK_EXIT(tEncodeBinary(pCoder, pReq->sql, pReq->sqlLen));
  }
  // Encode Column Options: encode compress level
  if (pReq->type == TSDB_SUPER_TABLE || pReq->type == TSDB_NORMAL_TABLE) {
    TAOS_CHECK_EXIT(tEncodeSColCmprWrapper(pCoder, &pReq->colCmpr));
  }
  if (pReq->type == TSDB_VIRTUAL_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    TAOS_CHECK_EXIT(tEncodeSColRefWrapperLegacy(pCoder, &pReq->colRef));
  }
  if (pReq->pExtSchemas) {
    TAOS_CHECK_EXIT(tEncodeI8(pCoder, 1));
    TAOS_CHECK_EXIT(tEncodeSExtSchemas(pCoder, pReq->pExtSchemas, pReq->ntb.schemaRow.nCols));
  } else {
    TAOS_CHECK_EXIT(tEncodeI8(pCoder, 0));
  }
  if (pReq->type == TSDB_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    TAOS_CHECK_EXIT(tEncodeI64v(pCoder, pReq->ntb.userId));
  }
  if (pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    for (int i = 0; i < pReq->colRef.nCols; i++) {
      SColRef *p = &pReq->colRef.pColRef[i];
      if (p->hasRef) {
        TAOS_CHECK_EXIT(tEncodeCStr(pCoder, p->colName));
      }
    }
  }
  // batch meta txn ID
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pReq->txnId));
  // batch meta txn status (for snapshot replication)
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->txnStatus));
  if (pReq->type == TSDB_VIRTUAL_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    TAOS_CHECK_EXIT(tEncodeSSeriesWrapper(pCoder, &pReq->series));
    TAOS_CHECK_EXIT(tEncodeSColRefWrapperTail(pCoder, &pReq->colRef));
  }
  // vchild own (extension) columns/tags declared at create time (tail-encoded; old decoders
  // stop at tDecodeIsEnd and simply ignore this section)
  if (pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pReq->nOwnColDefs));
    for (int32_t i = 0; i < pReq->nOwnColDefs; i++) {
      TAOS_CHECK_EXIT(tEncodeSSchema(pCoder, &pReq->pOwnColDefs[i].schema));
      TAOS_CHECK_EXIT(tEncodeSColRef(pCoder, &pReq->pOwnColDefs[i].ref));
      TAOS_CHECK_EXIT(tEncodeSColRefExt(pCoder, &pReq->pOwnColDefs[i].ref));
    }
    TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pReq->nOwnTagDefs));
    for (int32_t i = 0; i < pReq->nOwnTagDefs; i++) {
      SVChildOwnTagDef *pDef = &pReq->pOwnTagDefs[i];
      TAOS_CHECK_EXIT(tEncodeSSchema(pCoder, &pDef->schema));
      TAOS_CHECK_EXIT(tEncodeSColRef(pCoder, &pDef->ref));
      TAOS_CHECK_EXIT(tEncodeSColRefExt(pCoder, &pDef->ref));
      TAOS_CHECK_EXIT(tEncodeI8(pCoder, pDef->hasValue));
      if (pDef->hasValue) {
        TAOS_CHECK_EXIT(tEncodeI8(pCoder, pDef->valType));
        TAOS_CHECK_EXIT(tEncodeI64(pCoder, pDef->valI64));
        if (IS_VAR_DATA_TYPE(pDef->valType)) {
          TAOS_CHECK_EXIT(tEncodeBinary(pCoder, pDef->pVal, pDef->valLen));
        }
      }
    }
    // Own-column typeMod sub-section, appended at the end of the vchild own section. Emitted only
    // when at least one own column carries COL_HAS_TYPE_MOD (decimal). Old decoders stop earlier
    // (tDecodeIsEnd); the decoder below reads it only when present.
    bool hasOwnColTypeMod = false;
    for (int32_t i = 0; i < pReq->nOwnColDefs; i++) {
      if (pReq->pOwnColDefs[i].schema.flags & COL_HAS_TYPE_MOD) {
        hasOwnColTypeMod = true;
        break;
      }
    }
    if (hasOwnColTypeMod) {
      for (int32_t i = 0; i < pReq->nOwnColDefs; i++) {
        TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pReq->pOwnColDefs[i].typeMod));
      }
    }
  }
  // owned tag schema/values: trailing field so old peers can still decode the prefix (they stop at
  // tDecodeIsEnd before this point); ntb.schemaTag.nCols==0 for tag-less tables (encoded as an
  // empty wrapper, matching the decode side).
  if (pReq->type == TSDB_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    TAOS_CHECK_EXIT(tEncodeSSchemaWrapper(pCoder, &pReq->ntb.schemaTag));
    if (pReq->ntb.schemaTag.nCols > 0) {
      TAOS_CHECK_EXIT(tEncodeTag(pCoder, (const STag *)pReq->ntb.pTags));
    }
  }
  if (pReq->type == TSDB_VIRTUAL_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    TAOS_CHECK_EXIT(tEncodeSColRefFilterConds(pCoder, pReq->colRef.pColRef, pReq->colRef.nCols));
  }
  if (pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    for (int32_t i = 0; i < pReq->nOwnColDefs; ++i) {
      TAOS_CHECK_EXIT(tEncodeSColRefFilterConds(pCoder, &pReq->pOwnColDefs[i].ref, 1));
    }
  }

  if (hasColRef(pReq->type)) {
    TAOS_CHECK_EXIT(tEncodeVtableReferenceExt(pCoder, &pReq->referenceExt));
  }
  // RECORD_RECV_TIME, appended last for compatibility (normal table only)
  if (pReq->type == TSDB_NORMAL_TABLE) {
    TAOS_CHECK_EXIT(tEncodeI8(pCoder, pReq->recordRecvTime));
  }
  tEndEncode(pCoder);
_exit:
  return code;
}

int tDecodeSVCreateTbReq(SDecoder *pCoder, SVCreateTbReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  memset(&pReq->referenceExt, 0, sizeof(pReq->referenceExt));
  TAOS_CHECK_EXIT(tStartDecode(pCoder));

  TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pReq->flags));
  // pReq->name is used as a C string by the apply path (metaCheckCreateChildTableReq() calls
  // strlen() on it), so the wire payload must carry its NUL terminator; otherwise that walk
  // runs past the end of the exact-size heap copy (CWE-125).
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pCoder, (void **)&pReq->name, NULL));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->uid));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->btime));
  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pReq->ttl));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->type));
  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pReq->commentLen));
  if (pReq->commentLen > 0) {
    pReq->comment = taosMemoryMalloc(pReq->commentLen + 1);
    if (pReq->comment == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeCStrToN(pCoder, pReq->comment, pReq->commentLen + 1));
    // metaCreateNormalTable() copies comment/commentLen into SMetaEntry as-is, and the apply path
    // persists it with tEncodeCStr() (strlen), which walks past the exact-size heap allocation when
    // the payload has no terminator (CWE-125). Require the '\0' to live inside the allocation.
    if (memchr(pReq->comment, '\0', (size_t)pReq->commentLen + 1) == NULL) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }

  if (pReq->type == TSDB_CHILD_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    // ctb.stbName is read with strlen() by metaCheckCreateChildTableReq(), so it needs the
    // same terminator guarantee as pReq->name above.
    TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pCoder, (void **)&pReq->ctb.stbName, NULL));
    TAOS_CHECK_EXIT(tDecodeU8(pCoder, &pReq->ctb.tagNum));
    TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->ctb.suid));
    uint32_t tagLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinaryAlloc32(pCoder, (void **)&pReq->ctb.pTag, &tagLen));
    TAOS_CHECK_EXIT(tTagValidate(pReq->ctb.pTag, tagLen));
    int32_t len = 0;
    TAOS_CHECK_EXIT(tDecodeI32(pCoder, &len));
    pReq->ctb.tagName = taosArrayInit(len, TSDB_COL_NAME_LEN);
    if (pReq->ctb.tagName == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < len; i++) {
      char     name[TSDB_COL_NAME_LEN] = {0};
      char    *tmp = NULL;
      uint32_t tmpLen = 0;
      TAOS_CHECK_EXIT(tDecodeBinary(pCoder, (uint8_t **)&tmp, &tmpLen));
      // tstrncpy() below reads up to TSDB_COL_NAME_LEN bytes from tmp; without the payload's
      // own '\0' (or with no payload at all) it would read past the message buffer.
      if (tmpLen == 0 || tmp[tmpLen - 1] != '\0') {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      tstrncpy(name, tmp, TSDB_COL_NAME_LEN);
      if (taosArrayPush(pReq->ctb.tagName, name) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  } else if (pReq->type == TSDB_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    TAOS_CHECK_EXIT(tDecodeSSchemaWrapper(pCoder, &pReq->ntb.schemaRow));
    // NOTE: owned-tag schema (ntb.schemaTag) is NOT read here. On the encode side the ntb branch
    // only writes schemaRow; schemaTag is written as a trailing field near tEndEncode (gated by
    // tDecodeIsEnd on decode). Reading schemaTag at this position consumed sqlLen's bytes, advanced
    // pos by 2, and misaligned every subsequent field -> TSDB_CODE_OUT_OF_RANGE (0x80000112).
  } else {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  // DECODESQL
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pReq->sqlLen));
    if (pReq->sqlLen > 0) {
      TAOS_CHECK_EXIT(tDecodeBinaryAlloc(pCoder, (void **)&pReq->sql, NULL));
    }
    if (pReq->type == TSDB_NORMAL_TABLE || pReq->type == TSDB_SUPER_TABLE) {
      if (!tDecodeIsEnd(pCoder)) {
        TAOS_CHECK_EXIT(tDecodeSColCmprWrapperAlloc(pCoder, &pReq->colCmpr));
      }
    } else if (pReq->type == TSDB_VIRTUAL_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
      if (!tDecodeIsEnd(pCoder)) {
        TAOS_CHECK_EXIT(tDecodeSColRefWrapperLegacyEx(pCoder, &pReq->colRef));
      }
    }

    if (!tDecodeIsEnd(pCoder)) {
      int8_t hasExtSchema = 0;
      TAOS_CHECK_EXIT(tDecodeI8(pCoder, &hasExtSchema));
      if (hasExtSchema) {
        TAOS_CHECK_EXIT(tDecodeSExtSchemasAlloc(pCoder, &pReq->pExtSchemas, pReq->ntb.schemaRow.nCols));
      }
    }

    if (!tDecodeIsEnd(pCoder)) {
      if (pReq->type == TSDB_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_NORMAL_TABLE) {
        TAOS_CHECK_EXIT(tDecodeI64v(pCoder, &pReq->ntb.userId));
      }
    }

    if (pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
      if (!tDecodeIsEnd(pCoder)) {
        for (int i = 0; i < pReq->colRef.nCols; i++) {
          SColRef *p = &pReq->colRef.pColRef[i];
          if (p->hasRef) {
            TAOS_CHECK_EXIT(tDecodeCStrTo(pCoder, p->colName));
          }
        }
      }
    }
  }

  if (!tDecodeIsEnd(pCoder)) {
    // batch meta txn ID
    TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->txnId));
    // batch meta txn status (for snapshot replication)
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->txnStatus));
  }
  if (pReq->type == TSDB_VIRTUAL_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) {
    if (!tDecodeIsEnd(pCoder)) {
      TAOS_CHECK_EXIT(tDecodeSSeriesWrapper(pCoder, &pReq->series));
    }
    if (!tDecodeIsEnd(pCoder)) {
      TAOS_CHECK_EXIT(tDecodeSColRefWrapperTail(pCoder, &pReq->colRef));
    }
  }
  // vchild own (extension) columns/tags declared at create time
  if (pReq->type == TSDB_VIRTUAL_CHILD_TABLE && !tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pReq->nOwnColDefs));
    if (pReq->nOwnColDefs < 0 || pReq->nOwnColDefs > TSDB_MAX_COLUMNS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (pReq->nOwnColDefs > 0) {
      pReq->pOwnColDefs = taosMemoryCalloc(pReq->nOwnColDefs, sizeof(SVChildOwnColDef));
      if (pReq->pOwnColDefs == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < pReq->nOwnColDefs; i++) {
        TAOS_CHECK_EXIT(tDecodeSSchema(pCoder, &pReq->pOwnColDefs[i].schema));
        TAOS_CHECK_EXIT(tDecodeSColRef(pCoder, &pReq->pOwnColDefs[i].ref));
        TAOS_CHECK_EXIT(tDecodeSColRefExt(pCoder, &pReq->pOwnColDefs[i].ref));
      }
    }
    TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pReq->nOwnTagDefs));
    if (pReq->nOwnTagDefs < 0 || pReq->nOwnTagDefs > TSDB_MAX_TAGS) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    if (pReq->nOwnTagDefs > 0) {
      pReq->pOwnTagDefs = taosMemoryCalloc(pReq->nOwnTagDefs, sizeof(SVChildOwnTagDef));
      if (pReq->pOwnTagDefs == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < pReq->nOwnTagDefs; i++) {
        SVChildOwnTagDef *pDef = &pReq->pOwnTagDefs[i];
        TAOS_CHECK_EXIT(tDecodeSSchema(pCoder, &pDef->schema));
        TAOS_CHECK_EXIT(tDecodeSColRef(pCoder, &pDef->ref));
        TAOS_CHECK_EXIT(tDecodeSColRefExt(pCoder, &pDef->ref));
        TAOS_CHECK_EXIT(tDecodeI8(pCoder, (int8_t *)&pDef->hasValue));
        if (pDef->hasValue) {
          TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pDef->valType));
          TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pDef->valI64));
          if (IS_VAR_DATA_TYPE(pDef->valType)) {
            uint64_t tmpLen = 0;
            TAOS_CHECK_EXIT(tDecodeBinaryAlloc(pCoder, (void **)&pDef->pVal, &tmpLen));
            if (tmpLen > INT32_MAX) {
              // the length is bounded by the decode buffer, but a malformed message could
              // still carry a huge value; fail instead of silently wrapping in the cast below
              TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
            }
            pDef->valLen = (int32_t)tmpLen;
          }
        }
      }
    }
    // Own-column typeMod sub-section (see encoder). Read only when present: tDecodeIsEnd handles
    // older payloads without it; the COL_HAS_TYPE_MOD check handles newer payloads whose own
    // columns carry no typeMod (writer omits the sub-section).
    if (pReq->nOwnColDefs > 0 && !tDecodeIsEnd(pCoder)) {
      bool hasOwnColTypeMod = false;
      for (int32_t i = 0; i < pReq->nOwnColDefs; i++) {
        if (pReq->pOwnColDefs[i].schema.flags & COL_HAS_TYPE_MOD) {
          hasOwnColTypeMod = true;
          break;
        }
      }
      if (hasOwnColTypeMod) {
        for (int32_t i = 0; i < pReq->nOwnColDefs; i++) {
          TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pReq->pOwnColDefs[i].typeMod));
        }
      }
    }
  }
  // owned tag schema/values: trailing field gated by tDecodeIsEnd, so messages from peers built
  // before this field existed still decode (ntb.schemaTag stays zeroed -> tag-less).
  // NOTE: use the non-Ex tDecodeSSchemaWrapper (taosMemoryCalloc) here, NOT the Ex variant
  // (tDecoderMalloc). The Ex pointer is owned by the decode buffer and must not be freed, but
  // tdDestroySVCreateTbReq() unconditionally calls taosMemoryFreeClear(ntb.schemaTag.pSchema) on
  // every path that owns the SVCreateTbReq (e.g. the auto-create pCreateTbReq carried in submit).
  // Using calloc keeps pSchema free-able and avoids free()-of-buffer-pointer crashes.
  if (pReq->type == TSDB_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    if (!tDecodeIsEnd(pCoder)) {
      TAOS_CHECK_EXIT(tDecodeSSchemaWrapper(pCoder, &pReq->ntb.schemaTag));
      if (pReq->ntb.schemaTag.nCols > 0) {
        // use the Alloc variant (taosMemoryMalloc) like ctb.pTag does, so tdDestroySVCreateTbReq's
        // taosMemoryFreeClear(ntb.pTags) is valid. tDecodeTag/tDecodeBinary returns a pointer into
        // the decode buffer (tDecoderMalloc) which must NOT be freed.
        uint32_t tagLen = 0;
        TAOS_CHECK_EXIT(tDecodeBinaryAlloc32(pCoder, (void **)&pReq->ntb.pTags, &tagLen));
        TAOS_CHECK_EXIT(tTagValidate(pReq->ntb.pTags, tagLen));
      }
    }
  }
  if ((pReq->type == TSDB_VIRTUAL_NORMAL_TABLE || pReq->type == TSDB_VIRTUAL_CHILD_TABLE) &&
      !tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeSColRefFilterConds(pCoder, pReq->colRef.pColRef, pReq->colRef.nCols));
  }
  if (pReq->type == TSDB_VIRTUAL_CHILD_TABLE && !tDecodeIsEnd(pCoder)) {
    for (int32_t i = 0; i < pReq->nOwnColDefs; ++i) {
      TAOS_CHECK_EXIT(tDecodeSColRefFilterConds(pCoder, &pReq->pOwnColDefs[i].ref, 1));
    }
  }

  if (hasColRef(pReq->type) && !tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeVtableReferenceExt(pCoder, &pReq->referenceExt));
  }
  // RECORD_RECV_TIME: appended last, absent from older messages means not set
  if (pReq->type == TSDB_NORMAL_TABLE && !tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->recordRecvTime));
  } else {
    pReq->recordRecvTime = RECV_TIME_OFF;
  }
  tEndDecode(pCoder);
_exit:
  if (code) {
    tdDestroySVCreateTbReq(pReq);
  }
  return code;
}

void tdDestroySVCreateTbReq(SVCreateTbReq* req) {
  if (NULL == req) {
    return;
  }

  taosMemoryFreeClear(req->sql);
  taosMemoryFreeClear(req->name);
  taosMemoryFreeClear(req->comment);
  if (req->type == TSDB_CHILD_TABLE || req->type == TSDB_VIRTUAL_CHILD_TABLE) {
    taosMemoryFreeClear(req->ctb.pTag);
    taosMemoryFreeClear(req->ctb.stbName);
    taosArrayDestroy(req->ctb.tagName);
    req->ctb.tagName = NULL;
  } else if (req->type == TSDB_NORMAL_TABLE || req->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    taosMemoryFreeClear(req->ntb.schemaRow.pSchema);
    taosMemoryFreeClear(req->ntb.schemaTag.pSchema);
    taosMemoryFreeClear(req->ntb.pTags);
  }
  taosMemoryFreeClear(req->colCmpr.pColCmpr);
  taosMemoryFreeClear(req->pExtSchemas);
  tFreeSColRefArray(req->colRef.pColRef, req->colRef.nCols);
  tFreeSColRefArray(req->colRef.pTagRef, req->colRef.nTagRefs);
  taosMemoryFreeClear(req->colRef.pColRef);
  taosMemoryFreeClear(req->colRef.pTagRef);
  tFreeVtableReferenceExt(&req->referenceExt);
  tFreeSSeriesWrapper(&req->series);
  if (req->pOwnColDefs) {
    for (int32_t i = 0; i < req->nOwnColDefs; i++) {
      tFreeSColRefArray(&req->pOwnColDefs[i].ref, 1);
    }
    taosMemoryFreeClear(req->pOwnColDefs);
  }
  if (req->pOwnTagDefs) {
    for (int32_t i = 0; i < req->nOwnTagDefs; i++) {
      taosMemoryFreeClear(req->pOwnTagDefs[i].ref.tagCondJson);
      taosMemoryFreeClear(req->pOwnTagDefs[i].pVal);
    }
    taosMemoryFreeClear(req->pOwnTagDefs);
  }
}

int tEncodeSVCreateTbBatchReq(SEncoder *pCoder, const SVCreateTbBatchReq *pReq) {
  int32_t nReq = taosArrayGetSize(pReq->pArray);

  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI32v(pCoder, nReq));
  for (int iReq = 0; iReq < nReq; iReq++) {
    TAOS_CHECK_RETURN(tEncodeSVCreateTbReq(pCoder, (SVCreateTbReq *)taosArrayGet(pReq->pArray, iReq)));
  }

  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->source));

  tEndEncode(pCoder);
  return 0;
}

int tDecodeSVCreateTbBatchReq(SDecoder *pCoder, SVCreateTbBatchReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pCoder));

  TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pReq->nReqs));
  pReq->pReqs = (SVCreateTbReq *)tDecoderMalloc(pCoder, (int64_t)pReq->nReqs * sizeof(SVCreateTbReq));
  if (pReq->pReqs == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int iReq = 0; iReq < pReq->nReqs; iReq++) {
    TAOS_CHECK_EXIT(tDecodeSVCreateTbReq(pCoder, pReq->pReqs + iReq));
  }

  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->source));
  }

  tEndDecode(pCoder);
_exit:
  if (code && pReq->pReqs != NULL) {
    tDeleteSVCreateTbBatchReq(pReq);
  }
  return code;
}

void tDeleteSVCreateTbBatchReq(SVCreateTbBatchReq *pReq) {
  for (int32_t iReq = 0; iReq < pReq->nReqs; iReq++) {
    tdDestroySVCreateTbReq(pReq->pReqs + iReq);
  }
}

int tEncodeSVCreateTbRsp(SEncoder *pCoder, const SVCreateTbRsp *pRsp) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));

  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pRsp->code));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pRsp->pMeta ? 1 : 0));
  if (pRsp->pMeta) {
    TAOS_CHECK_RETURN(tEncodeSTableMetaRsp(pCoder, pRsp->pMeta));
  }
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pRsp->index));

  tEndEncode(pCoder);
  return 0;
}

int tDecodeSVCreateTbRsp(SDecoder *pCoder, SVCreateTbRsp *pRsp) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));

  TAOS_CHECK_RETURN(tDecodeI32(pCoder, &pRsp->code));

  int32_t meta = 0;
  TAOS_CHECK_RETURN(tDecodeI32(pCoder, &meta));
  if (meta) {
    pRsp->pMeta = taosMemoryCalloc(1, sizeof(STableMetaRsp));
    if (NULL == pRsp->pMeta) {
      TAOS_CHECK_RETURN(terrno);
    }
    TAOS_CHECK_RETURN(tDecodeSTableMetaRsp(pCoder, pRsp->pMeta));
  } else {
    pRsp->pMeta = NULL;
  }
  TAOS_CHECK_RETURN(tDecodeI32(pCoder, &pRsp->index));

  tEndDecode(pCoder);
  return 0;
}

void tFreeSVCreateTbRsp(void *param) {
  if (NULL == param) {
    return;
  }

  SVCreateTbRsp *pRsp = (SVCreateTbRsp *)param;
  if (pRsp->pMeta) {
    tFreeSTableMetaRsp(pRsp->pMeta);
    taosMemoryFree(pRsp->pMeta);
  }
}

// TDMT_VND_DROP_TABLE =================
static int32_t tEncodeSVDropTbReq(SEncoder *pCoder, const SVDropTbReq *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->name));
  TAOS_CHECK_RETURN(tEncodeU64(pCoder, pReq->suid));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->uid));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->igNotExists));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->isVirtual));
  // batch meta txn ID
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->txnId));
  if (pReq->requireUidMatch) {
    TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->requireUidMatch));
  }

  tEndEncode(pCoder);
  return 0;
}

static int32_t tDecodeSVDropTbReq(SDecoder *pCoder, SVDropTbReq *pReq) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  // pReq->name is used as a C string by the caller (metaGetTableEntryUidByName() -> strlen,
  // %s logging), so the wire payload must carry its NUL terminator: a length-prefixed
  // payload without '\0' would make those walk past the end of the RPC buffer (CWE-125).
  uint32_t nameLen = 0;
  TAOS_CHECK_RETURN(tDecodeCStrAndLen(pCoder, &pReq->name, &nameLen));
  if (nameLen == 0 || pReq->name[nameLen] != '\0') {
    TAOS_CHECK_RETURN(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_RETURN(tDecodeU64(pCoder, &pReq->suid));
  TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->uid));
  TAOS_CHECK_RETURN(tDecodeI8(pCoder, &pReq->igNotExists));
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pCoder, &pReq->isVirtual));
  }
  // batch meta txn ID
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->txnId));
  }
  pReq->requireUidMatch = 0;
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pCoder, &pReq->requireUidMatch));
  }

  tEndDecode(pCoder);
  return 0;
}

static int32_t tEncodeSVDropTbRsp(SEncoder *pCoder, const SVDropTbRsp *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pReq->code));
  tEndEncode(pCoder);
  return 0;
}

static int32_t tDecodeSVDropTbRsp(SDecoder *pCoder, SVDropTbRsp *pReq) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeI32(pCoder, &pReq->code));
  tEndDecode(pCoder);
  return 0;
}

int32_t tEncodeSVDropTbBatchReq(SEncoder *pCoder, const SVDropTbBatchReq *pReq) {
  int32_t      nReqs = taosArrayGetSize(pReq->pArray);
  SVDropTbReq *pDropTbReq;

  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI32v(pCoder, nReqs));
  for (int iReq = 0; iReq < nReqs; iReq++) {
    pDropTbReq = (SVDropTbReq *)taosArrayGet(pReq->pArray, iReq);
    TAOS_CHECK_RETURN(tEncodeSVDropTbReq(pCoder, pDropTbReq));
  }

  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSVDropTbBatchReq(SDecoder *pCoder, SVDropTbBatchReq *pReq) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeI32v(pCoder, &pReq->nReqs));
  pReq->pReqs = (SVDropTbReq *)tDecoderMalloc(pCoder, (int64_t)pReq->nReqs * sizeof(SVDropTbReq));
  if (pReq->pReqs == NULL) {
    TAOS_CHECK_RETURN(terrno);
  }
  for (int iReq = 0; iReq < pReq->nReqs; iReq++) {
    TAOS_CHECK_RETURN(tDecodeSVDropTbReq(pCoder, pReq->pReqs + iReq));
  }

  tEndDecode(pCoder);
  return 0;
}

int32_t tEncodeSVDropTbBatchRsp(SEncoder *pCoder, const SVDropTbBatchRsp *pRsp) {
  int32_t nRsps = taosArrayGetSize(pRsp->pArray);
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI32v(pCoder, nRsps));
  for (int iRsp = 0; iRsp < nRsps; iRsp++) {
    TAOS_CHECK_RETURN(tEncodeSVDropTbRsp(pCoder, (SVDropTbRsp *)taosArrayGet(pRsp->pArray, iRsp)));
  }

  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSVDropTbBatchRsp(SDecoder *pCoder, SVDropTbBatchRsp *pRsp) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeI32v(pCoder, &pRsp->nRsps));
  pRsp->pRsps = (SVDropTbRsp *)tDecoderMalloc(pCoder, (int64_t)pRsp->nRsps * sizeof(SVDropTbRsp));
  if (pRsp->pRsps == NULL) {
    TAOS_CHECK_RETURN(terrno);
  }
  for (int iRsp = 0; iRsp < pRsp->nRsps; iRsp++) {
    TAOS_CHECK_RETURN(tDecodeSVDropTbRsp(pCoder, pRsp->pRsps + iRsp));
  }

  tEndDecode(pCoder);
  return 0;
}

int32_t tEncodeSVDropStbReq(SEncoder *pCoder, const SVDropStbReq *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->name));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->suid));
  // batch-meta-txn: txnId for transactional DROP STB
  TAOS_CHECK_RETURN(tEncodeU64(pCoder, pReq->txnId));
  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSVDropStbReq(SDecoder *pCoder, SVDropStbReq *pReq) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  // pReq->name is used as a C string by the apply path (metaCheckDropSuperTableReq() calls
  // strlen() on it), so the wire payload must carry its NUL terminator; otherwise that walk
  // runs past the end of the RPC buffer (CWE-125).
  uint32_t nameLen = 0;
  TAOS_CHECK_RETURN(tDecodeCStrAndLen(pCoder, &pReq->name, &nameLen));
  if (nameLen == 0 || pReq->name[nameLen] != '\0') {
    TAOS_CHECK_RETURN(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->suid));
  // batch-meta-txn: txnId (backward compatible)
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_RETURN(tDecodeU64(pCoder, &pReq->txnId));
  } else {
    pReq->txnId = 0;
  }
  tEndDecode(pCoder);
  return 0;
}

// TDMT_VND_STREAM_NOTIFY_OBJECT ==============
// Strict stream-notification object persistence protocol (DS 6.4). Strings and
// the tag blob are heap-allocated on decode so tdDestroySStreamNotifyObjectReq
// can own them; this mirrors the SVCreateTbReq codec contract.
int32_t tEncodeSStreamNotifyObjectReq(SEncoder *pCoder, const SStreamNotifyObjectReq *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->op));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->txnId));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->dbUid));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->type));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->ctbUid));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->stbUid));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pReq->schemaVer));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->stbName));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->ctbName));
  TAOS_CHECK_RETURN(tEncodeU8(pCoder, pReq->tagNum));
  TAOS_CHECK_RETURN(tEncodeBinary(pCoder, (const uint8_t *)pReq->pTag, (uint32_t)pReq->tagLen));
  if (pReq->implicitTxn || pReq->btime != 0) TAOS_CHECK_RETURN(tEncodeBool(pCoder, pReq->implicitTxn));
  if (pReq->btime != 0) TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->btime));
  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSStreamNotifyObjectReq(SDecoder *pCoder, SStreamNotifyObjectReq *pReq) {
  uint32_t tagLen = 0;
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeI8(pCoder, &pReq->op));
  TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->txnId));
  TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->dbUid));
  TAOS_CHECK_RETURN(tDecodeI8(pCoder, &pReq->type));
  TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->ctbUid));
  TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->stbUid));
  TAOS_CHECK_RETURN(tDecodeI32(pCoder, &pReq->schemaVer));
  TAOS_CHECK_RETURN(tDecodeCStrAllocChecked(pCoder, (void **)&pReq->stbName, NULL));
  TAOS_CHECK_RETURN(tDecodeCStrAllocChecked(pCoder, (void **)&pReq->ctbName, NULL));
  TAOS_CHECK_RETURN(tDecodeU8(pCoder, &pReq->tagNum));
  TAOS_CHECK_RETURN(tDecodeBinaryAlloc32(pCoder, (void **)&pReq->pTag, &tagLen));
  pReq->tagLen = (int32_t)tagLen;
  pReq->implicitTxn = false;
  if (!tDecodeIsEnd(pCoder)) TAOS_CHECK_RETURN(tDecodeBool(pCoder, &pReq->implicitTxn));
  pReq->btime = 0;
  if (!tDecodeIsEnd(pCoder)) TAOS_CHECK_RETURN(tDecodeI64(pCoder, &pReq->btime));
  tEndDecode(pCoder);
  return 0;
}

void tdDestroySStreamNotifyObjectReq(SStreamNotifyObjectReq *pReq) {
  if (pReq == NULL) {
    return;
  }
  taosMemoryFreeClear(pReq->stbName);
  taosMemoryFreeClear(pReq->ctbName);
  taosMemoryFreeClear(pReq->pTag);
}

int32_t tEncodeSStreamNotifyObjectRsp(SEncoder *pCoder, const SStreamNotifyObjectRsp *pRsp) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pRsp->action));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pRsp->code));
  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSStreamNotifyObjectRsp(SDecoder *pCoder, SStreamNotifyObjectRsp *pRsp) {
  TAOS_CHECK_RETURN(tStartDecode(pCoder));
  TAOS_CHECK_RETURN(tDecodeI8(pCoder, &pRsp->action));
  TAOS_CHECK_RETURN(tDecodeI32(pCoder, &pRsp->code));
  tEndDecode(pCoder);
  return 0;
}

int32_t tSerializeSVCheckHasCtbReq(void *buf, int32_t bufLen, const SVCheckHasCtbReq *pReq) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_RETURN(tStartEncode(&encoder));
  TAOS_CHECK_RETURN(tEncodeI64(&encoder, pReq->suid));
  tEndEncode(&encoder);
  int32_t tlen = encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVCheckHasCtbReq(const void *buf, int32_t bufLen, SVCheckHasCtbReq *pReq) {
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_RETURN(tStartDecode(&decoder));
  TAOS_CHECK_RETURN(tDecodeI64(&decoder, &pReq->suid));
  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  return 0;
}

int32_t tSerializeSVCheckStbAlterNameReq(void *buf, int32_t bufLen, const SVCheckStbAlterNameReq *pReq) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_RETURN(tStartEncode(&encoder));
  TAOS_CHECK_RETURN(tEncodeI64(&encoder, pReq->suid));
  int32_t numOfNames = (pReq->pNames != NULL) ? (int32_t)taosArrayGetSize(pReq->pNames) : 0;
  TAOS_CHECK_RETURN(tEncodeI32(&encoder, numOfNames));
  for (int32_t i = 0; i < numOfNames; ++i) {
    TAOS_CHECK_RETURN(tEncodeBinary(&encoder, taosArrayGet(pReq->pNames, i), TSDB_COL_NAME_LEN));
  }
  tEndEncode(&encoder);
  int32_t tlen = encoder.pos;
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVCheckStbAlterNameReq(const void *buf, int32_t bufLen, SVCheckStbAlterNameReq *pReq) {
  int32_t  code = 0;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_RETURN(tStartDecode(&decoder));
  TAOS_CHECK_RETURN(tDecodeI64(&decoder, &pReq->suid));
  int32_t numOfNames = 0;
  TAOS_CHECK_RETURN(tDecodeI32(&decoder, &numOfNames));
  // numOfNames comes from an untrusted peer message; bound it to TSDB_MAX_COLUMNS (the real
  // maximum column/tag count) and reject negatives so a rogue value cannot drive a huge
  // upfront allocation or a long decode loop.
  if (numOfNames < 0 || numOfNames > TSDB_MAX_COLUMNS) {
    tDecoderClear(&decoder);
    TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  }
  if (numOfNames > 0) {
    pReq->pNames = taosArrayInit(numOfNames, TSDB_COL_NAME_LEN);
    if (pReq->pNames == NULL) {
      tDecoderClear(&decoder);
      TAOS_RETURN(terrno);
    }
    for (int32_t i = 0; i < numOfNames; ++i) {
      uint32_t len = 0;
      uint8_t *pData = NULL;
      code = tDecodeBinary(&decoder, &pData, &len);
      if (code != 0 || len != TSDB_COL_NAME_LEN || taosArrayPush(pReq->pNames, pData) == NULL) {
        tDecoderClear(&decoder);
        taosArrayDestroy(pReq->pNames);
        pReq->pNames = NULL;
        TAOS_RETURN(code != 0 ? code : TSDB_CODE_INVALID_MSG);
      }
    }
  }
  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  return 0;
}

void tFreeSVCheckStbAlterNameReq(SVCheckStbAlterNameReq *pReq) {
  if (pReq == NULL) return;
  taosArrayDestroy(pReq->pNames);
  pReq->pNames = NULL;
}

static int32_t tEncodeSSubmitBlkRsp(SEncoder *pEncoder, const SSubmitBlkRsp *pBlock) {
  int32_t code = 0;
  int32_t lino;
  TAOS_CHECK_EXIT(tStartEncode(pEncoder));

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pBlock->code));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pBlock->uid));
  if (pBlock->tblFName) {
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pBlock->tblFName));
  } else {
    TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, ""));
  }
  TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pBlock->numOfRows));
  TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pBlock->affectedRows));
  TAOS_CHECK_EXIT(tEncodeI64v(pEncoder, pBlock->sver));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pBlock->pMeta ? 1 : 0));
  if (pBlock->pMeta) {
    TAOS_CHECK_EXIT(tEncodeSTableMetaRsp(pEncoder, pBlock->pMeta));
  }

  tEndEncode(pEncoder);
_exit:
  return code;
}

void tFreeSSubmitRsp(SSubmitRsp *pRsp) {
  if (NULL == pRsp) return;

  if (pRsp->pBlocks) {
    for (int32_t i = 0; i < pRsp->nBlocks; ++i) {
      SSubmitBlkRsp *sRsp = pRsp->pBlocks + i;
      taosMemoryFree(sRsp->tblFName);
      tFreeSTableMetaRsp(sRsp->pMeta);
      taosMemoryFree(sRsp->pMeta);
    }

    taosMemoryFree(pRsp->pBlocks);
  }

  taosMemoryFree(pRsp);
}

static bool alterTableActionHasFilterCond(int8_t action) {
  return action == TSDB_ALTER_TABLE_ALTER_COLUMN_REF || action == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF;
}

static int32_t tEncodeSVAlterTbReqFilterCond(SEncoder *pEncoder, const SVAlterTbReq *pReq) {
  if (!alterTableActionHasFilterCond(pReq->action)) {
    return TSDB_CODE_SUCCESS;
  }
  if (pReq->filterCondLen < 0 || (pReq->filterCondLen > 0 && NULL == pReq->filterCondJson)) {
    return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(tEncodeI32(pEncoder, pReq->filterCondLen));
  if (pReq->filterCondLen > 0) {
    TAOS_CHECK_RETURN(
        tEncodeBinary(pEncoder, (const uint8_t *)pReq->filterCondJson, pReq->filterCondLen));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tDecodeSVAlterTbReqFilterCond(SDecoder *pDecoder, SVAlterTbReq *pReq) {
  if (!alterTableActionHasFilterCond(pReq->action) || tDecodeIsEnd(pDecoder)) {
    return TSDB_CODE_SUCCESS;
  }
  TAOS_CHECK_RETURN(tDecodeI32(pDecoder, &pReq->filterCondLen));
  if (pReq->filterCondLen < 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (pReq->filterCondLen > 0) {
    uint8_t *pBuf = NULL;
    uint32_t len = 0;
    TAOS_CHECK_RETURN(tDecodeBinary(pDecoder, &pBuf, &len));
    if (len != (uint32_t)pReq->filterCondLen) {
      return TSDB_CODE_INVALID_MSG;
    }
    pReq->filterCondJson = taosMemoryMalloc((size_t)pReq->filterCondLen + 1);
    if (NULL == pReq->filterCondJson) {
      return terrno;
    }
    TAOS_MEMCPY(pReq->filterCondJson, pBuf, pReq->filterCondLen);
    pReq->filterCondJson[pReq->filterCondLen] = '\0';
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tEncodeSVAlterTbReq(SEncoder *pEncoder, const SVAlterTbReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));

  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->tbName));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->action));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->colId));
  switch (pReq->action) {
    case TSDB_ALTER_TABLE_ADD_COLUMN:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->type));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->flags));
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->bytes));
      break;
    case TSDB_ALTER_TABLE_ADD_TAG:
      // virtual child table own (extension) tag: same payload shape as ADD_COLUMN
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->type));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->flags));
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->bytes));
      break;
    case TSDB_ALTER_TABLE_DROP_COLUMN:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      break;
    case TSDB_ALTER_TABLE_DROP_TAG:
      // virtual child table own (extension) tag drop: same payload shape as DROP_COLUMN
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      break;
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_BYTES:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->colModType));
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->colModBytes));
      break;
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_NAME:
    case TSDB_ALTER_TABLE_UPDATE_TAG_NAME:
      // UPDATE_TAG_NAME reaches a vnode only for the owned tags of a normal / virtual-normal
      // table; on a super table the rename is handled by the mnode (TDMT_MND_ALTER_STB).
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colNewName));
      break;
    case TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL: {
      int32_t nTables = taosArrayGetSize(pReq->tables);
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nTables));
      for (int32_t i = 0; i < nTables; i++) {
        SUpdateTableTagVal *pTable = taosArrayGet(pReq->tables, i);
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTable->tbName));
        int32_t nTags = taosArrayGetSize(pTable->tags);
        TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nTags));
        for (int32_t j = 0; j < nTags; j++) {
          SUpdatedTagVal *pTag = taosArrayGet(pTable->tags, j);
          int8_t useRegexp = (pTag->regexp != NULL) ? 1 : 0;
          TAOS_CHECK_EXIT(tEncodeI8(pEncoder, useRegexp));
          TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pTag->colId));
          TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTag->tagName));
          TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pTag->tagType));
          if (useRegexp) {
            TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTag->regexp));
            TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTag->replacement));
          } else {
            TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pTag->isNull));
            if (!pTag->isNull) {
              TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pTag->pTagVal, pTag->nTagVal));
            }
          }
        }
      }
      break;
    }
    case TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL: {
      int32_t nTags = taosArrayGetSize(pReq->pMultiTag);
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, nTags));
      for (int32_t i = 0; i < nTags; i++) {
        SUpdatedTagVal *pTag = taosArrayGet(pReq->pMultiTag, i);
        int8_t useRegexp = (pTag->regexp != NULL) ? 1 : 0;
        TAOS_CHECK_EXIT(tEncodeI8(pEncoder, useRegexp));
        TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pTag->colId));
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTag->tagName));
        TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pTag->tagType));
        if (useRegexp) {
          TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTag->regexp));
          TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTag->replacement));
        } else {
          TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pTag->isNull));
          if (!pTag->isNull) {
            TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pTag->pTagVal, pTag->nTagVal));
          }
        }
      }
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->whereLen));
      if (pReq->whereLen > 0) {
        TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pReq->where, pReq->whereLen));
      }
      break;
    }
    case TSDB_ALTER_TABLE_UPDATE_OPTIONS:
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->updateTTL));
      if (pReq->updateTTL) {
        TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->newTTL));
      }
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->newCommentLen));
      if (pReq->newCommentLen > 0) {
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->newComment));
      }
      break;
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_COMPRESS:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeU32(pEncoder, pReq->compress));
      break;
    case TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->type));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->flags));
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->bytes));
      TAOS_CHECK_EXIT(tEncodeU32(pEncoder, pReq->compress));
      break;
    case TSDB_ALTER_TABLE_ALTER_COLUMN_REF:
    case TSDB_ALTER_TABLE_ALTER_TAG_REF:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refDbName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refTbName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refColName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->refType));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refSourceName ? pReq->refSourceName : ""));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesAlias ? pReq->seriesAlias : ""));
      break;
    case TSDB_ALTER_TABLE_REMOVE_COLUMN_REF:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      break;
    case TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->type));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->flags));
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->bytes));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refDbName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refTbName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refColName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->refType));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refSourceName ? pReq->refSourceName : ""));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesAlias ? pReq->seriesAlias : ""));
      break;
    case TSDB_ALTER_TABLE_ADD_SERIES:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesAlias));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesSourceName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesDbName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesMeasurementName));
      TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->seriesTagCondLen));
      if (pReq->seriesTagCondLen > 0) {
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesTagCondJson));
      }
      break;
    case TSDB_ALTER_TABLE_REMOVE_SERIES:
    case TSDB_ALTER_TABLE_ADD_REFERENCE:
    case TSDB_ALTER_TABLE_MODIFY_REFERENCE:
    case TSDB_ALTER_TABLE_REMOVE_REFERENCE:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->seriesAlias));
      break;
    case TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF:
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->colName));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->type));
      TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->flags));
      TAOS_CHECK_EXIT(tEncodeI32v(pEncoder, pReq->bytes));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refDbName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refTbName));
      TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refColName));
      break;
    default:
      break;
  }
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->ctimeMs));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->source));
  if (pReq->action == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION ||
      pReq->action == TSDB_ALTER_TABLE_ADD_COLUMN ||
      pReq->action == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF) {
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->typeMod));
  }
  // batch meta txn ID
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->txnId));
  TAOS_CHECK_EXIT(tEncodeSVAlterTbReqFilterCond(pEncoder, pReq));
  // Per-vnode DDL budget share; only meaningful for the WHERE-based bulk tag update.
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->txnDdlQuota));
  // External schema segment of a column/tag reference (SQL Server 5-part paths).
  // Written last: a pre-3.4.4 reader ignores the trailing bytes (tEndDecode does not
  // require full consumption), and a pre-3.4.4 message decoded here leaves the field
  // empty (tDecodeIsEnd guard), which keeps the previous 4-part behaviour.
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->refSchemaName ? pReq->refSchemaName : ""));

  TAOS_CHECK_EXIT(tEncodeVtableReferenceExt(pEncoder, &pReq->referenceExt));
  TAOS_CHECK_EXIT(tEncodeBool(pEncoder, pReq->hasExpectedRversion));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pReq->expectedRversion));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pReq->charset ? pReq->charset : ""));
  // RECORD_RECV_TIME, appended last for compatibility
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->recordRecvTime));
  tEndEncode(pEncoder);
_exit:
  return code;
}



static int32_t decodeAlterTableUpdateTagVal(SDecoder *pDecoder, SVAlterTbReq *pReq, int32_t *pLino) {
  int32_t code = 0, lino = 0;
  SUpdateTableTagVal table = {0};

  pReq->tables = taosArrayInit(1, sizeof(SUpdateTableTagVal));
  if (pReq->tables == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  table.tbName = pReq->tbName;
  table.tags = taosArrayInit(1, sizeof(SUpdatedTagVal));
  if (table.tags == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  SUpdatedTagVal     tag = {0};
  tag.colId = pReq->colId;
  {
    // tagName is matched with strcmp() in updatedTagValueArrayToHashMap(), so the
    // terminating '\0' must live inside the length-prefixed payload. A zero-length
    // payload yields a one-past-end pointer and is rejected; a 1-byte "\0" payload
    // is a legitimate empty string and stays accepted.
    uint8_t *pTagNameWire = NULL;
    uint32_t tagNameWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pTagNameWire, &tagNameWireLen));
    if (tagNameWireLen == 0 || pTagNameWire[tagNameWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    tag.tagName = (char *)pTagNameWire;
  }
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.isNull));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.tagType));
  if (!tag.isNull) {
    TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &tag.pTagVal, &tag.nTagVal));
  }

  if (taosArrayPush(table.tags, &tag) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  if (taosArrayPush(pReq->tables, &table) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  pReq->action = TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL;

_exit:
  if (code != 0) {
    taosArrayDestroy(table.tags);
    // no need to destroy pReq->tables 
  }
  *pLino = lino;
  return code;
}



static int32_t decodeAlterTableUpdateMultiTagVal(SDecoder *pDecoder, SVAlterTbReq *pReq, int32_t *pLino) {
  int32_t code = 0, lino = 0;
  SUpdateTableTagVal table = {0};

  pReq->tables = taosArrayInit(1, sizeof(SUpdateTableTagVal));
  if (pReq->tables == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  table.tbName = pReq->tbName;
  int32_t            nTags;
  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nTags));
  table.tags = taosArrayInit(nTags, sizeof(SUpdatedTagVal));
  if (table.tags == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < nTags; i++) {
    SUpdatedTagVal tag = {0};
    TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &tag.colId));
    {
      // same C-string consumer as the other SET TAG decoders (strcmp in
      // updatedTagValueArrayToHashMap()); only zero-length payloads are rejected
      uint8_t *pTagNameWire = NULL;
      uint32_t tagNameWireLen = 0;
      TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pTagNameWire, &tagNameWireLen));
      if (tagNameWireLen == 0 || pTagNameWire[tagNameWireLen - 1] != '\0') {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      tag.tagName = (char *)pTagNameWire;
    }
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.isNull));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.tagType));
    if (!tag.isNull) {
      TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &tag.pTagVal, &tag.nTagVal));
    }
    if (taosArrayPush(table.tags, &tag) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  if (taosArrayPush(pReq->tables, &table) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  pReq->action = TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL;

_exit:
  if (code != 0) {
    taosArrayDestroy(table.tags);
    // no need to destroy pReq->tables 
  }
  *pLino = lino;
  return code;
}



static int32_t decodeAlterTableUpdateMultiTableTagVal(SDecoder *pDecoder, SVAlterTbReq *pReq, int32_t *pLino) {
  int32_t code = 0, lino = 0;
  int32_t nTables;
  SUpdateTableTagVal table = {0};

  TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nTables));
  pReq->tables = taosArrayInit(nTables, sizeof(table));
  if (pReq->tables == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < nTables; i++) {
    memset(&table, 0, sizeof(table));
    TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &table.tbName));
    int32_t nTags;
    TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nTags));
    table.tags = taosArrayInit(nTags, sizeof(SUpdatedTagVal));
    if (table.tags == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t j = 0; j < nTags; j++) {
      SUpdatedTagVal tag = {0};
      int8_t useRegexp;
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &useRegexp));
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &tag.colId));
      {
        // tagName is matched with strcmp() in updatedTagValueArrayToHashMap(), so the
        // terminating '\0' must live inside the length-prefixed payload. A zero-length
        // payload yields a one-past-end pointer and is rejected; a 1-byte "\0" payload
        // is a legitimate empty string and stays accepted.
        uint8_t *pTagNameWire = NULL;
        uint32_t tagNameWireLen = 0;
        TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pTagNameWire, &tagNameWireLen));
        if (tagNameWireLen == 0 || pTagNameWire[tagNameWireLen - 1] != '\0') {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        tag.tagName = (char *)pTagNameWire;
      }
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.tagType));
      if (useRegexp) {
        // regexp is handed to threadGetRegComp()/regcomp() and replacement to the
        // substitution builder, both of which walk them as C strings.
        uint8_t *pRegexpWire = NULL;
        uint8_t *pReplacementWire = NULL;
        uint32_t regexpWireLen = 0;
        uint32_t replacementWireLen = 0;
        TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pRegexpWire, &regexpWireLen));
        if (regexpWireLen == 0 || pRegexpWire[regexpWireLen - 1] != '\0') {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pReplacementWire, &replacementWireLen));
        if (replacementWireLen == 0 || pReplacementWire[replacementWireLen - 1] != '\0') {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        tag.regexp = (char *)pRegexpWire;
        tag.replacement = (char *)pReplacementWire;
      } else {
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.isNull));
        if (!tag.isNull) {
          TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &tag.pTagVal, &tag.nTagVal));
        }
      }
      if (taosArrayPush(table.tags, &tag) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
    if (taosArrayPush(pReq->tables, &table) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  
_exit:
  if (code != 0) {
    taosArrayDestroy(table.tags);
    // no need to destroy pReq->tables 
  }
  *pLino = lino;
  return code;
}



// Column/tag reference names are consumed as C strings by the meta layer (tstrncpy, strncmp,
// strcasecmp) while tDecodeCStr only hands out a pointer into the RPC message buffer, so the
// terminating '\0' has to live inside the length-prefixed payload. Legal frames never carry a
// zero-length payload for these fields: tEncodeSVAlterTbReq normalizes a NULL refSourceName to ""
// and the parser guarantees the other three names are non-NULL before encoding, hence len == 0 is
// rejected as well: the decoded pointer would otherwise sit on the next field or just past the
// end of the message.
static int32_t tDecodeAlterRefName(SDecoder *pDecoder, char **pName) {
  char    *name = NULL;
  uint32_t len = 0;

  TAOS_CHECK_RETURN(tDecodeBinary(pDecoder, (uint8_t **)&name, &len));
  if (len == 0 || name[len - 1] != '\0') {
    TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  }
  *pName = name;
  return 0;
}

static int32_t tDecodeSVAlterTbReqCommon(SDecoder *pDecoder, SVAlterTbReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  pReq->filterCondLen = 0;
  pReq->filterCondJson = NULL;

  TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->tbName));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->action));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->colId));
  switch (pReq->action) {
    case TSDB_ALTER_TABLE_ADD_COLUMN:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->type));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->flags));
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->bytes));
      break;
    case TSDB_ALTER_TABLE_ADD_TAG:
      // virtual child table own (extension) tag: same payload shape as ADD_COLUMN
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->type));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->flags));
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->bytes));
      break;
    case TSDB_ALTER_TABLE_DROP_COLUMN:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      break;
    case TSDB_ALTER_TABLE_DROP_TAG:
      // virtual child table own (extension) tag drop: same payload shape as DROP_COLUMN
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      break;
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_BYTES:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->colModType));
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->colModBytes));
      break;
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_NAME:
    case TSDB_ALTER_TABLE_UPDATE_TAG_NAME: {
      char    *newName = NULL;
      uint32_t newNameLen = 0;
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeCStrAndLen(pDecoder, &newName, &newNameLen));
      // Consumers copy colNewName with tstrncpy()/strncpy() into a fixed TSDB_COL_NAME_LEN
      // buffer (metaAlterTableColumnName / metaAlterTableTagName), so the terminating '\0'
      // must be inside the length-prefixed payload. newNameLen == 0 also covers an empty
      // encoding, for which the decoder yields a one-past-end pointer when the field is the
      // last one; that pointer must not be dereferenced.
      if (newNameLen == 0 || newName[newNameLen] != '\0') {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      pReq->colNewName = newName;
      break;
    }
    case TSDB_ALTER_TABLE_UPDATE_TAG_VAL: {
      // this is a legacy action, covert it to TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL
      // with one table and one tag
      code = decodeAlterTableUpdateTagVal(pDecoder, pReq, &lino);
      if (code != 0) {
        goto _exit;
      }
      break;
    }
    case TSDB_ALTER_TABLE_UPDATE_MULTI_TAG_VAL: {
      // this is a legacy action, covert it to TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL
      // with one table and multiple tag
      code = decodeAlterTableUpdateMultiTagVal(pDecoder, pReq, &lino);
      if (code != 0) {
        goto _exit;
      }
      break;
    }
    case TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL: {
      code = decodeAlterTableUpdateMultiTableTagVal(pDecoder, pReq, &lino);
      if (code != 0) {
        goto _exit;
      }
      break;
    }
    case TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL: {
      int32_t nTags;
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &nTags));
      pReq->pMultiTag = taosArrayInit(nTags, sizeof(SUpdatedTagVal));
      if (pReq->pMultiTag == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      for (int32_t i = 0; i < nTags; i++) {
        SUpdatedTagVal tag = {0};
        int8_t useRegexp;
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &useRegexp));
        TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &tag.colId));
        {
          // same C-string consumers as UPDATE_MULTI_TABLE_TAG_VAL above; only
          // zero-length payloads are rejected
          uint8_t *pTagNameWire = NULL;
          uint32_t tagNameWireLen = 0;
          TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pTagNameWire, &tagNameWireLen));
          if (tagNameWireLen == 0 || pTagNameWire[tagNameWireLen - 1] != '\0') {
            TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          }
          tag.tagName = (char *)pTagNameWire;
        }
        TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.tagType));
        if (useRegexp) {
          uint8_t *pRegexpWire = NULL;
          uint8_t *pReplacementWire = NULL;
          uint32_t regexpWireLen = 0;
          uint32_t replacementWireLen = 0;
          TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pRegexpWire, &regexpWireLen));
          if (regexpWireLen == 0 || pRegexpWire[regexpWireLen - 1] != '\0') {
            TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          }
          TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pReplacementWire, &replacementWireLen));
          if (replacementWireLen == 0 || pReplacementWire[replacementWireLen - 1] != '\0') {
            TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
          }
          tag.regexp = (char *)pRegexpWire;
          tag.replacement = (char *)pReplacementWire;
        } else {
          TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &tag.isNull));
          if (!tag.isNull) {
            TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &tag.pTagVal, &tag.nTagVal));
          }
        }
        if (taosArrayPush(pReq->pMultiTag, &tag) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->whereLen));
      if (pReq->whereLen > 0) {
        TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, &pReq->where, &pReq->whereLen));
      }
      break;
    }
    case TSDB_ALTER_TABLE_UPDATE_OPTIONS:
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->updateTTL));
      if (pReq->updateTTL) {
        TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->newTTL));
      }
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->newCommentLen));
      if (pReq->newCommentLen > 0) {
        // newComment is accessed as a C string of newCommentLen + 1 bytes downstream
        // (metaCheckUpdateTableOptionsReq() -> strnlen(), metaUpdateTableOptions2() -> memcpy()),
        // so the wire payload must carry exactly that many bytes and end with its NUL terminator;
        // otherwise those walks run past the end of the RPC buffer (CWE-125).
        char    *pComment = NULL;
        uint32_t commentLen = 0;
        TAOS_CHECK_EXIT(tDecodeCStrAndLen(pDecoder, &pComment, &commentLen));
        if (commentLen != (uint32_t)pReq->newCommentLen || pComment == NULL ||
            pComment[commentLen] != '\0') {
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
        pReq->newComment = pComment;
      }
      break;
    case TSDB_ALTER_TABLE_UPDATE_COLUMN_COMPRESS:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeU32(pDecoder, &pReq->compress));
      break;
    case TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->type));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->flags));
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->bytes));
      TAOS_CHECK_EXIT(tDecodeU32(pDecoder, &pReq->compress));
      break;
    case TSDB_ALTER_TABLE_ALTER_COLUMN_REF:
    case TSDB_ALTER_TABLE_ALTER_TAG_REF:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refDbName));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refTbName));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refColName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->refType));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refSourceName));
      // seriesAlias is read with strcasecmp() downstream in metaResolveColRefTagCond()
      // (metaAlterTableColumnRef), so the terminating '\0' must live inside the blob.
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesAlias, NULL));
      break;
    case TSDB_ALTER_TABLE_REMOVE_COLUMN_REF:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      break;
    case TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->type));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->flags));
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->bytes));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refDbName));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refTbName));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refColName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->refType));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refSourceName));
      // Same sink as above: metaAddTableColumn -> metaResolveColRefTagCond uses strcasecmp().
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesAlias, NULL));
      break;
    case TSDB_ALTER_TABLE_ADD_SERIES:
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesAlias, NULL));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesSourceName, NULL));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesDbName, NULL));
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesMeasurementName, NULL));
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->seriesTagCondLen));
      if (pReq->seriesTagCondLen > 0) {
        uint64_t tagCondSize = 0;
        TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesTagCondJson, &tagCondSize));
        // metaAddTableSeries() copies this buffer with taosStrdup() (allocating strlen + 1 bytes) and
        // stores the declared seriesTagCondLen, which the persistence path later feeds to
        // tEncodeBinary(tagCondJson, tagCondLen). The blob must therefore be exactly the declared
        // number of bytes and terminate at its last byte: an embedded '\0' would shrink the
        // taosStrdup allocation below tagCondLen and re-open the out-of-bounds read.
        if (tagCondSize != (uint64_t)pReq->seriesTagCondLen ||
            strlen(pReq->seriesTagCondJson) + 1 != tagCondSize) {
          taosMemoryFreeClear(pReq->seriesTagCondJson);
          TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        }
      }
      break;
    case TSDB_ALTER_TABLE_REMOVE_SERIES:
    case TSDB_ALTER_TABLE_ADD_REFERENCE:
    case TSDB_ALTER_TABLE_MODIFY_REFERENCE:
    case TSDB_ALTER_TABLE_REMOVE_REFERENCE:
      // seriesAlias is compared with strcmp()/strcasecmp() and printed with %s downstream
      // (metaAlterTableReference -> metaFindReference), so the decoder must guarantee the
      // terminating '\0' lives inside the length-prefixed blob.
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(pDecoder, (void **)&pReq->seriesAlias, NULL));
      break;
    case TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF:
      TAOS_CHECK_EXIT(tDecodeCStr(pDecoder, &pReq->colName));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->type));
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->flags));
      TAOS_CHECK_EXIT(tDecodeI32v(pDecoder, &pReq->bytes));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refDbName));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refTbName));
      TAOS_CHECK_EXIT(tDecodeAlterRefName(pDecoder, &pReq->refColName));
      break;
    default:
      break;
  }
_exit:
  return code;
}

void destroyAlterTbReq(SVAlterTbReq* pReq) {
  taosArrayDestroy(pReq->pMultiTag);
  for (int32_t i = 0; i < taosArrayGetSize(pReq->tables); i++) {
    SUpdateTableTagVal* pTable = taosArrayGet(pReq->tables, i);
    taosArrayDestroy(pTable->tags);
  }
  taosArrayDestroy(pReq->tables);
  taosMemoryFreeClear(pReq->seriesAlias);
  taosMemoryFreeClear(pReq->seriesSourceName);
  taosMemoryFreeClear(pReq->seriesDbName);
  taosMemoryFreeClear(pReq->seriesMeasurementName);
  taosMemoryFreeClear(pReq->seriesTagCondJson);
  tFreeVtableReferenceExt(&pReq->referenceExt);
  taosMemoryFreeClear(pReq->filterCondJson);
}

int32_t tDecodeSVAlterTbReq(SDecoder *pDecoder, SVAlterTbReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  memset(&pReq->referenceExt, 0, sizeof(pReq->referenceExt));
  pReq->hasExpectedRversion = false;
  pReq->expectedRversion = 0;
  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeSVAlterTbReqCommon(pDecoder, pReq));

  pReq->refSchemaName = NULL;
  pReq->ctimeMs = 0;
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->ctimeMs));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->source));
  }
  if (pReq->action == TSDB_ALTER_TABLE_ADD_COLUMN ||
      pReq->action == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION ||
      pReq->action == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF) {
    if (!tDecodeIsEnd(pDecoder)) {
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->typeMod));
    }
  }
  // batch meta txn ID
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->txnId));
  }
  TAOS_CHECK_EXIT(tDecodeSVAlterTbReqFilterCond(pDecoder, pReq));
  // Per-vnode DDL budget share. Absent from pre-3.4.3 clients, which leaves it 0 =
  // unlimited, preserving the old (uncapped) behaviour for them.
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->txnDdlQuota));
  }
  // External schema segment of the reference. Absent from pre-3.4.4 clients, which
  // leaves it empty = the previous 4-part resolution.
  if (!tDecodeIsEnd(pDecoder)) {
    char    *schemaName = NULL;
    uint32_t schemaNameLen = 0;
    TAOS_CHECK_EXIT(tDecodeCStrAndLen(pDecoder, &schemaName, &schemaNameLen));
    if (schemaNameLen == 0) {
      // Empty payload: the decoder yields a pointer to the byte right after it, which is
      // one-past-end when the field is the last one. Keep NULL so consumers see "no schema".
      pReq->refSchemaName = NULL;
    } else {
      // Consumers treat the value as a C string and compare a TSDB_EXT_SOURCE_SCHEMA_LEN
      // window, so the payload must be NUL terminated.
      if (schemaName[schemaNameLen] != '\0') {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      pReq->refSchemaName = schemaName;
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeVtableReferenceExt(pDecoder, &pReq->referenceExt));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeBool(pDecoder, &pReq->hasExpectedRversion));
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->expectedRversion));
  }
  pReq->charset = NULL;
  if (!tDecodeIsEnd(pDecoder)) {
    char *charset = NULL;
    TAOS_CHECK_EXIT(tDecodeBoundedCStr(pDecoder, &charset, TD_CHARSET_LEN));
    if (charset != NULL && charset[0] != 0) pReq->charset = charset;
  }
  // RECORD_RECV_TIME: appended last; -1 means not specified (absent from older messages)
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->recordRecvTime));
  } else {
    pReq->recordRecvTime = -1;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pReq->pMultiTag); ++i) {
    SUpdatedTagVal *tag = taosArrayGet(pReq->pMultiTag, i);
    tag->charset = pReq->charset;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pReq->tables); ++i) {
    SUpdateTableTagVal *table = taosArrayGet(pReq->tables, i);
    for (int32_t j = 0; j < taosArrayGetSize(table->tags); ++j) {
      SUpdatedTagVal *tag = taosArrayGet(table->tags, j);
      tag->charset = pReq->charset;
    }
  }
  tEndDecode(pDecoder);
_exit:
  return code;
}

int32_t tDecodeSVAlterTbReqSetCtime(SDecoder *pDecoder, SVAlterTbReq *pReq, int64_t ctimeMs) {
  int32_t code = 0;
  int32_t lino;

  uint32_t remain = pDecoder->size - pDecoder->pos;
  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  if (pDecoder->size > remain - (uint32_t)sizeof(int32_t)) {
    TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
  }
  TAOS_CHECK_EXIT(tDecodeSVAlterTbReqCommon(pDecoder, pReq));

  pReq->ctimeMs = 0;
  if (!tDecodeIsEnd(pDecoder)) {
    if (pDecoder->pos + (uint32_t)sizeof(int64_t) > pDecoder->size) {
      TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
    }
    *(int64_t *)(pDecoder->data + pDecoder->pos) = ctimeMs;
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->ctimeMs));
  }

  tEndDecode(pDecoder);
_exit:
  return code;
}



void tfreeMultiTagUpdateVal(void *val) {
  SUpdatedTagVal *pTag = val;
  taosMemoryFree(pTag->tagName);
  for (int i = 0; i < taosArrayGetSize(pTag->pTagArray); ++i) {
    STagVal *p = (STagVal *)taosArrayGet(pTag->pTagArray, i);
    if (IS_VAR_DATA_TYPE(p->type)) {
      taosMemoryFreeClear(p->pData);
    }
  }

  if (pTag->tagFree) {
    tTagFree((STag*)pTag->pTagVal);
  }
  taosArrayDestroy(pTag->pTagArray);
  taosMemoryFree(pTag->regexp);
  taosMemoryFree(pTag->replacement);
}



void tfreeUpdateTableTagVal(void* val) {
  SUpdateTableTagVal* pTable = (SUpdateTableTagVal*)val;
  taosMemoryFree(pTable->tbName);
  taosArrayDestroyEx(pTable->tags, tfreeMultiTagUpdateVal);
}



int32_t tEncodeSVAlterTbRsp(SEncoder *pEncoder, const SVAlterTbRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->code));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->pMeta ? 1 : 0));
  if (pRsp->pMeta) {
    TAOS_CHECK_EXIT(tEncodeSTableMetaRsp(pEncoder, pRsp->pMeta));
  }
  // Child tables actually rewritten, for per-object DDL accounting in a txn.
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->numTouched));
  tEndEncode(pEncoder);
_exit:
  return code;
}

int32_t tDecodeSVAlterTbRsp(SDecoder *pDecoder, SVAlterTbRsp *pRsp) {
  int32_t meta = 0;
  int32_t code = 0;
  int32_t lino;
  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->code));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &meta));
  if (meta) {
    pRsp->pMeta = taosMemoryCalloc(1, sizeof(STableMetaRsp));
    if (NULL == pRsp->pMeta) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeSTableMetaRsp(pDecoder, pRsp->pMeta));
  }
  // Absent from pre-3.4.3 vnodes, leaving numTouched 0. Consumers treat 0 as "not
  // reported" - tscChargeTouchedObjects skips the charge adjustment (its guard is
  // txnId == 0 || numTouchedObjects <= 0), so the provisional charge-as-1 made at
  // statement time stays in place for old vnodes.
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->numTouched));
  }
  tEndDecode(pDecoder);
_exit:
  return code;
}

int32_t tEncodeSMAlterStbRsp(SEncoder *pEncoder, const SMAlterStbRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->pMeta->pSchemas ? 1 : 0));
  if (pRsp->pMeta->pSchemas) {
    TAOS_CHECK_EXIT(tEncodeSTableMetaRsp(pEncoder, pRsp->pMeta));
  }
  tEndEncode(pEncoder);
_exit:
  return code;
}

int32_t tDecodeSMAlterStbRsp(SDecoder *pDecoder, SMAlterStbRsp *pRsp) {
  int32_t meta = 0;
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &meta));
  if (meta) {
    pRsp->pMeta = taosMemoryCalloc(1, sizeof(STableMetaRsp));
    if (NULL == pRsp->pMeta) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeSTableMetaRsp(pDecoder, pRsp->pMeta));
  }
  tEndDecode(pDecoder);
_exit:
  return code;
}

void tFreeSMAlterStbRsp(SMAlterStbRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  if (pRsp->pMeta) {
    taosMemoryFree(pRsp->pMeta->pSchemas);
    taosMemoryFree(pRsp->pMeta->pSchemaExt);
    tFreeSColRefArray(pRsp->pMeta->pColRefs, pRsp->pMeta->numOfColRefs);
    taosMemoryFree(pRsp->pMeta->pColRefs);
    tFreeSColRefArray(pRsp->pMeta->pTagRefs, pRsp->pMeta->numOfTagRefs);
    taosMemoryFree(pRsp->pMeta->pTagRefs);
    taosMemoryFree(pRsp->pMeta);
  }
}

int32_t tEncodeSMCreateStbRsp(SEncoder *pEncoder, const SMCreateStbRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->pMeta->pSchemas ? 1 : 0));
  if (pRsp->pMeta->pSchemas) {
    TAOS_CHECK_EXIT(tEncodeSTableMetaRsp(pEncoder, pRsp->pMeta));
  }
  tEndEncode(pEncoder);

_exit:
  return code;
}

int32_t tDecodeSMCreateStbRsp(SDecoder *pDecoder, SMCreateStbRsp *pRsp) {
  int32_t meta = 0;
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &meta));
  if (meta) {
    pRsp->pMeta = taosMemoryCalloc(1, sizeof(STableMetaRsp));
    if (NULL == pRsp->pMeta) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeSTableMetaRsp(pDecoder, pRsp->pMeta));
  }
  tEndDecode(pDecoder);

  return code;

_exit:
  tFreeSTableMetaRsp(pRsp->pMeta);
  taosMemoryFreeClear(pRsp->pMeta);
  return code;
}

void tFreeSMCreateStbRsp(SMCreateStbRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  if (pRsp->pMeta) {
    taosMemoryFree(pRsp->pMeta->pSchemas);
    taosMemoryFree(pRsp->pMeta->pSchemaExt);
    tFreeSColRefArray(pRsp->pMeta->pColRefs, pRsp->pMeta->numOfColRefs);
    taosMemoryFree(pRsp->pMeta->pColRefs);
    tFreeSColRefArray(pRsp->pMeta->pTagRefs, pRsp->pMeta->numOfTagRefs);
    taosMemoryFree(pRsp->pMeta->pTagRefs);
    taosMemoryFree(pRsp->pMeta);
  }
}

int32_t tEncodeSTqOffsetVal(SEncoder *pEncoder, const STqOffsetVal *pOffsetVal) {
  int32_t code = 0;
  int32_t lino;

  int8_t type = pOffsetVal->type < 0 ? pOffsetVal->type : (TQ_OFFSET_VERSION << 4) | pOffsetVal->type;
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, type));
  if (pOffsetVal->type == TMQ_OFFSET__SNAPSHOT_DATA || pOffsetVal->type == TMQ_OFFSET__SNAPSHOT_META) {
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pOffsetVal->uid));
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pOffsetVal->ts));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pOffsetVal->primaryKey.type));
    if (IS_VAR_DATA_TYPE(pOffsetVal->primaryKey.type)) {
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pOffsetVal->primaryKey.pData, pOffsetVal->primaryKey.nData));
    } else {
      TAOS_CHECK_EXIT(tEncodeI64(pEncoder, VALUE_GET_TRIVIAL_DATUM(&pOffsetVal->primaryKey)));
    }

  } else if (pOffsetVal->type == TMQ_OFFSET__LOG) {
    TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pOffsetVal->version));
  } else {
    // do nothing
  }
_exit:
  return code;
}

int32_t tDecodeSTqOffsetVal(SDecoder *pDecoder, STqOffsetVal *pOffsetVal) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pOffsetVal->type));
  int8_t offsetVersion = 0;
  if (pOffsetVal->type > 0) {
    offsetVersion = (pOffsetVal->type >> 4);
    pOffsetVal->type = pOffsetVal->type & 0x0F;
  }
  if (pOffsetVal->type == TMQ_OFFSET__SNAPSHOT_DATA || pOffsetVal->type == TMQ_OFFSET__SNAPSHOT_META) {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pOffsetVal->uid));
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pOffsetVal->ts));
    if (offsetVersion >= TQ_OFFSET_VERSION) {
      TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pOffsetVal->primaryKey.type));
      if (IS_VAR_DATA_TYPE(pOffsetVal->primaryKey.type)) {
        TAOS_CHECK_EXIT(
            tDecodeBinaryAlloc32(pDecoder, (void **)&pOffsetVal->primaryKey.pData, &pOffsetVal->primaryKey.nData));
      } else {
        TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &VALUE_GET_TRIVIAL_DATUM(&pOffsetVal->primaryKey)));
      }
    }
  } else if (pOffsetVal->type == TMQ_OFFSET__LOG) {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pOffsetVal->version));
  } else {
    // do nothing
  }
_exit:
  return code;
}

void tFormatOffset(char *buf, int32_t maxLen, const STqOffsetVal *pVal) {
  if (pVal->type == TMQ_OFFSET__RESET_NONE) {
    (void)snprintf(buf, maxLen, "none");
  } else if (pVal->type == TMQ_OFFSET__RESET_EARLIEST) {
    (void)snprintf(buf, maxLen, "earliest");
  } else if (pVal->type == TMQ_OFFSET__RESET_LATEST) {
    (void)snprintf(buf, maxLen, "latest");
  } else if (pVal->type == TMQ_OFFSET__LOG) {
    (void)snprintf(buf, maxLen, "wal:%" PRId64, pVal->version);
  } else if (pVal->type == TMQ_OFFSET__SNAPSHOT_DATA || pVal->type == TMQ_OFFSET__SNAPSHOT_META) {
    if (IS_VAR_DATA_TYPE(pVal->primaryKey.type)) {
      char *tmp = taosMemoryCalloc(1, pVal->primaryKey.nData + 1);
      if (tmp == NULL) return;
      (void)memcpy(tmp, pVal->primaryKey.pData, pVal->primaryKey.nData);
      (void)snprintf(buf, maxLen, "tsdb:%" PRId64 "|%" PRId64 ",pk type:%d,val:%s", pVal->uid, pVal->ts,
                     pVal->primaryKey.type, tmp);
      taosMemoryFree(tmp);
    } else {
      (void)snprintf(buf, maxLen, "tsdb:%" PRId64 "|%" PRId64 ",pk type:%d,val:%" PRId64, pVal->uid, pVal->ts,
                     pVal->primaryKey.type, VALUE_GET_TRIVIAL_DATUM(&pVal->primaryKey));
    }
  }
}

bool tOffsetEqual(const STqOffsetVal *pLeft, const STqOffsetVal *pRight) {
  if (pLeft->type == pRight->type) {
    if (pLeft->type == TMQ_OFFSET__LOG) {
      return pLeft->version == pRight->version;
    } else if (pLeft->type == TMQ_OFFSET__SNAPSHOT_DATA) {
      if (pLeft->primaryKey.type != 0) {
        if (pLeft->primaryKey.type != pRight->primaryKey.type) return false;
        if (tValueCompare(&pLeft->primaryKey, &pRight->primaryKey) != 0) return false;
      }
      return pLeft->uid == pRight->uid && pLeft->ts == pRight->ts;
    } else if (pLeft->type == TMQ_OFFSET__SNAPSHOT_META) {
      return pLeft->uid == pRight->uid;
    } else {
      uError("offset type:%d", pLeft->type);
    }
  }
  return false;
}

void tOffsetCopy(STqOffsetVal *pLeft, const STqOffsetVal *pRight) {
  tOffsetDestroy(pLeft);
  *pLeft = *pRight;
  if (IS_VAR_DATA_TYPE(pRight->primaryKey.type)) {
    pLeft->primaryKey.pData = taosMemoryMalloc(pRight->primaryKey.nData);
    if (pLeft->primaryKey.pData == NULL) {
      uError("failed to allocate memory for offset");
      return;
    }
    (void)memcpy(pLeft->primaryKey.pData, pRight->primaryKey.pData, pRight->primaryKey.nData);
  }
}

void tOffsetDestroy(void *param) {
  if (param == NULL) return;
  STqOffsetVal *pVal = (STqOffsetVal *)param;
  if (IS_VAR_DATA_TYPE(pVal->primaryKey.type)) {
    taosMemoryFreeClear(pVal->primaryKey.pData);
  }
}

void tDeleteSTqOffset(void *param) {
  if (param == NULL) return;
  STqOffset *pVal = (STqOffset *)param;
  tOffsetDestroy(&pVal->val);
}

int32_t tEncodeSTqOffset(SEncoder *pEncoder, const STqOffset *pOffset) {
  TAOS_CHECK_RETURN(tEncodeSTqOffsetVal(pEncoder, &pOffset->val));
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pOffset->subKey));
  return 0;
}

int32_t tDecodeSTqOffset(SDecoder *pDecoder, STqOffset *pOffset) {
  TAOS_CHECK_RETURN(tDecodeSTqOffsetVal(pDecoder, &pOffset->val));
  TAOS_CHECK_RETURN(tDecodeCStrToFixed(pDecoder, pOffset->subKey, sizeof(pOffset->subKey)));
  return 0;
}

int32_t tEncodeMqVgOffset(SEncoder *pEncoder, const SMqVgOffset *pOffset) {
  TAOS_CHECK_RETURN(tEncodeSTqOffset(pEncoder, &pOffset->offset));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pOffset->consumerId));
  // TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pOffset->markWal));
  return 0;
}

int32_t tDecodeMqVgOffset(SDecoder *pDecoder, SMqVgOffset *pOffset) {
  TAOS_CHECK_RETURN(tDecodeSTqOffset(pDecoder, &pOffset->offset));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pOffset->consumerId));
  return 0;
}

int32_t tEncodeSMqRebVgReq(SEncoder *pCoder, const SMqRebVgReq *pReq) {
  TAOS_CHECK_RETURN(tStartEncode(pCoder));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->leftForVer));
  TAOS_CHECK_RETURN(tEncodeI32(pCoder, pReq->vgId));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->oldConsumerId));
  TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->newConsumerId));
  TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->subKey));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->subType));
  TAOS_CHECK_RETURN(tEncodeI8(pCoder, pReq->withMeta));
  uTrace("encode mq rebalance vg req, version:%" PRId64 " vgId:%d subType:%d withMeta:%d", pReq->leftForVer,
         pReq->vgId, pReq->subType, pReq->withMeta);

  if (pReq->subType == TOPIC_SUB_TYPE__COLUMN) {
    TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->qmsg));
    TAOS_CHECK_RETURN(tEncodeSSchemaWrapper(pCoder, &pReq->schema));
  } else if (pReq->subType == TOPIC_SUB_TYPE__TABLE) {
    TAOS_CHECK_RETURN(tEncodeI64(pCoder, pReq->suid));
    TAOS_CHECK_RETURN(tEncodeCStr(pCoder, pReq->qmsg));
  }
  tEndEncode(pCoder);
  return 0;
}

int32_t tDecodeSMqRebVgReq(SDecoder *pCoder, SMqRebVgReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pCoder));

  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->leftForVer));
  if (pReq->leftForVer < 0 || pReq->leftForVer > SMQ_REB_VG_REQ_VERSION) {
    uError("invalid mq rebalance vg req version:%" PRId64 ", current version:%d", pReq->leftForVer,
           SMQ_REB_VG_REQ_VERSION);
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->oldConsumerId));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->newConsumerId));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(pCoder, pReq->subKey, sizeof(pReq->subKey)));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->subType));
  TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pReq->withMeta));
  uTrace("decode mq rebalance vg req, version:%" PRId64 " vgId:%d subType:%d withMeta:%d", pReq->leftForVer,
         pReq->vgId, pReq->subType, pReq->withMeta);

  if (pReq->subType == TOPIC_SUB_TYPE__COLUMN) {
    uint32_t qmsgWireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(pCoder, (uint8_t **)&pReq->qmsg, &qmsgWireLen));
    if (qmsgWireLen == 0) {
      pReq->qmsg = NULL;
    } else if (pReq->qmsg[qmsgWireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_CHECK_EXIT(tDecodeSSchemaWrapper(pCoder, &pReq->schema));
  } else if (pReq->subType == TOPIC_SUB_TYPE__TABLE) {
    TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pReq->suid));
    if (!tDecodeIsEnd(pCoder)) {
      uint32_t qmsgWireLen = 0;
      TAOS_CHECK_EXIT(tDecodeBinary(pCoder, (uint8_t **)&pReq->qmsg, &qmsgWireLen));
      if (qmsgWireLen == 0) {
        pReq->qmsg = NULL;
      } else if (pReq->qmsg[qmsgWireLen - 1] != '\0') {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
    }
  }

  tEndDecode(pCoder);
_exit:
  return code;
}

int32_t tEncodeDeleteRes(SEncoder *pCoder, const SDeleteRes *pRes) {
  int32_t nUid = taosArrayGetSize(pRes->uidList);
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeU64(pCoder, pRes->suid));
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, nUid));
  for (int32_t iUid = 0; iUid < nUid; iUid++) {
    TAOS_CHECK_EXIT(tEncodeU64(pCoder, *(uint64_t *)taosArrayGet(pRes->uidList, iUid)));
  }
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pRes->skey));
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pRes->ekey));
  TAOS_CHECK_EXIT(tEncodeI64v(pCoder, pRes->affectedRows));

  TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pRes->tableFName));
  TAOS_CHECK_EXIT(tEncodeCStr(pCoder, pRes->tsColName));
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pRes->ctimeMs));
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pRes->source));
  TAOS_CHECK_EXIT(tEncodeI8(pCoder, pRes->secureDelete));

_exit:
  return code;
}

int32_t tDecodeDeleteRes(SDecoder *pCoder, SDeleteRes *pRes) {
  int32_t  nUid;
  uint64_t uid;
  int32_t  code = 0;
  int32_t  lino;

  TAOS_CHECK_EXIT(tDecodeU64(pCoder, &pRes->suid));
  TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &nUid));
  for (int32_t iUid = 0; iUid < nUid; iUid++) {
    TAOS_CHECK_EXIT(tDecodeU64(pCoder, &uid));
    if (pRes->uidList) {
      if (taosArrayPush(pRes->uidList, &uid) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pRes->skey));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pRes->ekey));
  TAOS_CHECK_EXIT(tDecodeI64v(pCoder, &pRes->affectedRows));

  TAOS_CHECK_EXIT(tDecodeCStrTo(pCoder, pRes->tableFName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pCoder, pRes->tsColName));

  pRes->ctimeMs = 0;
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pRes->ctimeMs));
  }
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pRes->source));
  }
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pCoder, &pRes->secureDelete));
  } else {
    pRes->secureDelete = 0;
  }

  // pSplitPoints is in-process scratch, never encoded onto the wire (see tmsg.h), so it is never
  // populated here. Explicitly NULL it rather than leaving it to caller convention: every real
  // caller already decodes into a zero-initialized SDeleteRes, but a future caller that doesn't
  // would otherwise inherit an indeterminate pointer that looks live enough to free.
  pRes->pSplitPoints = NULL;

_exit:
  return code;
}

int32_t tEncodeMqMetaRsp(SEncoder *pEncoder, const SMqMetaRsp *pRsp) {
  TAOS_CHECK_RETURN(tEncodeSTqOffsetVal(pEncoder, &pRsp->rspOffset));
  TAOS_CHECK_RETURN(tEncodeI16(pEncoder, pRsp->resMsgType));
  TAOS_CHECK_RETURN(tEncodeBinary(pEncoder, pRsp->metaRsp, pRsp->metaRspLen));

  return 0;
}

int32_t tDecodeMqMetaRsp(SDecoder *pDecoder, SMqMetaRsp *pRsp) {
  TAOS_CHECK_RETURN(tDecodeSTqOffsetVal(pDecoder, &pRsp->rspOffset));
  TAOS_CHECK_RETURN(tDecodeI16(pDecoder, &pRsp->resMsgType));
  TAOS_CHECK_RETURN(tDecodeBinaryAlloc(pDecoder, &pRsp->metaRsp, (uint64_t *)&pRsp->metaRspLen));
  return 0;
}

void tDeleteMqMetaRsp(SMqMetaRsp *pRsp) { taosMemoryFree(pRsp->metaRsp); }

int32_t tEncodeMqDataRspCommon(SEncoder *pEncoder, const SMqDataRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSTqOffsetVal(pEncoder, &pRsp->reqOffset));
  TAOS_CHECK_EXIT(tEncodeSTqOffsetVal(pEncoder, &pRsp->rspOffset));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->blockNum));
  if (pRsp->blockNum != 0) {
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRsp->withTbName));
    TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRsp->withSchema));

    for (int32_t i = 0; i < pRsp->blockNum; i++) {
      int32_t bLen = *(int32_t *)taosArrayGet(pRsp->blockDataLen, i);
      void   *data = taosArrayGetP(pRsp->blockData, i);
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, (const uint8_t *)data, bLen));
      if (pRsp->withSchema) {
        SSchemaWrapper *pSW = (SSchemaWrapper *)taosArrayGetP(pRsp->blockSchema, i);
        TAOS_CHECK_EXIT(tEncodeSSchemaWrapper(pEncoder, pSW));
      }
      if (pRsp->withTbName) {
        char *tbName = (char *)taosArrayGetP(pRsp->blockTbName, i);
        TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, tbName));
      }
    }
  }

_exit:
  return code;
}

static int32_t tEncodeMqExtSchemas(SEncoder *enc, const SMqDataRsp *rsp) {
  if (!rsp->withSchema || !rsp->blockExtSchemas) return 0;
  for (int32_t i = 0; i < rsp->blockNum; ++i) {
    SSchemaWrapper *schema = taosArrayGetP(rsp->blockSchema, i);
    SExtSchema *ext = taosArrayGetP(rsp->blockExtSchemas, i);
    if (!schema || !ext) TAOS_RETURN(TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_RETURN(tEncodeSExtSchemas(enc, ext, schema->nCols));
  }
  return 0;
}

int32_t tEncodeMqDataRsp(SEncoder *pEncoder, const SMqDataRsp *pRsp) {
  TAOS_CHECK_RETURN(tEncodeMqDataRspCommon(pEncoder, pRsp));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pRsp->sleepTime));
  TAOS_CHECK_RETURN(tEncodeI8(pEncoder, pRsp->timeout));
  return tEncodeMqExtSchemas(pEncoder, pRsp);
}

int32_t tDecodeMqDataRspCommon(SDecoder *pDecoder, SMqDataRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSTqOffsetVal(pDecoder, &pRsp->reqOffset));
  TAOS_CHECK_EXIT(tDecodeSTqOffsetVal(pDecoder, &pRsp->rspOffset));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->blockNum));

  if (pRsp->blockNum != 0) {
    if ((pRsp->blockData = taosArrayInit(pRsp->blockNum, sizeof(void *))) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    if ((pRsp->blockDataLen = taosArrayInit(pRsp->blockNum, sizeof(int32_t))) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->withTbName));
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->withSchema));
    if (pRsp->withTbName) {
      if ((pRsp->blockTbName = taosArrayInit(pRsp->blockNum, sizeof(void *))) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
    if (pRsp->withSchema) {
      if ((pRsp->blockSchema = taosArrayInit(pRsp->blockNum, sizeof(void *))) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }

    for (int32_t i = 0; i < pRsp->blockNum; i++) {
      void    *data = NULL;
      uint32_t bLen = 0;
      TAOS_CHECK_EXIT(tDecodeBinary(pDecoder, (uint8_t **)&data, &bLen));
      if (taosArrayPush(pRsp->blockData, &data) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      pRsp->blockDataElementFree = false;

      int32_t len = bLen;
      if (taosArrayPush(pRsp->blockDataLen, &len) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }

      if (pRsp->withSchema) {
        SSchemaWrapper *pSW = (SSchemaWrapper *)taosMemoryCalloc(1, sizeof(SSchemaWrapper));
        if (pSW == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
        if ((code = tDecodeSSchemaWrapper(pDecoder, pSW))) {
          taosMemoryFree(pSW);
          goto _exit;
        }

        if (taosArrayPush(pRsp->blockSchema, &pSW) == NULL) {
          taosMemoryFree(pSW);
          TAOS_CHECK_EXIT(terrno);
        }
      }

      if (pRsp->withTbName) {
        char *tbName;
        TAOS_CHECK_EXIT(tDecodeCStrAlloc(pDecoder, &tbName));
        if (taosArrayPush(pRsp->blockTbName, &tbName) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }

_exit:
  return code;
}

static int32_t tDecodeMqExtSchemas(SDecoder *dec, SMqDataRsp *rsp) {
  if (tDecodeIsEnd(dec)) return 0;
  if (!rsp->withSchema || rsp->blockNum <= 0) {
    TAOS_RETURN(TSDB_CODE_INVALID_MSG);
  }
  rsp->blockExtSchemas = taosArrayInit_s(sizeof(SExtSchema *), rsp->blockNum);
  if (!rsp->blockExtSchemas) {
    TAOS_RETURN(TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY));
  }
  for (int32_t i = 0; i < rsp->blockNum; ++i) {
    SSchemaWrapper *schema = taosArrayGetP(rsp->blockSchema, i);
    if (!schema || schema->nCols <= 0 || schema->nCols > TSDB_MAX_COLUMNS) {
      TAOS_RETURN(TSDB_CODE_INVALID_MSG);
    }
    SExtSchema **ext = taosArrayGet(rsp->blockExtSchemas, i);
    TAOS_CHECK_RETURN(tDecodeSExtSchemasAlloc(dec, ext, schema->nCols));
    for (int32_t j = 0; j < schema->nCols; ++j) {
      if (IS_TIMESTAMP_TYPE(schema->pSchema[j].type) &&
          (uint32_t)(*ext)[j].typeMod > TSDB_TIME_PRECISION_NANO) {
        TAOS_RETURN(TSDB_CODE_INVALID_MSG);
      }
    }
  }
  return 0;
}

int32_t tDecodeMqDataRsp(SDecoder *pDecoder, SMqDataRsp *pRsp) {
  TAOS_CHECK_RETURN(tDecodeMqDataRspCommon(pDecoder, pRsp));
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pRsp->sleepTime));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, (int8_t *)(&pRsp->timeout)));
  }
  return tDecodeMqExtSchemas(pDecoder, pRsp);
}

int32_t tDecodeMqRawDataRsp(SDecoder *pDecoder, SMqDataRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSTqOffsetVal(pDecoder, &pRsp->reqOffset));
  TAOS_CHECK_EXIT(tDecodeSTqOffsetVal(pDecoder, &pRsp->rspOffset));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->blockNum));
_exit:
  return code;
}

static void tDeleteMqDataRspCommon(SMqDataRsp *pRsp) {
  taosArrayDestroy(pRsp->blockDataLen);
  pRsp->blockDataLen = NULL;
  if (pRsp->blockDataElementFree) {
    taosArrayDestroyP(pRsp->blockData, NULL);
  } else {
    taosArrayDestroy(pRsp->blockData);
  }
  pRsp->blockData = NULL;
  taosArrayDestroyP(pRsp->blockSchema, (FDelete)tDeleteSchemaWrapper);
  pRsp->blockSchema = NULL;
  taosArrayDestroyP(pRsp->blockExtSchemas, NULL);
  pRsp->blockExtSchemas = NULL;
  taosArrayDestroyP(pRsp->blockTbName, NULL);
  pRsp->blockTbName = NULL;
  tOffsetDestroy(&pRsp->reqOffset);
  tOffsetDestroy(&pRsp->rspOffset);
  taosMemoryFreeClear(pRsp->data);
}

void tDeleteMqDataRsp(SMqDataRsp *rsp) { tDeleteMqDataRspCommon(rsp); }

int32_t tEncodeSTaosxRsp(SEncoder *pEncoder, const SMqDataRsp *pRsp) {
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_EXIT(tEncodeMqDataRspCommon(pEncoder, pRsp));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->createTableNum));
  if (pRsp->createTableNum) {
    for (int32_t i = 0; i < pRsp->createTableNum; i++) {
      void   *createTableReq = taosArrayGetP(pRsp->createTableReq, i);
      int32_t createTableLen = *(int32_t *)taosArrayGet(pRsp->createTableLen, i);
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, createTableReq, createTableLen));
    }
  }

  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRsp->timeout));
  TAOS_CHECK_EXIT(tEncodeMqExtSchemas(pEncoder, pRsp));

_exit:
  return code;
}

int32_t tDecodeSTaosxRsp(SDecoder *pDecoder, SMqDataRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeMqDataRspCommon(pDecoder, pRsp));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->createTableNum));
  if (pRsp->createTableNum) {
    if ((pRsp->createTableLen = taosArrayInit(pRsp->createTableNum, sizeof(int32_t))) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    if ((pRsp->createTableReq = taosArrayInit(pRsp->createTableNum, sizeof(void *))) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < pRsp->createTableNum; i++) {
      void    *pCreate = NULL;
      uint64_t len = 0;
      TAOS_CHECK_EXIT(tDecodeBinaryAlloc(pDecoder, &pCreate, &len));
      int32_t l = (int32_t)len;
      if (taosArrayPush(pRsp->createTableLen, &l) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      if (taosArrayPush(pRsp->createTableReq, &pCreate) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_RETURN(tDecodeI8(pDecoder, (int8_t *)(&pRsp->timeout)));
  }
  TAOS_CHECK_EXIT(tDecodeMqExtSchemas(pDecoder, pRsp));
_exit:
  return code;
}

void tDeleteSTaosxRsp(SMqDataRsp *pRsp) {
  tDeleteMqDataRspCommon(pRsp);

  taosArrayDestroy(pRsp->createTableLen);
  pRsp->createTableLen = NULL;
  taosArrayDestroyP(pRsp->createTableReq, NULL);
  pRsp->createTableReq = NULL;
}

void tDeleteMqRawDataRsp(SMqDataRsp *pRsp) {
  tOffsetDestroy(&pRsp->reqOffset);
  tOffsetDestroy(&pRsp->rspOffset);
  if (pRsp->rawData != NULL) {
    taosMemoryFree(POINTER_SHIFT(pRsp->rawData, -sizeof(SMqRspHead)));
  }
}

int32_t tEncodeSSingleDeleteReq(SEncoder *pEncoder, const SSingleDeleteReq *pReq) {
  TAOS_CHECK_RETURN(tEncodeCStr(pEncoder, pReq->tbname));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pReq->startTs));
  TAOS_CHECK_RETURN(tEncodeI64(pEncoder, pReq->endTs));
  return 0;
}

int32_t tDecodeSSingleDeleteReq(SDecoder *pDecoder, SSingleDeleteReq *pReq) {
  TAOS_CHECK_RETURN(tDecodeCStrTo(pDecoder, pReq->tbname));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pReq->startTs));
  TAOS_CHECK_RETURN(tDecodeI64(pDecoder, &pReq->endTs));
  return 0;
}

int32_t tEncodeSBatchDeleteReq(SEncoder *pEncoder, const SBatchDeleteReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->suid));
  int32_t sz = taosArrayGetSize(pReq->deleteReqs);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, sz));
  for (int32_t i = 0; i < sz; i++) {
    SSingleDeleteReq *pOneReq = taosArrayGet(pReq->deleteReqs, i);
    TAOS_CHECK_EXIT(tEncodeSSingleDeleteReq(pEncoder, pOneReq));
  }
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pReq->ctimeMs));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pReq->level));
_exit:
  return code;
}

static int32_t tDecodeSBatchDeleteReqCommon(SDecoder *pDecoder, SBatchDeleteReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->suid));
  int32_t sz;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &sz));
  pReq->deleteReqs = taosArrayInit(0, sizeof(SSingleDeleteReq));
  if (pReq->deleteReqs == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < sz; i++) {
    SSingleDeleteReq deleteReq;
    TAOS_CHECK_EXIT(tDecodeSSingleDeleteReq(pDecoder, &deleteReq));
    if (taosArrayPush(pReq->deleteReqs, &deleteReq) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
_exit:
  return code;
}

int32_t tDecodeSBatchDeleteReq(SDecoder *pDecoder, SBatchDeleteReq *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSBatchDeleteReqCommon(pDecoder, pReq));

  pReq->ctimeMs = 0;
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->ctimeMs));
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pReq->level));
  }

_exit:
  return code;
}

int32_t tDecodeSBatchDeleteReqSetCtime(SDecoder *pDecoder, SBatchDeleteReq *pReq, int64_t ctimeMs) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSBatchDeleteReqCommon(pDecoder, pReq));

  pReq->ctimeMs = 0;
  if (!tDecodeIsEnd(pDecoder)) {
    if (pDecoder->pos + (uint32_t)sizeof(int64_t) > pDecoder->size) {
      TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
    }
    *(int64_t *)(pDecoder->data + pDecoder->pos) = ctimeMs;
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pReq->ctimeMs));
  }

_exit:
  return code;
}
int32_t transformRawSSubmitTbData(void *data, int64_t suid, int64_t uid, int32_t sver) {
  int32_t  code = 0;
  int32_t  lino = 0;
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (uint8_t *)POINTER_SHIFT(data, INT_BYTES), *(uint32_t *)data);

  int32_t flags = 0;
  TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &flags));
  flags |= TD_REQ_FROM_TAOX;
  flags &= ~SUBMIT_REQ_AUTO_CREATE_TABLE;

  SEncoder encoder = {0};
  tEncoderInit(&encoder, (uint8_t *)POINTER_SHIFT(data, INT_BYTES), *(uint32_t *)data);
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, flags));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, suid));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, uid));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, sver));

  if (!(flags & SUBMIT_REQ_COLUMN_DATA_FORMAT)) {
    int64_t dummy64;
    int32_t dummy32;
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &dummy64));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &dummy64));
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &dummy32));
    uint64_t nRow;
    TAOS_CHECK_EXIT(tDecodeU64v(&decoder, &nRow));

    for (int32_t iRow = 0; iRow < nRow; ++iRow) {
      SRow *pRow = (SRow *)(decoder.data + decoder.pos);
      decoder.pos += pRow->len;
      pRow->sver = sver;
    }
  }

_exit:
  tEncoderClear(&encoder);
  tDecoderClear(&decoder);
  return code;
}

static int32_t tPreCheckSubmitTbData(const SSubmitTbData *pSubmitData, int8_t *hasBlob) {
  int32_t code = 0;
  int32_t line = 0;
  if (tBlobSetSize(pSubmitData->pBlobSet) > 0) {
    *hasBlob = 1;
    return code;
  }
  return 0;
}
static int32_t tEncodeSSubmitTbData(SEncoder *pCoder, const SSubmitTbData *pSubmitTbData) {
  int32_t code = 0;
  int32_t lino;
  int8_t  hasBlob = 0;

  int32_t count = 0;
  TAOS_CHECK_EXIT(tPreCheckSubmitTbData(pSubmitTbData, &hasBlob));

  TAOS_CHECK_EXIT(tStartEncode(pCoder));

  int32_t flags = pSubmitTbData->flags | ((SUBMIT_REQUEST_VERSION) << 8);

  if (hasBlob) {
    flags |= SUBMIT_REQ_WITH_BLOB;
  }
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, flags));

  // auto create table
  if (pSubmitTbData->flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
    if (!(pSubmitTbData->pCreateTbReq)) {
      uError("auto create table but request is NULL");
      return TSDB_CODE_INVALID_MSG;
    }
    TAOS_CHECK_EXIT(tEncodeSVCreateTbReq(pCoder, pSubmitTbData->pCreateTbReq));
  }

  // submit data
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pSubmitTbData->suid));
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pSubmitTbData->uid));
  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pSubmitTbData->sver));

  if (pSubmitTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
    uint64_t  nColData = TARRAY_SIZE(pSubmitTbData->aCol);
    SColData *aColData = (SColData *)TARRAY_DATA(pSubmitTbData->aCol);

    uTrace("encode %d row data", (int32_t)(nColData));
    TAOS_CHECK_EXIT(tEncodeU64v(pCoder, nColData));

    for (uint64_t i = 0; i < nColData; i++) {
      if (IS_STR_DATA_BLOB(aColData[i].type)) {
        count = aColData[i].numOfNull + aColData[i].numOfValue + aColData[i].numOfNone;
      }
      TAOS_CHECK_EXIT(tEncodeColData(SUBMIT_REQUEST_VERSION, pCoder, &aColData[i]));
    }

  } else {
    uTrace("encode %d row data", (int32_t)(TARRAY_SIZE(pSubmitTbData->aRowP)));
    TAOS_CHECK_EXIT(tEncodeU64v(pCoder, TARRAY_SIZE(pSubmitTbData->aRowP)));

    SRow **rows = (SRow **)TARRAY_DATA(pSubmitTbData->aRowP);
    for (int32_t iRow = 0; iRow < TARRAY_SIZE(pSubmitTbData->aRowP); ++iRow) {
      TAOS_CHECK_EXIT(tEncodeRow(pCoder, rows[iRow]));
    }
    count = TARRAY_SIZE(pSubmitTbData->aRowP);
  }
  TAOS_CHECK_EXIT(tEncodeI64(pCoder, pSubmitTbData->ctimeMs));

  if (hasBlob) {
    TAOS_CHECK_EXIT(tEncodeBlobSet(pCoder, pSubmitTbData->pBlobSet));
    if (tBlobSetSize(pSubmitTbData->pBlobSet) != count) {
      uError("blob set size %d does not match row size %d", tBlobSetSize(pSubmitTbData->pBlobSet), count);
      return TSDB_CODE_INVALID_MSG;
    }
  }

  tEndEncode(pCoder);
_exit:
  return code;
}

static int32_t tDecodeSSubmitTbData(SDecoder *pCoder, SSubmitTbData *pSubmitTbData, void *rawData) {
  int32_t code = 0;
  int32_t lino;
  int32_t flags;
  uint8_t version;

  int8_t   hasBlob = 0;
  uint8_t *dataStart = pCoder->data + pCoder->pos;
  uint32_t posAfterCreate = 0;

  // Set before the first exit path: a decoded row is a plain heap allocation, the arena only ever
  // belongs to a locally built request. tDestroySubmitTbData relies on this to release the arena.
  pSubmitTbData->pRowArena = NULL;

  TAOS_CHECK_EXIT(tStartDecode(pCoder));
  uint32_t pos = pCoder->pos;
  TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &flags));
  uint32_t flagsLen = pCoder->pos - pos;

  if (flags & SUBMIT_REQ_WITH_BLOB) {
    hasBlob = 1;
  }
  pSubmitTbData->flags = flags & 0xff;
  version = (flags >> 8) & 0xff;

  if (pSubmitTbData->flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
    pSubmitTbData->pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
    if (pSubmitTbData->pCreateTbReq == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    TAOS_CHECK_EXIT(tDecodeSVCreateTbReq(pCoder, pSubmitTbData->pCreateTbReq));
    posAfterCreate = pCoder->pos;
  }

  // submit data
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSubmitTbData->suid));
  TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSubmitTbData->uid));
  TAOS_CHECK_EXIT(tDecodeI32v(pCoder, &pSubmitTbData->sver));

  if (pSubmitTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
    uint64_t nColData = 0;

    TAOS_CHECK_EXIT(tDecodeU64v(pCoder, &nColData));

    pSubmitTbData->aCol = taosArrayInit(nColData, sizeof(SColData));
    if (pSubmitTbData->aCol == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t i = 0; i < nColData; ++i) {
      TAOS_CHECK_EXIT(tDecodeColData(version, pCoder, taosArrayReserve(pSubmitTbData->aCol, 1), false));
    }
  } else {
    uint64_t nRow = 0;
    TAOS_CHECK_EXIT(tDecodeU64v(pCoder, &nRow));

    uTrace("decode %d row data", (int32_t)nRow);
    pSubmitTbData->aRowP = taosArrayInit(nRow, sizeof(SRow *));
    if (pSubmitTbData->aRowP == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t iRow = 0; iRow < nRow; ++iRow) {
      SRow **ppRow = taosArrayReserve(pSubmitTbData->aRowP, 1);
      if (ppRow == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }

      TAOS_CHECK_EXIT(tDecodeRow(pCoder, ppRow));
    }
    uTrace("decode row data size %d", (int32_t)(TARRAY_SIZE(pSubmitTbData->aRowP)));
  }

  pSubmitTbData->ctimeMs = 0;
  if (!tDecodeIsEnd(pCoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(pCoder, &pSubmitTbData->ctimeMs));
  }

  if (!tDecodeIsEnd(pCoder) && hasBlob) {
    TAOS_CHECK_EXIT(tDecodeBlobSet(pCoder, &pSubmitTbData->pBlobSet));
  }

  if (rawData != NULL) {
    if (pSubmitTbData->flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
      // tStartDecode rebases data past the length prefix. Use the saved frame
      // start so the relocated header is expressed as a forward offset.
      uint8_t *raw = dataStart + (posAfterCreate - flagsLen);
      TAOS_MEMCPY(raw, dataStart, INT_BYTES + flagsLen);
      *(int32_t *)raw = pCoder->pos - posAfterCreate + flagsLen;
      *(void **)rawData = raw;
    } else {
      *(void **)rawData = dataStart;
    }
  }
  tEndDecode(pCoder);

_exit:
  return code;
}

int32_t tEncodeSubmitReq(SEncoder *pCoder, const SSubmitReq2 *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pCoder));
  TAOS_CHECK_EXIT(tEncodeU64v(pCoder, taosArrayGetSize(pReq->aSubmitTbData)));
  if (pReq->raw) {
    for (uint64_t i = 0; i < taosArrayGetSize(pReq->aSubmitTbData); i++) {
      void *data = taosArrayGetP(pReq->aSubmitTbData, i);
      if (pCoder->data != NULL) {
        TAOS_MEMCPY(pCoder->data + pCoder->pos, data, *(uint32_t *)data + INT_BYTES);
      }
      pCoder->pos += *(uint32_t *)data + INT_BYTES;
    }
  } else {
    for (uint64_t i = 0; i < taosArrayGetSize(pReq->aSubmitTbData); i++) {
      SSubmitTbData *pSubmitTbData = taosArrayGet(pReq->aSubmitTbData, i);
      if ((pSubmitTbData->flags & SUBMIT_REQ_AUTO_CREATE_TABLE) && pSubmitTbData->pCreateTbReq == NULL) {
        pSubmitTbData->flags &= ~SUBMIT_REQ_AUTO_CREATE_TABLE;
      }
      TAOS_CHECK_EXIT(tEncodeSSubmitTbData(pCoder, pSubmitTbData));
    }
  }

  tEndEncode(pCoder);
_exit:
  return code;
}

// GCC 11 -O3 also diagnoses the header rewrite after inlining
// tDecodeSSubmitTbData here; its statement-level pragma is insufficient.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wstringop-overflow"
int32_t tDecodeSubmitReq(SDecoder *pCoder, SSubmitReq2 *pReq, SArray *rawList) {
  int32_t code = 0;

  memset(pReq, 0, sizeof(*pReq));

  // decode
  if (tStartDecode(pCoder) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  uint64_t nSubmitTbData;
  if (tDecodeU64v(pCoder, &nSubmitTbData) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  pReq->aSubmitTbData = taosArrayInit(nSubmitTbData, sizeof(SSubmitTbData));
  if (pReq->aSubmitTbData == NULL) {
    code = terrno;
    goto _exit;
  }

  for (uint64_t i = 0; i < nSubmitTbData; i++) {
    SSubmitTbData *data = taosArrayReserve(pReq->aSubmitTbData, 1);
    if (tDecodeSSubmitTbData(pCoder, data, rawList != NULL ? taosArrayReserve(rawList, 1) : NULL) < 0) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
  }

  tEndDecode(pCoder);

_exit:
  return code;
}

#pragma GCC diagnostic pop

void tDestroySubmitTbData(SSubmitTbData *pTbData, int32_t flag) {
  if (NULL == pTbData) {
    return;
  }

  if (flag == TSDB_MSG_FLG_ENCODE || flag == TSDB_MSG_FLG_CMPT) {
    if (pTbData->pCreateTbReq) {
      tdDestroySVCreateTbReq(pTbData->pCreateTbReq);
      taosMemoryFreeClear(pTbData->pCreateTbReq);
    }

    if (pTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
      if (pTbData->aCol) {
        int32_t   nColData = TARRAY_SIZE(pTbData->aCol);
        SColData *aColData = (SColData *)TARRAY_DATA(pTbData->aCol);

        for (int32_t i = 0; i < nColData; ++i) {
          tColDataDestroy(&aColData[i]);
        }
        taosArrayDestroy(pTbData->aCol);
        pTbData->aCol = NULL;
      }
    } else if (pTbData->aRowP) {
      int32_t nRow = TARRAY_SIZE(pTbData->aRowP);
      SRow  **rows = (SRow **)TARRAY_DATA(pTbData->aRowP);

      // Rows carved out of the arena are not individual allocations, release them all at once.
      if (pTbData->pRowArena == NULL) {
        for (int32_t i = 0; i < nRow; ++i) {
          tRowDestroy(rows[i]);
          rows[i] = NULL;
        }
      }
      taosArrayDestroy(pTbData->aRowP);
      pTbData->aRowP = NULL;
    }
    if (!(pTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) && pTbData->aCol) {
      int32_t nRow = TARRAY_SIZE(pTbData->aCol);
      SRow  **rows = (SRow **)TARRAY_DATA(pTbData->aCol);

      for (int32_t i = 0; i < nRow; ++i) {
        if (rows[i]) {
          tRowDestroy(rows[i]);
          rows[i] = NULL;
        }
      }
      taosArrayDestroy(pTbData->aCol);
      pTbData->aCol = NULL;
    }
  } else if (flag == TSDB_MSG_FLG_DECODE) {
    if (pTbData->pCreateTbReq) {
      tdDestroySVCreateTbReq(pTbData->pCreateTbReq);
      taosMemoryFreeClear(pTbData->pCreateTbReq);
    }

    if (pTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
      taosArrayDestroy(pTbData->aCol);
      pTbData->aCol = NULL;
    } else {
      taosArrayDestroy(pTbData->aRowP);
      pTbData->aRowP = NULL;
    }
  }

  if (pTbData->pBlobSet) {
    tBlobSetDestroy(pTbData->pBlobSet);
    pTbData->pBlobSet = NULL;
  }
  if (pTbData->pRowArena) {
    taosMemArenaDestroy(pTbData->pRowArena);
    pTbData->pRowArena = NULL;
  }
  pTbData->aRowP = NULL;
}

void tDestroySubmitReq(SSubmitReq2 *pReq, int32_t flag) {
  if (pReq->aSubmitTbData == NULL) return;

  if (!pReq->raw) {
    int32_t        nSubmitTbData = TARRAY_SIZE(pReq->aSubmitTbData);
    SSubmitTbData *aSubmitTbData = (SSubmitTbData *)TARRAY_DATA(pReq->aSubmitTbData);

    for (int32_t i = 0; i < nSubmitTbData; i++) {
      tDestroySubmitTbData(&aSubmitTbData[i], flag);
    }
  }

  taosArrayDestroy(pReq->aSubmitTbData);
  pReq->aSubmitTbData = NULL;

  if (pReq->aSubmitBlobData != NULL) {
    int32_t nSubmitBlobData = TARRAY_SIZE(pReq->aSubmitBlobData);
    for (int32_t i = 0; i < nSubmitBlobData; i++) {
      SBlobSet *pBlobData = taosArrayGetP(pReq->aSubmitBlobData, i);
      tBlobSetDestroy(pBlobData);
    }
    taosArrayDestroy(pReq->aSubmitBlobData);
    pReq->aSubmitBlobData = NULL;
  }
}

int32_t tEncodeSSubmitRsp2(SEncoder *pCoder, const SSubmitRsp2 *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pCoder));

  TAOS_CHECK_EXIT(tEncodeI32v(pCoder, pRsp->affectedRows));

  TAOS_CHECK_EXIT(tEncodeU64v(pCoder, taosArrayGetSize(pRsp->aCreateTbRsp)));
  for (int32_t i = 0; i < taosArrayGetSize(pRsp->aCreateTbRsp); ++i) {
    TAOS_CHECK_EXIT(tEncodeSVCreateTbRsp(pCoder, taosArrayGet(pRsp->aCreateTbRsp, i)));
  }

  tEndEncode(pCoder);
_exit:
  return code;
}

int32_t tDecodeSSubmitRsp2(SDecoder *pCoder, SSubmitRsp2 *pRsp) {
  int32_t code = 0;

  memset(pRsp, 0, sizeof(SSubmitRsp2));

  // decode
  if (tStartDecode(pCoder) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  if (tDecodeI32v(pCoder, &pRsp->affectedRows) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  uint64_t nCreateTbRsp;
  if (tDecodeU64v(pCoder, &nCreateTbRsp) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  if (nCreateTbRsp) {
    pRsp->aCreateTbRsp = taosArrayInit(nCreateTbRsp, sizeof(SVCreateTbRsp));
    if (pRsp->aCreateTbRsp == NULL) {
      code = terrno;
      goto _exit;
    }

    for (int32_t i = 0; i < nCreateTbRsp; ++i) {
      SVCreateTbRsp *pCreateTbRsp = taosArrayReserve(pRsp->aCreateTbRsp, 1);
      if (tDecodeSVCreateTbRsp(pCoder, pCreateTbRsp) < 0) {
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
    }
  }

  tEndDecode(pCoder);

_exit:
  if (code) {
    if (pRsp->aCreateTbRsp) {
      taosArrayDestroyEx(pRsp->aCreateTbRsp, tFreeSVCreateTbRsp);
      pRsp->aCreateTbRsp = NULL;
    }
  }
  return code;
}

void tDestroySSubmitRsp2(SSubmitRsp2 *pRsp, int32_t flag) {
  if (NULL == pRsp) {
    return;
  }

  if (flag & TSDB_MSG_FLG_ENCODE) {
    if (pRsp->aCreateTbRsp) {
      int32_t        nCreateTbRsp = TARRAY_SIZE(pRsp->aCreateTbRsp);
      SVCreateTbRsp *aCreateTbRsp = TARRAY_DATA(pRsp->aCreateTbRsp);
      for (int32_t i = 0; i < nCreateTbRsp; ++i) {
        if (aCreateTbRsp[i].pMeta) {
          taosMemoryFree(aCreateTbRsp[i].pMeta->pSchemas);
          taosMemoryFree(aCreateTbRsp[i].pMeta->pSchemaExt);
          taosMemoryFree(aCreateTbRsp[i].pMeta->pColRefs);
          taosMemoryFree(aCreateTbRsp[i].pMeta->pTagRefs);
          taosMemoryFree(aCreateTbRsp[i].pMeta);
        }
      }
      taosArrayDestroy(pRsp->aCreateTbRsp);
    }
  } else if (flag & TSDB_MSG_FLG_DECODE) {
    if (pRsp->aCreateTbRsp) {
      int32_t        nCreateTbRsp = TARRAY_SIZE(pRsp->aCreateTbRsp);
      SVCreateTbRsp *aCreateTbRsp = TARRAY_DATA(pRsp->aCreateTbRsp);
      for (int32_t i = 0; i < nCreateTbRsp; ++i) {
        if (aCreateTbRsp[i].pMeta) {
          taosMemoryFreeClear(aCreateTbRsp[i].pMeta->pSchemas);
          taosMemoryFreeClear(aCreateTbRsp[i].pMeta->pSchemaExt);
          taosMemoryFreeClear(aCreateTbRsp[i].pMeta->pColRefs);
          taosMemoryFree(aCreateTbRsp[i].pMeta->pTagRefs);
          taosMemoryFreeClear(aCreateTbRsp[i].pMeta);
        }
      }
      taosArrayDestroy(pRsp->aCreateTbRsp);
    }
  }
}

int32_t tEncodeMqSubTopicEp(void **buf, const SMqSubTopicEp *pTopicEp) {
  int32_t tlen = 0;
  tlen += taosEncodeString(buf, pTopicEp->topic);
  tlen += taosEncodeString(buf, pTopicEp->db);
  int32_t sz = taosArrayGetSize(pTopicEp->vgs);
  tlen += taosEncodeFixedI32(buf, sz);
  for (int32_t i = 0; i < sz; i++) {
    SMqSubVgEp *pVgEp = (SMqSubVgEp *)taosArrayGet(pTopicEp->vgs, i);
    tlen += tEncodeSMqSubVgEp(buf, pVgEp);
  }
  return tlen;
}

// =============================================================================
// Bounded legacy-walker decoders for the TMQ ask-ep response (TDMT_MND_TMQ_ASK_EP_RSP).
// The mnode encodes this message with the pre-SDecoder legacy format, so the wire layout
// must stay unchanged; these decoders keep that format but check every string against its
// destination capacity and every count/field against the remaining payload length, so a
// malicious server cannot overflow the stack topic[]/db[] arrays or read past the received
// buffer (CWE-121).
// =============================================================================

// Decode a legacy u64 7-bit varint, bounded by the remaining payload length.
static void *tDecodeVarU64Bounded(const void *buf, int32_t *pLen, uint64_t *pVal) {
  const uint8_t *p = (const uint8_t *)buf;
  uint64_t       tval = 0;
  for (int32_t i = 0; i < 10; i++) {
    if (*pLen <= 0) {
      return NULL;
    }
    uint8_t byte = p[i];
    (*pLen)--;
    if (byte < ENCODE_LIMIT) {
      *pVal = tval | ((uint64_t)byte << (7 * i));
      return (void *)(p + i + 1);
    }
    if (i == 9) {
      // lengths/counts never legitimately use the 10th byte; bail out before the shift wraps
      return NULL;
    }
    tval |= ((uint64_t)(byte & (ENCODE_LIMIT - 1)) << (7 * i));
  }
  return NULL;
}

// Decode a legacy zigzag-encoded fixed-width int32, bounded by the remaining length.
static void *tDecodeFixedI32Bounded(const void *buf, int32_t *pLen, int32_t *pVal) {
  if (*pLen < (int32_t)sizeof(uint32_t)) {
    return NULL;
  }
  uint32_t tval = 0;
  if (IS_LITTLE_ENDIAN()) {
    memcpy(&tval, buf, sizeof(tval));
  } else {
    ((uint8_t *)&tval)[3] = ((const uint8_t *)buf)[0];
    ((uint8_t *)&tval)[2] = ((const uint8_t *)buf)[1];
    ((uint8_t *)&tval)[1] = ((const uint8_t *)buf)[2];
    ((uint8_t *)&tval)[0] = ((const uint8_t *)buf)[3];
  }
  *pLen -= (int32_t)sizeof(tval);
  *pVal = ZIGZAGD(int32_t, tval);
  return POINTER_SHIFT(buf, sizeof(tval));
}

// Decode a legacy zigzag-encoded fixed-width int64, bounded by the remaining length.
static void *tDecodeFixedI64Bounded(const void *buf, int32_t *pLen, int64_t *pVal) {
  if (*pLen < (int32_t)sizeof(uint64_t)) {
    return NULL;
  }
  uint64_t tval = 0;
  if (IS_LITTLE_ENDIAN()) {
    memcpy(&tval, buf, sizeof(tval));
  } else {
    ((uint8_t *)&tval)[7] = ((const uint8_t *)buf)[0];
    ((uint8_t *)&tval)[6] = ((const uint8_t *)buf)[1];
    ((uint8_t *)&tval)[5] = ((const uint8_t *)buf)[2];
    ((uint8_t *)&tval)[4] = ((const uint8_t *)buf)[3];
    ((uint8_t *)&tval)[3] = ((const uint8_t *)buf)[4];
    ((uint8_t *)&tval)[2] = ((const uint8_t *)buf)[5];
    ((uint8_t *)&tval)[1] = ((const uint8_t *)buf)[6];
    ((uint8_t *)&tval)[0] = ((const uint8_t *)buf)[7];
  }
  *pLen -= (int32_t)sizeof(tval);
  *pVal = ZIGZAGD(int64_t, tval);
  return POINTER_SHIFT(buf, sizeof(tval));
}

// Decode a legacy fixed-width int8, bounded by the remaining length.
static void *tDecodeFixedI8Bounded(const void *buf, int32_t *pLen, int8_t *pVal) {
  if (*pLen < (int32_t)sizeof(*pVal)) {
    return NULL;
  }
  memcpy(pVal, buf, sizeof(*pVal));
  *pLen -= (int32_t)sizeof(*pVal);
  return POINTER_SHIFT(buf, sizeof(*pVal));
}

// Decode a legacy fixed-width uint16, bounded by the remaining length.
static void *tDecodeFixedU16Bounded(const void *buf, int32_t *pLen, uint16_t *pVal) {
  if (*pLen < (int32_t)sizeof(*pVal)) {
    return NULL;
  }
  if (IS_LITTLE_ENDIAN()) {
    memcpy(pVal, buf, sizeof(*pVal));
  } else {
    ((uint8_t *)pVal)[1] = ((const uint8_t *)buf)[0];
    ((uint8_t *)pVal)[0] = ((const uint8_t *)buf)[1];
  }
  *pLen -= (int32_t)sizeof(*pVal);
  return POINTER_SHIFT(buf, sizeof(*pVal));
}

// Decode a legacy length-prefixed string into a fixed-size destination. The legacy encoding
// carries the string length (excluding the terminating NUL) followed by the raw bytes; a
// string that does not fit dstCap-1 bytes or exceeds the remaining payload is rejected
// without writing a single byte.
static void *tDecodeStringToBounded(const void *buf, int32_t *pLen, char *dst, int32_t dstCap) {
  uint64_t size = 0;
  buf = tDecodeVarU64Bounded(buf, pLen, &size);
  if (buf == NULL || size >= (uint64_t)dstCap || size > (uint64_t)*pLen) {
    return NULL;
  }
  memcpy(dst, buf, (size_t)size);
  dst[size] = '\0';
  *pLen -= (int32_t)size;
  return POINTER_SHIFT(buf, size);
}

void *tDecodeSMqSubVgEp(void *buf, int32_t *pLen, SMqSubVgEp *pVgEp) {
  buf = tDecodeFixedI32Bounded(buf, pLen, &pVgEp->vgId);
  if (buf == NULL) {
    return NULL;
  }
  buf = tDecodeFixedI64Bounded(buf, pLen, &pVgEp->offset);
  if (buf == NULL) {
    return NULL;
  }

  SEpSet *pEpSet = &pVgEp->epSet;
  buf = tDecodeFixedI8Bounded(buf, pLen, &pEpSet->inUse);
  if (buf == NULL) {
    return NULL;
  }
  buf = tDecodeFixedI8Bounded(buf, pLen, &pEpSet->numOfEps);
  if (buf == NULL) {
    return NULL;
  }
  if (pEpSet->numOfEps < 0 || pEpSet->numOfEps > TSDB_MAX_REPLICA || pEpSet->inUse < 0 ||
      (pEpSet->numOfEps > 0 && pEpSet->inUse > pEpSet->numOfEps)) {
    uDebug("TMQ ask-ep decode rejected invalid ep set, inUse:%d numOfEps:%d", pEpSet->inUse, pEpSet->numOfEps);
    return NULL;
  }
  if (pEpSet->inUse != 0 && (pEpSet->numOfEps == 0 || pEpSet->inUse == pEpSet->numOfEps)) {
    uDebug("TMQ ask-ep decode normalized ep set, inUse:%d numOfEps:%d", pEpSet->inUse, pEpSet->numOfEps);
    pEpSet->inUse = 0;
  }
  for (int32_t i = 0; i < TSDB_MAX_REPLICA; i++) {
    buf = tDecodeFixedU16Bounded(buf, pLen, &pEpSet->eps[i].port);
    if (buf == NULL) {
      return NULL;
    }
    buf = tDecodeStringToBounded(buf, pLen, pEpSet->eps[i].fqdn, TSDB_FQDN_LEN);
    if (buf == NULL) {
      return NULL;
    }
  }
  return buf;
}

void *tDecodeMqSubTopicEp(void *buf, int32_t *pLen, SMqSubTopicEp *pTopicEp) {
  buf = tDecodeStringToBounded(buf, pLen, pTopicEp->topic, TSDB_TOPIC_FNAME_LEN);
  if (buf == NULL) {
    goto _err;
  }
  buf = tDecodeStringToBounded(buf, pLen, pTopicEp->db, TSDB_DB_FNAME_LEN);
  if (buf == NULL) {
    goto _err;
  }

  int32_t sz = 0;
  buf = tDecodeFixedI32Bounded(buf, pLen, &sz);
  if (buf == NULL) {
    goto _err;
  }
  // every vgroup entry consumes at least a few bytes, so a count larger than the remaining
  // payload cannot be valid; reject it before allocating
  if (sz < 0 || sz > *pLen) {
    uDebug("TMQ ask-ep decode rejected invalid vgroup count:%d, remaining:%d bytes", sz, *pLen);
    goto _err;
  }

  pTopicEp->vgs = taosArrayInit(sz, sizeof(SMqSubVgEp));
  if (pTopicEp->vgs == NULL) {
    goto _err;
  }
  for (int32_t i = 0; i < sz; i++) {
    SMqSubVgEp vgEp = {0};
    buf = tDecodeSMqSubVgEp(buf, pLen, &vgEp);
    if (buf == NULL || taosArrayPush(pTopicEp->vgs, &vgEp) == NULL) {
      taosArrayDestroy(pTopicEp->vgs);
      pTopicEp->vgs = NULL;
      return NULL;
    }
  }
  return buf;

_err:
  uDebug("TMQ ask-ep decode failed for topic ep, remaining:%d bytes", *pLen);
  return NULL;
}

void tDeleteMqSubTopicEp(SMqSubTopicEp *pSubTopicEp) { taosArrayDestroy(pSubTopicEp->vgs); }

void *tDecodeSMqAskEpRsp(void *buf, int32_t bufLen, SMqAskEpRsp *pRsp) {
  int32_t len = bufLen;
  int32_t sz = 0;

  buf = tDecodeFixedI32Bounded(buf, &len, &sz);
  if (buf == NULL) {
    goto _err;
  }
  // reject a topic count that the remaining payload cannot possibly contain
  if (sz < 0 || sz > len) {
    uDebug("TMQ ask-ep decode rejected invalid topic count:%d, remaining:%d bytes", sz, len);
    goto _err;
  }

  pRsp->topics = taosArrayInit(sz, sizeof(SMqSubTopicEp));
  if (pRsp->topics == NULL) {
    goto _err;
  }
  for (int32_t i = 0; i < sz; i++) {
    SMqSubTopicEp topicEp = {0};
    buf = tDecodeMqSubTopicEp(buf, &len, &topicEp);
    if (buf == NULL) {
      tDeleteMqSubTopicEp(&topicEp);
      goto _err;
    }
    if (taosArrayPush(pRsp->topics, &topicEp) == NULL) {
      tDeleteMqSubTopicEp(&topicEp);
      goto _err;
    }
  }

  buf = tDecodeFixedI32Bounded(buf, &len, &pRsp->code);
  if (buf == NULL) {
    goto _err;
  }
  return buf;

_err:
  uDebug("TMQ ask-ep decode failed, remaining:%d bytes", len);
  return NULL;
}

int32_t tSerializeSCMCreateViewReq(void *buf, int32_t bufLen, const SCMCreateViewReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->fullname));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->querySql));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->sql));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->orReplace));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->precision));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numOfCols));
  for (int32_t i = 0; i < pReq->numOfCols; ++i) {
    SSchema *pSchema = &pReq->pSchema[i];
    TAOS_CHECK_EXIT(tEncodeSSchema(&encoder, pSchema));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCMCreateViewReq(void *buf, int32_t bufLen, SCMCreateViewReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->fullname));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->querySql, NULL));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->sql, NULL));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->orReplace));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->precision));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numOfCols));

  if (pReq->numOfCols > 0) {
    pReq->pSchema = taosMemoryCalloc(pReq->numOfCols, sizeof(SSchema));
    if (pReq->pSchema == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t i = 0; i < pReq->numOfCols; ++i) {
      SSchema *pSchema = pReq->pSchema + i;
      TAOS_CHECK_EXIT(tDecodeSSchema(&decoder, pSchema));
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    // Decoding can fail after earlier fields were allocated. Callers such as
    // mndProcessCreateViewReq() only free the request on the success path (inside
    // mndProcessCreateViewReqImpl), so release the partially decoded request here; otherwise a
    // malformed frame from an unauthenticated peer leaks every blob decoded before the failing
    // field.
    tFreeSCMCreateViewReq(pReq);
  }
  return code;
}

void tFreeSCMCreateViewReq(SCMCreateViewReq *pReq) {
  if (NULL == pReq) {
    return;
  }

  taosMemoryFreeClear(pReq->querySql);
  taosMemoryFreeClear(pReq->sql);
  taosMemoryFreeClear(pReq->pSchema);
}

int32_t tSerializeSCMDropViewReq(void *buf, int32_t bufLen, const SCMDropViewReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->fullname));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->sql));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->igNotExists));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCMDropViewReq(void *buf, int32_t bufLen, SCMDropViewReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->fullname));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->dbFName));
  TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->sql, NULL));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->igNotExists));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  if (code != 0) {
    // Same as tDeserializeSCMCreateViewReq: callers only free the request on success, so the
    // decoder releases the partially decoded request when it rejects a frame.
    tFreeSCMDropViewReq(pReq);
  }
  return code;
}
void tFreeSCMDropViewReq(SCMDropViewReq *pReq) {
  if (NULL == pReq) {
    return;
  }

  taosMemoryFree(pReq->sql);
}

int32_t tSerializeSViewMetaReq(void *buf, int32_t bufLen, const SViewMetaReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->fullname));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSViewMetaReq(void *buf, int32_t bufLen, SViewMetaReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->fullname, sizeof(pReq->fullname)));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

static int32_t tEncodeSViewMetaRsp(SEncoder *pEncoder, const SViewMetaRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRsp->name));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRsp->createUser));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pRsp->dbId));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pRsp->viewId));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pRsp->querySql));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRsp->precision));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pRsp->type));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->version));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pRsp->numOfCols));
  for (int32_t i = 0; i < pRsp->numOfCols; ++i) {
    SSchema *pSchema = &pRsp->pSchema[i];
    TAOS_CHECK_EXIT(tEncodeSSchema(pEncoder, pSchema));
  }
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pRsp->ownerId));

_exit:
  return code;
}

int32_t tSerializeSViewMetaRsp(void *buf, int32_t bufLen, const SViewMetaRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeSViewMetaRsp(&encoder, pRsp));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

static int32_t tDecodeSViewMetaRsp(SDecoder *pDecoder, SViewMetaRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRsp->name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pRsp->dbFName));
  TAOS_CHECK_EXIT(tDecodeCStrAlloc(pDecoder, &pRsp->createUser));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pRsp->dbId));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pRsp->viewId));
  TAOS_CHECK_EXIT(tDecodeCStrAlloc(pDecoder, &pRsp->querySql));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->precision));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pRsp->type));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->version));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pRsp->numOfCols));
  if (pRsp->numOfCols > 0) {
    pRsp->pSchema = taosMemoryCalloc(pRsp->numOfCols, sizeof(SSchema));
    if (pRsp->pSchema == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }

    for (int32_t i = 0; i < pRsp->numOfCols; ++i) {
      SSchema *pSchema = pRsp->pSchema + i;
      TAOS_CHECK_EXIT(tDecodeSSchema(pDecoder, pSchema));
    }
  }
  if (!tDecodeIsEnd(pDecoder)) {
    TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pRsp->ownerId));
  }

_exit:
  return code;
}

int32_t tDeserializeSViewMetaRsp(void *buf, int32_t bufLen, SViewMetaRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeSViewMetaRsp(&decoder, pRsp));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSViewMetaRsp(SViewMetaRsp *pRsp) {
  if (NULL == pRsp) {
    return;
  }

  taosMemoryFree(pRsp->createUser);
  taosMemoryFree(pRsp->querySql);
  taosMemoryFree(pRsp->pSchema);
}

int32_t tEncodeSMCreateViewRsp(SEncoder *pEncoder, const SMCreateViewRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartEncode(pEncoder));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, NULL != pRsp->pMeta ? 1 : 0));
  if (NULL != pRsp->pMeta) {
    TAOS_CHECK_EXIT(tEncodeSViewMetaRsp(pEncoder, pRsp->pMeta));
  }
  tEndEncode(pEncoder);

_exit:
  return code;
}

int32_t tDecodeSMCreateViewRsp(SDecoder *pDecoder, SMCreateViewRsp *pRsp) {
  int32_t hasMeta = 0;
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tStartDecode(pDecoder));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &hasMeta));
  if (hasMeta) {
    pRsp->pMeta = taosMemoryCalloc(1, sizeof(SViewMetaRsp));
    if (NULL == pRsp->pMeta) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeSViewMetaRsp(pDecoder, pRsp->pMeta));
  }
  tEndDecode(pDecoder);

_exit:
  if (code && NULL != pRsp->pMeta) {
    tFreeSViewMetaRsp(pRsp->pMeta);
    taosMemoryFreeClear(pRsp->pMeta);
  }
  return code;
}

void tFreeSMCreateViewRsp(SMCreateViewRsp *pRsp) {
  if (NULL == pRsp || NULL == pRsp->pMeta) {
    return;
  }

  tFreeSViewMetaRsp(pRsp->pMeta);
  taosMemoryFreeClear(pRsp->pMeta);
}

int32_t tSerializeSViewHbRsp(void *buf, int32_t bufLen, SViewHbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  int32_t numOfMeta = taosArrayGetSize(pRsp->pViewRsp);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfMeta));
  for (int32_t i = 0; i < numOfMeta; ++i) {
    SViewMetaRsp *pMetaRsp = taosArrayGetP(pRsp->pViewRsp, i);
    TAOS_CHECK_EXIT(tEncodeSViewMetaRsp(&encoder, pMetaRsp));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSViewHbRsp(void *buf, int32_t bufLen, SViewHbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));

  int32_t numOfMeta = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfMeta));
  pRsp->pViewRsp = taosArrayInit(numOfMeta, POINTER_BYTES);
  if (pRsp->pViewRsp == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }

  for (int32_t i = 0; i < numOfMeta; ++i) {
    SViewMetaRsp *metaRsp = taosMemoryCalloc(1, sizeof(SViewMetaRsp));
    if (NULL == metaRsp) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeSViewMetaRsp(&decoder, metaRsp));
    if (taosArrayPush(pRsp->pViewRsp, &metaRsp) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSViewHbRsp(SViewHbRsp *pRsp) {
  int32_t numOfMeta = taosArrayGetSize(pRsp->pViewRsp);
  for (int32_t i = 0; i < numOfMeta; ++i) {
    SViewMetaRsp *pMetaRsp = taosArrayGetP(pRsp->pViewRsp, i);
    tFreeSViewMetaRsp(pMetaRsp);
    taosMemoryFree(pMetaRsp);
  }

  taosArrayDestroy(pRsp->pViewRsp);
}

void setDefaultOptionsForField(SFieldWithOptions *field) {
  setColEncode(&field->compress, getDefaultEncode(field->type));
  setColCompress(&field->compress, getDefaultCompress(field->type));
  setColLevel(&field->compress, getDefaultLevel(field->type));
}

void setFieldWithOptions(SFieldWithOptions *fieldWithOptions, SField *field) {
  fieldWithOptions->bytes = field->bytes;
  fieldWithOptions->flags = field->flags;
  fieldWithOptions->type = field->type;
  tstrncpy(fieldWithOptions->name, field->name, TSDB_COL_NAME_LEN);
}
int32_t tSerializeTableTSMAInfoReq(void *buf, int32_t bufLen, const STableTSMAInfoReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->fetchingWithTsmaName));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeTableTSMAInfoReq(void *buf, int32_t bufLen, STableTSMAInfoReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  // name is a fixed-size array used as a NUL-terminated C string downstream (mndGetTSMA ->
  // sdbAcquire -> strlen), so the wire payload must carry its NUL terminator. wireLen == 0 is
  // rejected as well: for an empty encoding tDecodeBinary() yields a one-past-end pointer when
  // the field is last in the message (CWE-125).
  {
    char*    pStr = NULL;
    uint32_t wireLen = 0;
    TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t**)&pStr, &wireLen));
    if (wireLen == 0 || wireLen > sizeof(pReq->name) || pStr[wireLen - 1] != '\0') {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_MEMCPY(pReq->name, pStr, wireLen);
  }
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, (uint8_t *)&pReq->fetchingWithTsmaName));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeRsmaInfoReq(void *buf, int32_t bufLen, const SRsmaInfoReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->name));
  TAOS_CHECK_EXIT(tEncodeU8(&encoder, pReq->flags));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeRsmaInfoReq(void *buf, int32_t bufLen, SRsmaInfoReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->name));
  TAOS_CHECK_EXIT(tDecodeU8(&decoder, &pReq->flags));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

static int32_t tEncodeTableTSMAInfo(SEncoder *pEncoder, const STableTSMAInfo *pTsmaInfo) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTsmaInfo->name));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTsmaInfo->tsmaId));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTsmaInfo->tb));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTsmaInfo->dbFName));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTsmaInfo->suid));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTsmaInfo->destTbUid));
  TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pTsmaInfo->dbId));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pTsmaInfo->version));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTsmaInfo->targetTb));
  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTsmaInfo->targetDbFName));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTsmaInfo->interval));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pTsmaInfo->unit));

  int32_t size = pTsmaInfo->pFuncs ? pTsmaInfo->pFuncs->size : 0;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  for (int32_t i = 0; i < size; ++i) {
    STableTSMAFuncInfo *pFuncInfo = taosArrayGet(pTsmaInfo->pFuncs, i);
    TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pFuncInfo->funcId));
    TAOS_CHECK_EXIT(tEncodeI16(pEncoder, pFuncInfo->colId));
  }

  size = pTsmaInfo->pTags ? pTsmaInfo->pTags->size : 0;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  for (int32_t i = 0; i < size; ++i) {
    const SSchema *pSchema = taosArrayGet(pTsmaInfo->pTags, i);
    TAOS_CHECK_EXIT(tEncodeSSchema(pEncoder, pSchema));
  }
  size = pTsmaInfo->pUsedCols ? pTsmaInfo->pUsedCols->size : 0;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  for (int32_t i = 0; i < size; ++i) {
    const SSchema *pSchema = taosArrayGet(pTsmaInfo->pUsedCols, i);
    TAOS_CHECK_EXIT(tEncodeSSchema(pEncoder, pSchema));
  }

  TAOS_CHECK_EXIT(tEncodeCStr(pEncoder, pTsmaInfo->ast));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTsmaInfo->streamUid));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTsmaInfo->reqTs));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTsmaInfo->rspTs));
  TAOS_CHECK_EXIT(tEncodeI64(pEncoder, pTsmaInfo->delayDuration));
  TAOS_CHECK_EXIT(tEncodeI8(pEncoder, pTsmaInfo->fillHistoryFinished));
  size = pTsmaInfo->streamAddr ? 1 : 0;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  if (pTsmaInfo->streamAddr) {
    TAOS_CHECK_EXIT(tEncodeSStreamTaskAddr(pEncoder, pTsmaInfo->streamAddr));
  }

_exit:
  return code;
}

static int32_t tDecodeTableTSMAInfo(SDecoder *pDecoder, STableTSMAInfo *pTsmaInfo) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pTsmaInfo->name));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pTsmaInfo->tsmaId));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pTsmaInfo->tb));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pTsmaInfo->dbFName));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pTsmaInfo->suid));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pTsmaInfo->destTbUid));
  TAOS_CHECK_EXIT(tDecodeU64(pDecoder, &pTsmaInfo->dbId));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pTsmaInfo->version));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pTsmaInfo->targetTb));
  TAOS_CHECK_EXIT(tDecodeCStrTo(pDecoder, pTsmaInfo->targetDbFName));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTsmaInfo->interval));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, &pTsmaInfo->unit));
  int32_t size = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  if (size > 0) {
    pTsmaInfo->pFuncs = taosArrayInit(size, sizeof(STableTSMAFuncInfo));
    if (!pTsmaInfo->pFuncs) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < size; ++i) {
      STableTSMAFuncInfo funcInfo = {0};
      TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &funcInfo.funcId));
      TAOS_CHECK_EXIT(tDecodeI16(pDecoder, &funcInfo.colId));
      if (!taosArrayPush(pTsmaInfo->pFuncs, &funcInfo)) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  if (size > 0) {
    pTsmaInfo->pTags = taosArrayInit(size, sizeof(SSchema));
    if (!pTsmaInfo->pTags) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < size; ++i) {
      SSchema schema = {0};
      TAOS_CHECK_EXIT(tDecodeSSchema(pDecoder, &schema));
      if (taosArrayPush(pTsmaInfo->pTags, &schema) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  if (size > 0) {
    pTsmaInfo->pUsedCols = taosArrayInit(size, sizeof(SSchema));
    if (!pTsmaInfo->pUsedCols) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < size; ++i) {
      SSchema schema = {0};
      TAOS_CHECK_EXIT(tDecodeSSchema(pDecoder, &schema));
      if (taosArrayPush(pTsmaInfo->pUsedCols, &schema) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  TAOS_CHECK_EXIT(tDecodeCStrAlloc(pDecoder, &pTsmaInfo->ast));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTsmaInfo->streamUid));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTsmaInfo->reqTs));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTsmaInfo->rspTs));
  TAOS_CHECK_EXIT(tDecodeI64(pDecoder, &pTsmaInfo->delayDuration));
  TAOS_CHECK_EXIT(tDecodeI8(pDecoder, (int8_t *)&pTsmaInfo->fillHistoryFinished));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  if (size > 0) {
    pTsmaInfo->streamAddr = taosMemoryCalloc(1, sizeof(SStreamTaskAddr));
    if (!pTsmaInfo->streamAddr) {
      TAOS_CHECK_EXIT(terrno);
    }

    TAOS_CHECK_EXIT(tDecodeSStreamTaskAddr(pDecoder, pTsmaInfo->streamAddr));
  } else {
    pTsmaInfo->streamAddr = NULL;
  }

_exit:
  return code;
}

static int32_t tEncodeTableTSMAInfoRsp(SEncoder *pEncoder, const STableTSMAInfoRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  int32_t size = pRsp->pTsmas ? pRsp->pTsmas->size : 0;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  for (int32_t i = 0; i < size; ++i) {
    STableTSMAInfo *pInfo = taosArrayGetP(pRsp->pTsmas, i);
    TAOS_CHECK_EXIT(tEncodeTableTSMAInfo(pEncoder, pInfo));
  }
_exit:
  return code;
}

static int32_t tDecodeTableTSMAInfoRsp(SDecoder *pDecoder, STableTSMAInfoRsp *pRsp) {
  int32_t size = 0;
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  if (size <= 0) return 0;
  pRsp->pTsmas = taosArrayInit(size, POINTER_BYTES);
  if (!pRsp->pTsmas) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < size; ++i) {
    STableTSMAInfo *pTsma = taosMemoryCalloc(1, sizeof(STableTSMAInfo));
    if (!pTsma) {
      TAOS_CHECK_EXIT(terrno);
    }
    if (taosArrayPush(pRsp->pTsmas, &pTsma) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
    TAOS_CHECK_EXIT(tDecodeTableTSMAInfo(pDecoder, pTsma));
  }
_exit:
  return code;
}

int32_t tSerializeTableTSMAInfoRsp(void *buf, int32_t bufLen, const STableTSMAInfoRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeTableTSMAInfoRsp(&encoder, pRsp));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeTableTSMAInfoRsp(void *buf, int32_t bufLen, STableTSMAInfoRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeTableTSMAInfoRsp(&decoder, pRsp));

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeTableTSMAInfo(void *p) {
  STableTSMAInfo *pTsmaInfo = p;
  if (pTsmaInfo) {
    taosArrayDestroy(pTsmaInfo->pFuncs);
    taosArrayDestroy(pTsmaInfo->pTags);
    taosArrayDestroy(pTsmaInfo->pUsedCols);
    taosMemoryFree(pTsmaInfo->ast);
    if (pTsmaInfo->streamAddr) {
      taosMemoryFreeClear(pTsmaInfo->streamAddr);
    }
  }
}

void tFreeAndClearTableTSMAInfo(void *p) {
  STableTSMAInfo *pTsmaInfo = (STableTSMAInfo *)p;
  if (pTsmaInfo) {
    tFreeTableTSMAInfo(pTsmaInfo);
    taosMemoryFree(pTsmaInfo);
  }
}

void tFreeAndClearRefDbName(void *p) {
  char *dbName = (char *)p;
  if (dbName) {
    taosMemoryFree(dbName);
  }
}

int32_t tCloneTbTSMAInfo(STableTSMAInfo *pInfo, STableTSMAInfo **pRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == pInfo) {
    return TSDB_CODE_SUCCESS;
  }
  STableTSMAInfo *pRet = taosMemoryCalloc(1, sizeof(STableTSMAInfo));
  if (!pRet) return terrno;

  *pRet = *pInfo;
  if (pInfo->pFuncs) {
    pRet->pFuncs = taosArrayDup(pInfo->pFuncs, NULL);
    if (!pRet->pFuncs) code = terrno;
  }
  if (pInfo->pTags && code == TSDB_CODE_SUCCESS) {
    pRet->pTags = taosArrayDup(pInfo->pTags, NULL);
    if (!pRet->pTags) code = terrno;
  }
  if (pInfo->pUsedCols && code == TSDB_CODE_SUCCESS) {
    pRet->pUsedCols = taosArrayDup(pInfo->pUsedCols, NULL);
    if (!pRet->pUsedCols) code = terrno;
  }
  if (pInfo->ast && code == TSDB_CODE_SUCCESS) {
    pRet->ast = taosStrdup(pInfo->ast);
    if (!pRet->ast) code = terrno;
  }
  if (pInfo->streamAddr && code == TSDB_CODE_SUCCESS) {
    pRet->streamAddr = taosMemoryCalloc(1, sizeof(SStreamTaskAddr));
    if (!pRet->streamAddr) code = terrno;
    if (code == TSDB_CODE_SUCCESS) {
      memcpy(pRet->streamAddr, pInfo->streamAddr, sizeof(SStreamTaskAddr));
    }
  }
  if (code) {
    tFreeAndClearTableTSMAInfo(pRet);
    pRet = NULL;
  }
  *pRes = pRet;
  return code;
}

void tFreeTableTSMAInfoRsp(STableTSMAInfoRsp *pRsp) {
  if (pRsp && pRsp->pTsmas) {
    taosArrayDestroyP(pRsp->pTsmas, tFreeAndClearTableTSMAInfo);
  }
}

int32_t tEncodeSMDropTbReqOnSingleVg(SEncoder *pEncoder, const SMDropTbReqsOnSingleVg *pReq) {
  const SVgroupInfo *pVgInfo = &pReq->vgInfo;
  int32_t            code = 0;
  int32_t            lino;

  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pVgInfo->vgId));
  TAOS_CHECK_EXIT(tEncodeU32(pEncoder, pVgInfo->hashBegin));
  TAOS_CHECK_EXIT(tEncodeU32(pEncoder, pVgInfo->hashEnd));
  TAOS_CHECK_EXIT(tEncodeSEpSet(pEncoder, &pVgInfo->epSet));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, pVgInfo->numOfTable));
  int32_t size = pReq->pTbs ? pReq->pTbs->size : 0;
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  for (int32_t i = 0; i < size; ++i) {
    const SVDropTbReq *pInfo = taosArrayGet(pReq->pTbs, i);
    TAOS_CHECK_EXIT(tEncodeSVDropTbReq(pEncoder, pInfo));
  }
_exit:
  return code;
}

int32_t tDecodeSMDropTbReqOnSingleVg(SDecoder *pDecoder, SMDropTbReqsOnSingleVg *pReq) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->vgInfo.vgId));
  TAOS_CHECK_EXIT(tDecodeU32(pDecoder, &pReq->vgInfo.hashBegin));
  TAOS_CHECK_EXIT(tDecodeU32(pDecoder, &pReq->vgInfo.hashEnd));
  TAOS_CHECK_EXIT(tDecodeSEpSet(pDecoder, &pReq->vgInfo.epSet));
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &pReq->vgInfo.numOfTable));
  int32_t size = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  pReq->pTbs = taosArrayInit(size, sizeof(SVDropTbReq));
  if (!pReq->pTbs) {
    TAOS_CHECK_EXIT(terrno);
  }
  SVDropTbReq pTbReq = {0};
  for (int32_t i = 0; i < size; ++i) {
    TAOS_CHECK_EXIT(tDecodeSVDropTbReq(pDecoder, &pTbReq));
    if (taosArrayPush(pReq->pTbs, &pTbReq) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

_exit:
  return code;
}

void tFreeSMDropTbReqOnSingleVg(void *p) {
  SMDropTbReqsOnSingleVg *pReq = p;
  taosArrayDestroy(pReq->pTbs);
}

int32_t tSerializeSMDropTbsReq(void *buf, int32_t bufLen, const SMDropTbsReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  int32_t size = pReq->pVgReqs ? pReq->pVgReqs->size : 0;
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, size));
  for (int32_t i = 0; i < size; ++i) {
    SMDropTbReqsOnSingleVg *pVgReq = taosArrayGet(pReq->pVgReqs, i);
    TAOS_CHECK_EXIT(tEncodeSMDropTbReqOnSingleVg(&encoder, pVgReq));
  }
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMDropTbsReq(void *buf, int32_t bufLen, SMDropTbsReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;

  tDecoderInit(&decoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  int32_t size = 0;
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &size));
  pReq->pVgReqs = taosArrayInit(size, sizeof(SMDropTbReqsOnSingleVg));
  if (!pReq->pVgReqs) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < size; ++i) {
    SMDropTbReqsOnSingleVg vgReq = {0};
    TAOS_CHECK_EXIT(tDecodeSMDropTbReqOnSingleVg(&decoder, &vgReq));
    if (taosArrayPush(pReq->pVgReqs, &vgReq) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSMDropTbsReq(void *p) {
  SMDropTbsReq *pReq = p;
  taosArrayDestroyEx(pReq->pVgReqs, tFreeSMDropTbReqOnSingleVg);
}

int32_t tEncodeVFetchTtlExpiredTbsRsp(SEncoder *pCoder, const SVFetchTtlExpiredTbsRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeI32(pCoder, pRsp->vgId));
  int32_t size = pRsp->pExpiredTbs ? pRsp->pExpiredTbs->size : 0;
  TAOS_CHECK_EXIT(tEncodeI32(pCoder, size));
  for (int32_t i = 0; i < size; ++i) {
    TAOS_CHECK_EXIT(tEncodeSVDropTbReq(pCoder, taosArrayGet(pRsp->pExpiredTbs, i)));
  }

_exit:
  return code;
}

int32_t tDecodeVFetchTtlExpiredTbsRsp(SDecoder *pCoder, SVFetchTtlExpiredTbsRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &pRsp->vgId));
  int32_t size = 0;
  TAOS_CHECK_EXIT(tDecodeI32(pCoder, &size));
  if (size > 0) {
    pRsp->pExpiredTbs = taosArrayInit(size, sizeof(SVDropTbReq));
    if (!pRsp->pExpiredTbs) {
      TAOS_CHECK_EXIT(terrno);
    }
    SVDropTbReq tb = {0};
    for (int32_t i = 0; i < size; ++i) {
      TAOS_CHECK_EXIT(tDecodeSVDropTbReq(pCoder, &tb));
      if (taosArrayPush(pRsp->pExpiredTbs, &tb) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
_exit:
  return code;
}

void tFreeFetchTtlExpiredTbsRsp(void *p) {
  SVFetchTtlExpiredTbsRsp *pRsp = p;
  taosArrayDestroy(pRsp->pExpiredTbs);
}

int32_t tEncodeMqBatchMetaRsp(SEncoder *pEncoder, const SMqBatchMetaRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tEncodeSTqOffsetVal(pEncoder, &pRsp->rspOffset));

  int32_t size = taosArrayGetSize(pRsp->batchMetaReq);
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, size));
  if (size > 0) {
    for (int32_t i = 0; i < size; i++) {
      void   *pMetaReq = taosArrayGetP(pRsp->batchMetaReq, i);
      int32_t metaLen = *(int32_t *)taosArrayGet(pRsp->batchMetaLen, i);
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, pMetaReq, metaLen));
    }
  }

_exit:
  return code;
}

int32_t tDecodeMqBatchMetaRsp(SDecoder *pDecoder, SMqBatchMetaRsp *pRsp) {
  int32_t size = 0;
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeI32(pDecoder, &size));
  if (size > 0) {
    pRsp->batchMetaReq = taosArrayInit(size, POINTER_BYTES);
    if (!pRsp->batchMetaReq) {
      TAOS_CHECK_EXIT(terrno);
    }
    pRsp->batchMetaLen = taosArrayInit(size, sizeof(int32_t));
    if (!pRsp->batchMetaLen) {
      TAOS_CHECK_EXIT(terrno);
    }
    for (int32_t i = 0; i < size; i++) {
      void    *pCreate = NULL;
      uint64_t len = 0;
      TAOS_CHECK_EXIT(tDecodeBinaryAlloc(pDecoder, &pCreate, &len));
      int32_t l = (int32_t)len;
      if (taosArrayPush(pRsp->batchMetaReq, &pCreate) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
      if (taosArrayPush(pRsp->batchMetaLen, &l) == NULL) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }

_exit:
  return code;
}

int32_t tSemiDecodeMqBatchMetaRsp(SDecoder *pDecoder, SMqBatchMetaRsp *pRsp) {
  int32_t code = 0;
  int32_t lino;

  TAOS_CHECK_EXIT(tDecodeSTqOffsetVal(pDecoder, &pRsp->rspOffset));
  if (pDecoder->size < pDecoder->pos) {
    return TSDB_CODE_INVALID_PARA;
  }
  pRsp->metaBuffLen = TD_CODER_REMAIN_CAPACITY(pDecoder);
  pRsp->pMetaBuff = taosMemoryCalloc(1, pRsp->metaBuffLen);
  if (pRsp->pMetaBuff == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  memcpy(pRsp->pMetaBuff, TD_CODER_CURRENT(pDecoder), pRsp->metaBuffLen);

_exit:
  return code;
}

void tDeleteMqBatchMetaRsp(SMqBatchMetaRsp *pRsp) {
  taosMemoryFreeClear(pRsp->pMetaBuff);
  taosArrayDestroyP(pRsp->batchMetaReq, NULL);
  taosArrayDestroy(pRsp->batchMetaLen);
  pRsp->batchMetaReq = NULL;
  pRsp->batchMetaLen = NULL;
}

bool hasExtSchema(const SExtSchema *pExtSchema) { return pExtSchema->typeMod != 0; }

#ifdef USE_MOUNT
#include "libs/transport/trpc.h"

int32_t tSerializeSMountStbInfo(void *buf, int32_t bufLen, int32_t *pFLen, SMountStbInfo *pInfo) {
  SEncoder        encoder = {0};
  int32_t         code = 0, lino = 0;
  int32_t         flen = 0, qlen = 0;
  SMCreateStbReq *pReq = &pInfo->req;
  void           *qBuf = NULL;

  flen = tSerializeSMCreateStbReq(buf, bufLen, pReq);
  if (flen <= 0) {
    TAOS_RETURN(flen < 0 ? flen : TSDB_CODE_INTERNAL_ERROR);
  }
  if (pFLen) *pFLen = flen;

  if (buf) qBuf = POINTER_SHIFT(buf, flen);
  tEncoderInit(&encoder, qBuf, qBuf ? bufLen - flen : 0);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  for (int32_t i = 0; i < pReq->numOfColumns; ++i) {
    void *pColExt = taosArrayGet(pInfo->pColExts, i);
    TAOS_CHECK_EXIT(tEncodeI16v(&encoder, *(col_id_t *)pColExt));
  }
  for (int32_t i = 0; i < pReq->numOfTags; ++i) {
    void *pTagExt = taosArrayGet(pInfo->pTagExts, i);
    TAOS_CHECK_EXIT(tEncodeI16v(&encoder, *(col_id_t *)pTagExt));
  }
  tEndEncode(&encoder);
_exit:
  qlen = code ? code : encoder.pos;
  tEncoderClear(&encoder);
  return code ? code : (flen + qlen);
}

int32_t tDeserializeSMountStbInfo(void *buf, int32_t bufLen, int32_t flen, SMountStbInfo *pInfo) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;

  // flen is an attacker-controlled field inside the enclosing blob, and bufLen is the number of bytes
  // actually available after the 8-byte blob header. tSerializeSMountStbInfo() always produces
  // 0 < flen <= flen + qlen == bufLen, so reject anything outside that invariant before flen is used
  // as the inner decode window and as the offset of the colIds/tagIds part.
  if (flen <= 0 || flen > bufLen) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  void    *qBuf = POINTER_SHIFT(buf, flen);

  TAOS_CHECK_EXIT(tDeserializeSMCreateStbReq(buf, flen, &pInfo->req));

  tDecoderInit(&decoder, qBuf, bufLen - flen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  if ((pInfo->pColExts = taosArrayInit(pInfo->req.numOfColumns, sizeof(col_id_t))) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  if ((pInfo->pTagExts = taosArrayInit(pInfo->req.numOfTags, sizeof(col_id_t))) == NULL) {
    TAOS_CHECK_EXIT(terrno);
  }
  for (int32_t i = 0; i < pInfo->req.numOfColumns; ++i) {
    col_id_t colId = 0;
    TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &colId));
    if (taosArrayPush(pInfo->pColExts, &colId) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  for (int32_t i = 0; i < pInfo->req.numOfTags; ++i) {
    col_id_t colId = 0;
    TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &colId));
    if (taosArrayPush(pInfo->pTagExts, &colId) == NULL) {
      TAOS_CHECK_EXIT(terrno);
    }
  }
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSCreateMountReq(void *buf, int32_t bufLen, SCreateMountReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;

  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mountName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreExist));
  TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pReq->nMounts));
  for (int32_t i = 0; i < pReq->nMounts; ++i) {
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->dnodeIds[i]));
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mountPaths[i]));
  }
  ENCODESQL();

  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateMountReq(void *buf, int32_t bufLen, SCreateMountReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->mountName));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreExist));
  TAOS_CHECK_EXIT(tDecodeI16v(&decoder, &pReq->nMounts));
  // The handler logs *dnodeIds / mountPaths[0] right after decoding, before any privilege
  // check, so a frame with no mounts would make it dereference NULL. Legal clients always
  // send exactly one mount, hence anything <= 0 is malformed.
  if (pReq->nMounts <= 0) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  if (pReq->nMounts > 0) {
    TSDB_CHECK_NULL((pReq->dnodeIds = taosMemoryMalloc(pReq->nMounts * sizeof(int32_t))), code, lino, _exit, terrno);
    // calloc so a partially decoded frame leaves the remaining slots NULL for
    // tFreeSCreateMountReq(), which walks all nMounts entries.
    TSDB_CHECK_NULL((pReq->mountPaths = taosMemoryCalloc(pReq->nMounts, sizeof(char *))), code, lino, _exit, terrno);
    for (int32_t i = 0; i < pReq->nMounts; ++i) {
      TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->dnodeIds[i]));
      // The handler passes mountPaths[i] to %s; require the terminator to be inside the blob.
      TAOS_CHECK_EXIT(tDecodeCStrAllocChecked(&decoder, (void **)&pReq->mountPaths[i], NULL));
    }
  }
  DECODESQL();

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateMountReq(SCreateMountReq *pReq) {
  if (pReq) {
    taosMemoryFreeClear(pReq->dnodeIds);
    if (pReq->mountPaths) {
      for (int32_t i = 0; i < pReq->nMounts; ++i) {
        taosMemoryFreeClear(pReq->mountPaths[i]);
      }
      taosMemoryFreeClear(pReq->mountPaths);
    }
    FREESQL();
  }
}

int32_t tSerializeSDropMountReq(void *buf, int32_t bufLen, SDropMountReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mountName));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreNotExists));
  ENCODESQL();
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropMountReq(void *buf, int32_t bufLen, SDropMountReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->mountName));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreNotExists));
  DECODESQL();
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropMountReq(SDropMountReq *pReq) { FREESQL(); }

int32_t tSerializeSDropMountRsp(void *buf, int32_t bufLen, SDropMountRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->name));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->uid));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropMountRsp(void *buf, int32_t bufLen, SDropMountRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->name));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->uid));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSRetrieveMountPathReq(void *buf, int32_t bufLen, SRetrieveMountPathReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mountName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mountPath));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->mountUid));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreExist));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pReq->pVal, pReq->valLen));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSRetrieveMountPathReq(void *buf, int32_t bufLen, SRetrieveMountPathReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0, lino = 0;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->mountName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->mountPath));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->mountUid));
  TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreExist));
  TAOS_CHECK_EXIT(tDecodeBinary(&decoder, (uint8_t **)&pReq->pVal, &pReq->valLen));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMountInfo(void *buf, int32_t bufLen, SMountInfo *pInfo) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  tlen, nDb = 0, nVg = 0, nStb = 0;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pInfo->mountName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pInfo->mountPath));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pInfo->ignoreExist));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pInfo->mountUid));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pInfo->clusterId));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pInfo->dnodeId));
  TAOS_CHECK_EXIT(tEncodeBinary(&encoder, (const uint8_t *)pInfo->pVal, pInfo->valLen));
  nDb = taosArrayGetSize(pInfo->pDbs);
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, nDb));
  for (int32_t i = 0; i < nDb; ++i) {
    SMountDbInfo *pDbInfo = TARRAY_GET_ELEM(pInfo->pDbs, i);
    TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pDbInfo->dbName));
    TAOS_CHECK_EXIT(tEncodeU64v(&encoder, pDbInfo->dbId));
    nVg = taosArrayGetSize(pDbInfo->pVgs);
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, nVg));
    for (int32_t j = 0; j < nVg; ++j) {
      SMountVgInfo *pVgInfo = TARRAY_GET_ELEM(pDbInfo->pVgs, j);
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->diskPrimary));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->vgId));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->cacheLastSize));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->szPage));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->szCache));
      TAOS_CHECK_EXIT(tEncodeU64v(&encoder, pVgInfo->szBuf));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pVgInfo->cacheLast));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pVgInfo->standby));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pVgInfo->hashMethod));
      TAOS_CHECK_EXIT(tEncodeU32v(&encoder, pVgInfo->hashBegin));
      TAOS_CHECK_EXIT(tEncodeU32v(&encoder, pVgInfo->hashEnd));
      TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pVgInfo->hashPrefix));
      TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pVgInfo->hashSuffix));
      TAOS_CHECK_EXIT(tEncodeI16v(&encoder, pVgInfo->sttTrigger));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->replications));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pVgInfo->precision));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pVgInfo->compression));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pVgInfo->slLevel));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->daysPerFile));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->keep0));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->keep1));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->keep2));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->keepTimeOffset));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->minRows));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->maxRows));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->tsdbPageSize));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->ssChunkSize));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->ssKeepLocal));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder, pVgInfo->ssCompact));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->walFsyncPeriod));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->walRetentionPeriod));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->walRollPeriod));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->walRetentionSize));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->walSegSize));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->walLevel));
      TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pVgInfo->encryptAlgorithm));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->committed));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->commitID));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->commitTerm));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->numOfSTables));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->numOfCTables));
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pVgInfo->numOfNTables));
      TAOS_CHECK_EXIT(tEncodeU64v(&encoder, pVgInfo->dbId));
      TAOS_CHECK_EXIT(tEncodeU8(&encoder, pVgInfo->flags));
    }
    nStb = taosArrayGetSize(pDbInfo->pStbs);
    TAOS_CHECK_EXIT(tEncodeI32v(&encoder, nStb));
    for (int32_t k = 0; k < nStb; ++k) {
      void **pVal = TARRAY_GET_ELEM(pDbInfo->pStbs, k);
      TAOS_CHECK_EXIT(tEncodeBinary(&encoder, *(const uint8_t **)(pVal), **(int32_t **)pVal));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSMountInfo(SDecoder *decoder, SMountInfo *pInfo, bool extractStb) {
  int32_t code = 0, lino = 0;
  int32_t nDb = 0, nVg = 0, nStb = 0;

  TAOS_CHECK_EXIT(tStartDecode(decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(decoder, pInfo->mountName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(decoder, pInfo->mountPath));
  TAOS_CHECK_EXIT(tDecodeI8(decoder, &pInfo->ignoreExist));
  TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pInfo->mountUid));
  TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pInfo->clusterId));
  TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pInfo->dnodeId));
  TAOS_CHECK_EXIT(tDecodeBinary(decoder, (uint8_t **)&pInfo->pVal, &pInfo->valLen));
  if (pInfo->valLen != (uint32_t)sizeof(SRpcHandleInfo)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDecodeI32v(decoder, &nDb));
  if (nDb > 0) {
    TSDB_CHECK_NULL((pInfo->pDbs = taosArrayInit_s(sizeof(SMountDbInfo), nDb)), code, lino, _exit, terrno);
    for (int32_t i = 0; i < nDb; ++i) {
      SMountDbInfo *pDbInfo = TARRAY_GET_ELEM(pInfo->pDbs, i);
      TAOS_CHECK_EXIT(tDecodeCStrTo(decoder, pDbInfo->dbName));
      TAOS_CHECK_EXIT(tDecodeU64v(decoder, &pDbInfo->dbId));
      TAOS_CHECK_EXIT(tDecodeI32v(decoder, &nVg));
      if (nVg > 0) {
        TSDB_CHECK_NULL((pDbInfo->pVgs = taosArrayInit_s(sizeof(SMountVgInfo), nVg)), code, lino, _exit, terrno);
        for (int32_t j = 0; j < nVg; ++j) {
          SMountVgInfo *pVgInfo = TARRAY_GET_ELEM(pDbInfo->pVgs, j);
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->diskPrimary));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->vgId));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->cacheLastSize));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->szPage));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->szCache));
          TAOS_CHECK_EXIT(tDecodeU64v(decoder, &pVgInfo->szBuf));
          TAOS_CHECK_EXIT(tDecodeI8(decoder, &pVgInfo->cacheLast));
          TAOS_CHECK_EXIT(tDecodeI8(decoder, &pVgInfo->standby));
          TAOS_CHECK_EXIT(tDecodeI8(decoder, &pVgInfo->hashMethod));
          TAOS_CHECK_EXIT(tDecodeU32v(decoder, &pVgInfo->hashBegin));
          TAOS_CHECK_EXIT(tDecodeU32v(decoder, &pVgInfo->hashEnd));
          TAOS_CHECK_EXIT(tDecodeI16v(decoder, &pVgInfo->hashPrefix));
          TAOS_CHECK_EXIT(tDecodeI16v(decoder, &pVgInfo->hashSuffix));
          TAOS_CHECK_EXIT(tDecodeI16v(decoder, &pVgInfo->sttTrigger));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->replications));
          TAOS_CHECK_EXIT(tDecodeI8(decoder, &pVgInfo->precision));
          TAOS_CHECK_EXIT(tDecodeI8(decoder, &pVgInfo->compression));
          TAOS_CHECK_EXIT(tDecodeI8(decoder, &pVgInfo->slLevel));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->daysPerFile));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->keep0));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->keep1));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->keep2));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->keepTimeOffset));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->minRows));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->maxRows));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->tsdbPageSize));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->ssChunkSize));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->ssKeepLocal));
          TAOS_CHECK_EXIT(tDecodeI8(decoder, &pVgInfo->ssCompact));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->walFsyncPeriod));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->walRetentionPeriod));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->walRollPeriod));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->walRetentionSize));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->walSegSize));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->walLevel));
          TAOS_CHECK_EXIT(tDecodeI32v(decoder, &pVgInfo->encryptAlgorithm));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->committed));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->commitID));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->commitTerm));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->numOfSTables));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->numOfCTables));
          TAOS_CHECK_EXIT(tDecodeI64v(decoder, &pVgInfo->numOfNTables));
          TAOS_CHECK_EXIT(tDecodeU64v(decoder, &pVgInfo->dbId));
          TAOS_CHECK_EXIT(tDecodeU8(decoder, &pVgInfo->flags));
        }
      }
      TAOS_CHECK_EXIT(tDecodeI32v(decoder, &nStb));
      if (nStb > 0) {
        if (extractStb) {
          TSDB_CHECK_NULL((pDbInfo->pStbs = taosArrayInit_s(sizeof(SMountStbInfo), nStb)), code, lino, _exit, terrno);
          for (int32_t k = 0; k < nStb; ++k) {
            int32_t vlen = 0;
            void   *pVal = NULL;
            TAOS_CHECK_EXIT(tDecodeBinary(decoder, (uint8_t **)&pVal, &vlen));
            if (vlen < 8) {
              TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);  // totalLen(4) + 1stPartLen(4) + 1stPart(SMCreateStbReq) +
                                                       // 2ndPart(colIds and tagIds)
            }
            int32_t        flen = *(int32_t *)POINTER_SHIFT(pVal, 4);
            SMountStbInfo *pStbInfo = TARRAY_GET_ELEM(pDbInfo->pStbs, k);
            TAOS_CHECK_EXIT(tDeserializeSMountStbInfo(POINTER_SHIFT(pVal, 8), vlen - 8, flen, pStbInfo));
          }
        } else {
          TSDB_CHECK_NULL((pDbInfo->pStbs = taosArrayInit_s(sizeof(void *), nStb)), code, lino, _exit, terrno);
          for (int32_t k = 0; k < nStb; ++k) {
            int32_t vlen = 0;
            void   *pVal = NULL;
            TAOS_CHECK_EXIT(tDecodeBinary(decoder, (uint8_t **)&pVal, &vlen));
            if (vlen < 8) {
              TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);  // totalLen(4) + 1stPartLen(4) + 1stPart + 2ndPart
            }
            void *pStb = TARRAY_GET_ELEM(pDbInfo->pStbs, k);
            void *pNewVal = taosMemoryMalloc(vlen);
            if (pNewVal == NULL) {
              TAOS_CHECK_EXIT(terrno);
            }
            memcpy(pNewVal, pVal, vlen);
            *(void **)pStb = pNewVal;
          }
        }
      }
    }
  }

  tEndDecode(decoder);
_exit:
  return code;
}

void tFreeMountInfo(SMountInfo *pInfo, bool stbExtracted) {
  if (pInfo) {
    if (pInfo->pDbs) {
      for (int32_t i = 0; i < TARRAY_SIZE(pInfo->pDbs); ++i) {
        SMountDbInfo *pDbInfo = TARRAY_GET_ELEM(pInfo->pDbs, i);
        taosArrayDestroy(pDbInfo->pVgs);
        if (stbExtracted) {
          for (int32_t j = 0; j < taosArrayGetSize(pDbInfo->pStbs); ++j) {
            SMountStbInfo *pStbInfo = TARRAY_GET_ELEM(pDbInfo->pStbs, j);
            tFreeSMCreateStbReq(&pStbInfo->req);
            taosArrayDestroy(pStbInfo->pColExts);
            taosArrayDestroy(pStbInfo->pTagExts);
          }
          taosArrayDestroy(pDbInfo->pStbs);
        } else {
          taosArrayDestroyP(pDbInfo->pStbs, NULL);
        }
      }
      taosArrayDestroy(pInfo->pDbs);
    }
    for (int32_t i = 0; i < TFS_MAX_TIERS; ++i) {
      taosArrayDestroyP(pInfo->pDisks[i], NULL);
    }
    if (pInfo->pFile) {
      (void)taosUnLockFile(pInfo->pFile);
      (void)taosCloseFile(&pInfo->pFile);
    }
  }
}

int32_t tSerializeSMountVnodeReq(void *buf, int32_t *cBufLen, int32_t *tBufLen, SMountVnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0, lino = 0;
  int32_t  clen = 0, tlen = 0;

  tEncoderInit(&encoder, buf, *tBufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, *cBufLen));  // createReq
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mountName));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->mountPath));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->mountId));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->diskPrimary));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->mountVgId));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->committed));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->commitID));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->commitTerm));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->numOfSTables));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->numOfCTables));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->numOfNTables));
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, 10));  // nReserved
  for (int32_t i = 0; i < 10; ++i) {           // reserved fields
    TAOS_CHECK_EXIT(tEncodeI64v(&encoder, 0));
  }
  tEndEncode(&encoder);

  if (buf == NULL) {
    clen = tSerializeSCreateVnodeReq(NULL, 0, &pReq->createReq);
  } else {
    clen = tSerializeSCreateVnodeReq(POINTER_SHIFT(buf, encoder.pos), *cBufLen, &pReq->createReq);
  }

_exit:
  if (code || clen < 0) {
    if (clen < 0) code = clen;
  } else {
    *cBufLen = clen;
    *tBufLen = encoder.pos + clen;
  }
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSMountVnodeReq(void *buf, int32_t bufLen, SMountVnodeReq *pReq) {
  SDecoder         decoder = {0};
  int32_t          code = 0, lino = 0;
  int32_t          cBufLen = 0, tBufLen = 0, nReserved = 0;
  int64_t          padding;
  SCreateVnodeReq *pCreateReq = &pReq->createReq;

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &cBufLen));  // createReq
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->mountName));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->mountPath));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->mountId));
  TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->diskPrimary));
  TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->mountVgId));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->committed));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->commitID));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->commitTerm));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->numOfSTables));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->numOfCTables));
  TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->numOfNTables));
  // reserved fields
  TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &nReserved));
  for (int32_t i = 0; i < nReserved; ++i) {
    TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &padding));
  }
  tEndDecode(&decoder);
  TAOS_CHECK_EXIT(tDeserializeSCreateVnodeReq(POINTER_SHIFT(buf, decoder.pos), cBufLen, pCreateReq));
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tFreeSMountVnodeReq(SMountVnodeReq *pReq) {
  (void)tFreeSCreateVnodeReq(&pReq->createReq);
  return 0;
}
#endif  // USE_MOUNT

int32_t tSerializeSScanDbReq(void *buf, int32_t bufLen, SScanDbReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeRange.skey));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->timeRange.ekey));
  ENCODESQL();

  // encode vgroup list
  int32_t numOfVgroups = taosArrayGetSize(pReq->vgroupIds);
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, numOfVgroups));
  if (numOfVgroups > 0) {
    for (int32_t i = 0; i < numOfVgroups; ++i) {
      int64_t vgid = *(int64_t *)taosArrayGet(pReq->vgroupIds, i);
      TAOS_CHECK_EXIT(tEncodeI64v(&encoder, vgid));
    }
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSScanDbReq(void *buf, int32_t bufLen, SScanDbReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeRange.skey));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->timeRange.ekey));
  DECODESQL();

  // decode vgroup list
  if (!tDecodeIsEnd(&decoder)) {
    int32_t numOfVgroups = 0;
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &numOfVgroups));
    if (numOfVgroups > 0) {
      pReq->vgroupIds = taosArrayInit(numOfVgroups, sizeof(int64_t));
      if (NULL == pReq->vgroupIds) {
        TAOS_CHECK_EXIT(terrno);
      }

      for (int32_t i = 0; i < numOfVgroups; ++i) {
        int64_t vgid;
        TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &vgid));
        if (taosArrayPush(pReq->vgroupIds, &vgid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }
  }

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSScanDbReq(SScanDbReq *pReq) {
  FREESQL();
  taosArrayDestroy(pReq->vgroupIds);
  pReq->vgroupIds = NULL;
}

int32_t tSerializeSScanDbRsp(void *buf, int32_t bufLen, SScanDbRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->scanId));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->bAccepted));
  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSScanDbRsp(void *buf, int32_t bufLen, SScanDbRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->scanId));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->bAccepted));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSVKillScanReq(void *buf, int32_t bufLen, SVKillScanReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->scanId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSVKillScanReq(void *buf, int32_t bufLen, SVKillScanReq *pReq) {
  int32_t  code = 0;
  int32_t  lino;
  SDecoder decoder = {0};

  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->scanId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSQueryScanProgressRsp(void *buf, int32_t bufLen, SQueryScanProgressRsp *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->scanId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->numberFileset));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->finished));
  // 1. add progress and remaining time
  TAOS_CHECK_EXIT(tEncodeI32v(&encoder, pReq->progress));
  TAOS_CHECK_EXIT(tEncodeI64v(&encoder, pReq->remainingTime));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSQueryScanProgressRsp(void *buf, int32_t bufLen, SQueryScanProgressRsp *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->scanId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->numberFileset));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->finished));
  // 1. decode progress and remaining time
  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32v(&decoder, &pReq->progress));
    TAOS_CHECK_EXIT(tDecodeI64v(&decoder, &pReq->remainingTime));
  } else {
    pReq->progress = 0;
    pReq->remainingTime = 0;
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSQueryScanProgressReq(void *buf, int32_t bufLen, SQueryScanProgressReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->scanId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->vgId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->dnodeId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSQueryScanProgressReq(void *buf, int32_t bufLen, SQueryScanProgressReq *pReq) {
  int32_t  headLen = sizeof(SMsgHead);
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, ((uint8_t *)buf) + headLen, bufLen - headLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->scanId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->vgId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->dnodeId));

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSKillScanReq(void *buf, int32_t bufLen, SKillScanReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->scanId));
  ENCODESQL();

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSKillScanReq(void *buf, int32_t bufLen, SKillScanReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->scanId));
  DECODESQL();

  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSKillScanReq(SKillScanReq *pReq) { FREESQL(); }

int32_t tSerializeSScanVnodeReq(void *buf, int32_t bufLen, SScanVnodeReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->dbUid));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->db));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->scanStartTime));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->tw.skey));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pReq->tw.ekey));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->scanId));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSScanVnodeReq(void *buf, int32_t bufLen, SScanVnodeReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->dbUid));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->db));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->scanStartTime));

  if (tDecodeIsEnd(&decoder)) {
    pReq->tw.skey = TSKEY_MIN;
    pReq->tw.ekey = TSKEY_MAX;
  } else {
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->tw.skey));
    TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pReq->tw.ekey));
  }

  if (!tDecodeIsEnd(&decoder)) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->scanId));
  }

  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSDnodeQuerySnapSendProgressRsp(void *buf, int32_t bufLen, SDnodeQuerySnapSendProgressRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->dnodeId));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->numOfVnodes));
  for (int32_t i = 0; i < pRsp->numOfVnodes; ++i) {
    SSnapSendVnodeInfo *pVInfo = &pRsp->pVnodeInfos[i];
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVInfo->vgId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVInfo->dnodeId));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVInfo->totalFileSets));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVInfo->finishedFileSets));
    TAOS_CHECK_EXIT(tEncodeI64(&encoder, pVInfo->startTime));
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pVInfo->fileSetCount));
    for (int32_t j = 0; j < pVInfo->fileSetCount; ++j) {
      SSnapSendFileSetInfo *pFInfo = &pVInfo->pFileSetInfos[j];
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pFInfo->fid));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pFInfo->fileCount));
      TAOS_CHECK_EXIT(tEncodeI32(&encoder, pFInfo->finishedFileCount));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pFInfo->totalSize));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pFInfo->readSize));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pFInfo->startTime));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pFInfo->sver));
      TAOS_CHECK_EXIT(tEncodeI64(&encoder, pFInfo->ever));
      TAOS_CHECK_EXIT(tEncodeI8(&encoder,  pFInfo->transferType));
    }
  }
  tEndEncode(&encoder);
  code = encoder.pos;

_exit:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSDnodeQuerySnapSendProgressRsp(void *buf, int32_t bufLen, SDnodeQuerySnapSendProgressRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->dnodeId));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->numOfVnodes));
  if (pRsp->numOfVnodes > 0) {
    pRsp->pVnodeInfos = taosMemoryCalloc(pRsp->numOfVnodes, sizeof(SSnapSendVnodeInfo));
    if (!pRsp->pVnodeInfos) TAOS_CHECK_EXIT(terrno);
    for (int32_t i = 0; i < pRsp->numOfVnodes; ++i) {
      SSnapSendVnodeInfo *pVInfo = &pRsp->pVnodeInfos[i];
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pVInfo->vgId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pVInfo->dnodeId));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pVInfo->totalFileSets));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pVInfo->finishedFileSets));
      TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pVInfo->startTime));
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pVInfo->fileSetCount));
      if (pVInfo->fileSetCount > 0) {
        pVInfo->pFileSetInfos = taosMemoryCalloc(pVInfo->fileSetCount, sizeof(SSnapSendFileSetInfo));
        if (!pVInfo->pFileSetInfos) TAOS_CHECK_EXIT(terrno);
        for (int32_t j = 0; j < pVInfo->fileSetCount; ++j) {
          SSnapSendFileSetInfo *pFInfo = &pVInfo->pFileSetInfos[j];
          TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pFInfo->fid));
          TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pFInfo->fileCount));
          TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pFInfo->finishedFileCount));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pFInfo->totalSize));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pFInfo->readSize));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pFInfo->startTime));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pFInfo->sver));
          TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pFInfo->ever));
          TAOS_CHECK_EXIT(tDecodeI8(&decoder,  &pFInfo->transferType));
        }
      }
    }
  }
  tEndDecode(&decoder);

_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDnodeQuerySnapSendProgressRsp(SDnodeQuerySnapSendProgressRsp *pRsp) {
  if (!pRsp || !pRsp->pVnodeInfos) return;
  for (int32_t i = 0; i < pRsp->numOfVnodes; ++i) {
    taosMemoryFree(pRsp->pVnodeInfos[i].pFileSetInfos);
  }
  taosMemoryFree(pRsp->pVnodeInfos);
  pRsp->pVnodeInfos = NULL;
  pRsp->numOfVnodes = 0;
}
// ============================================================
// Federated query: external data source message serialization
// ============================================================

int32_t tSerializeSCreateExtSourceReq(void *buf, int32_t bufLen, SCreateExtSourceReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->source_name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->type));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->host));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->port));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->password));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->database));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->schema_name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->options));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreExists));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSCreateExtSourceReq(void *buf, int32_t bufLen, SCreateExtSourceReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->source_name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->type));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->host));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->port));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->password));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->database));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->schema_name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->options));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreExists));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSCreateExtSourceReq(SCreateExtSourceReq *pReq) { (void)pReq; }

int32_t tSerializeSAlterExtSourceReq(void *buf, int32_t bufLen, SAlterExtSourceReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->source_name));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->alterMask));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->host));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pReq->port));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->password));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->database));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->schema_name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->options));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreNotExists));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSAlterExtSourceReq(void *buf, int32_t bufLen, SAlterExtSourceReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->source_name));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->alterMask));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->host));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pReq->port));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->user));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->password));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->database));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->schema_name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->options));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreNotExists));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSAlterExtSourceReq(SAlterExtSourceReq *pReq) { (void)pReq; }

int32_t tSerializeSDropExtSourceReq(void *buf, int32_t bufLen, SDropExtSourceReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->source_name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pReq->ignoreNotExists));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSDropExtSourceReq(void *buf, int32_t bufLen, SDropExtSourceReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->source_name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pReq->ignoreNotExists));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSDropExtSourceReq(SDropExtSourceReq *pReq) { (void)pReq; }

int32_t tSerializeSRefreshExtSourceReq(void *buf, int32_t bufLen, SRefreshExtSourceReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->source_name));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSRefreshExtSourceReq(void *buf, int32_t bufLen, SRefreshExtSourceReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrToFixed(&decoder, pReq->source_name, sizeof(pReq->source_name)));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSRefreshExtSourceReq(SRefreshExtSourceReq *pReq) { (void)pReq; }

int32_t tSerializeSGetExtSourceReq(void *buf, int32_t bufLen, SGetExtSourceReq *pReq) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pReq->source_name));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSGetExtSourceReq(void *buf, int32_t bufLen, SGetExtSourceReq *pReq) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pReq->source_name));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSGetExtSourceReq(SGetExtSourceReq *pReq) { (void)pReq; }

int32_t tSerializeSGetExtSourceRsp(void *buf, int32_t bufLen, SGetExtSourceRsp *pRsp) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);
  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->source_name));
  TAOS_CHECK_EXIT(tEncodeI8(&encoder, pRsp->type));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->host));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pRsp->port));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->user));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->password));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->database));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->schema_name));
  TAOS_CHECK_EXIT(tEncodeCStr(&encoder, pRsp->options));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->meta_version));
  TAOS_CHECK_EXIT(tEncodeI64(&encoder, pRsp->create_time));
  tEndEncode(&encoder);
_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSGetExtSourceRsp(void *buf, int32_t bufLen, SGetExtSourceRsp *pRsp) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, (char *)buf, bufLen);
  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->source_name));
  TAOS_CHECK_EXIT(tDecodeI8(&decoder, &pRsp->type));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->host));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pRsp->port));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->user));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->password));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->database));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->schema_name));
  TAOS_CHECK_EXIT(tDecodeCStrTo(&decoder, pRsp->options));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->meta_version));
  TAOS_CHECK_EXIT(tDecodeI64(&decoder, &pRsp->create_time));
  tEndDecode(&decoder);
_exit:
  tDecoderClear(&decoder);
  return code;
}

void tFreeSGetExtSourceRsp(SGetExtSourceRsp *pRsp) { (void)pRsp; }

int32_t tSerializeSExtSourceHbRsp(void *buf, int32_t bufLen, SExtSourceHbRsp *pRsp) {
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buf, bufLen);
  int32_t code = 0;
  int32_t lino = 0;
  int32_t tlen = 0;

  TAOS_CHECK_GOTO(tStartEncode(&encoder), &lino, _OVER);
  TAOS_CHECK_GOTO(tEncodeI64(&encoder, pRsp->globalVer), &lino, _OVER);

  int32_t num = (pRsp->pSources == NULL) ? 0 : (int32_t)taosArrayGetSize(pRsp->pSources);
  TAOS_CHECK_GOTO(tEncodeI32(&encoder, num), &lino, _OVER);
  for (int32_t i = 0; i < num; i++) {
    SGetExtSourceRsp *pSrc = taosArrayGet(pRsp->pSources, i);
    TAOS_CHECK_GOTO(tEncodeCStr(&encoder, pSrc->source_name), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeI8(&encoder, pSrc->type), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeCStr(&encoder, pSrc->host), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeI32(&encoder, pSrc->port), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeCStr(&encoder, pSrc->user), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeCStr(&encoder, pSrc->password), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeCStr(&encoder, pSrc->database), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeCStr(&encoder, pSrc->schema_name), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeCStr(&encoder, pSrc->options), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeI64(&encoder, pSrc->meta_version), &lino, _OVER);
    TAOS_CHECK_GOTO(tEncodeI64(&encoder, pSrc->create_time), &lino, _OVER);
  }

  tEndEncode(&encoder);
_OVER:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeSExtSourceHbRsp(void *buf, int32_t bufLen, SExtSourceHbRsp *pRsp) {
  SDecoder decoder = {0};
  tDecoderInit(&decoder, buf, bufLen);
  int32_t code = 0;
  int32_t lino = 0;

  TAOS_CHECK_GOTO(tStartDecode(&decoder), &lino, _OVER);
  TAOS_CHECK_GOTO(tDecodeI64(&decoder, &pRsp->globalVer), &lino, _OVER);

  int32_t num = 0;
  TAOS_CHECK_GOTO(tDecodeI32(&decoder, &num), &lino, _OVER);
  if (num > 0) {
    pRsp->pSources = taosArrayInit(num, sizeof(SGetExtSourceRsp));
    if (pRsp->pSources == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _OVER;
    }
    for (int32_t i = 0; i < num; i++) {
      SGetExtSourceRsp src = {0};
      TAOS_CHECK_GOTO(tDecodeCStrTo(&decoder, src.source_name), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeI8(&decoder, &src.type), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeCStrTo(&decoder, src.host), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeI32(&decoder, &src.port), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeCStrTo(&decoder, src.user), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeCStrTo(&decoder, src.password), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeCStrTo(&decoder, src.database), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeCStrTo(&decoder, src.schema_name), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeCStrTo(&decoder, src.options), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeI64(&decoder, &src.meta_version), &lino, _OVER);
      TAOS_CHECK_GOTO(tDecodeI64(&decoder, &src.create_time), &lino, _OVER);
      if (taosArrayPush(pRsp->pSources, &src) == NULL) {
        code = TSDB_CODE_OUT_OF_MEMORY;
        goto _OVER;
      }
    }
  }

  tEndDecode(&decoder);
_OVER:
  tDecoderClear(&decoder);
  TAOS_RETURN(code);
}

void tFreeSExtSourceHbRsp(SExtSourceHbRsp *pRsp) {
  if (pRsp) taosArrayDestroy(pRsp->pSources);
}

int32_t tAppendRecvTimeColumn(SSchema **ppCols, SColCmpr **ppCmpr, SExtSchema **ppExt, int32_t n) {
  SSchema *pCols = taosMemoryRealloc(*ppCols, sizeof(SSchema) * (n + 1));
  if (pCols == NULL) return terrno;
  /* *ppCols original buffer is now freed by realloc; hold pCols until all succeed */

  SColCmpr *pCmpr = NULL;
  if (ppCmpr != NULL && *ppCmpr != NULL) {
    pCmpr = taosMemoryRealloc(*ppCmpr, sizeof(SColCmpr) * (n + 1));
    if (pCmpr == NULL) {
      taosMemoryFree(pCols);
      *ppCols = NULL;
      return terrno;
    }
  }

  SExtSchema *pExt = NULL;
  if (ppExt != NULL && *ppExt != NULL) {
    pExt = taosMemoryRealloc(*ppExt, sizeof(SExtSchema) * (n + 1));
    if (pExt == NULL) {
      taosMemoryFree(pCols);
      *ppCols = NULL;
      if (pCmpr != NULL) {
        taosMemoryFree(pCmpr);
        *ppCmpr = NULL;
      }
      return terrno;
    }
  }

  *ppCols = pCols;
  if (pCmpr != NULL) *ppCmpr = pCmpr;
  if (pExt != NULL) {
    *ppExt = pExt;
    memset(&pExt[n], 0, sizeof(SExtSchema));
  }

  SSchema *pHidden = &pCols[n];
  memset(pHidden, 0, sizeof(SSchema));
  pHidden->type = TSDB_DATA_TYPE_TIMESTAMP;
  pHidden->bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
  pHidden->colId = TSDB_RECV_TIME_COL_ID;  // reserved id, not taken from nextColId
  tstrncpy(pHidden->name, TSDB_RECV_TIME_COL_NAME, TSDB_COL_NAME_LEN);
  if (ppCmpr != NULL && *ppCmpr != NULL) {
    (*ppCmpr)[n].id = TSDB_RECV_TIME_COL_ID;
    (*ppCmpr)[n].alg = createDefaultColCmprByType(TSDB_DATA_TYPE_TIMESTAMP);
  }
  return TSDB_CODE_SUCCESS;
}
