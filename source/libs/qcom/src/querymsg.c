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

#include "query.h"
#include "queryInt.h"
#include "streamMsg.h"
#include "systable.h"
#include "tmsg.h"
#include "trpc.h"

#pragma GCC diagnostic push
#ifdef COMPILER_SUPPORTS_CXX13
#pragma GCC diagnostic ignored "-Wformat-truncation"
#endif

int32_t (*queryBuildMsg[TDMT_MAX])(void *input, char **msg, int32_t msgSize, int32_t *msgLen,
                                   void *(*mallocFp)(int64_t), void (*freeFp)(void *)) = {0};
int32_t (*queryProcessMsgRsp[TDMT_MAX])(void *output, char *msg, int32_t msgSize) = {0};

int32_t queryBuildUseDbOutput(SUseDbOutput *pOut, SUseDbRsp *usedbRsp) {
  QUERY_PARAM_CHECK(pOut);
  QUERY_PARAM_CHECK(usedbRsp);
  memcpy(pOut->db, usedbRsp->db, TSDB_DB_FNAME_LEN);
  pOut->dbId = usedbRsp->uid;

  pOut->dbVgroup = taosMemoryCalloc(1, sizeof(SDBVgInfo));
  if (NULL == pOut->dbVgroup) {
    return terrno;
  }

  pOut->dbVgroup->vgVersion = usedbRsp->vgVersion;
  pOut->dbVgroup->hashMethod = usedbRsp->hashMethod;
  pOut->dbVgroup->hashPrefix = usedbRsp->hashPrefix;
  pOut->dbVgroup->hashSuffix = usedbRsp->hashSuffix;
  pOut->dbVgroup->stateTs = usedbRsp->stateTs;
  pOut->dbVgroup->flags = usedbRsp->flags;
  pOut->precision = usedbRsp->precision;

  qDebug("db:%s, get %d vgroup, vgVersion:%d, stateTs:%" PRId64, usedbRsp->db, usedbRsp->vgNum, usedbRsp->vgVersion,
         usedbRsp->stateTs);

  if (usedbRsp->vgNum <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if ((size_t)usedbRsp->vgNum != taosArrayGetSize(usedbRsp->pVgroupInfos)) {
    qError("db:%s, vgNum:%d does not match the decoded vgroup info num:%zu", usedbRsp->db, usedbRsp->vgNum,
           taosArrayGetSize(usedbRsp->pVgroupInfos));
    return TSDB_CODE_INVALID_MSG;
  }

  pOut->dbVgroup->vgHash =
      taosHashInit(usedbRsp->vgNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
  if (NULL == pOut->dbVgroup->vgHash) {
    return terrno;
  }

  for (int32_t i = 0; i < usedbRsp->vgNum; ++i) {
    SVgroupInfo *pVgInfo = taosArrayGet(usedbRsp->pVgroupInfos, i);
    if (NULL == pVgInfo) {
      return TSDB_CODE_INVALID_MSG;
    }
    pOut->dbVgroup->numOfTable += pVgInfo->numOfTable;
    qDebug("db:%s, vgId:%d, epNum:%d, current ep:%s:%u", usedbRsp->db, pVgInfo->vgId, pVgInfo->epSet.numOfEps,
           pVgInfo->epSet.eps[pVgInfo->epSet.inUse].fqdn, pVgInfo->epSet.eps[pVgInfo->epSet.inUse].port);
    if (0 != taosHashPut(pOut->dbVgroup->vgHash, &pVgInfo->vgId, sizeof(int32_t), pVgInfo, sizeof(SVgroupInfo))) {
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildTableMetaReqMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen,
                                  void *(*mallcFp)(int64_t), void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);
  SBuildTableInput *pInput = input;

  STableInfoReq infoReq = {0};
  infoReq.option = pInput->option;
  infoReq.header.vgId = pInput->vgId;
  infoReq.autoCreateCtb = pInput->autoCreateCtb;

  if (pInput->dbFName) {
    tstrncpy(infoReq.dbFName, pInput->dbFName, TSDB_DB_FNAME_LEN);
  }
  tstrncpy(infoReq.tbName, pInput->tbName, TSDB_TABLE_NAME_LEN);

  int32_t bufLen = tSerializeSTableInfoReq(NULL, 0, &infoReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSTableInfoReq(pBuf, bufLen, &infoReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildUseDbMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                           void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);
  SBuildUseDBInput *pInput = input;

  SUseDbReq usedbReq = {0};
  tstrncpy(usedbReq.db, pInput->db, TSDB_DB_FNAME_LEN);
  usedbReq.db[sizeof(usedbReq.db) - 1] = 0;
  usedbReq.vgVersion = pInput->vgVersion;
  usedbReq.dbId = pInput->dbId;
  usedbReq.numOfTable = pInput->numOfTable;
  usedbReq.stateTs = pInput->stateTs;

  int32_t bufLen = tSerializeSUseDbReq(NULL, 0, &usedbReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSUseDbReq(pBuf, bufLen, &usedbReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildQnodeListMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t), 
                               void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SQnodeListReq qnodeListReq = {0};
  qnodeListReq.rowNum = -1;

  int32_t bufLen = tSerializeSQnodeListReq(NULL, 0, &qnodeListReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }

  int32_t ret = tSerializeSQnodeListReq(pBuf, bufLen, &qnodeListReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildDnodeListMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                               void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SDnodeListReq dnodeListReq = {0};
  dnodeListReq.rowNum = -1;

  int32_t bufLen = tSerializeSDnodeListReq(NULL, 0, &dnodeListReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSDnodeListReq(pBuf, bufLen, &dnodeListReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetSerVerMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                               void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SServerVerReq req = {0};

  int32_t bufLen = tSerializeSServerVerReq(NULL, 0, &req);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSServerVerReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetDBCfgMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t), 
                              void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SDbCfgReq dbCfgReq = {0};
  tstrncpy(dbCfgReq.db, input, TSDB_DB_FNAME_LEN);

  int32_t bufLen = tSerializeSDbCfgReq(NULL, 0, &dbCfgReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSDbCfgReq(pBuf, bufLen, &dbCfgReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetIndexMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t), 
                              void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SUserIndexReq indexReq = {0};
  tstrncpy(indexReq.indexFName, input, TSDB_INDEX_FNAME_LEN);

  int32_t bufLen = tSerializeSUserIndexReq(NULL, 0, &indexReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSUserIndexReq(pBuf, bufLen, &indexReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildRetrieveFuncMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen,
                                  void *(*mallcFp)(int64_t), void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SRetrieveFuncReq funcReq = {0};
  funcReq.numOfFuncs = 1;
  funcReq.ignoreCodeComment = true;
  funcReq.pFuncNames = taosArrayInit(1, strlen(input) + 1);
  if (NULL == funcReq.pFuncNames) {
    return terrno;
  }
  if (taosArrayPush(funcReq.pFuncNames, input) == NULL) {
    taosArrayDestroy(funcReq.pFuncNames);
    return terrno;
  }

  int32_t bufLen = tSerializeSRetrieveFuncReq(NULL, 0, &funcReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    taosArrayDestroy(funcReq.pFuncNames);
    return terrno;
  }
  int32_t ret = tSerializeSRetrieveFuncReq(pBuf, bufLen, &funcReq);
  if (ret < 0) {
    taosArrayDestroy(funcReq.pFuncNames);
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  taosArrayDestroy(funcReq.pFuncNames);

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetUserAuthMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                                 void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SGetUserAuthReq req = {0};
  tstrncpy(req.user, input, TSDB_USER_LEN);

  int32_t bufLen = tSerializeSGetUserAuthReq(NULL, 0, &req);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSGetUserAuthReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetTbIndexMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                                void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  STableIndexReq indexReq = {0};
  tstrncpy(indexReq.tbFName, input, TSDB_TABLE_FNAME_LEN);

  int32_t bufLen = tSerializeSTableIndexReq(NULL, 0, &indexReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSTableIndexReq(pBuf, bufLen, &indexReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetTbCfgMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                              void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SBuildTableInput *pInput = input;
  STableCfgReq      cfgReq = {0};
  cfgReq.header.vgId = pInput->vgId;
  tstrncpy(cfgReq.dbFName, pInput->dbFName, TSDB_DB_FNAME_LEN);
  tstrncpy(cfgReq.tbName, pInput->tbName, TSDB_TABLE_NAME_LEN);
  cfgReq.txnId = pInput->txnId;

  int32_t bufLen = tSerializeSTableCfgReq(NULL, 0, &cfgReq);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSTableCfgReq(pBuf, bufLen, &cfgReq);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetViewMetaMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                                 void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SViewMetaReq req = {0};
  tstrncpy(req.fullname, input, TSDB_VIEW_FNAME_LEN);

  int32_t bufLen = tSerializeSViewMetaReq(NULL, 0, &req);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeSViewMetaReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetTableTSMAMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                                  void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  STableTSMAInfoReq req = {0};
  tstrncpy(req.name, input, TSDB_TABLE_FNAME_LEN);

  int32_t bufLen = tSerializeTableTSMAInfoReq(NULL, 0, &req);
  void *  pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  int32_t ret = tSerializeTableTSMAInfoReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;
  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetTSMAMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                             void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  STableTSMAInfoReq req = {0};
  req.fetchingWithTsmaName = true;
  tstrncpy(req.name, input, TSDB_TABLE_FNAME_LEN);

  int32_t bufLen = tSerializeTableTSMAInfoReq(NULL, 0, &req);
  void   *pBuf = (*mallcFp)(bufLen);
  if (pBuf == NULL) {
    return terrno;
  }
  int32_t ret = tSerializeTableTSMAInfoReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t queryBuildGetRsmaMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen,
                                    void *(*mallcFp)(int64_t), void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SRsmaInfoReq req = {.withColName = 1};
  (void)snprintf(req.name, sizeof(req.name), "%s", (const char *)input);

  int32_t bufLen = tSerializeRsmaInfoReq(NULL, 0, &req);
  void   *pBuf = (*mallcFp)(bufLen);
  if (pBuf == NULL) {
    return terrno;
  }
  int32_t ret = tSerializeRsmaInfoReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;
  return TSDB_CODE_SUCCESS;
}

static int32_t queryBuildGetStreamCreateSqlMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen,
                                               void *(*mallcFp)(int64_t), void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SGetStreamCreateSqlReq req = {0};
  (void)snprintf(req.name, sizeof(req.name), "%s", (const char *)input);

  int32_t bufLen = tSerializeGetStreamCreateSqlReq(NULL, 0, &req);
  if (bufLen < 0) return bufLen;
  void *pBuf = (*mallcFp)(bufLen);
  if (pBuf == NULL) {
    return terrno;
  }
  int32_t ret = tSerializeGetStreamCreateSqlReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = bufLen;
  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetStreamProgressMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen,
                                       void *(*mallcFp)(int64_t), void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  int32_t len = tSerializeStreamProgressReq(NULL, 0, input);
  void* pBuf = (*mallcFp)(len);
  if (NULL == pBuf) {
    return terrno;
  }

  int32_t ret = tSerializeStreamProgressReq(pBuf, len, input);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg = pBuf;
  *msgLen = len;
  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildVSubTablesMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                                void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SVSubTablesReq req = {0};
  req.suid = *(int64_t*)input;

  int32_t bufLen = tSerializeSVSubTablesReq(NULL, 0, &req);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  if (tSerializeSVSubTablesReq(pBuf, bufLen, &req) < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildVStbRefDBsMsg(void *input, char **msg, int32_t msgSize, int32_t *msgLen, void *(*mallcFp)(int64_t),
                                void (*freeFp)(void *)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SVStbRefDbsReq req = {0};
  req.suid = *(int64_t*)input;

  int32_t bufLen = tSerializeSVStbRefDbsReq(NULL, 0, &req);
  void   *pBuf = (*mallcFp)(bufLen);
  if (NULL == pBuf) {
    return terrno;
  }
  if (tSerializeSVStbRefDbsReq(pBuf, bufLen, &req) < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  *msg = pBuf;
  *msgLen = bufLen;

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessUseDBRsp(void *output, char *msg, int32_t msgSize) {
  SUseDbOutput *pOut = output;
  SUseDbRsp     usedbRsp = {0};
  int32_t       code = -1;

  if (NULL == output || NULL == msg || msgSize <= 0) {
    code = TSDB_CODE_TSC_INVALID_INPUT;
    qError("invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    goto PROCESS_USEDB_OVER;
  }

  if (tDeserializeSUseDbRsp(msg, msgSize, &usedbRsp) != 0) {
    qError("invalid use db rsp msg, msgSize:%d", msgSize);
    code = TSDB_CODE_INVALID_MSG;
    goto PROCESS_USEDB_OVER;
  }

  if (usedbRsp.vgNum < 0) {
    qError("invalid db[%s] vgroup number[%d]", usedbRsp.db, usedbRsp.vgNum);
    code = TSDB_CODE_TSC_INVALID_VALUE;
    goto PROCESS_USEDB_OVER;
  }

  qTrace("db:%s, usedbRsp received, numOfVgroups:%d", usedbRsp.db, usedbRsp.vgNum);
  for (int32_t i = 0; i < usedbRsp.vgNum; ++i) {
    SVgroupInfo *pInfo = taosArrayGet(usedbRsp.pVgroupInfos, i);
    qTrace("vgId:%d, numOfEps:%d inUse:%d ", pInfo->vgId, pInfo->epSet.numOfEps, pInfo->epSet.inUse);
    for (int32_t j = 0; j < pInfo->epSet.numOfEps; ++j) {
      qTrace("vgId:%d, index:%d epset:%s:%u", pInfo->vgId, j, pInfo->epSet.eps[j].fqdn, pInfo->epSet.eps[j].port);
    }
  }

  code = queryBuildUseDbOutput(pOut, &usedbRsp);

PROCESS_USEDB_OVER:

  if (code != 0) {
    if (pOut) {
      if (pOut->dbVgroup) taosHashCleanup(pOut->dbVgroup->vgHash);
      taosMemoryFreeClear(pOut->dbVgroup);
    }
    qError("failed to process usedb rsp since %s", terrstr());
  }

  tFreeSUsedbRsp(&usedbRsp);
  return code;
}

static int32_t queryConvertTableMetaMsg(STableMetaRsp *pMetaMsg) {
  QUERY_PARAM_CHECK(pMetaMsg);
  if (pMetaMsg->numOfTags < 0 || pMetaMsg->numOfTags > TSDB_MAX_TAGS) {
    qError("invalid numOfTags[%d] in table meta rsp msg", pMetaMsg->numOfTags);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  if (pMetaMsg->numOfColumns > TSDB_MAX_COLUMNS || pMetaMsg->numOfColumns <= 0) {
    qError("invalid numOfColumns[%d] in table meta rsp msg", pMetaMsg->numOfColumns);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  if (pMetaMsg->tableType != TSDB_SUPER_TABLE && pMetaMsg->tableType != TSDB_CHILD_TABLE &&
      pMetaMsg->tableType != TSDB_NORMAL_TABLE && pMetaMsg->tableType != TSDB_SYSTEM_TABLE &&
      pMetaMsg->tableType != TSDB_VIRTUAL_NORMAL_TABLE && pMetaMsg->tableType != TSDB_VIRTUAL_CHILD_TABLE) {
    qError("invalid tableType[%d] in table meta rsp msg", pMetaMsg->tableType);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  if (pMetaMsg->sversion < 0) {
    qError("invalid sversion[%d] in table meta rsp msg", pMetaMsg->sversion);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  if (pMetaMsg->tversion < 0) {
    qError("invalid tversion[%d] in table meta rsp msg", pMetaMsg->tversion);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  if (pMetaMsg->rversion < 0) {
    qError("invalid rversion[%d] in table meta rsp msg", pMetaMsg->rversion);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  if (pMetaMsg->pSchemas[0].colId != PRIMARYKEY_TIMESTAMP_COL_ID) {
    qError("invalid colId[%" PRIi16 "] for the first column in table meta rsp msg", pMetaMsg->pSchemas[0].colId);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t queryCreateCTableMetaFromMsg(STableMetaRsp *msg, SCTableMeta *pMeta) {
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(pMeta);
  pMeta->vgId = msg->vgId;
  pMeta->tableType = msg->tableType;
  pMeta->uid = msg->tuid;
  pMeta->suid = msg->suid;

  qDebug("ctb:%s, uid:0x%" PRIx64 " meta returned, type:%d vgId:%d db:%s suid:%" PRIx64, msg->tbName, pMeta->uid,
         pMeta->tableType, pMeta->vgId, msg->dbFName, pMeta->suid);

  return TSDB_CODE_SUCCESS;
}

int32_t queryCreateVCTableMetaFromMsg(STableMetaRsp *msg, SVCTableMeta **pMeta) {
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(pMeta);
  *pMeta = NULL;

  if (msg->tableType != TSDB_VIRTUAL_CHILD_TABLE || msg->numOfColumns <= 0 ||
      msg->numOfColumns > TSDB_MAX_COLUMNS || msg->numOfTags < 0 || msg->numOfTags > TSDB_MAX_TAGS ||
      msg->pSchemas == NULL || msg->numOfColRefs < 0 || msg->numOfColRefs > msg->numOfColumns ||
      msg->numOfTagRefs < 0 || msg->numOfTagRefs > INT16_MAX ||
      (msg->numOfColRefs > 0 && msg->pColRefs == NULL) ||
      (msg->numOfTagRefs > 0 && msg->pTagRefs == NULL) ||
      msg->numOfSeries < 0 || (msg->numOfSeries > 0 && msg->pSeries == NULL) ||
      !tIsValidSchema(msg->pSchemas, msg->numOfColumns, msg->numOfTags, true)) {
    return TSDB_CODE_TSC_INVALID_VALUE;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  // The vchild response carries the merged column/tag view: vstb columns (colId <
  // TSDB_VCHILD_OWN_COL_ID_BASE) followed by the child's own columns (colId >=
  // TSDB_VCHILD_OWN_COL_ID_BASE), then vstb tags followed by the child's own tags.
  // Split the own columns/tags out by colId (not by position) and pack them behind
  // colRef/tagRef in the same block, own columns first then own tags.
  // tDecodeSTableMetaRsp packs pSchemas as numOfColumns columns followed by numOfTags
  // tags (numOfColumns + numOfTags entries in total), so pSchemas[numOfColumns + i]
  // below addresses the i-th tag; reject negative counts so a malformed message cannot
  // drive that indexing out of bounds.
  if (msg->numOfColumns < 0 || msg->numOfTags < 0) {
    qError("invalid numOfColumns[%d] numOfTags[%d] in vchild table meta rsp msg", msg->numOfColumns,
           msg->numOfTags);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  int32_t numOfOwnCols = 0;
  int32_t numOfOwnTags = 0;
  if (msg->pSchemas && msg->numOfColumns > 0) {
    for (int32_t i = 0; i < msg->numOfColumns; ++i) {
      if (msg->pSchemas[i].colId >= TSDB_VCHILD_OWN_COL_ID_BASE) {
        ++numOfOwnCols;
      }
    }
  }
  if (msg->pSchemas && msg->numOfTags > 0) {
    for (int32_t i = 0; i < msg->numOfTags; ++i) {
      if (msg->pSchemas[msg->numOfColumns + i].colId >= TSDB_VCHILD_OWN_COL_ID_BASE) {
        ++numOfOwnTags;
      }
    }
  }

  int32_t pColRefSize = sizeof(SColRef) * msg->numOfColRefs;
  int32_t pTagRefSize = (msg->pTagRefs && msg->numOfTagRefs > 0) ? sizeof(SColRef) * msg->numOfTagRefs : 0;
  int32_t ownSchemaSize = numOfOwnCols * (int32_t)sizeof(SSchema);
  int32_t ownTagSchemaSize = numOfOwnTags * (int32_t)sizeof(SSchema);
  // Carry own-column ext (typeMod) only when at least one own column has COL_HAS_TYPE_MOD, so the
  // common all-non-decimal case pays no extra memory. Matches the persistence/wire condition.
  bool    hasOwnColTypeMod = false;
  if (numOfOwnCols > 0 && msg->pSchemas) {
    for (int32_t i = 0; i < msg->numOfColumns; ++i) {
      if (msg->pSchemas[i].colId >= TSDB_VCHILD_OWN_COL_ID_BASE && (msg->pSchemas[i].flags & COL_HAS_TYPE_MOD)) {
        hasOwnColTypeMod = true;
        break;
      }
    }
  }
  // An own column carrying COL_HAS_TYPE_MOD must come with the pSchemaExt block (the decoder
  // sizes it to numOfColumns entries, one per column); fail loudly instead of silently
  // zeroing the decimal typeMod when the block is missing.
  if (hasOwnColTypeMod && NULL == msg->pSchemaExt) {
    qError("vchild %s meta rsp has own column with COL_HAS_TYPE_MOD but no schemaExt", msg->tbName);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  int32_t ownSchemaExtSize = hasOwnColTypeMod ? numOfOwnCols * (int32_t)sizeof(SSchemaExt) : 0;

  SVCTableMeta *pTableMeta = taosMemoryCalloc(
      1, sizeof(SVCTableMeta) + pColRefSize + pTagRefSize + ownSchemaSize + ownTagSchemaSize + ownSchemaExtSize);
  QUERY_CHECK_NULL(pTableMeta, code, lino, _return, terrno);

  pTableMeta->vgId = msg->vgId;
  pTableMeta->tableType = msg->tableType;
  pTableMeta->uid = msg->tuid;
  pTableMeta->suid = msg->suid;
  pTableMeta->numOfColRefs = msg->numOfColRefs;
  pTableMeta->rversion = msg->rversion;
  pTableMeta->numOfOwnCols = numOfOwnCols;
  pTableMeta->numOfOwnTags = numOfOwnTags;

  pTableMeta->colRef = (SColRef *)((char *)pTableMeta + sizeof(SVCTableMeta));
  if (pColRefSize > 0) {
    memcpy(pTableMeta->colRef, msg->pColRefs, pColRefSize);
    code = queryCloneColRefTagConds(msg->pColRefs, msg->numOfColRefs, pTableMeta->colRef);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  if (pTagRefSize > 0) {
    pTableMeta->tagRef = (SColRef *)((char *)pTableMeta + sizeof(SVCTableMeta) + pColRefSize);
    memcpy(pTableMeta->tagRef, msg->pTagRefs, pTagRefSize);
    pTableMeta->numOfTagRefs = msg->numOfTagRefs;
    code = queryCloneColRefTagConds(msg->pTagRefs, msg->numOfTagRefs, pTableMeta->tagRef);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    pTableMeta->tagRef = NULL;
    pTableMeta->numOfTagRefs = 0;
  }

  if (ownSchemaSize > 0) {
    pTableMeta->ownSchemas = (SSchema *)((char *)pTableMeta + sizeof(SVCTableMeta) + pColRefSize + pTagRefSize);
    int32_t o = 0;
    for (int32_t i = 0; i < msg->numOfColumns; ++i) {
      if (msg->pSchemas[i].colId >= TSDB_VCHILD_OWN_COL_ID_BASE) {
        pTableMeta->ownSchemas[o++] = msg->pSchemas[i];
      }
    }
  } else {
    pTableMeta->ownSchemas = NULL;
  }

  if (ownSchemaExtSize > 0) {
    pTableMeta->ownSchemaExt = (SSchemaExt *)((char *)pTableMeta + sizeof(SVCTableMeta) + pColRefSize +
                                              pTagRefSize + ownSchemaSize);
    int32_t o = 0;
    for (int32_t i = 0; i < msg->numOfColumns; ++i) {
      if (msg->pSchemas[i].colId >= TSDB_VCHILD_OWN_COL_ID_BASE) {
        pTableMeta->ownSchemaExt[o++].typeMod = msg->pSchemaExt[i].typeMod;
      }
    }
  } else {
    pTableMeta->ownSchemaExt = NULL;
  }

  if (ownTagSchemaSize > 0) {
    pTableMeta->ownTagSchemas = (SSchema *)((char *)pTableMeta + sizeof(SVCTableMeta) + pColRefSize +
                                            pTagRefSize + ownSchemaSize + ownSchemaExtSize);
    int32_t o = 0;
    for (int32_t i = 0; i < msg->numOfTags; ++i) {
      if (msg->pSchemas[msg->numOfColumns + i].colId >= TSDB_VCHILD_OWN_COL_ID_BASE) {
        pTableMeta->ownTagSchemas[o++] = msg->pSchemas[msg->numOfColumns + i];
      }
    }
  } else {
    pTableMeta->ownTagSchemas = NULL;
  }

  // Populate series
  if (msg->numOfSeries > 0 && msg->pSeries) {
    pTableMeta->numOfSeries = msg->numOfSeries;
    pTableMeta->seriesEntries = taosMemoryCalloc(msg->numOfSeries, sizeof(SSeriesEntry));
    if (pTableMeta->seriesEntries) {
      for (int32_t i = 0; i < msg->numOfSeries; ++i) {
        SSeriesEntry *dst = &pTableMeta->seriesEntries[i];
        SSeriesEntry *src = &msg->pSeries[i];
        tstrncpy(dst->alias, src->alias, TSDB_COL_NAME_LEN);
        tstrncpy(dst->sourceName, src->sourceName, TSDB_EXT_SOURCE_NAME_LEN);
        tstrncpy(dst->dbName, src->dbName, TSDB_DB_NAME_LEN);
        tstrncpy(dst->measurementName, src->measurementName, TSDB_TABLE_NAME_LEN);
        dst->tagCondLen = src->tagCondLen;
        dst->tagCondJson = src->tagCondJson ? taosStrdup(src->tagCondJson) : NULL;
      }
    }
  } else {
    pTableMeta->numOfSeries = 0;
    pTableMeta->seriesEntries = NULL;
  }

  qDebug("ctable %s uid %" PRIx64 " meta returned, type %d vgId:%d db %s suid %" PRIx64, msg->tbName, (pTableMeta)->uid,
         (pTableMeta)->tableType, (pTableMeta)->vgId, msg->dbFName, (pTableMeta)->suid);

  TSDB_CHECK_CODE(code = tCloneVtableReferenceExt(&msg->referenceExt, &pTableMeta->referenceExt), lino, _return);
  *pMeta = pTableMeta;
  return code;

_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  if (pTableMeta != NULL) {
    queryFreeColRefTagConds(pTableMeta->colRef, pTableMeta->numOfColRefs);
    queryFreeColRefTagConds(pTableMeta->tagRef, pTableMeta->numOfTagRefs);
    queryFreeSeriesEntries(pTableMeta->seriesEntries, pTableMeta->numOfSeries);
    tFreeVtableReferenceExt(&pTableMeta->referenceExt);
    taosMemoryFree(pTableMeta);
  }
  return code;
}

// Count the vstb (non-own, colId < TSDB_VCHILD_OWN_COL_ID_BASE) columns/tags of a virtual
// child response's merged schema. tDecodeSTableMetaRsp packs pSchemas as numOfColumns columns
// followed by numOfTags tags, so pSchemas[numOfColumns + i] addresses the i-th tag; rejects
// negative counts so a malformed message cannot drive that indexing out of bounds.
static int32_t queryCountVstbSchema(const STableMetaRsp *msg, int32_t *pNumOfCols, int32_t *pNumOfTags) {
  if (msg->numOfColumns < 0 || msg->numOfTags < 0) {
    qError("invalid numOfColumns[%d] numOfTags[%d] in vchild table meta rsp msg", msg->numOfColumns, msg->numOfTags);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  int32_t numOfCols = 0;
  for (int32_t i = 0; i < msg->numOfColumns; ++i) {
    if (msg->pSchemas[i].colId < TSDB_VCHILD_OWN_COL_ID_BASE) {
      ++numOfCols;
    }
  }
  int32_t numOfTags = 0;
  for (int32_t i = 0; i < msg->numOfTags; ++i) {
    if (msg->pSchemas[msg->numOfColumns + i].colId < TSDB_VCHILD_OWN_COL_ID_BASE) {
      ++numOfTags;
    }
  }
  *pNumOfCols = numOfCols;
  *pNumOfTags = numOfTags;
  return TSDB_CODE_SUCCESS;
}

// Repack the vstb columns followed by tags from a virtual child's merged schema.
// Copy matching schemaExt entries when both extension buffers are present.
// Must be called with the counts from queryCountVstbSchema (the destination is sized by them).
static void queryPackVstbSchema(const STableMetaRsp *msg, SSchema *dstSchema, SSchemaExt *dstExt) {
  int32_t o = 0;
  for (int32_t i = 0; i < msg->numOfColumns; ++i) {
    if (msg->pSchemas[i].colId < TSDB_VCHILD_OWN_COL_ID_BASE) {
      dstSchema[o] = msg->pSchemas[i];
      if (dstExt != NULL && msg->pSchemaExt != NULL) {
        dstExt[o] = msg->pSchemaExt[i];
      }
      ++o;
    }
  }
  for (int32_t i = 0; i < msg->numOfTags; ++i) {
    if (msg->pSchemas[msg->numOfColumns + i].colId < TSDB_VCHILD_OWN_COL_ID_BASE) {
      dstSchema[o++] = msg->pSchemas[msg->numOfColumns + i];
    }
  }
}

static int32_t queryValidateTableMetaRsp(const STableMetaRsp *msg) {
  // Catalog updates for CREATE/ALTER/SUBMIT can bypass queryProcessTableMetaRsp.
  // Validate both constructors' inputs before allocation or narrowing conversions.
  if (msg->numOfColumns <= 0 || msg->numOfColumns > TSDB_MAX_COLUMNS || msg->numOfTags < 0 ||
      msg->numOfTags > TSDB_MAX_TAGS || msg->pSchemas == NULL) {
    qError("invalid table meta counts, columns:%d tags:%d schemas:%p", msg->numOfColumns, msg->numOfTags,
           msg->pSchemas);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  if (msg->tableType != TSDB_SUPER_TABLE && msg->tableType != TSDB_CHILD_TABLE &&
      msg->tableType != TSDB_NORMAL_TABLE && msg->tableType != TSDB_SYSTEM_TABLE &&
      msg->tableType != TSDB_VIRTUAL_NORMAL_TABLE && msg->tableType != TSDB_VIRTUAL_CHILD_TABLE) {
    qError("invalid table type:%d in table meta", msg->tableType);
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  if (msg->numOfColRefs < 0 || msg->numOfColRefs > msg->numOfColumns || msg->numOfTagRefs < 0 ||
      msg->numOfTagRefs > INT16_MAX || (!hasTagRef(msg->tableType) && msg->numOfTagRefs > msg->numOfTags) ||
      (msg->numOfColRefs > 0 && msg->pColRefs == NULL) ||
      (msg->numOfTagRefs > 0 && msg->pTagRefs == NULL)) {
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  bool isVirtual = msg->tableType == TSDB_VIRTUAL_NORMAL_TABLE || msg->tableType == TSDB_VIRTUAL_CHILD_TABLE ||
                   msg->virtualStb;
  if (!IS_SYS_DBNAME(msg->dbFName) &&
      !tIsValidSchema(msg->pSchemas, msg->numOfColumns, msg->numOfTags, isVirtual)) {
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t queryCreateTableMetaFromMsg(STableMetaRsp *msg, bool isStb, STableMeta **pMeta) {
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(pMeta);
  *pMeta = NULL;
  int32_t code = queryValidateTableMetaRsp(msg);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  int32_t lino = 0;
  // A virtual child response carries the merged column/tag view (vstb columns/tags
  // followed by the child's own ones with colId >= TSDB_VCHILD_OWN_COL_ID_BASE). The
  // stb-side meta must hold the pure vstb schema: it is cached as the shared vstb entry,
  // while own columns/tags are per-child and get re-attached from SVCTableMeta during
  // the vchild meta merge.
  bool    stripOwn = isStb && msg->tableType == TSDB_VIRTUAL_CHILD_TABLE && NULL != msg->pSchemas;
  int32_t numOfCols = msg->numOfColumns;
  int32_t numOfTags = msg->numOfTags;
  if (stripOwn) {
    int32_t code = queryCountVstbSchema(msg, &numOfCols, &numOfTags);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  int32_t total = numOfCols + numOfTags;
  int32_t metaSize = sizeof(STableMeta) + sizeof(SSchema) * total;
  int32_t schemaExtSize = (withExtSchema(msg->tableType) && msg->pSchemaExt) ? sizeof(SSchemaExt) * numOfCols : 0;
  int32_t pColRefSize = (hasColRef(msg->tableType) && msg->pColRefs && !isStb) ? sizeof(SColRef) * msg->numOfColRefs : 0;
  // Virtual super tables also need tagRef so planner can create TagRefSourceLogicNode
  bool    needTagRef = hasTagRef(msg->tableType) && msg->pTagRefs && (!isStb || msg->virtualStb);
  int32_t pTagRefSize = needTagRef ? sizeof(SColRef) * msg->numOfTagRefs : 0;

  int32_t sz = metaSize + schemaExtSize + pColRefSize + pTagRefSize;
  STableMeta *pTableMeta = taosMemoryCalloc(1, sz);
  QUERY_CHECK_NULL(pTableMeta, code, lino, _return, terrno);
  SSchemaExt *pSchemaExt = (SSchemaExt *)((char *)pTableMeta + metaSize);
  // SColRef    *pColRef = (SColRef *)((char *)pTableMeta + metaSize + schemaExtSize);
  // SColRef    *pTagRef = (SColRef *)((char *)pTableMeta + metaSize + schemaExtSize + pColRefSize);

  pTableMeta->vgId = isStb ? 0 : msg->vgId;
  pTableMeta->tableType = isStb ? TSDB_SUPER_TABLE : msg->tableType;
  pTableMeta->uid = isStb ? msg->suid : msg->tuid;
  pTableMeta->suid = msg->suid;
  pTableMeta->sversion = msg->sversion;
  pTableMeta->tversion = msg->tversion;
  pTableMeta->rversion = msg->rversion;
  pTableMeta->ownerId = msg->ownerId;
  // STableMetaRsp.flag and STableMeta.flag use different bit-field layouts:
  // STableMetaRsp secLvl sits at bits 5-7, while STableMeta uses bit 6 for
  // extSrcSynthetic. Copy only the fields with matching semantics so secLvl
  // never pollutes extSrcSynthetic/reserved on local tables.
  pTableMeta->isAudit = msg->isAudit;
  pTableMeta->secLvl = msg->secLvl;
  pTableMeta->secureDelete = msg->secureDelete;
  // explicit set: the bit position differs from STableMetaRsp.flag, which was copied wholesale above
  pTableMeta->recordRecvTime = msg->recordRecvTime ? 1 : 0;
  if (msg->virtualStb) {
    pTableMeta->virtualStb = 1;
    pTableMeta->hasInheritors = msg->hasInheritors ? 1 : 0;
    pTableMeta->numOfColRefs = 0;
  } else {
    if (msg->tableType == TSDB_VIRTUAL_CHILD_TABLE && isStb) {
      pTableMeta->virtualStb = 1;
      pTableMeta->hasInheritors = 0;
      pTableMeta->numOfColRefs = 0;
    } else {
      pTableMeta->virtualStb = 0;
      pTableMeta->hasInheritors = 0;
      pTableMeta->numOfColRefs = msg->numOfColRefs;
    }
  }

  pTableMeta->tableInfo.numOfTags = numOfTags;
  pTableMeta->tableInfo.precision = msg->precision;
  pTableMeta->tableInfo.numOfColumns = numOfCols;

  if (stripOwn) {
    queryPackVstbSchema(msg, pTableMeta->schema, pSchemaExt);
  } else {
    memcpy(pTableMeta->schema, msg->pSchemas, sizeof(SSchema) * total);
  }
  if (withExtSchema(msg->tableType) && msg->pSchemaExt) {
    pTableMeta->schemaExt = pSchemaExt;
    if (!stripOwn) {
      memcpy(pSchemaExt, msg->pSchemaExt, schemaExtSize);
    }
  } else {
    pTableMeta->schemaExt = NULL;
  }

  if (hasColRef(msg->tableType) && msg->pColRefs && !isStb) {
    pTableMeta->colRef = (SColRef *)((char *)pTableMeta + metaSize + schemaExtSize);
    memcpy(pTableMeta->colRef, msg->pColRefs, pColRefSize);
    code = queryCloneColRefTagConds(msg->pColRefs, msg->numOfColRefs, pTableMeta->colRef);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    pTableMeta->colRef = NULL;
  }

  if (needTagRef) {
    pTableMeta->tagRef = (SColRef *)((char *)pTableMeta + metaSize + schemaExtSize + pColRefSize);
    memcpy(pTableMeta->tagRef, msg->pTagRefs, pTagRefSize);
    pTableMeta->numOfTagRefs = msg->numOfTagRefs;
    code = queryCloneColRefTagConds(msg->pTagRefs, msg->numOfTagRefs, pTableMeta->tagRef);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    pTableMeta->tagRef = NULL;
    pTableMeta->numOfTagRefs = 0;
  }

  // Populate series
  if (msg->numOfSeries > 0 && msg->pSeries && !isStb) {
    pTableMeta->numOfSeries = msg->numOfSeries;
    pTableMeta->seriesEntries = taosMemoryCalloc(msg->numOfSeries, sizeof(SSeriesEntry));
    if (pTableMeta->seriesEntries) {
      for (int32_t i = 0; i < msg->numOfSeries; ++i) {
        SSeriesEntry *dst = &pTableMeta->seriesEntries[i];
        SSeriesEntry *src = &msg->pSeries[i];
        tstrncpy(dst->alias, src->alias, TSDB_COL_NAME_LEN);
        tstrncpy(dst->sourceName, src->sourceName, TSDB_EXT_SOURCE_NAME_LEN);
        tstrncpy(dst->dbName, src->dbName, TSDB_DB_NAME_LEN);
        tstrncpy(dst->measurementName, src->measurementName, TSDB_TABLE_NAME_LEN);
        dst->tagCondLen = src->tagCondLen;
        dst->tagCondJson = src->tagCondJson ? taosStrdup(src->tagCondJson) : NULL;
      }
    }
  } else {
    pTableMeta->numOfSeries = 0;
    pTableMeta->seriesEntries = NULL;
  }

  bool hasPK = (numOfCols > 1) && (pTableMeta->schema[1].flags & COL_IS_KEY);
  for (int32_t i = 0; i < numOfCols; ++i) {
    pTableMeta->tableInfo.rowSize += pTableMeta->schema[i].bytes;
    if (hasPK && (i > 0)) {
      if ((pTableMeta->schema[i].flags & COL_IS_KEY)) {
        ++pTableMeta->tableInfo.numOfPKs;
      } else {
        hasPK = false;
      }
    }
  }

  qDebug("tb:%s, uid:%" PRIx64 " meta returned, type:%d vgId:%d db:%s stb:%s suid:%" PRIx64
         " sver:%d tver:%d"
         " tagNum:%d colNum:%d precision:%d rowSize:%d",
         msg->tbName, pTableMeta->uid, pTableMeta->tableType, pTableMeta->vgId, msg->dbFName, msg->stbName,
         pTableMeta->suid, pTableMeta->sversion, pTableMeta->tversion, pTableMeta->tableInfo.numOfTags,
         pTableMeta->tableInfo.numOfColumns, pTableMeta->tableInfo.precision, pTableMeta->tableInfo.rowSize);

  if (!isStb) {
    TSDB_CHECK_CODE(code = tCloneVtableReferenceExt(&msg->referenceExt, &pTableMeta->referenceExt), lino, _return);
  }
  *pMeta = pTableMeta;
  return code;

_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  queryFreeTableMeta(pTableMeta);
  return code;
}

int32_t queryCreateTableMetaExFromMsg(STableMetaRsp *msg, bool isStb, STableMeta **pMeta) {
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(pMeta);
  *pMeta = NULL;
  int32_t code = queryValidateTableMetaRsp(msg);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  int32_t lino = 0;
  // See queryCreateTableMetaFromMsg: strip the vchild own columns/tags when building the
  // stb-side meta so the shared vstb cache entry keeps the pure vstb schema.
  bool    stripOwn = isStb && msg->tableType == TSDB_VIRTUAL_CHILD_TABLE && NULL != msg->pSchemas;
  int32_t numOfCols = msg->numOfColumns;
  int32_t numOfTags = msg->numOfTags;
  if (stripOwn) {
    int32_t code = queryCountVstbSchema(msg, &numOfCols, &numOfTags);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  int32_t total = numOfCols + numOfTags;
  int32_t metaSize = sizeof(STableMeta) + sizeof(SSchema) * total;
  int32_t schemaExtSize = (withExtSchema(msg->tableType) && msg->pSchemaExt) ? sizeof(SSchemaExt) * numOfCols : 0;
  int32_t pColRefSize = (hasColRef(msg->tableType) && msg->pColRefs) ? sizeof(SColRef) * msg->numOfColRefs : 0;
  int32_t tbNameSize = strlen(msg->tbName) + 1;


  STableMeta *pTableMeta = taosMemoryCalloc(1, metaSize + schemaExtSize + pColRefSize + tbNameSize);
  QUERY_CHECK_NULL(pTableMeta, code, lino, _return, terrno);
  SSchemaExt *pSchemaExt = (SSchemaExt *)((char *)pTableMeta + metaSize);
  SColRef    *pColRef = (SColRef *)((char *)pTableMeta + metaSize + schemaExtSize);

  pTableMeta->vgId = isStb ? 0 : msg->vgId;
  pTableMeta->tableType = isStb ? TSDB_SUPER_TABLE : msg->tableType;
  pTableMeta->uid = isStb ? msg->suid : msg->tuid;
  pTableMeta->suid = msg->suid;
  pTableMeta->sversion = msg->sversion;
  pTableMeta->tversion = msg->tversion;
  pTableMeta->rversion = msg->rversion;
  pTableMeta->virtualStb = msg->virtualStb;
  pTableMeta->hasInheritors = msg->hasInheritors ? 1 : 0;
  pTableMeta->numOfColRefs = msg->numOfColRefs;
  pTableMeta->ownerId = msg->ownerId;
  pTableMeta->secureDelete = msg->secureDelete;

  pTableMeta->tableInfo.numOfTags = numOfTags;
  pTableMeta->tableInfo.precision = msg->precision;
  pTableMeta->tableInfo.numOfColumns = numOfCols;

  if (stripOwn) {
    queryPackVstbSchema(msg, pTableMeta->schema, pSchemaExt);
  } else {
    TAOS_MEMCPY(pTableMeta->schema, msg->pSchemas, sizeof(SSchema) * total);
  }
  if (withExtSchema(msg->tableType) && msg->pSchemaExt) {
    pTableMeta->schemaExt = pSchemaExt;
    if (!stripOwn) {
      TAOS_MEMCPY(pSchemaExt, msg->pSchemaExt, schemaExtSize);
    }
  } else {
    pTableMeta->schemaExt = NULL;
  }

  if (hasColRef(msg->tableType) && msg->pColRefs && !isStb) {
    pTableMeta->colRef = pColRef;
    memcpy(pTableMeta->colRef, msg->pColRefs, pColRefSize);
    code = queryCloneColRefTagConds(msg->pColRefs, msg->numOfColRefs, pTableMeta->colRef);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    pTableMeta->colRef = NULL;
  }

  // Populate series
  if (msg->numOfSeries > 0 && msg->pSeries && !isStb) {
    pTableMeta->numOfSeries = msg->numOfSeries;
    pTableMeta->seriesEntries = taosMemoryCalloc(msg->numOfSeries, sizeof(SSeriesEntry));
    if (pTableMeta->seriesEntries) {
      for (int32_t i = 0; i < msg->numOfSeries; ++i) {
        SSeriesEntry *dst = &pTableMeta->seriesEntries[i];
        SSeriesEntry *src = &msg->pSeries[i];
        tstrncpy(dst->alias, src->alias, TSDB_COL_NAME_LEN);
        tstrncpy(dst->sourceName, src->sourceName, TSDB_EXT_SOURCE_NAME_LEN);
        tstrncpy(dst->dbName, src->dbName, TSDB_DB_NAME_LEN);
        tstrncpy(dst->measurementName, src->measurementName, TSDB_TABLE_NAME_LEN);
        dst->tagCondLen = src->tagCondLen;
        dst->tagCondJson = src->tagCondJson ? taosStrdup(src->tagCondJson) : NULL;
      }
    }
  } else {
    pTableMeta->numOfSeries = 0;
    pTableMeta->seriesEntries = NULL;
  }

  bool hasPK = (numOfCols > 1) && (pTableMeta->schema[1].flags & COL_IS_KEY);
  for (int32_t i = 0; i < numOfCols; ++i) {
    pTableMeta->tableInfo.rowSize += pTableMeta->schema[i].bytes;
    if (hasPK && (i > 0)) {
      if ((pTableMeta->schema[i].flags & COL_IS_KEY)) {
        ++pTableMeta->tableInfo.numOfPKs;
      } else {
        hasPK = false;
      }
    }
  }

  char *pTbName = (char *)pTableMeta + metaSize + schemaExtSize + pColRefSize;
  tstrncpy(pTbName, msg->tbName, tbNameSize);

  qDebug("tb:%s, uid:%" PRIx64 " meta returned, type:%d vgId:%d db:%s stb:%s suid:%" PRIx64
         " sver:%d tver:%d"
         " tagNum:%d colNum:%d precision:%d rowSize:%d",
         msg->tbName, pTableMeta->uid, pTableMeta->tableType, pTableMeta->vgId, msg->dbFName, msg->stbName,
         pTableMeta->suid, pTableMeta->sversion, pTableMeta->tversion, pTableMeta->tableInfo.numOfTags,
         pTableMeta->tableInfo.numOfColumns, pTableMeta->tableInfo.precision, pTableMeta->tableInfo.rowSize);

  if (!isStb) {
    TSDB_CHECK_CODE(code = tCloneVtableReferenceExt(&msg->referenceExt, &pTableMeta->referenceExt), lino, _return);
  }
  *pMeta = pTableMeta;
  return code;

_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  queryFreeTableMeta(pTableMeta);
  return code;
}

int32_t queryProcessTableMetaRsp(void *output, char *msg, int32_t msgSize) {
  int32_t       code = 0;
  STableMetaRsp metaRsp = {0};

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessTableMetaRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    code = TSDB_CODE_TSC_INVALID_INPUT;
    goto PROCESS_META_OVER;
  }

  if (tDeserializeSTableMetaRsp(msg, msgSize, &metaRsp) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto PROCESS_META_OVER;
  }

  code = queryConvertTableMetaMsg(&metaRsp);
  if (code != TSDB_CODE_SUCCESS) {
    goto PROCESS_META_OVER;
  }

  bool isVirtual = (metaRsp.tableType == TSDB_VIRTUAL_NORMAL_TABLE ||
                    metaRsp.tableType == TSDB_VIRTUAL_CHILD_TABLE ||
                    metaRsp.virtualStb);
  if (!IS_SYS_DBNAME(metaRsp.dbFName) &&
      !tIsValidSchema(metaRsp.pSchemas, metaRsp.numOfColumns, metaRsp.numOfTags, isVirtual)) {
    code = TSDB_CODE_TSC_INVALID_VALUE;
    goto PROCESS_META_OVER;
  }

  STableMetaOutput *pOut = output;
  tstrncpy(pOut->dbFName, metaRsp.dbFName, TSDB_DB_FNAME_LEN);
  pOut->dbId = metaRsp.dbId;

  if (metaRsp.tableType == TSDB_CHILD_TABLE) {
    SET_META_TYPE_BOTH_TABLE(pOut->metaType);

    tstrncpy(pOut->ctbName, metaRsp.tbName, TSDB_TABLE_NAME_LEN);
    tstrncpy(pOut->tbName, metaRsp.stbName, TSDB_TABLE_NAME_LEN);

    pOut->ctbMeta.vgId = metaRsp.vgId;
    pOut->ctbMeta.tableType = metaRsp.tableType;
    pOut->ctbMeta.uid = metaRsp.tuid;
    pOut->ctbMeta.suid = metaRsp.suid;

    code = queryCreateTableMetaFromMsg(&metaRsp, true, &pOut->tbMeta);
  } else if (metaRsp.tableType == TSDB_VIRTUAL_CHILD_TABLE) {
    SET_META_TYPE_BOTH_VTABLE(pOut->metaType);

    tstrncpy(pOut->ctbName, metaRsp.tbName, TSDB_TABLE_NAME_LEN);
    tstrncpy(pOut->tbName, metaRsp.stbName, TSDB_TABLE_NAME_LEN);

    code = queryCreateVCTableMetaFromMsg(&metaRsp, &pOut->vctbMeta);
    if (TSDB_CODE_SUCCESS != code) {
      goto PROCESS_META_OVER;
    }
    code = queryCreateTableMetaFromMsg(&metaRsp, true, &pOut->tbMeta);
  } else {
    SET_META_TYPE_TABLE(pOut->metaType);
    tstrncpy(pOut->tbName, metaRsp.tbName, TSDB_TABLE_NAME_LEN);
    code = queryCreateTableMetaFromMsg(&metaRsp, (metaRsp.tableType == TSDB_SUPER_TABLE), &pOut->tbMeta);
  }

PROCESS_META_OVER:
  if (code != 0) {
    qError("failed to process table meta rsp since %s", tstrerror(code));
  }

  tFreeSTableMetaRsp(&metaRsp);
  return code;
}

static int32_t queryProcessTableNameRsp(void *output, char *msg, int32_t msgSize) {
  int32_t       code = 0;
  STableMetaRsp metaRsp = {0};

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessTableNameRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    code = TSDB_CODE_TSC_INVALID_INPUT;
    goto PROCESS_NAME_OVER;
  }

  if (tDeserializeSTableMetaRsp(msg, msgSize, &metaRsp) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto PROCESS_NAME_OVER;
  }

  code = queryConvertTableMetaMsg(&metaRsp);
  if (code != TSDB_CODE_SUCCESS) {
    goto PROCESS_NAME_OVER;
  }

  bool isVirtual = (metaRsp.tableType == TSDB_VIRTUAL_NORMAL_TABLE ||
                    metaRsp.tableType == TSDB_VIRTUAL_CHILD_TABLE ||
                    metaRsp.virtualStb);

  if (!IS_SYS_DBNAME(metaRsp.dbFName) &&
      !tIsValidSchema(metaRsp.pSchemas, metaRsp.numOfColumns, metaRsp.numOfTags, isVirtual)) {
    code = TSDB_CODE_TSC_INVALID_VALUE;
    goto PROCESS_NAME_OVER;
  }

  STableMetaOutput *pOut = output;
  tstrncpy(pOut->dbFName, metaRsp.dbFName, TSDB_DB_FNAME_LEN);
  pOut->dbId = metaRsp.dbId;

  if (metaRsp.tableType == TSDB_CHILD_TABLE) {
    SET_META_TYPE_BOTH_TABLE(pOut->metaType);

    tstrncpy(pOut->ctbName, metaRsp.tbName, TSDB_TABLE_NAME_LEN);
    tstrncpy(pOut->tbName, metaRsp.stbName, TSDB_TABLE_NAME_LEN);

    pOut->ctbMeta.vgId = metaRsp.vgId;
    pOut->ctbMeta.tableType = metaRsp.tableType;
    pOut->ctbMeta.uid = metaRsp.tuid;
    pOut->ctbMeta.suid = metaRsp.suid;

    code = queryCreateTableMetaExFromMsg(&metaRsp, true, &pOut->tbMeta);
  } else if (metaRsp.tableType == TSDB_VIRTUAL_CHILD_TABLE) {
    SET_META_TYPE_BOTH_VTABLE(pOut->metaType);

    tstrncpy(pOut->ctbName, metaRsp.tbName, TSDB_TABLE_NAME_LEN);
    tstrncpy(pOut->tbName, metaRsp.stbName, TSDB_TABLE_NAME_LEN);

    code = queryCreateVCTableMetaFromMsg(&metaRsp, &pOut->vctbMeta);
    if (TSDB_CODE_SUCCESS != code) {
      goto PROCESS_NAME_OVER;
    }

    code = queryCreateTableMetaExFromMsg(&metaRsp, true, &pOut->tbMeta);
  } else {
    SET_META_TYPE_TABLE(pOut->metaType);
    tstrncpy(pOut->tbName, metaRsp.tbName, TSDB_TABLE_NAME_LEN);
    code = queryCreateTableMetaExFromMsg(&metaRsp, (metaRsp.tableType == TSDB_SUPER_TABLE), &pOut->tbMeta);
  }

PROCESS_NAME_OVER:
  if (code != 0) {
    qError("failed to process table name rsp since %s", tstrerror(code));
  }

  tFreeSTableMetaRsp(&metaRsp);
  return code;
}

int32_t queryProcessQnodeListRsp(void *output, char *msg, int32_t msgSize) {
  SQnodeListRsp out = {0};
  int32_t       code = 0;

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessQnodeListRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    code = TSDB_CODE_TSC_INVALID_INPUT;
    return code;
  }

  out.qnodeList = (SArray *)output;
  if (tDeserializeSQnodeListRsp(msg, msgSize, &out) != 0) {
    qError("invalid qnode list rsp msg, msgSize:%d", msgSize);
    code = TSDB_CODE_INVALID_MSG;
    return code;
  }

  return code;
}

int32_t queryProcessDnodeListRsp(void *output, char *msg, int32_t msgSize) {
  SDnodeListRsp out = {0};
  int32_t       code = 0;

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessDnodeListRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    code = TSDB_CODE_TSC_INVALID_INPUT;
    return code;
  }

  if (tDeserializeSDnodeListRsp(msg, msgSize, &out) != 0) {
    qError("invalid dnode list rsp msg, msgSize:%d", msgSize);
    code = TSDB_CODE_INVALID_MSG;
    return code;
  }

  *(SArray **)output = out.dnodeList;

  return code;
}

int32_t queryProcessGetSerVerRsp(void *output, char *msg, int32_t msgSize) {
  SServerVerRsp out = {0};
  int32_t       code = 0;

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetSerVerRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    code = TSDB_CODE_TSC_INVALID_INPUT;
    return code;
  }

  if (tDeserializeSServerVerRsp(msg, msgSize, &out) != 0) {
    qError("invalid svr ver rsp msg, msgSize:%d", msgSize);
    code = TSDB_CODE_INVALID_MSG;
    return code;
  }

  *(char **)output = taosStrdup(out.ver);
  if (NULL == *(char **)output) {
    return terrno;
  }

  return code;
}

int32_t queryProcessGetDbCfgRsp(void *output, char *msg, int32_t msgSize) {
  SDbCfgRsp out = {0};

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetDbCfgRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  if (tDeserializeSDbCfgRsp(msg, msgSize, &out) != 0) {
    qError("tDeserializeSDbCfgRsp failed, msgSize:%d, dbCfgRsp:%lu", msgSize, sizeof(out));
    return TSDB_CODE_INVALID_MSG;
  }

  memcpy(output, &out, sizeof(out));

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessGetIndexRsp(void *output, char *msg, int32_t msgSize) {
  SUserIndexRsp out = {0};

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetIndexRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  if (tDeserializeSUserIndexRsp(msg, msgSize, &out) != 0) {
    qError("tDeserializeSUserIndexRsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }

  memcpy(output, &out, sizeof(out));

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessRetrieveFuncRsp(void *output, char *msg, int32_t msgSize) {
  SRetrieveFuncRsp out = {0};

  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessRetrieveFuncRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  if (tDeserializeSRetrieveFuncRsp(msg, msgSize, &out) != 0) {
    qError("tDeserializeSRetrieveFuncRsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }

  if (1 != out.numOfFuncs) {
    qError("invalid func num returned, numOfFuncs:%d", out.numOfFuncs);
    return TSDB_CODE_INVALID_MSG;
  }

  SFuncInfo *funcInfo = taosArrayGet(out.pFuncInfos, 0);

  memcpy(output, funcInfo, sizeof(*funcInfo));
  taosArrayDestroy(out.pFuncInfos);
  taosArrayDestroy(out.pFuncExtraInfos);

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessGetUserAuthRsp(void *output, char *msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetUserAuthRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  if (tDeserializeSGetUserAuthRsp(msg, msgSize, (SGetUserAuthRsp *)output) != 0) {
    qError("tDeserializeSGetUserAuthRsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessGetTbIndexRsp(void *output, char *msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetTbIndexRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  STableIndexRsp *out = (STableIndexRsp *)output;
  if (tDeserializeSTableIndexRsp(msg, msgSize, out) != 0) {
    qError("tDeserializeSTableIndexRsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessGetTbCfgRsp(void *output, char *msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetTbCfgRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  STableCfgRsp *out = taosMemoryCalloc(1, sizeof(STableCfgRsp));
  if(out == NULL) {
    return terrno;
  }
  if (tDeserializeSTableCfgRsp(msg, msgSize, out) != 0) {
    qError("tDeserializeSTableCfgRsp failed, msgSize:%d", msgSize);
    tFreeSTableCfgRsp(out);
    taosMemoryFree(out);
    return TSDB_CODE_INVALID_MSG;
  }

  *(STableCfgRsp **)output = out;

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessGetViewMetaRsp(void *output, char *msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetViewMetaRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  SViewMetaRsp *out = taosMemoryCalloc(1, sizeof(SViewMetaRsp));
  if (out == NULL) {
    return terrno;
  }
  if (tDeserializeSViewMetaRsp(msg, msgSize, out) != 0) {
    qError("tDeserializeSViewMetaRsp failed, msgSize:%d", msgSize);
    tFreeSViewMetaRsp(out);
    taosMemoryFree(out);
    return TSDB_CODE_INVALID_MSG;
  }

  qDebugL("view meta recved, dbFName:%s, view:%s, querySQL:%s", out->dbFName, out->name, out->querySql);

  *(SViewMetaRsp **)output = out;

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessGetTbTSMARsp(void* output, char* msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetTbTSMARsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  if (tDeserializeTableTSMAInfoRsp(msg, msgSize, output) != 0) {
    qError("tDeserializeTbTSMARsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t queryProcessGetRsmaRsp(void* output, char* msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetRsmaRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  if (tDeserializeRsmaInfoRsp(msg, msgSize, output) != 0) {
    qError("tDeserializeRsmaInfoRsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t queryProcessGetStreamCreateSqlRsp(void* output, char* msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetStreamCreateSqlRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg,
           msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  int32_t code = tDeserializeGetStreamCreateSqlRsp(msg, msgSize, (SGetStreamCreateSqlRsp*)output);
  if (code != 0) {
    qError("tDeserializeGetStreamCreateSqlRsp failed, msgSize:%d, code:%s", msgSize, tstrerror(code));
    return TSDB_CODE_INVALID_MSG;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessStreamProgressRsp(void* output, char* msg, int32_t msgSize) {
  if (!output || !msg || msgSize <= 0) {
    qError("queryProcessStreamProgressRsp: invalid input param, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  if (tDeserializeSStreamProgressRsp(msg, msgSize, output) != 0) {
    qError("tDeserializeStreamProgressRsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessVSubTablesRsp(void* output, char* msg, int32_t msgSize) {
  if (!output || !msg || msgSize <= 0) {
    qError("queryProcessVSubTablesRsp input error, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  SVSubTablesRsp* pRsp = (SVSubTablesRsp*)output;
  int32_t code = tDeserializeSVSubTablesRsp(msg, msgSize, pRsp);
  if (code != 0) {
    qError("tDeserializeSVSubTablesRsp failed, msgSize: %d, error:%d", msgSize, code);
    return code;
  }
  
  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessVStbRefDbsRsp(void* output, char* msg, int32_t msgSize) {
  if (!output || !msg || msgSize <= 0) {
    qError("queryProcessVStbRefDbsRsp input error, output:%p, msg:%p, msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  SVStbRefDbsRsp * pRsp = (SVStbRefDbsRsp*)output;
  int32_t code = tDeserializeSVStbRefDbsRsp(msg, msgSize, pRsp);
  if (code != 0) {
    qError("tDeserializeSVStbRefDbsRsp failed, msgSize: %d, error:%d", msgSize, code);
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t queryBuildGetExtSourceMsg(void* input, char** msg, int32_t msgSize, int32_t* msgLen,
                                   void* (*mallcFp)(int64_t), void (*freeFp)(void*)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);

  SGetExtSourceReq req = {0};
  tstrncpy(req.source_name, (const char*)input, TSDB_EXT_SOURCE_NAME_LEN);

  int32_t bufLen = tSerializeSGetExtSourceReq(NULL, 0, &req);
  void*   pBuf   = (*mallcFp)(bufLen);
  if (NULL == pBuf) return terrno;

  int32_t ret = tSerializeSGetExtSourceReq(pBuf, bufLen, &req);
  if (ret < 0) {
    if (freeFp) (*freeFp)(pBuf);
    return ret;
  }

  *msg    = (char*)pBuf;
  *msgLen = bufLen;
  return TSDB_CODE_SUCCESS;
}

int32_t queryProcessGetExtSourceRsp(void* output, char* msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) {
    qError("queryProcessGetExtSourceRsp: invalid param, output:%p msg:%p msgSize:%d", output, msg, msgSize);
    return TSDB_CODE_TSC_INVALID_INPUT;
  }

  SGetExtSourceRsp out = {0};
  if (tDeserializeSGetExtSourceRsp(msg, msgSize, &out) != 0) {
    qError("tDeserializeSGetExtSourceRsp failed, msgSize:%d", msgSize);
    return TSDB_CODE_INVALID_MSG;
  }

  TAOS_MEMCPY(output, &out, sizeof(out));
  return TSDB_CODE_SUCCESS;
}

static int32_t queryBuildCqSourceBindingMsg(void* input, char** msg, int32_t msgSize, int32_t* msgLen,
                                           void* (*mallocFp)(int64_t), void (*freeFp)(void*)) {
  QUERY_PARAM_CHECK(input);
  QUERY_PARAM_CHECK(msg);
  QUERY_PARAM_CHECK(msgLen);
  SCqGetSourceBindingReq request = {.protocolVersion = CQ_PROTOCOL_VERSION};
  tstrncpy(request.sourceName, input, sizeof(request.sourceName));
  int32_t length = tSerializeSCqGetSourceBindingReq(NULL, 0, &request);
  if (length < 0) return length;
  char* buffer = mallocFp(length);
  if (NULL == buffer) return terrno;
  int32_t code = tSerializeSCqGetSourceBindingReq(buffer, length, &request);
  if (code < 0) {
    if (NULL != freeFp) freeFp(buffer);
    return code;
  }
  *msg = buffer;
  *msgLen = length;
  qDebug("CQ source binding request built, source:%s", request.sourceName);
  return TSDB_CODE_SUCCESS;
}

static int32_t queryProcessCqSourceBindingRsp(void* output, char* msg, int32_t msgSize) {
  if (NULL == output || NULL == msg || msgSize <= 0) return TSDB_CODE_TSC_INVALID_INPUT;
  SCqGetSourceBindingRsp response = {0};
  int32_t code = tDeserializeSCqGetSourceBindingRsp(msg, msgSize, &response);
  if (TSDB_CODE_SUCCESS != code) {
    qError("CQ source binding response rejected, code:%s", tstrerror(code));
    return code;
  }
  *(SGetExtSourceRsp*)output = response.source;
  return TSDB_CODE_SUCCESS;
}

static void initQueryMsgHandlers(void) {
  queryBuildMsg[TMSG_INDEX(TDMT_MND_CQ_GET_SOURCE_BINDING)] = queryBuildCqSourceBindingMsg;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_CQ_GET_SOURCE_BINDING)] = queryProcessCqSourceBindingRsp;
  queryBuildMsg[TMSG_INDEX(TDMT_VND_TABLE_META)] = queryBuildTableMetaReqMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_VND_TABLE_NAME)] = queryBuildTableMetaReqMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_TABLE_META)] = queryBuildTableMetaReqMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_USE_DB)] = queryBuildUseDbMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_QNODE_LIST)] = queryBuildQnodeListMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_DNODE_LIST)] = queryBuildDnodeListMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_DB_CFG)] = queryBuildGetDBCfgMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_INDEX)] = queryBuildGetIndexMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_RETRIEVE_FUNC)] = queryBuildRetrieveFuncMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_USER_AUTH)] = queryBuildGetUserAuthMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_TABLE_INDEX)] = queryBuildGetTbIndexMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_VND_TABLE_CFG)] = queryBuildGetTbCfgMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_TABLE_CFG)] = queryBuildGetTbCfgMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_SERVER_VERSION)] = queryBuildGetSerVerMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_VIEW_META)] = queryBuildGetViewMetaMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_TABLE_TSMA)] = queryBuildGetTableTSMAMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_TSMA)] = queryBuildGetTSMAMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_RSMA)] = queryBuildGetRsmaMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_STREAM_PROGRESS)] = queryBuildGetStreamProgressMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_STREAM_CREATE_SQL)] = queryBuildGetStreamCreateSqlMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_VND_VSUBTABLES_META)] = queryBuildVSubTablesMsg;
  queryBuildMsg[TMSG_INDEX(TDMT_VND_VSTB_REF_DBS)] = queryBuildVStbRefDBsMsg;

  queryProcessMsgRsp[TMSG_INDEX(TDMT_VND_TABLE_META)] = queryProcessTableMetaRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_VND_TABLE_NAME)] = queryProcessTableNameRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_TABLE_META)] = queryProcessTableMetaRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_USE_DB)] = queryProcessUseDBRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_QNODE_LIST)] = queryProcessQnodeListRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_DNODE_LIST)] = queryProcessDnodeListRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_DB_CFG)] = queryProcessGetDbCfgRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_INDEX)] = queryProcessGetIndexRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_RETRIEVE_FUNC)] = queryProcessRetrieveFuncRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_USER_AUTH)] = queryProcessGetUserAuthRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_TABLE_INDEX)] = queryProcessGetTbIndexRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_VND_TABLE_CFG)] = queryProcessGetTbCfgRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_TABLE_CFG)] = queryProcessGetTbCfgRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_SERVER_VERSION)] = queryProcessGetSerVerRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_VIEW_META)] = queryProcessGetViewMetaRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_TABLE_TSMA)] = queryProcessGetTbTSMARsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_TSMA)] = queryProcessGetTbTSMARsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_RSMA)] = queryProcessGetRsmaRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_STREAM_PROGRESS)] = queryProcessStreamProgressRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_STREAM_CREATE_SQL)] = queryProcessGetStreamCreateSqlRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_VND_VSUBTABLES_META)] = queryProcessVSubTablesRsp;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_VND_VSTB_REF_DBS)] = queryProcessVStbRefDbsRsp;
  queryBuildMsg[TMSG_INDEX(TDMT_MND_GET_EXT_SOURCE)]           = queryBuildGetExtSourceMsg;
  queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_GET_EXT_SOURCE)]      = queryProcessGetExtSourceRsp;
}

void initQueryModuleMsgHandle(void) {
  static TdThreadOnce once = PTHREAD_ONCE_INIT;
  (void)taosThreadOnce(&once, initQueryMsgHandlers);
}

#pragma GCC diagnostic pop
