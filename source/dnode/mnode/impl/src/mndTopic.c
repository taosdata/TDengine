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

#include "mndTopic.h"
#include "audit.h"
#include "mndConsumer.h"
#include "mndDb.h"
#include "mndDnode.h"
#include "mndMnode.h"
#include "mndPrivilege.h"
#include "mndShow.h"
#include "mndCq.h"
#include "mndStb.h"
#include "mndSubscribe.h"
#include "mndTrans.h"
#include "mndUser.h"
#include "mndVgroup.h"
#include "osMemPool.h"
#include "parser.h"
#include "tlockfree.h"
#include "tname.h"
#include "tcoding.h"  // ZIGZAGD used by the bounded topic-row decoders below

#define MND_TOPIC_VER_SUPPORT_OWNER 4
#define MND_TOPIC_VER_SUPPORT_CQ    5
#define MND_TOPIC_VER_NUMBER        MND_TOPIC_VER_SUPPORT_CQ
#define MND_TOPIC_RESERVE_SIZE      64

SHashObj *topicsToReload = NULL;

SSdbRaw *mndTopicActionEncode(SMqTopicObj *pTopic);
SSdbRow *mndTopicActionDecode(SSdbRaw *pRaw);

static int32_t mndTopicActionInsert(SSdb *pSdb, SMqTopicObj *pTopic);
static int32_t mndTopicActionDelete(SSdb *pSdb, SMqTopicObj *pTopic);
static int32_t mndTopicActionUpdate(SSdb *pSdb, SMqTopicObj *pOldTopic, SMqTopicObj *pNewTopic);
static int32_t mndProcessCreateTopicReq(SRpcMsg *pReq);
static int32_t mndProcessDropTopicReq(SRpcMsg *pReq);

static int32_t mndRetrieveTopic(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rows);
static void    mndCancelGetNextTopic(SMnode *pMnode, void *pIter);
static int32_t processAst(SMqTopicObj *topicObj, const char *ast);

static int32_t mndTopicClassifyFileVersion(const SSdb *pSdb, const SSdbRaw *pRaw,
                                           int32_t *fileVersion) {
  (void)pSdb;
  if (pRaw == NULL || pRaw->pData == NULL || pRaw->dataLen < 0 || fileVersion == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t offset = TSDB_TOPIC_FNAME_LEN + TSDB_DB_FNAME_LEN + TSDB_USER_LEN +
                   3 * (int32_t)sizeof(int64_t) + (int32_t)sizeof(int64_t) +
                   (int32_t)sizeof(int32_t);
  if (offset + (int32_t)sizeof(int8_t) > pRaw->dataLen) return TSDB_CODE_INVALID_MSG;
  int8_t subtype = 0;
  memcpy(&subtype, pRaw->pData + offset, sizeof(subtype));
  *fileVersion = subtype == TOPIC_SUB_TYPE__CQ ? SDB_FILE_VERSION_CURRENT : SDB_FILE_VERSION_INITIAL;
  return 0;
}

int32_t mndInitTopic(SMnode *pMnode) {
  SSdbTable table = {
      .sdbType = SDB_TOPIC,
      .keyType = SDB_KEY_BINARY,
      .encodeFp = (SdbEncodeFp)mndTopicActionEncode,
      .decodeFp = (SdbDecodeFp)mndTopicActionDecode,
      .insertFp = (SdbInsertFp)mndTopicActionInsert,
      .updateFp = (SdbUpdateFp)mndTopicActionUpdate,
      .deleteFp = (SdbDeleteFp)mndTopicActionDelete,
      .classifyFileVersionFp = mndTopicClassifyFileVersion,
  };

  if (pMnode == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_CREATE_TOPIC, mndProcessCreateTopicReq);
  mndSetMsgHandle(pMnode, TDMT_MND_TMQ_DROP_TOPIC, mndProcessDropTopicReq);

  mndAddShowRetrieveHandle(pMnode, TSDB_MGMT_TABLE_TOPICS, mndRetrieveTopic);
  mndAddShowFreeIterHandle(pMnode, TSDB_MGMT_TABLE_TOPICS, mndCancelGetNextTopic);

  return sdbSetTable(pMnode->pSdb, table);
}

void mndCleanupTopic(SMnode *pMnode) {}

void mndDestroyTopic(SMqTopicObj *topic) {
  if (topic == NULL) return;
  taosMemoryFreeClear(topic->sql);
  taosMemoryFreeClear(topic->physicalPlan);
  taosMemoryFreeClear(topic->schema.pSchema);
  if (topic->cqDefinition != NULL) {
    cqDestroyDefinition(topic->cqDefinition);
    taosMemoryFreeClear(topic->cqDefinition);
  }
}

static int32_t mndTopicValidateCq(const SMqTopicObj *topic) {
  if (memchr(topic->name, '\0', sizeof(topic->name)) == NULL ||
      memchr(topic->db, '\0', sizeof(topic->db)) == NULL ||
      memchr(topic->createUser, '\0', sizeof(topic->createUser)) == NULL ||
      memchr(topic->stbName, '\0', sizeof(topic->stbName)) == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (topic->subType == TOPIC_SUB_TYPE__CQ) {
    if (topic->instanceId == 0 || topic->uid == 0 || topic->cqDefinition == NULL) {
      return TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
    return cqValidateDefinitionStructure(topic->cqDefinition);
  }
  return topic->instanceId == 0 && topic->cqDefinition == NULL ? 0 : TSDB_CODE_TMQ_CQ_STALE_STATE;
}

void mndTopicGetShowName(const char *fullTopic, char *topic) {
  if (fullTopic == NULL) {
    return;
  }
  char *tmp = strchr(fullTopic, '.');
  if (tmp == NULL) {
    tstrncpy(topic, fullTopic, TSDB_TOPIC_FNAME_LEN);
  } else {
    tstrncpy(topic, tmp + 1, TSDB_TOPIC_FNAME_LEN);
  }
}
SSdbRaw *mndTopicActionEncode(SMqTopicObj *pTopic) {
  if (pTopic == NULL) {
    return NULL;
  }
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;

  code = mndTopicValidateCq(pTopic);
  if (code != 0 || pTopic->sqlLen < 0 || pTopic->sqlLen > CQ_MAX_SQL_TEXT_BYTES ||
      (pTopic->sqlLen > 0 && pTopic->sql == NULL)) {
    terrno = code != 0 ? code : TSDB_CODE_INVALID_MSG;
    return NULL;
  }

  int32_t cqLength = 0;
  if (pTopic->cqDefinition != NULL) {
    cqLength = tSerializeSCqDefinition(NULL, 0, pTopic->cqDefinition);
    if (cqLength <= 0) {
      terrno = cqLength < 0 ? cqLength : TSDB_CODE_INVALID_MSG;
      return NULL;
    }
  }

  void *  swBuf = NULL;
  int32_t physicalPlanLen = 0;
  if (pTopic->physicalPlan) {
    physicalPlanLen = strlen(pTopic->physicalPlan) + 1;
  }

  int32_t schemaLen = 0;
  if (pTopic->schema.nCols) {
    schemaLen = taosEncodeSSchemaWrapper(NULL, &pTopic->schema);
  }

  int64_t size = (int64_t)sizeof(SMqTopicObj) + physicalPlanLen + pTopic->sqlLen + schemaLen +
                 MND_TOPIC_RESERVE_SIZE + cqLength;
  if (size > INT32_MAX - (int32_t)sizeof(SSdbRaw) ||
      (pTopic->subType == TOPIC_SUB_TYPE__CQ && size > SDB_CQ_MAX_RAW_BYTES)) {
    terrno = TSDB_CODE_OUT_OF_RANGE;
    return NULL;
  }
  SSdbRaw *pRaw = sdbAllocRaw(SDB_TOPIC, MND_TOPIC_VER_NUMBER, (int32_t)size);
  if (pRaw == NULL) {
    goto TOPIC_ENCODE_OVER;
  }

  int32_t dataPos = 0;
  SDB_SET_BINARY(pRaw, dataPos, pTopic->name, TSDB_TOPIC_FNAME_LEN, TOPIC_ENCODE_OVER);
  SDB_SET_BINARY(pRaw, dataPos, pTopic->db, TSDB_DB_FNAME_LEN, TOPIC_ENCODE_OVER);
  SDB_SET_BINARY(pRaw, dataPos, pTopic->createUser, TSDB_USER_LEN, TOPIC_ENCODE_OVER);
  SDB_SET_INT64(pRaw, dataPos, pTopic->createTime, TOPIC_ENCODE_OVER);
  SDB_SET_INT64(pRaw, dataPos, pTopic->updateTime, TOPIC_ENCODE_OVER);
  SDB_SET_INT64(pRaw, dataPos, pTopic->uid, TOPIC_ENCODE_OVER);
  SDB_SET_INT64(pRaw, dataPos, pTopic->dbUid, TOPIC_ENCODE_OVER);
  SDB_SET_INT32(pRaw, dataPos, pTopic->version, TOPIC_ENCODE_OVER);
  SDB_SET_INT8(pRaw, dataPos, pTopic->subType, TOPIC_ENCODE_OVER);
  SDB_SET_INT8(pRaw, dataPos, pTopic->withMeta, TOPIC_ENCODE_OVER);

  SDB_SET_INT64(pRaw, dataPos, pTopic->stbUid, TOPIC_ENCODE_OVER);
  SDB_SET_BINARY(pRaw, dataPos, pTopic->stbName, TSDB_TABLE_FNAME_LEN, TOPIC_ENCODE_OVER);
  SDB_SET_INT32(pRaw, dataPos, pTopic->sqlLen, TOPIC_ENCODE_OVER);
  SDB_SET_BINARY(pRaw, dataPos, pTopic->sql, pTopic->sqlLen, TOPIC_ENCODE_OVER);
  SDB_SET_INT32(pRaw, dataPos, physicalPlanLen, TOPIC_ENCODE_OVER);
  if (physicalPlanLen) {
    SDB_SET_BINARY(pRaw, dataPos, pTopic->physicalPlan, physicalPlanLen, TOPIC_ENCODE_OVER);
  }
  SDB_SET_INT32(pRaw, dataPos, schemaLen, TOPIC_ENCODE_OVER);
  if (schemaLen) {
    swBuf = taosMemoryMalloc(schemaLen);
    if (swBuf == NULL) {
      goto TOPIC_ENCODE_OVER;
    }
    void *aswBuf = swBuf;
    if (taosEncodeSSchemaWrapper(&aswBuf, &pTopic->schema) < 0) {
      goto TOPIC_ENCODE_OVER;
    }
    SDB_SET_BINARY(pRaw, dataPos, swBuf, schemaLen, TOPIC_ENCODE_OVER);
  }
  SDB_SET_INT64(pRaw, dataPos, pTopic->ownerId, TOPIC_ENCODE_OVER); // since ver 4
  SDB_SET_INT64(pRaw, dataPos, pTopic->instanceId, TOPIC_ENCODE_OVER);
  SDB_SET_INT32(pRaw, dataPos, cqLength, TOPIC_ENCODE_OVER);
  if (cqLength > 0) {
    int32_t encoded = tSerializeSCqDefinition(pRaw->pData + dataPos, cqLength, pTopic->cqDefinition);
    if (encoded != cqLength) {
      terrno = encoded < 0 ? encoded : TSDB_CODE_INVALID_MSG;
      goto TOPIC_ENCODE_OVER;
    }
    dataPos += cqLength;
  }
  SDB_SET_RESERVE(pRaw, dataPos, MND_TOPIC_RESERVE_SIZE, TOPIC_ENCODE_OVER);
  SDB_SET_DATALEN(pRaw, dataPos, TOPIC_ENCODE_OVER);

  terrno = TSDB_CODE_SUCCESS;

TOPIC_ENCODE_OVER:
  if (swBuf) taosMemoryFree(swBuf);
  if (terrno != TSDB_CODE_SUCCESS) {
    mError("topic:%s, failed to encode to raw:%p since %s", pTopic->name, pRaw, terrstr());
    sdbFreeRaw(pRaw);
    return NULL;
  }

  mDebug("topic:%s, encode to raw:%p, row:%p", pTopic->name, pRaw, pTopic);
  return pRaw;
}

// ---------------------------------------------------------------------------
// Bounded helpers for decoding an sdb topic row payload.
//
// These mirror the on-disk encoding produced by the TMQ topic encoder but never
// read past bufEnd and bound every fixed-size destination. This closes the heap
// over-read / over-allocation / over-write reported in security finding "item 240"
// for mndTopicActionDecode (sqlLen, the legacy AST length, and the SSchemaWrapper
// nCols / column-name handling).
// ---------------------------------------------------------------------------
#define TMQ_TOPIC_AST_MAX_LEN (16 * 1024 * 1024)
#define TMQ_TOPIC_SCHEMA_MAX_COLS 4096
// Hard cap on the size of a topic's persisted SQL. This must be at least as large as any
// legitimate topic SQL the system can create (the server-side SQL length is bounded by the
// configured maxSQLLength, whose documented maximum is 64MB). Capping it here prevents a
// crafted/truncated raw from requesting a near-INT32_MAX allocation in mndTopicActionDecode
// before the SDB_GET_BINARY length check runs (resource-exhaustion DoS, security finding "item 240").
#define TMQ_TOPIC_SQL_MAX_LEN CQ_MAX_SQL_TEXT_BYTES
#define MQ_TOPIC_NEED(buf, bufEnd, n) ((const uint8_t *)(buf) + (n) <= (const uint8_t *)(bufEnd))

static const void *tTopicDecodeVarintU(const void *buf, const void *bufEnd, uint64_t *pVal) {
  *pVal = 0;
  for (int32_t i = 0; i < 10; i++) {
    if ((const uint8_t *)buf + i >= (const uint8_t *)bufEnd) return NULL;
    uint8_t b = ((const uint8_t *)buf)[i];
    if (b < 0x80) {
      *pVal |= ((uint64_t)b) << (7 * i);
      return (const uint8_t *)buf + i + 1;
    }
    *pVal |= ((uint64_t)(b & 0x7F)) << (7 * i);
  }
  return NULL;
}

// Bounded string-into-fixed-buffer decode (mirrors taosDecodeStringTo): the
// declared length is validated against both the source buffer and the destination
// capacity, leaving room for the NUL terminator.
static const void *tTopicDecodeStrTo(const void *buf, const void *bufEnd, char *dest, int32_t destCap) {
  uint64_t size = 0;
  buf = tTopicDecodeVarintU(buf, bufEnd, &size);
  if (buf == NULL) return NULL;
  if (size > (uint64_t)((const uint8_t *)bufEnd - (const uint8_t *)buf)) return NULL;  // source over-read
  if (size >= (uint64_t)destCap) return NULL;                                          // dest overflow (keep '\0')
  if (size > 0) memcpy(dest, buf, (size_t)size);
  dest[size] = '\0';
  return (const uint8_t *)buf + size;
}

static const void *tTopicDecodeI8(const void *buf, const void *bufEnd, int8_t *v) {
  if (!MQ_TOPIC_NEED(buf, bufEnd, 1)) return NULL;
  *v = ((const int8_t *)buf)[0];
  return (const uint8_t *)buf + 1;
}

// Fixed 16-bit field: read little-endian then undo the zigzag applied on encode.
static const void *tTopicDecodeI16(const void *buf, const void *bufEnd, int16_t *v) {
  if (!MQ_TOPIC_NEED(buf, bufEnd, 2)) return NULL;
  uint16_t u = 0;
  memcpy(&u, buf, 2);
  *v = (int16_t)ZIGZAGD(int16_t, u);
  return (const uint8_t *)buf + 2;
}

// Fixed 32-bit field: read little-endian then undo the zigzag applied on encode.
static const void *tTopicDecodeI32(const void *buf, const void *bufEnd, int32_t *v) {
  if (!MQ_TOPIC_NEED(buf, bufEnd, 4)) return NULL;
  uint32_t u = 0;
  memcpy(&u, buf, 4);
  *v = (int32_t)ZIGZAGD(int32_t, u);
  return (const uint8_t *)buf + 4;
}

// Bounded, byte-compatible replacement for taosDecodeSSchemaWrapper:
// variant-i32 nCols/version, fixed i8/i8/i32/i16 per column, then a
// length-prefixed name, with every read capped to bufEnd and the name to its buffer.
static const void *tDecodeSchemaWrapperSafe(const void *buf, const void *bufEnd, SSchemaWrapper *pSW) {
  uint64_t u = 0;
  buf = tTopicDecodeVarintU(buf, bufEnd, &u);  // nCols (variant i32, zigzag)
  if (buf == NULL) return NULL;
  pSW->nCols = (int32_t)ZIGZAGD(int32_t, u);
  buf = tTopicDecodeVarintU(buf, bufEnd, &u);  // version (variant i32, zigzag)
  if (buf == NULL) return NULL;
  pSW->version = (int32_t)ZIGZAGD(int32_t, u);

  if (pSW->nCols < 0 || pSW->nCols > TMQ_TOPIC_SCHEMA_MAX_COLS) return NULL;
  if (pSW->nCols > 0) {
    pSW->pSchema = (SSchema *)taosMemoryCalloc(pSW->nCols, sizeof(SSchema));
    if (pSW->pSchema == NULL) return NULL;
    for (int32_t i = 0; i < pSW->nCols; i++) {
      const void *r = tTopicDecodeI8(buf, bufEnd, &pSW->pSchema[i].type);
      if (r == NULL) goto TOPIC_SCHEMA_DECODE_ERR;
      buf = r;
      r = tTopicDecodeI8(buf, bufEnd, &pSW->pSchema[i].flags);
      if (r == NULL) goto TOPIC_SCHEMA_DECODE_ERR;
      buf = r;
      r = tTopicDecodeI32(buf, bufEnd, &pSW->pSchema[i].bytes);
      if (r == NULL) goto TOPIC_SCHEMA_DECODE_ERR;
      buf = r;
      r = tTopicDecodeI16(buf, bufEnd, &pSW->pSchema[i].colId);
      if (r == NULL) goto TOPIC_SCHEMA_DECODE_ERR;
      buf = r;
      r = tTopicDecodeStrTo(buf, bufEnd, pSW->pSchema[i].name, (int32_t)sizeof(pSW->pSchema[i].name));
      if (r == NULL) goto TOPIC_SCHEMA_DECODE_ERR;
      buf = r;
    }
  } else {
    pSW->pSchema = NULL;
  }
  return buf;

  // A malformed/truncated raw may fail mid-column; since pSW->pSchema is already
  // heap-allocated (and the caller frees only pRow, not this detached pointer), free
  // it here and null it to avoid a leak on the decode-failure path (up to
  // TMQ_TOPIC_SCHEMA_MAX_COLS * sizeof(SSchema) bytes).
TOPIC_SCHEMA_DECODE_ERR:
  taosMemoryFreeClear(pSW->pSchema);
  return NULL;
}

SSdbRow *mndTopicActionDecode(SSdbRaw *pRaw) {
  if (pRaw == NULL || pRaw->type != SDB_TOPIC || pRaw->dataLen <= 0) {
    terrno = TSDB_CODE_INVALID_MSG;
    return NULL;
  }
  int32_t code = 0;
  int32_t lino = 0;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  SSdbRow *    pRow = NULL;
  SMqTopicObj *pTopic = NULL;
  void *       buf = NULL;
  char*        ast = NULL;

  int8_t sver = 0;
  if (sdbGetRawSoftVer(pRaw, &sver) != 0) goto TOPIC_DECODE_OVER;

  if (sver < 1 || sver > MND_TOPIC_VER_NUMBER) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto TOPIC_DECODE_OVER;
  }

  pRow = sdbAllocRow(sizeof(SMqTopicObj));
  if (pRow == NULL) goto TOPIC_DECODE_OVER;

  pTopic = sdbGetRowObj(pRow);
  if (pTopic == NULL) goto TOPIC_DECODE_OVER;

  int32_t len = 0;
  int32_t dataPos = 0;
  SDB_GET_BINARY(pRaw, dataPos, pTopic->name, TSDB_TOPIC_FNAME_LEN, TOPIC_DECODE_OVER);
  SDB_GET_BINARY(pRaw, dataPos, pTopic->db, TSDB_DB_FNAME_LEN, TOPIC_DECODE_OVER);
  if (sver >= 2) {
    SDB_GET_BINARY(pRaw, dataPos, pTopic->createUser, TSDB_USER_LEN, TOPIC_DECODE_OVER);
  }
  SDB_GET_INT64(pRaw, dataPos, &pTopic->createTime, TOPIC_DECODE_OVER);
  SDB_GET_INT64(pRaw, dataPos, &pTopic->updateTime, TOPIC_DECODE_OVER);
  SDB_GET_INT64(pRaw, dataPos, &pTopic->uid, TOPIC_DECODE_OVER);
  SDB_GET_INT64(pRaw, dataPos, &pTopic->dbUid, TOPIC_DECODE_OVER);
  SDB_GET_INT32(pRaw, dataPos, &pTopic->version, TOPIC_DECODE_OVER);
  SDB_GET_INT8(pRaw, dataPos, &pTopic->subType, TOPIC_DECODE_OVER);
  SDB_GET_INT8(pRaw, dataPos, &pTopic->withMeta, TOPIC_DECODE_OVER);
  if (sver < MND_TOPIC_VER_SUPPORT_CQ && pTopic->subType == TOPIC_SUB_TYPE__CQ) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    goto TOPIC_DECODE_OVER;
  }

  SDB_GET_INT64(pRaw, dataPos, &pTopic->stbUid, TOPIC_DECODE_OVER);
  if (sver >= 3) {
    SDB_GET_BINARY(pRaw, dataPos, pTopic->stbName, TSDB_TABLE_FNAME_LEN, TOPIC_DECODE_OVER);
  }
  SDB_GET_INT32(pRaw, dataPos, &pTopic->sqlLen, TOPIC_DECODE_OVER);
  // A malformed / malicious raw may declare a negative or huge sqlLen. Reject the
  // negative case, and allocate one extra byte so sql is always NUL-terminated even
  // when sqlLen == 0 (it is later passed to strlen() in mndRetrieveTopic), preventing
  // an out-of-bounds read on the decode/retrieve path (security finding "item 240").
  // Also reject an absurdly large positive sqlLen: otherwise the taosMemoryCalloc below
  // would attempt a near-INT32_MAX allocation before SDB_GET_BINARY's length check runs,
  // enabling a memory-exhaustion DoS.
  if (pTopic->sqlLen < 0 || pTopic->sqlLen > TMQ_TOPIC_SQL_MAX_LEN ||
      pTopic->sqlLen > pRaw->dataLen - dataPos) {
    terrno = TSDB_CODE_INVALID_MSG;
    goto TOPIC_DECODE_OVER;
  }
  pTopic->sql = taosMemoryCalloc((size_t)pTopic->sqlLen + 1, sizeof(char));
  if (pTopic->sql == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    goto TOPIC_DECODE_OVER;
  }
  SDB_GET_BINARY(pRaw, dataPos, pTopic->sql, pTopic->sqlLen, TOPIC_DECODE_OVER);

  if (sver < MND_TOPIC_VER_SUPPORT_OWNER) {
    int32_t astLen = 0;
    SDB_GET_INT32(pRaw, dataPos, &astLen, TOPIC_DECODE_OVER);
    // Bound the AST length: reject negatives and absurd sizes to avoid huge
    // allocations / over-reads from a crafted legacy (sver < MND_TOPIC_VER_SUPPORT_OWNER) raw.
    if (astLen < 0 || astLen > TMQ_TOPIC_AST_MAX_LEN) goto TOPIC_DECODE_OVER;
    if (astLen) {
      ast = taosMemoryCalloc((size_t)astLen + 1, sizeof(char));
      if (ast == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        goto TOPIC_DECODE_OVER;
      }
      SDB_GET_BINARY(pRaw, dataPos, ast, astLen, TOPIC_DECODE_OVER);
      terrno = processAst(pTopic, ast);
      if (terrno != TSDB_CODE_SUCCESS) {
        goto TOPIC_DECODE_OVER;
      }
    }
  } else {
    SDB_GET_INT32(pRaw, dataPos, &len, TOPIC_DECODE_OVER);
    if (len < 0 || len > pRaw->dataLen - dataPos) {
      terrno = TSDB_CODE_INVALID_MSG;
      goto TOPIC_DECODE_OVER;
    }
    if (len) {
      pTopic->physicalPlan = taosMemoryCalloc((size_t)len + 1, sizeof(char));
      if (pTopic->physicalPlan == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        goto TOPIC_DECODE_OVER;
      }
      SDB_GET_BINARY(pRaw, dataPos, pTopic->physicalPlan, len, TOPIC_DECODE_OVER);
    } else {
      pTopic->physicalPlan = NULL;
    }

    SDB_GET_INT32(pRaw, dataPos, &len, TOPIC_DECODE_OVER);
    if (len < 0 || len > pRaw->dataLen - dataPos) {
      terrno = TSDB_CODE_INVALID_MSG;
      goto TOPIC_DECODE_OVER;
    }
    if (len) {
      buf = taosMemoryMalloc(len);
      if (buf == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        goto TOPIC_DECODE_OVER;
      }
      SDB_GET_BINARY(pRaw, dataPos, buf, len, TOPIC_DECODE_OVER);
      if (tDecodeSchemaWrapperSafe(buf, (const char *)buf + len, &pTopic->schema) == NULL) {
        goto TOPIC_DECODE_OVER;
      }
    } else {
      pTopic->schema.nCols = 0;
      pTopic->schema.version = 0;
      pTopic->schema.pSchema = NULL;
    }
    SDB_GET_INT64(pRaw, dataPos, &pTopic->ownerId, TOPIC_DECODE_OVER);
  }

  if (sver >= MND_TOPIC_VER_SUPPORT_CQ) {
    SDB_GET_INT64(pRaw, dataPos, &pTopic->instanceId, TOPIC_DECODE_OVER);
    SDB_GET_INT32(pRaw, dataPos, &len, TOPIC_DECODE_OVER);
    if (len < 0 || len > pRaw->dataLen - dataPos - MND_TOPIC_RESERVE_SIZE) {
      terrno = TSDB_CODE_INVALID_MSG;
      goto TOPIC_DECODE_OVER;
    }
    if (len > 0) {
      pTopic->cqDefinition = taosMemoryCalloc(1, sizeof(SCqDefinition));
      if (pTopic->cqDefinition == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        goto TOPIC_DECODE_OVER;
      }
      terrno = tDeserializeSCqDefinition(pRaw->pData + dataPos, len, pTopic->cqDefinition);
      if (terrno != 0) goto TOPIC_DECODE_OVER;
      dataPos += len;
    }
  }

  SDB_GET_RESERVE(pRaw, dataPos, MND_TOPIC_RESERVE_SIZE, TOPIC_DECODE_OVER);
  terrno = mndTopicValidateCq(pTopic);
  if (terrno == 0 && sver >= MND_TOPIC_VER_SUPPORT_CQ && dataPos != pRaw->dataLen) {
    terrno = TSDB_CODE_INVALID_MSG;
  }

TOPIC_DECODE_OVER:
  taosMemoryFreeClear(buf);
  taosMemoryFreeClear(ast);

  if (terrno != TSDB_CODE_SUCCESS) {
    mError("topic:%.*s, failed to decode from raw:%p since %s", TSDB_TOPIC_FNAME_LEN,
           pTopic == NULL ? "null" : pTopic->name, pRaw, terrstr());
    mndDestroyTopic(pTopic);
    taosMemoryFreeClear(pRow);
    return NULL;
  }

  mDebug("topic:%s, decode from raw:%p, row:%p", pTopic->name, pRaw, pTopic);
  return pRow;
}

static int32_t mndTopicActionInsert(SSdb *pSdb, SMqTopicObj *pTopic) {
  mDebug("topic:%s perform insert action", pTopic != NULL ? pTopic->name : "null");
  if (pTopic != NULL && pTopic->subType == TOPIC_SUB_TYPE__CQ) {
    SCqTopicState *state = sdbAcquire(pSdb, SDB_CQ_TOPIC_STATE, &pTopic->instanceId);
    if (state != NULL) {
      taosRLockLatch(&state->lock);
      bool revoked = state->revoked;
      taosRUnLockLatch(&state->lock);
      sdbRelease(pSdb, state);
      if (revoked) {
        mDebug("CQ topic:%s rejected revoked instance:%" PRId64, pTopic->name, pTopic->instanceId);
        return TSDB_CODE_TMQ_CQ_STALE_STATE;
      }
    }
  }
  return 0;
}

static int32_t mndTopicActionDelete(SSdb *pSdb, SMqTopicObj *pTopic) {
  if (pTopic == NULL) return 0;
  mDebug("%p topic:%s perform delete action", pTopic, pTopic->name);
  mndDestroyTopic(pTopic);
  return 0;
}

static int32_t mndTopicActionUpdate(SSdb *pSdb, SMqTopicObj *pOldTopic, SMqTopicObj *pNewTopic) {
  if (pOldTopic == NULL || pNewTopic == NULL) return 0;
  mDebug("topic:%s perform update action", pOldTopic->name);
  taosWLockLatch(&pOldTopic->lock);
  if ((pOldTopic->subType == TOPIC_SUB_TYPE__CQ || pNewTopic->subType == TOPIC_SUB_TYPE__CQ) &&
      (pOldTopic->subType != pNewTopic->subType || pOldTopic->instanceId != pNewTopic->instanceId ||
       pOldTopic->uid != pNewTopic->uid || pNewTopic->version < pOldTopic->version)) {
    taosWUnLockLatch(&pOldTopic->lock);
    mDebug("CQ topic:%s rejected stale definition update", pOldTopic->name);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  SMqTopicObj tmpTopic = *pOldTopic;
  (void)memcpy(pOldTopic, pNewTopic, offsetof(SMqTopicObj, lock));
  *pNewTopic = tmpTopic;
  taosWUnLockLatch(&pOldTopic->lock);
  return 0;
}

int32_t mndAcquireTopic(SMnode *pMnode, const char *topicName, SMqTopicObj **pTopic) {
  if (pMnode == NULL || topicName == NULL || pTopic == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SSdb *pSdb = pMnode->pSdb;
  *pTopic = sdbAcquire(pSdb, SDB_TOPIC, topicName);
  if (*pTopic == NULL) {
    return TSDB_CODE_MND_TOPIC_NOT_EXIST;
  }
  return TSDB_CODE_SUCCESS;
}

void mndReleaseTopic(SMnode *pMnode, SMqTopicObj *pTopic) {
  if (pMnode == NULL) return;
  SSdb *pSdb = pMnode->pSdb;
  sdbRelease(pSdb, pTopic);
}

static int32_t mndCheckCreateTopicReq(SCMCreateTopicReq *pCreate) {
  if (pCreate == NULL) return TSDB_CODE_INVALID_PARA;
  if (pCreate->sql == NULL) return TSDB_CODE_MND_INVALID_TOPIC;

  if (pCreate->subType == TOPIC_SUB_TYPE__COLUMN) {
    if (pCreate->ast == NULL || pCreate->ast[0] == 0) return TSDB_CODE_MND_INVALID_TOPIC;
  } else if (pCreate->subType == TOPIC_SUB_TYPE__TABLE) {
    if (pCreate->subStbName[0] == 0) return TSDB_CODE_MND_INVALID_TOPIC;
  } else if (pCreate->subType == TOPIC_SUB_TYPE__DB) {
    if (pCreate->subDbName[0] == 0) return TSDB_CODE_MND_INVALID_TOPIC;
  } else {
    mDebug("topic:%s legacy create rejected type:%d", pCreate->name, pCreate->subType);
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  return 0;
}

static int32_t processAst(SMqTopicObj *topicObj, const char *ast) {
  SNode *     pAst = NULL;
  SQueryPlan *pPlan = NULL;
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;

  PRINT_LOG_START
  if (ast == NULL) {
    topicObj->physicalPlan = taosStrdup("");
    goto END;
  }
  qDebugL("%s topic:%s ast %s", __func__, topicObj->name, ast);
  MND_TMQ_RETURN_CHECK(nodesStringToNode(ast, &pAst));
  MND_TMQ_RETURN_CHECK(qExtractResultSchema(pAst, &topicObj->schema.nCols, &topicObj->schema.pSchema));

  SPlanContext cxt = {.pAstRoot = pAst, .topicQuery = true};
  MND_TMQ_RETURN_CHECK(qCreateQueryPlan(&cxt, &pPlan, NULL));
  if (pPlan == NULL) {
    code = TSDB_CODE_MND_INVALID_TOPIC_QUERY;
    goto END;
  }
  int32_t levelNum = LIST_LENGTH(pPlan->pSubplans);
  if (levelNum != 1) {
    code = TSDB_CODE_MND_INVALID_TOPIC_QUERY;
    goto END;
  }

  SNodeListNode *pNodeListNode = (SNodeListNode *)nodesListGetNode(pPlan->pSubplans, 0);
  MND_TMQ_NULL_CHECK(pNodeListNode);
  int32_t opNum = LIST_LENGTH(pNodeListNode->pNodeList);
  if (opNum != 1) {
    code = TSDB_CODE_MND_INVALID_TOPIC_QUERY;
    goto END;
  }

  code = nodesNodeToString(nodesListGetNode(pNodeListNode->pNodeList, 0), false, &topicObj->physicalPlan, NULL);

END:
  nodesDestroyNode(pAst);
  qDestroyQueryPlan(pPlan);
  PRINT_LOG_END
  return code;
}

static int32_t mndCreateTopic(SMnode *pMnode, SRpcMsg *pReq, SCMCreateTopicReq *pCreate, SDbObj *pDb,
                              SUserObj *pOperUser) {
  if (pMnode == NULL || pReq == NULL || pCreate == NULL || pDb == NULL || pOperUser == NULL)
    return TSDB_CODE_INVALID_PARA;
  STrans *    pTrans = NULL;
  int32_t     code = 0;
  int32_t     lino = 0;
  SMqTopicObj topicObj = {0};

  PRINT_LOG_START
  mInfo("start to create topic:%s", pCreate->name);
  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_DB, pReq, "create-topic");
  MND_TMQ_NULL_CHECK(pTrans);
  mndTransSetDbName(pTrans, pDb->name, NULL);
  MND_TMQ_RETURN_CHECK(mndTransCheckConflict(pMnode, pTrans));

  tstrncpy(topicObj.name, pCreate->name, TSDB_TOPIC_FNAME_LEN);
  tstrncpy(topicObj.db, pDb->name, TSDB_DB_FNAME_LEN);
  tstrncpy(topicObj.createUser, pOperUser->name, TSDB_USER_LEN);
  topicObj.ownerId = pOperUser->uid;

  // MND_TMQ_RETURN_CHECK(mndCheckTopicPrivilege(pMnode, RPC_MSG_USER(pReq), MND_OPER_CREATE_TOPIC, &topicObj));
  if (pDb) {
    // already checked in parser, just check db use privilege here
    MND_TMQ_RETURN_CHECK(
        mndCheckDbPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_CREATE_TOPIC, pDb));
  }

  topicObj.createTime = taosGetTimestampMs();
  topicObj.updateTime = topicObj.createTime;
  topicObj.uid = mndGenerateUid(pCreate->name, strlen(pCreate->name));
  topicObj.dbUid = pDb->uid;
  topicObj.version = 1;
  topicObj.sql = taosStrdup(pCreate->sql);
  MND_TMQ_NULL_CHECK(topicObj.sql);
  topicObj.sqlLen = strlen(pCreate->sql) + 1;
  topicObj.subType = pCreate->subType;
  topicObj.withMeta = pCreate->withMeta;
  taosInitRWLatch(&topicObj.lock);

  MND_TMQ_RETURN_CHECK(processAst(&topicObj, pCreate->ast));

  if (pCreate->subStbName[0] != 0) {
    tstrncpy(topicObj.stbName, pCreate->subStbName, TSDB_TABLE_FNAME_LEN);
    SStbObj *pStb = mndAcquireStb(pMnode, topicObj.stbName);
    MND_TMQ_NULL_CHECK(pStb);
    char stbName[TSDB_TABLE_NAME_LEN] = {0};
    mndExtractTbNameFromStbFullName(pStb->name, stbName, TSDB_TABLE_NAME_LEN);
    MND_TMQ_RETURN_CHECK(
        mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_TOPIC_CREATE, PRIV_OBJ_DB, pStb->ownerId, pDb->name, NULL));
    MND_TMQ_RETURN_CHECK(
        mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pStb->ownerId, pDb->name, stbName));
    topicObj.stbUid = pStb->uid;
    mndReleaseStb(pMnode, pStb);
  }

  if (pCreate->subType == TOPIC_SUB_TYPE__DB) {
    MND_TMQ_RETURN_CHECK(
        mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_TOPIC_CREATE, PRIV_OBJ_DB, pDb->ownerId, pDb->name, NULL));
    MND_TMQ_RETURN_CHECK(mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_TBL_SELECT, PRIV_OBJ_TBL, 0, pDb->name, "*"));
  } else if (pCreate->subType == TOPIC_SUB_TYPE__COLUMN) {
    // TODO: check privilege on table
  }

  SSdbRaw *pCommitRaw = mndTopicActionEncode(&topicObj);
  MND_TMQ_NULL_CHECK(pCommitRaw);
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    goto END;
  }

  MND_TMQ_RETURN_CHECK(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  MND_TMQ_RETURN_CHECK(mndTransPrepare(pMnode, pTrans));

END:
  PRINT_LOG_END
  taosMemoryFreeClear(topicObj.sql);
  taosMemoryFreeClear(topicObj.physicalPlan);
  if (topicObj.schema.nCols) {
    taosMemoryFreeClear(topicObj.schema.pSchema);
  }
  mndTransDrop(pTrans);
  return code;
}

static int32_t mndReloadTopic(SMnode *pMnode, SRpcMsg *pReq, SCMCreateTopicReq *pCreate, SDbObj *pDb,
                              const char *userName, SMqTopicObj *topicObjOri) {
  if (pMnode == NULL || pReq == NULL || pCreate == NULL || pDb == NULL || userName == NULL)
    return TSDB_CODE_INVALID_PARA;
  STrans *    pTrans = NULL;
  int32_t     code = 0;
  int32_t     lino = 0;
  SMqTopicObj topicObj = {0};

  PRINT_LOG_START
  mInfo("start to reload topic:%s", pCreate->name);
  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_DB, pReq, "reload-topic");
  MND_TMQ_NULL_CHECK(pTrans);
  mndTransSetDbName(pTrans, pDb->name, NULL);
  MND_TMQ_RETURN_CHECK(mndTransCheckConflict(pMnode, pTrans));

  tstrncpy(topicObj.name, pCreate->name, TSDB_TOPIC_FNAME_LEN);
  tstrncpy(topicObj.db, pDb->name, TSDB_DB_FNAME_LEN);
  tstrncpy(topicObj.createUser, userName, TSDB_USER_LEN);

  MND_TMQ_RETURN_CHECK(mndCheckTopicPrivilege(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_CREATE_TOPIC, &topicObj));

  taosRLockLatch(&topicObjOri->lock);
  topicObj.createTime = topicObjOri->createTime;
  topicObj.updateTime = taosGetTimestampMs();
  topicObj.uid = topicObjOri->uid;
  topicObj.dbUid = pDb->uid;
  topicObj.version = topicObjOri->version + 1;
  topicObj.sql = taosStrdup(pCreate->sql);
  topicObj.sqlLen = strlen(pCreate->sql) + 1;
  topicObj.subType = pCreate->subType;
  topicObj.withMeta = pCreate->withMeta;
  taosInitRWLatch(&topicObj.lock);
  taosRUnLockLatch(&topicObjOri->lock);

  MND_TMQ_RETURN_CHECK(processAst(&topicObj, pCreate->ast));

  if (pCreate->subStbName[0] != 0) {
    tstrncpy(topicObj.stbName, pCreate->subStbName, TSDB_TABLE_FNAME_LEN);
    SStbObj *pStb = mndAcquireStb(pMnode, topicObj.stbName);
    MND_TMQ_NULL_CHECK(pStb);
    topicObj.stbUid = pStb->uid;
    mndReleaseStb(pMnode, pStb);
  }

  SSdbRaw *pCommitRaw = mndTopicActionEncode(&topicObj);
  MND_TMQ_NULL_CHECK(pCommitRaw);
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    goto END;
  }

  MND_TMQ_RETURN_CHECK(sdbSetRawStatus(pCommitRaw, SDB_STATUS_READY));
  MND_TMQ_RETURN_CHECK(mndTransPrepare(pMnode, pTrans));

END:
  PRINT_LOG_END
  taosMemoryFreeClear(topicObj.sql);
  taosMemoryFreeClear(topicObj.physicalPlan);
  if (topicObj.schema.nCols) {
    taosMemoryFreeClear(topicObj.schema.pSchema);
  }
  mndTransDrop(pTrans);
  return code;
}

static int32_t creatTopic(SRpcMsg *pReq, SCMCreateTopicReq *createTopicReq, SUserObj *pOperUser) {
  SMqTopicObj *pTopic = NULL;
  SDbObj *     pDb = NULL;
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SMnode *     pMnode = pReq->info.node;
  int64_t      tss = taosGetTimestampMs();

  PRINT_LOG_START
  mInfo("topic:%s start to create, sql:%s", createTopicReq->name, createTopicReq->sql);
  code = mndAcquireTopic(pMnode, createTopicReq->name, &pTopic);
  if (code == TSDB_CODE_SUCCESS) {
    mndReleaseTopic(pMnode, pTopic);
    if (createTopicReq->igExists) {
      mInfo("topic:%s already exist, ignore exist is set", createTopicReq->name);
    } else {
      code = TSDB_CODE_MND_TOPIC_ALREADY_EXIST;
    }
    goto END;
  } else if (code != TSDB_CODE_MND_TOPIC_NOT_EXIST) {
    goto END;
  }

  pDb = mndAcquireDb(pMnode, createTopicReq->subDbName);
  MND_TMQ_NULL_CHECK(pDb);

  if (pDb->cfg.walRetentionPeriod == 0) {
    code = TSDB_CODE_MND_DB_RETENTION_PERIOD_ZERO;
    goto END;
  }

  if (sdbGetSize(pMnode->pSdb, SDB_TOPIC) >= tmqMaxTopicNum) {
    code = TSDB_CODE_TMQ_TOPIC_OUT_OF_RANGE;
    goto END;
  }

  MND_TMQ_RETURN_CHECK(grantCheck(TSDB_GRANT_SUBSCRIPTION));
  MND_TMQ_RETURN_CHECK(mndCreateTopic(pMnode, pReq, createTopicReq, pDb, pOperUser));
  if (tsAuditLevel >= AUDIT_LEVEL_DATABASE) {
    int64_t tse = taosGetTimestampMs();
    double  duration = (double)(tse - tss);
    duration = duration / 1000;
    auditRecord(pReq, pMnode->clusterId, "createTopic", createTopicReq->subDbName, createTopicReq->name,
                createTopicReq->sql, strlen(createTopicReq->sql), duration, 0);
  }
  code = TSDB_CODE_ACTION_IN_PROGRESS;

END:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("%s failed, topic:%s since %s", __func__, createTopicReq->name, tstrerror(code));
  } else {
    mInfo("topic:%s create successfully", createTopicReq->name);
  }
  mndReleaseDb(pMnode, pDb);
  return code;
}

static int32_t reloadTopic(SRpcMsg *pReq, SCMCreateTopicReq *createTopicReq) {
  SMnode *     pMnode = pReq->info.node;
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SDbObj *     pDb = NULL;
  SMqTopicObj *pTopic = NULL;
  int64_t      tss = taosGetTimestampMs();

  PRINT_LOG_START
  code = mndAcquireTopic(pMnode, createTopicReq->name, &pTopic);
  if (code != 0) {
    if (createTopicReq->igExists) {
      mInfo("topic:%s, does not exist, ignore-not-exist is set", createTopicReq->name);
      code = 0;
      goto END;
    } else {
      mError("topic:%s, failed to reload since %s", createTopicReq->name, tstrerror(code));
      goto END;
    }
  }

  if (pTopic->subType == TOPIC_SUB_TYPE__CQ) {
    code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    mDebug("CQ topic:%s rejected legacy reload", pTopic->name);
    goto END;
  }

  pDb = mndAcquireDb(pMnode, createTopicReq->subDbName);
  MND_TMQ_NULL_CHECK(pDb);

  MND_TMQ_RETURN_CHECK(grantCheck(TSDB_GRANT_SUBSCRIPTION));
  MND_TMQ_RETURN_CHECK(mndReloadTopic(pMnode, pReq, createTopicReq, pDb, RPC_MSG_USER(pReq), pTopic));

  if (tsAuditLevel >= AUDIT_LEVEL_DATABASE) {
    int64_t tse = taosGetTimestampMs();
    double  duration = (double)(tse - tss);
    duration = duration / 1000;
    auditRecord(pReq, pMnode->clusterId, "reloadTopic", createTopicReq->subDbName, createTopicReq->name,
                createTopicReq->sql, strlen(createTopicReq->sql), duration, 0);
  }

  code = TSDB_CODE_ACTION_IN_PROGRESS;

  if (topicsToReload == NULL) {
    topicsToReload = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    MND_TMQ_NULL_CHECK(topicsToReload);
  }
  MND_TMQ_RETURN_CHECK(
      taosHashPut(topicsToReload, createTopicReq->name, strlen(createTopicReq->name), createTopicReq->name, 1));
  mInfo("topic:%s, marked to reload", createTopicReq->name);

END:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("%s failed, topic:%s since %s", __func__, createTopicReq->name, tstrerror(code));
  } else {
    mInfo("topic:%s create successfully", createTopicReq->name);
  }
  mndReleaseTopic(pMnode, pTopic);
  mndReleaseDb(pMnode, pDb);

  return code;
}

static int32_t mndProcessCreateTopicReq(SRpcMsg *pReq) {
  if (pReq == NULL || pReq->contLen <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  SMnode *pMnode = pReq->info.node;
  SUserObj *pOperUser = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  SCMCreateTopicReq createTopicReq = {0};

  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(tDeserializeSCMCreateTopicReq(pReq->pCont, pReq->contLen, &createTopicReq));

  if ((code = mndAcquireUser(pMnode, RPC_MSG_USER(pReq), &pOperUser)) != 0) goto END;

  mInfo("topic:%s start to create, sql:%s", createTopicReq.name, createTopicReq.sql);

  MND_TMQ_RETURN_CHECK(mndCheckCreateTopicReq(&createTopicReq));

  if (createTopicReq.reload) {
    MND_TMQ_RETURN_CHECK(reloadTopic(pReq, &createTopicReq));
  } else {
    MND_TMQ_RETURN_CHECK(creatTopic(pReq, &createTopicReq, pOperUser));
  }

END:
  tFreeSCMCreateTopicReq(&createTopicReq);
  mndReleaseUser(pMnode, pOperUser);
  return code;
}

static int32_t mndDropTopic(SMnode *pMnode, STrans *pTrans, SRpcMsg *pReq, SMqTopicObj *pTopic) {
  if (pMnode == NULL || pTrans == NULL || pReq == NULL || pTopic == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t  code = 0;
  int32_t  lino = 0;
  SSdbRaw *pCommitRaw = NULL;
  PRINT_LOG_START
  char topicFName[TSDB_TOPIC_FNAME_LEN + 1] = {0};                       // 1.topic
  mndTopicGetShowName(pTopic->name, topicFName);
  char topicDbFName[TSDB_DB_NAME_LEN + TSDB_TOPIC_FNAME_LEN + 1] = {0};  // 1.db.topic
  (void)snprintf(topicDbFName, sizeof(topicDbFName), "%s.%s", pTopic->db, topicFName);
  MND_TMQ_RETURN_CHECK(mndUserRemoveTopic(pMnode, pTrans, topicDbFName));
  pCommitRaw = mndTopicActionEncode(pTopic);
  MND_TMQ_NULL_CHECK(pCommitRaw);
  code = mndTransAppendCommitlog(pTrans, pCommitRaw);
  if (code != 0) {
    sdbFreeRaw(pCommitRaw);
    goto END;
  }
  MND_TMQ_RETURN_CHECK(sdbSetRawStatus(pCommitRaw, SDB_STATUS_DROPPED));
  MND_TMQ_RETURN_CHECK(mndTransPrepare(pMnode, pTrans));

END:
  PRINT_LOG_END
  return code;
}

bool checkTopic(SArray *topics, char *topicName) {
  if (topics == NULL || topicName == NULL) {
    return false;
  }
  int32_t sz = taosArrayGetSize(topics);
  for (int32_t i = 0; i < sz; i++) {
    char *name = taosArrayGetP(topics, i);
    if (name && strcmp(name, topicName) == 0) {
      return true;
    }
  }
  return false;
}

static int32_t checkConsumer(SMnode *pMnode, STrans *pTrans, SMqConsumerObj *pConsumer,
                             bool deleteConsumer, char *topicName) {
  int32_t         code = 0;
  int32_t         lino = 0;
  SMqConsumerObj *pConsumerNew = NULL;

  taosRLockLatch(&pConsumer->lock);
  bool found1 = checkTopic(pConsumer->assignedTopics, topicName);
  bool found2 = checkTopic(pConsumer->rebRemovedTopics, topicName);
  bool found3 = checkTopic(pConsumer->rebNewTopics, topicName);
  if (found1 || found2 || found3) {
    if (deleteConsumer) {
      MND_TMQ_RETURN_CHECK(tNewSMqConsumerObj(pConsumer->consumerId, pConsumer->cgroup, CONSUMER_CLEAR, NULL, NULL, &pConsumerNew));
      MND_TMQ_RETURN_CHECK(mndSetConsumerDropLogs(pMnode, pTrans, pConsumerNew, pConsumer));
      tDeleteSMqConsumerObj(pConsumerNew);
      pConsumerNew = NULL;
    } else {
      mError("topic:%s, failed to drop since subscribed by consumer:0x%" PRIx64 ", in consumer group %s", topicName,
             pConsumer->consumerId, pConsumer->cgroup);
      code = TSDB_CODE_MND_TOPIC_SUBSCRIBED;
      goto END;
    }
  }
END:
  taosRUnLockLatch(&pConsumer->lock);
  tDeleteSMqConsumerObj(pConsumerNew);
  return code;
}

static int32_t mndCheckConsumerByTopic(SMnode *pMnode, STrans *pTrans, char *topicName, bool deleteConsumer) {
  if (pMnode == NULL || pTrans == NULL || topicName == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t         code = 0;
  int32_t         lino = 0;
  SSdb *          pSdb = pMnode->pSdb;
  void *          pIter = NULL;
  SMqConsumerObj *pConsumer = NULL;

  PRINT_LOG_START
  while (1) {
    pIter = sdbFetch(pSdb, SDB_CONSUMER, pIter, (void **)&pConsumer);
    if (pIter == NULL) {
      break;
    }

    MND_TMQ_RETURN_CHECK(checkConsumer(pMnode, pTrans, pConsumer, deleteConsumer, topicName));
    sdbRelease(pSdb, pConsumer);
  }

END:
  PRINT_LOG_END
  sdbRelease(pSdb, pConsumer);
  sdbCancelFetch(pSdb, pIter);
  return code;
}

static int32_t mndProcessDropTopicReq(SRpcMsg *pReq) {
  if (pReq == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  SMnode *       pMnode = pReq->info.node;
  SMDropTopicReq dropReq = {0};
  int32_t        code = 0;
  int32_t        lino = 0;
  SMqTopicObj *  pTopic = NULL;
  STrans *       pTrans = NULL;
  SUserObj      *pOperUser = NULL;
  int64_t        tss = taosGetTimestampMs();

  PRINT_LOG_START
  MND_TMQ_RETURN_CHECK(tDeserializeSMDropTopicReq(pReq->pCont, pReq->contLen, &dropReq));

  code = mndAcquireTopic(pMnode, dropReq.name, &pTopic);
  if (code != 0) {
    if (dropReq.igNotExists) {
      mInfo("topic:%s, does not exist, the ignore-not-exist flag is set", dropReq.name);
      code = 0;
    }
    goto END;
  }
  if (pTopic->subType == TOPIC_SUB_TYPE__CQ) {
    mndReleaseTopic(pMnode, pTopic);
    pTopic = NULL;
    code = mndCqDropTopic(pReq, &dropReq);
    goto END;
  }
  taosRLockLatch(&pTopic->lock);

  pTrans = mndTransCreate(pMnode, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, pReq, "drop-topic");
  MND_TMQ_NULL_CHECK(pTrans);

  mndTransSetDbName(pTrans, pTopic->db, NULL);
  MND_TMQ_RETURN_CHECK(mndTransCheckConflict(pMnode, pTrans));
  mInfo("trans:%d, used to drop topic:%s, force:%d", pTrans->id, pTopic->name, dropReq.force);

  MND_TMQ_RETURN_CHECK(mndAcquireUser(pMnode, RPC_MSG_USER(pReq), &pOperUser));

  // MND_TMQ_RETURN_CHECK(mndCheckTopicPrivilege(pMnode, RPC_MSG_USER(pReq), MND_OPER_DROP_TOPIC, pTopic));
  // MND_TMQ_RETURN_CHECK(mndCheckDbPrivilegeByName(pMnode, RPC_MSG_USER(pReq), MND_OPER_READ_DB, pTopic->db));
  MND_TMQ_RETURN_CHECK(
      mndCheckDbPrivilegeByName(pMnode, RPC_MSG_USER(pReq), RPC_MSG_TOKEN(pReq), MND_OPER_USE_DB, pTopic->db, true));
  MND_TMQ_RETURN_CHECK(mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_CM_DROP, PRIV_OBJ_TOPIC, pTopic->ownerId,
                                                pTopic->db, mndGetDbStr(pTopic->name)));
  MND_TMQ_RETURN_CHECK(mndCheckConsumerByTopic(pMnode, pTrans, dropReq.name, dropReq.force));
  MND_TMQ_RETURN_CHECK(mndDropSubByTopic(pMnode, pTrans, dropReq.name, dropReq.force));
  MND_TMQ_RETURN_CHECK(mndDropTopic(pMnode, pTrans, pReq, pTopic));
  if (tsAuditLevel >= AUDIT_LEVEL_DATABASE) {
    int64_t tse = taosGetTimestampMs();
    double  duration = (double)(tse - tss);
    duration = duration / 1000;
    auditRecord(pReq, pMnode->clusterId, "dropTopic", pTopic->db, dropReq.name, dropReq.sql, dropReq.sqlLen, duration,
                0);
  }

  code = TSDB_CODE_ACTION_IN_PROGRESS;

END:
  if (code != 0 && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    mError("%s failed, topic:%s since %s", __func__, dropReq.name, tstrerror(code));
  } else {
    mInfo("topic:%s dropped successfully", dropReq.name);
  }
  if (pTopic != NULL) {
    taosRUnLockLatch(&pTopic->lock);
  }
  mndReleaseTopic(pMnode, pTopic);
  mndReleaseUser(pMnode, pOperUser);
  mndTransDrop(pTrans);
  tFreeSMDropTopicReq(&dropReq);
  return code;
}

int32_t mndGetNumOfTopics(SMnode *pMnode, char *dbName, int32_t *pNumOfTopics) {
  if (pMnode == NULL || dbName == NULL || pNumOfTopics == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  *pNumOfTopics = 0;

  SSdb *  pSdb = pMnode->pSdb;
  SDbObj *pDb = mndAcquireDb(pMnode, dbName);
  if (pDb == NULL) {
    return TSDB_CODE_MND_DB_NOT_SELECTED;
  }

  int32_t numOfTopics = 0;
  void *  pIter = NULL;
  while (1) {
    SMqTopicObj *pTopic = NULL;
    pIter = sdbFetch(pSdb, SDB_TOPIC, pIter, (void **)&pTopic);
    if (pIter == NULL) {
      break;
    }
    taosRLockLatch(&pTopic->lock);
    if (pTopic->subType != TOPIC_SUB_TYPE__CQ && pTopic->dbUid == pDb->uid) {
      numOfTopics++;
    }
    taosRUnLockLatch(&pTopic->lock);

    sdbRelease(pSdb, pTopic);
  }

  *pNumOfTopics = numOfTopics;
  mndReleaseDb(pMnode, pDb);
  return 0;
}

static void schemaToJson(SSchema *schema, int32_t nCols, char *schemaJson) {
  if (schema == NULL || schemaJson == NULL) {
    return;
  }
  char *  string = NULL;
  int32_t code = 0;
  int32_t lino = 0;

  cJSON *cbytes = NULL;
  cJSON *ctype = NULL;
  cJSON *cname = NULL;
  cJSON *column = NULL;
  cJSON *columns = cJSON_CreateArray();
  MND_TMQ_NULL_CHECK(columns);
  for (int i = 0; i < nCols; i++) {
    column = cJSON_CreateObject();
    MND_TMQ_NULL_CHECK(column);
    SSchema *s = schema + i;
    cname = cJSON_CreateString(s->name);
    MND_TMQ_NULL_CHECK(cname);
    MND_TMQ_CONDITION_CHECK(cJSON_AddItemToObject(column, "name", cname), 0);
    cname = NULL;  // ownership transferred to column object

    ctype = cJSON_CreateString(tDataTypes[s->type].name);
    MND_TMQ_NULL_CHECK(ctype);
    MND_TMQ_CONDITION_CHECK(cJSON_AddItemToObject(column, "type", ctype), 0);
    ctype = NULL;  // ownership transferred to column object

    int32_t length = 0;
    if (s->type == TSDB_DATA_TYPE_BINARY || s->type == TSDB_DATA_TYPE_VARBINARY || s->type == TSDB_DATA_TYPE_GEOMETRY) {
      length = s->bytes - VARSTR_HEADER_SIZE;
    } else if (s->type == TSDB_DATA_TYPE_NCHAR || s->type == TSDB_DATA_TYPE_JSON) {
      length = (s->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE;
    } else {
      length = s->bytes;
    }
    cbytes = cJSON_CreateNumber(length);
    MND_TMQ_NULL_CHECK(cbytes);
    MND_TMQ_CONDITION_CHECK(cJSON_AddItemToObject(column, "length", cbytes), 0);
    cbytes = NULL;  // ownership transferred to column object

    MND_TMQ_CONDITION_CHECK(cJSON_AddItemToArray(columns, column), 0);
    column = NULL;  // ownership transferred to columns array
  }

END:
  string = cJSON_PrintUnformatted(columns);
  cJSON_Delete(columns);
  cJSON_Delete(column);
  cJSON_Delete(cname);
  cJSON_Delete(ctype);
  cJSON_Delete(cbytes);

  size_t len = strlen(string);
  if (string && len <= TSDB_SHOW_SCHEMA_JSON_LEN) {
    STR_TO_VARSTR(schemaJson, string);
  } else {
    mError("mndRetrieveTopic build schema error json:%p, json len:%zu", string, len);
    STR_TO_VARSTR(schemaJson, "NULL");
  }
  taosMemoryFree(string);
}

// Positions of the expensive columns in topicSchema.
#define MND_TOPIC_SQL_COL_IDX    3
#define MND_TOPIC_SCHEMA_COL_IDX 4

static int32_t buildResult(SMqTopicObj *pTopic, int32_t *numOfRows, SMnode *pMnode, SSDataBlock *pBlock,
                           const SShowObj *pShow) {
  SColumnInfoData *pColInfo = NULL;
  SName            n = {0};
  int32_t          cols = 0;
  char *           schemaJson = NULL;
  char *           sql = NULL;
  int32_t          code = 0;
  int32_t          lino = 0;
  bool             needSql = mndShowColRequested(pShow, MND_TOPIC_SQL_COL_IDX);
  bool             needSchema = mndShowColRequested(pShow, MND_TOPIC_SCHEMA_COL_IDX);

  taosRLockLatch(&pTopic->lock);

  char        topicName[TSDB_TOPIC_NAME_LEN + VARSTR_HEADER_SIZE + 5] = {0};
  const char *pName = mndGetDbStr(pTopic->name);
  STR_TO_VARSTR(topicName, pName);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)topicName, false));

  char dbName[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  MND_TMQ_RETURN_CHECK(tNameFromString(&n, pTopic->db, T_NAME_ACCT | T_NAME_DB));
  MND_TMQ_RETURN_CHECK(tNameGetDbName(&n, varDataVal(dbName)));
  varDataSetLen(dbName, strlen(varDataVal(dbName)));

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)dbName, false));

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)&pTopic->createTime, false));

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  if (needSql) {
    sql = taosMemoryMalloc(strlen(pTopic->sql) + VARSTR_HEADER_SIZE);
    MND_TMQ_NULL_CHECK(sql);
    STR_TO_VARSTR(sql, pTopic->sql);
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)sql, false));
    taosMemoryFreeClear(sql);
  } else {
    colDataSetNULL(pColInfo, *numOfRows);
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  MND_TMQ_NULL_CHECK(pColInfo);
  if (needSchema) {
    schemaJson = taosMemoryMalloc(TSDB_SHOW_SCHEMA_JSON_LEN + VARSTR_HEADER_SIZE);
    MND_TMQ_NULL_CHECK(schemaJson);
    if (pTopic->subType == TOPIC_SUB_TYPE__COLUMN) {
      schemaToJson(pTopic->schema.pSchema, pTopic->schema.nCols, schemaJson);
    } else if (pTopic->subType == TOPIC_SUB_TYPE__TABLE) {
      SStbObj *pStb = mndAcquireStb(pMnode, pTopic->stbName);
      if (pStb == NULL) {
        STR_TO_VARSTR(schemaJson, "NULL");
        mError("mndRetrieveTopic mndAcquireStb null stbName:%s", pTopic->stbName);
      } else {
        // the hidden receive-time column is internal and always last: never expose it in the subscription schema
        int32_t nSchemaCols = pStb->numOfColumns;
        if (HAS_RECV_TIME_COL(pStb->pColumns, nSchemaCols)) {
          nSchemaCols--;
        }
        schemaToJson(pStb->pColumns, nSchemaCols, schemaJson);
        mndReleaseStb(pMnode, pStb);
      }
    } else {
      STR_TO_VARSTR(schemaJson, "NULL");
    }
    MND_TMQ_RETURN_CHECK(colDataSetVal(pColInfo, *numOfRows, (const char *)schemaJson, false));
    taosMemoryFreeClear(schemaJson);
  } else {
    colDataSetNULL(pColInfo, *numOfRows);
  }

  (*numOfRows)++;

END:
  taosRUnLockLatch(&pTopic->lock);

  taosMemoryFreeClear(sql);
  taosMemoryFreeClear(schemaJson);
  return code;
}

static int32_t mndRetrieveTopic(SRpcMsg *pReq, SShowObj *pShow, SSDataBlock *pBlock, int32_t rowsCapacity) {
  if (pReq == NULL || pShow == NULL || pBlock == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  SMnode      *pMnode = pReq->info.node;
  SSdb        *pSdb = pMnode->pSdb;
  int32_t      numOfRows = 0;
  SMqTopicObj *pTopic = NULL;
  SUserObj    *pOperUser = NULL;
  int32_t      code = 0, lino = 0;
  char        *sql = NULL;
  char        *schemaJson = NULL;
  char         objFName[TSDB_OBJ_FNAME_LEN + 1] = {0};
  bool         showAll = false;

  MND_TMQ_RETURN_CHECK(mndAcquireUser(pMnode, RPC_MSG_USER(pReq), &pOperUser));
  (void)snprintf(objFName, sizeof(objFName), "%d.*", pOperUser->acctId);
  int32_t objLevel = privObjGetLevel(PRIV_OBJ_TOPIC);
  showAll =
      (0 == mndCheckSysObjPrivilege(pMnode, pOperUser, RPC_MSG_TOKEN(pReq), PRIV_CM_SHOW, PRIV_OBJ_TOPIC, 0, objFName,
                                    objLevel == 0 ? NULL : "*"));  // 1.*.*

  PRINT_LOG_START

  while (numOfRows < rowsCapacity) {
    pShow->pIter = sdbFetch(pSdb, SDB_TOPIC, pShow->pIter, (void **)&pTopic);
    if (pShow->pIter == NULL) break;

    if (!showAll) {
      if (mndCheckObjPrivilegeRecF(pMnode, pOperUser, PRIV_CM_SHOW, PRIV_OBJ_TOPIC, pTopic->ownerId, pTopic->db,
                                   objLevel == 0 ? NULL : mndGetDbStr(pTopic->name)) != 0) {  // 1.topic1
        sdbRelease(pSdb, pTopic);
        continue;
      }
    }

    MND_TMQ_RETURN_CHECK(buildResult(pTopic, &numOfRows, pMnode, pBlock, pShow));
    sdbRelease(pSdb, pTopic);
    pTopic = NULL;
  }
  pShow->numOfRows += numOfRows;

END:
  if (code != TSDB_CODE_SUCCESS) {
    if (pShow->pIter != NULL) {
      sdbCancelFetch(pSdb, pShow->pIter);
      pShow->pIter = NULL;
    }
  }
  sdbRelease(pSdb, pTopic);
  mndReleaseUser(pMnode, pOperUser);
  if (code != TSDB_CODE_SUCCESS) {
    mError("%s failed since %s", __func__, tstrerror(code));
    return code;
  } else {
    mDebug("%s retrieved %d rows successfully", __func__, numOfRows);
    return numOfRows;
  }
}

static void mndCancelGetNextTopic(SMnode *pMnode, void *pIter) {
  if (pMnode == NULL) return;
  SSdb *pSdb = pMnode->pSdb;
  sdbCancelFetchByType(pSdb, pIter, SDB_TOPIC);
}

bool mndTopicExistsForDb(SMnode *pMnode, SDbObj *pDb) {
  if (pMnode == NULL || pDb == NULL) {
    return false;
  }
  SSdb *       pSdb = pMnode->pSdb;
  void *       pIter = NULL;
  SMqTopicObj *pTopic = NULL;

  while (1) {
    pIter = sdbFetch(pSdb, SDB_TOPIC, pIter, (void **)&pTopic);
    if (pIter == NULL) {
      break;
    }

    taosRLockLatch(&pTopic->lock);
    bool found = pTopic->dbUid == pDb->uid;
    if (pTopic->subType == TOPIC_SUB_TYPE__CQ && pTopic->cqDefinition != NULL) {
      for (int32_t index = 0; !found && index < taosArrayGetSize(pTopic->cqDefinition->databaseDependencies); ++index) {
        const SCqDatabaseDependency *dependency = taosArrayGet(pTopic->cqDefinition->databaseDependencies, index);
        found = dependency->dbUid == pDb->uid;
      }
    }
    taosRUnLockLatch(&pTopic->lock);

    if (found) {
      sdbRelease(pSdb, pTopic);
      sdbCancelFetch(pSdb, pIter);
      return true;
    }

    sdbRelease(pSdb, pTopic);
  }

  return false;
}
