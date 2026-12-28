/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "cmdnodes.h"
#include "nodesUtil.h"
#include "plannodes.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "ttime.h"

#ifndef htonll

#define htonll(x)                                                                                   \
  (((int64_t)x & 0x00000000000000ff) << 7 * 8) | (((int64_t)x & 0x000000000000ff00) << 5 * 8) |     \
      (((int64_t)x & 0x0000000000ff0000) << 3 * 8) | (((int64_t)x & 0x00000000ff000000) << 1 * 8) | \
      (((int64_t)x & 0x000000ff00000000) >> 1 * 8) | (((int64_t)x & 0x0000ff0000000000) >> 3 * 8) | \
      (((int64_t)x & 0x00ff000000000000) >> 5 * 8) | (((int64_t)x & 0xff00000000000000) >> 7 * 8)

#define ntohll(x) htonll(x)

#endif

#define NODES_MSG_DEFAULT_LEN 1024
#define TLV_TYPE_ARRAY_ELEM   0
#define LOCAL_MERGE_MAX_PRODUCERS 4096

static bool isPhysiOperatorType(ENodeType type) {
  return type >= QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN && type <= QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK &&
         type != QUERY_NODE_PHYSICAL_SUBPLAN && type != QUERY_NODE_PHYSICAL_PLAN &&
         type != QUERY_NODE_PHYSICAL_PLAN_DISPATCH && type != QUERY_NODE_PHYSICAL_PLAN_SHARDER &&
         type != QUERY_NODE_PHYSICAL_PLAN_INSERT && type != QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT &&
         type != QUERY_NODE_PHYSICAL_PLAN_DELETE;
}

static bool isPhysiSinkType(ENodeType type) {
  return type == QUERY_NODE_PHYSICAL_PLAN_DISPATCH || type == QUERY_NODE_PHYSICAL_PLAN_SHARDER ||
         type == QUERY_NODE_PHYSICAL_PLAN_INSERT || type == QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT ||
         type == QUERY_NODE_PHYSICAL_PLAN_DELETE;
}

static bool isPhysiExpr(const SNode* pNode) {
  return NULL != pNode && nodesIsExprNode(pNode) && nodeType(pNode) != QUERY_NODE_SELECT_STMT &&
         nodeType(pNode) != QUERY_NODE_SET_OPERATOR;
}

static bool isValidScanTargets(const SNodeList* pList, bool requireColumn) {
  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    if (nodeType(pNode) != QUERY_NODE_TARGET) return false;
    SNode* pExpr = ((STargetNode*)pNode)->pExpr;
    if (requireColumn ? (NULL == pExpr || nodeType(pExpr) != QUERY_NODE_COLUMN) : !isPhysiExpr(pExpr)) return false;
  }
  return true;
}

#define tlvForEach(pDecoder, pTlv, code) \
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) && NULL != pTlv)

#pragma pack(push, 1)

typedef struct STlv {
  int16_t type;
  int32_t len;
  char    value[0];
} STlv;

#pragma pack(pop)

typedef struct STlvEncoder {
  int32_t allocSize;
  int32_t offset;
  char*   pBuf;
  int32_t tlvCount;
} STlvEncoder;

typedef struct STlvDecoder {
  int32_t     bufSize;
  int32_t     offset;
  const char* pBuf;
} STlvDecoder;

typedef int32_t (*FToMsg)(const void* pObj, STlvEncoder* pEncoder);
typedef int32_t (*FToObject)(STlvDecoder* pDecoder, void* pObj);
typedef int32_t (*FMakeObject)(int16_t type, SNode** ppNode);
typedef int32_t (*FSetObject)(STlv* pTlv, void* pObj);

typedef struct SNodeMsgValidation {
  int32_t (*validate)(const SNode*);
  int32_t code;
} SNodeMsgValidation;

// Child TLV decoders share the validation state of the top-level decode.
static threadlocal SNodeMsgValidation* nodeMsgValidation;

static int32_t nodeToMsg(const void* pObj, STlvEncoder* pEncoder);
static int32_t msgToSpecificNode(STlvDecoder* pDecoder, void* pObj);
static int32_t nodeListToMsg(const void* pObj, STlvEncoder* pEncoder);
static int32_t SArrayToMsg(const void* pObj, STlvEncoder* pEncoder);

static int32_t msgToNode(STlvDecoder* pDecoder, void** pObj);
static int32_t msgToNodeFromTlv(STlv* pTlv, void** pObj);
static int32_t msgToNodeList(STlvDecoder* pDecoder, void** pObj);
static int32_t msgToNodeListFromTlv(STlv* pTlv, void** pObj);
static int32_t msgToSArray(STlv* pTlv, void** pObj);
static int32_t queryNodeAddrToMsg(const void* pObj, STlvEncoder* pEncoder);
static int32_t msgToQueryNodeAddr(STlvDecoder* pDecoder, void* pObj);
static void    paraOutputDimToStr(const SOutputDimSuggest* pDim, char* buf, size_t cap);
static int32_t paraOutputDimFromStr(const char* str, SOutputDimSuggest* pDim);


static int32_t initTlvEncoderWithSize(STlvEncoder* pEncoder, int32_t size) {
  pEncoder->allocSize = size;
  pEncoder->offset = 0;
  pEncoder->tlvCount = 0;
  pEncoder->pBuf = taosMemoryMalloc(pEncoder->allocSize);
  return NULL == pEncoder->pBuf ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t initTlvEncoder(STlvEncoder* pEncoder) {
  return initTlvEncoderWithSize(pEncoder, NODES_MSG_DEFAULT_LEN);
}

static void clearTlvEncoder(STlvEncoder* pEncoder) { taosMemoryFree(pEncoder->pBuf); }

static void endTlvEncode(STlvEncoder* pEncoder, char** pMsg, int32_t* pLen) {
  *pMsg = pEncoder->pBuf;
  pEncoder->pBuf = NULL;
  *pLen = pEncoder->offset;
}

static int32_t tlvEncodeImpl(STlvEncoder* pEncoder, int16_t type, const void* pValue, int32_t len) {
  int32_t tlvLen = sizeof(STlv) + len;
  if (pEncoder->offset + tlvLen > pEncoder->allocSize) {
    pEncoder->allocSize = TMAX(pEncoder->allocSize * 2, pEncoder->allocSize + tlvLen);
    void* pNewBuf = taosMemoryRealloc(pEncoder->pBuf, pEncoder->allocSize);
    if (NULL == pNewBuf) {
      return terrno;
    }
    pEncoder->pBuf = pNewBuf;
  }
  STlv* pTlv = (STlv*)(pEncoder->pBuf + pEncoder->offset);
  pTlv->type = htons(type);
  pTlv->len = htonl(len);
  memcpy(pTlv->value, pValue, len);
  pEncoder->offset += tlvLen;
  ++(pEncoder->tlvCount);
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvEncodeValueImpl(STlvEncoder* pEncoder, const void* pValue, int32_t len) {
  if (pEncoder->offset + len > pEncoder->allocSize) {
    void* pNewBuf = taosMemoryRealloc(pEncoder->pBuf, pEncoder->allocSize * 2);
    if (NULL == pNewBuf) {
      return terrno;
    }
    pEncoder->pBuf = pNewBuf;
    pEncoder->allocSize = pEncoder->allocSize * 2;
  }
  memcpy(pEncoder->pBuf + pEncoder->offset, pValue, len);
  pEncoder->offset += len;
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvEncodeI8(STlvEncoder* pEncoder, int16_t type, int8_t value) {
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueI8(STlvEncoder* pEncoder, int8_t value) {
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeI16(STlvEncoder* pEncoder, int16_t type, int16_t value) {
  value = htons(value);
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueI16(STlvEncoder* pEncoder, int16_t value) {
  value = htons(value);
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeI32(STlvEncoder* pEncoder, int16_t type, int32_t value) {
  value = htonl(value);
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueI32(STlvEncoder* pEncoder, int32_t value) {
  value = htonl(value);
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeI64(STlvEncoder* pEncoder, int16_t type, int64_t value) {
  value = htonll(value);
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueI64(STlvEncoder* pEncoder, int64_t value) {
  value = htonll(value);
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeU8(STlvEncoder* pEncoder, int16_t type, uint8_t value) {
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueU8(STlvEncoder* pEncoder, uint8_t value) {
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeU16(STlvEncoder* pEncoder, int16_t type, uint16_t value) {
  value = htons(value);
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueU16(STlvEncoder* pEncoder, uint16_t value) {
  value = htons(value);
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeU64(STlvEncoder* pEncoder, int16_t type, uint64_t value) {
  value = htonll(value);
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueU64(STlvEncoder* pEncoder, uint64_t value) {
  value = htonll(value);
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeDouble(STlvEncoder* pEncoder, int16_t type, double value) {
  int64_t temp = *(int64_t*)&value;
  temp = htonll(temp);
  return tlvEncodeImpl(pEncoder, type, &temp, sizeof(temp));
}

static int32_t tlvEncodeValueDouble(STlvEncoder* pEncoder, double value) {
  int64_t temp = *(int64_t*)&value;
  temp = htonll(temp);
  return tlvEncodeValueImpl(pEncoder, &temp, sizeof(temp));
}

static int32_t tlvEncodeEnum(STlvEncoder* pEncoder, int16_t type, int32_t value) {
  value = htonl(value);
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueEnum(STlvEncoder* pEncoder, int32_t value) {
  value = htonl(value);
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeBool(STlvEncoder* pEncoder, int16_t type, int8_t value) {
  return tlvEncodeImpl(pEncoder, type, &value, sizeof(value));
}

static int32_t tlvEncodeValueBool(STlvEncoder* pEncoder, int8_t value) {
  return tlvEncodeValueImpl(pEncoder, &value, sizeof(value));
}

static int32_t tlvEncodeCStr(STlvEncoder* pEncoder, int16_t type, const char* pValue) {
  if (NULL == pValue) {
    return TSDB_CODE_SUCCESS;
  }
  return tlvEncodeImpl(pEncoder, type, pValue, strlen(pValue));
}

static int32_t tlvEncodeValueCStr(STlvEncoder* pEncoder, const char* pValue) {
  int16_t len = strlen(pValue);
  int32_t code = tlvEncodeValueI16(pEncoder, len);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueImpl(pEncoder, pValue, len);
  }
  return code;
}

static int32_t tlvEncodeBinary(STlvEncoder* pEncoder, int16_t type, const void* pValue, int32_t len) {
  return tlvEncodeImpl(pEncoder, type, pValue, len);
}

static int32_t tlvEncodeObj(STlvEncoder* pEncoder, int16_t type, FToMsg func, const void* pObj) {
  if (NULL == pObj) {
    return TSDB_CODE_SUCCESS;
  }

  if (pEncoder->offset + sizeof(STlv) > pEncoder->allocSize) {
    pEncoder->allocSize = TMAX(pEncoder->allocSize * 2, pEncoder->allocSize + sizeof(STlv));
    void* pNewBuf = taosMemoryRealloc(pEncoder->pBuf, pEncoder->allocSize);
    if (NULL == pNewBuf) {
      return terrno;
    }
    pEncoder->pBuf = pNewBuf;
  }

  int32_t start = pEncoder->offset;
  pEncoder->offset += sizeof(STlv);
  int32_t code = func(pObj, pEncoder);
  if (TSDB_CODE_SUCCESS == code) {
    STlv* pTlv = (STlv*)(pEncoder->pBuf + start);
    pTlv->type = htons(type);
    pTlv->len = htonl(pEncoder->offset - start - sizeof(STlv));
  }
  ++(pEncoder->tlvCount);
  return code;
}

static int32_t tlvEncodeObjArray(STlvEncoder* pEncoder, int16_t type, FToMsg func, const void* pArray, int32_t itemSize,
                                 int32_t num) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (num > 0) {
    int32_t start = pEncoder->offset;
    pEncoder->offset += sizeof(STlv);
    for (size_t i = 0; TSDB_CODE_SUCCESS == code && i < num; ++i) {
      code = tlvEncodeObj(pEncoder, TLV_TYPE_ARRAY_ELEM, func, (const char*)pArray + i * itemSize);
    }
    if (TSDB_CODE_SUCCESS == code) {
      STlv* pTlv = (STlv*)(pEncoder->pBuf + start);
      pTlv->type = htons(type);
      pTlv->len = htonl(pEncoder->offset - start - sizeof(STlv));
    }
  }
  return code;
}

static int32_t tlvEncodeValueArray(STlvEncoder* pEncoder, FToMsg func, const void* pArray, int32_t itemSize,
                                   int32_t num) {
  int32_t code = tlvEncodeValueI32(pEncoder, num);
  for (size_t i = 0; TSDB_CODE_SUCCESS == code && i < num; ++i) {
    code = func((const char*)pArray + i * itemSize, pEncoder);
  }
  return code;
}

static int32_t tlvGetNextTlv(STlvDecoder* pDecoder, STlv** pTlv) {
  if (pDecoder->offset < 0 || pDecoder->bufSize < pDecoder->offset) {
    return TSDB_CODE_INVALID_MSG_LEN;
  }
  if (pDecoder->offset == pDecoder->bufSize) {
    *pTlv = NULL;
    return TSDB_CODE_SUCCESS;
  }
  if (pDecoder->offset > pDecoder->bufSize - (int32_t)sizeof(STlv)) {
    return TSDB_CODE_FAILED;
  }

  if (pDecoder->bufSize - pDecoder->offset < (int32_t)sizeof(STlv)) {
    return TSDB_CODE_INVALID_MSG_LEN;
  }
  *pTlv = (STlv*)(pDecoder->pBuf + pDecoder->offset);
  (*pTlv)->type = ntohs((*pTlv)->type);
  (*pTlv)->len = ntohl((*pTlv)->len);
  if ((*pTlv)->len < 0 || (*pTlv)->len > pDecoder->bufSize - pDecoder->offset - (int32_t)sizeof(STlv)) {
    return TSDB_CODE_INVALID_MSG_LEN;
  }
  pDecoder->offset += sizeof(STlv) + (*pTlv)->len;
  return TSDB_CODE_SUCCESS;
}

static bool tlvDecodeEnd(STlvDecoder* pDecoder) { return pDecoder->offset == pDecoder->bufSize; }

static int32_t tlvDecodeImpl(STlv* pTlv, void* pValue, int32_t len) {
  if (pTlv->len != len) {
    return TSDB_CODE_FAILED;
  }
  memcpy(pValue, pTlv->value, len);
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvDecodeValueImpl(STlvDecoder* pDecoder, void* pValue, int32_t len) {
  if (len < 0 || pDecoder->offset < 0 || pDecoder->offset > pDecoder->bufSize) {
    return TSDB_CODE_INVALID_MSG_LEN;
  }
  // compatible with lower version messages
  if (pDecoder->bufSize == pDecoder->offset) {
    memset(pValue, 0, len);
    return TSDB_CODE_SUCCESS;
  }
  if (len > pDecoder->bufSize - pDecoder->offset) {
    return TSDB_CODE_FAILED;
  }
  memcpy(pValue, pDecoder->pBuf + pDecoder->offset, len);
  pDecoder->offset += len;
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvDecodeI8(STlv* pTlv, int8_t* pValue) { return tlvDecodeImpl(pTlv, pValue, sizeof(*pValue)); }

static int32_t tlvDecodeValueI8(STlvDecoder* pDecoder, int8_t* pValue) {
  return tlvDecodeValueImpl(pDecoder, pValue, sizeof(*pValue));
}

static int32_t tlvDecodeI16(STlv* pTlv, int16_t* pValue) {
  int32_t code = tlvDecodeImpl(pTlv, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohs(*pValue);
  }
  return code;
}

static int32_t tlvDecodeValueI16(STlvDecoder* pDecoder, int16_t* pValue) {
  int32_t code = tlvDecodeValueImpl(pDecoder, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohs(*pValue);
  }
  return code;
}

static int32_t tlvDecodeI32(STlv* pTlv, int32_t* pValue) {
  int32_t code = tlvDecodeImpl(pTlv, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohl(*pValue);
  }
  return code;
}

static int32_t tlvDecodeValueI32(STlvDecoder* pDecoder, int32_t* pValue) {
  int32_t code = tlvDecodeValueImpl(pDecoder, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohl(*pValue);
  }
  return code;
}

static int32_t tlvDecodeI64(STlv* pTlv, int64_t* pValue) {
  int32_t code = tlvDecodeImpl(pTlv, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohll(*pValue);
  }
  return code;
}

static int32_t tlvDecodeValueI64(STlvDecoder* pDecoder, int64_t* pValue) {
  int32_t code = tlvDecodeValueImpl(pDecoder, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
#ifndef NO_UNALIGNED_ACCESS
    *pValue = ntohll(*pValue);
#else
    int64_t value = taosGetInt64Aligned(pValue);
    taosSetInt64Aligned(pValue, ntohll(value));
#endif
  }
  return code;
}

static int32_t tlvDecodeU8(STlv* pTlv, uint8_t* pValue) { return tlvDecodeImpl(pTlv, pValue, sizeof(*pValue)); }

static int32_t tlvDecodeValueU8(STlvDecoder* pDecoder, uint8_t* pValue) {
  return tlvDecodeValueImpl(pDecoder, pValue, sizeof(*pValue));
}

static int32_t tlvDecodeU16(STlv* pTlv, uint16_t* pValue) {
  int32_t code = tlvDecodeImpl(pTlv, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohs(*pValue);
  }
  return code;
}

static int32_t tlvDecodeValueU16(STlvDecoder* pDecoder, uint16_t* pValue) {
  int32_t code = tlvDecodeValueImpl(pDecoder, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohs(*pValue);
  }
  return code;
}

static int32_t tlvDecodeU64(STlv* pTlv, uint64_t* pValue) {
  int32_t code = tlvDecodeImpl(pTlv, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohll(*pValue);
  }
  return code;
}

static int32_t tlvDecodeValueU64(STlvDecoder* pDecoder, uint64_t* pValue) {
  int32_t code = tlvDecodeValueImpl(pDecoder, pValue, sizeof(*pValue));
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = ntohll(*pValue);
  }
  return code;
}

static int32_t tlvDecodeDouble(STlv* pTlv, double* pValue) {
  volatile int64_t temp = 0;
  int32_t code = tlvDecodeI64(pTlv, (int64_t*)&temp);
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = *(double*)&temp;
  }
  return code;
}

static int32_t tlvDecodeValueDouble(STlvDecoder* pDecoder, double* pValue) {
  volatile int64_t temp = 0;
  int32_t code = tlvDecodeValueI64(pDecoder, (int64_t*)&temp);
  if (TSDB_CODE_SUCCESS == code) {
    *pValue = *(double*)&temp;
  }
  return code;
}

static int32_t convertIntegerType(int32_t value, void* pValue, int16_t len) {
  switch (len) {
    case 1:
      *(int8_t*)pValue = value;
      break;
    case 2:
      *(int16_t*)pValue = value;
      break;
    case 4:
      *(int32_t*)pValue = value;
      break;
    default:
      return TSDB_CODE_FAILED;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvDecodeBool(STlv* pTlv, bool* pValue) {
  int8_t  value = 0;
  int32_t code = tlvDecodeI8(pTlv, &value);
  if (TSDB_CODE_SUCCESS == code) {
    code = convertIntegerType(value, pValue, sizeof(bool));
  }
  return code;
}

static int32_t tlvDecodeValueBool(STlvDecoder* pDecoder, bool* pValue) {
  int8_t  value = 0;
  int32_t code = tlvDecodeValueI8(pDecoder, &value);
  if (TSDB_CODE_SUCCESS == code) {
    code = convertIntegerType(value, pValue, sizeof(bool));
  }
  return code;
}

static int32_t tlvDecodeEnum(STlv* pTlv, void* pValue, int16_t len) {
  int32_t value = 0;
  int32_t code = tlvDecodeI32(pTlv, &value);
  if (TSDB_CODE_SUCCESS == code) {
    code = convertIntegerType(value, pValue, len);
  }
  return code;
}

static int32_t tlvDecodeValueEnum(STlvDecoder* pDecoder, void* pValue, int16_t len) {
  int32_t value = 0;
  int32_t code = tlvDecodeValueI32(pDecoder, &value);
  if (TSDB_CODE_SUCCESS == code) {
    code = convertIntegerType(value, pValue, len);
  }
  return code;
}

static int32_t tlvDecodeCStr(STlv* pTlv, char* pValue, int32_t size) {
  if (pTlv->len > size - 1) {
    return TSDB_CODE_FAILED;
  }
  memcpy(pValue, pTlv->value, pTlv->len);
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvDecodeValueCStr(STlvDecoder* pDecoder, char* pValue, int32_t size) {
  int16_t len = 0;
  int32_t code = tlvDecodeValueI16(pDecoder, &len);
  if (TSDB_CODE_SUCCESS == code) {
    // the length comes from the wire, so never let it exceed the fixed-size destination buffer
    if (len < 0 || len >= size) {
      return TSDB_CODE_INVALID_MSG;
    }
    code = tlvDecodeValueImpl(pDecoder, pValue, len);
  }
  return code;
}

static int32_t tlvDecodeCStrP(STlv* pTlv, char** pValue) {
  *pValue = taosStrndup(pTlv->value, pTlv->len);
  return NULL == *pValue ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t tlvDecodeDynBinary(STlv* pTlv, void** pValue) {
  *pValue = taosMemoryMalloc(pTlv->len);
  if (NULL == *pValue) {
    return terrno;
  }
  memcpy(*pValue, pTlv->value, pTlv->len);
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvDecodeBinary(STlv* pTlv, void* pValue) {
  memcpy(pValue, pTlv->value, pTlv->len);
  return TSDB_CODE_SUCCESS;
}

static int32_t tlvDecodeObjFromTlv(STlv* pTlv, FToObject func, void* pObj) {
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  return func(&decoder, pObj);
}

static int32_t tlvDecodeObj(STlvDecoder* pDecoder, FToObject func, void* pObj) {
  STlv*   pTlv = NULL;
  int32_t code = tlvGetNextTlv(pDecoder, &pTlv);
  if (TSDB_CODE_SUCCESS == code) {
    code = NULL == pTlv ? TSDB_CODE_INVALID_MSG_LEN : tlvDecodeObjFromTlv(pTlv, func, pObj);
  }
  return code;
}

static int32_t tlvDecodeObjArray(STlvDecoder* pDecoder, FToObject func, void* pArray, int32_t itemSize,
                                 int32_t capacity, int32_t* pNum) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = 0;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    if (i >= capacity) return TSDB_CODE_INVALID_MSG_LEN;
    code = tlvDecodeObjFromTlv(pTlv, func, (char*)pArray + itemSize * i++);
  }
  *pNum = i;
  return code;
}

static int32_t tlvDecodeValueArray(STlvDecoder* pDecoder, FToObject func, void* pArray, int32_t itemSize,
                                   int32_t capacity, int32_t* pNum) {
  int32_t code = tlvDecodeValueI32(pDecoder, pNum);
  if (TSDB_CODE_SUCCESS != code || *pNum < 0 || *pNum > capacity) return TSDB_CODE_INVALID_MSG_LEN;
  for (size_t i = 0; TSDB_CODE_SUCCESS == code && i < *pNum; ++i) {
    code = func(pDecoder, (char*)pArray + i * itemSize);
  }
  return code;
}

static int32_t tlvDecodeObjArrayFromTlv(STlv* pTlv, FToObject func, void* pArray, int32_t itemSize,
                                        int32_t capacity, int32_t* pNum) {
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  return tlvDecodeObjArray(&decoder, func, pArray, itemSize, capacity, pNum);
}

static int32_t tlvDecodeDynObjFromTlv(STlv* pTlv, FMakeObject makeFunc, FToObject toFunc, void** pObj) {
  int32_t code = makeFunc(pTlv->type, (SNode**)pObj);
  if (NULL == *pObj) {
    nodesError("tlvDecodeDynObjFromTlv make node failed, type=%d", pTlv->type);
    return code;
  }
  code = tlvDecodeObjFromTlv(pTlv, toFunc, *pObj);
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("tlvDecodeDynObjFromTlv decode failed, type=%d(%s), code:%x", pTlv->type,
               nodesNodeName(nodeType(*pObj)), code);
  } else if (nodeMsgValidation != NULL && nodeMsgValidation->code == TSDB_CODE_SUCCESS) {
    nodeMsgValidation->code = nodeMsgValidation->validate(*pObj);
  }
  return code;
}

enum { DATA_TYPE_CODE_TYPE = 1, DATA_TYPE_CODE_PRECISION, DATA_TYPE_CODE_SCALE, DATA_TYPE_CODE_BYTES };

static int32_t dataTypeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataType* pNode = (const SDataType*)pObj;

  int32_t code = tlvEncodeValueI8(pEncoder, pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU8(pEncoder, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU8(pEncoder, pNode->scale);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->bytes);
  }

  return code;
}

static int32_t dataTypeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataType* pNode = (const SDataType*)pObj;

  int32_t code = tlvEncodeI8(pEncoder, DATA_TYPE_CODE_TYPE, pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU8(pEncoder, DATA_TYPE_CODE_PRECISION, pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU8(pEncoder, DATA_TYPE_CODE_SCALE, pNode->scale);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, DATA_TYPE_CODE_BYTES, pNode->bytes);
  }

  return code;
}

static int32_t msgToDataTypeInline(STlvDecoder* pDecoder, void* pObj) {
  SDataType* pNode = (SDataType*)pObj;

  int32_t code = tlvDecodeValueI8(pDecoder, &pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU8(pDecoder, &pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU8(pDecoder, &pNode->scale);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->bytes);
  }

  return code;
}

static int32_t msgToDataType(STlvDecoder* pDecoder, void* pObj) {
  SDataType* pNode = (SDataType*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case DATA_TYPE_CODE_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->type);
        break;
      case DATA_TYPE_CODE_PRECISION:
        code = tlvDecodeU8(pTlv, &pNode->precision);
        break;
      case DATA_TYPE_CODE_SCALE:
        code = tlvDecodeU8(pTlv, &pNode->scale);
        break;
      case DATA_TYPE_CODE_BYTES:
        code = tlvDecodeI32(pTlv, &pNode->bytes);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  EXPR_CODE_RES_TYPE = 1,
  EXPR_CODE_BIND_TUPLE_FUNC_IDX,
  EXPR_CODE_TUPLE_FUNC_IDX,
  EXPR_CODE_HAS_NULL,
  EXPR_CODE_ALIAS_NAME,
  EXPR_CODE_USER_ALIAS
};

static int32_t exprNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SExprNode* pNode = (const SExprNode*)pObj;
  int32_t          code = tlvEncodeObj(pEncoder, EXPR_CODE_RES_TYPE, dataTypeToMsg, &pNode->resType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, EXPR_CODE_HAS_NULL, pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, EXPR_CODE_BIND_TUPLE_FUNC_IDX, pNode->relatedTo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, EXPR_CODE_TUPLE_FUNC_IDX, pNode->bindExprID);
  }
  // aliasName / userAlias are needed by FQ remote-plan SQL rendering on the
  // server side (a logic-node sub-tree is shipped via TLV, not slot-bound).
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXPR_CODE_ALIAS_NAME, pNode->aliasName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXPR_CODE_USER_ALIAS, pNode->userAlias);
  }
  return code;
}

static int32_t msgToExprNode(STlvDecoder* pDecoder, void* pObj) {
  SExprNode* pNode = (SExprNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case EXPR_CODE_RES_TYPE:
        code = tlvDecodeObjFromTlv(pTlv, msgToDataType, &pNode->resType);
        break;
      case EXPR_CODE_BIND_TUPLE_FUNC_IDX:
        code = tlvDecodeI32(pTlv, &pNode->relatedTo);
        break;
      case EXPR_CODE_TUPLE_FUNC_IDX:
        code = tlvDecodeI32(pTlv, &pNode->bindExprID);
        break;
      case EXPR_CODE_HAS_NULL:
        code = tlvDecodeBool(pTlv, &pNode->hasNull);
        break;
      case EXPR_CODE_ALIAS_NAME:
        code = tlvDecodeCStr(pTlv, pNode->aliasName, sizeof(pNode->aliasName));
        break;
      case EXPR_CODE_USER_ALIAS:
        code = tlvDecodeCStr(pTlv, pNode->userAlias, sizeof(pNode->userAlias));
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  COLUMN_CODE_INLINE_ATTRS = 1,
  COLUMN_CODE_ALIAS_NAME,
  COLUMN_CODE_USER_ALIAS,
  COLUMN_CODE_HAS_NULL,
  COLUMN_CODE_REF_SOURCE_NAME,
  COLUMN_CODE_REF_SCHEMA_NAME,   // appended: SQL Server schema segment on external column refs
  COLUMN_CODE_FLAGS,             // appended: column flag bits (e.g. TIME_ALIGN output marker)
  COLUMN_CODE_ALIGN_SPAN_VALUE,  // appended: TIME_ALIGN time-range duration count
  COLUMN_CODE_ALIGN_SPAN_UNIT,   // appended: TIME_ALIGN time-range duration unit
};

static int32_t columnNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SColumnNode* pNode = (const SColumnNode*)pObj;

  int32_t code = dataTypeInlineToMsg(&pNode->node.resType, pEncoder);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->node.relatedTo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->node.bindExprID);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI16(pEncoder, pNode->colId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueEnum(pEncoder, pNode->colType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->dbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->tableAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->colName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->dataBlockId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI16(pEncoder, pNode->slotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->tableHasPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->isPk);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI16(pEncoder, pNode->numOfPKs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->isPrimTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->hasDep);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->hasRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->refDbName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->refTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->refColName);
  }
  return code;
}

static int32_t columnNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SColumnNode* pNode = (const SColumnNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, COLUMN_CODE_INLINE_ATTRS, columnNodeInlineToMsg, pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, COLUMN_CODE_ALIAS_NAME, pNode->node.aliasName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, COLUMN_CODE_USER_ALIAS, pNode->node.userAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, COLUMN_CODE_HAS_NULL, pNode->node.hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, COLUMN_CODE_REF_SOURCE_NAME, pNode->refSourceName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, COLUMN_CODE_REF_SCHEMA_NAME, pNode->refSchemaName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU8(pEncoder, COLUMN_CODE_FLAGS, pNode->flags);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isAlignOut && pNode->alignHasSpan) {
    code = tlvEncodeI64(pEncoder, COLUMN_CODE_ALIGN_SPAN_VALUE, pNode->alignSpanValue);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isAlignOut && pNode->alignHasSpan) {
    code = tlvEncodeI8(pEncoder, COLUMN_CODE_ALIGN_SPAN_UNIT, pNode->alignSpanUnit);
  }

  return code;
}

static int32_t msgToColumnNodeInline(STlvDecoder* pDecoder, void* pObj) {
  SColumnNode* pNode = (SColumnNode*)pObj;

  int32_t code = msgToDataTypeInline(pDecoder, &pNode->node.resType);
    if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->node.relatedTo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->node.bindExprID);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU64(pDecoder, &pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI16(pDecoder, &pNode->colId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueEnum(pDecoder, &pNode->colType, sizeof(pNode->colType));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->dbName, sizeof(pNode->dbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->tableName, sizeof(pNode->tableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->tableAlias, sizeof(pNode->tableAlias));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->colName, sizeof(pNode->colName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->dataBlockId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI16(pDecoder, &pNode->slotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->tableHasPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->isPk);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI16(pDecoder, &pNode->numOfPKs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->isPrimTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->hasDep);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->hasRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->refDbName, sizeof(pNode->refDbName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->refTableName, sizeof(pNode->refTableName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->refColName, sizeof(pNode->refColName));
  }
  return code;
}

static int32_t msgToColumnNode(STlvDecoder* pDecoder, void* pObj) {
  SColumnNode* pNode = (SColumnNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case COLUMN_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToColumnNodeInline, pNode);
        break;
      case COLUMN_CODE_ALIAS_NAME:
        code = tlvDecodeCStr(pTlv, pNode->node.aliasName, sizeof(pNode->node.aliasName));
        break;
      case COLUMN_CODE_USER_ALIAS:
        code = tlvDecodeCStr(pTlv, pNode->node.userAlias, sizeof(pNode->node.userAlias));
        break;
      case COLUMN_CODE_HAS_NULL:
        code = tlvDecodeBool(pTlv, &pNode->node.hasNull);
        break;
      case COLUMN_CODE_REF_SOURCE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->refSourceName, sizeof(pNode->refSourceName));
        break;
      case COLUMN_CODE_REF_SCHEMA_NAME:
        code = tlvDecodeCStr(pTlv, pNode->refSchemaName, sizeof(pNode->refSchemaName));
        break;
      case COLUMN_CODE_FLAGS:
        code = tlvDecodeU8(pTlv, &pNode->flags);
        break;
      case COLUMN_CODE_ALIGN_SPAN_VALUE:
        code = tlvDecodeI64(pTlv, &pNode->alignSpanValue);
        break;
      case COLUMN_CODE_ALIGN_SPAN_UNIT:
        code = tlvDecodeI8(pTlv, &pNode->alignSpanUnit);
        break;
      default:
        break;
    }
  }

  if ((qDebugFlag & DEBUG_DEBUG) &&
      ('\0' != pNode->node.aliasName[0] || '\0' != pNode->node.userAlias[0])) {
    qDebug("FQ-MSG: decoded column col=%s alias=%s userAlias=%s hasNull=%d",
           pNode->colName, pNode->node.aliasName, pNode->node.userAlias, (int)pNode->node.hasNull);
  }

  return code;
}

enum {
  VALUE_CODE_EXPR_BASE = 1,
  VALUE_CODE_LITERAL,
  VALUE_CODE_FLAG,
  VALUE_CODE_TRANSLATE,
  VALUE_CODE_NOT_RESERVED,
  VALUE_CODE_IS_NULL,
  VALUE_CODE_DATUM,
  VALUE_CODE_PLACEHOLDER_NO,
  VALUE_CODE_CHARSET_NAME
};

static int32_t datumToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SValueNode* pNode = (const SValueNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      break;
    case TSDB_DATA_TYPE_BOOL:
      code = tlvEncodeBool(pEncoder, VALUE_CODE_DATUM, pNode->datum.b);
      break;
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      code = tlvEncodeI64(pEncoder, VALUE_CODE_DATUM, pNode->datum.i);
      break;
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      code = tlvEncodeU64(pEncoder, VALUE_CODE_DATUM, pNode->datum.u);
      break;
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
      code = tlvEncodeDouble(pEncoder, VALUE_CODE_DATUM, pNode->datum.d);
      break;
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_GEOMETRY:
      if (pNode->datum.p) {
        code = tlvEncodeBinary(pEncoder, VALUE_CODE_DATUM, pNode->datum.p, varDataTLen(pNode->datum.p));
      }
      break;
    case TSDB_DATA_TYPE_JSON:
      if (pNode->datum.p) {
        code = tlvEncodeBinary(pEncoder, VALUE_CODE_DATUM, pNode->datum.p, getJsonValueLen(pNode->datum.p));
      }
      break;
    case TSDB_DATA_TYPE_DECIMAL:
      if (pNode->datum.p) {
        code = tlvEncodeBinary(pEncoder, VALUE_CODE_DATUM, pNode->datum.p, pNode->node.resType.bytes);
      }
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
      code = tlvEncodeI64(pEncoder, VALUE_CODE_DATUM, pNode->datum.i);
      break;
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      if (!nodesIsBinaryLiteralDatum(pNode)) break;
      // fall through
    case TSDB_DATA_TYPE_BLOB:
      if (pNode->datum.p) {
        code = tlvEncodeBinary(pEncoder, VALUE_CODE_DATUM, pNode->datum.p, blobDataTLen(pNode->datum.p));
      }
      break;
      // todo
    default:
      break;
  }

  return code;
}

// See nodesGetCharsetName/nodesDecodeCharsetName for fallback and error
// semantics.
static int32_t charsetCxtToMsg(const void* pCharsetCxt, int16_t type,
                               STlvEncoder* pEncoder) {
  return tlvEncodeCStr(pEncoder, type, nodesGetCharsetName(pCharsetCxt));
}

static int32_t msgToCharsetCxt(STlv* pTlv, void** pCharsetCxt) {
  char name[TD_CHARSET_LEN] = {0};

  if (pTlv->len >= TD_CHARSET_LEN) {
    return TSDB_CODE_INVALID_MSG_LEN;
  }
  int32_t code = tlvDecodeCStr(pTlv, name, sizeof(name));
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesDecodeCharsetName(name, pCharsetCxt);
  }
  return code;
}

static int32_t valueNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SValueNode* pNode = (const SValueNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, VALUE_CODE_EXPR_BASE, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, VALUE_CODE_LITERAL, pNode->literal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, VALUE_CODE_FLAG, pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, VALUE_CODE_TRANSLATE, pNode->translate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, VALUE_CODE_NOT_RESERVED, pNode->notReserved);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, VALUE_CODE_IS_NULL, pNode->isNull);
  }
  if (TSDB_CODE_SUCCESS == code && !pNode->isNull && !IS_VAL_UNSET(pNode->flag) && pNode->translate) {
    code = datumToMsg(pNode, pEncoder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI16(pEncoder, VALUE_CODE_PLACEHOLDER_NO, pNode->placeholderNo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToMsg(pNode->charsetCxt, VALUE_CODE_CHARSET_NAME,
                           pEncoder);
  }

  return code;
}

static int32_t msgToDatum(STlv* pTlv, void* pObj) {
  SValueNode* pNode = (SValueNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      break;
    case TSDB_DATA_TYPE_BOOL:
      code = tlvDecodeBool(pTlv, &pNode->datum.b);
      *(bool*)&pNode->typeData = pNode->datum.b;
      break;
    case TSDB_DATA_TYPE_TINYINT:
      code = tlvDecodeI64(pTlv, &pNode->datum.i);
      *(int8_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      code = tlvDecodeI64(pTlv, &pNode->datum.i);
      *(int16_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_INT:
      code = tlvDecodeI64(pTlv, &pNode->datum.i);
      *(int32_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_BIGINT:
      code = tlvDecodeI64(pTlv, &pNode->datum.i);
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_TIMESTAMP:
      code = tlvDecodeI64(pTlv, &pNode->datum.i);
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      code = tlvDecodeU64(pTlv, &pNode->datum.u);
      *(uint8_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      code = tlvDecodeU64(pTlv, &pNode->datum.u);
      *(uint16_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UINT:
      code = tlvDecodeU64(pTlv, &pNode->datum.u);
      *(uint32_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      code = tlvDecodeU64(pTlv, &pNode->datum.u);
      *(uint64_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      code = tlvDecodeDouble(pTlv, &pNode->datum.d);
      *(float*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      code = tlvDecodeDouble(pTlv, &pNode->datum.d);
      *(double*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY: {
      if (pNode->node.resType.bytes < 0 || pNode->node.resType.bytes > TSDB_MAX_FIELD_LEN ||
          pTlv->len < VARSTR_HEADER_SIZE || pTlv->len > pNode->node.resType.bytes + VARSTR_HEADER_SIZE) {
        code = TSDB_CODE_FAILED;
        break;
      }
      pNode->datum.p = taosMemoryCalloc(1, pNode->node.resType.bytes + VARSTR_HEADER_SIZE + 1);
      if (NULL == pNode->datum.p) {
        code = terrno;
        break;
      }
      code = tlvDecodeBinary(pTlv, pNode->datum.p);
      if (TSDB_CODE_SUCCESS == code) {
        varDataSetLen(pNode->datum.p, pTlv->len - VARSTR_HEADER_SIZE);
      }
      break;
    }
    case TSDB_DATA_TYPE_JSON: {
      if (pTlv->len <= 0 || pTlv->len > TSDB_MAX_JSON_TAG_LEN) {
        code = TSDB_CODE_FAILED;
        break;
      }
      code = tlvDecodeDynBinary(pTlv, (void**)&pNode->datum.p);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL:
      if (pNode->node.resType.bytes != DECIMAL128_BYTES || pTlv->len != DECIMAL128_BYTES) {
        code = TSDB_CODE_FAILED;
        break;
      }
      pNode->datum.p = taosMemoryCalloc(1, pNode->node.resType.bytes);
      if (!pNode->datum.p) {
        code = terrno;
        break;
      }
      code = tlvDecodeBinary(pTlv, pNode->datum.p);
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
      code = tlvDecodeI64(pTlv, &pNode->datum.i);
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      if (!nodesIsBinaryLiteralDatum(pNode)) break;
      // fall through
    case TSDB_DATA_TYPE_BLOB:
      if (pNode->node.resType.bytes < 0 || pNode->node.resType.bytes > TSDB_MAX_BLOB_LEN ||
          pTlv->len < BLOBSTR_HEADER_SIZE || pTlv->len > pNode->node.resType.bytes + BLOBSTR_HEADER_SIZE) {
        code = TSDB_CODE_FAILED;
        break;
      }
      pNode->datum.p = taosMemoryCalloc(1, pNode->node.resType.bytes + BLOBSTR_HEADER_SIZE + 1);
      if (NULL == pNode->datum.p) {
        code = terrno;
        break;
      }
      code = tlvDecodeBinary(pTlv, pNode->datum.p);
      if (TSDB_CODE_SUCCESS == code) {
        blobDataSetLen(pNode->datum.p, pTlv->len - BLOBSTR_HEADER_SIZE);
      }
      break;
      // todo
    default:
      break;
  }

  return code;
}

static int32_t msgToValueNode(STlvDecoder* pDecoder, void* pObj) {
  SValueNode* pNode = (SValueNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  bool    hasExprBase = false;
  bool    hasDatum = false;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case VALUE_CODE_EXPR_BASE:
        code = (hasExprBase || hasDatum) ? TSDB_CODE_INVALID_MSG_LEN
                                          : tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        hasExprBase = true;
        break;
      case VALUE_CODE_LITERAL:
        code = tlvDecodeCStrP(pTlv, &pNode->literal);
        break;
      case VALUE_CODE_FLAG:
        code = tlvDecodeI32(pTlv, &pNode->flag);
        break;
      case VALUE_CODE_TRANSLATE:
        code = tlvDecodeBool(pTlv, &pNode->translate);
        break;
      case VALUE_CODE_NOT_RESERVED:
        code = tlvDecodeBool(pTlv, &pNode->notReserved);
        break;
      case VALUE_CODE_IS_NULL:
        code = tlvDecodeBool(pTlv, &pNode->isNull);
        break;
      case VALUE_CODE_DATUM:
        code = (!hasExprBase || hasDatum) ? TSDB_CODE_INVALID_MSG_LEN : msgToDatum(pTlv, pNode);
        hasDatum = true;
        break;
      case VALUE_CODE_PLACEHOLDER_NO:
        code = tlvDecodeI16(pTlv, &pNode->placeholderNo);
        break;
      case VALUE_CODE_CHARSET_NAME:
        code = msgToCharsetCxt(pTlv, &pNode->charsetCxt);
        break;
      default:
        break;
    }
  }

  if (code == TSDB_CODE_SUCCESS && nodesIsBinaryLiteralDecimal(pNode) && !hasDatum) {
    return TSDB_CODE_INVALID_MSG;
  }
  return code;
}

enum {
  REMOTE_VALUE_CODE_VAL = 1,
  REMOTE_VALUE_CODE_VAL_SET,
  REMOTE_VALUE_CODE_SUBQ_IDX,
  REMOTE_VALUE_CODE_RENDER_MODE,
  REMOTE_VALUE_CODE_REMOTE_PLAN
};

static int32_t remoteValueNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SRemoteValueNode* pNode = (const SRemoteValueNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, REMOTE_VALUE_CODE_VAL, valueNodeToMsg, pNode);
/*
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, REMOTE_VALUE_CODE_VAL_SET, pNode->valSet);
  }
*/
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_VALUE_CODE_SUBQ_IDX, pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_VALUE_CODE_RENDER_MODE, (int32_t)pNode->renderMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pRemotePlan) {
    code = tlvEncodeObj(pEncoder, REMOTE_VALUE_CODE_REMOTE_PLAN, nodeToMsg, pNode->pRemotePlan);
  }

  return code;
}


static int32_t msgToRemoteValueNode(STlvDecoder* pDecoder, void* pObj) {
  SRemoteValueNode* pNode = (SRemoteValueNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case REMOTE_VALUE_CODE_VAL:
        code = tlvDecodeObjFromTlv(pTlv, msgToValueNode, &pNode->val);
        break;
/*
      case REMOTE_VALUE_CODE_VAL_SET:
        code = tlvDecodeBool(pTlv, &pNode->valSet);
        break;
*/
      case REMOTE_VALUE_CODE_SUBQ_IDX:
        code = tlvDecodeI32(pTlv, &pNode->subQIdx);
        break;
      case REMOTE_VALUE_CODE_RENDER_MODE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->renderMode);
        break;
      case REMOTE_VALUE_CODE_REMOTE_PLAN:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pRemotePlan);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  REMOTE_VALUELIST_CODE_EXPR = 1,
  REMOTE_VALUELIST_CODE_FLAG,
  REMOTE_VALUELIST_CODE_SUBQ_IDX,
  REMOTE_VALUELIST_CODE_IN_SUBQUERY_SQL,
  REMOTE_VALUELIST_CODE_RENDER_MODE,
  REMOTE_VALUELIST_CODE_REMOTE_PLAN
};

static int32_t remoteValueListNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SRemoteValueListNode* pNode = (const SRemoteValueListNode*)pObj;

  qDebug("FQ-MSG: encode remote value list subQIdx=%d renderMode=%d hasOrigSql=%d remotePlan=%p",
         pNode->subQIdx, (int)pNode->renderMode, NULL != pNode->inSubquerySql, pNode->pRemotePlan);
  int32_t code = tlvEncodeObj(pEncoder, REMOTE_VALUELIST_CODE_EXPR, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_VALUELIST_CODE_FLAG, pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_VALUELIST_CODE_SUBQ_IDX, pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->inSubquerySql) {
    code = tlvEncodeCStr(pEncoder, REMOTE_VALUELIST_CODE_IN_SUBQUERY_SQL, pNode->inSubquerySql);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_VALUELIST_CODE_RENDER_MODE, (int32_t)pNode->renderMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pRemotePlan) {
    code = tlvEncodeObj(pEncoder, REMOTE_VALUELIST_CODE_REMOTE_PLAN, nodeToMsg, pNode->pRemotePlan);
  }

  return code;
}


static int32_t msgToRemoteValueListNode(STlvDecoder* pDecoder, void* pObj) {
  SRemoteValueListNode* pNode = (SRemoteValueListNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case REMOTE_VALUELIST_CODE_EXPR:
        code = tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        break;
      case REMOTE_VALUELIST_CODE_FLAG:
        code = tlvDecodeI32(pTlv, &pNode->flag);
        break;
      case REMOTE_VALUELIST_CODE_SUBQ_IDX:
        code = tlvDecodeI32(pTlv, &pNode->subQIdx);
        break;
      case REMOTE_VALUELIST_CODE_IN_SUBQUERY_SQL:
        code = tlvDecodeCStrP(pTlv, &pNode->inSubquerySql);
        break;
      case REMOTE_VALUELIST_CODE_RENDER_MODE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->renderMode);
        break;
      case REMOTE_VALUELIST_CODE_REMOTE_PLAN:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pRemotePlan);
        break;
      default:
        break;
    }
  }
  qDebug("FQ-MSG: decoded remote value list subQIdx=%d renderMode=%d hasOrigSql=%d remotePlan=%p",
         pNode->subQIdx, (int)pNode->renderMode, NULL != pNode->inSubquerySql, pNode->pRemotePlan);

  return code;
}

enum {
  REMOTE_ROW_CODE_VAL = 1,
  REMOTE_ROW_CODE_IS_MIN,
  REMOTE_ROW_CODE_VAL_SET,
  REMOTE_ROW_CODE_HAS_VALUE,
  REMOTE_ROW_CODE_HAS_NULL,
  REMOTE_ROW_CODE_SUBQ_IDX,
  REMOTE_ROW_CODE_SUBQUERY_SQL,
  REMOTE_ROW_CODE_RENDER_MODE,
  REMOTE_ROW_CODE_REMOTE_PLAN
};

static int32_t remoteRowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SRemoteRowNode* pNode = (const SRemoteRowNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, REMOTE_ROW_CODE_VAL, valueNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, REMOTE_ROW_CODE_IS_MIN, pNode->isMinVal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, REMOTE_ROW_CODE_VAL_SET, pNode->valSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, REMOTE_ROW_CODE_HAS_VALUE, pNode->hasValue);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, REMOTE_ROW_CODE_HAS_NULL, pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_ROW_CODE_SUBQ_IDX, pNode->subQIdx);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pSubquerySql) {
    code = tlvEncodeCStr(pEncoder, REMOTE_ROW_CODE_SUBQUERY_SQL, pNode->pSubquerySql);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_ROW_CODE_RENDER_MODE, (int32_t)pNode->renderMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pRemotePlan) {
    code = tlvEncodeObj(pEncoder, REMOTE_ROW_CODE_REMOTE_PLAN, nodeToMsg, pNode->pRemotePlan);
  }

  return code;
}


static int32_t msgToRemoteRowNode(STlvDecoder* pDecoder, void* pObj) {
  SRemoteRowNode* pNode = (SRemoteRowNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case REMOTE_ROW_CODE_VAL:
        code = tlvDecodeObjFromTlv(pTlv, msgToValueNode, &pNode->val);
        break;
      case REMOTE_ROW_CODE_IS_MIN:
        code = tlvDecodeBool(pTlv, &pNode->isMinVal);
        break;
      case REMOTE_ROW_CODE_VAL_SET:
        code = tlvDecodeBool(pTlv, &pNode->valSet);
        break;
      case REMOTE_ROW_CODE_HAS_VALUE:
        code = tlvDecodeBool(pTlv, &pNode->hasValue);
        break;
      case REMOTE_ROW_CODE_HAS_NULL:
        code = tlvDecodeBool(pTlv, &pNode->hasNull);
        break;
      case REMOTE_ROW_CODE_SUBQ_IDX:
        code = tlvDecodeI32(pTlv, &pNode->subQIdx);
        break;
      case REMOTE_ROW_CODE_SUBQUERY_SQL:
        code = tlvDecodeCStrP(pTlv, &pNode->pSubquerySql);
        break;
      case REMOTE_ROW_CODE_RENDER_MODE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->renderMode);
        break;
      case REMOTE_ROW_CODE_REMOTE_PLAN:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pRemotePlan);
        break;
      default:
        break;
    }
  }

  return code;
}

static int32_t remoteZeroRowsNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  return remoteValueNodeToMsg(pObj, pEncoder);
}


static int32_t msgToRemoteZeroRowsNode(STlvDecoder* pDecoder, void* pObj) {
  return msgToRemoteValueNode(pDecoder, pObj);
}

enum {
  REMOTE_TABLE_CODE_FLAG = 1,
  REMOTE_TABLE_CODE_RES_COLS,
  REMOTE_TABLE_CODE_SUBQ_IDX
};

static int32_t remoteTableNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SRemoteTableNode* pNode = (const SRemoteTableNode*)pObj;

  int32_t code = tlvEncodeI32(pEncoder, REMOTE_TABLE_CODE_FLAG, pNode->flag);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_TABLE_CODE_RES_COLS, pNode->resCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, REMOTE_TABLE_CODE_SUBQ_IDX, pNode->subQIdx);
  }

  return code;
}



static int32_t msgToRemoteTableNode(STlvDecoder* pDecoder, void* pObj) {
  SRemoteTableNode* pNode = (SRemoteTableNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case REMOTE_TABLE_CODE_FLAG:
        code = tlvDecodeI32(pTlv, &pNode->flag);
        break;
      case REMOTE_TABLE_CODE_RES_COLS:
        code = tlvDecodeI32(pTlv, &pNode->resCols);
        break;
      case REMOTE_TABLE_CODE_SUBQ_IDX:
        code = tlvDecodeI32(pTlv, &pNode->subQIdx);
        break;
      default:
        break;
    }
  }

  return code;
}



enum { OPERATOR_CODE_EXPR_BASE = 1, OPERATOR_CODE_OP_TYPE, OPERATOR_CODE_LEFT,
  OPERATOR_CODE_RIGHT, OPERATOR_CODE_FLAG, OPERATOR_CODE_TIMEZONE_NAME,
  OPERATOR_CODE_CHARSET_NAME };

static int32_t operatorNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SOperatorNode* pNode = (const SOperatorNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, OPERATOR_CODE_EXPR_BASE, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, OPERATOR_CODE_OP_TYPE, pNode->opType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, OPERATOR_CODE_FLAG, pNode->flag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, OPERATOR_CODE_LEFT, nodeToMsg, pNode->pLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, OPERATOR_CODE_RIGHT, nodeToMsg, pNode->pRight);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, OPERATOR_CODE_TIMEZONE_NAME,
                         pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToMsg(pNode->charsetCxt, OPERATOR_CODE_CHARSET_NAME,
                           pEncoder);
  }

  return code;
}

static int32_t msgToOperatorNode(STlvDecoder* pDecoder, void* pObj) {
  SOperatorNode* pNode = (SOperatorNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case OPERATOR_CODE_EXPR_BASE:
        code = tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        break;
      case OPERATOR_CODE_OP_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->opType, sizeof(pNode->opType));
        break;
      case OPERATOR_CODE_FLAG:
        code = tlvDecodeI32(pTlv, &pNode->flag);
        break;
      case OPERATOR_CODE_LEFT:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pLeft);
        break;
      case OPERATOR_CODE_RIGHT:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pRight);
        break;
      case OPERATOR_CODE_TIMEZONE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->timezoneName,
                             sizeof(pNode->timezoneName));
        if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
          code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                                (void**)&pNode->tz,
                                                &pNode->ownsTimezone);
        }
        break;
      case OPERATOR_CODE_CHARSET_NAME:
        code = msgToCharsetCxt(pTlv, &pNode->charsetCxt);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { LOGIC_COND_CODE_EXPR_BASE = 1, LOGIC_COND_CODE_COND_TYPE, LOGIC_COND_CODE_PARAMETERS };

static int32_t logicConditionNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SLogicConditionNode* pNode = (const SLogicConditionNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, LOGIC_COND_CODE_EXPR_BASE, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, LOGIC_COND_CODE_COND_TYPE, pNode->condType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_COND_CODE_PARAMETERS, nodeListToMsg, pNode->pParameterList);
  }

  return code;
}

static int32_t msgToLogicConditionNode(STlvDecoder* pDecoder, void* pObj) {
  SLogicConditionNode* pNode = (SLogicConditionNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_COND_CODE_EXPR_BASE:
        code = tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        break;
      case LOGIC_COND_CODE_COND_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->condType, sizeof(pNode->condType));
        break;
      case LOGIC_COND_CODE_PARAMETERS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pParameterList);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  FUNCTION_CODE_EXPR_BASE = 1,
  FUNCTION_CODE_FUNCTION_NAME,
  FUNCTION_CODE_FUNCTION_ID,
  FUNCTION_CODE_FUNCTION_TYPE,
  FUNCTION_CODE_PARAMETERS,
  FUNCTION_CODE_UDF_BUF_SIZE,
  FUNCTION_NODE_HAS_PK,
  FUNCTION_NODE_PK_BYTES,
  FUNCTION_CODE_IS_MERGE_FUNC,
  FUNCTION_CODE_MERGE_FUNC_OF,
  FUNCTION_CODE_TRIM_TYPE,
  FUNCTION_SRC_FUNC_INPUT_TYPE,
  FUNCTION_CODE_IS_DISTINCT,
  FUNCTION_CODE_OVER,
  FUNCTION_CODE_TZ_NAME,
  FUNCTION_CODE_CHARSET_NAME,
  FUNCTION_CODE_IGNORE_RESULT_ROW_COUNT,
  FUNCTION_CODE_SAMPLE_PARAM_IDX,
};

static int32_t functionNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SFunctionNode* pNode = (const SFunctionNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, FUNCTION_CODE_EXPR_BASE, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, FUNCTION_CODE_FUNCTION_NAME, pNode->functionName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, FUNCTION_CODE_FUNCTION_ID, pNode->funcId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, FUNCTION_CODE_FUNCTION_TYPE, pNode->funcType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, FUNCTION_CODE_PARAMETERS, nodeListToMsg, pNode->pParameterList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, FUNCTION_CODE_OVER, nodeToMsg, pNode->pOver);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, FUNCTION_CODE_UDF_BUF_SIZE, pNode->udfBufSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, FUNCTION_NODE_HAS_PK, pNode->hasPk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, FUNCTION_NODE_PK_BYTES, pNode->pkBytes);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, FUNCTION_CODE_IS_MERGE_FUNC, pNode->hasOriginalFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, FUNCTION_CODE_MERGE_FUNC_OF, pNode->originalFuncId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, FUNCTION_CODE_TRIM_TYPE, pNode->trimType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, FUNCTION_SRC_FUNC_INPUT_TYPE, dataTypeInlineToMsg, &pNode->srcFuncInputType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, FUNCTION_CODE_IS_DISTINCT, pNode->isDistinct);
  }
  if (!code && pNode->sampleParamIdx) {
    code = tlvEncodeI32(pEncoder, FUNCTION_CODE_SAMPLE_PARAM_IDX,
                        pNode->sampleParamIdx);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->ignoreResultRowCount) {
    code = tlvEncodeBool(pEncoder, FUNCTION_CODE_IGNORE_RESULT_ROW_COUNT, pNode->ignoreResultRowCount);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tzName[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, FUNCTION_CODE_TZ_NAME, pNode->tzName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToMsg(pNode->charsetCxt, FUNCTION_CODE_CHARSET_NAME,
                           pEncoder);
  }

  return code;
}

static int32_t msgToFunctionNode(STlvDecoder* pDecoder, void* pObj) {
  SFunctionNode* pNode = (SFunctionNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case FUNCTION_CODE_EXPR_BASE:
        code = tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        break;
      case FUNCTION_CODE_FUNCTION_NAME:
        code = tlvDecodeCStr(pTlv, pNode->functionName, sizeof(pNode->functionName));
        break;
      case FUNCTION_CODE_FUNCTION_ID:
        code = tlvDecodeI32(pTlv, &pNode->funcId);
        break;
      case FUNCTION_CODE_FUNCTION_TYPE:
        code = tlvDecodeI32(pTlv, &pNode->funcType);
        break;
      case FUNCTION_CODE_PARAMETERS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pParameterList);
        break;
      case FUNCTION_CODE_OVER:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pOver);
        break;
      case FUNCTION_CODE_UDF_BUF_SIZE:
        code = tlvDecodeI32(pTlv, &pNode->udfBufSize);
        break;
      case FUNCTION_NODE_HAS_PK:
        code = tlvDecodeBool(pTlv, &pNode->hasPk);
        break;
      case FUNCTION_NODE_PK_BYTES:
        code = tlvDecodeI32(pTlv, &pNode->pkBytes);
        break;  
      case FUNCTION_CODE_IS_MERGE_FUNC:
        code = tlvDecodeBool(pTlv, &pNode->hasOriginalFunc);
        break;
      case FUNCTION_CODE_MERGE_FUNC_OF:
        code = tlvDecodeI32(pTlv, &pNode->originalFuncId);
        break;
      case FUNCTION_CODE_TRIM_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->trimType, sizeof(pNode->trimType));
        break;
      case FUNCTION_SRC_FUNC_INPUT_TYPE:
        code = tlvDecodeObjFromTlv(pTlv, msgToDataTypeInline, &pNode->srcFuncInputType);
        break;
      case FUNCTION_CODE_IS_DISTINCT:
        code = tlvDecodeBool(pTlv, &pNode->isDistinct);
        break;
      case FUNCTION_CODE_SAMPLE_PARAM_IDX:
        code = tlvDecodeI32(pTlv, &pNode->sampleParamIdx);
        break;
      case FUNCTION_CODE_IGNORE_RESULT_ROW_COUNT:
        code = tlvDecodeBool(pTlv, &pNode->ignoreResultRowCount);
        break;
      case FUNCTION_CODE_TZ_NAME:
        code = tlvDecodeCStr(pTlv, pNode->tzName, sizeof(pNode->tzName));
        break;
      case FUNCTION_CODE_CHARSET_NAME:
        code = msgToCharsetCxt(pTlv, &pNode->charsetCxt);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  ORDER_BY_EXPR_CODE_EXPR = 1,
  ORDER_BY_EXPR_CODE_ORDER,
  ORDER_BY_EXPR_CODE_NULL_ORDER,
  ORDER_BY_EXPR_CODE_WINDOW_KEY,
  ORDER_BY_EXPR_CODE_QUERY_PARTITION_KEY
};

static int32_t orderByExprNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SOrderByExprNode* pNode = (const SOrderByExprNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, ORDER_BY_EXPR_CODE_EXPR, nodeToMsg, pNode->pExpr);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, ORDER_BY_EXPR_CODE_ORDER, pNode->order);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, ORDER_BY_EXPR_CODE_NULL_ORDER, pNode->nullOrder);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isWindowKey) {
    code = tlvEncodeBool(pEncoder, ORDER_BY_EXPR_CODE_WINDOW_KEY, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->isQueryPartitionKey) {
    code = tlvEncodeBool(pEncoder, ORDER_BY_EXPR_CODE_QUERY_PARTITION_KEY, true);
  }

  return code;
}

static int32_t msgToOrderByExprNode(STlvDecoder* pDecoder, void* pObj) {
  SOrderByExprNode* pNode = (SOrderByExprNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case ORDER_BY_EXPR_CODE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pExpr);
        break;
      case ORDER_BY_EXPR_CODE_ORDER:
        code = tlvDecodeEnum(pTlv, &pNode->order, sizeof(pNode->order));
        break;
      case ORDER_BY_EXPR_CODE_NULL_ORDER:
        code = tlvDecodeEnum(pTlv, &pNode->nullOrder, sizeof(pNode->nullOrder));
        break;
      case ORDER_BY_EXPR_CODE_QUERY_PARTITION_KEY:
        code = tlvDecodeBool(pTlv, &pNode->isQueryPartitionKey);
        break;
      case ORDER_BY_EXPR_CODE_WINDOW_KEY:
        code = tlvDecodeBool(pTlv, &pNode->isWindowKey);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { GROUPING_SET_CODE_TYPE = 1, GROUPING_SET_CODE_PARAM_LIST };

static int32_t groupingSetNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SGroupingSetNode* pNode = (const SGroupingSetNode*)pObj;

  int32_t code = tlvEncodeEnum(pEncoder, GROUPING_SET_CODE_TYPE, pNode->groupingSetType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, GROUPING_SET_CODE_PARAM_LIST, nodeListToMsg, pNode->pParameterList);
  }

  return code;
}

static int32_t msgToGroupingSetNode(STlvDecoder* pDecoder, void* pObj) {
  SGroupingSetNode* pNode = (SGroupingSetNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case GROUPING_SET_CODE_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->groupingSetType, sizeof(pNode->groupingSetType));
        break;
      case GROUPING_SET_CODE_PARAM_LIST:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pParameterList);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { LIMIT_CODE_LIMIT = 1, LIMIT_CODE_OFFSET };

static int32_t limitNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SLimitNode* pNode = (const SLimitNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, LIMIT_CODE_LIMIT, nodeToMsg, pNode->limit);
  if (TSDB_CODE_SUCCESS == code && pNode->offset) {
    code = tlvEncodeObj(pEncoder, LIMIT_CODE_OFFSET, nodeToMsg, pNode->offset);
  }

  return code;
}

static int32_t msgToLimitNode(STlvDecoder* pDecoder, void* pObj) {
  SLimitNode* pNode = (SLimitNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LIMIT_CODE_LIMIT:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->limit);
        break;
      case LIMIT_CODE_OFFSET:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->offset);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { NAME_CODE_TYPE = 1, NAME_CODE_ACCT_ID, NAME_CODE_DB_NAME, NAME_CODE_TABLE_NAME };

static int32_t nameToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SName* pNode = (const SName*)pObj;

  int32_t code = tlvEncodeU8(pEncoder, NAME_CODE_TYPE, pNode->type);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, NAME_CODE_ACCT_ID, pNode->acctId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, NAME_CODE_DB_NAME, pNode->dbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, NAME_CODE_TABLE_NAME, pNode->tname);
  }

  return code;
}

static int32_t msgToName(STlvDecoder* pDecoder, void* pObj) {
  SName* pNode = (SName*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case NAME_CODE_TYPE:
        code = tlvDecodeU8(pTlv, &pNode->type);
        break;
      case NAME_CODE_ACCT_ID:
        code = tlvDecodeI32(pTlv, &pNode->acctId);
        break;
      case NAME_CODE_DB_NAME:
        code = tlvDecodeCStr(pTlv, pNode->dbname, sizeof(pNode->dbname));
        break;
      case NAME_CODE_TABLE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->tname, sizeof(pNode->tname));
        break;
      default:
        break;
    }
  }

  return code;
}

enum { TIME_WINDOW_CODE_START_KEY = 1, TIME_WINDOW_CODE_END_KEY };

static int32_t timeWindowToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STimeWindow* pNode = (const STimeWindow*)pObj;

  int32_t code = tlvEncodeI64(pEncoder, TIME_WINDOW_CODE_START_KEY, pNode->skey);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, TIME_WINDOW_CODE_END_KEY, pNode->ekey);
  }

  return code;
}

static int32_t msgToTimeWindow(STlvDecoder* pDecoder, void* pObj) {
  STimeWindow* pNode = (STimeWindow*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case TIME_WINDOW_CODE_START_KEY:
        code = tlvDecodeI64(pTlv, &pNode->skey);
        break;
      case TIME_WINDOW_CODE_END_KEY:
        code = tlvDecodeI64(pTlv, &pNode->ekey);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { NODE_LIST_CODE_EXPR_BASE = 1, NODE_LIST_CODE_NODE_LIST };

static int32_t nodeListNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SNodeListNode* pNode = (const SNodeListNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, NODE_LIST_CODE_EXPR_BASE, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, NODE_LIST_CODE_NODE_LIST, nodeListToMsg, pNode->pNodeList);
  }

  return code;
}

static int32_t msgToNodeListNode(STlvDecoder* pDecoder, void* pObj) {
  SNodeListNode* pNode = (SNodeListNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case NODE_LIST_CODE_EXPR_BASE:
        code = tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        break;
      case NODE_LIST_CODE_NODE_LIST:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pNodeList);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { TARGET_CODE_INLINE_ATTRS = 1, TARGET_CODE_EXPR };

static int32_t targetNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STargetNode* pNode = (const STargetNode*)pObj;

  int32_t code = tlvEncodeValueI64(pEncoder, pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI16(pEncoder, pNode->slotId);
  }

  return code;
}

static int32_t targetNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STargetNode* pNode = (const STargetNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, TARGET_CODE_INLINE_ATTRS, targetNodeInlineToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, TARGET_CODE_EXPR, nodeToMsg, pNode->pExpr);
  }

  return code;
}

static int32_t msgToTargetNodeInline(STlvDecoder* pDecoder, void* pObj) {
  STargetNode* pNode = (STargetNode*)pObj;

  int32_t code = tlvDecodeValueI64(pDecoder, &pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI16(pDecoder, &pNode->slotId);
  }

  return code;
}

static int32_t msgToTargetNode(STlvDecoder* pDecoder, void* pObj) {
  STargetNode* pNode = (STargetNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case TARGET_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToTargetNodeInline, pNode);
        break;
      case TARGET_CODE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pExpr);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { TIME_RANGE_CODE_START = 1, TIME_RANGE_CODE_END, TIME_RANGE_CODE_NEED_CALC, TIME_RANGE_CODE_ALIGN_COLS };

static int32_t timeRangeNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STimeRangeNode* pNode = (const STimeRangeNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, TIME_RANGE_CODE_START, nodeToMsg, pNode->pStart);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, TIME_RANGE_CODE_END, nodeToMsg, pNode->pEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, TIME_RANGE_CODE_NEED_CALC, pNode->needCalc);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->pAlignRangeCols) {
    code = tlvEncodeObj(pEncoder, TIME_RANGE_CODE_ALIGN_COLS, nodeListToMsg, pNode->pAlignRangeCols);
  }

  return code;
}

static int32_t msgToTimeRangeNode(STlvDecoder* pDecoder, void* pObj) {
  STimeRangeNode* pNode = (STimeRangeNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case TIME_RANGE_CODE_START:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pStart);
        break;
      case TIME_RANGE_CODE_END:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pEnd);
        break;
      case TIME_RANGE_CODE_ALIGN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pAlignRangeCols);
        break;
      case TIME_RANGE_CODE_NEED_CALC:
        code = tlvDecodeBool(pTlv, &pNode->needCalc);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { DATA_BLOCK_DESC_CODE_INLINE_ATTRS = 1, DATA_BLOCK_DESC_CODE_SLOTS };

static int32_t dataBlockDescNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataBlockDescNode* pNode = (const SDataBlockDescNode*)pObj;

  int32_t code = tlvEncodeValueI64(pEncoder, pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->totalRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->outputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU8(pEncoder, pNode->precision);
  }

  return code;
}

static int32_t dataBlockDescNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataBlockDescNode* pNode = (const SDataBlockDescNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, DATA_BLOCK_DESC_CODE_INLINE_ATTRS, dataBlockDescNodeInlineToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, DATA_BLOCK_DESC_CODE_SLOTS, nodeListToMsg, pNode->pSlots);
  }

  return code;
}

static int32_t msgToDataBlockDescNodeInline(STlvDecoder* pDecoder, void* pObj) {
  SDataBlockDescNode* pNode = (SDataBlockDescNode*)pObj;

  int32_t code = tlvDecodeValueI64(pDecoder, &pNode->dataBlockId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->totalRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->outputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU8(pDecoder, &pNode->precision);
  }

  return code;
}

static int32_t msgToDataBlockDescNode(STlvDecoder* pDecoder, void* pObj) {
  SDataBlockDescNode* pNode = (SDataBlockDescNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case DATA_BLOCK_DESC_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToDataBlockDescNodeInline, pNode);
        break;
      case DATA_BLOCK_DESC_CODE_SLOTS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pSlots);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { SLOT_DESC_CODE_INLINE_ATTRS = 1 };

static int32_t slotDescNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSlotDescNode* pNode = (const SSlotDescNode*)pObj;

  int32_t code = tlvEncodeValueI16(pEncoder, pNode->slotId);
  if (TSDB_CODE_SUCCESS == code) {
    code = dataTypeInlineToMsg(&pNode->dataType, pEncoder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->reserve);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->output);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->tag);
  }

  return code;
}

static int32_t slotDescNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  return tlvEncodeObj(pEncoder, SLOT_DESC_CODE_INLINE_ATTRS, slotDescNodeInlineToMsg, pObj);
}

static int32_t msgToSlotDescNodeInline(STlvDecoder* pDecoder, void* pObj) {
  SSlotDescNode* pNode = (SSlotDescNode*)pObj;

  int32_t code = tlvDecodeValueI16(pDecoder, &pNode->slotId);
  if (TSDB_CODE_SUCCESS == code) {
    code = msgToDataTypeInline(pDecoder, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->reserve);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->output);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->tag);
  }

  return code;
}

static int32_t msgToSlotDescNode(STlvDecoder* pDecoder, void* pObj) {
  SSlotDescNode* pNode = (SSlotDescNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case SLOT_DESC_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToSlotDescNodeInline, pNode);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { TAG_REF_COLUMN_CODE_INLINE_ATTRS = 1 };

static int32_t tagRefColumnInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STagRefColumn* pNode = (const STagRefColumn*)pObj;

  int32_t code = tlvEncodeValueI16(pEncoder, pNode->colId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI16(pEncoder, pNode->sourceColId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->colName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->sourceColName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->bytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->dataType);
  }

  return code;
}

static int32_t tagRefColumnToMsg(const void* pObj, STlvEncoder* pEncoder) {
  // Only log errors on actual encode failures, not on normal encoding.
  return tlvEncodeObj(pEncoder, TAG_REF_COLUMN_CODE_INLINE_ATTRS, tagRefColumnInlineToMsg, pObj);
}

static int32_t msgToTagRefColumnInline(STlvDecoder* pDecoder, void* pObj) {
  STagRefColumn* pNode = (STagRefColumn*)pObj;

  int32_t code = tlvDecodeValueI16(pDecoder, &pNode->colId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI16(pDecoder, &pNode->sourceColId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->colName, sizeof(pNode->colName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->sourceColName, sizeof(pNode->sourceColName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->bytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->dataType);
  }

  return code;
}

static int32_t msgToTagRefColumn(STlvDecoder* pDecoder, void* pObj) {
  STagRefColumn* pNode = (STagRefColumn*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case TAG_REF_COLUMN_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToTagRefColumnInline, pNode);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { EP_CODE_FQDN = 1, EP_CODE_port };

static int32_t epInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SEp* pNode = (const SEp*)pObj;

  int32_t code = tlvEncodeValueCStr(pEncoder, pNode->fqdn);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU16(pEncoder, pNode->port);
  }

  return code;
}

static int32_t epToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SEp* pNode = (const SEp*)pObj;

  int32_t code = tlvEncodeCStr(pEncoder, EP_CODE_FQDN, pNode->fqdn);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU16(pEncoder, EP_CODE_port, pNode->port);
  }

  return code;
}

static int32_t msgToEpInline(STlvDecoder* pDecoder, void* pObj) {
  SEp* pNode = (SEp*)pObj;

  int32_t code = tlvDecodeValueCStr(pDecoder, pNode->fqdn, sizeof(pNode->fqdn));
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU16(pDecoder, &pNode->port);
  }

  return code;
}

static int32_t msgToEp(STlvDecoder* pDecoder, void* pObj) {
  SEp* pNode = (SEp*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case EP_CODE_FQDN:
        code = tlvDecodeCStr(pTlv, pNode->fqdn, sizeof(pNode->fqdn));
        break;
      case EP_CODE_port:
        code = tlvDecodeU16(pTlv, &pNode->port);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { EP_SET_CODE_IN_USE = 1, EP_SET_CODE_NUM_OF_EPS, EP_SET_CODE_EPS };

static int32_t epSetInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SEpSet* pNode = (const SEpSet*)pObj;

  int32_t code = tlvEncodeValueI8(pEncoder, pNode->inUse);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueArray(pEncoder, epInlineToMsg, pNode->eps, sizeof(SEp), pNode->numOfEps);
  }

  return code;
}

static int32_t epSetToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SEpSet* pNode = (const SEpSet*)pObj;

  int32_t code = tlvEncodeI8(pEncoder, EP_SET_CODE_IN_USE, pNode->inUse);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, EP_SET_CODE_NUM_OF_EPS, pNode->numOfEps);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObjArray(pEncoder, EP_SET_CODE_EPS, epToMsg, pNode->eps, sizeof(SEp), pNode->numOfEps);
  }

  return code;
}

static int32_t msgToEpSetInline(STlvDecoder* pDecoder, void* pObj) {
  SEpSet* pNode = (SEpSet*)pObj;

  int32_t code = tlvDecodeValueI8(pDecoder, &pNode->inUse);
  if (TSDB_CODE_SUCCESS == code) {
    int32_t numOfEps = 0;
    code = tlvDecodeValueArray(pDecoder, msgToEpInline, pNode->eps, sizeof(SEp), TSDB_MAX_REPLICA, &numOfEps);
    pNode->numOfEps = numOfEps;
  }

  return code;
}

static int32_t msgToEpSet(STlvDecoder* pDecoder, void* pObj) {
  SEpSet* pNode = (SEpSet*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t endpointCount = 0;
  bool    gotInUse = false;
  bool    gotNumOfEps = false;
  bool    gotEndpoints = false;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case EP_SET_CODE_IN_USE:
        if (gotInUse) {
          code = TSDB_CODE_INVALID_MSG;
          break;
        }
        code = tlvDecodeI8(pTlv, &pNode->inUse);
        gotInUse = true;
        break;
      case EP_SET_CODE_NUM_OF_EPS:
        if (gotNumOfEps) {
          code = TSDB_CODE_INVALID_MSG;
          break;
        }
        code = tlvDecodeI8(pTlv, &pNode->numOfEps);
        gotNumOfEps = true;
        break;
      case EP_SET_CODE_EPS: {
        if (gotEndpoints) {
          code = TSDB_CODE_INVALID_MSG;
          break;
        }
        gotEndpoints = true;
        STlvDecoder endpointDecoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
        STlv*       pEndpoint = NULL;
        tlvForEach(&endpointDecoder, pEndpoint, code) {
          if (pEndpoint->type != TLV_TYPE_ARRAY_ELEM || endpointCount >= TSDB_MAX_REPLICA) {
            code = TSDB_CODE_INVALID_MSG;
            break;
          }
          code = tlvDecodeObjFromTlv(pEndpoint, msgToEp, &pNode->eps[endpointCount]);
          ++endpointCount;
        }
        if (TSDB_CODE_SUCCESS == code && (pNode->numOfEps < 0 || pNode->numOfEps > TSDB_MAX_REPLICA)) {
          code = TSDB_CODE_INVALID_MSG_LEN;
        }
        break;
      }
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code &&
      (!gotInUse || !gotNumOfEps || pNode->numOfEps < 0 || pNode->numOfEps > TSDB_MAX_REPLICA ||
       endpointCount != pNode->numOfEps || (pNode->numOfEps > 0 && (pNode->inUse < 0 || pNode->inUse >= pNode->numOfEps)) ||
       (0 == pNode->numOfEps && 0 != pNode->inUse))) {
    code = TSDB_CODE_INVALID_MSG;
  }
  return code;
}

enum { QUERY_NODE_ADDR_CODE_NODE_ID = 1, QUERY_NODE_ADDR_CODE_EP_SET };

static int32_t queryNodeAddrInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SQueryNodeAddr* pNode = (const SQueryNodeAddr*)pObj;

  int32_t code = tlvEncodeValueI32(pEncoder, pNode->nodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = epSetInlineToMsg(&pNode->epSet, pEncoder);
  }

  return code;
}

static int32_t queryNodeAddrToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SQueryNodeAddr* pNode = (const SQueryNodeAddr*)pObj;

  int32_t code = tlvEncodeI32(pEncoder, QUERY_NODE_ADDR_CODE_NODE_ID, pNode->nodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, QUERY_NODE_ADDR_CODE_EP_SET, epSetToMsg, &pNode->epSet);
  }

  return code;
}

static int32_t msgToQueryNodeAddrInline(STlvDecoder* pDecoder, void* pObj) {
  SQueryNodeAddr* pNode = (SQueryNodeAddr*)pObj;

  int32_t code = tlvDecodeValueI32(pDecoder, &pNode->nodeId);
  if (TSDB_CODE_SUCCESS == code) {
    code = msgToEpSetInline(pDecoder, &pNode->epSet);
  }

  return code;
}

static int32_t msgToQueryNodeAddr(STlvDecoder* pDecoder, void* pObj) {
  SQueryNodeAddr* pNode = (SQueryNodeAddr*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case QUERY_NODE_ADDR_CODE_NODE_ID:
        code = tlvDecodeI32(pTlv, &pNode->nodeId);
        break;
      case QUERY_NODE_ADDR_CODE_EP_SET:
        code = tlvDecodeObjFromTlv(pTlv, msgToEpSet, &pNode->epSet);
        break;
    }
  }

  return code;
}

enum {
  DOWNSTREAM_SOURCE_CODE_INLINE_ATTRS = 1,
  DOWNSTREAM_SOURCE_CODE_PRODUCER_QUERY_ID,
  DOWNSTREAM_SOURCE_CODE_LOCAL_EXEC,
  DOWNSTREAM_SOURCE_CODE_FOLLOWER_READ,
  DOWNSTREAM_SOURCE_CODE_CQ_MODE,
  DOWNSTREAM_SOURCE_CODE_CQ_VERSION,
  DOWNSTREAM_SOURCE_CODE_CQ_FETCH_ROLE,
  DOWNSTREAM_SOURCE_CODE_CQ_STARTUP_ID,
  DOWNSTREAM_SOURCE_CODE_BLOCK_HANDOFF,
};

static int32_t downstreamSourceNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDownstreamSourceNode* pNode = (const SDownstreamSourceNode*)pObj;

  int32_t code = queryNodeAddrInlineToMsg(&pNode->addr, pEncoder);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->taskId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->sId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->execId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->fetchMsgType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->clientId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->outputShardId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->exchangeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->outputShardVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->routeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->routeVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->sourceRange.type);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU64(pEncoder, pNode->sourceRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->sourceRange.type == PARA_EXEC_TIME_RANGE) {
      code = tlvEncodeValueI64(pEncoder, pNode->sourceRange.range.timeRange.begin);
      if (TSDB_CODE_SUCCESS == code) {
        code = tlvEncodeValueI64(pEncoder, pNode->sourceRange.range.timeRange.endExclusive);
      }
    } else {
      code = tlvEncodeValueI32(pEncoder, pNode->sourceRange.range.ordinal.begin);
      if (TSDB_CODE_SUCCESS == code) {
        code = tlvEncodeValueI32(pEncoder, pNode->sourceRange.range.ordinal.end);
      }
    }
  }

  return code;
}

static int32_t downstreamSourceNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDownstreamSourceNode* pNode = (const SDownstreamSourceNode*)pObj;
  int32_t code = tlvEncodeObj(pEncoder, DOWNSTREAM_SOURCE_CODE_INLINE_ATTRS, downstreamSourceNodeInlineToMsg, pObj);
  if (TSDB_CODE_SUCCESS == code && 0 != pNode->producerQueryId) {
    code = tlvEncodeU64(pEncoder, DOWNSTREAM_SOURCE_CODE_PRODUCER_QUERY_ID, pNode->producerQueryId);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->localExec) {
    code = tlvEncodeBool(pEncoder, DOWNSTREAM_SOURCE_CODE_LOCAL_EXEC, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->allowFollowerRead) {
    code = tlvEncodeBool(pEncoder, DOWNSTREAM_SOURCE_CODE_FOLLOWER_READ, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->cqMode != CQ_QUERY_MODE_NONE) {
    code = tlvEncodeI8(pEncoder, DOWNSTREAM_SOURCE_CODE_CQ_MODE, pNode->cqMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->cqVersion != 0) {
    code = tlvEncodeI8(pEncoder, DOWNSTREAM_SOURCE_CODE_CQ_VERSION, pNode->cqVersion);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->cqFetchRole != CQ_FETCH_ROLE_NONE) {
    code = tlvEncodeI8(pEncoder, DOWNSTREAM_SOURCE_CODE_CQ_FETCH_ROLE, pNode->cqFetchRole);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->cqStartupId != 0) {
    code = tlvEncodeI64(pEncoder, DOWNSTREAM_SOURCE_CODE_CQ_STARTUP_ID, pNode->cqStartupId);
  }
  // Written unconditionally, for the same reason as the physi node field: the decoder starts from
  // UNSET, so omitting COPY would make a decided source look undecided. A receiver built before
  // this tag existed ignores it and still decodes UNSET, which fails loudly rather than silently
  // copying.
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, DOWNSTREAM_SOURCE_CODE_BLOCK_HANDOFF, pNode->blockHandoff);
  }
  return code;
}

static int32_t msgToDownstreamSourceNodeInlineToMsg(STlvDecoder* pDecoder, void* pObj) {
  SDownstreamSourceNode* pNode = (SDownstreamSourceNode*)pObj;

  int32_t code = msgToQueryNodeAddrInline(pDecoder, &pNode->addr);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU64(pDecoder, &pNode->taskId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU64(pDecoder, &pNode->sId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->execId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->fetchMsgType);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueU64(pDecoder, &pNode->clientId);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueI32(pDecoder, &pNode->outputShardId);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueU64(pDecoder, &pNode->exchangeId);
  } else if (TSDB_CODE_SUCCESS == code) {
    pNode->exchangeId = 0;
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueU64(pDecoder, &pNode->outputShardVersion);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueI32(pDecoder, &pNode->routeId);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueU64(pDecoder, &pNode->routeVersion);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    int8_t rangeType = PARA_EXEC_NONE;
    code = tlvDecodeValueI8(pDecoder, &rangeType);
    pNode->sourceRange.type = (EParaExecInput)rangeType;
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueU64(pDecoder, &pNode->sourceRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    if (pNode->sourceRange.type == PARA_EXEC_TIME_RANGE) {
      code = tlvDecodeValueI64(pDecoder, &pNode->sourceRange.range.timeRange.begin);
      if (TSDB_CODE_SUCCESS == code) {
        code = tlvDecodeValueI64(pDecoder, &pNode->sourceRange.range.timeRange.endExclusive);
      }
    } else {
      code = tlvDecodeValueI32(pDecoder, &pNode->sourceRange.range.ordinal.begin);
      if (TSDB_CODE_SUCCESS == code) {
        code = tlvDecodeValueI32(pDecoder, &pNode->sourceRange.range.ordinal.end);
      }
    }
  }

  return code;
}

static int32_t msgToDownstreamSourceNode(STlvDecoder* pDecoder, void* pObj) {
  SDownstreamSourceNode* pNode = (SDownstreamSourceNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case DOWNSTREAM_SOURCE_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToDownstreamSourceNodeInlineToMsg, pNode);
        break;
      case DOWNSTREAM_SOURCE_CODE_PRODUCER_QUERY_ID:
        code = tlvDecodeU64(pTlv, &pNode->producerQueryId);
        break;
      case DOWNSTREAM_SOURCE_CODE_LOCAL_EXEC:
        code = tlvDecodeBool(pTlv, &pNode->localExec);
        break;
      case DOWNSTREAM_SOURCE_CODE_FOLLOWER_READ:
        code = tlvDecodeBool(pTlv, &pNode->allowFollowerRead);
        break;
      case DOWNSTREAM_SOURCE_CODE_CQ_MODE:
        code = tlvDecodeI8(pTlv, &pNode->cqMode);
        break;
      case DOWNSTREAM_SOURCE_CODE_CQ_VERSION:
        code = tlvDecodeI8(pTlv, &pNode->cqVersion);
        break;
      case DOWNSTREAM_SOURCE_CODE_CQ_FETCH_ROLE:
        code = tlvDecodeI8(pTlv, &pNode->cqFetchRole);
        break;
      case DOWNSTREAM_SOURCE_CODE_CQ_STARTUP_ID:
        code = tlvDecodeI64(pTlv, &pNode->cqStartupId);
        break;
      case DOWNSTREAM_SOURCE_CODE_BLOCK_HANDOFF:
        code = tlvDecodeEnum(pTlv, &pNode->blockHandoff, sizeof(pNode->blockHandoff));
        break;
      default:
        break;
    }
  }

  return code;
}

enum { WHEN_THEN_CODE_EXPR_BASE = 1, WHEN_THEN_CODE_WHEN, WHEN_THEN_CODE_THEN };

static int32_t whenThenNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SWhenThenNode* pNode = (const SWhenThenNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, WHEN_THEN_CODE_EXPR_BASE, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, WHEN_THEN_CODE_WHEN, nodeToMsg, pNode->pWhen);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, WHEN_THEN_CODE_THEN, nodeToMsg, pNode->pThen);
  }

  return code;
}

static int32_t msgToWhenThenNode(STlvDecoder* pDecoder, void* pObj) {
  SWhenThenNode* pNode = (SWhenThenNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case WHEN_THEN_CODE_EXPR_BASE:
        code = tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        break;
      case WHEN_THEN_CODE_WHEN:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pWhen);
        break;
      case WHEN_THEN_CODE_THEN:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pThen);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { CASE_WHEN_CODE_EXPR_BASE = 1, CASE_WHEN_CODE_CASE, CASE_WHEN_CODE_ELSE,
       CASE_WHEN_CODE_WHEN_THEN_LIST, CASE_WHEN_CODE_CHARSET_NAME };

static int32_t caseWhenNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SCaseWhenNode* pNode = (const SCaseWhenNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, CASE_WHEN_CODE_EXPR_BASE, exprNodeToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CASE_WHEN_CODE_CASE, nodeToMsg, pNode->pCase);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CASE_WHEN_CODE_ELSE, nodeToMsg, pNode->pElse);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CASE_WHEN_CODE_WHEN_THEN_LIST, nodeListToMsg, pNode->pWhenThenList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = charsetCxtToMsg(pNode->charsetCxt, CASE_WHEN_CODE_CHARSET_NAME,
                           pEncoder);
  }

  return code;
}

static int32_t msgToCaseWhenNode(STlvDecoder* pDecoder, void* pObj) {
  SCaseWhenNode* pNode = (SCaseWhenNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case CASE_WHEN_CODE_EXPR_BASE:
        code = tlvDecodeObjFromTlv(pTlv, msgToExprNode, &pNode->node);
        break;
      case CASE_WHEN_CODE_CASE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pCase);
        break;
      case CASE_WHEN_CODE_ELSE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pElse);
        break;
      case CASE_WHEN_CODE_WHEN_THEN_LIST:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pWhenThenList);
        break;
      case CASE_WHEN_CODE_CHARSET_NAME:
        code = msgToCharsetCxt(pTlv, &pNode->charsetCxt);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { WINDOW_OFFSET_CODE_START_OFFSET = 1, WINDOW_OFFSET_CODE_END_OFFSET };

static int32_t windowOffsetNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SWindowOffsetNode* pNode = (const SWindowOffsetNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, WINDOW_OFFSET_CODE_START_OFFSET, nodeToMsg, pNode->pStartOffset);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, WINDOW_OFFSET_CODE_END_OFFSET, nodeToMsg, pNode->pEndOffset);
  }

  return code;
}

static int32_t msgToWindowOffsetNode(STlvDecoder* pDecoder, void* pObj) {
  SWindowOffsetNode* pNode = (SWindowOffsetNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case WINDOW_OFFSET_CODE_START_OFFSET:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pStartOffset);
        break;
      case WINDOW_OFFSET_CODE_END_OFFSET:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pEndOffset);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { SQL_WINDOW_BOUND_CODE_TYPE = 1, SQL_WINDOW_BOUND_CODE_OFFSET };

static int32_t sqlWindowBoundToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSqlWindowBound* pNode = (const SSqlWindowBound*)pObj;

  int32_t code = tlvEncodeEnum(pEncoder, SQL_WINDOW_BOUND_CODE_TYPE, pNode->boundType);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SQL_WINDOW_BOUND_CODE_OFFSET, nodeToMsg, pNode->pOffset);
  }
  return code;
}

static int32_t msgToSqlWindowBound(STlvDecoder* pDecoder, void* pObj) {
  SSqlWindowBound* pNode = (SSqlWindowBound*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case SQL_WINDOW_BOUND_CODE_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->boundType, sizeof(pNode->boundType));
        break;
      case SQL_WINDOW_BOUND_CODE_OFFSET:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pOffset);
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  SQL_WINDOW_FRAME_CODE_UNIT = 1,
  SQL_WINDOW_FRAME_CODE_START,
  SQL_WINDOW_FRAME_CODE_END,
  SQL_WINDOW_FRAME_CODE_EXPLICIT,
};

static int32_t sqlWindowFrameNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SWindowFrameNode* pNode = (const SWindowFrameNode*)pObj;

  int32_t code = tlvEncodeEnum(pEncoder, SQL_WINDOW_FRAME_CODE_UNIT, pNode->frameUnit);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SQL_WINDOW_FRAME_CODE_START, sqlWindowBoundToMsg, &pNode->start);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SQL_WINDOW_FRAME_CODE_END, sqlWindowBoundToMsg, &pNode->end);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, SQL_WINDOW_FRAME_CODE_EXPLICIT, pNode->explicitFrame);
  }
  return code;
}

static int32_t msgToSqlWindowFrameNode(STlvDecoder* pDecoder, void* pObj) {
  SWindowFrameNode* pNode = (SWindowFrameNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case SQL_WINDOW_FRAME_CODE_UNIT:
        code = tlvDecodeEnum(pTlv, &pNode->frameUnit, sizeof(pNode->frameUnit));
        break;
      case SQL_WINDOW_FRAME_CODE_START:
        code = tlvDecodeObjFromTlv(pTlv, msgToSqlWindowBound, &pNode->start);
        break;
      case SQL_WINDOW_FRAME_CODE_END:
        code = tlvDecodeObjFromTlv(pTlv, msgToSqlWindowBound, &pNode->end);
        break;
      case SQL_WINDOW_FRAME_CODE_EXPLICIT:
        code = tlvDecodeBool(pTlv, &pNode->explicitFrame);
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  SQL_WINDOW_SPEC_CODE_REF_NAME = 1,
  SQL_WINDOW_SPEC_CODE_PARTITION_BY,
  SQL_WINDOW_SPEC_CODE_ORDER_BY,
  SQL_WINDOW_SPEC_CODE_FRAME,
};

static int32_t sqlWindowSpecNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SWindowSpecNode* pNode = (const SWindowSpecNode*)pObj;

  int32_t code = tlvEncodeCStr(pEncoder, SQL_WINDOW_SPEC_CODE_REF_NAME, pNode->refWindowName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SQL_WINDOW_SPEC_CODE_PARTITION_BY, nodeListToMsg, pNode->pPartitionByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SQL_WINDOW_SPEC_CODE_ORDER_BY, nodeListToMsg, pNode->pOrderByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SQL_WINDOW_SPEC_CODE_FRAME, nodeToMsg, pNode->pFrame);
  }
  return code;
}

static int32_t msgToSqlWindowSpecNode(STlvDecoder* pDecoder, void* pObj) {
  SWindowSpecNode* pNode = (SWindowSpecNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case SQL_WINDOW_SPEC_CODE_REF_NAME:
        code = tlvDecodeCStr(pTlv, pNode->refWindowName, sizeof(pNode->refWindowName));
        break;
      case SQL_WINDOW_SPEC_CODE_PARTITION_BY:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pPartitionByList);
        break;
      case SQL_WINDOW_SPEC_CODE_ORDER_BY:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pOrderByList);
        break;
      case SQL_WINDOW_SPEC_CODE_FRAME:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pFrame);
        break;
      default:
        break;
    }
  }
  return code;
}

enum { SQL_NAMED_WINDOW_CODE_NAME = 1, SQL_NAMED_WINDOW_CODE_SPEC };

static int32_t sqlNamedWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SNamedWindowNode* pNode = (const SNamedWindowNode*)pObj;

  int32_t code = tlvEncodeCStr(pEncoder, SQL_NAMED_WINDOW_CODE_NAME, pNode->windowName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SQL_NAMED_WINDOW_CODE_SPEC, nodeToMsg, pNode->pSpec);
  }
  return code;
}

static int32_t msgToSqlNamedWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SNamedWindowNode* pNode = (SNamedWindowNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case SQL_NAMED_WINDOW_CODE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->windowName, sizeof(pNode->windowName));
        break;
      case SQL_NAMED_WINDOW_CODE_SPEC:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pSpec);
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  PHY_NODE_CODE_OUTPUT_DESC = 1,
  PHY_NODE_CODE_CONDITIONS,
  PHY_NODE_CODE_CHILDREN,
  PHY_NODE_CODE_LIMIT,
  PHY_NODE_CODE_SLIMIT,
  PHY_NODE_CODE_INPUT_TS_ORDER,
  PHY_NODE_CODE_OUTPUT_TS_ORDER,
  PHY_NODE_CODE_DYNAMIC_OP,
  PHY_NODE_CODE_FORCE_NONBLOCKING_OPTR,
  PHY_NODE_CODE_REQUIRE_DATA_ORDER,
  PHY_NODE_CODE_RESULT_DATA_ORDER,
  PHY_NODE_CODE_PARA_ORDINAL,
  PHY_NODE_CODE_PARA_ORDINAL_ASSIGNED,
  PHY_NODE_CODE_PARA_ENABLED,
  PHY_NODE_CODE_PARA_FORCE,
  PHY_NODE_CODE_PARA_INPUT_TYPE,
  PHY_NODE_CODE_PARA_INPUT_METHOD,
  PHY_NODE_CODE_PARA_MAX_COUNT,
  PHY_NODE_CODE_PARA_ALLOW_ADJUST,
  PHY_NODE_CODE_PARA_OUTPUT_MODE,
  PHY_NODE_CODE_PARA_FETCH_MODE,
  PHY_NODE_CODE_LOCAL_MERGE_SCOPE,
  PHY_NODE_CODE_LOCAL_MERGE_ROLE,
  PHY_NODE_CODE_LOCAL_MERGE_FUNCTION_ID,
  PHY_NODE_CODE_LOCAL_MERGE_REDUCER_ID,
  PHY_NODE_CODE_LOCAL_MERGE_RANGE_TYPE,
  PHY_NODE_CODE_LOCAL_MERGE_RANGE_VERSION,
  PHY_NODE_CODE_LOCAL_MERGE_RANGE_BEGIN,
  PHY_NODE_CODE_LOCAL_MERGE_RANGE_END,
  PHY_NODE_CODE_PARA_FORCE_DOWNSTREAM_SAME_NODE,
  // Appended, never inserted: TLV codes are a wire contract between planner and vnode.
  PHY_NODE_CODE_BLOCK_HANDOFF,
  PHY_NODE_CODE_PARA_SERVER_SELECT_DIMENSION,
  PHY_NODE_CODE_PARA_SERVER_SELECT_OUTPUT_MODE,
  PHY_NODE_CODE_PARA_OUTPUT_DIM_VALID,
  PHY_NODE_CODE_PARA_OUTPUT_DIM_TYPE,
  PHY_NODE_CODE_PARA_OUTPUT_DIM_COLUMNS,
  PHY_NODE_CODE_PARA_PARENT_SUGGEST_VALID,
  PHY_NODE_CODE_PARA_PARENT_SUGGEST_TYPE,
  PHY_NODE_CODE_PARA_PARENT_SUGGEST_COLUMNS,
  PHY_NODE_CODE_PARA_IS_ROOT,
  PHY_NODE_CODE_PARA_DYNAMIC_SHARDS,
  PHY_NODE_CODE_PARA_DYNAMIC_SCAN_SOURCE,
  // The operator's own-result shard contract and the value-range sort axes. Appended for the same
  // reason as the block above: a receiver that predates them ignores the tags.
  PHY_NODE_CODE_PARA_SELF_OUTPUT_VALID,
  PHY_NODE_CODE_PARA_SELF_OUTPUT_MODE,
  PHY_NODE_CODE_PARA_SELF_OUTPUT_COUNT,
  PHY_NODE_CODE_PARA_SHARD_ORDERED_OUTPUT,
  PHY_NODE_CODE_PARA_RANGE_KEY_SLOT,
  PHY_NODE_CODE_PARA_RANGE_KEY_TYPE,
  PHY_NODE_CODE_PARA_RANGE_SHARD_COUNT,
  PHY_NODE_CODE_PARA_RANGE_BOUNDS_SAMPLED,
  PHY_NODE_CODE_PARA_RANGE_BOUNDS,
  PHY_NODE_CODE_PARA_REPLAY_OUTPUT,
};

static int32_t physiNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SPhysiNode* pNode = (const SPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_NODE_CODE_OUTPUT_DESC, nodeToMsg, pNode->pOutputDataBlockDesc);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_NODE_CODE_CONDITIONS, nodeToMsg, pNode->pConditions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_NODE_CODE_CHILDREN, nodeListToMsg, pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_NODE_CODE_LIMIT, nodeToMsg, pNode->pLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_NODE_CODE_SLIMIT, nodeToMsg, pNode->pSlimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_INPUT_TS_ORDER, pNode->inputTsOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_OUTPUT_TS_ORDER, pNode->outputTsOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_REQUIRE_DATA_ORDER, pNode->requireDataOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_RESULT_DATA_ORDER, pNode->resultDataOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_DYNAMIC_OP, pNode->dynamicOp);
  }
  if (TSDB_CODE_SUCCESS == code) { 
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_FORCE_NONBLOCKING_OPTR, pNode->forceCreateNonBlockingOptr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_ORDINAL, pNode->paraPlan.operatorIdentity.ordinal);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_ORDINAL_ASSIGNED, pNode->paraPlan.operatorIdentity.assigned);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_ENABLED, pNode->paraPlan.para.enabled);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_FORCE, pNode->paraPlan.para.force);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_PARA_INPUT_TYPE, pNode->paraPlan.para.inputType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_PARA_INPUT_METHOD, pNode->paraPlan.para.inputMethod);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_MAX_COUNT, pNode->paraPlan.para.maxParaCount);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.serverSelectDimension) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_SERVER_SELECT_DIMENSION, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.serverSelectOutputMode) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_SERVER_SELECT_OUTPUT_MODE, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_ALLOW_ADJUST, pNode->paraPlan.para.allowAdjust);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_FORCE_DOWNSTREAM_SAME_NODE,
                         pNode->paraPlan.para.forceDownstreamSameNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_PARA_OUTPUT_MODE, pNode->paraPlan.para.outputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_PARA_FETCH_MODE, pNode->paraPlan.para.fetchMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_SCOPE, pNode->paraPlan.para.localMergeScope);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_ROLE, pNode->paraPlan.para.localMergeRole);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_FUNCTION_ID, pNode->paraPlan.para.localMergeFunctionId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_REDUCER_ID, pNode->paraPlan.para.localMergeReducerId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_RANGE_TYPE, pNode->paraPlan.para.localMergeRange.type);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_RANGE_VERSION,
                        pNode->paraPlan.para.localMergeRange.tableListVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
      code = tlvEncodeI64(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_RANGE_BEGIN,
                          pNode->paraPlan.para.localMergeRange.range.timeRange.begin);
    } else {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_RANGE_BEGIN,
                          pNode->paraPlan.para.localMergeRange.range.ordinal.begin);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
      code = tlvEncodeI64(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_RANGE_END,
                          pNode->paraPlan.para.localMergeRange.range.timeRange.endExclusive);
    } else {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_LOCAL_MERGE_RANGE_END,
                          pNode->paraPlan.para.localMergeRange.range.ordinal.end);
    }
  }
  // Written unconditionally, including UNSET: the decoder starts from UNSET, so dropping COPY from
  // the wire would turn a perfectly valid COPY node into an undecided one, and the executor rejects
  // undecided nodes. (A receiver built before this field existed ignores the tag and still decodes
  // UNSET, which is what makes the rolling upgrade fail loudly instead of silently copying.)
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_NODE_CODE_BLOCK_HANDOFF, pNode->blockHandoff);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.outputDimValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimToStr(&pNode->paraPlan.para.outputDim, cols, sizeof(cols));
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_OUTPUT_DIM_VALID, true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_OUTPUT_DIM_TYPE, (int32_t)pNode->paraPlan.para.outputDim.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeCStr(pEncoder, PHY_NODE_CODE_PARA_OUTPUT_DIM_COLUMNS, cols);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.parentParaSuggestValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimToStr(&pNode->paraPlan.para.parentParaSuggest, cols, sizeof(cols));
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_PARENT_SUGGEST_VALID, true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_PARENT_SUGGEST_TYPE,
                          (int32_t)pNode->paraPlan.para.parentParaSuggest.type);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeCStr(pEncoder, PHY_NODE_CODE_PARA_PARENT_SUGGEST_COLUMNS, cols);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.isRoot) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_IS_ROOT, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.dynamicShards) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_DYNAMIC_SHARDS, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.dynamicScanSource) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_DYNAMIC_SCAN_SOURCE, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.selfOutputValid) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_SELF_OUTPUT_VALID, true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_SELF_OUTPUT_MODE,
                          (int32_t)pNode->paraPlan.para.selfOutputMode);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_SELF_OUTPUT_COUNT,
                          pNode->paraPlan.para.selfOutputShardCount);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.shardOrderedOutput) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_SHARD_ORDERED_OUTPUT, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.rangeKeySlot >= 0) {
    code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_RANGE_KEY_SLOT, (int32_t)pNode->paraPlan.para.rangeKeySlot);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_RANGE_KEY_TYPE, (int32_t)pNode->paraPlan.para.rangeKeyType);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI32(pEncoder, PHY_NODE_CODE_PARA_RANGE_SHARD_COUNT,
                          pNode->paraPlan.para.rangeShardCount);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.rangeBoundsSampled) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_RANGE_BOUNDS_SAMPLED, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraPlan.para.replayOutput) {
    code = tlvEncodeBool(pEncoder, PHY_NODE_CODE_PARA_REPLAY_OUTPUT, true);
  }
  return code;
}

static int32_t msgToPhysiNode(STlvDecoder* pDecoder, void* pObj) {
  SPhysiNode* pNode = (SPhysiNode*)pObj;
  pNode->requireDataOrder = DATA_ORDER_LEVEL_NONE;
  pNode->resultDataOrder = DATA_ORDER_LEVEL_NONE;
  // Anything not on the wire was not decided by the sending planner. Keep it UNSET so the
  // consumer-side validation can fail instead of guessing a mode.
  pNode->blockHandoff = BLOCK_HANDOFF_UNSET;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_NODE_CODE_OUTPUT_DESC:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pOutputDataBlockDesc);
        break;
      case PHY_NODE_CODE_CONDITIONS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pConditions);
        break;
      case PHY_NODE_CODE_CHILDREN:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pChildren);
        break;
      case PHY_NODE_CODE_LIMIT:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pLimit);
        break;
      case PHY_NODE_CODE_SLIMIT:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pSlimit);
        break;
      case PHY_NODE_CODE_INPUT_TS_ORDER:
        code = tlvDecodeEnum(pTlv, &pNode->inputTsOrder, sizeof(pNode->inputTsOrder));
        break;
      case PHY_NODE_CODE_OUTPUT_TS_ORDER:
        code = tlvDecodeEnum(pTlv, &pNode->outputTsOrder, sizeof(pNode->outputTsOrder));
        break;
      case PHY_NODE_CODE_REQUIRE_DATA_ORDER:
        code = tlvDecodeEnum(pTlv, &pNode->requireDataOrder, sizeof(pNode->requireDataOrder));
        break;
      case PHY_NODE_CODE_RESULT_DATA_ORDER:
        code = tlvDecodeEnum(pTlv, &pNode->resultDataOrder, sizeof(pNode->resultDataOrder));
        break;
      case PHY_NODE_CODE_DYNAMIC_OP:
        code = tlvDecodeBool(pTlv, &pNode->dynamicOp);
        break;
      case PHY_NODE_CODE_FORCE_NONBLOCKING_OPTR:
        code = tlvDecodeBool(pTlv, &pNode->forceCreateNonBlockingOptr);
        break;
      case PHY_NODE_CODE_PARA_ORDINAL:
        code = tlvDecodeI32(pTlv, &pNode->paraPlan.operatorIdentity.ordinal);
        break;
      case PHY_NODE_CODE_PARA_ORDINAL_ASSIGNED:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.operatorIdentity.assigned);
        break;
      case PHY_NODE_CODE_PARA_ENABLED:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.enabled);
        break;
      case PHY_NODE_CODE_PARA_FORCE:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.force);
        break;
      case PHY_NODE_CODE_PARA_INPUT_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->paraPlan.para.inputType, sizeof(pNode->paraPlan.para.inputType));
        break;
      case PHY_NODE_CODE_PARA_INPUT_METHOD:
        code = tlvDecodeEnum(pTlv, &pNode->paraPlan.para.inputMethod, sizeof(pNode->paraPlan.para.inputMethod));
        break;
      case PHY_NODE_CODE_PARA_MAX_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->paraPlan.para.maxParaCount);
        break;
      case PHY_NODE_CODE_PARA_SERVER_SELECT_DIMENSION:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.serverSelectDimension);
        break;
      case PHY_NODE_CODE_PARA_SERVER_SELECT_OUTPUT_MODE:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.serverSelectOutputMode);
        break;
      case PHY_NODE_CODE_PARA_ALLOW_ADJUST:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.allowAdjust);
        break;
      case PHY_NODE_CODE_PARA_FORCE_DOWNSTREAM_SAME_NODE:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.forceDownstreamSameNode);
        break;
      case PHY_NODE_CODE_PARA_OUTPUT_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->paraPlan.para.outputMode, sizeof(pNode->paraPlan.para.outputMode));
        break;
      case PHY_NODE_CODE_PARA_FETCH_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->paraPlan.para.fetchMode, sizeof(pNode->paraPlan.para.fetchMode));
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_SCOPE:
        code = tlvDecodeEnum(pTlv, &pNode->paraPlan.para.localMergeScope, sizeof(pNode->paraPlan.para.localMergeScope));
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_ROLE:
        code = tlvDecodeEnum(pTlv, &pNode->paraPlan.para.localMergeRole, sizeof(pNode->paraPlan.para.localMergeRole));
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_FUNCTION_ID:
        code = tlvDecodeI32(pTlv, &pNode->paraPlan.para.localMergeFunctionId);
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_REDUCER_ID:
        code = tlvDecodeI32(pTlv, &pNode->paraPlan.para.localMergeReducerId);
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_RANGE_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->paraPlan.para.localMergeRange.type, sizeof(pNode->paraPlan.para.localMergeRange.type));
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_RANGE_VERSION:
        code = tlvDecodeU64(pTlv, &pNode->paraPlan.para.localMergeRange.tableListVersion);
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_RANGE_BEGIN:
        if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
          code = tlvDecodeI64(pTlv, &pNode->paraPlan.para.localMergeRange.range.timeRange.begin);
        } else {
          code = tlvDecodeI32(pTlv, &pNode->paraPlan.para.localMergeRange.range.ordinal.begin);
        }
        break;
      case PHY_NODE_CODE_LOCAL_MERGE_RANGE_END:
        if (pNode->paraPlan.para.localMergeRange.type == PARA_EXEC_TIME_RANGE) {
          code = tlvDecodeI64(pTlv, &pNode->paraPlan.para.localMergeRange.range.timeRange.endExclusive);
        } else {
          code = tlvDecodeI32(pTlv, &pNode->paraPlan.para.localMergeRange.range.ordinal.end);
        }
        break;
      case PHY_NODE_CODE_BLOCK_HANDOFF:
        code = tlvDecodeEnum(pTlv, &pNode->blockHandoff, sizeof(pNode->blockHandoff));
        break;
      case PHY_NODE_CODE_PARA_OUTPUT_DIM_VALID:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.outputDimValid);
        break;
      case PHY_NODE_CODE_PARA_OUTPUT_DIM_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->paraPlan.para.outputDim.type);
        break;
      case PHY_NODE_CODE_PARA_OUTPUT_DIM_COLUMNS: {
        char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
        code = tlvDecodeCStr(pTlv, cols, sizeof(cols));
        if (TSDB_CODE_SUCCESS == code) {
          code = paraOutputDimFromStr(cols, &pNode->paraPlan.para.outputDim);
        }
        break;
      }
      case PHY_NODE_CODE_PARA_PARENT_SUGGEST_VALID:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.parentParaSuggestValid);
        break;
      case PHY_NODE_CODE_PARA_PARENT_SUGGEST_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->paraPlan.para.parentParaSuggest.type);
        break;
      case PHY_NODE_CODE_PARA_PARENT_SUGGEST_COLUMNS: {
        char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
        code = tlvDecodeCStr(pTlv, cols, sizeof(cols));
        if (TSDB_CODE_SUCCESS == code) {
          code = paraOutputDimFromStr(cols, &pNode->paraPlan.para.parentParaSuggest);
        }
        break;
      }
      case PHY_NODE_CODE_PARA_IS_ROOT:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.isRoot);
        break;
      case PHY_NODE_CODE_PARA_DYNAMIC_SHARDS:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.dynamicShards);
        break;
      case PHY_NODE_CODE_PARA_DYNAMIC_SCAN_SOURCE:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.dynamicScanSource);
        break;
      case PHY_NODE_CODE_PARA_SELF_OUTPUT_VALID:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.selfOutputValid);
        break;
      case PHY_NODE_CODE_PARA_SELF_OUTPUT_MODE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->paraPlan.para.selfOutputMode);
        break;
      case PHY_NODE_CODE_PARA_SELF_OUTPUT_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->paraPlan.para.selfOutputShardCount);
        break;
      case PHY_NODE_CODE_PARA_SHARD_ORDERED_OUTPUT:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.shardOrderedOutput);
        break;
      case PHY_NODE_CODE_PARA_RANGE_KEY_SLOT: {
        int32_t slot = 0;
        code = tlvDecodeI32(pTlv, &slot);
        if (TSDB_CODE_SUCCESS == code) pNode->paraPlan.para.rangeKeySlot = (int16_t)slot;
        break;
      }
      case PHY_NODE_CODE_PARA_RANGE_KEY_TYPE: {
        int32_t keyType = 0;
        code = tlvDecodeI32(pTlv, &keyType);
        if (TSDB_CODE_SUCCESS == code) pNode->paraPlan.para.rangeKeyType = (int8_t)keyType;
        break;
      }
      case PHY_NODE_CODE_PARA_RANGE_SHARD_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->paraPlan.para.rangeShardCount);
        break;
      case PHY_NODE_CODE_PARA_RANGE_BOUNDS_SAMPLED:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.rangeBoundsSampled);
        break;
      case PHY_NODE_CODE_PARA_REPLAY_OUTPUT:
        code = tlvDecodeBool(pTlv, &pNode->paraPlan.para.replayOutput);
        break;
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code &&
      ((pNode->pOutputDataBlockDesc &&
        nodeType((SNode*)pNode->pOutputDataBlockDesc) != QUERY_NODE_DATABLOCK_DESC) ||
       (pNode->pConditions && !isPhysiExpr(pNode->pConditions)) ||
       (pNode->pLimit && nodeType(pNode->pLimit) != QUERY_NODE_LIMIT) ||
       (pNode->pSlimit && nodeType(pNode->pSlimit) != QUERY_NODE_LIMIT))) {
    code = TSDB_CODE_INVALID_MSG;
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pChild = NULL;
    FOREACH(pChild, pNode->pChildren) {
      if (!isPhysiOperatorType(nodeType(pChild))) return TSDB_CODE_INVALID_MSG;
    }
  }
  return code;
}

enum {
  PHY_SCAN_CODE_BASE_NODE = 1,
  PHY_SCAN_CODE_SCAN_COLS,
  PHY_SCAN_CODE_SCAN_PSEUDO_COLS,
  PHY_SCAN_CODE_BASE_UID,
  PHY_SCAN_CODE_BASE_SUID,
  PHY_SCAN_CODE_BASE_TABLE_TYPE,
  PHY_SCAN_CODE_BASE_TABLE_NAME,
  PHY_SCAN_CODE_BASE_GROUP_ORDER_SCAN,
  PHY_SCAN_CODE_BASE_VIRTUAL_STABLE_SCAN,
  PHY_SCAN_CODE_BASE_OUTPUT_TS_PRECISION,
  PHY_SCAN_CODE_BASE_USE_TRIGGER_TABLE_LIST,
  PHY_SCAN_CODE_BASE_TAG_COND,
  PHY_SCAN_CODE_BASE_TAG_INDEX_COND,
  PHY_SCAN_CODE_BASE_TAG_COND_ON_SCANS
};

static int32_t physiScanNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SScanPhysiNode* pNode = (const SScanPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_SCAN_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SCAN_CODE_SCAN_COLS, nodeListToMsg, pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SCAN_CODE_SCAN_PSEUDO_COLS, nodeListToMsg, pNode->pScanPseudoCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_SCAN_CODE_BASE_UID, pNode->uid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_SCAN_CODE_BASE_SUID, pNode->suid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_SCAN_CODE_BASE_TABLE_TYPE, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SCAN_CODE_BASE_TABLE_NAME, nameToMsg, &pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SCAN_CODE_BASE_GROUP_ORDER_SCAN, pNode->groupOrderScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SCAN_CODE_BASE_VIRTUAL_STABLE_SCAN, pNode->virtualStableScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU8(pEncoder, PHY_SCAN_CODE_BASE_OUTPUT_TS_PRECISION, pNode->outputTsPrecision);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->useTriggerTableList) {
    code = tlvEncodeBool(pEncoder, PHY_SCAN_CODE_BASE_USE_TRIGGER_TABLE_LIST, pNode->useTriggerTableList);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tagCondOnScans) {
    code = tlvEncodeBool(pEncoder, PHY_SCAN_CODE_BASE_TAG_COND_ON_SCANS, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tagCondOnScans && NULL != pNode->pTagCond) {
    code = tlvEncodeObj(pEncoder, PHY_SCAN_CODE_BASE_TAG_COND, nodeToMsg, pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->tagCondOnScans && NULL != pNode->pTagIndexCond) {
    code = tlvEncodeObj(pEncoder, PHY_SCAN_CODE_BASE_TAG_INDEX_COND, nodeToMsg, pNode->pTagIndexCond);
  }

  return code;
}

static int32_t msgToPhysiScanNode(STlvDecoder* pDecoder, void* pObj) {
  SScanPhysiNode* pNode = (SScanPhysiNode*)pObj;
  pNode->outputTsPrecision = UINT8_MAX;  // default when absent (old version payload)

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_SCAN_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_SCAN_CODE_SCAN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pScanCols);
        break;
      case PHY_SCAN_CODE_SCAN_PSEUDO_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pScanPseudoCols);
        break;
      case PHY_SCAN_CODE_BASE_UID:
        code = tlvDecodeU64(pTlv, &pNode->uid);
        break;
      case PHY_SCAN_CODE_BASE_SUID:
        code = tlvDecodeU64(pTlv, &pNode->suid);
        break;
      case PHY_SCAN_CODE_BASE_TABLE_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->tableType);
        break;
      case PHY_SCAN_CODE_BASE_TABLE_NAME:
        code = tlvDecodeObjFromTlv(pTlv, msgToName, &pNode->tableName);
        break;
      case PHY_SCAN_CODE_BASE_GROUP_ORDER_SCAN:
        code = tlvDecodeBool(pTlv, &pNode->groupOrderScan);
        break;
      case PHY_SCAN_CODE_BASE_VIRTUAL_STABLE_SCAN:
        code = tlvDecodeBool(pTlv, &pNode->virtualStableScan);
        break;
      case PHY_SCAN_CODE_BASE_OUTPUT_TS_PRECISION:
        code = tlvDecodeU8(pTlv, &pNode->outputTsPrecision);
        break;
      case PHY_SCAN_CODE_BASE_USE_TRIGGER_TABLE_LIST:
        code = tlvDecodeBool(pTlv, &pNode->useTriggerTableList);
        break;
      case PHY_SCAN_CODE_BASE_TAG_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTagCond);
        break;
      case PHY_SCAN_CODE_BASE_TAG_INDEX_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTagIndexCond);
        break;
      case PHY_SCAN_CODE_BASE_TAG_COND_ON_SCANS:
        code = tlvDecodeBool(pTlv, &pNode->tagCondOnScans);
        break;
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code &&
      (!isValidScanTargets(pNode->pScanCols, true) || !isValidScanTargets(pNode->pScanPseudoCols, false) ||
       (pNode->pTagCond && !isPhysiExpr(pNode->pTagCond)) ||
       (pNode->pTagIndexCond && !isPhysiExpr(pNode->pTagIndexCond)))) {
    return TSDB_CODE_INVALID_MSG;
  }
  return code;
}

enum {
  PHY_VIRTUAL_TABLE_SCAN_CODE_SCAN = 1,
  PHY_VIRTUAL_TABLE_SCAN_CODE_GROUPTAGS,
  PHY_VIRTUAL_TABLE_SCAN_CODE_GROUP_SORT,
  PHY_VIRTUAL_TABLE_SCAN_CODE_ONLY_TS,
  PHY_VIRTUAL_TABLE_SCAN_CODE_TARGETS,
  PHY_VIRTUAL_TABLE_SCAN_CODE_TAGS,
  PHY_VIRTUAL_TABLE_SCAN_CODE_SUBTABLE,
  PHY_VIRTUAL_TABLE_SCAN_CODE_IGNORE_EXPIRED,
  PHY_VIRTUAL_TABLE_SCAN_CODE_IGNORE_CHECK_UPDATE,
  PHY_VIRTUAL_TABLE_SCAN_CODE_TAG_REF_SOURCES,
  PHY_VIRTUAL_TABLE_SCAN_CODE_LOCAL_TAGS,
  PHY_VIRTUAL_TABLE_SCAN_CODE_REF_TAG_COLS,
  PHY_VIRTUAL_TABLE_SCAN_CODE_TAG_FILTER_COND,
  PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_TAG_REF,
  PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_LOCAL_TAG,
  PHY_VIRTUAL_TABLE_SCAN_CODE_CONST_REF_TAGS,
  PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_CONST_REF_TAG,
  PHY_VIRTUAL_TABLE_SCAN_CODE_MGMT_EP_SET,
  // Appended after the 3.0 const-ref codes: those wire values shipped with the tag-ref
  // feature, so TWO_PASS_MODE must take the next free value (never reuse 16).
  PHY_VIRTUAL_TABLE_SCAN_CODE_TWO_PASS_MODE,
  // TIME_ALIGN output columns (SColumnNode: colId = source column id, colName = output name).
  PHY_VIRTUAL_TABLE_SCAN_CODE_ALIGN_COLS,
  // Client timezone name for calendar-unit TIME_ALIGN time ranges.
  PHY_VIRTUAL_TABLE_SCAN_CODE_TIMEZONE_NAME,
  // Pruned child scan: source positions no longer equal vtable slot ids.
  PHY_VIRTUAL_TABLE_SCAN_CODE_PRUNED_DATA_SCAN,
};

static int32_t physiVirtualTableScanNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SVirtualScanPhysiNode* pNode = (const SVirtualScanPhysiNode *)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_SCAN, physiScanNodeToMsg, &pNode->scan);

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_GROUPTAGS, nodeListToMsg, pNode->pGroupTags);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_GROUP_SORT, pNode->groupSort);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_ONLY_TS, pNode->scanAllCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_TAGS, nodeListToMsg, pNode->pTags);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_SUBTABLE, nodeToMsg, pNode->pSubtable);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_IGNORE_EXPIRED, pNode->igExpired);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_IGNORE_CHECK_UPDATE, pNode->igCheckUpdate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_TAG_REF_SOURCES, nodeListToMsg, pNode->pTagRefSources);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_LOCAL_TAGS, nodeListToMsg, pNode->pLocalTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_REF_TAG_COLS, nodeListToMsg, pNode->pRefTagCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_TAG_FILTER_COND, nodeToMsg, pNode->pTagFilterCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_TAG_REF, pNode->hasTagRef);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_LOCAL_TAG, pNode->hasLocalTag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_CONST_REF_TAGS, nodeListToMsg, pNode->pConstRefTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_CONST_REF_TAG, pNode->hasConstRefTag);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_MGMT_EP_SET, epSetToMsg, &pNode->mgmtEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_TWO_PASS_MODE, pNode->twoPassMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_ALIGN_COLS, nodeListToMsg, pNode->pAlignCols);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_TIMEZONE_NAME, pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->prunedDataScan) {
    // Only emitted when true so plans from older encoders keep decoding with
    // the full-layout default.
    code = tlvEncodeBool(pEncoder, PHY_VIRTUAL_TABLE_SCAN_CODE_PRUNED_DATA_SCAN, pNode->prunedDataScan);
  }

  return code;
}

static int32_t msgToPhysiVirtualTableScanNode(STlvDecoder* pDecoder, void* pObj) {
  SVirtualScanPhysiNode* pNode = (SVirtualScanPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_VIRTUAL_TABLE_SCAN_CODE_SCAN:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiScanNode, &pNode->scan);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_GROUPTAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pGroupTags);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_GROUP_SORT:
        code = tlvDecodeBool(pTlv, &pNode->groupSort);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_ONLY_TS:
        code = tlvDecodeBool(pTlv, &pNode->scanAllCols);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTags);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_SUBTABLE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pSubtable);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_IGNORE_EXPIRED:
        code = tlvDecodeI8(pTlv, &pNode->igExpired);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_IGNORE_CHECK_UPDATE:
        code = tlvDecodeI8(pTlv, &pNode->igCheckUpdate);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_TAG_REF_SOURCES:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTagRefSources);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_LOCAL_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pLocalTags);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_REF_TAG_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pRefTagCols);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_TAG_FILTER_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTagFilterCond);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_TAG_REF:
        code = tlvDecodeBool(pTlv, &pNode->hasTagRef);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_LOCAL_TAG:
        code = tlvDecodeBool(pTlv, &pNode->hasLocalTag);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_CONST_REF_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pConstRefTags);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_HAS_CONST_REF_TAG:
        code = tlvDecodeBool(pTlv, &pNode->hasConstRefTag);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_MGMT_EP_SET:
        code = tlvDecodeObjFromTlv(pTlv, msgToEpSet, &pNode->mgmtEpSet);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_TWO_PASS_MODE:
        code = tlvDecodeBool(pTlv, &pNode->twoPassMode);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_ALIGN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pAlignCols);
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_TIMEZONE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->timezoneName, sizeof(pNode->timezoneName));
        break;
      case PHY_VIRTUAL_TABLE_SCAN_CODE_PRUNED_DATA_SCAN:
        code = tlvDecodeBool(pTlv, &pNode->prunedDataScan);
        break;
      default:
        break;
    }
  }

  return code;
}

// ---------------------------------------------------------------------------
// SFederatedScanPhysiNode TLV encode/decode
// ---------------------------------------------------------------------------
enum {
  PHY_FEDERATED_SCAN_CODE_BASE_NODE = 1,
  PHY_FEDERATED_SCAN_CODE_EXT_TABLE,
  PHY_FEDERATED_SCAN_CODE_SCAN_COLS,
  PHY_FEDERATED_SCAN_CODE_REMOTE_PLAN,
  PHY_FEDERATED_SCAN_CODE_PUSHDOWN_FLAGS,
  PHY_FEDERATED_SCAN_CODE_SOURCE_TYPE,
  PHY_FEDERATED_SCAN_CODE_SRC_HOST,
  PHY_FEDERATED_SCAN_CODE_SRC_PORT,
  PHY_FEDERATED_SCAN_CODE_SRC_USER,
  PHY_FEDERATED_SCAN_CODE_SRC_PASSWORD,
  PHY_FEDERATED_SCAN_CODE_SRC_DATABASE,
  PHY_FEDERATED_SCAN_CODE_SRC_SCHEMA,
  PHY_FEDERATED_SCAN_CODE_SRC_OPTIONS,
  PHY_FEDERATED_SCAN_CODE_COL_TYPE_MAPPINGS,  // SExtColTypeMapping[] blob
  PHY_FEDERATED_SCAN_CODE_TS_TYPE_HINTS,      // SExtTimestampTypeHint[] blob
  PHY_FEDERATED_SCAN_CODE_TWO_PASS_MODE,
  PHY_FEDERATED_SCAN_CODE_TIMEZONE,
  PHY_FEDERATED_SCAN_CODE_SCAN_RANGE_SKEY,
  PHY_FEDERATED_SCAN_CODE_SCAN_RANGE_EKEY,
  PHY_FEDERATED_SCAN_CODE_UNDER_VTABLE_SCAN,
  PHY_FEDERATED_SCAN_CODE_TIME_RANGE,
  // Appended at the end, never inserted: a new tag must not shift the numeric
  // value of an existing one (DS 9.6.1 principle 2), because an older qnode
  // would then decode a known tag as an unknown one.
  // Appended at the end, never inserted: a new tag must not shift the numeric
  // value of an existing one (DS 9.6.1 principle 2), because an older qnode
  // would then decode a known tag as an unknown one.
  PHY_FEDERATED_SCAN_CODE_COL_RENDER_HINTS,   // SExtColumnRenderHint[] blob
  PHY_FEDERATED_SCAN_CODE_REFERENCE_KIND,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_ALIAS,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_TIME,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_UID,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_VERSION,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_FILTER,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_VGROUP,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_ENDPOINTS,
  PHY_FEDERATED_SCAN_CODE_REFERENCE_DATABASE,

};

static int32_t federatedScanPhysiNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SFederatedScanPhysiNode* pNode = (const SFederatedScanPhysiNode*)pObj;
  int32_t code = tlvEncodeObj(pEncoder, PHY_FEDERATED_SCAN_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FEDERATED_SCAN_CODE_EXT_TABLE, nodeToMsg, pNode->pExtTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FEDERATED_SCAN_CODE_SCAN_COLS, nodeListToMsg, pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pRemotePlan != NULL) {
    code = tlvEncodeObj(pEncoder, PHY_FEDERATED_SCAN_CODE_REMOTE_PLAN, nodeToMsg, pNode->pRemotePlan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_FEDERATED_SCAN_CODE_PUSHDOWN_FLAGS, (int32_t)pNode->pushdownFlags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_FEDERATED_SCAN_CODE_SOURCE_TYPE, pNode->sourceType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_SRC_HOST, pNode->srcHost);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_FEDERATED_SCAN_CODE_SRC_PORT, pNode->srcPort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_SRC_USER, pNode->srcUser);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_SRC_PASSWORD, pNode->srcPassword);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_SRC_DATABASE, pNode->srcDatabase);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_SRC_SCHEMA, pNode->srcSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_SRC_OPTIONS, pNode->srcOptions);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numColTypeMappings > 0 && pNode->pColTypeMappings) {
    code = tlvEncodeBinary(pEncoder, PHY_FEDERATED_SCAN_CODE_COL_TYPE_MAPPINGS,
                           pNode->pColTypeMappings,
                           (int32_t)(pNode->numColTypeMappings * sizeof(SExtColTypeMapping)));
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numTimestampTypeHints > 0 && pNode->pTimestampTypeHints) {
    code = tlvEncodeBinary(pEncoder, PHY_FEDERATED_SCAN_CODE_TS_TYPE_HINTS,
                           pNode->pTimestampTypeHints,
                           (int32_t)(pNode->numTimestampTypeHints * sizeof(SExtTimestampTypeHint)));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_FEDERATED_SCAN_CODE_TWO_PASS_MODE, pNode->twoPassMode);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezone[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_TIMEZONE, pNode->timezone);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_FEDERATED_SCAN_CODE_SCAN_RANGE_SKEY, pNode->scanRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_FEDERATED_SCAN_CODE_SCAN_RANGE_EKEY, pNode->scanRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_FEDERATED_SCAN_CODE_UNDER_VTABLE_SCAN, pNode->underVTableScan);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pTimeRange != NULL) {
    code = tlvEncodeObj(pEncoder, PHY_FEDERATED_SCAN_CODE_TIME_RANGE, nodeToMsg, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numColumnRenderHints > 0 && pNode->pColumnRenderHints) {
    code = tlvEncodeBinary(pEncoder, PHY_FEDERATED_SCAN_CODE_COL_RENDER_HINTS,
                           pNode->pColumnRenderHints,
                           (int32_t)(pNode->numColumnRenderHints * sizeof(SExtColumnRenderHint)));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_KIND, pNode->bindingKind);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_ALIAS, pNode->referenceAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_TIME, pNode->timeColumn);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_UID, pNode->referenceUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_VERSION, pNode->expectedRversion);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pReferenceFilter != NULL) {
    code = tlvEncodeObj(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_FILTER, nodeToMsg, pNode->pReferenceFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_VGROUP, pNode->referenceVgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_ENDPOINTS, epSetToMsg, &pNode->referenceEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_FEDERATED_SCAN_CODE_REFERENCE_DATABASE, pNode->referenceDbFName);
  }
  return code;
}

static int32_t msgToFederatedScanPhysiNode(STlvDecoder* pDecoder, void* pObj) {
  SFederatedScanPhysiNode* pNode = (SFederatedScanPhysiNode*)pObj;
  // Default scanRange to "no filter" for backward compatibility with plans
  // that don't include the scanRange fields.
  pNode->scanRange.skey = INT64_MIN;
  pNode->scanRange.ekey = INT64_MAX;
  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_FEDERATED_SCAN_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_FEDERATED_SCAN_CODE_EXT_TABLE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pExtTable);
        break;
      case PHY_FEDERATED_SCAN_CODE_SCAN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pScanCols);
        break;
      case PHY_FEDERATED_SCAN_CODE_REMOTE_PLAN:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pRemotePlan);
        break;
      case PHY_FEDERATED_SCAN_CODE_PUSHDOWN_FLAGS: {
        int32_t flags = 0;
        code = tlvDecodeI32(pTlv, &flags);
        pNode->pushdownFlags = (uint32_t)flags;
        break;
      }
      case PHY_FEDERATED_SCAN_CODE_SOURCE_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->sourceType);
        break;
      case PHY_FEDERATED_SCAN_CODE_SRC_HOST:
        code = tlvDecodeCStr(pTlv, pNode->srcHost, sizeof(pNode->srcHost));
        break;
      case PHY_FEDERATED_SCAN_CODE_SRC_PORT:
        code = tlvDecodeI32(pTlv, &pNode->srcPort);
        break;
      case PHY_FEDERATED_SCAN_CODE_SRC_USER:
        code = tlvDecodeCStr(pTlv, pNode->srcUser, sizeof(pNode->srcUser));
        break;
      case PHY_FEDERATED_SCAN_CODE_SRC_PASSWORD:
        code = tlvDecodeCStr(pTlv, pNode->srcPassword, sizeof(pNode->srcPassword));
        break;
      case PHY_FEDERATED_SCAN_CODE_SRC_DATABASE:
        code = tlvDecodeCStr(pTlv, pNode->srcDatabase, sizeof(pNode->srcDatabase));
        break;
      case PHY_FEDERATED_SCAN_CODE_SRC_SCHEMA:
        code = tlvDecodeCStr(pTlv, pNode->srcSchema, sizeof(pNode->srcSchema));
        break;
      case PHY_FEDERATED_SCAN_CODE_SRC_OPTIONS:
        code = tlvDecodeCStr(pTlv, pNode->srcOptions, sizeof(pNode->srcOptions));
        break;
      case PHY_FEDERATED_SCAN_CODE_COL_TYPE_MAPPINGS: {
        int32_t nBytes = (int32_t)pTlv->len;
        if (nBytes > 0 && (int32_t)sizeof(SExtColTypeMapping) > 0 &&
            nBytes % (int32_t)sizeof(SExtColTypeMapping) == 0) {
          pNode->numColTypeMappings = nBytes / (int32_t)sizeof(SExtColTypeMapping);
          pNode->pColTypeMappings   = (SExtColTypeMapping*)taosMemoryMalloc(nBytes);
          if (!pNode->pColTypeMappings) {
            code = terrno;
          } else {
            code = tlvDecodeBinary(pTlv, pNode->pColTypeMappings);
          }
        }
        break;
      }
      case PHY_FEDERATED_SCAN_CODE_TS_TYPE_HINTS: {
        int32_t nBytes = (int32_t)pTlv->len;
        if (nBytes > 0 && (int32_t)sizeof(SExtTimestampTypeHint) > 0 &&
            nBytes % (int32_t)sizeof(SExtTimestampTypeHint) == 0) {
          pNode->numTimestampTypeHints = nBytes / (int32_t)sizeof(SExtTimestampTypeHint);
          pNode->pTimestampTypeHints   = (SExtTimestampTypeHint*)taosMemoryMalloc(nBytes);
          if (!pNode->pTimestampTypeHints) {
            code = terrno;
          } else {
            code = tlvDecodeBinary(pTlv, pNode->pTimestampTypeHints);
          }
        }
        break;
      }
      case PHY_FEDERATED_SCAN_CODE_COL_RENDER_HINTS: {
        int32_t nBytes = (int32_t)pTlv->len;
        if (nBytes > 0 && (int32_t)sizeof(SExtColumnRenderHint) > 0 &&
            nBytes % (int32_t)sizeof(SExtColumnRenderHint) == 0) {
          pNode->numColumnRenderHints = nBytes / (int32_t)sizeof(SExtColumnRenderHint);
          pNode->pColumnRenderHints   = (SExtColumnRenderHint*)taosMemoryMalloc(nBytes);
          if (!pNode->pColumnRenderHints) {
            code = terrno;
          } else {
            code = tlvDecodeBinary(pTlv, pNode->pColumnRenderHints);
          }
        }
        break;
      }
      case PHY_FEDERATED_SCAN_CODE_TWO_PASS_MODE:
        code = tlvDecodeBool(pTlv, &pNode->twoPassMode);
        break;
      case PHY_FEDERATED_SCAN_CODE_TIMEZONE:
        code = tlvDecodeCStr(pTlv, pNode->timezone, sizeof(pNode->timezone));
        break;
      case PHY_FEDERATED_SCAN_CODE_SCAN_RANGE_SKEY:
        code = tlvDecodeI64(pTlv, &pNode->scanRange.skey);
        break;
      case PHY_FEDERATED_SCAN_CODE_SCAN_RANGE_EKEY:
        code = tlvDecodeI64(pTlv, &pNode->scanRange.ekey);
        break;
      case PHY_FEDERATED_SCAN_CODE_UNDER_VTABLE_SCAN:
        code = tlvDecodeBool(pTlv, &pNode->underVTableScan);
        break;
      case PHY_FEDERATED_SCAN_CODE_TIME_RANGE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTimeRange);
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_KIND:
        code = tlvDecodeI8(pTlv, &pNode->bindingKind);
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_ALIAS:
        code = tlvDecodeCStr(pTlv, pNode->referenceAlias, sizeof(pNode->referenceAlias));
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_TIME:
        code = tlvDecodeCStr(pTlv, pNode->timeColumn, sizeof(pNode->timeColumn));
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_UID:
        code = tlvDecodeU64(pTlv, &pNode->referenceUid);
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_VERSION:
        code = tlvDecodeI32(pTlv, &pNode->expectedRversion);
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_FILTER:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pReferenceFilter);
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_VGROUP:
        code = tlvDecodeI32(pTlv, &pNode->referenceVgId);
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_ENDPOINTS:
        code = tlvDecodeObjFromTlv(pTlv, msgToEpSet, &pNode->referenceEpSet);
        break;
      case PHY_FEDERATED_SCAN_CODE_REFERENCE_DATABASE:
        code = tlvDecodeCStr(pTlv, pNode->referenceDbFName, sizeof(pNode->referenceDbFName));
        break;
      default:
        break;
    }
  }
  return code;
}

// ---------------------------------------------------------------------------
// SExtTableNode TLV encode/decode
// ---------------------------------------------------------------------------
enum {
  EXT_TABLE_CODE_DB_NAME = 1,
  EXT_TABLE_CODE_TABLE_NAME,
  EXT_TABLE_CODE_SOURCE_NAME,
  EXT_TABLE_CODE_SCHEMA_NAME,
  EXT_TABLE_CODE_SOURCE_TYPE,
  EXT_TABLE_CODE_SRC_HOST,
  EXT_TABLE_CODE_SRC_PORT,
  EXT_TABLE_CODE_SRC_USER,
  EXT_TABLE_CODE_SRC_PASSWORD,
  EXT_TABLE_CODE_SRC_DATABASE,
  EXT_TABLE_CODE_SRC_SCHEMA,
  EXT_TABLE_CODE_SRC_OPTIONS,
  EXT_TABLE_CODE_REMOTE_TABLE_NAME,
  EXT_TABLE_CODE_TABLE_ALIAS,
  EXT_TABLE_CODE_SRC_NAME_FROM_PATH,
  EXT_TABLE_CODE_NS_FROM_PATH_ONLY,
  EXT_TABLE_CODE_SERIES_CONDITION,
  EXT_TABLE_CODE_INFLUX_SCHEMA,
  EXT_TABLE_CODE_INFLUX_RP,
};

static int32_t extTableNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SExtTableNode* pNode = (const SExtTableNode*)pObj;
  int32_t code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_DB_NAME, pNode->table.dbName);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_TABLE_NAME, pNode->table.tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    // tableAlias is needed by JOIN remote-SQL rendering to qualify columns
    // (s.col / r.col); without it same-named columns from both legs are ambiguous.
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_TABLE_ALIAS, pNode->table.tableAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SOURCE_NAME, pNode->sourceName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SCHEMA_NAME, pNode->schemaName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, EXT_TABLE_CODE_SOURCE_TYPE, pNode->sourceType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SRC_HOST, pNode->srcHost);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, EXT_TABLE_CODE_SRC_PORT, pNode->srcPort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SRC_USER, pNode->srcUser);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SRC_PASSWORD, pNode->srcPassword);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SRC_DATABASE, pNode->srcDatabase);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SRC_SCHEMA, pNode->srcSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_SRC_OPTIONS, pNode->srcOptions);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_REMOTE_TABLE_NAME, pNode->remoteTableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, EXT_TABLE_CODE_SRC_NAME_FROM_PATH, pNode->srcNameFromPath);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, EXT_TABLE_CODE_NS_FROM_PATH_ONLY, pNode->nsFromPathOnly);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pSeriesCondition != NULL) {
    code = tlvEncodeObj(pEncoder, EXT_TABLE_CODE_SERIES_CONDITION, nodeToMsg, pNode->pSeriesCondition);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->pInfluxSchema != NULL) {
    code = tlvEncodeObj(pEncoder, EXT_TABLE_CODE_INFLUX_SCHEMA, nodeListToMsg, pNode->pInfluxSchema);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->influxRp[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, EXT_TABLE_CODE_INFLUX_RP, pNode->influxRp);
  }
  return code;
}

static int32_t msgToExtTableNode(STlvDecoder* pDecoder, void* pObj) {
  SExtTableNode* pNode = (SExtTableNode*)pObj;
  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case EXT_TABLE_CODE_DB_NAME:
        code = tlvDecodeCStr(pTlv, pNode->table.dbName, sizeof(pNode->table.dbName));
        break;
      case EXT_TABLE_CODE_TABLE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->table.tableName, sizeof(pNode->table.tableName));
        break;
      case EXT_TABLE_CODE_TABLE_ALIAS:
        code = tlvDecodeCStr(pTlv, pNode->table.tableAlias, sizeof(pNode->table.tableAlias));
        break;
      case EXT_TABLE_CODE_SOURCE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->sourceName, sizeof(pNode->sourceName));
        break;
      case EXT_TABLE_CODE_SCHEMA_NAME:
        code = tlvDecodeCStr(pTlv, pNode->schemaName, sizeof(pNode->schemaName));
        break;
      case EXT_TABLE_CODE_SOURCE_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->sourceType);
        break;
      case EXT_TABLE_CODE_SRC_HOST:
        code = tlvDecodeCStr(pTlv, pNode->srcHost, sizeof(pNode->srcHost));
        break;
      case EXT_TABLE_CODE_SRC_PORT:
        code = tlvDecodeI32(pTlv, &pNode->srcPort);
        break;
      case EXT_TABLE_CODE_SRC_USER:
        code = tlvDecodeCStr(pTlv, pNode->srcUser, sizeof(pNode->srcUser));
        break;
      case EXT_TABLE_CODE_SRC_PASSWORD:
        code = tlvDecodeCStr(pTlv, pNode->srcPassword, sizeof(pNode->srcPassword));
        break;
      case EXT_TABLE_CODE_SRC_DATABASE:
        code = tlvDecodeCStr(pTlv, pNode->srcDatabase, sizeof(pNode->srcDatabase));
        break;
      case EXT_TABLE_CODE_SRC_SCHEMA:
        code = tlvDecodeCStr(pTlv, pNode->srcSchema, sizeof(pNode->srcSchema));
        break;
      case EXT_TABLE_CODE_SRC_OPTIONS:
        code = tlvDecodeCStr(pTlv, pNode->srcOptions, sizeof(pNode->srcOptions));
        break;
      case EXT_TABLE_CODE_REMOTE_TABLE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->remoteTableName, sizeof(pNode->remoteTableName));
        break;
      case EXT_TABLE_CODE_SRC_NAME_FROM_PATH:
        code = tlvDecodeBool(pTlv, &pNode->srcNameFromPath);
        break;
      case EXT_TABLE_CODE_NS_FROM_PATH_ONLY:
        code = tlvDecodeBool(pTlv, &pNode->nsFromPathOnly);
        break;
      case EXT_TABLE_CODE_SERIES_CONDITION:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pSeriesCondition);
        break;
      case EXT_TABLE_CODE_INFLUX_SCHEMA:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pInfluxSchema);
        break;
      case EXT_TABLE_CODE_INFLUX_RP:
        code = tlvDecodeCStr(pTlv, pNode->influxRp, sizeof(pNode->influxRp));
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  PHY_TAG_SCAN_CODE_SCAN = 1,
  PHY_TAG_SCAN_CODE_ONLY_META_CTB_IDX,
  PHY_TAG_SCAN_CODE_GROUP_TAGS,
  PHY_TAG_SCAN_CODE_GROUP_SORT
};

static int32_t physiTagScanNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STagScanPhysiNode* pNode = (const STagScanPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_TAG_SCAN_CODE_SCAN, physiScanNodeToMsg, &pNode->scan);

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_TAG_SCAN_CODE_ONLY_META_CTB_IDX, pNode->onlyMetaCtbIdx);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pGroupTags) {
    code = tlvEncodeObj(pEncoder, PHY_TAG_SCAN_CODE_GROUP_TAGS, nodeListToMsg, pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->groupSort) {
    code = tlvEncodeBool(pEncoder, PHY_TAG_SCAN_CODE_GROUP_SORT, pNode->groupSort);
  }
  return code;
}

static int32_t msgToPhysiTagScanNode(STlvDecoder* pDecoder, void* pObj) {
  STagScanPhysiNode* pNode = (STagScanPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_TAG_SCAN_CODE_SCAN:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiScanNode, &pNode->scan);
        break;
      case PHY_TAG_SCAN_CODE_ONLY_META_CTB_IDX:
        code = tlvDecodeBool(pTlv, &pNode->onlyMetaCtbIdx);
        break;
      case PHY_TAG_SCAN_CODE_GROUP_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pGroupTags);
        break;
      case PHY_TAG_SCAN_CODE_GROUP_SORT:
        code = tlvDecodeBool(pTlv, &pNode->groupSort);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_TAG_REF_SOURCE_CODE_NODE = 1,
  PHY_TAG_REF_SOURCE_CODE_SOURCE_TABLE_NAME,
  PHY_TAG_REF_SOURCE_CODE_SOURCE_SUID,
  PHY_TAG_REF_SOURCE_CODE_SOURCE_ID,
  PHY_TAG_REF_SOURCE_CODE_REF_COLS,
  PHY_TAG_REF_SOURCE_CODE_SCAN_COLS,
  PHY_TAG_REF_SOURCE_CODE_USED_IN_FILTER,
  PHY_TAG_REF_SOURCE_CODE_USED_IN_PROJECTION
};

static int32_t physiTagRefSourceNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STagRefSourcePhysiNode* pNode = (const STagRefSourcePhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_TAG_REF_SOURCE_CODE_NODE, physiNodeToMsg, &pNode->node);

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TAG_REF_SOURCE_CODE_SOURCE_TABLE_NAME, nameToMsg, &pNode->sourceTableName);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_TAG_REF_SOURCE_CODE_SOURCE_SUID, pNode->sourceSuid);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_TAG_REF_SOURCE_CODE_SOURCE_ID, pNode->sourceId);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TAG_REF_SOURCE_CODE_REF_COLS, nodeListToMsg, pNode->pRefCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TAG_REF_SOURCE_CODE_SCAN_COLS, nodeListToMsg, pNode->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_TAG_REF_SOURCE_CODE_USED_IN_FILTER, pNode->isUsedInFilter);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_TAG_REF_SOURCE_CODE_USED_IN_PROJECTION, pNode->isUsedInProjection);
  }

  return code;
}

static int32_t msgToPhysiTagRefSourceNode(STlvDecoder* pDecoder, void* pObj) {
  STagRefSourcePhysiNode* pNode = (STagRefSourcePhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_TAG_REF_SOURCE_CODE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_TAG_REF_SOURCE_CODE_SOURCE_TABLE_NAME:
        code = tlvDecodeObjFromTlv(pTlv, msgToName, &pNode->sourceTableName);
        break;
      case PHY_TAG_REF_SOURCE_CODE_SOURCE_SUID:
        code = tlvDecodeU64(pTlv, &pNode->sourceSuid);
        break;
      case PHY_TAG_REF_SOURCE_CODE_SOURCE_ID:
        code = tlvDecodeI32(pTlv, &pNode->sourceId);
        break;
      case PHY_TAG_REF_SOURCE_CODE_REF_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pRefCols);
        break;
      case PHY_TAG_REF_SOURCE_CODE_SCAN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pScanCols);
        break;
      case PHY_TAG_REF_SOURCE_CODE_USED_IN_FILTER:
        code = tlvDecodeBool(pTlv, &pNode->isUsedInFilter);
        break;
      case PHY_TAG_REF_SOURCE_CODE_USED_IN_PROJECTION:
        code = tlvDecodeBool(pTlv, &pNode->isUsedInProjection);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_LAST_ROW_SCAN_CODE_SCAN = 1,
  PHY_LAST_ROW_SCAN_CODE_GROUP_TAGS,
  PHY_LAST_ROW_SCAN_CODE_GROUP_SORT,
  PHY_LAST_ROW_SCAN_CODE_IGNULL,
  PHY_LAST_ROW_SCAN_CODE_TARGETS,
  PHY_LAST_ROW_SCAN_CODE_FUNCTYPES,
  PHY_LAST_ROW_SCAN_CODE_TBCOUNT_TYPE,
  PHY_LAST_ROW_SCAN_CODE_BATCH_MULTI_TABLE_READ
};

static int32_t physiLastRowScanNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SLastRowScanPhysiNode* pNode = (const SLastRowScanPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_LAST_ROW_SCAN_CODE_SCAN, physiScanNodeToMsg, &pNode->scan);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_LAST_ROW_SCAN_CODE_GROUP_TAGS, nodeListToMsg, pNode->pGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_LAST_ROW_SCAN_CODE_GROUP_SORT, pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_LAST_ROW_SCAN_CODE_IGNULL, pNode->ignoreNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_LAST_ROW_SCAN_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_LAST_ROW_SCAN_CODE_FUNCTYPES, SArrayToMsg, pNode->pFuncTypes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_LAST_ROW_SCAN_CODE_TBCOUNT_TYPE, pNode->tbCountType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_LAST_ROW_SCAN_CODE_BATCH_MULTI_TABLE_READ, pNode->batchMultiTableRead);
  }

  return code;
}

static int32_t msgToPhysiLastRowScanNode(STlvDecoder* pDecoder, void* pObj) {
  SLastRowScanPhysiNode* pNode = (SLastRowScanPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_LAST_ROW_SCAN_CODE_SCAN:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiScanNode, &pNode->scan);
        break;
      case PHY_LAST_ROW_SCAN_CODE_GROUP_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pGroupTags);
        break;
      case PHY_LAST_ROW_SCAN_CODE_GROUP_SORT:
        code = tlvDecodeBool(pTlv, &pNode->groupSort);
        break;
      case PHY_LAST_ROW_SCAN_CODE_IGNULL:
        code = tlvDecodeBool(pTlv, &pNode->ignoreNull);
        break;
      case PHY_LAST_ROW_SCAN_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_LAST_ROW_SCAN_CODE_FUNCTYPES:
        code = msgToSArray(pTlv, (void**)&pNode->pFuncTypes);
        break;
      case PHY_LAST_ROW_SCAN_CODE_TBCOUNT_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->tbCountType);
        break;
      case PHY_LAST_ROW_SCAN_CODE_BATCH_MULTI_TABLE_READ:
        code = tlvDecodeBool(pTlv, &pNode->batchMultiTableRead);
        break;

      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_TABLE_SCAN_CODE_SCAN = 1,
  PHY_TABLE_SCAN_CODE_INLINE_ATTRS,
  PHY_TABLE_SCAN_CODE_DYN_SCAN_FUNCS,
  PHY_TABLE_SCAN_CODE_GROUP_TAGS,
  PHY_TABLE_SCAN_CODE_TAGS,
  PHY_TABLE_SCAN_CODE_SUBTABLE,
  PHY_TABLE_SCAN_CODE_TIME_RANGE_EXPR,
  PHY_TABLE_SCAN_CODE_EXT_SCAN_RANGE,
  PHY_TABLE_SCAN_CODE_EXT_TIME_RANGE_EXPR,
  PHY_TABLE_SCAN_CODE_PRIM_COND_EXPR,
  PHY_TABLE_SCAN_CODE_TIMEZONE_NAME,
  PHY_TABLE_SCAN_CODE_INTERP_MODE,
  // Append-only: new TLV codes go at the end so mixed-version clusters never
  // reinterpret an existing code (INTERP_MODE must stay at its released value).
  PHY_TABLE_SCAN_CODE_TWO_PASS_RESCAN_SOURCE,
  PHY_TABLE_SCAN_CODE_LAST_ONLY_SCAN,
  PHY_TABLE_SCAN_CODE_INTERVAL_LIMIT,
  PHY_TABLE_SCAN_CODE_ALIGN_COLS,
  PHY_TABLE_SCAN_CODE_LAST_SCAN_TYPE,
  PHY_TABLE_SCAN_CODE_ALIGN_SEED_MODE,
  PHY_TABLE_SCAN_CODE_ALIGN_SEED_PREV_COLS,
  PHY_TABLE_SCAN_CODE_ALIGN_SEED_NEXT_COLS,
  PHY_TABLE_SCAN_CODE_ALIGN_RANGE,
  PHY_TABLE_SCAN_CODE_EMPTY_GROUP_TAGS,
  PHY_TABLE_SCAN_CODE_TEMPORAL_CARRY,
  PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_EXPAND,
  PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_BEGIN,
  PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_END,
};

static int32_t alignScanRangeToMsg(const void* obj, STlvEncoder* encoder) {
  const STableScanPhysiNode* scan = obj;
  TAOS_CHECK_RETURN(tlvEncodeValueI64(encoder, scan->scanRange.skey));
  TAOS_CHECK_RETURN(tlvEncodeValueI64(encoder, scan->scanRange.ekey));
  return tlvEncodeValueBool(encoder, scan->alignSourceRange);
}

static int32_t msgToAlignScanRange(STlvDecoder* decoder, void* obj) {
  STableScanPhysiNode* scan = obj;
  TAOS_CHECK_RETURN(tlvDecodeValueI64(decoder, &scan->scanRange.skey));
  TAOS_CHECK_RETURN(tlvDecodeValueI64(decoder, &scan->scanRange.ekey));
  return tlvDecodeValueBool(decoder, &scan->alignSourceRange);
}

static int32_t alignSeedColsToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SArray* cols = pObj;
  for (int32_t i = 0; i < taosArrayGetSize(cols); ++i) {
    int32_t code = tlvEncodeValueI16(pEncoder, *(col_id_t*)taosArrayGet(cols, i));
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t msgToAlignSeedCols(STlvDecoder* decoder, void* pObj) {
  SArray** cols = pObj;
  if (*cols != NULL || decoder->bufSize % sizeof(col_id_t) != 0) {
    return TSDB_CODE_INVALID_MSG_LEN;
  }
  int32_t count = decoder->bufSize / sizeof(col_id_t);
  *cols = taosArrayInit_s(sizeof(col_id_t), count);
  if (*cols == NULL) return terrno;
  for (int32_t i = 0; i < count; ++i) {
    int32_t code = tlvDecodeValueI16(decoder, taosArrayGet(*cols, i));
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t physiTableScanNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STableScanPhysiNode* pNode = (const STableScanPhysiNode*)pObj;

  // Older executors skip the extension. Give them every row needed to interpolate.
  STimeWindow legacyRange = nodesLegacyAlignScanRange(pNode);
  int32_t code = tlvEncodeValueU8(pEncoder, pNode->scanSeq[0]);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueU8(pEncoder, pNode->scanSeq[1]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, legacyRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, legacyRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueDouble(pEncoder, pNode->ratio);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->dataRequired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->triggerType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->watermark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->igExpired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->assignBlockUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->igCheckUpdate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->filesetDelimited);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->needCountEmptyTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->paraTablesSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->smallDataTsSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->firstDayOfWeek);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->interpFillMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->fastInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->exInterval);
  }
  return code;
}

static int32_t physiTableScanNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const STableScanPhysiNode* pNode = (const STableScanPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_SCAN, physiScanNodeToMsg, &pNode->scan);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_INLINE_ATTRS, physiTableScanNodeInlineToMsg, pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_EXT_SCAN_RANGE, timeWindowToMsg, pNode->pExtScanRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_DYN_SCAN_FUNCS, nodeListToMsg, pNode->pDynamicScanFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_GROUP_TAGS, nodeListToMsg, pNode->pGroupTags);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->pEmptyGroupTags) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_EMPTY_GROUP_TAGS,
                        nodeListToMsg, pNode->pEmptyGroupTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_TAGS, nodeListToMsg, pNode->pTags);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_SUBTABLE, nodeToMsg, pNode->pSubtable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_TIME_RANGE_EXPR, nodeToMsg, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_EXT_TIME_RANGE_EXPR, nodeToMsg, pNode->pExtTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_PRIM_COND_EXPR, nodeToMsg, pNode->pPrimaryCond);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, PHY_TABLE_SCAN_CODE_TIMEZONE_NAME, pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_TABLE_SCAN_CODE_INTERP_MODE,
                       pNode->interpMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_TABLE_SCAN_CODE_TWO_PASS_RESCAN_SOURCE, pNode->twoPassRescanSource);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->temporalCarry) {
    code = tlvEncodeBool(pEncoder, PHY_TABLE_SCAN_CODE_TEMPORAL_CARRY, pNode->temporalCarry);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->temporalWinExpand) {
    code = tlvEncodeBool(pEncoder, PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_EXPAND, pNode->temporalWinExpand);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->temporalWinExpand) {
    code = tlvEncodeI64(pEncoder, PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_BEGIN, pNode->temporalWinBeginOffset);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->temporalWinExpand) {
    code = tlvEncodeI64(pEncoder, PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_END, pNode->temporalWinEndOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_TABLE_SCAN_CODE_LAST_SCAN_TYPE,
                        (int32_t)pNode->lastScanType);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->intervalLimit > 0) {
    code = tlvEncodeI64(pEncoder, PHY_TABLE_SCAN_CODE_INTERVAL_LIMIT,
                         pNode->intervalLimit);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pAlignCols != NULL) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_ALIGN_COLS, nodeListToMsg, pNode->pAlignCols);
  }
  if (code == TSDB_CODE_SUCCESS && (pNode->alignSourceRange || pNode->alignSeedMode != ALIGN_SEED_NONE)) {
    code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_ALIGN_RANGE, alignScanRangeToMsg, pNode);
  }
  if (code == TSDB_CODE_SUCCESS && pNode->alignSeedMode != ALIGN_SEED_NONE) {
    code = tlvEncodeU8(pEncoder, PHY_TABLE_SCAN_CODE_ALIGN_SEED_MODE, pNode->alignSeedMode);
    if (code == TSDB_CODE_SUCCESS && taosArrayGetSize(pNode->pAlignSeedPrevCols) > 0) {
      code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_ALIGN_SEED_PREV_COLS,
                          alignSeedColsToMsg, pNode->pAlignSeedPrevCols);
    }
    if (code == TSDB_CODE_SUCCESS && taosArrayGetSize(pNode->pAlignSeedNextCols) > 0) {
      code = tlvEncodeObj(pEncoder, PHY_TABLE_SCAN_CODE_ALIGN_SEED_NEXT_COLS,
                          alignSeedColsToMsg, pNode->pAlignSeedNextCols);
    }
  }

  return code;
}

static int32_t msgToPhysiTableScanNodeInline(STlvDecoder* pDecoder, void* pObj) {
  STableScanPhysiNode* pNode = (STableScanPhysiNode*)pObj;

  int32_t code = tlvDecodeValueU8(pDecoder, pNode->scanSeq);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueU8(pDecoder, pNode->scanSeq + 1);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->scanRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->scanRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueDouble(pDecoder, &pNode->ratio);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->dataRequired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->triggerType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->watermark);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->igExpired);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->assignBlockUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->igCheckUpdate);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->filesetDelimited);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->needCountEmptyTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->paraTablesSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->smallDataTsSort);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueI8(pDecoder, &pNode->firstDayOfWeek);
  } else {
    pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueI8(pDecoder, &pNode->interpFillMode);
  } else {
    // plan from an older version without this field; 0 makes the executor
    // keep both ext-window sides, i.e. no fill-mode pruning
    pNode->interpFillMode = 0;
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueBool(pDecoder, &pNode->fastInterval);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueBool(pDecoder, &pNode->exInterval);
  }
  return code;
}

static int32_t msgToPhysiTableScanNode(STlvDecoder* pDecoder, void* pObj) {
  STableScanPhysiNode* pNode = (STableScanPhysiNode*)pObj;
  pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
  pNode->lastScanType = LAST_SCAN_NONE;
  pNode->intervalLimit = 0;

  STlv* alignRange = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_TABLE_SCAN_CODE_SCAN:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiScanNode, &pNode->scan);
        break;
      case PHY_TABLE_SCAN_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiTableScanNodeInline, pNode);
        break;
      case PHY_TABLE_SCAN_CODE_DYN_SCAN_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pDynamicScanFuncs);
        break;
      case PHY_TABLE_SCAN_CODE_EMPTY_GROUP_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pEmptyGroupTags);
        break;
      case PHY_TABLE_SCAN_CODE_GROUP_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pGroupTags);
        break;
      case PHY_TABLE_SCAN_CODE_TAGS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTags);
        break;
      case PHY_TABLE_SCAN_CODE_SUBTABLE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pSubtable);
        break;
      case PHY_TABLE_SCAN_CODE_TIME_RANGE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTimeRange);
        break;
      case PHY_TABLE_SCAN_CODE_EXT_SCAN_RANGE:
        pNode->pExtScanRange = taosMemoryMalloc(sizeof(*pNode->pExtScanRange));
        if (NULL == pNode->pExtScanRange) {
          code = terrno;
          break;
        }
        code = tlvDecodeObjFromTlv(pTlv, msgToTimeWindow, pNode->pExtScanRange);
        break;
      case PHY_TABLE_SCAN_CODE_EXT_TIME_RANGE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pExtTimeRange);
        break;
      case PHY_TABLE_SCAN_CODE_PRIM_COND_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pPrimaryCond);
        break;
      case PHY_TABLE_SCAN_CODE_TIMEZONE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->timezoneName, sizeof(pNode->timezoneName));
        if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
          code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                                &pNode->timezone,
                                                &pNode->ownsTimezone);
        }
        break;
      case PHY_TABLE_SCAN_CODE_TWO_PASS_RESCAN_SOURCE:
        code = tlvDecodeBool(pTlv, &pNode->twoPassRescanSource);
        break;
      case PHY_TABLE_SCAN_CODE_TEMPORAL_CARRY:
        code = tlvDecodeBool(pTlv, &pNode->temporalCarry);
        break;
      case PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_EXPAND:
        code = tlvDecodeBool(pTlv, &pNode->temporalWinExpand);
        break;
      case PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_BEGIN:
        code = tlvDecodeI64(pTlv, &pNode->temporalWinBeginOffset);
        break;
      case PHY_TABLE_SCAN_CODE_TEMPORAL_WIN_END:
        code = tlvDecodeI64(pTlv, &pNode->temporalWinEndOffset);
        break;
      case PHY_TABLE_SCAN_CODE_INTERP_MODE:
        code = tlvDecodeI8(pTlv, &pNode->interpMode);
        break;
      case PHY_TABLE_SCAN_CODE_LAST_ONLY_SCAN: {
        bool ignored = false;
        code = tlvDecodeBool(pTlv, &ignored);
        break;
      }
      case PHY_TABLE_SCAN_CODE_LAST_SCAN_TYPE: {
        int32_t value = 0;
        code = tlvDecodeI32(pTlv, &value);
        if (code == TSDB_CODE_SUCCESS) {
          pNode->lastScanType = value >= LAST_SCAN_NONE &&
                                        value <= LAST_SCAN_MIXED
                                    ? (ELastScanType)value
                                    : LAST_SCAN_NONE;
        }
        break;
      }
      case PHY_TABLE_SCAN_CODE_INTERVAL_LIMIT:
        code = tlvDecodeI64(pTlv, &pNode->intervalLimit);
        break;
      case PHY_TABLE_SCAN_CODE_ALIGN_RANGE:
        alignRange = pTlv;
        break;
      case PHY_TABLE_SCAN_CODE_ALIGN_SEED_MODE:
        code = tlvDecodeU8(pTlv, &pNode->alignSeedMode);
        break;
      case PHY_TABLE_SCAN_CODE_ALIGN_SEED_PREV_COLS:
        code = tlvDecodeObjFromTlv(pTlv, msgToAlignSeedCols, &pNode->pAlignSeedPrevCols);
        break;
      case PHY_TABLE_SCAN_CODE_ALIGN_SEED_NEXT_COLS:
        code = tlvDecodeObjFromTlv(pTlv, msgToAlignSeedCols, &pNode->pAlignSeedNextCols);
        break;
      case PHY_TABLE_SCAN_CODE_ALIGN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pAlignCols);
        break;
      default:
        break;
    }
  }

  if (code == TSDB_CODE_SUCCESS && alignRange != NULL) {
    code = tlvDecodeObjFromTlv(alignRange, msgToAlignScanRange, pNode);
  } else if (code == TSDB_CODE_SUCCESS && pNode->pAlignCols != NULL) {
    // Legacy optimizers could derive a join range independently of TIME_ALIGN.
    pNode->scanRange = TSWINDOW_INITIALIZER;
  }
  return code;
}

enum {
  PHY_SYSTABLE_SCAN_CODE_SCAN = 1,
  PHY_SYSTABLE_SCAN_CODE_MGMT_EP_SET,
  PHY_SYSTABLE_SCAN_CODE_SHOW_REWRITE,
  PHY_SYSTABLE_SCAN_CODE_ACCOUNT_ID,
  PHY_SYSTABLE_SCAN_CODE_SYS_INFO,
  PHY_SYSTABLE_SCAN_CODE_PRIV_INFO,
  PHY_SYSTABLE_SCAN_CODE_CHARSET_NAME,
  PHY_SYSTABLE_SCAN_CODE_XNODE_DSN_OUTPUT_MODE,
  PHY_SYSTABLE_SCAN_CODE_TXN_STB_SCHEMAS,  // optional, appended last: older decoders skip unknown types
};

static int32_t physiSysTableScanNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSystemTableScanPhysiNode* pNode = (const SSystemTableScanPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_SYSTABLE_SCAN_CODE_SCAN, physiScanNodeToMsg, &pNode->scan);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SYSTABLE_SCAN_CODE_MGMT_EP_SET, epSetToMsg, &pNode->mgmtEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SYSTABLE_SCAN_CODE_SHOW_REWRITE, pNode->showRewrite);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SYSTABLE_SCAN_CODE_ACCOUNT_ID, pNode->accountId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SYSTABLE_SCAN_CODE_SYS_INFO, pNode->sysInfo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU16(pEncoder, PHY_SYSTABLE_SCAN_CODE_PRIV_INFO, pNode->privInfo);
  }
  // Encoded unconditionally (empty string = server default charset), matching
  // the always-on encoding of the other fields in this node.
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_SYSTABLE_SCAN_CODE_CHARSET_NAME,
                         pNode->charsetName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder,
                       PHY_SYSTABLE_SCAN_CODE_XNODE_DSN_OUTPUT_MODE,
                       pNode->xnodeDsnOutputMode);
  }
  // Only inside a batch meta txn; never emitted otherwise, so plans of every other query are unchanged.
  if (TSDB_CODE_SUCCESS == code && pNode->pTxnStbSchemas != NULL && pNode->txnStbSchemasLen > 0) {
    code = tlvEncodeBinary(pEncoder, PHY_SYSTABLE_SCAN_CODE_TXN_STB_SCHEMAS, pNode->pTxnStbSchemas,
                           pNode->txnStbSchemasLen);
  }

  return code;
}

static int32_t msgToPhysiSysTableScanNode(STlvDecoder* pDecoder, void* pObj) {
  SSystemTableScanPhysiNode* pNode = (SSystemTableScanPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_SYSTABLE_SCAN_CODE_SCAN:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiScanNode, &pNode->scan);
        break;
      case PHY_SYSTABLE_SCAN_CODE_MGMT_EP_SET:
        code = tlvDecodeObjFromTlv(pTlv, msgToEpSet, &pNode->mgmtEpSet);
        break;
      case PHY_SYSTABLE_SCAN_CODE_SHOW_REWRITE:
        code = tlvDecodeBool(pTlv, &pNode->showRewrite);
        break;
      case PHY_SYSTABLE_SCAN_CODE_XNODE_DSN_OUTPUT_MODE:
        code = tlvDecodeI8(pTlv, &pNode->xnodeDsnOutputMode);
        break;
      case PHY_SYSTABLE_SCAN_CODE_ACCOUNT_ID:
        code = tlvDecodeI32(pTlv, &pNode->accountId);
        break;
      case PHY_SYSTABLE_SCAN_CODE_SYS_INFO:
        code = tlvDecodeBool(pTlv, &pNode->sysInfo);
        break;
      case PHY_SYSTABLE_SCAN_CODE_PRIV_INFO:
        code = tlvDecodeU16(pTlv, &pNode->privInfo);
        break;
      case PHY_SYSTABLE_SCAN_CODE_CHARSET_NAME:
        code = tlvDecodeCStr(pTlv, pNode->charsetName,
                             sizeof(pNode->charsetName));
        break;
      case PHY_SYSTABLE_SCAN_CODE_TXN_STB_SCHEMAS:
        // length and pointer always change together: never leave len > 0 with a NULL buffer behind
        taosMemoryFreeClear(pNode->pTxnStbSchemas);
        pNode->txnStbSchemasLen = 0;
        if (pTlv->len < 0 || pTlv->len > TXN_STB_SCHEMAS_MAX_LEN) {
          code = TSDB_CODE_INVALID_MSG;
        } else if (pTlv->len > 0) {
          code = tlvDecodeDynBinary(pTlv, (void**)&pNode->pTxnStbSchemas);
          if (TSDB_CODE_SUCCESS == code) {
            pNode->txnStbSchemasLen = pTlv->len;
          }
        }
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_PROJECT_CODE_BASE_NODE = 1,
  PHY_PROJECT_CODE_PROJECTIONS,
  PHY_PROJECT_CODE_MERGE_DATA_BLOCK,
  PHY_PROJECT_CODE_IGNORE_GROUP_ID,
  PHY_PROJECT_CODE_INPUT_IGNORE_GROUP,
  PHY_PROJECT_CODE_TIME_ALIGN_PROJECT,
  PHY_PROJECT_CODE_TIME_ALIGN_OUTPUT_ORDER
};

static int32_t physiProjectNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SProjectPhysiNode* pNode = (const SProjectPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_PROJECT_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_PROJECT_CODE_PROJECTIONS, nodeListToMsg, pNode->pProjections);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_PROJECT_CODE_MERGE_DATA_BLOCK, pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_PROJECT_CODE_IGNORE_GROUP_ID, pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_PROJECT_CODE_INPUT_IGNORE_GROUP, pNode->inputIgnoreGroup);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeAlignProject) {
    code = tlvEncodeBool(pEncoder, PHY_PROJECT_CODE_TIME_ALIGN_PROJECT, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeAlignOutputOrder) {
    code = tlvEncodeBool(pEncoder, PHY_PROJECT_CODE_TIME_ALIGN_OUTPUT_ORDER, true);
  }

  return code;
}

static int32_t msgToPhysiProjectNode(STlvDecoder* pDecoder, void* pObj) {
  SProjectPhysiNode* pNode = (SProjectPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_PROJECT_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_PROJECT_CODE_PROJECTIONS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pProjections);
        break;
      case PHY_PROJECT_CODE_MERGE_DATA_BLOCK:
        code = tlvDecodeBool(pTlv, &pNode->mergeDataBlock);
        break;
      case PHY_PROJECT_CODE_IGNORE_GROUP_ID:
        code = tlvDecodeBool(pTlv, &pNode->ignoreGroupId);
        break;
      case PHY_PROJECT_CODE_INPUT_IGNORE_GROUP:
        code = tlvDecodeBool(pTlv, &pNode->inputIgnoreGroup);
        break;
      case PHY_PROJECT_CODE_TIME_ALIGN_PROJECT:
        code = tlvDecodeBool(pTlv, &pNode->timeAlignProject);
        break;
      case PHY_PROJECT_CODE_TIME_ALIGN_OUTPUT_ORDER:
        code = tlvDecodeBool(pTlv, &pNode->timeAlignOutputOrder);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_SORT_MERGE_JOIN_CODE_BASE_NODE = 1,
  PHY_SORT_MERGE_JOIN_CODE_JOIN_TYPE,
  PHY_SORT_MERGE_JOIN_CODE_SUB_TYPE,
  PHY_SORT_MERGE_JOIN_CODE_WINDOW_OFFSET,
  PHY_SORT_MERGE_JOIN_CODE_JOIN_LIMIT,
  PHY_SORT_MERGE_JOIN_CODE_ASOF_OP,
  PHY_SORT_MERGE_JOIN_CODE_LEFT_PRIM_EXPR,  
  PHY_SORT_MERGE_JOIN_CODE_RIGHT_PRIM_EXPR,  
  PHY_SORT_MERGE_JOIN_CODE_LEFT_PRIM_SLOT_ID,  
  PHY_SORT_MERGE_JOIN_CODE_RIGHT_PRIM_SLOT_ID,
  PHY_SORT_MERGE_JOIN_CODE_LEFT_EQ_COLS,  
  PHY_SORT_MERGE_JOIN_CODE_RIGHT_EQ_COLS,
  PHY_SORT_MERGE_JOIN_CODE_FULL_ON_CONDITIONS,
  PHY_SORT_MERGE_JOIN_CODE_TARGETS,
  PHY_SORT_MERGE_JOIN_CODE_COL_ON_CONDITIONS,
  PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_NUM0,
  PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_SIZE0,
  PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_NUM1,
  PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_SIZE1,
  PHY_SORT_MERGE_JOIN_CODE_SEQ_WIN_GROUP,
  PHY_SORT_MERGE_JOIN_CODE_GROUP_JOIN,
  PHY_SORT_MERGE_JOIN_CODE_COUNT_ONLY,
  PHY_SORT_MERGE_JOIN_CODE_COUNT_SLOT_ID
};

static int32_t physiMergeJoinNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSortMergeJoinPhysiNode* pNode = (const SSortMergeJoinPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_SORT_MERGE_JOIN_CODE_JOIN_TYPE, pNode->joinType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_SORT_MERGE_JOIN_CODE_SUB_TYPE, pNode->subType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_WINDOW_OFFSET, nodeToMsg, pNode->pWindowOffset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_JOIN_LIMIT, nodeToMsg, pNode->pJLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SORT_MERGE_JOIN_CODE_ASOF_OP, pNode->asofOpType);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_LEFT_PRIM_EXPR, nodeToMsg, pNode->leftPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_RIGHT_PRIM_EXPR, nodeToMsg, pNode->rightPrimExpr);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SORT_MERGE_JOIN_CODE_LEFT_PRIM_SLOT_ID, pNode->leftPrimSlotId);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SORT_MERGE_JOIN_CODE_RIGHT_PRIM_SLOT_ID, pNode->rightPrimSlotId);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_LEFT_EQ_COLS, nodeListToMsg, pNode->pEqLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_RIGHT_EQ_COLS, nodeListToMsg, pNode->pEqRight);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_COL_ON_CONDITIONS, nodeToMsg, pNode->pColOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_FULL_ON_CONDITIONS, nodeToMsg, pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_MERGE_JOIN_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_NUM0, pNode->inputStat[0].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_NUM1, pNode->inputStat[1].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_SIZE0, pNode->inputStat[0].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_SIZE1, pNode->inputStat[1].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SORT_MERGE_JOIN_CODE_SEQ_WIN_GROUP, pNode->seqWinGroup);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SORT_MERGE_JOIN_CODE_GROUP_JOIN, pNode->grpJoin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SORT_MERGE_JOIN_CODE_COUNT_ONLY, pNode->countOnly);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SORT_MERGE_JOIN_CODE_COUNT_SLOT_ID, pNode->countSlotId);
  }

  return code;
}

static int32_t msgToPhysiMergeJoinNode(STlvDecoder* pDecoder, void* pObj) {
  SSortMergeJoinPhysiNode* pNode = (SSortMergeJoinPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_SORT_MERGE_JOIN_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_JOIN_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->joinType, sizeof(pNode->joinType));
        break;
      case PHY_SORT_MERGE_JOIN_CODE_SUB_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->subType, sizeof(pNode->subType));
        break;
      case PHY_SORT_MERGE_JOIN_CODE_WINDOW_OFFSET:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pWindowOffset);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_JOIN_LIMIT:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pJLimit);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_ASOF_OP:
        code = tlvDecodeI32(pTlv, &pNode->asofOpType);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_LEFT_PRIM_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->leftPrimExpr);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_RIGHT_PRIM_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->rightPrimExpr);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_LEFT_PRIM_SLOT_ID:
        code = tlvDecodeI32(pTlv, &pNode->leftPrimSlotId);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_RIGHT_PRIM_SLOT_ID:
        code = tlvDecodeI32(pTlv, &pNode->rightPrimSlotId);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_LEFT_EQ_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pEqLeft);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_RIGHT_EQ_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pEqRight);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_COL_ON_CONDITIONS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pColOnCond);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_FULL_ON_CONDITIONS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pFullOnCond);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_NUM0:
        code = tlvDecodeI64(pTlv, &pNode->inputStat[0].inputRowNum);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_NUM1:
        code = tlvDecodeI64(pTlv, &pNode->inputStat[1].inputRowNum);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_SIZE0:
        code = tlvDecodeI32(pTlv, &pNode->inputStat[0].inputRowSize);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_INPUT_ROW_SIZE1:
        code = tlvDecodeI32(pTlv, &pNode->inputStat[1].inputRowSize);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_SEQ_WIN_GROUP:
        code = tlvDecodeBool(pTlv, &pNode->seqWinGroup);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_GROUP_JOIN:
        code = tlvDecodeBool(pTlv, &pNode->grpJoin);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_COUNT_ONLY:
        code = tlvDecodeBool(pTlv, &pNode->countOnly);
        break;
      case PHY_SORT_MERGE_JOIN_CODE_COUNT_SLOT_ID: {
        int32_t countSlotId = -1;
        code = tlvDecodeI32(pTlv, &countSlotId);
        pNode->countSlotId = (int16_t)countSlotId;
        break;
      }
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code && !nodesIsValidPhysiJoin(nodeType(pNode), pNode->joinType, pNode->subType)) {
    code = TSDB_CODE_INVALID_MSG;
  }
  return code;
}

enum {
  PHY_HASH_JOIN_CODE_BASE_NODE = 1,
  PHY_HASH_JOIN_CODE_JOIN_TYPE,
  PHY_HASH_JOIN_CODE_JOIN_STYPE,
  PHY_HASH_JOIN_CODE_ON_LEFT_COLUMN,
  PHY_HASH_JOIN_CODE_ON_RIGHT_COLUMN,
  PHY_HASH_JOIN_CODE_LEFT_PRIM_EXPR,
  PHY_HASH_JOIN_CODE_RIGHT_PRIM_EXPR,
  PHY_HASH_JOIN_CODE_LEFT_PRIM_SLOTID,
  PHY_HASH_JOIN_CODE_RIGHT_PRIM_SLOTID,
  PHY_HASH_JOIN_CODE_TIME_RANGE_TARGET,
  PHY_HASH_JOIN_CODE_ON_CONDITIONS,
  PHY_HASH_JOIN_CODE_TARGETS,
  PHY_HASH_JOIN_CODE_INPUT_ROW_NUM0,
  PHY_HASH_JOIN_CODE_INPUT_ROW_SIZE0,
  PHY_HASH_JOIN_CODE_INPUT_ROW_NUM1,
  PHY_HASH_JOIN_CODE_INPUT_ROW_SIZE1,
  PHY_HASH_JOIN_CODE_LEFT_ON_COND,
  PHY_HASH_JOIN_CODE_RIGHT_ON_COND,
  PHY_HASH_JOIN_CODE_TIME_RANGE_SKEY,
  PHY_HASH_JOIN_CODE_TIME_RANGE_EKEY,
  PHY_HASH_JOIN_CODE_MULTI_GROUP_JOIN,
  PHY_HASH_JOIN_CODE_COUNT_ONLY,
  PHY_HASH_JOIN_CODE_COUNT_SLOT_ID,
  PHY_HASH_JOIN_CODE_COUNT_TS_SET,
  PHY_HASH_JOIN_CODE_COUNT_TS_COUNTED,
};

static int32_t physiHashJoinNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SHashJoinPhysiNode* pNode = (const SHashJoinPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_HASH_JOIN_CODE_JOIN_TYPE, pNode->joinType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_HASH_JOIN_CODE_JOIN_STYPE, pNode->subType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_ON_LEFT_COLUMN, nodeListToMsg, pNode->pOnLeft);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_ON_RIGHT_COLUMN, nodeListToMsg, pNode->pOnRight);
  }  
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_LEFT_PRIM_EXPR, nodeToMsg, pNode->leftPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_RIGHT_PRIM_EXPR, nodeToMsg, pNode->rightPrimExpr);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_HASH_JOIN_CODE_LEFT_PRIM_SLOTID, pNode->leftPrimSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_HASH_JOIN_CODE_RIGHT_PRIM_SLOTID, pNode->rightPrimSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_HASH_JOIN_CODE_TIME_RANGE_TARGET, pNode->timeRangeTarget);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_ON_CONDITIONS, nodeToMsg, pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_HASH_JOIN_CODE_INPUT_ROW_NUM0, pNode->inputStat[0].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_HASH_JOIN_CODE_INPUT_ROW_NUM1, pNode->inputStat[1].inputRowNum);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_HASH_JOIN_CODE_INPUT_ROW_SIZE0, pNode->inputStat[0].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_HASH_JOIN_CODE_INPUT_ROW_SIZE1, pNode->inputStat[1].inputRowSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_LEFT_ON_COND, nodeToMsg, pNode->pLeftOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_HASH_JOIN_CODE_RIGHT_ON_COND, nodeToMsg, pNode->pRightOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_HASH_JOIN_CODE_TIME_RANGE_SKEY, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_HASH_JOIN_CODE_TIME_RANGE_EKEY, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_HASH_JOIN_CODE_MULTI_GROUP_JOIN, pNode->multiGroupJoin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_HASH_JOIN_CODE_COUNT_ONLY, pNode->countOnly);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_HASH_JOIN_CODE_COUNT_SLOT_ID, pNode->countSlotId);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->countOnlyTsSet) {
    code = tlvEncodeBool(pEncoder, PHY_HASH_JOIN_CODE_COUNT_TS_SET, pNode->countOnlyTsSet);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->countOnlyTsCounted) {
    code = tlvEncodeBool(pEncoder, PHY_HASH_JOIN_CODE_COUNT_TS_COUNTED, pNode->countOnlyTsCounted);
  }

  return code;
}


static int32_t msgToPhysiHashJoinNode(STlvDecoder* pDecoder, void* pObj) {
  SHashJoinPhysiNode* pNode = (SHashJoinPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_HASH_JOIN_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_HASH_JOIN_CODE_JOIN_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->joinType, sizeof(pNode->joinType));
        break;
      case PHY_HASH_JOIN_CODE_JOIN_STYPE:
        code = tlvDecodeEnum(pTlv, &pNode->subType, sizeof(pNode->subType));
        break;
      case PHY_HASH_JOIN_CODE_ON_LEFT_COLUMN:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pOnLeft);
        break;
      case PHY_HASH_JOIN_CODE_ON_RIGHT_COLUMN:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pOnRight);
        break;
      case PHY_HASH_JOIN_CODE_LEFT_PRIM_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->leftPrimExpr);
        break;
      case PHY_HASH_JOIN_CODE_RIGHT_PRIM_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->rightPrimExpr);
        break;
      case PHY_HASH_JOIN_CODE_LEFT_PRIM_SLOTID:
        code = tlvDecodeI32(pTlv, &pNode->leftPrimSlotId);
        break;
      case PHY_HASH_JOIN_CODE_RIGHT_PRIM_SLOTID:
        code = tlvDecodeI32(pTlv, &pNode->rightPrimSlotId);
        break;
      case PHY_HASH_JOIN_CODE_TIME_RANGE_TARGET:
        code = tlvDecodeI32(pTlv, &pNode->timeRangeTarget);
        break;
      case PHY_HASH_JOIN_CODE_ON_CONDITIONS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pFullOnCond);
        break;
      case PHY_HASH_JOIN_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_HASH_JOIN_CODE_INPUT_ROW_NUM0:
        code = tlvDecodeI64(pTlv, &pNode->inputStat[0].inputRowNum);
        break;
      case PHY_HASH_JOIN_CODE_INPUT_ROW_NUM1:
        code = tlvDecodeI64(pTlv, &pNode->inputStat[1].inputRowNum);
        break;
      case PHY_HASH_JOIN_CODE_INPUT_ROW_SIZE0:
        code = tlvDecodeI32(pTlv, &pNode->inputStat[0].inputRowSize);
        break;
      case PHY_HASH_JOIN_CODE_INPUT_ROW_SIZE1:
        code = tlvDecodeI32(pTlv, &pNode->inputStat[1].inputRowSize);
        break;
      case PHY_HASH_JOIN_CODE_LEFT_ON_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pLeftOnCond);
        break;
      case PHY_HASH_JOIN_CODE_RIGHT_ON_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pRightOnCond);
        break;
      case PHY_HASH_JOIN_CODE_TIME_RANGE_SKEY:
        code = tlvDecodeI64(pTlv, &pNode->timeRange.skey);
        break;
      case PHY_HASH_JOIN_CODE_TIME_RANGE_EKEY:
        code = tlvDecodeI64(pTlv, &pNode->timeRange.ekey);
        break;
      case PHY_HASH_JOIN_CODE_MULTI_GROUP_JOIN:
        code = tlvDecodeBool(pTlv, &pNode->multiGroupJoin);
        break;
      case PHY_HASH_JOIN_CODE_COUNT_ONLY:
        code = tlvDecodeBool(pTlv, &pNode->countOnly);
        break;
      case PHY_HASH_JOIN_CODE_COUNT_SLOT_ID: {
        int32_t countSlotId = -1;
        code = tlvDecodeI32(pTlv, &countSlotId);
        pNode->countSlotId = (int16_t)countSlotId;
        break;
      }
      case PHY_HASH_JOIN_CODE_COUNT_TS_SET:
        code = tlvDecodeBool(pTlv, &pNode->countOnlyTsSet);
        break;
      case PHY_HASH_JOIN_CODE_COUNT_TS_COUNTED:
        code = tlvDecodeBool(pTlv, &pNode->countOnlyTsCounted);
        break;
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code && !nodesIsValidPhysiJoin(nodeType(pNode), pNode->joinType, pNode->subType)) {
    code = TSDB_CODE_INVALID_MSG;
  }
  return code;
}


enum {
  PHY_AGG_CODE_BASE_NODE = 1,
  PHY_AGG_CODE_EXPR,
  PHY_AGG_CODE_GROUP_KEYS,
  PHY_AGG_CODE_AGG_FUNCS,
  PHY_AGG_CODE_MERGE_DATA_BLOCK,
  PHY_AGG_CODE_GROUP_KEY_OPTIMIZE,
  PHY_AGG_CODE_HAS_COUNT_LIKE_FUNCS,
  PHY_AGG_CODE_HAS_MIXED_DISTINCT,
  PHY_AGG_CODE_NUM_DISTINCT_FUNCS,
  PHY_AGG_CODE_PARTIAL_AGG,
};

static int32_t physiAggNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SAggPhysiNode* pNode = (const SAggPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_AGG_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_AGG_CODE_EXPR, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_AGG_CODE_GROUP_KEYS, nodeListToMsg, pNode->pGroupKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_AGG_CODE_AGG_FUNCS, nodeListToMsg, pNode->pAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_AGG_CODE_MERGE_DATA_BLOCK, pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_AGG_CODE_GROUP_KEY_OPTIMIZE, pNode->groupKeyOptimized);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_AGG_CODE_HAS_COUNT_LIKE_FUNCS, pNode->hasCountLikeFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_AGG_CODE_HAS_MIXED_DISTINCT, pNode->hasMixedDistinct);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_AGG_CODE_NUM_DISTINCT_FUNCS, pNode->numDistinctFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_AGG_CODE_PARTIAL_AGG, pNode->partialAgg);
  }

  return code;
}

static int32_t msgToPhysiAggNode(STlvDecoder* pDecoder, void* pObj) {
  SAggPhysiNode* pNode = (SAggPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_AGG_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_AGG_CODE_EXPR:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_AGG_CODE_GROUP_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pGroupKeys);
        break;
      case PHY_AGG_CODE_AGG_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pAggFuncs);
        break;
      case PHY_AGG_CODE_MERGE_DATA_BLOCK:
        code = tlvDecodeBool(pTlv, &pNode->mergeDataBlock);
        break;
      case PHY_AGG_CODE_GROUP_KEY_OPTIMIZE:
        code = tlvDecodeBool(pTlv, &pNode->groupKeyOptimized);
        break;
      case PHY_AGG_CODE_HAS_COUNT_LIKE_FUNCS:
        code = tlvDecodeBool(pTlv, &pNode->hasCountLikeFunc);
        break;
      case PHY_AGG_CODE_HAS_MIXED_DISTINCT:
        code = tlvDecodeBool(pTlv, &pNode->hasMixedDistinct);
        break;
      case PHY_AGG_CODE_NUM_DISTINCT_FUNCS:
        code = tlvDecodeI32(pTlv, &pNode->numDistinctFuncs);
        break;
      case PHY_AGG_CODE_PARTIAL_AGG:
        code = tlvDecodeBool(pTlv, &pNode->partialAgg);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_EXCHANGE_CODE_BASE_NODE = 1,
  PHY_EXCHANGE_CODE_SRC_START_GROUP_ID,
  PHY_EXCHANGE_CODE_SRC_END_GROUP_ID,
  PHY_EXCHANGE_CODE_CHILDREN_VGIDS,
  PHY_EXCHANGE_CODE_SINGLE_CHANNEL,
  PHY_EXCHANGE_CODE_SRC_ENDPOINTS,
  PHY_EXCHANGE_CODE_SEQ_RECV_DATA,
  PHY_EXCHANGE_CODE_DYN_TBNAME,
  PHY_EXCHANGE_CODE_SINGLE_SOURCE,
  PHY_EXCHANGE_CODE_FAST_INTERVAL,
  PHY_EXCHANGE_CODE_LOCAL_BLOCK_EXCHANGE,
  // Parallel-contract fields are appended so the tags 3.0 already uses keep their values.
  PHY_EXCHANGE_CODE_PARA_CONTRACT_ENABLED,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_FORCE,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_INPUT_TYPE,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_INPUT_METHOD,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_MAX_COUNT,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_ALLOW_ADJUST,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_OUTPUT_MODE,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_FETCH_MODE,
  PHY_EXCHANGE_CODE_OUTPUT_SHARD_REQUIRED,
  PHY_EXCHANGE_CODE_OUTPUT_SHARD_KEEP_INPUT,
  PHY_EXCHANGE_CODE_OUTPUT_SHARD_STATIC_ROUTE,
  PHY_EXCHANGE_CODE_DYNAMIC_ADJUST_ALLOWED,
  PHY_EXCHANGE_CODE_FETCH_CONCURRENT,
  PHY_EXCHANGE_CODE_FETCH_ORDERED,
  PHY_EXCHANGE_CODE_PARA_CONTRACT_FORCE_DOWNSTREAM_SAME_NODE,
  PHY_EXCHANGE_CODE_BROADCAST_SOURCES,
};

static int32_t physiExchangeNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SExchangePhysiNode* pNode = (const SExchangePhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_EXCHANGE_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EXCHANGE_CODE_SRC_START_GROUP_ID, pNode->srcStartGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EXCHANGE_CODE_SRC_END_GROUP_ID, pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->childrenVgIds) {
    code = tlvEncodeObj(pEncoder, PHY_EXCHANGE_CODE_CHILDREN_VGIDS, SArrayToMsg, pNode->childrenVgIds);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_SINGLE_CHANNEL, pNode->grpSingleChannel);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EXCHANGE_CODE_SRC_ENDPOINTS, nodeListToMsg, pNode->pSrcEndPoints);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_SEQ_RECV_DATA, pNode->seqRecvData);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_DYN_TBNAME, pNode->dynTbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_SINGLE_SOURCE, pNode->singleSrc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_FAST_INTERVAL, pNode->fastInterval);
  }
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_ENABLED,
                                                        pNode->paraContract.para.enabled);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_FORCE,
                                                        pNode->paraContract.para.force);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeEnum(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_INPUT_TYPE,
                                                        pNode->paraContract.para.inputType);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeEnum(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_INPUT_METHOD,
                                                        pNode->paraContract.para.inputMethod);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_MAX_COUNT,
                                                       pNode->paraContract.para.maxParaCount);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_ALLOW_ADJUST,
                                                        pNode->paraContract.para.allowAdjust);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder,
                                                        PHY_EXCHANGE_CODE_PARA_CONTRACT_FORCE_DOWNSTREAM_SAME_NODE,
                                                        pNode->paraContract.para.forceDownstreamSameNode);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeEnum(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_OUTPUT_MODE,
                                                        pNode->paraContract.para.outputMode);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeEnum(pEncoder, PHY_EXCHANGE_CODE_PARA_CONTRACT_FETCH_MODE,
                                                        pNode->paraContract.para.fetchMode);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_OUTPUT_SHARD_REQUIRED,
                                                        pNode->paraContract.outputShardRequired);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_OUTPUT_SHARD_KEEP_INPUT,
                                                        pNode->paraContract.outputShardCanKeepInput);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_OUTPUT_SHARD_STATIC_ROUTE,
                                                        pNode->paraContract.outputShardCanStaticRoute);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_DYNAMIC_ADJUST_ALLOWED,
                                                        pNode->paraContract.dynamicAdjustAllowed);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_FETCH_CONCURRENT,
                                                        pNode->paraContract.exchangeFetchConcurrent);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_FETCH_ORDERED,
                                                        pNode->paraContract.exchangeFetchOrdered);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_LOCAL_BLOCK_EXCHANGE, pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->broadcastSources) {
    code = tlvEncodeBool(pEncoder, PHY_EXCHANGE_CODE_BROADCAST_SOURCES, true);
  }

  return code;
}

static int32_t msgToPhysiExchangeNode(STlvDecoder* pDecoder, void* pObj) {
  SExchangePhysiNode* pNode = (SExchangePhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_EXCHANGE_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_EXCHANGE_CODE_SRC_START_GROUP_ID:
        code = tlvDecodeI32(pTlv, &pNode->srcStartGroupId);
        break;
      case PHY_EXCHANGE_CODE_SRC_END_GROUP_ID:
        code = tlvDecodeI32(pTlv, &pNode->srcEndGroupId);
        break;
      case PHY_EXCHANGE_CODE_CHILDREN_VGIDS:
        code = msgToSArray(pTlv, (void**)&pNode->childrenVgIds);
        break;
      case PHY_EXCHANGE_CODE_SINGLE_CHANNEL:
        code = tlvDecodeBool(pTlv, &pNode->grpSingleChannel);
        break;
      case PHY_EXCHANGE_CODE_SRC_ENDPOINTS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pSrcEndPoints);
        break;
      case PHY_EXCHANGE_CODE_SEQ_RECV_DATA:
        code = tlvDecodeBool(pTlv, &pNode->seqRecvData);
        break;
      case PHY_EXCHANGE_CODE_DYN_TBNAME:
        code = tlvDecodeBool(pTlv, &pNode->dynTbname);
        break;
      case PHY_EXCHANGE_CODE_SINGLE_SOURCE:
        code = tlvDecodeBool(pTlv, &pNode->singleSrc);
        break;
      case PHY_EXCHANGE_CODE_FAST_INTERVAL:
        code = tlvDecodeBool(pTlv, &pNode->fastInterval);
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_ENABLED:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.para.enabled);
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_FORCE:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.para.force);
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_INPUT_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->paraContract.para.inputType, sizeof(pNode->paraContract.para.inputType));
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_INPUT_METHOD:
        code = tlvDecodeEnum(pTlv, &pNode->paraContract.para.inputMethod, sizeof(pNode->paraContract.para.inputMethod));
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_MAX_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->paraContract.para.maxParaCount);
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_ALLOW_ADJUST:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.para.allowAdjust);
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_FORCE_DOWNSTREAM_SAME_NODE:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.para.forceDownstreamSameNode);
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_OUTPUT_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->paraContract.para.outputMode, sizeof(pNode->paraContract.para.outputMode));
        break;
      case PHY_EXCHANGE_CODE_PARA_CONTRACT_FETCH_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->paraContract.para.fetchMode, sizeof(pNode->paraContract.para.fetchMode));
        break;
      case PHY_EXCHANGE_CODE_OUTPUT_SHARD_REQUIRED:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.outputShardRequired);
        break;
      case PHY_EXCHANGE_CODE_OUTPUT_SHARD_KEEP_INPUT:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.outputShardCanKeepInput);
        break;
      case PHY_EXCHANGE_CODE_OUTPUT_SHARD_STATIC_ROUTE:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.outputShardCanStaticRoute);
        break;
      case PHY_EXCHANGE_CODE_DYNAMIC_ADJUST_ALLOWED:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.dynamicAdjustAllowed);
        break;
      case PHY_EXCHANGE_CODE_FETCH_CONCURRENT:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.exchangeFetchConcurrent);
        break;
      case PHY_EXCHANGE_CODE_FETCH_ORDERED:
        code = tlvDecodeBool(pTlv, &pNode->paraContract.exchangeFetchOrdered);
        break;
      case PHY_EXCHANGE_CODE_LOCAL_BLOCK_EXCHANGE:
        code = tlvDecodeBool(pTlv, &pNode->localBlockExchange);
        break;
      case PHY_EXCHANGE_CODE_BROADCAST_SOURCES:
        code = tlvDecodeBool(pTlv, &pNode->broadcastSources);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_MERGE_CODE_BASE_NODE = 1,
  PHY_MERGE_CODE_MERGE_KEYS,
  PHY_MERGE_CODE_TARGETS,
  PHY_MERGE_CODE_NUM_OF_CHANNELS,
  PHY_MERGE_CODE_SRC_GROUP_ID,
  PHY_MERGE_CODE_GROUP_SORT,
  PHY_MERGE_CODE_IGNORE_GROUP_ID,
  PHY_MERGE_CODE_INPUT_WITH_GROUP_ID,
  PHY_MERGE_CODE_TYPE,
  PHY_MERGE_CODE_OUTER_GROUP_PHASE_MODE,
  PHY_MERGE_CODE_SRC_END_GROUP_ID,
  PHY_MERGE_CODE_LOCAL_BLOCK_EXCHANGE,
};

static int32_t physiMergeNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SMergePhysiNode* pNode = (const SMergePhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_MERGE_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_MERGE_CODE_MERGE_KEYS, nodeListToMsg, pNode->pMergeKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_MERGE_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_MERGE_CODE_NUM_OF_CHANNELS, pNode->numOfChannels);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_MERGE_CODE_SRC_GROUP_ID, pNode->srcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_MERGE_CODE_GROUP_SORT, pNode->groupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_MERGE_CODE_IGNORE_GROUP_ID, pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_MERGE_CODE_INPUT_WITH_GROUP_ID, pNode->inputWithGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_MERGE_CODE_TYPE, pNode->type);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder,
                         PHY_MERGE_CODE_OUTER_GROUP_PHASE_MODE,
                         pNode->outerGroupPhaseMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_MERGE_CODE_SRC_END_GROUP_ID, pNode->srcEndGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_MERGE_CODE_LOCAL_BLOCK_EXCHANGE, pNode->localBlockExchange);
  }

  return code;
}

static int32_t msgToPhysiMergeNode(STlvDecoder* pDecoder, void* pObj) {
  SMergePhysiNode* pNode = (SMergePhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_MERGE_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_MERGE_CODE_MERGE_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pMergeKeys);
        break;
      case PHY_MERGE_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_MERGE_CODE_NUM_OF_CHANNELS:
        code = tlvDecodeI32(pTlv, &pNode->numOfChannels);
        break;
      case PHY_MERGE_CODE_SRC_GROUP_ID:
        code = tlvDecodeI32(pTlv, &pNode->srcGroupId);
        break;
      case PHY_MERGE_CODE_GROUP_SORT:
        code = tlvDecodeBool(pTlv, &pNode->groupSort);
        break;
      case PHY_MERGE_CODE_IGNORE_GROUP_ID:
        code = tlvDecodeBool(pTlv, &pNode->ignoreGroupId);
        break;
      case PHY_MERGE_CODE_INPUT_WITH_GROUP_ID:
        code = tlvDecodeBool(pTlv, &pNode->inputWithGroupId);
        break;
      case PHY_MERGE_CODE_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->type);
        break;
      case PHY_MERGE_CODE_OUTER_GROUP_PHASE_MODE:
        code = tlvDecodeBool(pTlv, &pNode->outerGroupPhaseMode);
        break;
      case PHY_MERGE_CODE_SRC_END_GROUP_ID:
        code = tlvDecodeI32(pTlv, &pNode->srcEndGroupId);
        break;
      case PHY_MERGE_CODE_LOCAL_BLOCK_EXCHANGE:
        code = tlvDecodeBool(pTlv, &pNode->localBlockExchange);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_SORT_CODE_BASE_NODE = 1,
  PHY_SORT_CODE_EXPR,
  PHY_SORT_CODE_SORT_KEYS,
  PHY_SORT_CODE_TARGETS,
  PHY_SORT_CODE_CALC_GROUPID,
  PHY_SORT_CODE_EXCLUDE_PK_COL,
  PHY_SORT_CODE_NUM_OF_GROUP_KEYS,
  PHY_SORT_CODE_INPUT_ORDERED_BY_SORT_KEYS
};

static int32_t physiSortNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSortPhysiNode* pNode = (const SSortPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_SORT_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_CODE_EXPR, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_CODE_SORT_KEYS, nodeListToMsg, pNode->pSortKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_SORT_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SORT_CODE_CALC_GROUPID, pNode->calcGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SORT_CODE_EXCLUDE_PK_COL, pNode->excludePkCol);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SORT_CODE_NUM_OF_GROUP_KEYS, pNode->numOfGroupKeys);
  }
  // Only publish the flag when it is set: an absent field decodes to false, and
  // omitting it keeps every existing plan (and its golden message/JSON) byte
  // identical for the common unproven case.
  if (TSDB_CODE_SUCCESS == code && pNode->inputOrderedBySortKeys) {
    code = tlvEncodeBool(pEncoder, PHY_SORT_CODE_INPUT_ORDERED_BY_SORT_KEYS, pNode->inputOrderedBySortKeys);
  }

  return code;
}

static int32_t msgToPhysiSortNode(STlvDecoder* pDecoder, void* pObj) {
  SSortPhysiNode* pNode = (SSortPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_SORT_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_SORT_CODE_EXPR:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_SORT_CODE_SORT_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pSortKeys);
        break;
      case PHY_SORT_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_SORT_CODE_CALC_GROUPID:
        code = tlvDecodeBool(pTlv, &pNode->calcGroupId);
        break;
      case PHY_SORT_CODE_EXCLUDE_PK_COL:
        code = tlvDecodeBool(pTlv, &pNode->excludePkCol);
        break;
      case PHY_SORT_CODE_NUM_OF_GROUP_KEYS:
        code = tlvDecodeI32(pTlv, &pNode->numOfGroupKeys);
        break;
      case PHY_SORT_CODE_INPUT_ORDERED_BY_SORT_KEYS:
        code = tlvDecodeBool(pTlv, &pNode->inputOrderedBySortKeys);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_WINDOW_FUNC_CODE_BASE_NODE = 1,
  PHY_WINDOW_FUNC_CODE_PARTITION_KEYS,
  PHY_WINDOW_FUNC_CODE_ORDER_KEYS,
  PHY_WINDOW_FUNC_CODE_FUNCS,
  PHY_WINDOW_FUNC_CODE_FRAME,
  PHY_WINDOW_FUNC_CODE_EXPRS,
  PHY_WINDOW_FUNC_CODE_VALUE_PARTITION_KEYS,
};

static int32_t physiWindowFuncNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SWindowFuncPhysiNode* pNode = (const SWindowFuncPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_WINDOW_FUNC_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_FUNC_CODE_EXPRS, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_FUNC_CODE_PARTITION_KEYS, nodeListToMsg, pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_FUNC_CODE_ORDER_KEYS, nodeListToMsg, pNode->pOrderKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_FUNC_CODE_FUNCS, nodeListToMsg, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_FUNC_CODE_FRAME, nodeToMsg, pNode->pFrame);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->numValuePartitionKeys) {
    code = tlvEncodeI32(pEncoder, PHY_WINDOW_FUNC_CODE_VALUE_PARTITION_KEYS, pNode->numValuePartitionKeys);
  }

  return code;
}

static int32_t msgToPhysiWindowFuncNode(STlvDecoder* pDecoder, void* pObj) {
  SWindowFuncPhysiNode* pNode = (SWindowFuncPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_WINDOW_FUNC_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_WINDOW_FUNC_CODE_EXPRS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_WINDOW_FUNC_CODE_PARTITION_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pPartitionKeys);
        break;
      case PHY_WINDOW_FUNC_CODE_ORDER_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pOrderKeys);
        break;
      case PHY_WINDOW_FUNC_CODE_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFuncs);
        break;
      case PHY_WINDOW_FUNC_CODE_VALUE_PARTITION_KEYS:
        code = tlvDecodeI32(pTlv, &pNode->numValuePartitionKeys);
        break;
      case PHY_WINDOW_FUNC_CODE_FRAME:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pFrame);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_DISTINCT_FILTER_CODE_BASE_NODE = 1,
  PHY_DISTINCT_FILTER_CODE_EXPRS,
  PHY_DISTINCT_FILTER_CODE_TARGETS,
  PHY_DISTINCT_FILTER_CODE_SLOT_ID,
  PHY_DISTINCT_FILTER_CODE_COL_TYPE,
  PHY_DISTINCT_FILTER_CODE_COL_BYTES,
  PHY_DISTINCT_FILTER_CODE_NUM_GROUP_COLS,
  PHY_DISTINCT_FILTER_CODE_HAS_INTERVAL,
  PHY_DISTINCT_FILTER_CODE_TS_SLOT_ID,
  PHY_DISTINCT_FILTER_CODE_INTERVAL,
  PHY_DISTINCT_FILTER_CODE_OFFSET,
  PHY_DISTINCT_FILTER_CODE_SLIDING,
  PHY_DISTINCT_FILTER_CODE_INTERVAL_UNIT,
  PHY_DISTINCT_FILTER_CODE_SLIDING_UNIT,
  PHY_DISTINCT_FILTER_CODE_PRECISION,
  PHY_DISTINCT_FILTER_CODE_FIRST_DAY_OF_WEEK,
  PHY_DISTINCT_FILTER_CODE_TIMEZONE_NAME,
};

static int32_t physiDistinctFilterNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDistinctFilterPhysiNode* pNode = (const SDistinctFilterPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_DISTINCT_FILTER_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_DISTINCT_FILTER_CODE_EXPRS, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_DISTINCT_FILTER_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI16(pEncoder, PHY_DISTINCT_FILTER_CODE_SLOT_ID, pNode->distinctColSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_DISTINCT_FILTER_CODE_COL_TYPE, pNode->colType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_DISTINCT_FILTER_CODE_COL_BYTES, pNode->colBytes);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI16(pEncoder, PHY_DISTINCT_FILTER_CODE_NUM_GROUP_COLS, pNode->numGroupCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_DISTINCT_FILTER_CODE_HAS_INTERVAL, pNode->hasInterval);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->hasInterval) {
    code = tlvEncodeI16(pEncoder, PHY_DISTINCT_FILTER_CODE_TS_SLOT_ID, pNode->tsSlotId);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, PHY_DISTINCT_FILTER_CODE_INTERVAL, pNode->interval);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, PHY_DISTINCT_FILTER_CODE_OFFSET, pNode->offset);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, PHY_DISTINCT_FILTER_CODE_SLIDING, pNode->sliding);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI8(pEncoder, PHY_DISTINCT_FILTER_CODE_INTERVAL_UNIT, pNode->intervalUnit);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI8(pEncoder, PHY_DISTINCT_FILTER_CODE_SLIDING_UNIT, pNode->slidingUnit);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI8(pEncoder, PHY_DISTINCT_FILTER_CODE_PRECISION, pNode->precision);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI8(pEncoder, PHY_DISTINCT_FILTER_CODE_FIRST_DAY_OF_WEEK, pNode->firstDayOfWeek);
    if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
      code = tlvEncodeCStr(pEncoder, PHY_DISTINCT_FILTER_CODE_TIMEZONE_NAME, pNode->timezoneName);
    }
  }

  return code;
}

static int32_t msgToPhysiDistinctFilterNode(STlvDecoder* pDecoder, void* pObj) {
  SDistinctFilterPhysiNode* pNode = (SDistinctFilterPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_DISTINCT_FILTER_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_DISTINCT_FILTER_CODE_EXPRS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_DISTINCT_FILTER_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_DISTINCT_FILTER_CODE_SLOT_ID:
        code = tlvDecodeI16(pTlv, &pNode->distinctColSlotId);
        break;
      case PHY_DISTINCT_FILTER_CODE_COL_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->colType);
        break;
      case PHY_DISTINCT_FILTER_CODE_COL_BYTES:
        code = tlvDecodeI32(pTlv, &pNode->colBytes);
        break;
      case PHY_DISTINCT_FILTER_CODE_NUM_GROUP_COLS:
        code = tlvDecodeI16(pTlv, &pNode->numGroupCols);
        break;
      case PHY_DISTINCT_FILTER_CODE_HAS_INTERVAL:
        code = tlvDecodeBool(pTlv, &pNode->hasInterval);
        break;
      case PHY_DISTINCT_FILTER_CODE_TS_SLOT_ID:
        code = tlvDecodeI16(pTlv, &pNode->tsSlotId);
        break;
      case PHY_DISTINCT_FILTER_CODE_INTERVAL:
        code = tlvDecodeI64(pTlv, &pNode->interval);
        break;
      case PHY_DISTINCT_FILTER_CODE_OFFSET:
        code = tlvDecodeI64(pTlv, &pNode->offset);
        break;
      case PHY_DISTINCT_FILTER_CODE_SLIDING:
        code = tlvDecodeI64(pTlv, &pNode->sliding);
        break;
      case PHY_DISTINCT_FILTER_CODE_INTERVAL_UNIT:
        code = tlvDecodeI8(pTlv, &pNode->intervalUnit);
        break;
      case PHY_DISTINCT_FILTER_CODE_SLIDING_UNIT:
        code = tlvDecodeI8(pTlv, &pNode->slidingUnit);
        break;
      case PHY_DISTINCT_FILTER_CODE_PRECISION:
        code = tlvDecodeI8(pTlv, &pNode->precision);
        break;
      case PHY_DISTINCT_FILTER_CODE_FIRST_DAY_OF_WEEK:
        code = tlvDecodeI8(pTlv, &pNode->firstDayOfWeek);
        break;
      case PHY_DISTINCT_FILTER_CODE_TIMEZONE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->timezoneName, sizeof(pNode->timezoneName));
        if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
          char tzBuf[TD_TIMEZONE_LEN] = {0};
          tstrncpy(tzBuf, pNode->timezoneName, sizeof(tzBuf));
          pNode->timezoneName[0] = '\0';
          code = nodesDecodeTimezoneName(tzBuf, pNode->timezoneName, sizeof(pNode->timezoneName), &pNode->timezone,
                                         &pNode->ownsTimezone);
        }
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_WINDOW_CODE_BASE_NODE = 1,
  PHY_WINDOW_CODE_EXPR,
  PHY_WINDOW_CODE_FUNCS,
  PHY_WINDOW_CODE_TS_PK,
  PHY_WINDOW_CODE_TS_END,
  PHY_WINDOW_CODE_TRIGGER_TYPE,
  PHY_WINDOW_CODE_WATERMARK,
  PHY_WINDOW_CODE_DELETE_MARK,
  PHY_WINDOW_CODE_IG_EXPIRED,
  PHY_WINDOW_CODE_INDEF_ROWS_FUNC,
  PHY_WINDOW_CODE_INPUT_TS_ORDER,
  PHY_WINDOW_CODE_OUTPUT_TS_ORDER,
  PHY_WINDOW_CODE_MERGE_DATA_BLOCK,
  PHY_WINDOW_CODE_PROJS,
  PHY_WINDOW_CODE_PRESERVE_GROUP_ID,
};

static int32_t physiWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SWindowPhysiNode* pNode = (const SWindowPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_WINDOW_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_CODE_EXPR, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_CODE_FUNCS, nodeListToMsg, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_CODE_TS_PK, nodeToMsg, pNode->pTspk);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_CODE_TS_END, nodeToMsg, pNode->pTsEnd);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_WINDOW_CODE_TRIGGER_TYPE, pNode->unusedParam1);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_WINDOW_CODE_WATERMARK, pNode->unusedParam2);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_WINDOW_CODE_DELETE_MARK, pNode->unusedParam3);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_WINDOW_CODE_IG_EXPIRED, pNode->unusedParam4);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_WINDOW_CODE_MERGE_DATA_BLOCK, pNode->mergeDataBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_WINDOW_CODE_INDEF_ROWS_FUNC, pNode->indefRowsFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_WINDOW_CODE_PROJS, nodeListToMsg, pNode->pProjs);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->preserveGroupId) {
    code = tlvEncodeBool(pEncoder, PHY_WINDOW_CODE_PRESERVE_GROUP_ID, true);
  }

  return code;
}

static int32_t msgToPhysiWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SWindowPhysiNode* pNode = (SWindowPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_WINDOW_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_WINDOW_CODE_EXPR:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_WINDOW_CODE_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFuncs);
        break;
      case PHY_WINDOW_CODE_TS_PK:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTspk);
        break;
      case PHY_WINDOW_CODE_TS_END:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTsEnd);
        break;
      case PHY_WINDOW_CODE_TRIGGER_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->unusedParam1);
        break;
      case PHY_WINDOW_CODE_WATERMARK:
        code = tlvDecodeI64(pTlv, &pNode->unusedParam2);
        break;
      case PHY_WINDOW_CODE_DELETE_MARK:
        code = tlvDecodeI64(pTlv, &pNode->unusedParam3);
        break;
      case PHY_WINDOW_CODE_IG_EXPIRED:
        code = tlvDecodeI8(pTlv, &pNode->unusedParam4);
        break;
      case PHY_WINDOW_CODE_MERGE_DATA_BLOCK:
        code = tlvDecodeBool(pTlv, &pNode->mergeDataBlock);
        break;
      case PHY_WINDOW_CODE_PRESERVE_GROUP_ID:
        code = tlvDecodeBool(pTlv, &pNode->preserveGroupId);
        break;
      case PHY_WINDOW_CODE_INDEF_ROWS_FUNC:
        code = tlvDecodeI8(pTlv, &pNode->indefRowsFunc);
        break;
      case PHY_WINDOW_CODE_PROJS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pProjs);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { PHY_INTERVAL_CODE_WINDOW = 1, PHY_INTERVAL_CODE_INLINE_ATTRS, PHY_INTERVAL_CODE_TIME_RANGE, PHY_INTERVAL_CODE_TIMEZONE_NAME };

static int32_t physiIntervalNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SIntervalPhysiNode* pNode = (const SIntervalPhysiNode*)pObj;

  int32_t code = tlvEncodeValueI64(pEncoder, pNode->interval);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->firstDayOfWeek);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->fastInterval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->exInterval);
  }

  return code;
}

static int32_t physiIntervalNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SIntervalPhysiNode* pNode = (const SIntervalPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_INTERVAL_CODE_WINDOW, physiWindowNodeToMsg, &pNode->window);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INTERVAL_CODE_INLINE_ATTRS, physiIntervalNodeInlineToMsg, pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INTERVAL_CODE_TIME_RANGE, timeWindowToMsg, &pNode->timeRange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, PHY_INTERVAL_CODE_TIMEZONE_NAME, pNode->timezoneName);
  }

  return code;
}

static int32_t msgToPhysiIntervalNodeInline(STlvDecoder* pDecoder, void* pObj) {
  SIntervalPhysiNode* pNode = (SIntervalPhysiNode*)pObj;

  int32_t code = tlvDecodeValueI64(pDecoder, &pNode->interval);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueI8(pDecoder, &pNode->firstDayOfWeek);
  } else {
    pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueBool(pDecoder, &pNode->fastInterval);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueBool(pDecoder, &pNode->exInterval);
  }

  return code;
}

static int32_t msgToPhysiIntervalNode(STlvDecoder* pDecoder, void* pObj) {
  SIntervalPhysiNode* pNode = (SIntervalPhysiNode*)pObj;
  pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_INTERVAL_CODE_WINDOW:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiWindowNode, &pNode->window);
        break;
      case PHY_INTERVAL_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiIntervalNodeInline, pNode);
        break;
      case PHY_INTERVAL_CODE_TIME_RANGE:
        code = tlvDecodeObjFromTlv(pTlv, msgToTimeWindow, &pNode->timeRange);
        break;
      case PHY_INTERVAL_CODE_TIMEZONE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->timezoneName, sizeof(pNode->timezoneName));
        if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
          code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                                &pNode->timezone,
                                                &pNode->ownsTimezone);
        }
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_FILL_CODE_BASE_NODE = 1,
  PHY_FILL_CODE_MODE,
  PHY_FILL_CODE_FILL_EXPRS,
  PHY_FILL_CODE_NOT_FILL_EXPRS,
  PHY_FILL_CODE_WSTART,
  PHY_FILL_CODE_VALUES,
  PHY_FILL_CODE_INLINE_ATTRS,
  PHY_FILL_CODE_TIME_RANGE,
  PHY_FILL_CODE_TIMEZONE_NAME,
  PHY_FILL_CODE_INPUT_TS_ORDER,
  PHY_FILL_CODE_FILL_NULL_EXPRS,
  PHY_FILL_CODE_TIME_RANGE_EXPR,
  PHY_FILL_CODE_SURROUNDING_TIME,
  PHY_FILL_CODE_INDEF_ROWS_MODE,
};

static int32_t physiFillNodeInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SFillPhysiNode* pNode = (const SFillPhysiNode*)pObj;

  int32_t code = tlvEncodeValueI64(pEncoder, pNode->interval);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI64(pEncoder, pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI8(pEncoder, pNode->firstDayOfWeek);
  }

  return code;
}

static int32_t physiFillNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SFillPhysiNode* pNode = (const SFillPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_FILL_CODE_MODE, pNode->mode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_FILL_EXPRS, nodeListToMsg, pNode->pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_NOT_FILL_EXPRS, nodeListToMsg, pNode->pNotFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_WSTART, nodeToMsg, pNode->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_VALUES, nodeToMsg, pNode->pValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_INLINE_ATTRS, physiFillNodeInlineToMsg, pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_TIME_RANGE, timeWindowToMsg, &pNode->timeRange);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, PHY_FILL_CODE_TIMEZONE_NAME, pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_FILL_NULL_EXPRS, nodeListToMsg, pNode->pFillNullExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_TIME_RANGE_EXPR, nodeToMsg, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FILL_CODE_SURROUNDING_TIME, nodeToMsg,
                        pNode->pSurroundingTime);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_FILL_CODE_INDEF_ROWS_MODE, pNode->indefRowsMode);
  }
  return code;
}

static int32_t msgToPhysiFillNodeInline(STlvDecoder* pDecoder, void* pObj) {
  SFillPhysiNode* pNode = (SFillPhysiNode*)pObj;

  int32_t code = tlvDecodeValueI64(pDecoder, &pNode->interval);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->offset);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI64(pDecoder, &pNode->sliding);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI8(pDecoder, &pNode->slidingUnit);
  }
  if (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    code = tlvDecodeValueI8(pDecoder, &pNode->firstDayOfWeek);
  } else {
    pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;
  }

  return code;
}

static int32_t msgToPhysiFillNode(STlvDecoder* pDecoder, void* pObj) {
  SFillPhysiNode* pNode = (SFillPhysiNode*)pObj;
  pNode->firstDayOfWeek = tsDefaultFirstDayOfWeek;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_FILL_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_FILL_CODE_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->mode, sizeof(pNode->mode));
        break;
      case PHY_FILL_CODE_FILL_EXPRS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFillExprs);
        break;
      case PHY_FILL_CODE_NOT_FILL_EXPRS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pNotFillExprs);
        break;
      case PHY_FILL_CODE_WSTART:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pWStartTs);
        break;
      case PHY_FILL_CODE_VALUES:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pValues);
        break;
      case PHY_FILL_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiFillNodeInline, pNode);
        break;
      case PHY_FILL_CODE_TIME_RANGE:
        code = tlvDecodeObjFromTlv(pTlv, msgToTimeWindow, (void**)&pNode->timeRange);
        break;
      case PHY_FILL_CODE_TIMEZONE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->timezoneName, sizeof(pNode->timezoneName));
        if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
          code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                                &pNode->timezone,
                                                &pNode->ownsTimezone);
        }
        break;
      case PHY_FILL_CODE_FILL_NULL_EXPRS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFillNullExprs);
        break;
      case PHY_FILL_CODE_TIME_RANGE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTimeRange);
        break;
      case PHY_FILL_CODE_SURROUNDING_TIME:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pSurroundingTime);
        break;
      case PHY_FILL_CODE_INDEF_ROWS_MODE:
        code = tlvDecodeBool(pTlv, &pNode->indefRowsMode);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { PHY_SESSION_CODE_WINDOW = 1, PHY_SESSION_CODE_GAP };

static int32_t physiSessionWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSessionWinodwPhysiNode* pNode = (const SSessionWinodwPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_SESSION_CODE_WINDOW, physiWindowNodeToMsg, &pNode->window);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_SESSION_CODE_GAP, pNode->gap);
  }

  return code;
}

static int32_t msgToPhysiSessionWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SSessionWinodwPhysiNode* pNode = (SSessionWinodwPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_SESSION_CODE_WINDOW:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiWindowNode, &pNode->window);
        break;
      case PHY_SESSION_CODE_GAP:
        code = tlvDecodeI64(pTlv, &pNode->gap);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_EXT_CODE_WINDOW = 1,
  PHY_EXT_CODE_SKEY,
  PHY_EXT_CODE_EKEY,
  PHY_EXT_CODE_TIME_RANGE_EXPR,
  PHY_EXT_CODE_IS_SINGLE_TABLE,
  PHY_EXT_CODE_INPUT_HAS_ORDER,
  PHY_EXT_CODE_ORG_TABLE_UID,
  PHY_EXT_CODE_ORG_TABLE_VGID,
  PHY_EXT_CODE_NEED_GROUP_SORT,
  PHY_EXT_CODE_CALC_WITH_PARTITION,
  PHY_EXT_CODE_MATCH_PARTITION_BY,
  PHY_EXT_CODE_EXT_WIN_SPLIT,
  PHY_EXT_CODE_FILL_MODE,
  PHY_EXT_CODE_FILL_EXPRS,
  PHY_EXT_CODE_FILL_VALUES,
  PHY_EXT_CODE_SUB_QUERY,
  PHY_EXT_CODE_INPUT_MODE,
  PHY_EXT_CODE_WINDOW_CONDITIONS,
  PHY_EXT_CODE_BROADCAST_INPUT_REUSABLE,
  PHY_EXT_CODE_BROADCAST_READER_BATCH = 20,
  PHY_EXT_CODE_TIME_RANGE_PUSHDOWN_TARGET = 21,
  PHY_EXT_CODE_ROW_START = 22,
  PHY_EXT_CODE_ROW_COUNT
};

static int32_t physiExternalWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SExternalWindowPhysiNode* pNode = (const SExternalWindowPhysiNode*)pObj;
  int32_t code = tlvEncodeObj(pEncoder, PHY_EXT_CODE_WINDOW, physiWindowNodeToMsg, &pNode->window);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_EXT_CODE_SKEY, pNode->timeRange.skey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_EXT_CODE_EKEY, pNode->timeRange.ekey);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EXT_CODE_TIME_RANGE_EXPR, nodeToMsg, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_IS_SINGLE_TABLE, pNode->isSingleTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_INPUT_HAS_ORDER, pNode->inputHasOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_EXT_CODE_ORG_TABLE_UID, pNode->orgTableUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EXT_CODE_ORG_TABLE_VGID, pNode->orgTableVgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_NEED_GROUP_SORT, pNode->needGroupSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_CALC_WITH_PARTITION, pNode->calcWithPartition);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_MATCH_PARTITION_BY, pNode->matchPartitionBy);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_EXT_WIN_SPLIT, pNode->extWinSplit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_EXT_CODE_FILL_MODE, pNode->extFill.mode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EXT_CODE_FILL_EXPRS, nodeListToMsg, pNode->extFill.pFillExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EXT_CODE_FILL_VALUES, nodeToMsg, pNode->extFill.pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EXT_CODE_SUB_QUERY, nodeToMsg, pNode->pSubquery);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_EXT_CODE_INPUT_MODE, pNode->extWinInputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EXT_CODE_WINDOW_CONDITIONS, nodeToMsg, pNode->pWindowConditions);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_BROADCAST_INPUT_REUSABLE, pNode->broadcastInputReusable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_EXT_CODE_BROADCAST_READER_BATCH, pNode->broadcastReaderBatch);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timeRangePushDownTarget != 0) {
    code = tlvEncodeI32(pEncoder, PHY_EXT_CODE_TIME_RANGE_PUSHDOWN_TARGET, pNode->timeRangePushDownTarget);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->extWinRowCount > 0) {
    code = tlvEncodeI64(pEncoder, PHY_EXT_CODE_ROW_START, pNode->extWinRowStart);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, PHY_EXT_CODE_ROW_COUNT, pNode->extWinRowCount);
  }
  return code;
}

static int32_t msgToPhysiExternalWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SExternalWindowPhysiNode* pNode = (SExternalWindowPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_EXT_CODE_WINDOW:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiWindowNode, &pNode->window);
        break;
      case PHY_EXT_CODE_SKEY:
        code = tlvDecodeI64(pTlv, &pNode->timeRange.skey);
        break;
      case PHY_EXT_CODE_EKEY:
        code = tlvDecodeI64(pTlv, &pNode->timeRange.ekey);
        break;
      case PHY_EXT_CODE_TIME_RANGE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTimeRange);
        break;
      case PHY_EXT_CODE_IS_SINGLE_TABLE:
        code = tlvDecodeBool(pTlv, &pNode->isSingleTable);
        break;
      case PHY_EXT_CODE_INPUT_HAS_ORDER:
        code = tlvDecodeBool(pTlv, &pNode->inputHasOrder);
        break;
      case PHY_EXT_CODE_ORG_TABLE_UID:
        code = tlvDecodeI64(pTlv, &pNode->orgTableUid);
        break;
      case PHY_EXT_CODE_ORG_TABLE_VGID:
        code = tlvDecodeI32(pTlv, &pNode->orgTableVgId);
        break;
      case PHY_EXT_CODE_NEED_GROUP_SORT:
        code = tlvDecodeBool(pTlv, &pNode->needGroupSort);
        break;
      case PHY_EXT_CODE_CALC_WITH_PARTITION:
        code = tlvDecodeBool(pTlv, &pNode->calcWithPartition);
        break;
      case PHY_EXT_CODE_MATCH_PARTITION_BY:
        code = tlvDecodeBool(pTlv, &pNode->matchPartitionBy);
        break;
      case PHY_EXT_CODE_EXT_WIN_SPLIT:
        code = tlvDecodeBool(pTlv, &pNode->extWinSplit);
        break;
      case PHY_EXT_CODE_FILL_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->extFill.mode, sizeof(pNode->extFill.mode));
        break;
      case PHY_EXT_CODE_FILL_EXPRS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->extFill.pFillExprs);
        break;
      case PHY_EXT_CODE_FILL_VALUES:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->extFill.pFillValues);
        break;
      case PHY_EXT_CODE_SUB_QUERY:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pSubquery);
        break;
      case PHY_EXT_CODE_INPUT_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->extWinInputMode, sizeof(pNode->extWinInputMode));
        break;
      case PHY_EXT_CODE_WINDOW_CONDITIONS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pWindowConditions);
        break;
      case PHY_EXT_CODE_BROADCAST_INPUT_REUSABLE:
        code = tlvDecodeBool(pTlv, &pNode->broadcastInputReusable);
        break;
      case PHY_EXT_CODE_TIME_RANGE_PUSHDOWN_TARGET:
        code = tlvDecodeI32(pTlv, &pNode->timeRangePushDownTarget);
        break;
      case PHY_EXT_CODE_BROADCAST_READER_BATCH:
        code = tlvDecodeBool(pTlv, &pNode->broadcastReaderBatch);
        break;
      case PHY_EXT_CODE_ROW_START:
        code = tlvDecodeI64(pTlv, &pNode->extWinRowStart);
        break;
      case PHY_EXT_CODE_ROW_COUNT:
        code = tlvDecodeI64(pTlv, &pNode->extWinRowCount);
        break;
      default:
        break;
    }
  }
  return code;
}

enum { PHY_STATE_CODE_WINDOW = 1, PHY_STATE_CODE_KEY, PHY_STATE_CODE_TRUE_FOR_DURATION, PHY_STATE_CODE_EXTEND_OPTION,
       PHY_STATE_CODE_TRUE_FOR_TYPE, PHY_STATE_CODE_TRUE_FOR_COUNT, PHY_STATE_CODE_START_TRUE_FOR_TYPE,
       PHY_STATE_CODE_START_TRUE_FOR_COUNT, PHY_STATE_CODE_START_TRUE_FOR_DURATION, PHY_STATE_CODE_END_TRUE_FOR_TYPE,
       PHY_STATE_CODE_END_TRUE_FOR_COUNT, PHY_STATE_CODE_END_TRUE_FOR_DURATION, PHY_STATE_CODE_ZEROTHS };

static int32_t physiStateWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SStateWindowPhysiNode* pNode = (const SStateWindowPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_STATE_CODE_WINDOW, physiWindowNodeToMsg, &pNode->window);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_STATE_CODE_KEY, nodeListToMsg, pNode->pStateKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_STATE_CODE_ZEROTHS, nodeListToMsg, pNode->pStateZeroths);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_STATE_CODE_TRUE_FOR_TYPE, pNode->trueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_STATE_CODE_TRUE_FOR_COUNT, pNode->trueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_STATE_CODE_TRUE_FOR_DURATION, pNode->trueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_STATE_CODE_EXTEND_OPTION, pNode->extendOption);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_STATE_CODE_START_TRUE_FOR_TYPE, pNode->startTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_STATE_CODE_START_TRUE_FOR_COUNT, pNode->startTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_STATE_CODE_START_TRUE_FOR_DURATION, pNode->startTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_STATE_CODE_END_TRUE_FOR_TYPE, pNode->endTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_STATE_CODE_END_TRUE_FOR_COUNT, pNode->endTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_STATE_CODE_END_TRUE_FOR_DURATION, pNode->endTrueForDuration);
  }

  return code;
}

static int32_t msgToPhysiStateWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SStateWindowPhysiNode* pNode = (SStateWindowPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_STATE_CODE_WINDOW:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiWindowNode, &pNode->window);
        break;
      case PHY_STATE_CODE_KEY:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pStateKeys);
        break;
      case PHY_STATE_CODE_ZEROTHS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pStateZeroths);
        break;
      case PHY_STATE_CODE_TRUE_FOR_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->trueForType);
        break;
      case PHY_STATE_CODE_TRUE_FOR_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->trueForCount);
        break;
      case PHY_STATE_CODE_TRUE_FOR_DURATION:
        code = tlvDecodeI64(pTlv, &pNode->trueForDuration);
        break;
      case PHY_STATE_CODE_EXTEND_OPTION:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->extendOption);
        break;
      case PHY_STATE_CODE_START_TRUE_FOR_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->startTrueForType);
        break;
      case PHY_STATE_CODE_START_TRUE_FOR_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->startTrueForCount);
        break;
      case PHY_STATE_CODE_START_TRUE_FOR_DURATION:
        code = tlvDecodeI64(pTlv, &pNode->startTrueForDuration);
        break;
      case PHY_STATE_CODE_END_TRUE_FOR_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->endTrueForType);
        break;
      case PHY_STATE_CODE_END_TRUE_FOR_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->endTrueForCount);
        break;
      case PHY_STATE_CODE_END_TRUE_FOR_DURATION:
        code = tlvDecodeI64(pTlv, &pNode->endTrueForDuration);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { PHY_EVENT_CODE_WINDOW = 1, PHY_EVENT_CODE_START_COND, PHY_EVENT_CODE_END_COND, PHY_EVENT_CODE_TRUE_FOR_DURATION, PHY_EVENT_CODE_TRUE_FOR_TYPE, PHY_EVENT_CODE_TRUE_FOR_COUNT,
       PHY_EVENT_CODE_START_TRUE_FOR_TYPE, PHY_EVENT_CODE_START_TRUE_FOR_COUNT, PHY_EVENT_CODE_START_TRUE_FOR_DURATION,
       PHY_EVENT_CODE_END_TRUE_FOR_TYPE, PHY_EVENT_CODE_END_TRUE_FOR_COUNT, PHY_EVENT_CODE_END_TRUE_FOR_DURATION };

static int32_t physiEventWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SEventWinodwPhysiNode* pNode = (const SEventWinodwPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_EVENT_CODE_WINDOW, physiWindowNodeToMsg, &pNode->window);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EVENT_CODE_START_COND, nodeToMsg, pNode->pStartCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_EVENT_CODE_END_COND, nodeToMsg, pNode->pEndCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EVENT_CODE_TRUE_FOR_TYPE, pNode->trueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EVENT_CODE_TRUE_FOR_COUNT, pNode->trueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_EVENT_CODE_TRUE_FOR_DURATION, pNode->trueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EVENT_CODE_START_TRUE_FOR_TYPE, pNode->startTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EVENT_CODE_START_TRUE_FOR_COUNT, pNode->startTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_EVENT_CODE_START_TRUE_FOR_DURATION, pNode->startTrueForDuration);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EVENT_CODE_END_TRUE_FOR_TYPE, pNode->endTrueForType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_EVENT_CODE_END_TRUE_FOR_COUNT, pNode->endTrueForCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_EVENT_CODE_END_TRUE_FOR_DURATION, pNode->endTrueForDuration);
  }

  return code;
}

static int32_t msgToPhysiEventWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SEventWinodwPhysiNode* pNode = (SEventWinodwPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_EVENT_CODE_WINDOW:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiWindowNode, &pNode->window);
        break;
      case PHY_EVENT_CODE_START_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pStartCond);
        break;
      case PHY_EVENT_CODE_END_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pEndCond);
        break;
      case PHY_EVENT_CODE_TRUE_FOR_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t *)&pNode->trueForType);
        break;
      case PHY_EVENT_CODE_TRUE_FOR_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->trueForCount);
        break;
      case PHY_EVENT_CODE_TRUE_FOR_DURATION:
        code = tlvDecodeI64(pTlv, &pNode->trueForDuration);
        break;
      case PHY_EVENT_CODE_START_TRUE_FOR_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->startTrueForType);
        break;
      case PHY_EVENT_CODE_START_TRUE_FOR_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->startTrueForCount);
        break;
      case PHY_EVENT_CODE_START_TRUE_FOR_DURATION:
        code = tlvDecodeI64(pTlv, &pNode->startTrueForDuration);
        break;
      case PHY_EVENT_CODE_END_TRUE_FOR_TYPE:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->endTrueForType);
        break;
      case PHY_EVENT_CODE_END_TRUE_FOR_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->endTrueForCount);
        break;
      case PHY_EVENT_CODE_END_TRUE_FOR_DURATION:
        code = tlvDecodeI64(pTlv, &pNode->endTrueForDuration);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { PHY_COUNT_CODE_WINDOW = 1, PHY_COUNT_CODE_WINDOW_COUNT, PHY_COUNT_CODE_WINDOW_SLIDING };

static int32_t physiCountWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SCountWindowPhysiNode* pNode = (const SCountWindowPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_COUNT_CODE_WINDOW, physiWindowNodeToMsg, &pNode->window);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_COUNT_CODE_WINDOW_COUNT, pNode->windowCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_COUNT_CODE_WINDOW_SLIDING, pNode->windowSliding);
  }

  return code;
}

static int32_t msgToPhysiCountWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SCountWindowPhysiNode* pNode = (SCountWindowPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_COUNT_CODE_WINDOW:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiWindowNode, &pNode->window);
        break;
      case PHY_COUNT_CODE_WINDOW_COUNT:
        code = tlvDecodeI64(pTlv, &pNode->windowCount);
        break;
      case PHY_COUNT_CODE_WINDOW_SLIDING:
        code = tlvDecodeI64(pTlv, &pNode->windowSliding);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_ROWSET_SOURCE_CODE_BASE_NODE = 1,
  PHY_ROWSET_SOURCE_CODE_COL_COUNT,
  PHY_ROWSET_SOURCE_CODE_NUM_BLOCKS,
  PHY_ROWSET_SOURCE_CODE_TOTAL_ROWS,
  PHY_ROWSET_SOURCE_CODE_HAS_PRIMARY_TS,
  PHY_ROWSET_SOURCE_CODE_IS_SORTED_BY_TS,
  PHY_ROWSET_SOURCE_CODE_PRIMARY_TS_SLOT,
  PHY_ROWSET_SOURCE_CODE_BLOCK_BUF_LEN,
  PHY_ROWSET_SOURCE_CODE_BLOCK_BUF,
};

static int32_t physiRowsetSourceNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SRowsetSourcePhysiNode* pNode = (const SRowsetSourcePhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_ROWSET_SOURCE_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_ROWSET_SOURCE_CODE_COL_COUNT, pNode->colCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_ROWSET_SOURCE_CODE_NUM_BLOCKS, pNode->numBlocks);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_ROWSET_SOURCE_CODE_TOTAL_ROWS, pNode->totalRows);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_ROWSET_SOURCE_CODE_HAS_PRIMARY_TS, pNode->hasPrimaryTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_ROWSET_SOURCE_CODE_IS_SORTED_BY_TS, pNode->isSortedByTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI16(pEncoder, PHY_ROWSET_SOURCE_CODE_PRIMARY_TS_SLOT, pNode->primaryTsSlot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_ROWSET_SOURCE_CODE_BLOCK_BUF_LEN, pNode->blockBufLen);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pBlockBuf != NULL && pNode->blockBufLen > 0) {
    code = tlvEncodeBinary(pEncoder, PHY_ROWSET_SOURCE_CODE_BLOCK_BUF, pNode->pBlockBuf, pNode->blockBufLen);
  }
  return code;
}

static int32_t msgToPhysiRowsetSourceNode(STlvDecoder* pDecoder, void* pObj) {
  SRowsetSourcePhysiNode* pNode = (SRowsetSourcePhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_ROWSET_SOURCE_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_ROWSET_SOURCE_CODE_COL_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->colCount);
        break;
      case PHY_ROWSET_SOURCE_CODE_NUM_BLOCKS:
        code = tlvDecodeI32(pTlv, &pNode->numBlocks);
        break;
      case PHY_ROWSET_SOURCE_CODE_TOTAL_ROWS:
        code = tlvDecodeI32(pTlv, &pNode->totalRows);
        break;
      case PHY_ROWSET_SOURCE_CODE_HAS_PRIMARY_TS:
        code = tlvDecodeBool(pTlv, &pNode->hasPrimaryTs);
        break;
      case PHY_ROWSET_SOURCE_CODE_IS_SORTED_BY_TS:
        code = tlvDecodeBool(pTlv, &pNode->isSortedByTs);
        break;
      case PHY_ROWSET_SOURCE_CODE_PRIMARY_TS_SLOT:
        code = tlvDecodeI16(pTlv, &pNode->primaryTsSlot);
        break;
      case PHY_ROWSET_SOURCE_CODE_BLOCK_BUF_LEN:
        code = tlvDecodeI32(pTlv, &pNode->blockBufLen);
        break;
      case PHY_ROWSET_SOURCE_CODE_BLOCK_BUF:
        code = tlvDecodeDynBinary(pTlv, (void**)&pNode->pBlockBuf);
        if (TSDB_CODE_SUCCESS == code) {
          pNode->blockBufLen = pTlv->len;
        }
        break;
      default:
        break;
    }
  }
  return code;
}

enum { PHY_ANOMALY_CODE_WINDOW = 1, PHY_ANOMALY_CODE_KEY, PHY_ANOMALY_CODE_WINDOW_OPTION };

static int32_t physiAnomalyWindowNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SAnomalyWindowPhysiNode* pNode = (const SAnomalyWindowPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_ANOMALY_CODE_WINDOW, physiWindowNodeToMsg, &pNode->window);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_ANOMALY_CODE_KEY, nodeListToMsg, pNode->pAnomalyKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_ANOMALY_CODE_WINDOW_OPTION, pNode->anomalyOpt);
  }

  return code;
}

static int32_t msgToPhysiAnomalyWindowNode(STlvDecoder* pDecoder, void* pObj) {
  SAnomalyWindowPhysiNode* pNode = (SAnomalyWindowPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_ANOMALY_CODE_WINDOW:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiWindowNode, &pNode->window);
        break;
      case PHY_ANOMALY_CODE_KEY:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pAnomalyKeys);
        break;
      case PHY_ANOMALY_CODE_WINDOW_OPTION:
        code = tlvDecodeCStr(pTlv, pNode->anomalyOpt, sizeof(pNode->anomalyOpt));
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_PARTITION_CODE_BASE_NODE = 1,
  PHY_PARTITION_CODE_EXPR,
  PHY_PARTITION_CODE_KEYS,
  PHY_PARTITION_CODE_TARGETS,
  PHY_PARTITION_CODE_HAS_OUTPUT_TS_ORDER,
  PHY_PARTITION_CODE_TS_SLOTID,
  PHY_PARTITION_CODE_PHASED_MODE,
  PHY_PARTITION_CODE_EXTWIN_GROUP_BATCH,
};

static int32_t physiPartitionNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SPartitionPhysiNode* pNode = (const SPartitionPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_PARTITION_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_PARTITION_CODE_EXPR, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_PARTITION_CODE_KEYS, nodeListToMsg, pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_PARTITION_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_PARTITION_CODE_HAS_OUTPUT_TS_ORDER, pNode->needBlockOutputTsOrder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_PARTITION_CODE_TS_SLOTID, pNode->tsSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_PARTITION_CODE_PHASED_MODE,
                         pNode->phasedMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_PARTITION_CODE_EXTWIN_GROUP_BATCH,
                         pNode->extWinGroupBatch);
  }

  return code;
}

static int32_t msgToPhysiPartitionNode(STlvDecoder* pDecoder, void* pObj) {
  SPartitionPhysiNode* pNode = (SPartitionPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_PARTITION_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_PARTITION_CODE_EXPR:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_PARTITION_CODE_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pPartitionKeys);
        break;
      case PHY_PARTITION_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case PHY_PARTITION_CODE_HAS_OUTPUT_TS_ORDER:
        code = tlvDecodeBool(pTlv, &pNode->needBlockOutputTsOrder);
        break;
      case PHY_PARTITION_CODE_TS_SLOTID:
        code = tlvDecodeI32(pTlv, &pNode->tsSlotId);
        break;
      case PHY_PARTITION_CODE_PHASED_MODE:
        code = tlvDecodeBool(pTlv, &pNode->phasedMode);
        break;
      case PHY_PARTITION_CODE_EXTWIN_GROUP_BATCH:
        code = tlvDecodeBool(pTlv, &pNode->extWinGroupBatch);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { PHY_INDEF_ROWS_FUNC_CODE_BASE_NODE = 1, PHY_INDEF_ROWS_FUNC_CODE_EXPRS, PHY_INDEF_ROWS_FUNC_CODE_FUNCS };

static int32_t physiIndefRowsFuncNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SIndefRowsFuncPhysiNode* pNode = (const SIndefRowsFuncPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_INDEF_ROWS_FUNC_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INDEF_ROWS_FUNC_CODE_EXPRS, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INDEF_ROWS_FUNC_CODE_FUNCS, nodeListToMsg, pNode->pFuncs);
  }

  return code;
}

static int32_t msgToPhysiIndefRowsFuncNode(STlvDecoder* pDecoder, void* pObj) {
  SIndefRowsFuncPhysiNode* pNode = (SIndefRowsFuncPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_INDEF_ROWS_FUNC_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_INDEF_ROWS_FUNC_CODE_EXPRS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_INDEF_ROWS_FUNC_CODE_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFuncs);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_INERP_FUNC_CODE_BASE_NODE = 1,
  PHY_INERP_FUNC_CODE_EXPR,
  PHY_INERP_FUNC_CODE_FUNCS,
  PHY_INERP_FUNC_CODE_TIME_RANGE,
  PHY_INERP_FUNC_CODE_INTERVAL,
  PHY_INERP_FUNC_CODE_INTERVAL_UNIT,
  PHY_INERP_FUNC_CODE_FILL_MODE,
  PHY_INERP_FUNC_CODE_FILL_VALUES,
  PHY_INERP_FUNC_CODE_TIME_SERIES,
  PHY_INTERP_FUNC_CODE_SURROUNDING_TIME,
  PHY_INERP_FUNC_CODE_TIME_RANGE_EXPR,
  PHY_INTERP_FUNC_CODE_PRECISION,
  PHY_INTERP_FUNC_CODE_TIMEZONE_NAME,
  PHY_INTERP_FUNC_CODE_TIMELINE_SOURCE,
  PHY_INTERP_FUNC_CODE_MERGE_DATA_BLOCK,
  PHY_INTERP_FUNC_CODE_INTERP_MODE,
  PHY_INTERP_FUNC_CODE_REQUIRE_MAIN_MEMBERSHIP,
};

static int32_t physiInterpFuncNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SInterpFuncPhysiNode* pNode = (const SInterpFuncPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_INERP_FUNC_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INERP_FUNC_CODE_EXPR, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INERP_FUNC_CODE_FUNCS, nodeListToMsg, pNode->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INERP_FUNC_CODE_TIME_RANGE, timeWindowToMsg, &pNode->timeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INERP_FUNC_CODE_TIME_RANGE_EXPR, nodeToMsg, pNode->pTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_INERP_FUNC_CODE_INTERVAL, pNode->interval);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_INERP_FUNC_CODE_INTERVAL_UNIT, pNode->intervalUnit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_INERP_FUNC_CODE_FILL_MODE, pNode->fillMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INERP_FUNC_CODE_FILL_VALUES, nodeToMsg, pNode->pFillValues);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_INERP_FUNC_CODE_TIME_SERIES, nodeToMsg, pNode->pTimeSeries);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_INTERP_FUNC_CODE_TIMELINE_SOURCE, pNode->timelineSource);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PHY_INTERP_FUNC_CODE_SURROUNDING_TIME, pNode->surroundingTime);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_INTERP_FUNC_CODE_INTERP_MODE,
                       pNode->interpMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(
        pEncoder, PHY_INTERP_FUNC_CODE_REQUIRE_MAIN_MEMBERSHIP,
        pNode->requireMainMembership);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_INTERP_FUNC_CODE_PRECISION, 
                       pNode->precision);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
    code = tlvEncodeCStr(pEncoder, PHY_INTERP_FUNC_CODE_TIMEZONE_NAME,
                         pNode->timezoneName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_INTERP_FUNC_CODE_MERGE_DATA_BLOCK,
                         pNode->mergeDataBlock);
  }

  return code;
}

static int32_t msgToPhysiInterpFuncNode(STlvDecoder* pDecoder, void* pObj) {
  SInterpFuncPhysiNode* pNode = (SInterpFuncPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_INERP_FUNC_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_INERP_FUNC_CODE_EXPR:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_INERP_FUNC_CODE_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFuncs);
        break;
      case PHY_INERP_FUNC_CODE_TIME_RANGE:
        code = tlvDecodeObjFromTlv(pTlv, msgToTimeWindow, &pNode->timeRange);
        break;
      case PHY_INERP_FUNC_CODE_TIME_RANGE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTimeRange);
        break;
      case PHY_INERP_FUNC_CODE_INTERVAL:
        code = tlvDecodeI64(pTlv, &pNode->interval);
        break;
      case PHY_INERP_FUNC_CODE_INTERVAL_UNIT:
        code = tlvDecodeI8(pTlv, &pNode->intervalUnit);
        break;
      case PHY_INERP_FUNC_CODE_FILL_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->fillMode, sizeof(pNode->fillMode));
        break;
      case PHY_INERP_FUNC_CODE_FILL_VALUES:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pFillValues);
        break;
      case PHY_INERP_FUNC_CODE_TIME_SERIES:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTimeSeries);
        break;
      case PHY_INTERP_FUNC_CODE_TIMELINE_SOURCE:
        code = tlvDecodeI8(pTlv, &pNode->timelineSource);
        break;
      case PHY_INTERP_FUNC_CODE_MERGE_DATA_BLOCK:
        code = tlvDecodeBool(pTlv, &pNode->mergeDataBlock);
        break;
      case PHY_INTERP_FUNC_CODE_SURROUNDING_TIME:
        code = tlvDecodeI64(pTlv, &pNode->surroundingTime);
        break;
      case PHY_INTERP_FUNC_CODE_INTERP_MODE:
        code = tlvDecodeI8(pTlv, &pNode->interpMode);
        break;
      case PHY_INTERP_FUNC_CODE_REQUIRE_MAIN_MEMBERSHIP:
        code = tlvDecodeBool(pTlv, &pNode->requireMainMembership);
        break;
      case PHY_INTERP_FUNC_CODE_PRECISION:
        code = tlvDecodeI8(pTlv, &pNode->precision);
        break;
      case PHY_INTERP_FUNC_CODE_TIMEZONE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->timezoneName,
                             sizeof(pNode->timezoneName));
        if (TSDB_CODE_SUCCESS == code && pNode->timezoneName[0] != '\0') {
          code = nodesDecodeTimezoneNameInPlace(pNode->timezoneName,
                                                &pNode->timezone,
                                                &pNode->ownsTimezone);
        }
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_FORECAST_FUNC_CODE_BASE_NODE = 1,
  PHY_FORECAST_FUNC_CODE_EXPR,
  PHY_FORECAST_FUNC_CODE_FUNCS,
};

static int32_t physiForecastFuncNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SForecastFuncPhysiNode* pNode = (const SForecastFuncPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_FORECAST_FUNC_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FORECAST_FUNC_CODE_EXPR, nodeListToMsg, pNode->pExprs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_FORECAST_FUNC_CODE_FUNCS, nodeListToMsg, pNode->pFuncs);
  }

  return code;
}

static int32_t msgToPhysiForecastFuncNode(STlvDecoder* pDecoder, void* pObj) {
  SForecastFuncPhysiNode* pNode = (SForecastFuncPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_FORECAST_FUNC_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_FORECAST_FUNC_CODE_EXPR:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pExprs);
        break;
      case PHY_FORECAST_FUNC_CODE_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFuncs);
        break;
      default:
        break;
    }
  }

  return code;
}

enum { PHY_DATA_SINK_CODE_INPUT_DESC = 1 };

static int32_t physicDataSinkNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataSinkNode* pNode = (const SDataSinkNode*)pObj;
  return tlvEncodeObj(pEncoder, PHY_DATA_SINK_CODE_INPUT_DESC, nodeToMsg, pNode->pInputDataBlockDesc);
}

static int32_t msgToPhysicDataSinkNode(STlvDecoder* pDecoder, void* pObj) {
  SDataSinkNode* pNode = (SDataSinkNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_DATA_SINK_CODE_INPUT_DESC:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pInputDataBlockDesc);
        break;
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code && pNode->pInputDataBlockDesc &&
      nodeType((SNode*)pNode->pInputDataBlockDesc) != QUERY_NODE_DATABLOCK_DESC) {
    return TSDB_CODE_INVALID_MSG;
  }
  return code;
}

enum { PHY_DISPATCH_CODE_SINK = 1,
       PHY_DISPATCH_DYNAMIC_SCHEMA,
       PHY_DISPATCH_LOCAL_BLOCK_EXCHANGE};

static int32_t physiDispatchNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataDispatcherNode* pNode = (const SDataDispatcherNode*)pObj;
  int32_t                    code = tlvEncodeObj(pEncoder, PHY_DISPATCH_CODE_SINK, physicDataSinkNodeToMsg, &pNode->sink);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_DISPATCH_DYNAMIC_SCHEMA, pNode->dynamicSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_DISPATCH_LOCAL_BLOCK_EXCHANGE, pNode->localBlockExchange);
  }
  return code;
}

static int32_t msgToPhysiDispatchNode(STlvDecoder* pDecoder, void* pObj) {
  SDataDispatcherNode* pNode = (SDataDispatcherNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_DISPATCH_CODE_SINK:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysicDataSinkNode, &pNode->sink);
        break;
      case PHY_DISPATCH_DYNAMIC_SCHEMA:
        code = tlvDecodeBool(pTlv, &pNode->dynamicSchema);
        break;
      case PHY_DISPATCH_LOCAL_BLOCK_EXCHANGE:
        code = tlvDecodeBool(pTlv, &pNode->localBlockExchange);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_SHARDER_CODE_SINK = 1,
  PHY_SHARDER_CODE_LOCAL_BLOCK_EXCHANGE,
  PHY_SHARDER_CODE_OUTPUT_MODE,
  PHY_SHARDER_CODE_OUTPUT_SHARD_COUNT,
  PHY_SHARDER_CODE_INPUT_SHARD_COUNT,
  PHY_SHARDER_CODE_GROUP_KEY_SLOTS,
  PHY_SHARDER_CODE_DYNAMIC_SCHEMA,
  PHY_SHARDER_CODE_RANGE_KEY_SLOT,
  PHY_SHARDER_CODE_RANGE_KEY_TYPE,
  PHY_SHARDER_CODE_RANGE_BOUNDS,
  PHY_SHARDER_CODE_RANGE_BOUNDS_SAMPLED,
  PHY_SHARDER_CODE_SHARD_ORDERED_OUTPUT,
  PHY_SHARDER_CODE_RANGE_DOMAIN_VALID,
  PHY_SHARDER_CODE_RANGE_DOMAIN_LO,
  PHY_SHARDER_CODE_RANGE_DOMAIN_HI,
  PHY_SHARDER_CODE_REPLAY_OUTPUT,
};

static int32_t physiSharderNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataSharderNode* pNode = (const SDataSharderNode*)pObj;
  int32_t                 code = tlvEncodeObj(pEncoder, PHY_SHARDER_CODE_SINK, physicDataSinkNodeToMsg, &pNode->sink);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SHARDER_CODE_LOCAL_BLOCK_EXCHANGE, pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_SHARDER_CODE_DYNAMIC_SCHEMA, pNode->dynamicSchema);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SHARDER_CODE_OUTPUT_MODE, (int32_t)pNode->outputMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SHARDER_CODE_OUTPUT_SHARD_COUNT, pNode->outputShardCount);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_SHARDER_CODE_INPUT_SHARD_COUNT, pNode->inputShardCount);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pGroupKeySlots) {
    code = tlvEncodeObj(pEncoder, PHY_SHARDER_CODE_GROUP_KEY_SLOTS, SArrayToMsg, pNode->pGroupKeySlots);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->rangeKeySlot >= 0) {
    code = tlvEncodeI32(pEncoder, PHY_SHARDER_CODE_RANGE_KEY_SLOT, (int32_t)pNode->rangeKeySlot);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI32(pEncoder, PHY_SHARDER_CODE_RANGE_KEY_TYPE, (int32_t)pNode->rangeKeyType);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->rangeBoundsSampled) {
    code = tlvEncodeBool(pEncoder, PHY_SHARDER_CODE_RANGE_BOUNDS_SAMPLED, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->shardOrderedOutput) {
    code = tlvEncodeBool(pEncoder, PHY_SHARDER_CODE_SHARD_ORDERED_OUTPUT, true);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pRangeBounds) {
    code = tlvEncodeObj(pEncoder, PHY_SHARDER_CODE_RANGE_BOUNDS, SArrayToMsg, pNode->pRangeBounds);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->rangeDomainValid) {
    code = tlvEncodeBool(pEncoder, PHY_SHARDER_CODE_RANGE_DOMAIN_VALID, true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI64(pEncoder, PHY_SHARDER_CODE_RANGE_DOMAIN_LO, pNode->rangeDomainLo);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI64(pEncoder, PHY_SHARDER_CODE_RANGE_DOMAIN_HI, pNode->rangeDomainHi);
    }
  }
  if (TSDB_CODE_SUCCESS == code && pNode->replayOutput) {
    code = tlvEncodeBool(pEncoder, PHY_SHARDER_CODE_REPLAY_OUTPUT, true);
  }
  return code;
}

static int32_t msgToPhysiSharderNode(STlvDecoder* pDecoder, void* pObj) {
  SDataSharderNode* pNode = (SDataSharderNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_SHARDER_CODE_SINK:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysicDataSinkNode, &pNode->sink);
        break;
      case PHY_SHARDER_CODE_LOCAL_BLOCK_EXCHANGE:
        code = tlvDecodeBool(pTlv, &pNode->localBlockExchange);
        break;
      case PHY_SHARDER_CODE_OUTPUT_MODE: {
        int32_t mode = OUTPUT_SHARD_NONE;
        code = tlvDecodeI32(pTlv, &mode);
        if (TSDB_CODE_SUCCESS == code && (mode < OUTPUT_SHARD_NONE || mode > OUTPUT_SHARD_ROUND_ROBIN)) {
          nodesError("invalid sharder output mode:%d", mode);
          code = TSDB_CODE_INVALID_MSG;
        }
        if (TSDB_CODE_SUCCESS == code) {
          pNode->outputMode = (EOutputShardMode)mode;
        }
        break;
      }
      case PHY_SHARDER_CODE_OUTPUT_SHARD_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->outputShardCount);
        break;
      case PHY_SHARDER_CODE_INPUT_SHARD_COUNT:
        code = tlvDecodeI32(pTlv, &pNode->inputShardCount);
        break;
      case PHY_SHARDER_CODE_GROUP_KEY_SLOTS:
        code = msgToSArray(pTlv, (void**)&pNode->pGroupKeySlots);
        break;
      case PHY_SHARDER_CODE_DYNAMIC_SCHEMA:
        code = tlvDecodeBool(pTlv, &pNode->dynamicSchema);
        break;
      case PHY_SHARDER_CODE_RANGE_KEY_SLOT: {
        int32_t slot = 0;
        code = tlvDecodeI32(pTlv, &slot);
        if (TSDB_CODE_SUCCESS == code) pNode->rangeKeySlot = (int16_t)slot;
        break;
      }
      case PHY_SHARDER_CODE_RANGE_KEY_TYPE: {
        int32_t keyType = 0;
        code = tlvDecodeI32(pTlv, &keyType);
        if (TSDB_CODE_SUCCESS == code) pNode->rangeKeyType = (int8_t)keyType;
        break;
      }
      case PHY_SHARDER_CODE_RANGE_BOUNDS:
        code = msgToSArray(pTlv, (void**)&pNode->pRangeBounds);
        break;
      case PHY_SHARDER_CODE_RANGE_BOUNDS_SAMPLED:
        code = tlvDecodeBool(pTlv, &pNode->rangeBoundsSampled);
        break;
      case PHY_SHARDER_CODE_SHARD_ORDERED_OUTPUT:
        code = tlvDecodeBool(pTlv, &pNode->shardOrderedOutput);
        break;
      case PHY_SHARDER_CODE_RANGE_DOMAIN_VALID:
        code = tlvDecodeBool(pTlv, &pNode->rangeDomainValid);
        break;
      case PHY_SHARDER_CODE_RANGE_DOMAIN_LO:
        code = tlvDecodeI64(pTlv, &pNode->rangeDomainLo);
        break;
      case PHY_SHARDER_CODE_RANGE_DOMAIN_HI:
        code = tlvDecodeI64(pTlv, &pNode->rangeDomainHi);
        break;
      case PHY_SHARDER_CODE_REPLAY_OUTPUT:
        code = tlvDecodeBool(pTlv, &pNode->replayOutput);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_QUERY_INSERT_CODE_SINK = 1,
  PHY_QUERY_INSERT_CODE_COLS,
  PHY_QUERY_INSERT_CODE_TABLE_ID,
  PHY_QUERY_INSERT_CODE_STABLE_ID,
  PHY_QUERY_INSERT_CODE_TABLE_TYPE,
  PHY_QUERY_INSERT_CODE_TABLE_NAME,
  PHY_QUERY_INSERT_CODE_VG_ID,
  PHY_QUERY_INSERT_CODE_EP_SET,
  PHY_QUERY_INSERT_CODE_EXPLAIN,
  PHY_QUERY_INSERT_CODE_ARCHIVE
};

static int32_t physiQueryInsertNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SQueryInserterNode* pNode = (const SQueryInserterNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_QUERY_INSERT_CODE_SINK, physicDataSinkNodeToMsg, &pNode->sink);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_QUERY_INSERT_CODE_COLS, nodeListToMsg, pNode->pCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_QUERY_INSERT_CODE_TABLE_ID, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_QUERY_INSERT_CODE_STABLE_ID, pNode->stableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_QUERY_INSERT_CODE_TABLE_TYPE, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_QUERY_INSERT_CODE_TABLE_NAME, pNode->tableName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_QUERY_INSERT_CODE_VG_ID, pNode->vgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_QUERY_INSERT_CODE_EP_SET, epSetToMsg, &pNode->epSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_QUERY_INSERT_CODE_EXPLAIN, pNode->explain);
  }
  // Encoded only when set, so plans of ordinary INSERT INTO SELECT stay byte-identical.
  if (TSDB_CODE_SUCCESS == code && pNode->archive) {
    code = tlvEncodeBool(pEncoder, PHY_QUERY_INSERT_CODE_ARCHIVE, pNode->archive);
  }

  return code;
}

static int32_t msgToPhysiQueryInsertNode(STlvDecoder* pDecoder, void* pObj) {
  SQueryInserterNode* pNode = (SQueryInserterNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_QUERY_INSERT_CODE_SINK:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysicDataSinkNode, &pNode->sink);
        break;
      case PHY_QUERY_INSERT_CODE_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pCols);
        break;
      case PHY_QUERY_INSERT_CODE_TABLE_ID:
        code = tlvDecodeU64(pTlv, &pNode->tableId);
        break;
      case PHY_QUERY_INSERT_CODE_STABLE_ID:
        code = tlvDecodeU64(pTlv, &pNode->stableId);
        break;
      case PHY_QUERY_INSERT_CODE_TABLE_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->tableType);
        break;
      case PHY_QUERY_INSERT_CODE_TABLE_NAME:
        code = tlvDecodeCStr(pTlv, pNode->tableName, sizeof(pNode->tableName));
        break;
      case PHY_QUERY_INSERT_CODE_VG_ID:
        code = tlvDecodeI32(pTlv, &pNode->vgId);
        break;
      case PHY_QUERY_INSERT_CODE_EP_SET:
        code = tlvDecodeObjFromTlv(pTlv, msgToEpSet, &pNode->epSet);
        break;
      case PHY_QUERY_INSERT_CODE_EXPLAIN:
        code = tlvDecodeBool(pTlv, &pNode->explain);
        break;
      case PHY_QUERY_INSERT_CODE_ARCHIVE:
        code = tlvDecodeBool(pTlv, &pNode->archive);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_DELETER_CODE_SINK = 1,
  PHY_DELETER_CODE_TABLE_ID,
  PHY_DELETER_CODE_TABLE_TYPE,
  PHY_DELETER_CODE_TABLE_FNAME,
  PHY_DELETER_CODE_TS_COL_NAME,
  PHY_DELETER_CODE_DELETE_TIME_RANGE,
  PHY_DELETER_CODE_AFFECTED_ROWS,
  PHY_DELETER_CODE_START_TS,
  PHY_DELETER_CODE_END_TS,
  PHY_DELETER_CODE_RANGE_MODE,
  PHY_DELETER_CODE_TS_SLOT_ID
};

static int32_t physiDeleteNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDataDeleterNode* pNode = (const SDataDeleterNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_DELETER_CODE_SINK, physicDataSinkNodeToMsg, &pNode->sink);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, PHY_DELETER_CODE_TABLE_ID, pNode->tableId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, PHY_DELETER_CODE_TABLE_TYPE, pNode->tableType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_DELETER_CODE_TABLE_FNAME, pNode->tableFName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, PHY_DELETER_CODE_TS_COL_NAME, pNode->tsColName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_DELETER_CODE_DELETE_TIME_RANGE, timeWindowToMsg, &pNode->deleteTimeRange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_DELETER_CODE_AFFECTED_ROWS, nodeToMsg, pNode->pAffectedRows);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_DELETER_CODE_START_TS, nodeToMsg, pNode->pStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_DELETER_CODE_END_TS, nodeToMsg, pNode->pEndTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_DELETER_CODE_RANGE_MODE, pNode->rangeMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PHY_DELETER_CODE_TS_SLOT_ID, pNode->tsSlotId);
  }

  return code;
}

static int32_t msgToPhysiDeleteNode(STlvDecoder* pDecoder, void* pObj) {
  SDataDeleterNode* pNode = (SDataDeleterNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_DELETER_CODE_SINK:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysicDataSinkNode, &pNode->sink);
        break;
      case PHY_DELETER_CODE_TABLE_ID:
        code = tlvDecodeU64(pTlv, &pNode->tableId);
        break;
      case PHY_DELETER_CODE_TABLE_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->tableType);
        break;
      case PHY_DELETER_CODE_TABLE_FNAME:
        code = tlvDecodeCStr(pTlv, pNode->tableFName, sizeof(pNode->tableFName));
        break;
      case PHY_DELETER_CODE_TS_COL_NAME:
        code = tlvDecodeCStr(pTlv, pNode->tsColName, sizeof(pNode->tsColName));
        break;
      case PHY_DELETER_CODE_DELETE_TIME_RANGE:
        code = tlvDecodeObjFromTlv(pTlv, msgToTimeWindow, &pNode->deleteTimeRange);
        break;
      case PHY_DELETER_CODE_AFFECTED_ROWS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pAffectedRows);
        break;
      case PHY_DELETER_CODE_START_TS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pStartTs);
        break;
      case PHY_DELETER_CODE_END_TS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pEndTs);
        break;
      case PHY_DELETER_CODE_RANGE_MODE:
        code = tlvDecodeBool(pTlv, &pNode->rangeMode);
        break;
      case PHY_DELETER_CODE_TS_SLOT_ID:
        code = tlvDecodeI32(pTlv, &pNode->tsSlotId);
        break;
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_GROUP_CACHE_CODE_BASE_NODE = 1,
  PHY_GROUP_CACHE_CODE_GROUP_COLS_MAY_BE_NULL,
  PHY_GROUP_CACHE_CODE_GROUP_BY_UID,
  PHY_GROUP_CACHE_CODE_GLOBAL_GROUP,
  PHY_GROUP_CACHE_CODE_BATCH_FETCH,
  PHY_GROUP_CACHE_CODE_GROUP_COLUMNS
};

static int32_t physiGroupCacheNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SGroupCachePhysiNode* pNode = (const SGroupCachePhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_GROUP_CACHE_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PHY_GROUP_CACHE_CODE_GROUP_COLUMNS, nodeListToMsg, pNode->pGroupCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_GROUP_CACHE_CODE_GROUP_COLS_MAY_BE_NULL, pNode->grpColsMayBeNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_GROUP_CACHE_CODE_GROUP_BY_UID, pNode->grpByUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_GROUP_CACHE_CODE_GLOBAL_GROUP, pNode->globalGrp);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_GROUP_CACHE_CODE_BATCH_FETCH, pNode->batchFetch);
  }

  return code;
}

static int32_t msgToPhysiGroupCacheNode(STlvDecoder* pDecoder, void* pObj) {
  SGroupCachePhysiNode* pNode = (SGroupCachePhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_GROUP_CACHE_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_GROUP_CACHE_CODE_GROUP_COLUMNS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pGroupCols);
        break;
      case PHY_GROUP_CACHE_CODE_GROUP_COLS_MAY_BE_NULL:
        code = tlvDecodeBool(pTlv, &pNode->grpColsMayBeNull);
        break;    
      case PHY_GROUP_CACHE_CODE_GROUP_BY_UID:
        code = tlvDecodeBool(pTlv, &pNode->grpByUid);
        break;    
      case PHY_GROUP_CACHE_CODE_GLOBAL_GROUP:
        code = tlvDecodeBool(pTlv, &pNode->globalGrp);
        break;    
      case PHY_GROUP_CACHE_CODE_BATCH_FETCH:
        code = tlvDecodeBool(pTlv, &pNode->batchFetch);
        break;    
      default:
        break;
    }
  }

  return code;
}

enum {
  PHY_DYN_QUERY_CTRL_CODE_BASE_NODE = 1,
  PHY_DYN_QUERY_CTRL_CODE_QUERY_TYPE,
  PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_BATCH_FETCH,
  PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_VG_SLOT0,
  PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_VG_SLOT1,
  PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_UID_SLOT0,
  PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_UID_SLOT1,
  PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_SRC_SCAN0,
  PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_SRC_SCAN1,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SCAN_ALL_COLS,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SUID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_DBNAME,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_STBNAME,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_ACCOUNT_ID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_EP_SET,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SCAN_COLS,
  PHY_DYN_QUERY_CTRL_CODE_DYN_TBNAME,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_UID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_IS_SUPER_TABLE,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_HAS_LOCAL_TAG,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_RVERSION,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_ORG_VG_IDS,
  PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WSTART_SLOTID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WEND_SLOTID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WDURATION_SLOTID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_TARGETS,
  PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_IS_VSTB,
  PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_STATE_EXTEND_OPTION,
  PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_IS_SPARSE_WINDOW,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_BATCH_PROCESS_CHILD,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_HAS_PARTITION,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_FILTER_COND,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_REF_TAG_COLS,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_SUID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_COL_ID,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_COL_TYPE,
  PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_TERMINAL_COL_NAME,
  PHY_DYN_QUERY_CTRL_CODE_NUM_VALUE_COLS,
};

static int32_t physiDynQueryCtrlNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SDynQueryCtrlPhysiNode* pNode = (const SDynQueryCtrlPhysiNode*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, PHY_DYN_QUERY_CTRL_CODE_BASE_NODE, physiNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, PHY_DYN_QUERY_CTRL_CODE_QUERY_TYPE, pNode->qType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    switch (pNode->qType) {
      case DYN_QTYPE_STB_HASH: {
        code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_BATCH_FETCH, pNode->stbJoin.batchFetch);
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeEnum(pEncoder, PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_VG_SLOT0, pNode->stbJoin.vgSlot[0]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeEnum(pEncoder, PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_VG_SLOT1, pNode->stbJoin.vgSlot[1]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeEnum(pEncoder, PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_UID_SLOT0, pNode->stbJoin.uidSlot[0]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeEnum(pEncoder, PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_UID_SLOT1, pNode->stbJoin.uidSlot[1]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_SRC_SCAN0, pNode->stbJoin.srcScan[0]);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_SRC_SCAN1, pNode->stbJoin.srcScan[1]);
        }
        break;
      }
      case DYN_QTYPE_VTB_WINDOW: {
        code = tlvEncodeI32(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WSTART_SLOTID, pNode->vtbWindow.wstartSlotId);
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeI32(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WEND_SLOTID, pNode->vtbWindow.wendSlotId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeI32(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WDURATION_SLOTID, pNode->vtbWindow.wdurationSlotId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeObj(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_TARGETS, nodeListToMsg, pNode->vtbWindow.pTargets);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_IS_VSTB, pNode->vtbWindow.isVstb);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeI32(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_STATE_EXTEND_OPTION, pNode->vtbWindow.extendOption);
        }
        // do not break
      }
      case DYN_QTYPE_VTB_TS_SCAN:
      case DYN_QTYPE_VTB_INTERVAL:
      case DYN_QTYPE_VTB_AGG:
      case DYN_QTYPE_VTB_SCAN: {
        code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SCAN_ALL_COLS, pNode->vtbScan.scanAllCols);
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeU64(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SUID, pNode->vtbScan.suid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeCStr(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_DBNAME, pNode->vtbScan.dbName);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeCStr(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_STBNAME, pNode->vtbScan.tbName);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeI32(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_ACCOUNT_ID, pNode->vtbScan.accountId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeObj(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_EP_SET, epSetToMsg, &pNode->vtbScan.mgmtEpSet);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeObj(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SCAN_COLS, nodeListToMsg, pNode->vtbScan.pScanCols);
        }
        if (code == TSDB_CODE_SUCCESS && pNode->vtbScan.numValueCols) {
          code = tlvEncodeI32(pEncoder, PHY_DYN_QUERY_CTRL_CODE_NUM_VALUE_COLS, pNode->vtbScan.numValueCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeU64(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_UID, pNode->vtbScan.uid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_IS_SUPER_TABLE, pNode->vtbScan.isSuperTable);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_HAS_LOCAL_TAG, pNode->vtbScan.hasLocalTag);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeI32(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_RVERSION, pNode->vtbScan.rversion);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeObj(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_ORG_VG_IDS, nodeListToMsg, pNode->vtbScan.pOrgVgIds);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_BATCH_PROCESS_CHILD, pNode->vtbScan.batchProcessChild);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_HAS_PARTITION, pNode->vtbScan.hasPartition);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeObj(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_FILTER_COND, nodeToMsg, pNode->vtbScan.pTagFilterCond);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeObj(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_REF_TAG_COLS, nodeListToMsg, pNode->vtbScan.pRefTagCols);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeU64(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_SUID, pNode->vtbScan.tagRefSourceSuid);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeI16(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_COL_ID, pNode->vtbScan.tagRefSourceColId);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeI8(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_COL_TYPE, pNode->vtbScan.tagRefSourceColType);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = tlvEncodeCStr(pEncoder, PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_TERMINAL_COL_NAME, pNode->vtbScan.tagRefTerminalColName);
        }
        break;
      }
      default:
        return TSDB_CODE_INVALID_PARA;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, PHY_DYN_QUERY_CTRL_CODE_DYN_TBNAME, pNode->dynTbname);
  }
  return code;
}

static int32_t msgToPhysiDynQueryCtrlNode(STlvDecoder* pDecoder, void* pObj) {
  SDynQueryCtrlPhysiNode* pNode = (SDynQueryCtrlPhysiNode*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case PHY_DYN_QUERY_CTRL_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToPhysiNode, &pNode->node);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_QUERY_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->qType, sizeof(pNode->qType));
        break;
      case PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_BATCH_FETCH:
        code = tlvDecodeBool(pTlv, &pNode->stbJoin.batchFetch);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_VG_SLOT0:
        code = tlvDecodeEnum(pTlv, &pNode->stbJoin.vgSlot[0], sizeof(pNode->stbJoin.vgSlot[0]));
        break;
      case PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_VG_SLOT1:
        code = tlvDecodeEnum(pTlv, &pNode->stbJoin.vgSlot[1], sizeof(pNode->stbJoin.vgSlot[1]));
        break;
      case PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_UID_SLOT0:
        code = tlvDecodeEnum(pTlv, &pNode->stbJoin.uidSlot[0], sizeof(pNode->stbJoin.uidSlot[0]));
        break;
      case PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_UID_SLOT1:
        code = tlvDecodeEnum(pTlv, &pNode->stbJoin.uidSlot[1], sizeof(pNode->stbJoin.uidSlot[1]));
        break;      
      case PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_SRC_SCAN0:
        code = tlvDecodeBool(pTlv, &pNode->stbJoin.srcScan[0]);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_STB_JOIN_SRC_SCAN1:
        code = tlvDecodeBool(pTlv, &pNode->stbJoin.srcScan[1]);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SCAN_ALL_COLS:
        code = tlvDecodeBool(pTlv, &pNode->vtbScan.scanAllCols);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SUID:
        code = tlvDecodeU64(pTlv, &pNode->vtbScan.suid);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_DBNAME:
        code = tlvDecodeCStr(pTlv, pNode->vtbScan.dbName, sizeof(pNode->vtbScan.dbName));
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_STBNAME:
        code = tlvDecodeCStr(pTlv, pNode->vtbScan.tbName, sizeof(pNode->vtbScan.tbName));
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_ACCOUNT_ID:
        code = tlvDecodeI32(pTlv, &pNode->vtbScan.accountId);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_EP_SET:
        code = tlvDecodeObjFromTlv(pTlv, msgToEpSet, &pNode->vtbScan.mgmtEpSet);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_NUM_VALUE_COLS:
        code = tlvDecodeI32(pTlv, &pNode->vtbScan.numValueCols);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_SCAN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->vtbScan.pScanCols);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_DYN_TBNAME:
        code = tlvDecodeBool(pTlv, &pNode->dynTbname);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_UID:
        code = tlvDecodeU64(pTlv, &pNode->vtbScan.uid);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_IS_SUPER_TABLE:
        code = tlvDecodeBool(pTlv, &pNode->vtbScan.isSuperTable);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_HAS_LOCAL_TAG:
        code = tlvDecodeBool(pTlv, &pNode->vtbScan.hasLocalTag);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_RVERSION:
        code = tlvDecodeI32(pTlv, &pNode->vtbScan.rversion);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_ORG_VG_IDS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->vtbScan.pOrgVgIds);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WSTART_SLOTID:
        code = tlvDecodeI32(pTlv, &pNode->vtbWindow.wstartSlotId);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WEND_SLOTID:
        code = tlvDecodeI32(pTlv, &pNode->vtbWindow.wendSlotId);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_WDURATION_SLOTID:
        code = tlvDecodeI32(pTlv, &pNode->vtbWindow.wdurationSlotId);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->vtbWindow.pTargets);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_IS_VSTB:
        code = tlvDecodeBool(pTlv, &pNode->vtbWindow.isVstb);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_WINDOW_STATE_EXTEND_OPTION:
        code = tlvDecodeI32(pTlv, (int32_t*)&pNode->vtbWindow.extendOption);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_BATCH_PROCESS_CHILD:
        code = tlvDecodeBool(pTlv, &pNode->vtbScan.batchProcessChild);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_HAS_PARTITION:
        code = tlvDecodeBool(pTlv, &pNode->vtbScan.hasPartition);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_FILTER_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->vtbScan.pTagFilterCond);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_REF_TAG_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->vtbScan.pRefTagCols);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_SUID:
        code = tlvDecodeU64(pTlv, &pNode->vtbScan.tagRefSourceSuid);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_COL_ID:
        code = tlvDecodeI16(pTlv, &pNode->vtbScan.tagRefSourceColId);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_SOURCE_COL_TYPE:
        code = tlvDecodeI8(pTlv, &pNode->vtbScan.tagRefSourceColType);
        break;
      case PHY_DYN_QUERY_CTRL_CODE_VTB_SCAN_TAG_REF_TERMINAL_COL_NAME:
        code = tlvDecodeCStr(pTlv, pNode->vtbScan.tagRefTerminalColName, sizeof(pNode->vtbScan.tagRefTerminalColName));
        break;
      default:
        break;
    }
  }

  return code;
}



enum { SUBPLAN_ID_CODE_QUERY_ID = 1, SUBPLAN_ID_CODE_GROUP_ID, SUBPLAN_ID_CODE_SUBPLAN_ID };

static int32_t subplanIdInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSubplanId* pNode = (const SSubplanId*)pObj;

  int32_t code = tlvEncodeValueU64(pEncoder, pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->groupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->subplanId);
  }

  return code;
}

static int32_t subplanIdToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSubplanId* pNode = (const SSubplanId*)pObj;

  int32_t code = tlvEncodeU64(pEncoder, SUBPLAN_ID_CODE_QUERY_ID, pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, SUBPLAN_ID_CODE_GROUP_ID, pNode->groupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, SUBPLAN_ID_CODE_SUBPLAN_ID, pNode->subplanId);
  }

  return code;
}

static int32_t msgToSubplanIdInline(STlvDecoder* pDecoder, void* pObj) {
  SSubplanId* pNode = (SSubplanId*)pObj;

  int32_t code = tlvDecodeValueU64(pDecoder, &pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->groupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->subplanId);
  }

  return code;
}

static int32_t msgToSubplanId(STlvDecoder* pDecoder, void* pObj) {
  SSubplanId* pNode = (SSubplanId*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case SUBPLAN_ID_CODE_QUERY_ID:
        code = tlvDecodeU64(pTlv, &pNode->queryId);
        break;
      case SUBPLAN_ID_CODE_GROUP_ID:
        code = tlvDecodeI32(pTlv, &pNode->groupId);
        break;
      case SUBPLAN_ID_CODE_SUBPLAN_ID:
        code = tlvDecodeI32(pTlv, &pNode->subplanId);
        break;
      default:
        break;
    }
  }

  return code;
}

static int32_t subqueryDependenciesToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SArray* pDeps = pObj;
  for (int32_t i = 0; i < taosArrayGetSize(pDeps); ++i) {
    int32_t code = tlvEncodeI32(pEncoder, TLV_TYPE_ARRAY_ELEM, *(int32_t*)taosArrayGet(pDeps, i));
    if (TSDB_CODE_SUCCESS != code) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t msgToSubqueryDependencies(STlv* pTlv, SArray** ppDeps) {
  if (NULL != *ppDeps) return TSDB_CODE_QRY_INVALID_MSG;
  *ppDeps = taosArrayInit(4, sizeof(int32_t));
  if (NULL == *ppDeps) return terrno;
  STlvDecoder decoder = {.bufSize = pTlv->len, .pBuf = pTlv->value};
  STlv* pElem = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  tlvForEach(&decoder, pElem, code) {
    int32_t dependency = 0;
    if (TLV_TYPE_ARRAY_ELEM != pElem->type) return TSDB_CODE_QRY_INVALID_MSG;
    code = tlvDecodeI32(pElem, &dependency);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (NULL == taosArrayPush(*ppDeps, &dependency)) return terrno;
  }
  return code;
}

enum {
  SUBPLAN_CODE_INLINE_ATTRS = 1,
  SUBPLAN_CODE_ROOT_NODE,
  SUBPLAN_CODE_DATA_SINK,
  SUBPLAN_CODE_TAG_COND,
  SUBPLAN_CODE_TAG_INDEX_COND,
  SUBPLAN_CODE_INHERITED_MULTI_GROUP_JOIN,
  SUBPLAN_CODE_DELAY_FREE_TASK,
  SUBPLAN_CODE_REQUIRES_ANCESTOR_CONTEXT,
  SUBPLAN_CODE_EXEC_NODE_TABLE_NUM,
  SUBPLAN_CODE_SUBQ,
  SUBPLAN_CODE_LOCAL_BLOCK_EXCHANGE,
  SUBPLAN_CODE_EXEC_ON_CHILD_NODE,
  SUBPLAN_CODE_SUBQUERY_DEPS,
  SUBPLAN_CODE_SUBQUERY_DEPS_KNOWN,
  SUBPLAN_CODE_CHARSET,
  SUBPLAN_CODE_STREAM_SCALAR_SUBQUERY,
  SUBPLAN_CODE_STREAM_SUBQUERY,
  SUBPLAN_CODE_STREAM_RUNNER_DEPLOYS,
  SUBPLAN_CODE_STREAM_RUNNER_REPLICAS,
  // Parallel-execution fields are appended so every tag already carried by a 3.0 peer keeps its
  // value; readers skip unknown tags, so append-only keeps both directions decodable.
  SUBPLAN_CODE_LOCAL_MERGE_CONTRACT,
  SUBPLAN_CODE_PARA_EXEC,
};

static void paraOutputDimToStr(const SOutputDimSuggest* pDim, char* buf, size_t cap) {
  size_t off = 0;
  if (buf == NULL || cap == 0) return;
  buf[0] = '\0';
  for (int32_t i = 0; i < pDim->numColumns && i < PARA_OUTPUT_DIM_MAX_COLUMNS; ++i) {
    int32_t n = snprintf(buf + off, cap - off, i == 0 ? "%d" : ",%d", (int)pDim->columns[i]);
    if (n < 0 || (size_t)n >= cap - off) {
      buf[cap - 1] = '\0';
      return;
    }
    off += (size_t)n;
  }
}

static int32_t paraOutputDimFromStr(const char* str, SOutputDimSuggest* pDim) {
  pDim->numColumns = 0;
  if (str == NULL || str[0] == '\0') return TSDB_CODE_SUCCESS;
  const char* p = str;
  while (*p != '\0' && pDim->numColumns < PARA_OUTPUT_DIM_MAX_COLUMNS) {
    char* end = NULL;
    int64_t v = taosStr2Int64(p, &end, 10);
    if (end == p) return TSDB_CODE_INVALID_PARA;
    pDim->columns[pDim->numColumns++] = (int16_t)v;
    if (*end == ',') {
      p = end + 1;
    } else if (*end == '\0') {
      break;
    } else {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t subplanParaExecToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SParaExecDesc* pPara = (const SParaExecDesc*)pObj;
  int32_t code = tlvEncodeValueBool(pEncoder, pPara->enabled);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueBool(pEncoder, pPara->force);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueEnum(pEncoder, pPara->inputType);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueEnum(pEncoder, pPara->inputMethod);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueI32(pEncoder, pPara->maxParaCount);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueBool(pEncoder, pPara->allowAdjust);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueEnum(pEncoder, pPara->outputMode);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueEnum(pEncoder, pPara->fetchMode);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueEnum(pEncoder, pPara->localMergeScope);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueEnum(pEncoder, pPara->localMergeRole);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueI32(pEncoder, pPara->localMergeFunctionId);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueI32(pEncoder, pPara->localMergeReducerId);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueEnum(pEncoder, pPara->localMergeRange.type);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeValueU64(pEncoder, pPara->localMergeRange.tableListVersion);
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tlvEncodeValueI64(pEncoder, pPara->localMergeRange.range.timeRange.begin);
    } else {
      code = tlvEncodeValueI32(pEncoder, pPara->localMergeRange.range.ordinal.begin);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tlvEncodeValueI64(pEncoder, pPara->localMergeRange.range.timeRange.endExclusive);
    } else {
      code = tlvEncodeValueI32(pEncoder, pPara->localMergeRange.range.ordinal.end);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pPara->pGroupKeySlots) {
    code = tlvEncodeObj(pEncoder, 1, SArrayToMsg, pPara->pGroupKeySlots);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->forceDownstreamSameNode) {
    code = tlvEncodeBool(pEncoder, 2, pPara->forceDownstreamSameNode);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->selfOutputValid) {
    code = tlvEncodeBool(pEncoder, 3, pPara->selfOutputValid);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, 4, (int32_t)pPara->selfOutputMode);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, 5, pPara->selfOutputShardCount);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->durationDimension) {
    code = tlvEncodeBool(pEncoder, 6, pPara->durationDimension);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, 7, pPara->fileDurationMs);
  } else if (TSDB_CODE_SUCCESS == code && pPara->serverSelectDimension && pPara->fileDurationMs > 0) {
    // The server may replace the TABLE candidate with a duration-window split on a
    // single input; the duration is what makes that choice executable.
    code = tlvEncodeI64(pEncoder, 7, pPara->fileDurationMs);
  } else if (TSDB_CODE_SUCCESS == code && pPara->alignedTimeWindows && pPara->fileDurationMs > 0) {
    // The aligned windows are cut from the unified scan range; the file duration travels with the
    // flag when the plan carries one even though neither duration nor server-select is set.
    code = tlvEncodeI64(pEncoder, 7, pPara->fileDurationMs);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->serverSelectDimension) {
    code = tlvEncodeBool(pEncoder, 8, pPara->serverSelectDimension);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->serverSelectOutputMode) {
    code = tlvEncodeBool(pEncoder, 9, pPara->serverSelectOutputMode);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->outputDimValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimToStr(&pPara->outputDim, cols, sizeof(cols));
    code = tlvEncodeBool(pEncoder, 10, true);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, 11, (int32_t)pPara->outputDim.type);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeCStr(pEncoder, 12, cols);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->parentParaSuggestValid) {
    char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
    paraOutputDimToStr(&pPara->parentParaSuggest, cols, sizeof(cols));
    code = tlvEncodeBool(pEncoder, 13, true);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, 14, (int32_t)pPara->parentParaSuggest.type);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeCStr(pEncoder, 15, cols);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->isRoot) {
    code = tlvEncodeBool(pEncoder, 16, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->dynamicShards) {
    code = tlvEncodeBool(pEncoder, 17, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->dynamicScanSource) {
    code = tlvEncodeBool(pEncoder, 18, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->fileSetDimension) {
    code = tlvEncodeBool(pEncoder, 19, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->rangeKeySlot >= 0) {
    code = tlvEncodeI32(pEncoder, 20, (int32_t)pPara->rangeKeySlot);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, 21, (int32_t)pPara->rangeKeyType);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, 22, pPara->rangeShardCount);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->rangeBoundsSampled) {
    code = tlvEncodeBool(pEncoder, 23, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->shardOrderedOutput) {
    code = tlvEncodeBool(pEncoder, 24, true);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pPara->pRangeBounds) {
    code = tlvEncodeObj(pEncoder, 25, SArrayToMsg, pPara->pRangeBounds);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->rangeShardsFull) {
    code = tlvEncodeBool(pEncoder, 26, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->alignedTimeWindows) {
    code = tlvEncodeBool(pEncoder, 27, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->replayOutput) {
    code = tlvEncodeBool(pEncoder, 28, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->durationTimeSplit) {
    code = tlvEncodeBool(pEncoder, 29, true);
  }
  if (TSDB_CODE_SUCCESS == code && pPara->alignedTimeDomainValid) {
    code = tlvEncodeBool(pEncoder, 30, true);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, 31, pPara->alignedTimeLo);
    if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, 32, pPara->alignedTimeHi);
  }
  return code;
}

static int32_t msgToSubplanParaExec(STlvDecoder* pDecoder, void* pObj) {
  SParaExecDesc* pPara = (SParaExecDesc*)pObj;
  int32_t code = tlvDecodeValueBool(pDecoder, &pPara->enabled);
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueBool(pDecoder, &pPara->force);
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueEnum(pDecoder, &pPara->inputType, sizeof(pPara->inputType));
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueEnum(pDecoder, &pPara->inputMethod, sizeof(pPara->inputMethod));
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueI32(pDecoder, &pPara->maxParaCount);
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueBool(pDecoder, &pPara->allowAdjust);
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueEnum(pDecoder, &pPara->outputMode, sizeof(pPara->outputMode));
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueEnum(pDecoder, &pPara->fetchMode, sizeof(pPara->fetchMode));
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueEnum(pDecoder, &pPara->localMergeScope, sizeof(pPara->localMergeScope));
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueEnum(pDecoder, &pPara->localMergeRole, sizeof(pPara->localMergeRole));
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueI32(pDecoder, &pPara->localMergeFunctionId);
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueI32(pDecoder, &pPara->localMergeReducerId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueEnum(pDecoder, &pPara->localMergeRange.type, sizeof(pPara->localMergeRange.type));
  }
  if (TSDB_CODE_SUCCESS == code) code = tlvDecodeValueU64(pDecoder, &pPara->localMergeRange.tableListVersion);
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tlvDecodeValueI64(pDecoder, &pPara->localMergeRange.range.timeRange.begin);
    } else {
      code = tlvDecodeValueI32(pDecoder, &pPara->localMergeRange.range.ordinal.begin);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (PARA_EXEC_TIME_RANGE == pPara->localMergeRange.type) {
      code = tlvDecodeValueI64(pDecoder, &pPara->localMergeRange.range.timeRange.endExclusive);
    } else {
      code = tlvDecodeValueI32(pDecoder, &pPara->localMergeRange.range.ordinal.end);
    }
  }
  while (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    STlv* pTlv = NULL;
    code = tlvGetNextTlv(pDecoder, &pTlv);
    if (TSDB_CODE_SUCCESS != code || NULL == pTlv) {
      break;
    }
    if (pTlv->type == 1 && NULL == pPara->pGroupKeySlots) {
      code = msgToSArray(pTlv, (void**)&pPara->pGroupKeySlots);
    } else if (pTlv->type == 2) {
      code = tlvDecodeBool(pTlv, &pPara->forceDownstreamSameNode);
    } else if (pTlv->type == 3) {
      code = tlvDecodeBool(pTlv, &pPara->selfOutputValid);
    } else if (pTlv->type == 4) {
      code = tlvDecodeI32(pTlv, (int32_t*)&pPara->selfOutputMode);
    } else if (pTlv->type == 5) {
      code = tlvDecodeI32(pTlv, &pPara->selfOutputShardCount);
    } else if (pTlv->type == 6) {
      code = tlvDecodeBool(pTlv, &pPara->durationDimension);
    } else if (pTlv->type == 7) {
      code = tlvDecodeI64(pTlv, &pPara->fileDurationMs);
    } else if (pTlv->type == 8) {
      code = tlvDecodeBool(pTlv, &pPara->serverSelectDimension);
    } else if (pTlv->type == 9) {
      code = tlvDecodeBool(pTlv, &pPara->serverSelectOutputMode);
    } else if (pTlv->type == 10) {
      code = tlvDecodeBool(pTlv, &pPara->outputDimValid);
    } else if (pTlv->type == 11) {
      code = tlvDecodeI32(pTlv, (int32_t*)&pPara->outputDim.type);
    } else if (pTlv->type == 12) {
      char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
      code = tlvDecodeCStr(pTlv, cols, sizeof(cols));
      if (TSDB_CODE_SUCCESS == code) code = paraOutputDimFromStr(cols, &pPara->outputDim);
    } else if (pTlv->type == 13) {
      code = tlvDecodeBool(pTlv, &pPara->parentParaSuggestValid);
    } else if (pTlv->type == 14) {
      code = tlvDecodeI32(pTlv, (int32_t*)&pPara->parentParaSuggest.type);
    } else if (pTlv->type == 15) {
      char cols[PARA_OUTPUT_DIM_MAX_COLUMNS * 8] = {0};
      code = tlvDecodeCStr(pTlv, cols, sizeof(cols));
      if (TSDB_CODE_SUCCESS == code) code = paraOutputDimFromStr(cols, &pPara->parentParaSuggest);
    } else if (pTlv->type == 16) {
      code = tlvDecodeBool(pTlv, &pPara->isRoot);
    } else if (pTlv->type == 17) {
      code = tlvDecodeBool(pTlv, &pPara->dynamicShards);
    } else if (pTlv->type == 18) {
      code = tlvDecodeBool(pTlv, &pPara->dynamicScanSource);
    } else if (pTlv->type == 19) {
      code = tlvDecodeBool(pTlv, &pPara->fileSetDimension);
    } else if (pTlv->type == 20) {
      int32_t slot = 0;
      code = tlvDecodeI32(pTlv, &slot);
      if (TSDB_CODE_SUCCESS == code) pPara->rangeKeySlot = (int16_t)slot;
    } else if (pTlv->type == 21) {
      int32_t keyType = 0;
      code = tlvDecodeI32(pTlv, &keyType);
      if (TSDB_CODE_SUCCESS == code) pPara->rangeKeyType = (int8_t)keyType;
    } else if (pTlv->type == 22) {
      code = tlvDecodeI32(pTlv, &pPara->rangeShardCount);
    } else if (pTlv->type == 23) {
      code = tlvDecodeBool(pTlv, &pPara->rangeBoundsSampled);
    } else if (pTlv->type == 24) {
      code = tlvDecodeBool(pTlv, &pPara->shardOrderedOutput);
    } else if (pTlv->type == 25) {
      code = msgToSArray(pTlv, (void**)&pPara->pRangeBounds);
      if (TSDB_CODE_SUCCESS == code) {
        pPara->pRangeBoundsOwned = true;
      }
    } else if (pTlv->type == 26) {
      code = tlvDecodeBool(pTlv, &pPara->rangeShardsFull);
    } else if (pTlv->type == 27) {
      code = tlvDecodeBool(pTlv, &pPara->alignedTimeWindows);
    } else if (pTlv->type == 28) {
      code = tlvDecodeBool(pTlv, &pPara->replayOutput);
    } else if (pTlv->type == 29) {
      code = tlvDecodeBool(pTlv, &pPara->durationTimeSplit);
    } else if (pTlv->type == 30) {
      code = tlvDecodeBool(pTlv, &pPara->alignedTimeDomainValid);
    } else if (pTlv->type == 31) {
      code = tlvDecodeI64(pTlv, &pPara->alignedTimeLo);
    } else if (pTlv->type == 32) {
      code = tlvDecodeI64(pTlv, &pPara->alignedTimeHi);
    }
  }
  return code;
}

enum {
  LOCAL_MERGE_CONTRACT_CODE_QUERY_ID = 1,
  LOCAL_MERGE_CONTRACT_CODE_CLIENT_ID,
  LOCAL_MERGE_CONTRACT_CODE_FUNCTION_ID,
  LOCAL_MERGE_CONTRACT_CODE_MEMBERSHIP_VERSION,
  LOCAL_MERGE_CONTRACT_CODE_PRODUCERS
};

enum {
  LOCAL_MERGE_PRODUCER_CODE_SID = 1,
  LOCAL_MERGE_PRODUCER_CODE_QUERY_ID,
  LOCAL_MERGE_PRODUCER_CODE_CLIENT_ID,
  LOCAL_MERGE_PRODUCER_CODE_TASK_ID,
  LOCAL_MERGE_PRODUCER_CODE_REF_ID,
  LOCAL_MERGE_PRODUCER_CODE_EXEC_ID,
  LOCAL_MERGE_PRODUCER_CODE_ADDR,
};

static int32_t localMergeProducerToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SLocalMergeProducerIdentity* pProducer = pObj;
  if (NULL == pProducer) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = tlvEncodeU64(pEncoder, LOCAL_MERGE_PRODUCER_CODE_SID, pProducer->sId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, LOCAL_MERGE_PRODUCER_CODE_QUERY_ID, pProducer->queryId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, LOCAL_MERGE_PRODUCER_CODE_CLIENT_ID, pProducer->clientId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, LOCAL_MERGE_PRODUCER_CODE_TASK_ID, pProducer->taskId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, LOCAL_MERGE_PRODUCER_CODE_REF_ID, pProducer->refId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, LOCAL_MERGE_PRODUCER_CODE_EXEC_ID, pProducer->execId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOCAL_MERGE_PRODUCER_CODE_ADDR, queryNodeAddrToMsg, &pProducer->addr);
  }
  return code;
}

static int32_t msgToLocalMergeProducer(STlvDecoder* pDecoder, void* pObj) {
  SLocalMergeProducerIdentity* pProducer = pObj;
  int32_t                      code = TSDB_CODE_SUCCESS;
  uint8_t                      fields = 0;
  STlv*                        pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOCAL_MERGE_PRODUCER_CODE_SID:
        if (fields & (1U << 0)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeU64(pTlv, &pProducer->sId);
        fields |= 1U << 0;
        break;
      case LOCAL_MERGE_PRODUCER_CODE_QUERY_ID:
        if (fields & (1U << 1)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeU64(pTlv, &pProducer->queryId);
        fields |= 1U << 1;
        break;
      case LOCAL_MERGE_PRODUCER_CODE_CLIENT_ID:
        if (fields & (1U << 2)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeU64(pTlv, &pProducer->clientId);
        fields |= 1U << 2;
        break;
      case LOCAL_MERGE_PRODUCER_CODE_TASK_ID:
        if (fields & (1U << 3)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeU64(pTlv, &pProducer->taskId);
        fields |= 1U << 3;
        break;
      case LOCAL_MERGE_PRODUCER_CODE_REF_ID:
        if (fields & (1U << 4)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeI64(pTlv, &pProducer->refId);
        fields |= 1U << 4;
        break;
      case LOCAL_MERGE_PRODUCER_CODE_EXEC_ID:
        if (fields & (1U << 5)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeI32(pTlv, &pProducer->execId);
        fields |= 1U << 5;
        break;
      case LOCAL_MERGE_PRODUCER_CODE_ADDR:
        if (fields & (1U << 6)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeObjFromTlv(pTlv, msgToQueryNodeAddr, &pProducer->addr);
        fields |= 1U << 6;
        break;
      default:
        break;
    }
  }
  return TSDB_CODE_SUCCESS == code && fields != 0x7f ? TSDB_CODE_INVALID_MSG : code;
}

static int32_t localMergeProducersToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SArray* pProducers = pObj;
  if (NULL == pProducers || pProducers->elemSize != sizeof(SLocalMergeProducerIdentity) ||
      taosArrayGetSize(pProducers) <= 0 || taosArrayGetSize(pProducers) > LOCAL_MERGE_MAX_PRODUCERS) {
    return TSDB_CODE_INVALID_PARA;
  }
  return tlvEncodeObjArray(pEncoder, LOCAL_MERGE_CONTRACT_CODE_PRODUCERS, localMergeProducerToMsg,
                           pProducers->pData, sizeof(SLocalMergeProducerIdentity),
                           (int32_t)taosArrayGetSize(pProducers));
}

static int32_t msgToLocalMergeProducers(STlv* pTlv, SArray** ppProducers) {
  if (NULL == pTlv || NULL == ppProducers || NULL != *ppProducers) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      count = 0;
  STlv*        pElement = NULL;
  STlvDecoder  decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  SArray*      pProducers = taosArrayInit(1, sizeof(SLocalMergeProducerIdentity));
  if (NULL == pProducers) {
    return terrno;
  }
  tlvForEach(&decoder, pElement, code) {
    SLocalMergeProducerIdentity producer = {0};
    if (pElement->type != TLV_TYPE_ARRAY_ELEM || ++count > LOCAL_MERGE_MAX_PRODUCERS) {
      code = TSDB_CODE_INVALID_MSG;
      break;
    }
    code = tlvDecodeObjFromTlv(pElement, msgToLocalMergeProducer, &producer);
    if (TSDB_CODE_SUCCESS == code && NULL == taosArrayPush(pProducers, &producer)) {
      code = terrno;
    }
  }
  if (TSDB_CODE_SUCCESS != code || 0 == count) {
    taosArrayDestroy(pProducers);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_INVALID_MSG : code;
  }
  *ppProducers = pProducers;
  return TSDB_CODE_SUCCESS;
}

static int32_t localMergeContractToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SLocalMergeRuntimeContract* pContract = pObj;
  if (NULL == pContract || NULL == pContract->pProducerIds || pContract->registryKey.functionId <= 0 ||
      pContract->membershipVersion == 0 || taosArrayGetSize(pContract->pProducerIds) <= 0 ||
      pContract->pProducerIds->elemSize != sizeof(SLocalMergeProducerIdentity)) {
    return TSDB_CODE_INVALID_PARA;
  }

  uint64_t membershipVersion = 0;
  int32_t code = tBuildLocalMergeMembershipVersion(pContract->pProducerIds, &membershipVersion);
  if (TSDB_CODE_SUCCESS != code || membershipVersion != pContract->membershipVersion) {
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_INVALID_PARA : code;
  }

  code = tlvEncodeU64(pEncoder, LOCAL_MERGE_CONTRACT_CODE_QUERY_ID, pContract->registryKey.queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, LOCAL_MERGE_CONTRACT_CODE_CLIENT_ID, pContract->registryKey.clientId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, LOCAL_MERGE_CONTRACT_CODE_FUNCTION_ID, pContract->registryKey.functionId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, LOCAL_MERGE_CONTRACT_CODE_MEMBERSHIP_VERSION, pContract->membershipVersion);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = localMergeProducersToMsg(pContract->pProducerIds, pEncoder);
  }
  return code;
}

static int32_t msgToLocalMergeContract(STlvDecoder* pDecoder, void* pObj) {
  SLocalMergeRuntimeContract* pContract = pObj;
  int32_t code = TSDB_CODE_SUCCESS;
  uint8_t fields = 0;
  STlv* pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOCAL_MERGE_CONTRACT_CODE_QUERY_ID:
        if (fields & (1U << 0)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeU64(pTlv, &pContract->registryKey.queryId);
        fields |= 1U << 0;
        break;
      case LOCAL_MERGE_CONTRACT_CODE_CLIENT_ID:
        if (fields & (1U << 1)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeU64(pTlv, &pContract->registryKey.clientId);
        fields |= 1U << 1;
        break;
      case LOCAL_MERGE_CONTRACT_CODE_FUNCTION_ID:
        if (fields & (1U << 2)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeI32(pTlv, &pContract->registryKey.functionId);
        fields |= 1U << 2;
        break;
      case LOCAL_MERGE_CONTRACT_CODE_MEMBERSHIP_VERSION:
        if (fields & (1U << 3)) return TSDB_CODE_INVALID_MSG;
        code = tlvDecodeU64(pTlv, &pContract->membershipVersion);
        fields |= 1U << 3;
        break;
      case LOCAL_MERGE_CONTRACT_CODE_PRODUCERS:
        if (fields & (1U << 4)) return TSDB_CODE_INVALID_MSG;
        code = msgToLocalMergeProducers(pTlv, &pContract->pProducerIds);
        fields |= 1U << 4;
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code &&
      (fields != 0x1f || NULL == pContract->pProducerIds || pContract->registryKey.functionId <= 0 ||
                                    pContract->membershipVersion == 0 ||
                                    pContract->pProducerIds->elemSize != sizeof(SLocalMergeProducerIdentity) ||
                                    taosArrayGetSize(pContract->pProducerIds) <= 0)) {
    code = TSDB_CODE_INVALID_MSG;
  }
  if (TSDB_CODE_SUCCESS == code) {
    uint64_t membershipVersion = 0;
    code = tBuildLocalMergeMembershipVersion(pContract->pProducerIds, &membershipVersion);
    if (TSDB_CODE_SUCCESS == code && membershipVersion != pContract->membershipVersion) {
      code = TSDB_CODE_INVALID_MSG;
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(pContract->pProducerIds);
    pContract->pProducerIds = NULL;
  }
  return code;
}

typedef struct SSubplanInlineAttrs {
  const SSubplan*       plan;
  const SSubplanTarget* target;
} SSubplanInlineAttrs;
static int32_t subplanInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSubplanInlineAttrs* attrs = pObj;
  const SSubplan* pNode = attrs->plan;
  const SQueryNodeAddr* addr = attrs->target ? &attrs->target->execNode : &pNode->execNode;
  SSubplanId id = pNode->id;
  if (attrs->target) id.subplanId = attrs->target->subplanId;
  int32_t code = subplanIdInlineToMsg(&id, pEncoder);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueEnum(pEncoder, pNode->subplanType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->msgType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->level);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->dbFName);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueCStr(pEncoder, pNode->user);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = queryNodeAddrInlineToMsg(addr, pEncoder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->showRewrite);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->rowsThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->dynamicRowThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->isView);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->isAudit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->processOneBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueBool(pEncoder, pNode->dynTbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI16(pEncoder, pNode->userAppId);
  }
  return code;
}

static int32_t encodeSubplanBody(const SSubplan* pNode, STlvEncoder* pEncoder, bool includeTableNum) {
  int32_t code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_ROOT_NODE, nodeToMsg, pNode->pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_DATA_SINK, nodeToMsg, pNode->pDataSink);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_TAG_COND, nodeToMsg, pNode->pTagCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_TAG_INDEX_COND, nodeToMsg, pNode->pTagIndexCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_INHERITED_MULTI_GROUP_JOIN, pNode->inheritedMultiGroupJoin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_DELAY_FREE_TASK, pNode->delayFreeTask);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_REQUIRES_ANCESTOR_CONTEXT, pNode->requiresAncestorContext);
  }
  if (code == TSDB_CODE_SUCCESS && includeTableNum) {
    code = tlvEncodeI32(pEncoder, SUBPLAN_CODE_EXEC_NODE_TABLE_NUM, pNode->execNodeStat.tableNum);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pSubQ) {
    code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_SUBQ, nodeListToMsg, pNode->pSubQ);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pLocalMergeContract) {
    code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_LOCAL_MERGE_CONTRACT, localMergeContractToMsg,
                         pNode->pLocalMergeContract);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_PARA_EXEC, subplanParaExecToMsg, &pNode->para);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_LOCAL_BLOCK_EXCHANGE, pNode->localBlockExchange);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_EXEC_ON_CHILD_NODE, pNode->execOnChildNode);
  }

  if (TSDB_CODE_SUCCESS == code && pNode->subqueryDepsKnown) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_SUBQUERY_DEPS_KNOWN, true);
    if (TSDB_CODE_SUCCESS == code && pNode->pSubqueryDeps) {
      code = tlvEncodeObj(pEncoder, SUBPLAN_CODE_SUBQUERY_DEPS, subqueryDependenciesToMsg, pNode->pSubqueryDeps);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, SUBPLAN_CODE_CHARSET, pNode->charsetName);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamRunnerDeploys > 0) {
    code = tlvEncodeI32(pEncoder, SUBPLAN_CODE_STREAM_RUNNER_DEPLOYS, pNode->streamRunnerDeploys);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamRunnerReplicas > 0) {
    code = tlvEncodeI32(pEncoder, SUBPLAN_CODE_STREAM_RUNNER_REPLICAS, pNode->streamRunnerReplicas);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamSubquery) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_STREAM_SUBQUERY, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->streamScalarSubquery) {
    code = tlvEncodeBool(pEncoder, SUBPLAN_CODE_STREAM_SCALAR_SUBQUERY, true);
  }
  return code;
}

static int32_t subplanToMsg(const void* pObj, STlvEncoder* pEncoder) {
  SSubplanInlineAttrs attrs = {.plan = pObj};
  TAOS_CHECK_RETURN(tlvEncodeObj(pEncoder, SUBPLAN_CODE_INLINE_ATTRS, subplanInlineToMsg, &attrs));
  return encodeSubplanBody(pObj, pEncoder, true);
}

int32_t nodesSubplanInvariantToMsg(const SSubplan* pPlan, char** ppBody, int32_t* pLen) {
  STlvEncoder encoder = {0};
  TAOS_CHECK_RETURN(initTlvEncoder(&encoder));
  int32_t code = encodeSubplanBody(pPlan, &encoder, false);
  if (code == TSDB_CODE_SUCCESS) endTlvEncode(&encoder, ppBody, pLen);
  clearTlvEncoder(&encoder);
  return code;
}

int32_t nodesSubplanAssembleMsg(const SSubplan* pPlan, const char* body, int32_t bodyLen, const SSubplanTarget* target,
                                char** ppMsg, int32_t* pLen) {
  if (!pPlan || !target || !body || bodyLen < 0 || !ppMsg || !pLen) return TSDB_CODE_INVALID_PARA;
  const SEpSet* eps = &target->execNode.epSet;
  if (eps->numOfEps < 0 || eps->numOfEps > TSDB_MAX_REPLICA) return TSDB_CODE_INVALID_PARA;
  // Fixed inline fields and TLV tags fit in 128 bytes. Charge space for the
  // actual endpoints instead of copying or reserving a full SSubplan per task.
  const int32_t headerCapacity = 128 + strlen(pPlan->dbFName) + strlen(pPlan->user) +
                                 eps->numOfEps * (sizeof(SEp) + sizeof(int16_t));
  if (bodyLen > INT32_MAX - headerCapacity) return TSDB_CODE_INVALID_MSG_LEN;
  STlvEncoder encoder = {0};
  TAOS_CHECK_RETURN(initTlvEncoderWithSize(&encoder, bodyLen + headerCapacity));
  encoder.offset = sizeof(STlv);
  SSubplanInlineAttrs attrs = {.plan = pPlan, .target = target};
  int32_t code = tlvEncodeObj(&encoder, SUBPLAN_CODE_INLINE_ATTRS, subplanInlineToMsg, &attrs);
  if (code == TSDB_CODE_SUCCESS) {
    code = tlvEncodeI32(&encoder, SUBPLAN_CODE_EXEC_NODE_TABLE_NUM, target->execNodeStat.tableNum);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = tlvEncodeValueImpl(&encoder, body, bodyLen);
  }
  if (code == TSDB_CODE_SUCCESS) {
    STlv* outer = (STlv*)encoder.pBuf;
    outer->type = htons(QUERY_NODE_PHYSICAL_SUBPLAN);
    outer->len = htonl(encoder.offset - sizeof(STlv));
    endTlvEncode(&encoder, ppMsg, pLen);
  }
  clearTlvEncoder(&encoder);
  return code;
}

static int32_t msgToSubplanInline(STlvDecoder* pDecoder, void* pObj) {
  SSubplan* pNode = (SSubplan*)pObj;

  int32_t code = msgToSubplanIdInline(pDecoder, &pNode->id);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueEnum(pDecoder, &pNode->subplanType, sizeof(pNode->subplanType));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->msgType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->level);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->dbFName, sizeof(pNode->dbFName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueCStr(pDecoder, pNode->user, sizeof(pNode->user));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = msgToQueryNodeAddrInline(pDecoder, &pNode->execNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->showRewrite);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->rowsThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->dynamicRowThreshold);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->isView);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->isAudit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->processOneBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueBool(pDecoder, &pNode->dynTbname);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI16(pDecoder, &pNode->userAppId);
  }
  return code;
}

static int32_t msgToSubplan(STlvDecoder* pDecoder, void* pObj) {
  SSubplan* pNode = (SSubplan*)pObj;

  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case SUBPLAN_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToSubplanInline, pNode);
        break;
      case SUBPLAN_CODE_ROOT_NODE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pNode);
        break;
      case SUBPLAN_CODE_DATA_SINK:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pDataSink);
        break;
      case SUBPLAN_CODE_TAG_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTagCond);
        break;
      case SUBPLAN_CODE_TAG_INDEX_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pTagIndexCond);
        break;
      case SUBPLAN_CODE_INHERITED_MULTI_GROUP_JOIN:
        code = tlvDecodeBool(pTlv, &pNode->inheritedMultiGroupJoin);
        break;
      case SUBPLAN_CODE_DELAY_FREE_TASK:
        code = tlvDecodeBool(pTlv, &pNode->delayFreeTask);
        break;
      case SUBPLAN_CODE_REQUIRES_ANCESTOR_CONTEXT:
        code = tlvDecodeBool(pTlv, &pNode->requiresAncestorContext);
        break;
      case SUBPLAN_CODE_EXEC_NODE_TABLE_NUM:
        code = tlvDecodeI32(pTlv, &pNode->execNodeStat.tableNum);
        break;
      case SUBPLAN_CODE_SUBQ:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pSubQ);
        break;
      case SUBPLAN_CODE_LOCAL_MERGE_CONTRACT:
        pNode->pLocalMergeContract = taosMemoryCalloc(1, sizeof(*pNode->pLocalMergeContract));
        if (NULL == pNode->pLocalMergeContract) {
          code = terrno;
        } else {
          code = tlvDecodeObjFromTlv(pTlv, msgToLocalMergeContract, pNode->pLocalMergeContract);
          if (TSDB_CODE_SUCCESS != code) {
            taosMemoryFreeClear(pNode->pLocalMergeContract);
          }
        }
        break;
      case SUBPLAN_CODE_PARA_EXEC:
        code = tlvDecodeObjFromTlv(pTlv, msgToSubplanParaExec, &pNode->para);
        break;
      case SUBPLAN_CODE_LOCAL_BLOCK_EXCHANGE:
        code = tlvDecodeBool(pTlv, &pNode->localBlockExchange);
        break;
      case SUBPLAN_CODE_SUBQUERY_DEPS_KNOWN:
        code = tlvDecodeBool(pTlv, &pNode->subqueryDepsKnown);
        break;
      case SUBPLAN_CODE_SUBQUERY_DEPS:
        code = msgToSubqueryDependencies(pTlv, &pNode->pSubqueryDeps);
        break;
      case SUBPLAN_CODE_STREAM_RUNNER_DEPLOYS:
        code = tlvDecodeI32(pTlv, &pNode->streamRunnerDeploys);
        break;
      case SUBPLAN_CODE_STREAM_RUNNER_REPLICAS:
        code = tlvDecodeI32(pTlv, &pNode->streamRunnerReplicas);
        break;
      case SUBPLAN_CODE_STREAM_SUBQUERY:
        code = tlvDecodeBool(pTlv, &pNode->streamSubquery);
        break;
      case SUBPLAN_CODE_STREAM_SCALAR_SUBQUERY:
        code = tlvDecodeBool(pTlv, &pNode->streamScalarSubquery);
        break;
      case SUBPLAN_CODE_CHARSET:
        code = tlvDecodeCStr(pTlv, pNode->charsetName, sizeof(pNode->charsetName));
        break;
      case SUBPLAN_CODE_EXEC_ON_CHILD_NODE:
        code = tlvDecodeBool(pTlv, &pNode->execOnChildNode);
        break;
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code &&
      ((pNode->pNode && !isPhysiOperatorType(nodeType((SNode*)pNode->pNode))) ||
       (pNode->pDataSink && !isPhysiSinkType(nodeType((SNode*)pNode->pDataSink))) ||
       (pNode->pTagCond && !isPhysiExpr(pNode->pTagCond)) ||
       (pNode->pTagIndexCond && !isPhysiExpr(pNode->pTagIndexCond)))) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pChild = NULL;
    FOREACH(pChild, pNode->pSubQ) {
      if (nodeType(pChild) != QUERY_NODE_DOWNSTREAM_SOURCE) return TSDB_CODE_INVALID_MSG;
    }
  }
  return code;
}


// Only the new correlation format requires every scalar field. Legacy formats
// retain their version-tolerant decoder behavior.

static int32_t correlationBytesToMsg(STlvEncoder* pEncoder, int16_t tag, const void* pValue, int32_t len) {
  if (len < 0 || pEncoder->offset < 0 || pEncoder->offset > INT32_MAX - (int32_t)sizeof(STlv) ||
      len > INT32_MAX - (int32_t)sizeof(STlv) - pEncoder->offset || (len > 0 && NULL == pValue)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t needed = pEncoder->offset + sizeof(STlv) + len;
  if (needed > pEncoder->allocSize) {
    void* pBuffer = taosMemoryRealloc(pEncoder->pBuf, needed);
    if (NULL == pBuffer) return terrno;
    pEncoder->pBuf = pBuffer;
    pEncoder->allocSize = needed;
  }
  return tlvEncodeBinary(pEncoder, tag, len == 0 ? "" : pValue, len);
}

static int32_t correlationStringToMsg(STlvEncoder* pEncoder, int16_t tag, const char* pValue, size_t capacity) {
  if (NULL == pValue) return TSDB_CODE_INVALID_PARA;
  size_t len = strnlen(pValue, capacity);
  if (len == capacity || len >= INT32_MAX) return TSDB_CODE_INVALID_PARA;
  return correlationBytesToMsg(pEncoder, tag, pValue, len);
}

static int32_t correlationMsgString(STlv* pTlv, char* pValue, size_t capacity) {
  if (pTlv->len < 0 || pTlv->len >= capacity || memchr(pTlv->value, '\0', pTlv->len) != NULL) {
    return TSDB_CODE_FAILED;
  }
  memcpy(pValue, pTlv->value, pTlv->len);
  pValue[pTlv->len] = '\0';
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationMsgDynString(STlv* pTlv, char** ppValue) {
  if (pTlv->len < 0 || pTlv->len == INT32_MAX || memchr(pTlv->value, '\0', pTlv->len) != NULL) {
    return TSDB_CODE_FAILED;
  }
  *ppValue = taosMemoryMalloc((size_t)pTlv->len + 1);
  if (NULL == *ppValue) return terrno;
  return correlationMsgString(pTlv, *ppValue, (size_t)pTlv->len + 1);
}

static int32_t correlationMsgDataType(STlv* pTlv, SDataType* pType) {
  if (pTlv->len != 3 * sizeof(uint8_t) + sizeof(int32_t)) return TSDB_CODE_FAILED;
  return tlvDecodeObjFromTlv(pTlv, msgToDataTypeInline, pType);
}

// Typed node/list decoding and ownership cleanup are local to correlation fields.
static int32_t correlationMsgNode(STlvDecoder* pDecoder, SNode** ppNode, ENodeType expectedType, ENodeType alternateType) {
  STlv*   pTlv = NULL;
  int32_t code = tlvGetNextTlv(pDecoder, &pTlv);
  if (TSDB_CODE_SUCCESS == code && NULL == pTlv) code = TSDB_CODE_FAILED;
  if (TSDB_CODE_SUCCESS == code && pTlv->type != expectedType && pTlv->type != alternateType) {
    code = TSDB_CODE_INVALID_MSG;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeDynObjFromTlv(pTlv, (FMakeObject)nodesMakeNode, msgToSpecificNode, (void**)ppNode);
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(*ppNode);
    *ppNode = NULL;
  }
  return code;
}

static int32_t correlationMsgNodeFromTlv(STlv* pTlv, SNode** ppNode) {
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  int32_t     code = correlationMsgNode(&decoder, ppNode, QUERY_NODE_COLUMN, QUERY_NODE_OUTER_REF);
  return TSDB_CODE_SUCCESS == code && decoder.offset != decoder.bufSize ? TSDB_CODE_FAILED : code;
}

// Decode the owned node type; type 0 is reserved for an empty list.
static int32_t correlationMsgList(STlv* pTlv, SNodeList** ppList, ENodeType elementType) {
  if (elementType == 0 && pTlv->len != 0) return TSDB_CODE_INVALID_MSG;
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  int32_t code = TSDB_CODE_SUCCESS;
  while (TSDB_CODE_SUCCESS == code && decoder.offset != decoder.bufSize) {
    SNode* pNode = NULL;
    code = correlationMsgNode(&decoder, &pNode, elementType, elementType);
    if (TSDB_CODE_SUCCESS == code) code = nodesListMakeStrictAppend(ppList, pNode);
  }
  return code;
}

enum {
  CORRELATION_EXPR_DATA_TYPE = 1,
  CORRELATION_EXPR_ALIAS_NAME = 2,
  CORRELATION_EXPR_USER_ALIAS = 3,
  CORRELATION_EXPR_SRC_TABLE = 4,
  CORRELATION_EXPR_AS_ALIAS = 5,
  CORRELATION_EXPR_AS_PARAM = 6,
  CORRELATION_EXPR_AS_POSITION = 7,
  CORRELATION_EXPR_JOIN_SRC = 8,
  CORRELATION_EXPR_HAS_NULL = 9,
  CORRELATION_EXPR_PROJ_IDX = 10,
  CORRELATION_EXPR_RELATED_TO = 11,
  CORRELATION_EXPR_BIND_EXPR_ID = 12,
};

static int32_t correlationExprToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SExprNode* pNode = pObj;
  int32_t          code = TSDB_CODE_SUCCESS;
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATION_EXPR_DATA_TYPE, dataTypeInlineToMsg, &pNode->resType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToMsg(pEncoder, CORRELATION_EXPR_ALIAS_NAME, pNode->aliasName, sizeof(pNode->aliasName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToMsg(pEncoder, CORRELATION_EXPR_USER_ALIAS, pNode->userAlias, sizeof(pNode->userAlias));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToMsg(pEncoder, CORRELATION_EXPR_SRC_TABLE, pNode->srcTable, sizeof(pNode->srcTable));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, CORRELATION_EXPR_AS_ALIAS, pNode->asAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, CORRELATION_EXPR_AS_PARAM, pNode->asParam);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, CORRELATION_EXPR_AS_POSITION, pNode->asPosition);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, CORRELATION_EXPR_JOIN_SRC, pNode->joinSrc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, CORRELATION_EXPR_HAS_NULL, pNode->hasNull);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATION_EXPR_PROJ_IDX, pNode->projIdx);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATION_EXPR_RELATED_TO, pNode->relatedTo);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATION_EXPR_BIND_EXPR_ID, pNode->bindExprID);
  }
  return code;
}

static int32_t msgToCorrelationExpr(STlvDecoder* pDecoder, void* pObj) {
  SExprNode* pNode = pObj;
  uint32_t   seen = 0;
  STlv*      pTlv = NULL;
  int32_t    code = TSDB_CODE_SUCCESS;
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) &&
         NULL != pTlv) {
    if (pTlv->type > 0 && pTlv->type <= 12) {
      uint32_t bit = 1U << pTlv->type;
      if (seen & bit) return TSDB_CODE_FAILED;
      seen |= bit;
    }
    switch (pTlv->type) {
      case CORRELATION_EXPR_DATA_TYPE:
        code = correlationMsgDataType(pTlv, &pNode->resType);
        break;
      case CORRELATION_EXPR_ALIAS_NAME:
        code = correlationMsgString(pTlv, pNode->aliasName, sizeof(pNode->aliasName));
        break;
      case CORRELATION_EXPR_USER_ALIAS:
        code = correlationMsgString(pTlv, pNode->userAlias, sizeof(pNode->userAlias));
        break;
      case CORRELATION_EXPR_SRC_TABLE:
        code = correlationMsgString(pTlv, pNode->srcTable, sizeof(pNode->srcTable));
        break;
      case CORRELATION_EXPR_AS_ALIAS:
        if (pTlv->len != 1 || (pTlv->value[0] != 0 && pTlv->value[0] != 1)) return TSDB_CODE_FAILED;
        code = tlvDecodeBool(pTlv, &pNode->asAlias);
        break;
      case CORRELATION_EXPR_AS_PARAM:
        if (pTlv->len != 1 || (pTlv->value[0] != 0 && pTlv->value[0] != 1)) return TSDB_CODE_FAILED;
        code = tlvDecodeBool(pTlv, &pNode->asParam);
        break;
      case CORRELATION_EXPR_AS_POSITION:
        if (pTlv->len != 1 || (pTlv->value[0] != 0 && pTlv->value[0] != 1)) return TSDB_CODE_FAILED;
        code = tlvDecodeBool(pTlv, &pNode->asPosition);
        break;
      case CORRELATION_EXPR_JOIN_SRC:
        if (pTlv->len != 1 || (pTlv->value[0] != 0 && pTlv->value[0] != 1)) return TSDB_CODE_FAILED;
        code = tlvDecodeBool(pTlv, &pNode->joinSrc);
        break;
      case CORRELATION_EXPR_HAS_NULL:
        if (pTlv->len != 1 || (pTlv->value[0] != 0 && pTlv->value[0] != 1)) return TSDB_CODE_FAILED;
        code = tlvDecodeBool(pTlv, &pNode->hasNull);
        break;
      case CORRELATION_EXPR_PROJ_IDX:
        code = tlvDecodeI32(pTlv, &pNode->projIdx);
        break;
      case CORRELATION_EXPR_RELATED_TO:
        code = tlvDecodeI32(pTlv, &pNode->relatedTo);
        break;
      case CORRELATION_EXPR_BIND_EXPR_ID:
        code = tlvDecodeI32(pTlv, &pNode->bindExprID);
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code && (seen & 0x1ffeU) != 0x1ffeU) code = TSDB_CODE_FAILED;
  return code;
}

enum {
  OUTER_REF_CODE_EXPR = 1,
  OUTER_REF_CODE_SCOPE_ID = 2,
  OUTER_REF_CODE_BINDING_ID = 3,
  OUTER_REF_CODE_TABLE_REF_ID = 4,
  OUTER_REF_CODE_TABLE_ALIAS = 5,
  OUTER_REF_CODE_COL_NAME = 6,
};

static int32_t outerRefNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SOuterRefNode* pNode = pObj;
  int32_t              code = nodesValidateCorrelationNode(pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, OUTER_REF_CODE_EXPR, correlationExprToMsg, &pNode->node);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, OUTER_REF_CODE_SCOPE_ID, pNode->scopeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, OUTER_REF_CODE_BINDING_ID, pNode->bindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, OUTER_REF_CODE_TABLE_REF_ID, pNode->tableRefId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToMsg(pEncoder, OUTER_REF_CODE_TABLE_ALIAS, pNode->tableAlias, sizeof(pNode->tableAlias));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToMsg(pEncoder, OUTER_REF_CODE_COL_NAME, pNode->colName, sizeof(pNode->colName));
  }
  return code;
}

static int32_t msgToOuterRefNode(STlvDecoder* pDecoder, void* pObj) {
  SOuterRefNode* pNode = pObj;
  uint32_t       seen = 0;
  STlv*          pTlv = NULL;
  int32_t        code = TSDB_CODE_SUCCESS;
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) &&
         NULL != pTlv) {
    if (pTlv->type > 0 && pTlv->type <= 6) {
      uint32_t bit = 1U << pTlv->type;
      if (seen & bit) return TSDB_CODE_FAILED;
      seen |= bit;
    }
    switch (pTlv->type) {
      case OUTER_REF_CODE_EXPR:
        code = tlvDecodeObjFromTlv(pTlv, msgToCorrelationExpr, &pNode->node);
        break;
      case OUTER_REF_CODE_SCOPE_ID:
        code = tlvDecodeI32(pTlv, &pNode->scopeId);
        break;
      case OUTER_REF_CODE_BINDING_ID:
        code = tlvDecodeI64(pTlv, &pNode->bindingId);
        break;
      case OUTER_REF_CODE_TABLE_REF_ID:
        code = tlvDecodeI64(pTlv, &pNode->tableRefId);
        break;
      case OUTER_REF_CODE_TABLE_ALIAS:
        code = correlationMsgString(pTlv, pNode->tableAlias, sizeof(pNode->tableAlias));
        break;
      case OUTER_REF_CODE_COL_NAME:
        code = correlationMsgString(pTlv, pNode->colName, sizeof(pNode->colName));
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code && (seen & 0x7eU) != 0x7eU) code = TSDB_CODE_FAILED;
  return TSDB_CODE_SUCCESS == code ? nodesValidateCorrelationNode(pObj) : code;
}

enum {
  CORRELATION_PARAM_CODE_EXPR = 1,
  CORRELATION_PARAM_CODE_PARAM_ID = 2,
};

static int32_t correlationParamNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SCorrelationParamNode* pNode = pObj;
  int32_t                      code = nodesValidateCorrelationNode(pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATION_PARAM_CODE_EXPR, correlationExprToMsg, &pNode->node);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATION_PARAM_CODE_PARAM_ID, pNode->paramId);
  }
  return code;
}

static int32_t msgToCorrelationParamNode(STlvDecoder* pDecoder, void* pObj) {
  SCorrelationParamNode* pNode = pObj;
  uint32_t               seen = 0;
  STlv*                  pTlv = NULL;
  int32_t                code = TSDB_CODE_SUCCESS;
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) &&
         NULL != pTlv) {
    if (pTlv->type > 0 && pTlv->type <= 2) {
      uint32_t bit = 1U << pTlv->type;
      if (seen & bit) return TSDB_CODE_FAILED;
      seen |= bit;
    }
    switch (pTlv->type) {
      case CORRELATION_PARAM_CODE_EXPR:
        code = tlvDecodeObjFromTlv(pTlv, msgToCorrelationExpr, &pNode->node);
        break;
      case CORRELATION_PARAM_CODE_PARAM_ID:
        code = tlvDecodeI32(pTlv, &pNode->paramId);
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code && (seen & 0x6U) != 0x6U) code = TSDB_CODE_FAILED;
  return TSDB_CODE_SUCCESS == code ? nodesValidateCorrelationNode(pObj) : code;
}

enum {
  PARAM_BINDING_CODE_PARAM_ID = 1,
  PARAM_BINDING_CODE_DATA_TYPE = 2,
  PARAM_BINDING_CODE_SOURCE_KIND = 3,
  PARAM_BINDING_CODE_SCOPE_ID = 4,
  PARAM_BINDING_CODE_BINDING_ID = 5,
  PARAM_BINDING_CODE_TABLE_REF_ID = 6,
  PARAM_BINDING_CODE_SOURCE_BLOCK_ID = 7,
  PARAM_BINDING_CODE_SOURCE_SLOT_ID = 8,
  PARAM_BINDING_CODE_INHERITED_PARAM_ID = 9,
  PARAM_BINDING_CODE_SOURCE = 10,
};

static int32_t correlationParamBindingNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SCorrelationParamBindingNode* pNode = pObj;
  int32_t                             code = nodesValidateCorrelationNode(pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PARAM_BINDING_CODE_PARAM_ID, pNode->paramId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PARAM_BINDING_CODE_DATA_TYPE, dataTypeInlineToMsg, &pNode->dataType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PARAM_BINDING_CODE_SOURCE_KIND, pNode->sourceKind);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PARAM_BINDING_CODE_SCOPE_ID, pNode->scopeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PARAM_BINDING_CODE_BINDING_ID, pNode->bindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PARAM_BINDING_CODE_TABLE_REF_ID, pNode->tableRefId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, PARAM_BINDING_CODE_SOURCE_BLOCK_ID, pNode->sourceBlockId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI16(pEncoder, PARAM_BINDING_CODE_SOURCE_SLOT_ID, pNode->sourceSlotId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, PARAM_BINDING_CODE_INHERITED_PARAM_ID, pNode->inheritedParamId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, PARAM_BINDING_CODE_SOURCE, nodeToMsg, pNode->pSource);
  }
  return code;
}

static int32_t msgToCorrelationParamBindingNode(STlvDecoder* pDecoder, void* pObj) {
  SCorrelationParamBindingNode* pNode = pObj;
  uint32_t                      seen = 0;
  STlv*                         pTlv = NULL;
  int32_t                       code = TSDB_CODE_SUCCESS;
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) &&
         NULL != pTlv) {
    if (pTlv->type > 0 && pTlv->type <= 10) {
      uint32_t bit = 1U << pTlv->type;
      if (seen & bit) return TSDB_CODE_FAILED;
      seen |= bit;
    }
    switch (pTlv->type) {
      case PARAM_BINDING_CODE_PARAM_ID:
        code = tlvDecodeI32(pTlv, &pNode->paramId);
        break;
      case PARAM_BINDING_CODE_DATA_TYPE:
        code = correlationMsgDataType(pTlv, &pNode->dataType);
        break;
      case PARAM_BINDING_CODE_SOURCE_KIND:
        code = tlvDecodeEnum(pTlv, &pNode->sourceKind, sizeof(pNode->sourceKind));
        break;
      case PARAM_BINDING_CODE_SCOPE_ID:
        code = tlvDecodeI32(pTlv, &pNode->scopeId);
        break;
      case PARAM_BINDING_CODE_BINDING_ID:
        code = tlvDecodeI64(pTlv, &pNode->bindingId);
        break;
      case PARAM_BINDING_CODE_TABLE_REF_ID:
        code = tlvDecodeI64(pTlv, &pNode->tableRefId);
        break;
      case PARAM_BINDING_CODE_SOURCE_BLOCK_ID:
        code = tlvDecodeI64(pTlv, &pNode->sourceBlockId);
        break;
      case PARAM_BINDING_CODE_SOURCE_SLOT_ID:
        code = tlvDecodeI16(pTlv, &pNode->sourceSlotId);
        break;
      case PARAM_BINDING_CODE_INHERITED_PARAM_ID:
        code = tlvDecodeI32(pTlv, &pNode->inheritedParamId);
        break;
      case PARAM_BINDING_CODE_SOURCE:
        code = correlationMsgNodeFromTlv(pTlv, &pNode->pSource);
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code && (seen & 0x3feU) != 0x3feU) code = TSDB_CODE_FAILED;
  return TSDB_CODE_SUCCESS == code ? nodesValidateCorrelationNode(pObj) : code;
}

enum {
  CORRELATED_SUBQUERY_CODE_EXPR = 1,
  CORRELATED_SUBQUERY_CODE_TEMPLATE_ID = 2,
  CORRELATED_SUBQUERY_CODE_EXPR_ID = 3,
  CORRELATED_SUBQUERY_CODE_PARAM_BINDINGS = 5,
  CORRELATED_SUBQUERY_CODE_SUBQUERY_SQL = 6,
  CORRELATED_SUBQUERY_CODE_SCOPE_ID = 7,
  CORRELATED_SUBQUERY_CODE_PARENT_SCOPE_ID = 8,
};

static int32_t correlatedSubqueryNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SCorrelatedSubqueryNode* pNode = pObj;
  int32_t                        code = nodesValidateCorrelationNode(pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATED_SUBQUERY_CODE_EXPR, correlationExprToMsg, &pNode->node);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATED_SUBQUERY_CODE_TEMPLATE_ID, pNode->templateId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI64(pEncoder, CORRELATED_SUBQUERY_CODE_EXPR_ID, pNode->exprId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATED_SUBQUERY_CODE_SCOPE_ID, pNode->scopeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATED_SUBQUERY_CODE_PARENT_SCOPE_ID, pNode->parentScopeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATED_SUBQUERY_CODE_PARAM_BINDINGS, nodeListToMsg, pNode->pParamBindings);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToMsg(pEncoder, CORRELATED_SUBQUERY_CODE_SUBQUERY_SQL, pNode->pSubquerySql, INT32_MAX);
  }
  return code;
}

static int32_t msgToCorrelatedSubqueryNode(STlvDecoder* pDecoder, void* pObj) {
  SCorrelatedSubqueryNode* pNode = pObj;
  uint32_t                 seen = 0;
  STlv*                    pTlv = NULL;
  int32_t                  code = TSDB_CODE_SUCCESS;
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) &&
         NULL != pTlv) {
    if (pTlv->type > 0 && pTlv->type <= 8) {
      uint32_t bit = 1U << pTlv->type;
      if (seen & bit) return TSDB_CODE_FAILED;
      seen |= bit;
    }
    switch (pTlv->type) {
      case CORRELATED_SUBQUERY_CODE_EXPR:
        code = tlvDecodeObjFromTlv(pTlv, msgToCorrelationExpr, &pNode->node);
        break;
      case CORRELATED_SUBQUERY_CODE_TEMPLATE_ID:
        code = tlvDecodeI32(pTlv, &pNode->templateId);
        break;
      case CORRELATED_SUBQUERY_CODE_EXPR_ID:
        code = tlvDecodeI64(pTlv, &pNode->exprId);
        break;
      case CORRELATED_SUBQUERY_CODE_SCOPE_ID:
        code = tlvDecodeI32(pTlv, &pNode->scopeId);
        break;
      case CORRELATED_SUBQUERY_CODE_PARENT_SCOPE_ID:
        code = tlvDecodeI32(pTlv, &pNode->parentScopeId);
        break;
      case CORRELATED_SUBQUERY_CODE_PARAM_BINDINGS:
        code = correlationMsgList(pTlv, &pNode->pParamBindings, QUERY_NODE_CORRELATION_PARAM_BINDING);
        break;
      case CORRELATED_SUBQUERY_CODE_SUBQUERY_SQL:
        code = correlationMsgDynString(pTlv, &pNode->pSubquerySql);
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code && (seen & 0x1ceU) != 0x1ceU) code = TSDB_CODE_FAILED;
  return TSDB_CODE_SUCCESS == code ? nodesValidateCorrelationNode(pObj) : code;
}

enum {
  CORRELATION_TEMPLATE_CODE_TEMPLATE_ID = 1,
  CORRELATION_TEMPLATE_CODE_SCOPE_ID = 2,
  CORRELATION_TEMPLATE_CODE_RESULT_TYPE = 3,
  CORRELATION_TEMPLATE_CODE_RESULT_NAME = 4,
  CORRELATION_TEMPLATE_CODE_PARAMS = 5,
  CORRELATION_TEMPLATE_CODE_NESTED_TEMPLATES = 6,
  CORRELATION_TEMPLATE_CODE_TIME_RANGE_INIT = 7,
  CORRELATION_TEMPLATE_CODE_PLAN_LEN = 8,
  CORRELATION_TEMPLATE_CODE_PLAN_BYTES = 9,
};

enum {
  CORRELATION_TIME_RANGE_CODE_SCOPE_ID = 1,
  CORRELATION_TIME_RANGE_CODE_PRECISION = 2,
  CORRELATION_TIME_RANGE_CODE_INTERP = 3,
  CORRELATION_TIME_RANGE_CODE_ALLOW_NO_RANGE = 4,
  CORRELATION_TIME_RANGE_CODE_SUBPLAN_ID = 5,
  CORRELATION_TIME_RANGE_CODE_BLOCK_ID = 6,
  CORRELATION_TIME_RANGE_CODE_NODE_TYPE = 7,
  CORRELATION_TIME_RANGE_CODE_EXPR = 8,
};

static int32_t correlationTimeRangeInitNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SCorrelationTimeRangeInitNode* pNode = pObj;
  int32_t                              code = nodesValidateCorrelationNode(pObj);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI32(pEncoder, CORRELATION_TIME_RANGE_CODE_SCOPE_ID, pNode->scopeId);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeU8(pEncoder, CORRELATION_TIME_RANGE_CODE_PRECISION, pNode->precision);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, CORRELATION_TIME_RANGE_CODE_INTERP, pNode->interpRange);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeBool(pEncoder, CORRELATION_TIME_RANGE_CODE_ALLOW_NO_RANGE, pNode->allowNoTimeRange);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeObj(pEncoder, CORRELATION_TIME_RANGE_CODE_SUBPLAN_ID,
                                                      subplanIdToMsg, &pNode->targetSubplanId);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeI64(pEncoder, CORRELATION_TIME_RANGE_CODE_BLOCK_ID, pNode->targetBlockId);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeEnum(pEncoder, CORRELATION_TIME_RANGE_CODE_NODE_TYPE, pNode->targetNodeType);
  if (TSDB_CODE_SUCCESS == code) code = tlvEncodeObj(pEncoder, CORRELATION_TIME_RANGE_CODE_EXPR, nodeToMsg, pNode->pRangeExpr);
  return code;
}

static int32_t msgToCorrelationTimeRangeInitNode(STlvDecoder* pDecoder, void* pObj) {
  SCorrelationTimeRangeInitNode* pNode = pObj;
  uint32_t                       seen = 0;
  STlv*                          pTlv = NULL;
  int32_t                        code = TSDB_CODE_SUCCESS;
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) &&
         NULL != pTlv) {
    if (pTlv->type > 0 && pTlv->type <= CORRELATION_TIME_RANGE_CODE_EXPR) {
      uint32_t bit = 1U << pTlv->type;
      if (seen & bit) return TSDB_CODE_FAILED;
      seen |= bit;
    }
    switch (pTlv->type) {
      case CORRELATION_TIME_RANGE_CODE_SCOPE_ID:
        code = tlvDecodeI32(pTlv, &pNode->scopeId);
        break;
      case CORRELATION_TIME_RANGE_CODE_PRECISION:
        code = tlvDecodeU8(pTlv, &pNode->precision);
        break;
      case CORRELATION_TIME_RANGE_CODE_INTERP:
        code = tlvDecodeBool(pTlv, &pNode->interpRange);
        break;
      case CORRELATION_TIME_RANGE_CODE_ALLOW_NO_RANGE:
        code = tlvDecodeBool(pTlv, &pNode->allowNoTimeRange);
        break;
      case CORRELATION_TIME_RANGE_CODE_SUBPLAN_ID:
        code = tlvDecodeObjFromTlv(pTlv, msgToSubplanId, &pNode->targetSubplanId);
        break;
      case CORRELATION_TIME_RANGE_CODE_BLOCK_ID:
        code = tlvDecodeI64(pTlv, &pNode->targetBlockId);
        break;
      case CORRELATION_TIME_RANGE_CODE_NODE_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->targetNodeType, sizeof(pNode->targetNodeType));
        break;
      case CORRELATION_TIME_RANGE_CODE_EXPR:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pRangeExpr);
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code && (seen & 0x1feU) != 0x1feU) code = TSDB_CODE_FAILED;
  return TSDB_CODE_SUCCESS == code ? nodesValidateCorrelationNode(pObj) : code;
}

static int32_t correlationTemplateNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SCorrelationTemplateNode* pNode = pObj;
  int32_t                         code = nodesValidateCorrelationNode(pObj);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATION_TEMPLATE_CODE_TEMPLATE_ID, pNode->templateId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATION_TEMPLATE_CODE_SCOPE_ID, pNode->scopeId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATION_TEMPLATE_CODE_RESULT_TYPE, dataTypeInlineToMsg, &pNode->resultType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationStringToMsg(pEncoder, CORRELATION_TEMPLATE_CODE_RESULT_NAME, pNode->resultName, sizeof(pNode->resultName));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATION_TEMPLATE_CODE_PARAMS, nodeListToMsg, pNode->pParams);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATION_TEMPLATE_CODE_NESTED_TEMPLATES, nodeListToMsg, pNode->pNestedTemplates);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, CORRELATION_TEMPLATE_CODE_TIME_RANGE_INIT, nodeListToMsg, pNode->pTimeRangeInit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, CORRELATION_TEMPLATE_CODE_PLAN_LEN, pNode->planLen);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = correlationBytesToMsg(pEncoder, CORRELATION_TEMPLATE_CODE_PLAN_BYTES, pNode->pPlan, pNode->planLen);
  }
  return code;
}

static int32_t msgToCorrelationTemplateNode(STlvDecoder* pDecoder, void* pObj) {
  SCorrelationTemplateNode* pNode = pObj;
  uint32_t                  seen = 0;
  STlv*                     pTlv = NULL;
  int32_t                   code = TSDB_CODE_SUCCESS;
  int32_t                   decodedPlanLen = -1;
  while (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS == (code = tlvGetNextTlv(pDecoder, &pTlv)) &&
         NULL != pTlv) {
    if (pTlv->type > 0 && pTlv->type <= 9) {
      uint32_t bit = 1U << pTlv->type;
      if (seen & bit) return TSDB_CODE_FAILED;
      seen |= bit;
    }
    switch (pTlv->type) {
      case CORRELATION_TEMPLATE_CODE_TEMPLATE_ID:
        code = tlvDecodeI32(pTlv, &pNode->templateId);
        break;
      case CORRELATION_TEMPLATE_CODE_SCOPE_ID:
        code = tlvDecodeI32(pTlv, &pNode->scopeId);
        break;
      case CORRELATION_TEMPLATE_CODE_RESULT_TYPE:
        code = correlationMsgDataType(pTlv, &pNode->resultType);
        break;
      case CORRELATION_TEMPLATE_CODE_RESULT_NAME:
        code = correlationMsgString(pTlv, pNode->resultName, sizeof(pNode->resultName));
        break;
      case CORRELATION_TEMPLATE_CODE_PARAMS:
        code = correlationMsgList(pTlv, &pNode->pParams, QUERY_NODE_CORRELATION_PARAM);
        break;
      case CORRELATION_TEMPLATE_CODE_NESTED_TEMPLATES:
        code = correlationMsgList(pTlv, &pNode->pNestedTemplates, QUERY_NODE_CORRELATION_TEMPLATE);
        break;
      case CORRELATION_TEMPLATE_CODE_TIME_RANGE_INIT:
        code = correlationMsgList(pTlv, &pNode->pTimeRangeInit, QUERY_NODE_CORRELATION_TIME_RANGE_INIT);
        break;
      case CORRELATION_TEMPLATE_CODE_PLAN_LEN:
        code = tlvDecodeI32(pTlv, &pNode->planLen);
        break;
      case CORRELATION_TEMPLATE_CODE_PLAN_BYTES:
        decodedPlanLen = pTlv->len;
        if (pTlv->len > 0) code = tlvDecodeDynBinary(pTlv, (void**)&pNode->pPlan);
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code && (seen & 0x31eU) != 0x31eU) code = TSDB_CODE_FAILED;
  if (TSDB_CODE_SUCCESS == code && decodedPlanLen != pNode->planLen) code = TSDB_CODE_FAILED;
  return TSDB_CODE_SUCCESS == code ? nodesValidateCorrelationNode(pObj) : code;
}

enum { QUERY_PLAN_CODE_INLINE_ATTRS = 1, QUERY_PLAN_CODE_SUBPLANS, QUERY_PLAN_CODE_CHILDREN,
       QUERY_PLAN_CODE_CORRELATION_TEMPLATES, QUERY_PLAN_CODE_SUBPLAN_LINKS,
       QUERY_PLAN_CODE_SUBQ_TYPE, QUERY_PLAN_CODE_SUB_SQL, QUERY_PLAN_CODE_EXPLAIN_MODE,
       QUERY_PLAN_CODE_EXPLAIN_VERBOSE, QUERY_PLAN_CODE_EXPLAIN_RATIO,
       QUERY_PLAN_CODE_HAS_FEDERATED_SCAN, QUERY_PLAN_CODE_HAS_SCAN,
       QUERY_PLAN_CODE_SUBQUERY_DEPS_KNOWN, QUERY_PLAN_CODE_SUBQUERY_DEPENDENCIES,
       QUERY_PLAN_CODE_COUNT_INCLUDES_SUBQUERIES,
       // Appended: a decoded plan executed by the scheduler keeps the fetcher serial
       // (paraExecution default false) unless the writer marked it parallel.
       QUERY_PLAN_CODE_PARA_EXECUTION };

enum { SUBPLAN_LINK_CODE_PARENT = 1, SUBPLAN_LINK_CODE_CHILD };

static int32_t subplanLinkToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSubplanLink* pLink = (const SSubplanLink*)pObj;
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  code = tlvEncodeObj(pEncoder, SUBPLAN_LINK_CODE_PARENT, subplanIdToMsg, &pLink->parentId);
  QUERY_CHECK_CODE(code, lino, _return);
  code = tlvEncodeObj(pEncoder, SUBPLAN_LINK_CODE_CHILD, subplanIdToMsg, &pLink->childId);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t subplanLinksToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SQueryPlan* pPlan = (const SQueryPlan*)pObj;
  int32_t           code = TSDB_CODE_SUCCESS;
  int32_t           lino = 0;
  SNode*            pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    QUERY_CHECK_CONDITION(QUERY_NODE_NODE_LIST == nodeType(pLevel), code, lino, _return,
                          TSDB_CODE_PLAN_INTERNAL_ERROR);
    SNode* pEntity = NULL;
    FOREACH(pEntity, ((SNodeListNode*)pLevel)->pNodeList) {
      QUERY_CHECK_CONDITION(QUERY_NODE_PHYSICAL_SUBPLAN == nodeType(pEntity), code, lino, _return,
                            TSDB_CODE_PLAN_INTERNAL_ERROR);
      const SSubplan* pParent = (const SSubplan*)pEntity;
      SNode* pChild = NULL;
      FOREACH(pChild, pParent->pChildren) {
        if (QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pChild)) {
          continue;
        }
        SSubplanLink link = {.parentId = pParent->id, .childId = ((SSubplan*)pChild)->id};
        code = tlvEncodeObj(pEncoder, TLV_TYPE_ARRAY_ELEM, subplanLinkToMsg, &link);
        QUERY_CHECK_CODE(code, lino, _return);
      }
    }
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t msgToSubplanLink(STlvDecoder* pDecoder, void* pObj) {
  SSubplanLink* pLink = (SSubplanLink*)pObj;
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  uint8_t       seen = 0;
  STlv*         pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    if (SUBPLAN_LINK_CODE_PARENT == pTlv->type && !(seen & 1)) {
      code = tlvDecodeObjFromTlv(pTlv, msgToSubplanId, &pLink->parentId);
      seen |= 1;
    } else if (SUBPLAN_LINK_CODE_CHILD == pTlv->type && !(seen & 2)) {
      code = tlvDecodeObjFromTlv(pTlv, msgToSubplanId, &pLink->childId);
      seen |= 2;
    } else {
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
    QUERY_CHECK_CODE(code, lino, _return);
  }
  QUERY_CHECK_CONDITION(3 == seen, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);

_return:
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t msgToSubplanLinks(STlv* pTlv, SArray** ppLinks) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SArray* pLinks = taosArrayInit(4, sizeof(SSubplanLink));
  QUERY_CHECK_NULL(pLinks, code, lino, _return, terrno);
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  STlv* pElem = NULL;
  tlvForEach(&decoder, pElem, code) {
    QUERY_CHECK_CONDITION(TLV_TYPE_ARRAY_ELEM == pElem->type, code, lino, _return,
                          TSDB_CODE_PLAN_INTERNAL_ERROR);
    SSubplanLink link = {0};
    code = tlvDecodeObjFromTlv(pElem, msgToSubplanLink, &link);
    QUERY_CHECK_CODE(code, lino, _return);
    QUERY_CHECK_NULL(taosArrayPush(pLinks, &link), code, lino, _return, terrno);
  }
  *ppLinks = pLinks;
  pLinks = NULL;

_return:
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  taosArrayDestroy(pLinks);
  return code;
}

static int32_t queryPlanInlineToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SQueryPlan* pNode = (const SQueryPlan*)pObj;

  int32_t code = tlvEncodeValueU64(pEncoder, pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeValueI32(pEncoder, pNode->numOfSubplans);
  }

  return code;
}

static int32_t queryPlanToMsgImpl(const void* pObj, STlvEncoder* pEncoder) {
  const SQueryPlan* pNode = (const SQueryPlan*)pObj;

  int32_t code = tlvEncodeObj(pEncoder, QUERY_PLAN_CODE_INLINE_ATTRS, queryPlanInlineToMsg, pNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, QUERY_PLAN_CODE_SUBPLANS, nodeListToMsg, pNode->pSubplans);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pChildren) {
    code = tlvEncodeObj(pEncoder, QUERY_PLAN_CODE_CHILDREN, nodeListToMsg, pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->pCorrelationTemplates) {
    code = nodesValidateCorrelationNode((const SNode*)pNode);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeObj(pEncoder, QUERY_PLAN_CODE_CORRELATION_TEMPLATES, nodeListToMsg, pNode->pCorrelationTemplates);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, QUERY_PLAN_CODE_SUBPLAN_LINKS, subplanLinksToMsg, pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, QUERY_PLAN_CODE_SUBQ_TYPE, pNode->subQType);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pNode->subSql) {
    code = correlationStringToMsg(pEncoder, QUERY_PLAN_CODE_SUB_SQL, pNode->subSql, INT32_MAX);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, QUERY_PLAN_CODE_EXPLAIN_MODE, pNode->explainInfo.mode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, QUERY_PLAN_CODE_EXPLAIN_VERBOSE, pNode->explainInfo.verbose);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeDouble(pEncoder, QUERY_PLAN_CODE_EXPLAIN_RATIO, pNode->explainInfo.ratio);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, QUERY_PLAN_CODE_HAS_FEDERATED_SCAN, pNode->hasFederatedScan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, QUERY_PLAN_CODE_HAS_SCAN, pNode->hasScan);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->paraExecution) {
    code = tlvEncodeBool(pEncoder, QUERY_PLAN_CODE_PARA_EXECUTION, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->subqueryDepsKnown) {
    code = tlvEncodeBool(pEncoder, QUERY_PLAN_CODE_SUBQUERY_DEPS_KNOWN, true);
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeObj(pEncoder, QUERY_PLAN_CODE_SUBQUERY_DEPENDENCIES,
                          subqueryDependenciesToMsg, pNode->pSubqueryDeps);
    }
  }
  if ((qDebugFlag & DEBUG_DEBUG) && TSDB_CODE_SUCCESS == code) {
    qDebug("FQ-MSG: encoded query plan qid=0x%" PRIx64 " numOfSubplans=%d levels=%d subqueries=%d",
           pNode->queryId, pNode->numOfSubplans, pNode->pSubplans ? LIST_LENGTH(pNode->pSubplans) : 0,
           pNode->pChildren ? LIST_LENGTH(pNode->pChildren) : 0);
  }

  return code;
}

static int32_t queryPlanToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SQueryPlan* plan = (const SQueryPlan*)pObj;
  SPlanExportView view = {0};
  int32_t code = nodesBuildPlanExportView(plan, &view);
  if (code == TSDB_CODE_SUCCESS) code = queryPlanToMsgImpl(&view.plan, pEncoder);
  if (code == TSDB_CODE_SUCCESS && view.plan.numOfSubplans != plan->numOfSubplans) {
    code = tlvEncodeBool(pEncoder, QUERY_PLAN_CODE_COUNT_INCLUDES_SUBQUERIES, true);
  }
  nodesClearPlanExportView(&view);
  return code;
}

static int32_t msgToQueryPlanInline(STlvDecoder* pDecoder, void* pObj) {
  SQueryPlan* pNode = (SQueryPlan*)pObj;

  int32_t code = tlvDecodeValueU64(pDecoder, &pNode->queryId);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvDecodeValueI32(pDecoder, &pNode->numOfSubplans);
  }

  return code;
}

static int32_t msgToQueryPlan(STlvDecoder* pDecoder, void* pObj) {
  SQueryPlan* pNode = (SQueryPlan*)pObj;

  bool hasCorrelationTemplates = false;
  bool hasDagLinks = false;
  bool countIncludesSubqueries = false;
  SArray* pLinks = NULL;
  int32_t expectedNumOfSubplans = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  STlv*   pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case QUERY_PLAN_CODE_INLINE_ATTRS:
        code = tlvDecodeObjFromTlv(pTlv, msgToQueryPlanInline, pNode);
        break;
      case QUERY_PLAN_CODE_SUBPLANS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pSubplans);
        break;
      case QUERY_PLAN_CODE_CHILDREN:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pChildren);
        break;
      case QUERY_PLAN_CODE_CORRELATION_TEMPLATES:
        if (hasCorrelationTemplates) {
          taosArrayDestroy(pLinks);
          return TSDB_CODE_FAILED;
        }
        hasCorrelationTemplates = true;
        code = correlationMsgList(pTlv, &pNode->pCorrelationTemplates, QUERY_NODE_CORRELATION_TEMPLATE);
        break;
      case QUERY_PLAN_CODE_SUBPLAN_LINKS:
        if (hasDagLinks) {
          taosArrayDestroy(pLinks);
          return TSDB_CODE_QRY_INVALID_MSG;
        }
        hasDagLinks = true;
        code = msgToSubplanLinks(pTlv, &pLinks);
        break;
      case QUERY_PLAN_CODE_SUBQ_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->subQType, sizeof(pNode->subQType));
        break;
      case QUERY_PLAN_CODE_SUB_SQL:
        if (NULL != pNode->subSql) {
          taosArrayDestroy(pLinks);
          return TSDB_CODE_QRY_INVALID_MSG;
        }
        code = correlationMsgDynString(pTlv, &pNode->subSql);
        if (TSDB_CODE_SUCCESS == code) {
          pNode->ownsSubSql = true;
        }
        break;
      case QUERY_PLAN_CODE_EXPLAIN_MODE:
        code = tlvDecodeEnum(pTlv, &pNode->explainInfo.mode, sizeof(pNode->explainInfo.mode));
        break;
      case QUERY_PLAN_CODE_EXPLAIN_VERBOSE:
        code = tlvDecodeBool(pTlv, &pNode->explainInfo.verbose);
        break;
      case QUERY_PLAN_CODE_EXPLAIN_RATIO:
        code = tlvDecodeDouble(pTlv, &pNode->explainInfo.ratio);
        break;
      case QUERY_PLAN_CODE_HAS_FEDERATED_SCAN:
        code = tlvDecodeBool(pTlv, &pNode->hasFederatedScan);
        break;
      case QUERY_PLAN_CODE_HAS_SCAN:
        code = tlvDecodeBool(pTlv, &pNode->hasScan);
        break;
      case QUERY_PLAN_CODE_SUBQUERY_DEPS_KNOWN:
        code = tlvDecodeBool(pTlv, &pNode->subqueryDepsKnown);
        break;
      case QUERY_PLAN_CODE_SUBQUERY_DEPENDENCIES:
        code = msgToSubqueryDependencies(pTlv, &pNode->pSubqueryDeps);
        break;
      case QUERY_PLAN_CODE_COUNT_INCLUDES_SUBQUERIES:
        code = tlvDecodeBool(pTlv, &countIncludesSubqueries);
        break;
      case QUERY_PLAN_CODE_PARA_EXECUTION:
        code = tlvDecodeBool(pTlv, &pNode->paraExecution);
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    expectedNumOfSubplans = pNode->numOfSubplans;
    code = nodesGetLocalSubplanNum(pNode, &pNode->numOfSubplans);
  }
  if (TSDB_CODE_SUCCESS == code && hasDagLinks) {
    code = nodesRestoreSubplanDag(pNode, pLinks);
  }
  if (code == TSDB_CODE_SUCCESS && countIncludesSubqueries) {
    code = nodesCountPlanAndSubqueries(pNode, pNode->numOfSubplans, &pNode->numOfSubplans);
  }
  if (TSDB_CODE_SUCCESS == code && !countIncludesSubqueries &&
      expectedNumOfSubplans != pNode->numOfSubplans) {
    // Older writers omitted COUNT_INCLUDES_SUBQUERIES and put the recursive total in the
    // inline count. Accept that spelling; anything else is a corrupt plan.
    int32_t actualNumOfSubplans = 0;
    code = nodesGetTotalSubplanNum(pNode, &actualNumOfSubplans);
    if (TSDB_CODE_SUCCESS == code) {
      pNode->numOfSubplans = actualNumOfSubplans;
      if (expectedNumOfSubplans != actualNumOfSubplans) {
        code = TSDB_CODE_PLAN_INTERNAL_ERROR;
        nodesError("%s toMsg error numOfSubplan %d != %d", nodesNodeName(pNode->type),
                   expectedNumOfSubplans, actualNumOfSubplans);
      }
    }
  }
  taosArrayDestroy(pLinks);
  if ((qDebugFlag & DEBUG_DEBUG) && TSDB_CODE_SUCCESS == code) {
    qDebug("FQ-MSG: decoded query plan qid=0x%" PRIx64 " numOfSubplans=%d levels=%d subqueries=%d",
           pNode->queryId, pNode->numOfSubplans, pNode->pSubplans ? LIST_LENGTH(pNode->pSubplans) : 0,
           pNode->pChildren ? LIST_LENGTH(pNode->pChildren) : 0);
  }

  if (TSDB_CODE_SUCCESS == code) code = nodesValidateCorrelationNode((const SNode*)pNode);
  return code;
}

// -----------------------------------------------------------------------------
// Logic-plan node TLV (de)serialization - FQ remotePlan support.
//
// SFederatedScanPhysiNode.pRemotePlan carries a *logic* sub-tree (SCAN/PROJECT/
// SORT/AGG/INDEF) that is serialized over the wire (TLV) to the executor, which
// reconstructs it and calls nodesRemotePlanToSQL().  Before this, only physical
// plan nodes had TLV codecs; logic-plan operators fell through specificNodeToMsg's
// default branch and were silently dropped on the wire (the JSON path used by
// EXPLAIN does have full logic codecs, so this gap was invisible there).
//
// Only the fields the remote-SQL renderer actually consumes are encoded
// (minimal field set), keeping the message small and the failure surface narrow.
// The logic-node base codec intentionally omits planner-only fields (pHint,
// optimize flags, stmtRoot, data-order, etc.) that the renderer never reads.
// -----------------------------------------------------------------------------

enum {
  LOGIC_NODE_CODE_CONDITIONS = 1,
  LOGIC_NODE_CODE_CHILDREN = 2,
  LOGIC_NODE_CODE_LIMIT = 3,
  LOGIC_NODE_CODE_TARGETS = 4,
};

static int32_t logicNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SLogicNode* pNode = (const SLogicNode*)pObj;
  int32_t           code = tlvEncodeObj(pEncoder, LOGIC_NODE_CODE_CONDITIONS, nodeToMsg, pNode->pConditions);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_NODE_CODE_TARGETS, nodeListToMsg, pNode->pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_NODE_CODE_CHILDREN, nodeListToMsg, pNode->pChildren);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_NODE_CODE_LIMIT, nodeToMsg, pNode->pLimit);
  }
  if ((qDebugFlag & DEBUG_DEBUG) && TSDB_CODE_SUCCESS == code) {
    qDebug("FQ-MSG: encoded logic node type=%d targets=%d children=%d hasCond=%d hasLimit=%d",
           (int)nodeType((SNode*)pNode), pNode->pTargets ? LIST_LENGTH(pNode->pTargets) : 0,
           pNode->pChildren ? LIST_LENGTH(pNode->pChildren) : 0, NULL != pNode->pConditions, NULL != pNode->pLimit);
  }
  return code;
}

static int32_t msgToLogicNode(STlvDecoder* pDecoder, void* pObj) {
  SLogicNode* pNode = (SLogicNode*)pObj;
  int32_t     code = TSDB_CODE_SUCCESS;
  STlv*       pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_NODE_CODE_CONDITIONS:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pConditions);
        break;
      case LOGIC_NODE_CODE_TARGETS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pTargets);
        break;
      case LOGIC_NODE_CODE_CHILDREN:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pChildren);
        break;
      case LOGIC_NODE_CODE_LIMIT:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pLimit);
        break;
      default:
        break;
    }
  }
  if ((qDebugFlag & DEBUG_DEBUG) && TSDB_CODE_SUCCESS == code) {
    qDebug("FQ-MSG: decoded logic node type=%d targets=%d children=%d hasCond=%d hasLimit=%d",
           (int)nodeType((SNode*)pNode), pNode->pTargets ? LIST_LENGTH(pNode->pTargets) : 0,
           pNode->pChildren ? LIST_LENGTH(pNode->pChildren) : 0, NULL != pNode->pConditions, NULL != pNode->pLimit);
  }
  return code;
}

enum {
  LOGIC_SCAN_CODE_BASE_NODE = 1,
  LOGIC_SCAN_CODE_SCAN_COLS,
  LOGIC_SCAN_CODE_SCAN_TYPE,
  LOGIC_SCAN_CODE_EXT_TABLE,
  LOGIC_SCAN_CODE_PUSHED_CONDITIONS,  // reserved (was pPushedConditions; field removed)
  LOGIC_SCAN_CODE_PUSHDOWN_FLAGS,     // reserved
  LOGIC_SCAN_CODE_RANGE_START,
  LOGIC_SCAN_CODE_RANGE_END,
  LOGIC_SCAN_CODE_RANGE_PRECISION,
  LOGIC_SCAN_CODE_REFERENCE_KIND,
  LOGIC_SCAN_CODE_REFERENCE_ALIAS,
  LOGIC_SCAN_CODE_REFERENCE_TIME,
  LOGIC_SCAN_CODE_REFERENCE_UID,
  LOGIC_SCAN_CODE_REFERENCE_VERSION,
  LOGIC_SCAN_CODE_REFERENCE_FILTER,
  LOGIC_SCAN_CODE_REFERENCE_VGROUP,
  LOGIC_SCAN_CODE_REFERENCE_ENDPOINTS,
  LOGIC_SCAN_CODE_REFERENCE_DATABASE,

};

static int32_t logicScanNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SScanLogicNode* pNode = (const SScanLogicNode*)pObj;
  int32_t               code = tlvEncodeObj(pEncoder, LOGIC_SCAN_CODE_BASE_NODE, logicNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_SCAN_CODE_SCAN_COLS, nodeListToMsg, pNode->pScanCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, LOGIC_SCAN_CODE_SCAN_TYPE, pNode->scanType);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pExtTableNode != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_SCAN_CODE_EXT_TABLE, nodeToMsg, pNode->pExtTableNode);
  }
  if (NULL != pNode->pExtTableNode &&
      EXT_SQL_DIALECT_INFLUXDB_1_8 == ((const SExtTableNode*)pNode->pExtTableNode)->capability.dialect) {
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI64(pEncoder, LOGIC_SCAN_CODE_RANGE_START, pNode->scanRange.skey);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI64(pEncoder, LOGIC_SCAN_CODE_RANGE_END, pNode->scanRange.ekey);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tlvEncodeI8(pEncoder, LOGIC_SCAN_CODE_RANGE_PRECISION, pNode->node.precision);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI8(pEncoder, LOGIC_SCAN_CODE_REFERENCE_KIND, pNode->bindingKind);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, LOGIC_SCAN_CODE_REFERENCE_ALIAS, pNode->referenceAlias);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, LOGIC_SCAN_CODE_REFERENCE_TIME, pNode->timeColumn);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeU64(pEncoder, LOGIC_SCAN_CODE_REFERENCE_UID, pNode->referenceUid);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, LOGIC_SCAN_CODE_REFERENCE_VERSION, pNode->expectedRversion);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pReferenceFilter != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_SCAN_CODE_REFERENCE_FILTER, nodeToMsg, pNode->pReferenceFilter);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, LOGIC_SCAN_CODE_REFERENCE_VGROUP, pNode->referenceVgId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_SCAN_CODE_REFERENCE_ENDPOINTS, epSetToMsg, &pNode->referenceEpSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeCStr(pEncoder, LOGIC_SCAN_CODE_REFERENCE_DATABASE, pNode->referenceDbFName);
  }
  return code;
}

static int32_t msgToLogicScanNode(STlvDecoder* pDecoder, void* pObj) {
  SScanLogicNode* pNode = (SScanLogicNode*)pObj;
  int32_t         code = TSDB_CODE_SUCCESS;
  STlv*           pTlv = NULL;
  pNode->scanRange = TSWINDOW_INITIALIZER;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_SCAN_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToLogicNode, &pNode->node);
        break;
      case LOGIC_SCAN_CODE_SCAN_COLS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pScanCols);
        break;
      case LOGIC_SCAN_CODE_SCAN_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->scanType, sizeof(pNode->scanType));
        break;
      case LOGIC_SCAN_CODE_EXT_TABLE:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pExtTableNode);
        break;
      case LOGIC_SCAN_CODE_RANGE_START:
        code = tlvDecodeI64(pTlv, &pNode->scanRange.skey);
        break;
      case LOGIC_SCAN_CODE_RANGE_END:
        code = tlvDecodeI64(pTlv, &pNode->scanRange.ekey);
        break;
      case LOGIC_SCAN_CODE_RANGE_PRECISION:
        code = tlvDecodeI8(pTlv, (int8_t*)&pNode->node.precision);
        break;
      case LOGIC_SCAN_CODE_REFERENCE_KIND:
        code = tlvDecodeI8(pTlv, &pNode->bindingKind);
        break;
      case LOGIC_SCAN_CODE_REFERENCE_ALIAS:
        code = tlvDecodeCStr(pTlv, pNode->referenceAlias, sizeof(pNode->referenceAlias));
        break;
      case LOGIC_SCAN_CODE_REFERENCE_TIME:
        code = tlvDecodeCStr(pTlv, pNode->timeColumn, sizeof(pNode->timeColumn));
        break;
      case LOGIC_SCAN_CODE_REFERENCE_UID:
        code = tlvDecodeU64(pTlv, &pNode->referenceUid);
        break;
      case LOGIC_SCAN_CODE_REFERENCE_VERSION:
        code = tlvDecodeI32(pTlv, &pNode->expectedRversion);
        break;
      case LOGIC_SCAN_CODE_REFERENCE_FILTER:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pReferenceFilter);
        break;
      case LOGIC_SCAN_CODE_REFERENCE_VGROUP:
        code = tlvDecodeI32(pTlv, &pNode->referenceVgId);
        break;
      case LOGIC_SCAN_CODE_REFERENCE_ENDPOINTS:
        code = tlvDecodeObjFromTlv(pTlv, msgToEpSet, &pNode->referenceEpSet);
        break;
      case LOGIC_SCAN_CODE_REFERENCE_DATABASE:
        code = tlvDecodeCStr(pTlv, pNode->referenceDbFName, sizeof(pNode->referenceDbFName));
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  LOGIC_PROJECT_CODE_BASE_NODE = 1,
  LOGIC_PROJECT_CODE_PROJECTIONS,
  LOGIC_PROJECT_CODE_IGNORE_GROUP_ID,
  LOGIC_PROJECT_CODE_IS_SET_OP_PROJ,
  LOGIC_PROJECT_CODE_IS_UNION_DEDUP,
};

static int32_t logicProjectNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SProjectLogicNode* pNode = (const SProjectLogicNode*)pObj;
  int32_t                  code = tlvEncodeObj(pEncoder, LOGIC_PROJECT_CODE_BASE_NODE, logicNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_PROJECT_CODE_PROJECTIONS, nodeListToMsg, pNode->pProjections);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, LOGIC_PROJECT_CODE_IGNORE_GROUP_ID, pNode->ignoreGroupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, LOGIC_PROJECT_CODE_IS_SET_OP_PROJ, pNode->isSetOpProj);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, LOGIC_PROJECT_CODE_IS_UNION_DEDUP, pNode->isUnionDedup);
  }
  return code;
}

static int32_t msgToLogicProjectNode(STlvDecoder* pDecoder, void* pObj) {
  SProjectLogicNode* pNode = (SProjectLogicNode*)pObj;
  int32_t            code = TSDB_CODE_SUCCESS;
  STlv*              pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_PROJECT_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToLogicNode, &pNode->node);
        break;
      case LOGIC_PROJECT_CODE_PROJECTIONS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pProjections);
        break;
      case LOGIC_PROJECT_CODE_IGNORE_GROUP_ID:
        code = tlvDecodeBool(pTlv, &pNode->ignoreGroupId);
        break;
      case LOGIC_PROJECT_CODE_IS_SET_OP_PROJ:
        code = tlvDecodeBool(pTlv, &pNode->isSetOpProj);
        break;
      case LOGIC_PROJECT_CODE_IS_UNION_DEDUP:
        code = tlvDecodeBool(pTlv, &pNode->isUnionDedup);
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  LOGIC_SORT_CODE_BASE_NODE = 1,
  LOGIC_SORT_CODE_SORT_KEYS,
};

static int32_t logicSortNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SSortLogicNode* pNode = (const SSortLogicNode*)pObj;
  int32_t               code = tlvEncodeObj(pEncoder, LOGIC_SORT_CODE_BASE_NODE, logicNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_SORT_CODE_SORT_KEYS, nodeListToMsg, pNode->pSortKeys);
  }
  return code;
}

static int32_t msgToLogicSortNode(STlvDecoder* pDecoder, void* pObj) {
  SSortLogicNode* pNode = (SSortLogicNode*)pObj;
  int32_t         code = TSDB_CODE_SUCCESS;
  STlv*           pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_SORT_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToLogicNode, &pNode->node);
        break;
      case LOGIC_SORT_CODE_SORT_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pSortKeys);
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  LOGIC_AGG_CODE_BASE_NODE = 1,
  LOGIC_AGG_CODE_GROUP_KEYS,
  LOGIC_AGG_CODE_AGG_FUNCS,
};

static int32_t logicAggNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SAggLogicNode* pNode = (const SAggLogicNode*)pObj;
  int32_t              code = tlvEncodeObj(pEncoder, LOGIC_AGG_CODE_BASE_NODE, logicNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code && pNode->pGroupKeys != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_AGG_CODE_GROUP_KEYS, nodeListToMsg, pNode->pGroupKeys);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pAggFuncs != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_AGG_CODE_AGG_FUNCS, nodeListToMsg, pNode->pAggFuncs);
  }
  return code;
}

static int32_t msgToLogicAggNode(STlvDecoder* pDecoder, void* pObj) {
  SAggLogicNode* pNode = (SAggLogicNode*)pObj;
  int32_t        code = TSDB_CODE_SUCCESS;
  STlv*          pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_AGG_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToLogicNode, &pNode->node);
        break;
      case LOGIC_AGG_CODE_GROUP_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pGroupKeys);
        break;
      case LOGIC_AGG_CODE_AGG_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pAggFuncs);
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  LOGIC_INDEF_CODE_BASE_NODE = 1,
  LOGIC_INDEF_CODE_FUNCS,
};

static int32_t logicIndefRowsFuncNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SIndefRowsFuncLogicNode* pNode = (const SIndefRowsFuncLogicNode*)pObj;
  int32_t                        code = tlvEncodeObj(pEncoder, LOGIC_INDEF_CODE_BASE_NODE, logicNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeObj(pEncoder, LOGIC_INDEF_CODE_FUNCS, nodeListToMsg, pNode->pFuncs);
  }
  return code;
}

static int32_t msgToLogicIndefRowsFuncNode(STlvDecoder* pDecoder, void* pObj) {
  SIndefRowsFuncLogicNode* pNode = (SIndefRowsFuncLogicNode*)pObj;
  int32_t                  code = TSDB_CODE_SUCCESS;
  STlv*                    pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_INDEF_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToLogicNode, &pNode->node);
        break;
      case LOGIC_INDEF_CODE_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pFuncs);
        break;
      default:
        break;
    }
  }
  return code;
}

// Remote JOIN: only the fields the SQL renderer reads (join/sub type + ON
// conditions).  The two child SCAN nodes ride in the base node's pChildren.
enum {
  LOGIC_JOIN_CODE_BASE_NODE = 1,
  LOGIC_JOIN_CODE_JOIN_TYPE,
  LOGIC_JOIN_CODE_SUB_TYPE,
  LOGIC_JOIN_CODE_FULL_ON_COND,
  LOGIC_JOIN_CODE_COL_EQ_COND,
  LOGIC_JOIN_CODE_IS_CROSS_JOIN,
  LOGIC_JOIN_CODE_SCALAR_SUBQUERY_JOIN,
  LOGIC_JOIN_CODE_COUNT_ONLY,
  LOGIC_JOIN_CODE_COUNT_TS_SET,
  LOGIC_JOIN_CODE_COUNT_TS_COUNTED,
};

static int32_t logicJoinNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SJoinLogicNode* pNode = (const SJoinLogicNode*)pObj;
  int32_t               code = tlvEncodeObj(pEncoder, LOGIC_JOIN_CODE_BASE_NODE, logicNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, LOGIC_JOIN_CODE_JOIN_TYPE, pNode->joinType);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeEnum(pEncoder, LOGIC_JOIN_CODE_SUB_TYPE, pNode->subType);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pFullOnCond != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_JOIN_CODE_FULL_ON_COND, nodeToMsg, pNode->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pColEqCond != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_JOIN_CODE_COL_EQ_COND, nodeToMsg, pNode->pColEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, LOGIC_JOIN_CODE_IS_CROSS_JOIN, pNode->isCrossJoin);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->scalarSubqueryJoin) {
    code = tlvEncodeBool(pEncoder, LOGIC_JOIN_CODE_SCALAR_SUBQUERY_JOIN, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->countOnly) {
    code = tlvEncodeBool(pEncoder, LOGIC_JOIN_CODE_COUNT_ONLY, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->countOnlyTsSet) {
    code = tlvEncodeBool(pEncoder, LOGIC_JOIN_CODE_COUNT_TS_SET, true);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->countOnlyTsCounted) {
    code = tlvEncodeBool(pEncoder, LOGIC_JOIN_CODE_COUNT_TS_COUNTED, true);
  }
  return code;
}

static int32_t msgToLogicJoinNode(STlvDecoder* pDecoder, void* pObj) {
  SJoinLogicNode* pNode = (SJoinLogicNode*)pObj;
  int32_t         code = TSDB_CODE_SUCCESS;
  STlv*           pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_JOIN_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToLogicNode, &pNode->node);
        break;
      case LOGIC_JOIN_CODE_JOIN_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->joinType, sizeof(pNode->joinType));
        break;
      case LOGIC_JOIN_CODE_SUB_TYPE:
        code = tlvDecodeEnum(pTlv, &pNode->subType, sizeof(pNode->subType));
        break;
      case LOGIC_JOIN_CODE_FULL_ON_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pFullOnCond);
        break;
      case LOGIC_JOIN_CODE_COL_EQ_COND:
        code = msgToNodeFromTlv(pTlv, (void**)&pNode->pColEqCond);
        break;
      case LOGIC_JOIN_CODE_IS_CROSS_JOIN:
        code = tlvDecodeBool(pTlv, &pNode->isCrossJoin);
        break;
      case LOGIC_JOIN_CODE_SCALAR_SUBQUERY_JOIN:
        code = tlvDecodeBool(pTlv, &pNode->scalarSubqueryJoin);
        break;
      case LOGIC_JOIN_CODE_COUNT_ONLY:
        code = tlvDecodeBool(pTlv, &pNode->countOnly);
        break;
      case LOGIC_JOIN_CODE_COUNT_TS_SET:
        code = tlvDecodeBool(pTlv, &pNode->countOnlyTsSet);
        break;
      case LOGIC_JOIN_CODE_COUNT_TS_COUNTED:
        code = tlvDecodeBool(pTlv, &pNode->countOnlyTsCounted);
        break;
      default:
        break;
    }
  }
  return code;
}

// Remote PARTITION (FQ pushdown): the SQL renderer reads pPartitionKeys (GROUP
// BY) and pAggFuncs (when the partition node carries its own aggregates).  The
// child SCAN rides in the base node's pChildren.
enum {
  LOGIC_PARTITION_CODE_BASE_NODE = 1,
  LOGIC_PARTITION_CODE_PARTITION_KEYS,
  LOGIC_PARTITION_CODE_AGG_FUNCS,
  LOGIC_PARTITION_CODE_PHASED_MODE,
  LOGIC_PARTITION_CODE_EXTWIN_GROUP_BATCH,
  LOGIC_PARTITION_CODE_PARTITION_FIRST_AGG,
};

static int32_t logicPartitionNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SPartitionLogicNode* pNode = (const SPartitionLogicNode*)pObj;
  int32_t code = tlvEncodeObj(pEncoder, LOGIC_PARTITION_CODE_BASE_NODE, logicNodeToMsg, &pNode->node);
  if (TSDB_CODE_SUCCESS == code && pNode->pPartitionKeys != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_PARTITION_CODE_PARTITION_KEYS, nodeListToMsg, pNode->pPartitionKeys);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->pAggFuncs != NULL) {
    code = tlvEncodeObj(pEncoder, LOGIC_PARTITION_CODE_AGG_FUNCS, nodeListToMsg, pNode->pAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, LOGIC_PARTITION_CODE_PHASED_MODE,
                         pNode->phasedMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeBool(pEncoder, LOGIC_PARTITION_CODE_EXTWIN_GROUP_BATCH,
                         pNode->extWinGroupBatch);
  }
  if (TSDB_CODE_SUCCESS == code && pNode->partitionFirstAgg) {
    code = tlvEncodeBool(pEncoder, LOGIC_PARTITION_CODE_PARTITION_FIRST_AGG,
                         pNode->partitionFirstAgg);
  }
  return code;
}

static int32_t msgToLogicPartitionNode(STlvDecoder* pDecoder, void* pObj) {
  SPartitionLogicNode* pNode = (SPartitionLogicNode*)pObj;
  int32_t              code = TSDB_CODE_SUCCESS;
  STlv*                pTlv = NULL;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case LOGIC_PARTITION_CODE_BASE_NODE:
        code = tlvDecodeObjFromTlv(pTlv, msgToLogicNode, &pNode->node);
        break;
      case LOGIC_PARTITION_CODE_PARTITION_KEYS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pPartitionKeys);
        break;
      case LOGIC_PARTITION_CODE_AGG_FUNCS:
        code = msgToNodeListFromTlv(pTlv, (void**)&pNode->pAggFuncs);
        break;
      case LOGIC_PARTITION_CODE_PHASED_MODE:
        code = tlvDecodeBool(pTlv, &pNode->phasedMode);
        break;
      case LOGIC_PARTITION_CODE_PARTITION_FIRST_AGG:
        code = tlvDecodeBool(pTlv, &pNode->partitionFirstAgg);
        break;
      case LOGIC_PARTITION_CODE_EXTWIN_GROUP_BATCH:
        code = tlvDecodeBool(pTlv, &pNode->extWinGroupBatch);
        break;
      default:
        break;
    }
  }
  return code;
}

enum {
  REFERENCE_DECL_CODE_ALIAS = 1,
  REFERENCE_DECL_CODE_SOURCE,
  REFERENCE_DECL_CODE_DATABASE,
  REFERENCE_DECL_CODE_SCHEMA,
  REFERENCE_DECL_CODE_OBJECT,
  REFERENCE_DECL_CODE_TIME_COLUMN,
  REFERENCE_DECL_CODE_SOURCE_TYPE,
};

static int32_t referenceDeclToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SReferenceEntry* pEntry = &((const SReferenceDeclNode*)pObj)->entry;
  int32_t code = TSDB_CODE_SUCCESS;
  if (code == TSDB_CODE_SUCCESS) code = tlvEncodeCStr(pEncoder, REFERENCE_DECL_CODE_ALIAS, pEntry->alias);
  if (code == TSDB_CODE_SUCCESS) code = tlvEncodeCStr(pEncoder, REFERENCE_DECL_CODE_SOURCE, pEntry->sourceName);
  if (code == TSDB_CODE_SUCCESS) code = tlvEncodeCStr(pEncoder, REFERENCE_DECL_CODE_DATABASE, pEntry->dbName);
  if (code == TSDB_CODE_SUCCESS) code = tlvEncodeCStr(pEncoder, REFERENCE_DECL_CODE_SCHEMA, pEntry->schemaName);
  if (code == TSDB_CODE_SUCCESS) code = tlvEncodeCStr(pEncoder, REFERENCE_DECL_CODE_OBJECT, pEntry->objectName);
  if (code == TSDB_CODE_SUCCESS) code = tlvEncodeCStr(pEncoder, REFERENCE_DECL_CODE_TIME_COLUMN, pEntry->timeColumn);
  if (code == TSDB_CODE_SUCCESS) code = tlvEncodeI8(pEncoder, REFERENCE_DECL_CODE_SOURCE_TYPE, pEntry->sourceType);
  return code;
}

static int32_t msgToReferenceDecl(STlvDecoder* pDecoder, void* pObj) {
  SReferenceEntry* pEntry = &((SReferenceDeclNode*)pObj)->entry;
  STlv* pTlv = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  tlvForEach(pDecoder, pTlv, code) {
    switch (pTlv->type) {
      case REFERENCE_DECL_CODE_ALIAS: code = tlvDecodeCStr(pTlv, pEntry->alias, sizeof(pEntry->alias)); break;
      case REFERENCE_DECL_CODE_SOURCE: code = tlvDecodeCStr(pTlv, pEntry->sourceName, sizeof(pEntry->sourceName)); break;
      case REFERENCE_DECL_CODE_DATABASE: code = tlvDecodeCStr(pTlv, pEntry->dbName, sizeof(pEntry->dbName)); break;
      case REFERENCE_DECL_CODE_SCHEMA: code = tlvDecodeCStr(pTlv, pEntry->schemaName, sizeof(pEntry->schemaName)); break;
      case REFERENCE_DECL_CODE_OBJECT: code = tlvDecodeCStr(pTlv, pEntry->objectName, sizeof(pEntry->objectName)); break;
      case REFERENCE_DECL_CODE_TIME_COLUMN: code = tlvDecodeCStr(pTlv, pEntry->timeColumn, sizeof(pEntry->timeColumn)); break;
      case REFERENCE_DECL_CODE_SOURCE_TYPE: code = tlvDecodeI8(pTlv, &pEntry->sourceType); break;
      default: break;
    }
  }
  return code;
}

static int32_t specificNodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  // nodesWarn("specificNodeToMsg node = %s, before tlv count = %d", nodesNodeName(nodeType(pObj)), pEncoder->tlvCount);
  int32_t code = TSDB_CODE_SUCCESS;
  switch (nodeType(pObj)) {
    case QUERY_NODE_REFERENCE_DECL:
      code = referenceDeclToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_OUTER_REF:
      code = outerRefNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_CORRELATION_PARAM:
      code = correlationParamNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
      code = correlationParamBindingNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_CORRELATED_SUBQUERY:
      code = correlatedSubqueryNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_CORRELATION_TEMPLATE:
      code = correlationTemplateNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      code = correlationTimeRangeInitNodeToMsg(pObj, pEncoder);
      break;

    case QUERY_NODE_COLUMN:
      code = columnNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_VALUE:
      code = valueNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_OPERATOR:
      code = operatorNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LOGIC_CONDITION:
      code = logicConditionNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_FUNCTION:
      code = functionNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_ORDER_BY_EXPR:
      code = orderByExprNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_GROUPING_SET:
      code = groupingSetNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LIMIT:
      code = limitNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_NODE_LIST:
      code = nodeListNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_TARGET:
      code = targetNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_TIME_RANGE:
      code = timeRangeNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_DATABLOCK_DESC:
      code = dataBlockDescNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_SLOT_DESC:
      code = slotDescNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_DOWNSTREAM_SOURCE:
      code = downstreamSourceNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LEFT_VALUE:
      break;
    case QUERY_NODE_TAG_REF_COLUMN:
      code = tagRefColumnToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_WHEN_THEN:
      code = whenThenNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_CASE_WHEN:
      code = caseWhenNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_WINDOW_OFFSET:
      code = windowOffsetNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_SQL_WINDOW_SPEC:
      code = sqlWindowSpecNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_SQL_WINDOW_FRAME:
      code = sqlWindowFrameNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_SQL_NAMED_WINDOW:
      code = sqlNamedWindowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_REMOTE_VALUE:
      code = remoteValueNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_REMOTE_VALUE_LIST:
      code = remoteValueListNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_REMOTE_ROW:
      code = remoteRowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      code = remoteZeroRowsNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_REMOTE_TABLE:
      code = remoteTableNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      code = physiTagScanNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      code = physiScanNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
      code = physiLastRowScanNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      code = physiTableScanNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      code = physiSysTableScanNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      code = physiProjectNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      code = physiMergeJoinNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
      code = physiHashJoinNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
      code = physiHashJoinNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      code = physiAggNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      code = physiExchangeNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      code = physiMergeNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      code = physiSortNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
      code = physiWindowFuncNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER:
      code = physiDistinctFilterNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      code = physiIntervalNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      code = physiFillNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      code = physiSessionWindowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      code = physiExternalWindowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      code = physiStateWindowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
      code = physiEventWindowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
      code = physiCountWindowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
      code = physiRowsetSourceNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
      code = physiAnomalyWindowNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      code = physiPartitionNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
      code = physiIndefRowsFuncNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      code = physiInterpFuncNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
      code = physiForecastFuncNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      code = physiDispatchNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
      code = physiSharderNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
      code = physiQueryInsertNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
      code = physiDeleteNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      code = physiGroupCacheNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      code = physiDynQueryCtrlNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      code = physiVirtualTableScanNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      code = physiTagRefSourceNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      code = federatedScanPhysiNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_EXTERNAL_TABLE:
      code = extTableNodeToMsg(pObj, pEncoder);
      break;
    // FQ remotePlan logic-plan operators (serialized as the FedScan pRemotePlan sub-tree).
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      code = logicScanNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      code = logicProjectNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LOGIC_PLAN_SORT:
      code = logicSortNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LOGIC_PLAN_AGG:
      code = logicAggNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      code = logicIndefRowsFuncNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      code = logicJoinNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      code = logicPartitionNodeToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      code = subplanToMsg(pObj, pEncoder);
      break;
    case QUERY_NODE_PHYSICAL_PLAN:
      code = queryPlanToMsg(pObj, pEncoder);
      break;
    default:
      break;
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("specificNodeToMsg error node = %s", nodesNodeName(nodeType(pObj)));
  }
  // nodesWarn("specificNodeToMsg node = %s, after tlv count = %d", nodesNodeName(nodeType(pObj)), pEncoder->tlvCount);
  return code;
}

static int32_t msgToSpecificNode(STlvDecoder* pDecoder, void* pObj) {
  int32_t code = TSDB_CODE_SUCCESS;
  switch (nodeType(pObj)) {
    case QUERY_NODE_REFERENCE_DECL:
      code = msgToReferenceDecl(pDecoder, pObj);
      break;
    case QUERY_NODE_OUTER_REF:
      code = msgToOuterRefNode(pDecoder, pObj);
      break;
    case QUERY_NODE_CORRELATION_PARAM:
      code = msgToCorrelationParamNode(pDecoder, pObj);
      break;
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
      code = msgToCorrelationParamBindingNode(pDecoder, pObj);
      break;
    case QUERY_NODE_CORRELATED_SUBQUERY:
      code = msgToCorrelatedSubqueryNode(pDecoder, pObj);
      break;
    case QUERY_NODE_CORRELATION_TEMPLATE:
      code = msgToCorrelationTemplateNode(pDecoder, pObj);
      break;
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      code = msgToCorrelationTimeRangeInitNode(pDecoder, pObj);
      break;

    case QUERY_NODE_COLUMN:
      code = msgToColumnNode(pDecoder, pObj);
      break;
    case QUERY_NODE_VALUE:
      code = msgToValueNode(pDecoder, pObj);
      break;
    case QUERY_NODE_OPERATOR:
      code = msgToOperatorNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LOGIC_CONDITION:
      code = msgToLogicConditionNode(pDecoder, pObj);
      break;
    case QUERY_NODE_FUNCTION:
      code = msgToFunctionNode(pDecoder, pObj);
      break;
    case QUERY_NODE_ORDER_BY_EXPR:
      code = msgToOrderByExprNode(pDecoder, pObj);
      break;
    case QUERY_NODE_GROUPING_SET:
      code = msgToGroupingSetNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LIMIT:
      code = msgToLimitNode(pDecoder, pObj);
      break;
    case QUERY_NODE_NODE_LIST:
      code = msgToNodeListNode(pDecoder, pObj);
      break;
    case QUERY_NODE_TARGET:
      code = msgToTargetNode(pDecoder, pObj);
      break;
    case QUERY_NODE_TIME_RANGE:
      code = msgToTimeRangeNode(pDecoder, pObj);
      break;
    case QUERY_NODE_DATABLOCK_DESC:
      code = msgToDataBlockDescNode(pDecoder, pObj);
      break;
    case QUERY_NODE_SLOT_DESC:
      code = msgToSlotDescNode(pDecoder, pObj);
      break;
    case QUERY_NODE_DOWNSTREAM_SOURCE:
      code = msgToDownstreamSourceNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LEFT_VALUE:
      break;
    case QUERY_NODE_TAG_REF_COLUMN:
      code = msgToTagRefColumn(pDecoder, pObj);
      break;
    case QUERY_NODE_WHEN_THEN:
      code = msgToWhenThenNode(pDecoder, pObj);
      break;
    case QUERY_NODE_CASE_WHEN:
      code = msgToCaseWhenNode(pDecoder, pObj);
      break;
    case QUERY_NODE_WINDOW_OFFSET:
      code = msgToWindowOffsetNode(pDecoder, pObj);
      break;
    case QUERY_NODE_SQL_WINDOW_SPEC:
      code = msgToSqlWindowSpecNode(pDecoder, pObj);
      break;
    case QUERY_NODE_SQL_WINDOW_FRAME:
      code = msgToSqlWindowFrameNode(pDecoder, pObj);
      break;
    case QUERY_NODE_SQL_NAMED_WINDOW:
      code = msgToSqlNamedWindowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_REMOTE_VALUE:
      code = msgToRemoteValueNode(pDecoder, pObj);
      break;
    case QUERY_NODE_REMOTE_VALUE_LIST:
      code = msgToRemoteValueListNode(pDecoder, pObj);
      break;
    case QUERY_NODE_REMOTE_ROW:
      code = msgToRemoteRowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      code = msgToRemoteZeroRowsNode(pDecoder, pObj);
      break;
    case QUERY_NODE_REMOTE_TABLE:
      code = msgToRemoteTableNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      code = msgToPhysiTagScanNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      code = msgToPhysiScanNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
      code = msgToPhysiLastRowScanNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      code = msgToPhysiTableScanNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      code = msgToPhysiSysTableScanNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      code = msgToPhysiProjectNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      code = msgToPhysiMergeJoinNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
      code = msgToPhysiHashJoinNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
      code = msgToPhysiHashJoinNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      code = msgToPhysiAggNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      code = msgToPhysiExchangeNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      code = msgToPhysiMergeNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      code = msgToPhysiSortNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
      code = msgToPhysiWindowFuncNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER:
      code = msgToPhysiDistinctFilterNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      code = msgToPhysiIntervalNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      code = msgToPhysiFillNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      code = msgToPhysiSessionWindowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      code = msgToPhysiExternalWindowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      code = msgToPhysiStateWindowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
      code = msgToPhysiEventWindowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
      code = msgToPhysiCountWindowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
      code = msgToPhysiRowsetSourceNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
      code = msgToPhysiAnomalyWindowNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      code = msgToPhysiPartitionNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
      code = msgToPhysiIndefRowsFuncNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      code = msgToPhysiInterpFuncNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
      code = msgToPhysiForecastFuncNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      code = msgToPhysiDispatchNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
      code = msgToPhysiSharderNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
      code = msgToPhysiQueryInsertNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
      code = msgToPhysiDeleteNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      code = msgToPhysiGroupCacheNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      code = msgToPhysiDynQueryCtrlNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      code = msgToPhysiVirtualTableScanNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      code = msgToPhysiTagRefSourceNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      code = msgToFederatedScanPhysiNode(pDecoder, pObj);
      break;
    case QUERY_NODE_EXTERNAL_TABLE:
      code = msgToExtTableNode(pDecoder, pObj);
      break;
    // FQ remotePlan logic-plan operators (serialized as the FedScan pRemotePlan sub-tree).
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      code = msgToLogicScanNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      code = msgToLogicProjectNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LOGIC_PLAN_SORT:
      code = msgToLogicSortNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LOGIC_PLAN_AGG:
      code = msgToLogicAggNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      code = msgToLogicIndefRowsFuncNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      code = msgToLogicJoinNode(pDecoder, pObj);
      break;
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      code = msgToLogicPartitionNode(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      code = msgToSubplan(pDecoder, pObj);
      break;
    case QUERY_NODE_PHYSICAL_PLAN:
      code = msgToQueryPlan(pDecoder, pObj);
      break;
    default:
      code = TSDB_CODE_INVALID_MSG;
      break;
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("msgToSpecificNode error node = %s", nodesNodeName(nodeType(pObj)));
  }
  return code;
}

static int32_t nodeToMsg(const void* pObj, STlvEncoder* pEncoder) {
  if (nodeType(pObj) == QUERY_NODE_VALUE && nodesIsBinaryLiteralDecimal((const SValueNode*)pObj)) {
    const SValueNode* value = (const SValueNode*)pObj;
    int8_t type = value->node.resType.type;
    int32_t bytes = type == TSDB_DATA_TYPE_DECIMAL64 ? DECIMAL64_BYTES : DECIMAL128_BYTES;
    if (IS_VAL_UNSET(value->flag) || value->node.resType.bytes != bytes ||
        (type == TSDB_DATA_TYPE_DECIMAL && value->datum.p == NULL)) {
      return TSDB_CODE_INVALID_PARA;
    }
    return tlvEncodeObj(pEncoder, QUERY_NODE_BINARY_LITERAL_VALUE_WIRE, specificNodeToMsg, pObj);
  }
  if (nodeType(pObj) == QUERY_NODE_VALUE && nodesIsBinaryLiteralDatum((const SValueNode*)pObj)) {
    const SValueNode* value = (const SValueNode*)pObj;
    bool blob = IS_STR_DATA_BLOB(value->node.resType.type);
    int32_t header = blob ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
    int32_t limit = blob ? TSDB_MAX_BLOB_LEN : TSDB_MAX_BINARY_LEN;
    int32_t capacity = value->node.resType.bytes;
    if (value->datum.p == NULL || capacity < header || capacity > limit || IS_VAL_UNSET(value->flag)) {
      return TSDB_CODE_INVALID_PARA;
    }
    uint32_t len = blob ? blobDataLen(value->datum.p) : varDataLen(value->datum.p);
    if (len > (uint32_t)(capacity - header) ||
        (value->node.resType.type == TSDB_DATA_TYPE_NCHAR && len % TSDB_NCHAR_SIZE != 0)) {
      return TSDB_CODE_INVALID_PARA;
    }
    return tlvEncodeObj(pEncoder, QUERY_NODE_BINARY_LITERAL_VALUE_WIRE, specificNodeToMsg, pObj);
  }
  return tlvEncodeObj(pEncoder, nodeType(pObj), specificNodeToMsg, pObj);
}

static int32_t makeWireNode(int16_t type, SNode** pNode) {
  return nodesMakeNode(type == QUERY_NODE_BINARY_LITERAL_VALUE_WIRE ? QUERY_NODE_VALUE : type, pNode);
}

static int32_t msgToNode(STlvDecoder* pDecoder, void** pObj) {
  static threadlocal int32_t depth = 0;
  if (depth >= 64) return TSDB_CODE_INVALID_MSG_LEN;
  ++depth;
  STlv* pTlv = NULL;
  int32_t code = tlvGetNextTlv(pDecoder, &pTlv);
  if (code == TSDB_CODE_SUCCESS && pTlv == NULL) code = TSDB_CODE_INVALID_MSG_LEN;
  if (code == TSDB_CODE_SUCCESS) {
    code = tlvDecodeDynObjFromTlv(pTlv, makeWireNode, msgToSpecificNode, pObj);
  }
  if (code == TSDB_CODE_SUCCESS && pTlv->type == QUERY_NODE_BINARY_LITERAL_VALUE_WIRE) {
    SValueNode* value = (SValueNode*)*pObj;
    if (nodesIsBinaryLiteralDecimal(value)) {
      int8_t type = value->node.resType.type;
      int32_t bytes = type == TSDB_DATA_TYPE_DECIMAL64 ? DECIMAL64_BYTES : DECIMAL128_BYTES;
      if (IS_VAL_UNSET(value->flag) || value->node.resType.bytes != bytes ||
          (type == TSDB_DATA_TYPE_DECIMAL && value->datum.p == NULL)) {
        code = TSDB_CODE_INVALID_MSG;
      }
    } else if (!nodesIsBinaryLiteralDatum(value) || IS_VAL_UNSET(value->flag) || value->datum.p == NULL) {
      code = TSDB_CODE_INVALID_MSG;
    } else {
      bool blob = IS_STR_DATA_BLOB(value->node.resType.type);
      int32_t header = blob ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
      int32_t limit = blob ? TSDB_MAX_BLOB_LEN : TSDB_MAX_BINARY_LEN;
      int32_t capacity = value->node.resType.bytes;
      uint32_t len = blob ? blobDataLen(value->datum.p) : varDataLen(value->datum.p);
      if (capacity < header || capacity > limit || len > (uint32_t)(capacity - header) ||
          (value->node.resType.type == TSDB_DATA_TYPE_NCHAR && len % TSDB_NCHAR_SIZE != 0)) {
        code = TSDB_CODE_INVALID_MSG_LEN;
      }
    }
  }
  if (code != TSDB_CODE_SUCCESS && pTlv != NULL && pTlv->type == QUERY_NODE_BINARY_LITERAL_VALUE_WIRE) {
    nodesDestroyNode(*pObj);
    *pObj = NULL;
  }
  --depth;
  return code;
}

static int32_t msgToNodeFromTlv(STlv* pTlv, void** pObj) {
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  return msgToNode(&decoder, pObj);
}

static bool isValidParaExecInput(EParaExecInput inputType) {
  return inputType >= PARA_EXEC_NONE && inputType <= PARA_EXEC_BLOCK_RANGE;
}

static bool isValidParaExecMethod(EParaExecMethod inputMethod) {
  return inputMethod >= PARA_METHOD_RANGE && inputMethod <= PARA_METHOD_METADATA;
}

static bool isValidParaFetchMode(EParaFetchMode fetchMode) {
  return fetchMode >= PARA_FETCH_SINGLE && fetchMode <= PARA_FETCH_ORDERED;
}

static bool isValidOutputShardMode(EOutputShardMode outputMode) {
  return outputMode >= OUTPUT_SHARD_NONE && outputMode <= OUTPUT_SHARD_ROUND_ROBIN;
}

static bool isValidLocalMergeScope(ELocalMergeScope scope) {
  return scope >= LOCAL_MERGE_NONE && scope <= LOCAL_MERGE_DNODE_VNODE_TASKS;
}

static bool isValidLocalMergeRole(ELocalMergeRole role) {
  return role >= LOCAL_MERGE_ROLE_NONE && role <= LOCAL_MERGE_ROLE_CONSUMER;
}

static int32_t validateParaRange(const SParaRange* pRange) {
  if (NULL == pRange || !isValidParaExecInput(pRange->type)) {
    return TSDB_CODE_INVALID_MSG;
  }

  switch (pRange->type) {
    case PARA_EXEC_NONE:
      return pRange->tableListVersion == 0 && pRange->range.ordinal.begin == 0 && pRange->range.ordinal.end == 0
                 ? TSDB_CODE_SUCCESS
                 : TSDB_CODE_INVALID_MSG;
    case PARA_EXEC_TABLE:
    case PARA_EXEC_GROUP:
      return pRange->tableListVersion > 0 && pRange->range.ordinal.begin >= 0 &&
                     pRange->range.ordinal.end >= pRange->range.ordinal.begin
                 ? TSDB_CODE_SUCCESS
                 : TSDB_CODE_INVALID_MSG;
    case PARA_EXEC_TIME_RANGE:
      return 0 == pRange->tableListVersion && pRange->range.timeRange.begin < pRange->range.timeRange.endExclusive
                 ? TSDB_CODE_SUCCESS
                 : TSDB_CODE_INVALID_MSG;
    case PARA_EXEC_EXCHANGE:
      return 0 == pRange->tableListVersion && pRange->range.ordinal.begin >= 0 &&
                     pRange->range.ordinal.begin < INT32_MAX &&
                     pRange->range.ordinal.end == pRange->range.ordinal.begin + 1
                 ? TSDB_CODE_SUCCESS
                 : TSDB_CODE_INVALID_MSG;
    case PARA_EXEC_BLOCK_RANGE:
      return pRange->tableListVersion > 0 && pRange->range.blockRange.begin <= pRange->range.blockRange.end
                 ? TSDB_CODE_SUCCESS
                 : TSDB_CODE_INVALID_MSG;
    default:
      return TSDB_CODE_INVALID_MSG;
  }
}

static bool isValidOutputDimType(EOutputDimType type) {
  return OUTPUT_DIM_NONE == type || OUTPUT_DIM_TABLE == type || OUTPUT_DIM_COLUMN == type || OUTPUT_DIM_TAG == type;
}

static int32_t validateParaExecDesc(const SParaExecDesc* pPara) {
  if (NULL == pPara || !isValidParaExecInput(pPara->inputType) || !isValidParaExecMethod(pPara->inputMethod) ||
      !isValidOutputShardMode(pPara->outputMode) || !isValidParaFetchMode(pPara->fetchMode) ||
      !isValidLocalMergeScope(pPara->localMergeScope) || !isValidLocalMergeRole(pPara->localMergeRole)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if ((pPara->outputDimValid &&
       (!isValidOutputDimType(pPara->outputDim.type) || pPara->outputDim.numColumns < 0 ||
        pPara->outputDim.numColumns > PARA_OUTPUT_DIM_MAX_COLUMNS)) ||
      (pPara->parentParaSuggestValid &&
       (!isValidOutputDimType(pPara->parentParaSuggest.type) || pPara->parentParaSuggest.numColumns < 0 ||
        pPara->parentParaSuggest.numColumns > PARA_OUTPUT_DIM_MAX_COLUMNS))) {
    return TSDB_CODE_INVALID_MSG;
  }

  if (pPara->enabled) {
    // A count of 0 means "this node decides how many" (auto parallelism); a negative count is
    // never valid. Everything else about the contract must still be fully specified.
    if (pPara->maxParaCount < 0 ||
        !((pPara->inputType == PARA_EXEC_TABLE &&
           (pPara->inputMethod == PARA_METHOD_RANGE || pPara->inputMethod == PARA_METHOD_METADATA)) ||
          (pPara->inputType == PARA_EXEC_GROUP &&
           (pPara->inputMethod == PARA_METHOD_RANGE || pPara->inputMethod == PARA_METHOD_HASH)) ||
          (pPara->inputType == PARA_EXEC_TIME_RANGE && pPara->inputMethod == PARA_METHOD_RANGE) ||
          (pPara->inputType == PARA_EXEC_BLOCK_RANGE && pPara->inputMethod == PARA_METHOD_RANGE) ||
          (pPara->inputType == PARA_EXEC_EXCHANGE && pPara->inputMethod == PARA_METHOD_HASH)) ||
        (pPara->replayOutput && pPara->outputMode != OUTPUT_SHARD_KEEP_INPUT)) {
      return TSDB_CODE_INVALID_MSG;
    }
  } else if (!pPara->dynamicShards &&
             (pPara->inputType != PARA_EXEC_NONE || pPara->maxParaCount != 0 || pPara->force ||
              pPara->allowAdjust || pPara->forceDownstreamSameNode || pPara->serverSelectDimension ||
              pPara->serverSelectOutputMode || pPara->outputMode != OUTPUT_SHARD_NONE ||
              pPara->replayOutput || pPara->fetchMode != PARA_FETCH_SINGLE)) {
    /*
     * A dynamic-shard descriptor carries the runtime decision (shard count and input dimension)
     * without being an execution-parallelism cut of its own. Every other disabled descriptor
     * must stay empty so a stale contract is never mistaken for a decision.
     */
    return TSDB_CODE_INVALID_MSG;
  }

  if (pPara->localMergeScope == LOCAL_MERGE_NONE) {
    if (pPara->localMergeRole != LOCAL_MERGE_ROLE_NONE || pPara->localMergeFunctionId != 0 ||
        pPara->localMergeReducerId != LOCAL_MERGE_REDUCER_NONE) {
      return TSDB_CODE_INVALID_MSG;
    }
  } else if ((pPara->localMergeRole != LOCAL_MERGE_ROLE_PRODUCER &&
              pPara->localMergeRole != LOCAL_MERGE_ROLE_CONSUMER) ||
             pPara->localMergeFunctionId <= 0 || pPara->localMergeReducerId <= LOCAL_MERGE_REDUCER_NONE) {
    return TSDB_CODE_INVALID_MSG;
  }

  if (NULL != pPara->pGroupKeySlots &&
      (!pPara->enabled || pPara->outputMode != OUTPUT_SHARD_HASH_GROUP ||
       pPara->pGroupKeySlots->elemSize != sizeof(int16_t) || taosArrayGetSize(pPara->pGroupKeySlots) <= 0)) {
    return TSDB_CODE_INVALID_MSG;
  }

  return validateParaRange(&pPara->localMergeRange);
}

static int32_t validateExchangeParaContract(const SExchangeParaContract* pContract) {
  int32_t code = validateParaExecDesc(&pContract->para);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (!pContract->para.enabled) {
    return !pContract->outputShardRequired && !pContract->outputShardCanKeepInput &&
                   !pContract->outputShardCanStaticRoute && !pContract->dynamicAdjustAllowed &&
                   !pContract->exchangeFetchConcurrent && !pContract->exchangeFetchOrdered
               ? TSDB_CODE_SUCCESS
               : TSDB_CODE_INVALID_MSG;
  }

  return pContract->outputShardRequired == (pContract->para.outputMode != OUTPUT_SHARD_NONE) &&
                 pContract->outputShardCanKeepInput == (pContract->para.outputMode == OUTPUT_SHARD_KEEP_INPUT) &&
                 pContract->outputShardCanStaticRoute == (pContract->para.outputMode == OUTPUT_SHARD_STATIC_ROUTE) &&
                 pContract->dynamicAdjustAllowed == pContract->para.allowAdjust &&
                 pContract->exchangeFetchConcurrent == (pContract->para.fetchMode == PARA_FETCH_CONCURRENT) &&
                 pContract->exchangeFetchOrdered == (pContract->para.fetchMode == PARA_FETCH_ORDERED)
             ? TSDB_CODE_SUCCESS
             : TSDB_CODE_INVALID_MSG;
}

static bool paraExecDescEqual(const SParaExecDesc* pLeft, const SParaExecDesc* pRight) {
  if (pLeft->enabled != pRight->enabled || pLeft->force != pRight->force ||
      pLeft->serverSelectDimension != pRight->serverSelectDimension ||
      pLeft->serverSelectOutputMode != pRight->serverSelectOutputMode || pLeft->inputType != pRight->inputType ||
      pLeft->inputMethod != pRight->inputMethod || pLeft->maxParaCount != pRight->maxParaCount ||
      pLeft->allowAdjust != pRight->allowAdjust ||
      pLeft->forceDownstreamSameNode != pRight->forceDownstreamSameNode || pLeft->outputMode != pRight->outputMode ||
      pLeft->fetchMode != pRight->fetchMode || pLeft->localMergeScope != pRight->localMergeScope ||
      pLeft->localMergeRole != pRight->localMergeRole || pLeft->localMergeFunctionId != pRight->localMergeFunctionId ||
      pLeft->localMergeReducerId != pRight->localMergeReducerId ||
      pLeft->localMergeRange.type != pRight->localMergeRange.type ||
      pLeft->localMergeRange.tableListVersion != pRight->localMergeRange.tableListVersion ||
      pLeft->outputDimValid != pRight->outputDimValid || pLeft->outputDim.type != pRight->outputDim.type ||
      pLeft->outputDim.numColumns != pRight->outputDim.numColumns ||
      pLeft->parentParaSuggestValid != pRight->parentParaSuggestValid ||
      pLeft->parentParaSuggest.type != pRight->parentParaSuggest.type ||
      pLeft->parentParaSuggest.numColumns != pRight->parentParaSuggest.numColumns ||
      pLeft->isRoot != pRight->isRoot || pLeft->replayOutput != pRight->replayOutput) {
    return false;
  }
  if (pLeft->outputDimValid &&
      (pLeft->outputDim.numColumns != pRight->outputDim.numColumns ||
       0 != memcmp(pLeft->outputDim.columns, pRight->outputDim.columns,
                   sizeof(int16_t) * pLeft->outputDim.numColumns))) {
    return false;
  }
  if (pLeft->parentParaSuggestValid &&
      (pLeft->parentParaSuggest.numColumns != pRight->parentParaSuggest.numColumns ||
       0 != memcmp(pLeft->parentParaSuggest.columns, pRight->parentParaSuggest.columns,
                   sizeof(int16_t) * pLeft->parentParaSuggest.numColumns))) {
    return false;
  }

  if ((NULL == pLeft->pGroupKeySlots) != (NULL == pRight->pGroupKeySlots)) {
    return false;
  }
  if (NULL != pLeft->pGroupKeySlots &&
      (pLeft->pGroupKeySlots->elemSize != pRight->pGroupKeySlots->elemSize ||
       taosArrayGetSize(pLeft->pGroupKeySlots) != taosArrayGetSize(pRight->pGroupKeySlots) ||
       0 != memcmp(pLeft->pGroupKeySlots->pData, pRight->pGroupKeySlots->pData,
                   pLeft->pGroupKeySlots->elemSize * taosArrayGetSize(pLeft->pGroupKeySlots)))) {
    return false;
  }
  if (PARA_EXEC_TIME_RANGE == pLeft->localMergeRange.type) {
    return pLeft->localMergeRange.range.timeRange.begin == pRight->localMergeRange.range.timeRange.begin &&
           pLeft->localMergeRange.range.timeRange.endExclusive == pRight->localMergeRange.range.timeRange.endExclusive;
  }
  return pLeft->localMergeRange.range.ordinal.begin == pRight->localMergeRange.range.ordinal.begin &&
         pLeft->localMergeRange.range.ordinal.end == pRight->localMergeRange.range.ordinal.end;
}

static int32_t collectEnabledSubplanParaNode(const SPhysiNode* pNode, const SParaExecDesc** ppPara) {
  if (NULL == pNode || NULL == ppPara) {
    return TSDB_CODE_INVALID_MSG;
  }

  if (pNode->paraPlan.para.enabled) {
    if (NULL != *ppPara) {
      return TSDB_CODE_INVALID_MSG;
    }
    *ppPara = &pNode->paraPlan.para;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = collectEnabledSubplanParaNode((const SPhysiNode*)pChild, ppPara);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t validateSubplanParaContract(const SSubplan* pSubplan) {
  if (NULL == pSubplan) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (NULL == pSubplan->pNode) {
    return pSubplan->para.enabled ? TSDB_CODE_INVALID_MSG : TSDB_CODE_SUCCESS;
  }

  const SParaExecDesc* pOperatorPara = NULL;
  int32_t code = collectEnabledSubplanParaNode(pSubplan->pNode, &pOperatorPara);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  if (pSubplan->para.enabled != (NULL != pOperatorPara)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (NULL != pOperatorPara) {
    SParaExecDesc subplanPara = pSubplan->para;
    subplanPara.pGroupKeySlots = pOperatorPara->pGroupKeySlots;
    if (!paraExecDescEqual(&subplanPara, pOperatorPara)) {
      return TSDB_CODE_INVALID_MSG;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool isPhysicalPlanNodeType(ENodeType type) {
  switch (type) {
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER:
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      return true;
    default:
      return false;
  }
}

static int32_t validateDecodedParaPlanNode(const SNode* pNode) {
  if (NULL == pNode) {
    return TSDB_CODE_INVALID_MSG;
  }

  ENodeType type = nodeType(pNode);
  if (type == QUERY_NODE_NODE_LIST) {
    SNode* pItem = NULL;
    FOREACH(pItem, ((const SNodeListNode*)pNode)->pNodeList) {
      int32_t code = validateDecodedParaPlanNode(pItem);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
    return TSDB_CODE_SUCCESS;
  }
  if (type == QUERY_NODE_PHYSICAL_SUBPLAN) {
    const SSubplan* pSubplan = (const SSubplan*)pNode;
    int32_t code = validateParaExecDesc(&pSubplan->para);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    code = validateSubplanParaContract(pSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    return NULL == pSubplan->pNode ? TSDB_CODE_SUCCESS : validateDecodedParaPlanNode((const SNode*)pSubplan->pNode);
  }
  if (type == QUERY_NODE_PHYSICAL_PLAN) {
    const SQueryPlan* pPlan = (const SQueryPlan*)pNode;
    SNode* pLevel = NULL;
    FOREACH(pLevel, pPlan->pSubplans) {
      int32_t code = validateDecodedParaPlanNode(pLevel);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
    SNode* pChildPlan = NULL;
    FOREACH(pChildPlan, pPlan->pChildren) {
      int32_t code = validateDecodedParaPlanNode(pChildPlan);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
    return TSDB_CODE_SUCCESS;
  }
  if (!isPhysicalPlanNodeType(type)) {
    return TSDB_CODE_SUCCESS;
  }

  const SPhysiNode* pPhysi = (const SPhysiNode*)pNode;
  if (pPhysi->paraPlan.operatorIdentity.assigned && pPhysi->paraPlan.operatorIdentity.ordinal < 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t code = validateParaExecDesc(&pPhysi->paraPlan.para);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (type == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
    code = validateExchangeParaContract(&((const SExchangePhysiNode*)pNode)->paraContract);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pPhysi->pChildren) {
    code = validateDecodedParaPlanNode(pChild);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t nodeListToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SNodeList* pList = (const SNodeList*)pObj;

  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    int32_t code = nodeToMsg(pNode, pEncoder);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}
enum {
  SARRAY_CODE_CAPACITY = 1,
  SARRAY_CODE_ELEMSIZE,
  SARRAY_CODE_SIZE,
  SARRAY_CODE_PDATA
};

static int32_t SArrayToMsg(const void* pObj, STlvEncoder* pEncoder) {
  const SArray* pArray = (const SArray*)pObj;
  int32_t code = TSDB_CODE_SUCCESS;
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, SARRAY_CODE_CAPACITY, pArray->capacity);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, SARRAY_CODE_ELEMSIZE, pArray->elemSize);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = tlvEncodeI32(pEncoder, SARRAY_CODE_SIZE, pArray->size);
  }
  if (TSDB_CODE_SUCCESS == code && pArray->capacity * pArray->elemSize > 0 && pArray->pData != NULL) {
    code = tlvEncodeBinary(pEncoder, SARRAY_CODE_PDATA, pArray->pData, pArray->capacity * pArray->elemSize);
  }
  return code;
}


static int32_t msgToNodeList(STlvDecoder* pDecoder, void** pObj) {
  SNodeList* pList = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  code = nodesMakeList(&pList);

  while (TSDB_CODE_SUCCESS == code && !tlvDecodeEnd(pDecoder)) {
    SNode* pNode = NULL;
    code = msgToNode(pDecoder, (void**)&pNode);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListAppend(pList, pNode);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pObj = pList;
  } else {
    nodesDestroyList(pList);
  }
  return code;
}

static int32_t msgToSArray(STlv* pTlv, void** pObj) {
  SArray* pArray = NULL;
  uint32_t capacity = 0;
  uint32_t elemSize = 0;
  uint32_t actualSize = 0;
  bool hasCapacity = false;
  bool hasElemSize = false;
  bool hasSize = false;
  int32_t code = TSDB_CODE_SUCCESS;
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  STlv*   pTlvTemp = NULL;
  STlv*   pDataTlv = NULL;

  tlvForEach(&decoder, pTlvTemp, code) {
    switch (pTlvTemp->type) {
      case SARRAY_CODE_CAPACITY:
        code = tlvDecodeI32(pTlvTemp, &capacity);
        hasCapacity = true;
        break;
      case SARRAY_CODE_ELEMSIZE:
        code = tlvDecodeI32(pTlvTemp, &elemSize);
        hasElemSize = true;
        break;
      case SARRAY_CODE_SIZE:
        code = tlvDecodeI32(pTlvTemp, &actualSize);
        hasSize = true;
        break;
      case SARRAY_CODE_PDATA:
        pDataTlv = pTlvTemp;
        break;
      default:
        break;
    }
  }
  if (TSDB_CODE_SUCCESS != code) return code;
  if (!hasCapacity || !hasElemSize || !hasSize || capacity == 0 || elemSize == 0 ||
      actualSize > capacity || NULL == pDataTlv || (uint64_t)capacity * elemSize != (uint32_t)pDataTlv->len) {
    return TSDB_CODE_INVALID_MSG_LEN;
  }
  pArray = taosArrayInit(capacity, elemSize);
  if (NULL == pArray) return terrno;
  pArray->size = actualSize;
  code = tlvDecodeBinary(pDataTlv, pArray->pData);
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(pArray);
    return code;
  }
  *pObj = pArray;
  return code;
}


static int32_t msgToNodeListFromTlv(STlv* pTlv, void** pObj) {
  STlvDecoder decoder = {.bufSize = pTlv->len, .offset = 0, .pBuf = pTlv->value};
  return msgToNodeList(&decoder, pObj);
}

int32_t nodesNodeToMsg(const SNode* pNode, char** pMsg, int32_t* pLen) {
  if (NULL == pNode || NULL == pMsg || NULL == pLen) {
    terrno = TSDB_CODE_FAILED;
    return TSDB_CODE_FAILED;
  }
  STlvEncoder encoder;
  int32_t     code = initTlvEncoder(&encoder);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodeToMsg(pNode, &encoder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    endTlvEncode(&encoder, pMsg, pLen);
  }
  clearTlvEncoder(&encoder);

  terrno = code;
  return code;
}

int32_t nodesMsgToNodeWithValidator(const char* pMsg, int32_t len, SNode** pNode,
                                    int32_t (*validator)(const SNode*)) {
  if (NULL == pNode) return TSDB_CODE_INVALID_MSG_LEN;
  *pNode = NULL;
  if (NULL == pMsg || len <= 0) return TSDB_CODE_INVALID_MSG_LEN;

  STlvDecoder decoder = {.bufSize = len, .offset = 0, .pBuf = pMsg};
  SNodeMsgValidation validation = {.validate = validator, .code = TSDB_CODE_SUCCESS};
  SNodeMsgValidation* previousValidation = nodeMsgValidation;
  nodeMsgValidation = validator != NULL ? &validation : NULL;
  // Keep decoding after validation fails so normal tree ownership handles cleanup.
  int32_t code = msgToNode(&decoder, (void**)pNode);
  nodeMsgValidation = previousValidation;
  if (code == TSDB_CODE_SUCCESS) {
    code = validation.code;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = validateDecodedParaPlanNode(*pNode);
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(*pNode);
    *pNode = NULL;
  }

  terrno = code;
  return code;
}

int32_t nodesMsgToNode(const char* pMsg, int32_t len, SNode** pNode) {
  return nodesMsgToNodeWithValidator(pMsg, len, pNode, NULL);
}
