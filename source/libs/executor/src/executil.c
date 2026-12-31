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

#include "fillPrev.h"
#include "filter.h"
#include "function.h"
#include "functionMgt.h"
#include "index.h"
#include "os.h"
#include "query.h"
#include "querynodes.h"
#include "taoserror.h"
#include "talgo.h"
#include "tarray.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "thash.h"
#include "tmsg.h"
#include "ttime.h"

#include "executil.h"
#include "subqcacheInt.h"
#include "executorInt.h"
#include "querytask.h"
#include "storageapi.h"
#include "ttypes.h"
#include "tutil.h"
#include "tjson.h"
#include "trpc.h"
#include "filter.h"
#include "operator.h"
#include "tref.h"
#include "streamMsg.h"
#include "streamReader.h"

static bool physiNodeContainsMultiGroupJoin(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN == nodeType(pNode) && ((const SHashJoinPhysiNode*)pNode)->multiGroupJoin) {
    return true;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL == nodeType(pNode) &&
      ((const SExternalWindowPhysiNode*)pNode)->extWinInputMode == EXT_WIN_INPUT_ROLLUP_AGG) {
    return true;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (physiNodeContainsMultiGroupJoin((const SPhysiNode*)pChild)) {
      return true;
    }
  }
  return false;
}

bool isStaticMultiGroupJoinQualified(const SOperatorInfo* pOperator) {
  const SPhysiNode* pNode = pOperator == NULL ? NULL : pOperator->pPhyNode;
  if (physiNodeContainsMultiGroupJoin(pNode)) {
    return true;
  }

  for (pNode = pNode == NULL ? NULL : pNode->pParent; pNode != NULL; pNode = pNode->pParent) {
    if (nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN && ((const SHashJoinPhysiNode*)pNode)->multiGroupJoin) {
      return true;
    }
  }

  return pOperator != NULL && pOperator->pTaskInfo != NULL && pOperator->pTaskInfo->pSubplan != NULL &&
         pOperator->pTaskInfo->pSubplan->inheritedMultiGroupJoin;
}

typedef struct tagFilterAssist {
  SHashObj* colHash;
  int32_t   index;
  SArray*   cInfoList;
  int32_t   code;
} tagFilterAssist;

typedef struct STransTagExprCtx {
  int32_t      code;
  SMetaReader* pReader;
} STransTagExprCtx;

typedef enum {
  FILTER_NO_LOGIC = 1,
  FILTER_AND,
  FILTER_OTHER,
} FilterCondType;

#if defined(BUILD_TEST)
static threadlocal int32_t g_execUtilTestExtractSingleRspBlockFailCode = TSDB_CODE_SUCCESS;
static threadlocal int32_t g_execUtilTestHandleRemoteRowResDestroyCount = 0;
static threadlocal int32_t g_execUtilTestStreamGroupSortPutsBeforeFailure = -1;

void execUtilTestResetHandleRemoteRowResState(void) {
  g_execUtilTestExtractSingleRspBlockFailCode = TSDB_CODE_SUCCESS;
  g_execUtilTestHandleRemoteRowResDestroyCount = 0;
}

void execUtilTestSetExtractSingleRspBlockFailOnce(int32_t code) {
  g_execUtilTestExtractSingleRspBlockFailCode = code;
}

int32_t execUtilTestGetHandleRemoteRowResDestroyCount(void) {
  return g_execUtilTestHandleRemoteRowResDestroyCount;
}

void execUtilTestFailStreamGroupSortHashPutAfter(int32_t successfulPuts) {
  g_execUtilTestStreamGroupSortPutsBeforeFailure = successfulPuts;
}
#endif

/* This sequence identifies the immutable catalog/table-list view captured for
 * parallel preprocessing. It is intentionally independent from legacy mutable
 * STableListInfo instances. */
static int64_t gQueryTableListSnapshotVersion = 0;

static int32_t optimizeTbnameInCondImpl(void* pVnode, SArray* list, SNode* pTagCond, SStorageAPI* pStoreAPI,
                                        uint64_t suid, int64_t txnId);
static int32_t doTbnameEqWithOr(SNode* cond, void* pVnode, SArray* list, SStorageAPI* pAPI, uint64_t suid,
                                int64_t txnId);

static int64_t getLimit(const SNode* pLimit) {
  return (NULL == pLimit || NULL == ((SLimitNode*)pLimit)->limit) ? -1 : ((SLimitNode*)pLimit)->limit->datum.i;
}
static int64_t getOffset(const SNode* pLimit) {
  return (NULL == pLimit || NULL == ((SLimitNode*)pLimit)->offset) ? -1 : ((SLimitNode*)pLimit)->offset->datum.i;
}
static void releaseColInfoData(void* pCol);
static void resetGroupData(STableListInfo* pTableListInfo, bool keepSlots);
int32_t sendFetchRemoteNodeReq(STaskSubJobCtx* ctx, int32_t subQIdx, SNode* pRes, bool reset);

void initResultRowInfo(SResultRowInfo* pResultRowInfo) {
  pResultRowInfo->size = 0;
  pResultRowInfo->cur.pageId = -1;
}

void closeResultRow(SResultRow* pResultRow) { pResultRow->closed = true; }

int32_t qSetMultiGroupEogBlock(SSDataBlock* pBlock, uint64_t baseGId) {
  if (pBlock == NULL || baseGId == 0) return TSDB_CODE_INVALID_PARA;

  blockDataCleanup(pBlock);
  pBlock->info.rows = 0;
  pBlock->info.id = (SBlockID){.groupId = baseGId, .baseGId = baseGId};
  pBlock->info.dataLoad = 1;
  return TSDB_CODE_SUCCESS;
}

bool qIsMultiGroupEogBlock(const SSDataBlock* pBlock) {
  return pBlock != NULL && pBlock->info.rows == 0 && pBlock->info.dataLoad == 1 && pBlock->info.id.baseGId != 0 &&
         pBlock->info.id.groupId == pBlock->info.id.baseGId;
}

void resetResultRow(SResultRow* pResultRow, size_t entrySize) {
  pResultRow->numOfRows = 0;
  pResultRow->nOrigRows = 0;
  pResultRow->closed = false;
  pResultRow->endInterp = false;
  pResultRow->startInterp = false;

  if (entrySize > 0) {
    memset(pResultRow->pEntryInfo, 0, entrySize);
  }
}

// TODO refactor: use macro
SResultRowEntryInfo* getResultEntryInfo(const SResultRow* pRow, int32_t index, const int32_t* offset) {
  return (SResultRowEntryInfo*)((char*)pRow->pEntryInfo + offset[index]);
}

int32_t getResultRowLayout(const SqlFunctionCtx* ctx, int32_t count,
                           int32_t* offsets, int32_t* rowSize) {
  int64_t size = sizeof(SResultRow);
  for (int32_t i = 0; i < count; ++i) {
    if (offsets) offsets[i] = (int32_t)(size - sizeof(SResultRow));
    int32_t bytes = ctx[i].resDataInfo.interBufSize;
    size += (int64_t)sizeof(SResultRowEntryInfo) + bytes;
    if (bytes < 0 || size > INT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
  }
  if (rowSize) *rowSize = (int32_t)size;
  return TSDB_CODE_SUCCESS;
}

// Convert buf read from rocksdb to result row
int32_t getResultRowFromBuf(SExprSupp* pSup, const char* inBuf, size_t inBufSize, char** outBuf, size_t* outBufSize) {
  if (inBuf == NULL || pSup == NULL) {
    qError("invalid input parameters, inBuf:%p, pSup:%p", inBuf, pSup);
    return TSDB_CODE_INVALID_PARA;
  }
  SqlFunctionCtx* pCtx = pSup->pCtx;
  int32_t*        offset = pSup->rowEntryInfoOffset;
  SResultRow*     pResultRow = NULL;
  size_t          processedSize = 0;
  int32_t         code = TSDB_CODE_SUCCESS;

  // calculate the size of output buffer
  int32_t rowSize = 0;
  code = getResultRowLayout(pCtx, pSup->numOfExprs, NULL, &rowSize);
  if (code != TSDB_CODE_SUCCESS) return code;
  *outBufSize = rowSize;
  *outBuf = taosMemoryMalloc(*outBufSize);
  if (*outBuf == NULL) {
    qError("failed to allocate memory for output buffer, size:%zu", *outBufSize);
    return terrno;
  }
  pResultRow = (SResultRow*)*outBuf;
  (void)memcpy(pResultRow, inBuf, sizeof(SResultRow));
  inBuf += sizeof(SResultRow);
  processedSize += sizeof(SResultRow);

  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    int32_t len = *(int32_t*)inBuf;
    inBuf += sizeof(int32_t);
    processedSize += sizeof(int32_t);
    if (pResultRow->version != FUNCTION_RESULT_INFO_VERSION && pCtx->fpSet.decode) {
      code = pCtx->fpSet.decode(&pCtx[i], inBuf, getResultEntryInfo(pResultRow, i, offset), pResultRow->version);
      if (code != TSDB_CODE_SUCCESS) {
        qError("failed to decode result row, code:%d", code);
        return code;
      }
    } else {
      (void)memcpy(getResultEntryInfo(pResultRow, i, offset), inBuf, len);
    }
    inBuf += len;
    processedSize += len;
  }

  if (processedSize < inBufSize) {
    // stream stores extra data after result row
    size_t leftLen = inBufSize - processedSize;
    TAOS_MEMORY_REALLOC(*outBuf, *outBufSize + leftLen);
    if (*outBuf == NULL) {
      qError("failed to reallocate memory for output buffer, size:%zu", *outBufSize + leftLen);
      return terrno;
    }
    (void)memcpy(*outBuf + *outBufSize, inBuf, leftLen);
    inBuf += leftLen;
    processedSize += leftLen;
    *outBufSize += leftLen;
  }

  qTrace("[StreamInternal] get result inBufSize:%zu, outBufSize:%zu", inBufSize, *outBufSize);
  return TSDB_CODE_SUCCESS;
}

// Convert result row to buf for rocksdb
int32_t putResultRowToBuf(SExprSupp* pSup, const char* inBuf, size_t inBufSize, char** outBuf, size_t* outBufSize) {
  if (pSup == NULL || inBuf == NULL || outBuf == NULL || outBufSize == NULL) {
    qError("invalid input parameters, inBuf:%p, pSup:%p, outBufSize:%p, outBuf:%p", inBuf, pSup, outBufSize, outBuf);
    return TSDB_CODE_INVALID_PARA;
  }

  SqlFunctionCtx* pCtx = pSup->pCtx;
  int32_t*        offset = pSup->rowEntryInfoOffset;
  SResultRow*     pResultRow = (SResultRow*)inBuf;
  int32_t         layoutSize = 0;
  int32_t code = getResultRowLayout(pCtx, pSup->numOfExprs, NULL, &layoutSize);
  if (code != TSDB_CODE_SUCCESS) return code;
  size_t rowSize = (size_t)layoutSize;

  if (rowSize > inBufSize) {
    qError("invalid input buffer size, rowSize:%zu, inBufSize:%zu", rowSize, inBufSize);
    return TSDB_CODE_INVALID_PARA;
  }

  // calculate the size of output buffer
  *outBufSize = rowSize + sizeof(int32_t) * pSup->numOfExprs;
  if (rowSize < inBufSize) {
    *outBufSize += inBufSize - rowSize;
  }

  *outBuf = taosMemoryMalloc(*outBufSize);
  if (*outBuf == NULL) {
    qError("failed to allocate memory for output buffer, size:%zu", *outBufSize);
    return terrno;
  }

  char* pBuf = *outBuf;
  pResultRow->version = FUNCTION_RESULT_INFO_VERSION;
  (void)memcpy(pBuf, pResultRow, sizeof(SResultRow));
  pBuf += sizeof(SResultRow);
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    size_t len = sizeof(SResultRowEntryInfo) + pCtx[i].resDataInfo.interBufSize;
    *(int32_t*)pBuf = (int32_t)len;
    pBuf += sizeof(int32_t);
    (void)memcpy(pBuf, getResultEntryInfo(pResultRow, i, offset), len);
    pBuf += len;
  }

  if (rowSize < inBufSize) {
    // stream stores extra data after result row
    size_t leftLen = inBufSize - rowSize;
    (void)memcpy(pBuf, inBuf + rowSize, leftLen);
    pBuf += leftLen;
  }

  qTrace("[StreamInternal] put result inBufSize:%zu, outBufSize:%zu", inBufSize, *outBufSize);
  return TSDB_CODE_SUCCESS;
}

static void freeEx(void* p) { taosMemoryFree(*(void**)p); }

void cleanupGroupResInfo(SGroupResInfo* pGroupResInfo) {
  taosMemoryFreeClear(pGroupResInfo->pBuf);
  if (pGroupResInfo->freeItem) {
    //    taosArrayDestroy(pGroupResInfo->pRows);
    taosArrayDestroyEx(pGroupResInfo->pRows, freeEx);
    pGroupResInfo->freeItem = false;
    pGroupResInfo->pRows = NULL;
  } else {
    taosArrayDestroy(pGroupResInfo->pRows);
    pGroupResInfo->pRows = NULL;
  }
  pGroupResInfo->index = 0;
  pGroupResInfo->delIndex = 0;
}

int32_t resultrowComparAsc(const void* p1, const void* p2) {
  SResKeyPos* pp1 = *(SResKeyPos**)p1;
  SResKeyPos* pp2 = *(SResKeyPos**)p2;

  if (pp1->groupId == pp2->groupId) {
    int64_t pts1 = *(int64_t*)pp1->key;
    int64_t pts2 = *(int64_t*)pp2->key;

    if (pts1 == pts2) {
      return 0;
    } else {
      return pts1 < pts2 ? -1 : 1;
    }
  } else {
    return pp1->groupId < pp2->groupId ? -1 : 1;
  }
}

static int32_t resultrowComparDesc(const void* p1, const void* p2) { return resultrowComparAsc(p2, p1); }

int32_t initGroupedResultInfo(SGroupResInfo* pGroupResInfo, SSHashObj* pHashmap, int32_t order) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (pGroupResInfo->pRows != NULL) {
    taosArrayDestroy(pGroupResInfo->pRows);
  }
  if (pGroupResInfo->pBuf) {
    taosMemoryFree(pGroupResInfo->pBuf);
    pGroupResInfo->pBuf = NULL;
  }

  // extract the result rows information from the hash map
  int32_t size = tSimpleHashGetSize(pHashmap);

  void* pData = NULL;
  pGroupResInfo->pRows = taosArrayInit(size, POINTER_BYTES);
  QUERY_CHECK_NULL(pGroupResInfo->pRows, code, lino, _end, terrno);

  size_t  keyLen = 0;
  int32_t iter = 0;
  int64_t bufLen = 0, offset = 0;

  // todo move away and record this during create window
  while ((pData = tSimpleHashIterate(pHashmap, pData, &iter)) != NULL) {
    /*void* key = */ (void)tSimpleHashGetKey(pData, &keyLen);
    bufLen += keyLen + sizeof(SResultRowPosition);
  }

  pGroupResInfo->pBuf = taosMemoryMalloc(bufLen);
  QUERY_CHECK_NULL(pGroupResInfo->pBuf, code, lino, _end, terrno);

  iter = 0;
  while ((pData = tSimpleHashIterate(pHashmap, pData, &iter)) != NULL) {
    void* key = tSimpleHashGetKey(pData, &keyLen);

    SResKeyPos* p = (SResKeyPos*)(pGroupResInfo->pBuf + offset);

    p->groupId = *(uint64_t*)key;
    p->pos = *(SResultRowPosition*)pData;
    memcpy(p->key, (char*)key + sizeof(uint64_t), keyLen - sizeof(uint64_t));
    void* tmp = taosArrayPush(pGroupResInfo->pRows, &p);
    QUERY_CHECK_NULL(pGroupResInfo->pBuf, code, lino, _end, terrno);

    offset += keyLen + sizeof(struct SResultRowPosition);
  }

  if (order == TSDB_ORDER_ASC || order == TSDB_ORDER_DESC) {
    __compar_fn_t fn = (order == TSDB_ORDER_ASC) ? resultrowComparAsc : resultrowComparDesc;
    size = POINTER_BYTES;
    taosSort(pGroupResInfo->pRows->pData, taosArrayGetSize(pGroupResInfo->pRows), size, fn);
  }

  pGroupResInfo->index = 0;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void initMultiResInfoFromArrayList(SGroupResInfo* pGroupResInfo, SArray* pArrayList) {
  if (pGroupResInfo->pRows != NULL) {
    taosArrayDestroy(pGroupResInfo->pRows);
  }

  pGroupResInfo->freeItem = true;
  pGroupResInfo->pRows = pArrayList;
  pGroupResInfo->index = 0;
  pGroupResInfo->delIndex = 0;
}

bool hasRemainResults(SGroupResInfo* pGroupResInfo) {
  if (pGroupResInfo->pRows == NULL) {
    return false;
  }

  return pGroupResInfo->index < taosArrayGetSize(pGroupResInfo->pRows);
}

int32_t getNumOfTotalRes(SGroupResInfo* pGroupResInfo) {
  if (pGroupResInfo->pRows == 0) {
    return 0;
  }

  return (int32_t)taosArrayGetSize(pGroupResInfo->pRows);
}

SArray* createSortInfo(SNodeList* pNodeList, bool forceDescending) {
  size_t numOfCols = 0;

  if (pNodeList != NULL) {
    numOfCols = LIST_LENGTH(pNodeList);
  } else {
    numOfCols = 0;
  }

  SArray* pList = taosArrayInit(numOfCols, sizeof(SBlockOrderInfo));
  if (pList == NULL) {
    return pList;
  }

  SNode* pListNode = NULL;
  FOREACH(pListNode, pNodeList) {
    SOrderByExprNode* pSortKey = (SOrderByExprNode*)pListNode;
    if (!pSortKey) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      taosArrayDestroy(pList);
      pList = NULL;
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    SBlockOrderInfo bi = {0};
    bi.order = (!forceDescending && pSortKey->order == ORDER_ASC) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
    bi.nullFirst = !forceDescending && pSortKey->nullOrder == NULL_ORDER_FIRST;

    if (nodeType(pSortKey->pExpr) != QUERY_NODE_COLUMN) {
      qError("invalid order by expr type:%d", nodeType(pSortKey->pExpr));
      taosArrayDestroy(pList);
      pList = NULL;
      terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    
    SColumnNode* pColNode = (SColumnNode*)pSortKey->pExpr;
    bi.slotId = pColNode->slotId;
    if (pSortKey->isWindowKey) {
      int8_t        type = pColNode->node.resType.type;
      bi.jsonQueryKey = pSortKey->isQueryPartitionKey && type == TSDB_DATA_TYPE_JSON;
      // Query partitions distinguish the stored bit patterns of signed zeros.
      __compar_fn_t fn =
          pSortKey->isQueryPartitionKey && IS_FLOAT_TYPE(type)
              ? getKeyComparFunc(type == TSDB_DATA_TYPE_FLOAT ? TSDB_DATA_TYPE_UINT : TSDB_DATA_TYPE_UBIGINT, bi.order)
              : getWindowKeyComparFunc(type, bi.order);
      // Keep the native fast paths when this type has the ordinary sort order.
      if (fn != getKeyComparFunc(type, bi.order)) bi.compFn = fn;
    }
    void* tmp = taosArrayPush(pList, &bi);
    if (!tmp) {
      taosArrayDestroy(pList);
      pList = NULL;
      break;
    }
  }

  return pList;
}

SSDataBlock* createDataBlockFromDescNode(void* p) {
  SDataBlockDescNode* pNode = (SDataBlockDescNode*)p;
  int32_t      numOfCols = LIST_LENGTH(pNode->pSlots);
  SSDataBlock* pBlock = NULL;
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;

  code = createDataBlock(&pBlock);
  QUERY_CHECK_CODE(code, lino, _return);

  pBlock->info.id.blockId = pNode->dataBlockId;
  pBlock->info.calWin = (STimeWindow){.skey = INT64_MIN, .ekey = INT64_MAX};
  pBlock->info.watermark = INT64_MIN;

  int32_t i = 0;
  SNode*  node = NULL;
  FOREACH(node, pNode->pSlots) {
    SSlotDescNode* pDescNode = (SSlotDescNode*)node;
    SColumnInfoData idata =
        createColumnInfoData(pDescNode->dataType.type, pDescNode->dataType.bytes, pDescNode->slotId);
    idata.info.scale = pDescNode->dataType.scale;
    idata.info.precision = pDescNode->dataType.precision;
    idata.info.noData = pDescNode->reserve;

    code = blockDataAppendColInfo(pBlock, &idata);
    QUERY_CHECK_CODE(code, lino, _return);
    ++i;
  }

  if (pBlock != NULL && i != numOfCols) {
    code = TSDB_CODE_INVALID_PARA;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  return pBlock;
_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  blockDataDestroy(pBlock);
  terrno = code;
  return NULL;
}

int32_t prepareDataBlockBuf(SSDataBlock* pDataBlock, SColMatchInfo* pMatchInfo) {
  SDataBlockInfo* pBlockInfo = &pDataBlock->info;

  for (int32_t i = 0; i < taosArrayGetSize(pMatchInfo->pList); ++i) {
    SColMatchItem* pItem = taosArrayGet(pMatchInfo->pList, i);
    if (!pItem) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }

    if (pItem->isPk) {
      SColumnInfoData* pInfoData = taosArrayGet(pDataBlock->pDataBlock, pItem->dstSlotId);
      if (!pInfoData) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }
      pBlockInfo->pks[0].type = pInfoData->info.type;
      pBlockInfo->pks[1].type = pInfoData->info.type;

      // allocate enough buffer size, which is pInfoData->info.bytes
      if (IS_VAR_DATA_TYPE(pItem->dataType.type)) {
        pBlockInfo->pks[0].pData = taosMemoryCalloc(1, pInfoData->info.bytes);
        if (pBlockInfo->pks[0].pData == NULL) {
          return terrno;
        }

        pBlockInfo->pks[1].pData = taosMemoryCalloc(1, pInfoData->info.bytes);
        if (pBlockInfo->pks[1].pData == NULL) {
          taosMemoryFreeClear(pBlockInfo->pks[0].pData);
          return terrno;
        }

        pBlockInfo->pks[0].nData = pInfoData->info.bytes;
        pBlockInfo->pks[1].nData = pInfoData->info.bytes;
      }

      break;
    }
  }

  return TSDB_CODE_SUCCESS;
}

EDealRes doTranslateTagExpr(SNode** pNode, void* pContext) {
  STransTagExprCtx* pCtx = pContext;
  SMetaReader*      mr = pCtx->pReader;
  bool              isTagCol = false, isTbname = false;
  if (nodeType(*pNode) == QUERY_NODE_COLUMN) {
    SColumnNode* pCol = (SColumnNode*)*pNode;
    if (pCol->colType == COLUMN_TYPE_TBNAME)
      isTbname = true;
    else
      isTagCol = true;
  } else if (nodeType(*pNode) == QUERY_NODE_FUNCTION) {
    SFunctionNode* pFunc = (SFunctionNode*)*pNode;
    if (pFunc->funcType == FUNCTION_TYPE_TBNAME) isTbname = true;
  }
  if (isTagCol) {
    SColumnNode* pSColumnNode = *(SColumnNode**)pNode;

    SValueNode* res = NULL;
    pCtx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&res);
    if (NULL == res) {
      return DEAL_RES_ERROR;
    }

    res->translate = true;
    res->node.resType = pSColumnNode->node.resType;

    STagVal tagVal = {0};
    tagVal.cid = pSColumnNode->colId;
    const char* p = mr->pAPI->extractTagVal(mr->me.ctbEntry.pTags, pSColumnNode->node.resType.type, &tagVal);
    if (p == NULL) {
      res->node.resType.type = TSDB_DATA_TYPE_NULL;
    } else if (pSColumnNode->node.resType.type == TSDB_DATA_TYPE_JSON) {
      int32_t len = ((const STag*)p)->len;
      res->datum.p = taosMemoryCalloc(len + 1, 1);
      if (NULL == res->datum.p) {
        return DEAL_RES_ERROR;
      }
      memcpy(res->datum.p, p, len);
    } else if (IS_VAR_DATA_TYPE(pSColumnNode->node.resType.type)) {
      if (IS_STR_DATA_BLOB(pSColumnNode->node.resType.type)) {
        return TSDB_CODE_BLOB_NOT_SUPPORT_TAG;
      }

      res->datum.p = taosMemoryCalloc(tagVal.nData + VARSTR_HEADER_SIZE + 1, 1);
      if (NULL == res->datum.p) {
        return DEAL_RES_ERROR;
      }

      if (IS_STR_DATA_BLOB(pSColumnNode->node.resType.type)) {
        memcpy(blobDataVal(res->datum.p), tagVal.pData, tagVal.nData);
        blobDataSetLen(res->datum.p, tagVal.nData);
      } else {
        memcpy(varDataVal(res->datum.p), tagVal.pData, tagVal.nData);
        varDataSetLen(res->datum.p, tagVal.nData);
      }
    } else {
      int32_t code = nodesSetValueNodeValue(res, &(tagVal.i64));
      if (code != TSDB_CODE_SUCCESS) {
        return DEAL_RES_ERROR;
      }
    }
    nodesDestroyNode(*pNode);
    *pNode = (SNode*)res;
  } else if (isTbname) {
    SValueNode* res = NULL;
    pCtx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&res);
    if (NULL == res) {
      return DEAL_RES_ERROR;
    }

    res->translate = true;
    res->node.resType = ((SExprNode*)(*pNode))->resType;

    int32_t len = strlen(mr->me.name);
    res->datum.p = taosMemoryCalloc(len + VARSTR_HEADER_SIZE + 1, 1);
    if (NULL == res->datum.p) {
      return DEAL_RES_ERROR;
    }
    memcpy(varDataVal(res->datum.p), mr->me.name, len);
    varDataSetLen(res->datum.p, len);
    nodesDestroyNode(*pNode);
    *pNode = (SNode*)res;
  }

  return DEAL_RES_CONTINUE;
}

int32_t isQualifiedTable(int64_t uid, SNode* pTagCond, void* vnode, bool* pQualified, SStorageAPI* pAPI) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaReader mr = {0};

  pAPI->metaReaderFn.initReader(&mr, vnode, META_READER_LOCK, &pAPI->metaFn, 0);
  code = pAPI->metaReaderFn.getEntryGetUidCache(&mr, uid);
  if (TSDB_CODE_SUCCESS != code) {
    pAPI->metaReaderFn.clearReader(&mr);
    *pQualified = false;

    return TSDB_CODE_SUCCESS;
  }

  SNode* pTagCondTmp = NULL;
  code = nodesCloneNode(pTagCond, &pTagCondTmp);
  if (TSDB_CODE_SUCCESS != code) {
    *pQualified = false;
    pAPI->metaReaderFn.clearReader(&mr);
    return code;
  }
  STransTagExprCtx ctx = {.code = 0, .pReader = &mr};
  nodesRewriteExprPostOrder(&pTagCondTmp, doTranslateTagExpr, &ctx);
  pAPI->metaReaderFn.clearReader(&mr);
  if (TSDB_CODE_SUCCESS != ctx.code) {
    *pQualified = false;
    nodesDestroyNode(pTagCondTmp);
    terrno = code;
    return code;
  }

  SNode* pNew = NULL;
  code = scalarCalculateConstants(pTagCondTmp, &pNew);
  if (TSDB_CODE_SUCCESS != code) {
    terrno = code;
    nodesDestroyNode(pTagCondTmp);
    *pQualified = false;

    return code;
  }

  SValueNode* pValue = (SValueNode*)pNew;
  *pQualified = pValue->datum.b;

  nodesDestroyNode(pNew);
  return TSDB_CODE_SUCCESS;
}

static EDealRes getColumn(SNode** pNode, void* pContext) {
  tagFilterAssist* pData = (tagFilterAssist*)pContext;
  SColumnNode*     pSColumnNode = NULL;
  if (QUERY_NODE_COLUMN == nodeType((*pNode))) {
    pSColumnNode = *(SColumnNode**)pNode;
  } else if (QUERY_NODE_FUNCTION == nodeType((*pNode))) {
    SFunctionNode* pFuncNode = *(SFunctionNode**)(pNode);
    if (pFuncNode->funcType == FUNCTION_TYPE_TBNAME) {
      pData->code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pSColumnNode);
      if (NULL == pSColumnNode) {
        return DEAL_RES_ERROR;
      }
      pSColumnNode->colId = -1;
      pSColumnNode->colType = COLUMN_TYPE_TBNAME;
      pSColumnNode->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
      pSColumnNode->node.resType.bytes = TSDB_TABLE_FNAME_LEN - 1 + VARSTR_HEADER_SIZE;
      nodesDestroyNode(*pNode);
      *pNode = (SNode*)pSColumnNode;
    } else {
      return DEAL_RES_CONTINUE;
    }
  } else {
    return DEAL_RES_CONTINUE;
  }

  void* data = taosHashGet(pData->colHash, &pSColumnNode->colId, sizeof(pSColumnNode->colId));
  if (!data) {
    int32_t tempRes =
        taosHashPut(pData->colHash, &pSColumnNode->colId, sizeof(pSColumnNode->colId), pNode, sizeof((*pNode)));
    if (tempRes != TSDB_CODE_SUCCESS && tempRes != TSDB_CODE_DUP_KEY) {
      return DEAL_RES_ERROR;
    }
    pSColumnNode->slotId = pData->index++;
    SColumnInfo cInfo = {.colId = pSColumnNode->colId,
                         .type = pSColumnNode->node.resType.type,
                         .bytes = pSColumnNode->node.resType.bytes,
                         .pk = pSColumnNode->isPk};
#if TAG_FILTER_DEBUG
    qDebug("tagfilter build column info, slotId:%d, colId:%d, type:%d", pSColumnNode->slotId, cInfo.colId, cInfo.type);
#endif
    void* tmp = taosArrayPush(pData->cInfoList, &cInfo);
    if (!tmp) {
      return DEAL_RES_ERROR;
    }
  } else {
    SColumnNode* col = *(SColumnNode**)data;
    pSColumnNode->slotId = col->slotId;
  }

  return DEAL_RES_CONTINUE;
}

static int32_t createResultData(SDataType* pType, int32_t numOfRows, SScalarParam* pParam) {
  SColumnInfoData* pColumnData = taosMemoryCalloc(1, sizeof(SColumnInfoData));
  if (pColumnData == NULL) {
    return terrno;
  }

  pColumnData->info.type = pType->type;
  pColumnData->info.bytes = pType->bytes;
  pColumnData->info.scale = pType->scale;
  pColumnData->info.precision = pType->precision;

  int32_t code = colInfoDataEnsureCapacity(pColumnData, numOfRows, true);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    releaseColInfoData(pColumnData);
    return terrno;
  }

  pParam->columnData = pColumnData;
  pParam->colAlloced = true;
  return TSDB_CODE_SUCCESS;
}

static void releaseColInfoData(void* pCol) {
  if (pCol) {
    SColumnInfoData* col = (SColumnInfoData*)pCol;
    colDataDestroy(col);
    taosMemoryFree(col);
  }
}

void freeItem(void* p) {
  STUidTagInfo* pInfo = p;
  if (pInfo->pTagVal != NULL) {
    taosMemoryFree(pInfo->pTagVal);
  }
}

typedef struct {
  col_id_t  colId;
  SNode*    pValueNode;
  int32_t   bytes;  // length defined in schema
} STagDataEntry;

static int compareTagDataEntry(const void* a, const void* b) {
  STagDataEntry* p1 = (STagDataEntry*)a;
  STagDataEntry* p2 = (STagDataEntry*)b;
  return compareInt16Val(&p1->colId, &p2->colId);
}

static int32_t encodeTagDataEntryKey(const STagDataEntry* entry, char** ppStart) {
  char*       pStart = *ppStart;
  SValueNode* pValueNode = (SValueNode*)entry->pValueNode;
  // Integer values have been checked for representability in the TAG type.
  int32_t bytes = entry->bytes;

  col_id_t keyColId = pValueNode->isNull ? -entry->colId : entry->colId;
  (void)memcpy(pStart, &keyColId, sizeof(keyColId));
  pStart += sizeof(col_id_t);

  if (!pValueNode->isNull) {
    switch (pValueNode->node.resType.type) {
      case TSDB_DATA_TYPE_BOOL:
        (void)memcpy(pStart, &pValueNode->datum.b, bytes);
        pStart += bytes;
        break;
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_TIMESTAMP:
        (void)memcpy(pStart, &pValueNode->datum.i, bytes);
        pStart += bytes;
        break;
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_UBIGINT:
        (void)memcpy(pStart, &pValueNode->datum.u, bytes);
        pStart += bytes;
        break;
      case TSDB_DATA_TYPE_FLOAT: {
        float value = (float)pValueNode->datum.d;
        (void)memcpy(pStart, &value, sizeof(value));
        pStart += sizeof(value);
        break;
      }
      case TSDB_DATA_TYPE_DOUBLE:
        (void)memcpy(pStart, &pValueNode->datum.d, bytes);
        pStart += bytes;
        break;
      case TSDB_DATA_TYPE_VARCHAR:
      case TSDB_DATA_TYPE_VARBINARY:
      case TSDB_DATA_TYPE_NCHAR: {
        // Match metadata keys without depending on a persisted plan's TAG width.
        uint32_t len = varDataLen(pValueNode->datum.p);
        memcpy(pStart, &len, sizeof(len));
        pStart += sizeof(len);
        memcpy(pStart, varDataVal(pValueNode->datum.p), len);
        pStart += len;
        break;
      }
      default:
        qError("unsupported tag data type %d in tag filter optimization", pValueNode->node.resType.type);
        return TSDB_CODE_STREAM_INTERNAL_ERROR;
    }
  }
  *ppStart = pStart;
  return TSDB_CODE_SUCCESS;
}

static int32_t buildTagDataEntryKey(SArray* pIdWithValue, char** keyBuf, int32_t keyLen) {
  *keyBuf = (char*)taosMemoryCalloc(1, keyLen);
  if (NULL == *keyBuf) {
    return terrno;
  }
  char* pStart = *keyBuf;
  for (int32_t i = 0; i < taosArrayGetSize(pIdWithValue); ++i) {
    int32_t code = encodeTagDataEntryKey(taosArrayGet(pIdWithValue, i), &pStart);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static void extractTagDataEntry(
  SOperatorNode* pOpNode, SArray* pIdWithValue) {
  SNode* pLeft = pOpNode->pLeft;
  SNode* pRight = pOpNode->pRight;
  SColumnNode* pColNode = nodeType(pLeft) == QUERY_NODE_COLUMN ?
    (SColumnNode*)pLeft : (SColumnNode*)pRight;
  SValueNode* pValueNode = nodeType(pLeft) == QUERY_NODE_VALUE ?
    (SValueNode*)pLeft : (SValueNode*)pRight;

  STagDataEntry entry = {0};
  entry.colId = pColNode->colId;
  entry.pValueNode = (SNode*)pValueNode;
  entry.bytes = pColNode->node.resType.bytes;
  void* _tmp = taosArrayPush(pIdWithValue, &entry);
}

static int32_t extractTagFilterTagDataEntries(
  const SNode* pTagCond, SArray* pIdWithVal) {
  if (NULL == pTagCond || NULL == pIdWithVal ||
    (nodeType(pTagCond) != QUERY_NODE_OPERATOR &&
      nodeType(pTagCond) != QUERY_NODE_LOGIC_CONDITION)) {
    qError("invalid parameter to extract tag filter symbol");
    return TSDB_CODE_STREAM_INTERNAL_ERROR;
  }

  if (nodeType(pTagCond) == QUERY_NODE_OPERATOR) {
    extractTagDataEntry((SOperatorNode*)pTagCond, pIdWithVal);
  } else if (nodeType(pTagCond) == QUERY_NODE_LOGIC_CONDITION) {
    SNode* pChild = NULL;
    FOREACH(pChild, ((SLogicConditionNode*)pTagCond)->pParameterList) {
      extractTagDataEntry((SOperatorNode*)pChild, pIdWithVal);
    }
  }

  taosArraySort(pIdWithVal, compareTagDataEntry);

  return TSDB_CODE_SUCCESS;
}

static int32_t genStableTagFilterDigest(const SNode* pTagCond, T_MD5_CTX* pContext) {
  if (pTagCond == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  char*   payload = NULL;
  int32_t len = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  SArray* pIdWithVal = taosArrayInit(TARRAY_MIN_SIZE, sizeof(STagDataEntry));
  code = extractTagFilterTagDataEntries(pTagCond, pIdWithVal);
  QUERY_CHECK_CODE(code, lino, _end);
  for (int32_t i = 0; i < taosArrayGetSize(pIdWithVal); ++i) {
    STagDataEntry* pEntry = taosArrayGet(pIdWithVal, i);
    SValueNode*    pValue = (SValueNode*)pEntry->pValueNode;
    len += sizeof(col_id_t);
    if (!pValue->isNull) {
      len += IS_VAR_DATA_TYPE(pValue->node.resType.type) ? sizeof(uint32_t) + varDataLen(pValue->datum.p)
                                                        : pEntry->bytes;
    }
  }
  code = buildTagDataEntryKey(pIdWithVal, &payload, len);
  QUERY_CHECK_CODE(code, lino, _end);

  tMD5Init(pContext);
  tMD5Update(pContext, (uint8_t*)payload, (uint32_t)len);
  tMD5Final(pContext);

_end:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s",
      __func__, __LINE__, tstrerror(code));
  }
  taosArrayDestroy(pIdWithVal);
  taosMemoryFree(payload);
  return code;
}

static int32_t genTagFilterDigest(const SNode* pTagCond, T_MD5_CTX* pContext) {
  if (pTagCond == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  char*   payload = NULL;
  int32_t len = 0;
  int32_t code = nodesNodeToMsg(pTagCond, &payload, &len);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    return code;
  }

  tMD5Init(pContext);
  tMD5Update(pContext, (uint8_t*)payload, (uint32_t)len);
  tMD5Final(pContext);

  // void* tmp = NULL;
  // uint32_t size = 0;
  // (void)taosAscii2Hex((const char*)pContext->digest, 16, &tmp, &size);
  // qInfo("tag filter digest payload: %s", tmp);
  // taosMemoryFree(tmp);

  taosMemoryFree(payload);
  return TSDB_CODE_SUCCESS;
}

// digest[0] states shared with the table-group cache: 0 = no tag condition, 1 = a tag
// condition digest is present, 2 = a tag condition exists but must not be served from
// any tag-dependent cache (e.g. a virtual stable whose TAG refs can change outside it).
#define TB_GROUP_DIGEST_NO_CACHE 2

static int32_t genTbGroupDigest(const SNode* pGroup, uint8_t* filterDigest, T_MD5_CTX* pContext) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char*   payload = NULL;
  int32_t len = 0;
  code = nodesNodeToMsg(pGroup, &payload, &len);
  QUERY_CHECK_CODE(code, lino, _end);

  if (filterDigest[0]) {
    char* pExpanded = taosMemoryRealloc(payload, len + tListLen(pContext->digest));
    QUERY_CHECK_NULL(pExpanded, code, lino, _end, terrno);
    payload = pExpanded;
    memcpy(payload + len, filterDigest + 1, tListLen(pContext->digest));
    len += tListLen(pContext->digest);
  }

  tMD5Init(pContext);
  tMD5Update(pContext, (uint8_t*)payload, (uint32_t)len);
  tMD5Final(pContext);

_end:
  taosMemoryFree(payload);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Single gate for the group-id-only table-list cache. Materialized scalar
// group outputs (pGroupDataSlots != NULL) bypass both directions: the cache
// cannot supply their values, and writing them under a zero digest would keep
// duplicating a payload nobody reads. A txn whose view can differ from the
// committed one (txnBypass) bypasses both directions as well.
static bool tbGroupCacheAllowed(const STableListInfo* pTableListInfo, SHashObj* groupIdMap, const uint8_t* digest,
                                bool txnBypass) {
  return !txnBypass && tsTagFilterCache && groupIdMap == NULL && digest != NULL &&
         digest[0] != TB_GROUP_DIGEST_NO_CACHE && pTableListInfo->pGroupDataSlots == NULL;
}

static int32_t putTbGroupToCache(STableListInfo* pTableListInfo, SHashObj* groupIdMap, SStorageAPI* pAPI, void* pVnode,
                                 const uint8_t* digest, const uint8_t* cacheKey, int32_t keyLen, bool txnBypass) {
  if (!tbGroupCacheAllowed(pTableListInfo, groupIdMap, digest, txnBypass)) {
    return TSDB_CODE_SUCCESS;
  }

  SArray* tableList = taosArrayDup(pTableListInfo->pTableList, NULL);
  if (tableList == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  int32_t code = pAPI->metaFn.metaPutTbGroupToCache(pVnode, pTableListInfo->idInfo.suid, cacheKey, keyLen, tableList,
                                                    taosArrayGetSize(tableList) * sizeof(STableKeyInfo));
  if (code != TSDB_CODE_SUCCESS) {
    // metaPutTbGroupToCache only takes ownership on success; its failure paths
    // can leave the copy behind, so release it here.
    taosArrayDestroy(tableList);
  }
  return code;
}

#if defined(BUILD_TEST)
int32_t execUtilTestPutTbGroupToCache(STableListInfo* pTableListInfo, SHashObj* groupIdMap, SStorageAPI* pAPI,
                                      void* pVnode, const uint8_t* digest, const uint8_t* cacheKey, int32_t keyLen) {
  // The test hook models a txn-free reader, so the txn bypass is off.
  return putTbGroupToCache(pTableListInfo, groupIdMap, pAPI, pVnode, digest, cacheKey, keyLen, false);
}
#endif

// Collects the TAG column ids read by pColList (as produced by qGetColumnsFromNodeList).
// Returns NULL when the list cannot be built; callers then fall back to resolving every
// TAG, which is always safe, only more expensive.
static SArray* qBuildTagCidList(SArray* pColList) {
  if (pColList == NULL) return NULL;

  SArray* pTagCids = taosArrayInit(taosArrayGetSize(pColList) + 1, sizeof(col_id_t));
  if (pTagCids == NULL) return NULL;

  for (int32_t i = 0; i < taosArrayGetSize(pColList); ++i) {
    SColumnInfo* pCol = (SColumnInfo*)taosArrayGet(pColList, i);
    if (pCol == NULL || pCol->colId < 0) continue;  // tbname pseudo column

    if (taosArrayPush(pTagCids, &pCol->colId) == NULL) {
      taosArrayDestroy(pTagCids);
      return NULL;
    }
  }
  return pTagCids;
}

int32_t qGetColumnsFromNodeList(void* data, bool isList, SArray** pColList) {
  int32_t code = TSDB_CODE_SUCCESS;
  tagFilterAssist ctx = {0};
  ctx.colHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT), false, HASH_NO_LOCK);
  if (ctx.colHash == NULL) {
    code = terrno;
    goto end;
  }

  ctx.index = 0;
  ctx.cInfoList = taosArrayInit(4, sizeof(SColumnInfo));
  if (ctx.cInfoList == NULL) {
    code = terrno;
    goto end;
  }

  if (isList) {
    SNode* pNode = NULL;
    FOREACH(pNode, (SNodeList*)data) {
      nodesRewriteExprPostOrder(&pNode, getColumn, (void*)&ctx);
      if (TSDB_CODE_SUCCESS != ctx.code) {
        code = ctx.code;
        goto end;
      }
      REPLACE_NODE(pNode);
    }
  } else {
    SNode* pNode = (SNode*)data;
    nodesRewriteExprPostOrder(&pNode, getColumn, (void*)&ctx);
    if (TSDB_CODE_SUCCESS != ctx.code) {
      code = ctx.code;
      goto end;
    }
  }
  
  if (pColList != NULL) *pColList = ctx.cInfoList;
  ctx.cInfoList = NULL;

end:
  taosHashCleanup(ctx.colHash);
  taosArrayDestroy(ctx.cInfoList);
  return code;
}

static int32_t buildGroupInfo(SColumnInfoData* pValue, int32_t i, SArray* gInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  SStreamGroupValue* v = taosArrayReserve(gInfo, 1);
  if (v == NULL) {
    code = terrno;
    goto end;
  }
  if (colDataIsNull_s(pValue, i)) {
    v->isNull = true;
  } else {
    v->isNull = false;
    char* data = colDataGetData(pValue, i);
    if (pValue->info.type == TSDB_DATA_TYPE_JSON) {
      if (tTagIsJson(data)) {
        code = TSDB_CODE_QRY_JSON_IN_GROUP_ERROR;
        goto end;
      }
      if (tTagIsJsonNull(data)) {
        v->isNull = true;
        goto end;
      }
      int32_t len = getJsonValueLen(data);
      v->data.type = pValue->info.type;
      v->data.nData = len;
      v->data.pData = taosMemoryCalloc(1, len + 1);
      if (v->data.pData == NULL) {
        code = terrno;
        goto end;
      }
      memcpy(v->data.pData, data, len);
      qDebug("buildGroupInfo:%d add json data len:%d, data:%s", i, len, (char*)v->data.pData);
    } else if (IS_VAR_DATA_TYPE(pValue->info.type)) {
      if (varDataTLen(data) > pValue->info.bytes) {
        code = TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
        goto end;
      }
      v->data.type = pValue->info.type;
      v->data.nData = varDataLen(data);
      v->data.pData = taosMemoryCalloc(1, varDataLen(data) + 1);
      if (v->data.pData == NULL) {
        code = terrno;
        goto end;
      }
      memcpy(v->data.pData, varDataVal(data), varDataLen(data));
      qDebug("buildGroupInfo:%d add var data type:%d, len:%d, data:%s", i, pValue->info.type, varDataLen(data), (char*)v->data.pData);
    } else if (pValue->info.type == TSDB_DATA_TYPE_DECIMAL) {  // reader todo decimal
      v->data.type = pValue->info.type;
      v->data.nData = pValue->info.bytes;
      v->data.pData = taosMemoryCalloc(1, pValue->info.bytes);
      if (v->data.pData == NULL) {
        code = terrno;
        goto end;
      }
      memcpy(v->data.pData, data, pValue->info.bytes);
      qDebug("buildGroupInfo:%d add data type:%d, data:%"PRId64, i, pValue->info.type, v->data.val);
    } else {  // reader todo decimal
      v->data.type = pValue->info.type;
      memcpy(&v->data.val, data, pValue->info.bytes);
      qDebug("buildGroupInfo:%d add data type:%d, data:%"PRId64, i, pValue->info.type, v->data.val);
    }
  }
end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    if (v != NULL) {
      v->isNull = true;
    }
  }
  return code;
}

const char* qGetJsonTagMember(const SNode* node, col_id_t* cid) {
  if (nodeType(node) != QUERY_NODE_OPERATOR) return NULL;
  const SOperatorNode* op = (const SOperatorNode*)node;
  if ((op->opType != OP_TYPE_JSON_GET_VALUE && op->opType != OP_TYPE_JSON_CONTAINS) || !op->pLeft ||
      nodeType(op->pLeft) != QUERY_NODE_COLUMN || !op->pRight || nodeType(op->pRight) != QUERY_NODE_VALUE) {
    return NULL;
  }
  const SColumnNode* col = (const SColumnNode*)op->pLeft;
  const SValueNode*  key = (const SValueNode*)op->pRight;
  if (col->colType != COLUMN_TYPE_TAG || col->node.resType.type != TSDB_DATA_TYPE_JSON || !key->translate ||
      key->isNull || !IS_STR_DATA_TYPE(key->node.resType.type) || !key->datum.p) {
    return NULL;
  }
  *cid = col->colId;
  return varDataVal(key->datum.p);
}

typedef struct {
  col_id_t    cid;
  const char* member;
  bool        needsValue;
} SPartitionTagInput;

typedef struct {
  SArray* tags;  // unique SPartitionTagInput entries across the computed keys
  bool    wholeJson;
  bool    hasTag;
  int32_t tbnameSlot;
  int32_t code;
} SPartitionExprInputs;

static EDealRes collectPartitionExprInput(SNode* node, void* param) {
  SPartitionExprInputs* ctx = param;
  SPartitionTagInput    tag = {0};
  tag.member = qGetJsonTagMember(node, &tag.cid);
  if (tag.member) {
    tag.needsValue = ((SOperatorNode*)node)->opType == OP_TYPE_JSON_GET_VALUE;
  } else {
    if (nodeType(node) != QUERY_NODE_COLUMN) return DEAL_RES_CONTINUE;
    SColumnNode* col = (SColumnNode*)node;
    if (col->colType == COLUMN_TYPE_TBNAME) ctx->tbnameSlot = col->slotId;
    if (col->colType != COLUMN_TYPE_TAG) return DEAL_RES_CONTINUE;
    tag.cid = col->colId;
    ctx->wholeJson |= col->node.resType.type == TSDB_DATA_TYPE_JSON;
  }
  ctx->hasTag = true;
  for (int32_t i = 0; i < taosArrayGetSize(ctx->tags); ++i) {
    SPartitionTagInput* old = taosArrayGet(ctx->tags, i);
    if (old->cid == tag.cid &&
        ((!old->member && !tag.member) || (old->member && tag.member && strcmp(old->member, tag.member) == 0))) {
      old->needsValue |= tag.needsValue;
      return DEAL_RES_IGNORE_CHILD;
    }
  }
  if (!taosArrayPush(ctx->tags, &tag)) {
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_IGNORE_CHILD;
}

static int32_t projectPartitionTags(SPartitionExprInputs* ctx, STUidTagInfo* info, SArray* values, STag** result) {
  STag* source = info->pTagVal;
  if (!source || !source->nTag) return TSDB_CODE_SUCCESS;
  bool json = tTagIsJson(source);
  if (json && ctx->wholeJson) {
    *result = source;
    info->pTagVal = NULL;
    return TSDB_CODE_SUCCESS;
  }
  taosArrayClear(values);
  for (int32_t i = 0; i < taosArrayGetSize(ctx->tags); ++i) {
    SPartitionTagInput* input = taosArrayGet(ctx->tags, i);
    STagVal             value = {.cid = input->cid};
    bool                found = false;
    if (json != (input->member != NULL)) return TSDB_CODE_INVALID_MSG;
    if (json) {
      value.pKey = (char*)input->member;
      if (!tTagGetJsonBounded(source, source->len, &value, &found)) return TSDB_CODE_INVALID_MSG;
      // CONTAINS only observes presence. An arrow on the same member keeps its value.
      if (!input->needsValue) {
        value.type = TSDB_DATA_TYPE_NULL;
        value.i64 = 0;
      }
    } else {
      found = tTagGet(source, &value);
    }
    if (found && !taosArrayPush(values, &value)) return terrno;
  }
  return taosArrayGetSize(values) ? tTagNew(values, source->ver, json, result) : TSDB_CODE_SUCCESS;
}

static int32_t saveStreamPartitionInputs(SHashObj* inputs, SNodeList* group, SSDataBlock* block, SArray* uidTags) {
  if (!inputs) return TSDB_CODE_SUCCESS;
  int32_t                code = 0;
  SStreamPartitionInputs saved = {0};
  SPartitionExprInputs   ctx = {.tags = taosArrayInit(4, sizeof(SPartitionTagInput))};
  SArray*                values = taosArrayInit(4, sizeof(STagVal));
  SColumnInfoData*       names = NULL;
  if (!ctx.tags || !values) {
    code = terrno;
    goto end;
  }
  SNode* key = NULL;
  FOREACH(key, group) {
    if (nodeType(key) == QUERY_NODE_COLUMN || nodeType(key) == QUERY_NODE_VALUE) continue;
    ctx.hasTag = false;
    ctx.tbnameSlot = -1;
    nodesWalkExpr(key, collectPartitionExprInput, &ctx);
    if ((code = ctx.code)) goto end;
    // A separate tbname grouping key already has its registered output.
    if (ctx.hasTag && ctx.tbnameSlot >= 0) names = taosArrayGet(block->pDataBlock, ctx.tbnameSlot);
  }
  for (int32_t row = 0; row < taosArrayGetSize(uidTags); ++row) {
    STUidTagInfo* info = taosArrayGet(uidTags, row);
    code = projectPartitionTags(&ctx, info, values, &saved.tags);
    if (code) goto end;
    taosMemoryFreeClear(info->pTagVal);
    if (names) {
      char* name = colDataGetData(names, row);
      saved.tbname = taosMemoryCalloc(1, varDataLen(name) + 1);
      if (!saved.tbname) {
        code = terrno;
        goto end;
      }
      memcpy(saved.tbname, varDataVal(name), varDataLen(name));
    }
    code = taosHashPut(inputs, &info->uid, sizeof(info->uid), &saved, sizeof(saved));
    if (code) goto end;
    saved = (SStreamPartitionInputs){0};
  }
end:
  taosMemoryFree(saved.tags);
  taosMemoryFree(saved.tbname);
  taosArrayDestroy(values);
  taosArrayDestroy(ctx.tags);
  return code;
}

typedef struct {
  SHashObj* inputs;
  SArray*   uidTags;
  int32_t   keySlot;
} SPartitionSampleCapture;

// Placeholder and execution-time values can change even when represented by a value node.
static bool isFixedPartitionLiteral(const SNode* arg) {
  if (nodeType(arg) != QUERY_NODE_VALUE) return false;
  const SValueNode* val = (const SValueNode*)arg;
  return val->placeholderNo <= 0 &&
         !(val->flag & (VALUE_FLAG_VAL_UNSET | VALUE_FLAG_DEFERRED_QUERY_TIME | VALUE_FLAG_REMOTE_PLAN));
}

// UDF dispatch extends a shorter input column by repeating its last row.
static int32_t copyPartitionCallCell(SColumnInfoData* cell, const SScalarParam* param, int32_t row) {
  if (!param->columnData || param->numOfRows <= 0) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  cell->info = param->columnData->info;
  TAOS_CHECK_RETURN(colInfoDataEnsureCapacity(cell, 1, true));
  return colDataAssignNRows(cell, 0, param->columnData, TMIN(row, param->numOfRows - 1), 1);
}

int32_t qSaveStreamPartitionCall(const SFunctionNode* node, const SScalarParam* input, const SScalarParam* output,
                                 int32_t row, SArray** call) {
  size_t cellCount = 1;  // The result is always at slot zero.
  SNode* arg = NULL;
  FOREACH(arg, node->pParameterList) {
    if (!isFixedPartitionLiteral(arg)) ++cellCount;
  }
  SArray* cells = taosArrayInit_s(sizeof(SColumnInfoData), cellCount);
  if (!cells) return terrno;
  int32_t code = copyPartitionCallCell(taosArrayGet(cells, 0), output, row);
  int32_t i = 0;
  size_t  slot = 1;
  FOREACH(arg, node->pParameterList) {
    if (code) break;
    const SScalarParam* param = &input[i++];
    if (!isFixedPartitionLiteral(arg)) code = copyPartitionCallCell(taosArrayGet(cells, slot++), param, row);
  }
  if (code) {
    taosArrayDestroyEx(cells, (FDelete)colDataDestroy);
  } else {
    *call = cells;
  }
  return code;
}

bool qStreamPartitionCallMatches(const SArray* call, const SFunctionNode* node, const SScalarParam* input) {
  if (!call) return false;
  size_t  cells = taosArrayGetSize(call);
  size_t  slot = 1;
  int32_t i = 0;
  SNode*  arg = NULL;
  FOREACH(arg, node->pParameterList) {
    const SScalarParam* param = &input[i++];
    if (isFixedPartitionLiteral(arg)) continue;
    if (slot >= cells) return false;
    const SColumnInfoData* old = taosArrayGet(call, slot++);
    const SColumnInfoData* now = param->columnData;
    if (!now || param->numOfRows != 1 || old->info.type != now->info.type || old->info.bytes != now->info.bytes ||
        old->info.precision != now->info.precision || old->info.scale != now->info.scale)
      return false;
    if (colDataIsNull_s(old, 0) != colDataIsNull_s(now, 0)) return false;
    int32_t len = colDataGetRowLength(old, 0);
    if (len != colDataGetRowLength(now, 0) || (len && memcmp(colDataGetData(old, 0), colDataGetData(now, 0), len))) {
      return false;
    }
  }
  return slot == cells;
}

static void destroyPartitionSample(void* entry) {
  SStreamPartitionSample* sample = entry;
  if (sample->funcType == FUNCTION_TYPE_UDF || sample->funcType == FUNCTION_TYPE_SLEEP) {
    taosArrayDestroyEx(sample->call, (FDelete)colDataDestroy);
    taosArrayDestroyEx(sample->lastCall, (FDelete)colDataDestroy);
  }
}

void qDestroyStreamPartitionInputs(void* entry) {
  SStreamPartitionInputs* inputs = entry;
  taosMemoryFree(inputs->tags);
  taosMemoryFree(inputs->tbname);
  taosArrayDestroyEx(inputs->samples, destroyPartitionSample);
}

static int32_t capturePartitionSample(void* context, const SFunctionNode* node, const SScalarParam* input,
                                      int32_t inputNum, const SScalarParam* output) {
  SPartitionSampleCapture* capture = context;
  int32_t rows = taosArrayGetSize(capture->uidTags);
  if (!output->columnData || (output->numOfRows != 1 && output->numOfRows != rows)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t i = 0; i < rows; ++i) {
    STUidTagInfo*           info = taosArrayGet(capture->uidTags, i);
    SStreamPartitionInputs* saved = taosHashGet(capture->inputs, &info->uid, sizeof(info->uid));
    if (!saved) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    if (!saved->samples) {
      saved->samples = taosArrayInit(1, sizeof(SStreamPartitionSample));
      if (!saved->samples) return terrno;
    }
    SStreamPartitionSample value = {
        .keySlot = capture->keySlot, .funcType = node->funcType, .type = output->columnData->info.type};
    SStreamPartitionSample* sample = taosArrayPush(saved->samples, &value);
    if (!sample) return terrno;
    if (node->funcType == FUNCTION_TYPE_UDF || node->funcType == FUNCTION_TYPE_SLEEP) {
      TAOS_CHECK_RETURN(qSaveStreamPartitionCall(node, input, output, i, &sample->call));
    } else {
      int32_t row = output->numOfRows == 1 ? 0 : i;
      if (node->funcType == FUNCTION_TYPE_RAND) sample->seed = scalarRandSeed(input, row);
      memcpy(&sample->valueBits, colDataGetData(output->columnData, row), sizeof(sample->valueBits));
    }
  }
  return TSDB_CODE_SUCCESS;
}

static EDealRes queryFilterHasTag(SNode* pNode, void* pContext) {
  if (nodeType(pNode) == QUERY_NODE_COLUMN && ((SColumnNode*)pNode)->colType == COLUMN_TYPE_TAG) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t calculatePartitionExpr(SNode* key, SArray* blocks, SScalarParam* output, SHashObj* inputs,
                                      SArray* uidTags, int32_t keySlot) {
  gTaskScalarExtra.pStreamInfo = NULL;
  gTaskScalarExtra.pStreamRange = NULL;
  // Validation only reevaluates keys that read a tag.
  bool hasTag = false;
  if (inputs) nodesWalkExpr(key, queryFilterHasTag, &hasTag);
  if (!hasTag) return scalarCalculate(key, blocks, output, &gTaskScalarExtra);

  SPartitionSampleCapture capture = {.inputs = inputs, .uidTags = uidTags, .keySlot = keySlot};
  SScalarPartitionEval    partitionEval = {.context = &capture, .capture = capturePartitionSample};
  SScalarExtraInfo      extra = gTaskScalarExtra;
  extra.partitionEval = &partitionEval;
  return scalarCalculate(key, blocks, output, &extra);
}

static int32_t getColInfoResultForGroupbyForStream(void* pVnode, SNodeList* group, STableListInfo* pTableListInfo,
                                                   int64_t version, SStorageAPI* pAPI, SHashObj* groupIdMap,
                                                   int64_t txnId) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SArray*      pBlockList = NULL;
  SSDataBlock* pResBlock = NULL;
  SArray*      groupData = NULL;
  SArray*      pUidTagList = NULL;
  SArray*      pColList = NULL;
  SArray*      gInfo = NULL;
  char*        pTableNames = NULL;
  int32_t      tbNameIndex = -1;

  int32_t rows = taosArrayGetSize(pTableListInfo->pTableList);
  if (rows == 0) {
    return TSDB_CODE_SUCCESS;
  }

  pUidTagList = taosArrayInit(8, sizeof(STUidTagInfo));
  QUERY_CHECK_NULL(pUidTagList, code, lino, end, terrno);
  // STUidTagInfo.name borrows from this buffer until the block has copied it.
  pTableNames = taosMemoryCalloc(rows, TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE);
  QUERY_CHECK_NULL(pTableNames, code, lino, end, terrno);

  for (int32_t i = 0; i < rows; ++i) {
    STableKeyInfo* pkeyInfo = taosArrayGet(pTableListInfo->pTableList, i);
    QUERY_CHECK_NULL(pkeyInfo, code, lino, end, terrno);
    // A CREATE in WAL can outlive its table. Retain each surviving name so
    // block construction does not race a second current-metadata lookup.
    char* name = pTableNames + (size_t)i * (TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE);
    code = pAPI->metaFn.getTableNameByUid(pVnode, pkeyInfo->uid, name, 0);
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
      code = TSDB_CODE_SUCCESS;
      continue;
    }
    QUERY_CHECK_CODE(code, lino, end);
    STUidTagInfo info = {.uid = pkeyInfo->uid, .name = varDataVal(name)};
    void*        tmp = taosArrayPush(pUidTagList, &info);
    QUERY_CHECK_NULL(tmp, code, lino, end, terrno);
    if (taosArrayGetSize(pUidTagList) - 1 != i) {
      taosArraySet(pTableListInfo->pTableList, taosArrayGetSize(pUidTagList) - 1, pkeyInfo);
    }
  }
  taosArrayPopTailBatch(pTableListInfo->pTableList, rows - taosArrayGetSize(pUidTagList));
  rows = taosArrayGetSize(pUidTagList);
  if (rows == 0) {
    goto end;
  }
 
  if (taosArrayGetSize(pUidTagList) > 0) {
    code = pAPI->metaFn.getTableTagsByUidVersion(pVnode, pTableListInfo->idInfo.suid, pUidTagList, version, txnId);
  } else {
    // Defensive: unreachable while `rows > 0` above guarantees a non-empty uid list.
    // Keep the caller's txn snapshot rather than a literal 0 so this branch can never
    // reintroduce the committed-snapshot read that the txn plumbing removed.
    code = pAPI->metaFn.getTableTags(pVnode, pTableListInfo->idInfo.suid, pUidTagList, txnId);
  }
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  code = qGetColumnsFromNodeList(group, true, &pColList);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  // For triggers sourced from a virtual super table, vchild tags may be col-refs
  // (possibly multi-hop and cross-vnode). Always invoke resolveVTableTagChain;
  // the vnode-side implementation no-ops when suid is not a virtual stable, and
  // for virtual stables it merges chain-resolved tags onto literal tags so the
  // groupId hashing later sees the correct values. Only the group columns' TAGs are
  // resolved: they are the only ones read below, and resolving unrelated TAGs would
  // block on cross-vnode ref resolution.
  // A resolve failure is fatal here: the vnode helper rebuilds tags per uid and only
  // reports a missing uid at the end, so continuing would group the uids it could
  // not rebuild under a NULL tag and merge unrelated groups together.
  if (pAPI->metaFn.resolveVTableTagChain != NULL) {
    SArray* pGroupCids = qBuildTagCidList(pColList);
    int32_t rc = pAPI->metaFn.resolveVTableTagChain(pVnode, pTableListInfo->idInfo.suid, pUidTagList, pGroupCids,
                                                    txnId);
    if (pGroupCids != NULL) {
      taosArrayDestroy(pGroupCids);
    }
    if (rc != TSDB_CODE_SUCCESS) {
      qError("%s resolveVTableTagChain rc=0x%x suid=%" PRIu64, __func__, rc,
             (uint64_t)pTableListInfo->idInfo.suid);
      code = rc;
      goto end;
    }
  }
  
  int32_t numOfTables = taosArrayGetSize(pUidTagList);
  pResBlock = createTagValBlockForFilter(pColList, numOfTables, pUidTagList, pVnode, pAPI, 0);
  taosArrayDestroy(pColList);
  pColList = NULL;
  if (pResBlock == NULL) {
    code = terrno;
    goto end;
  }
  code = saveStreamPartitionInputs(pTableListInfo->partitionInputs, group, pResBlock, pUidTagList);
  QUERY_CHECK_CODE(code, lino, end);

  pBlockList = taosArrayInit(2, POINTER_BYTES);
  QUERY_CHECK_NULL(pBlockList, code, lino, end, terrno);

  void* tmp = taosArrayPush(pBlockList, &pResBlock);
  QUERY_CHECK_NULL(tmp, code, lino, end, terrno);

  groupData = taosArrayInit(2, POINTER_BYTES);
  QUERY_CHECK_NULL(groupData, code, lino, end, terrno);

  SNode* pNode = NULL;
  FOREACH(pNode, group) {
    SScalarParam output = {0};

    switch (nodeType(pNode)) {
      case QUERY_NODE_VALUE:
        break;
      case QUERY_NODE_COLUMN:
      case QUERY_NODE_OPERATOR:
      case QUERY_NODE_FUNCTION: {
        SExprNode* expNode = (SExprNode*)pNode;
        code = createResultData(&expNode->resType, rows, &output);
        if (code != TSDB_CODE_SUCCESS) {
          goto end;
        }
        break;
      }

      default:
        code = TSDB_CODE_OPS_NOT_SUPPORT;
        goto end;
    }

    if (nodeType(pNode) == QUERY_NODE_COLUMN) {
      SColumnNode*     pSColumnNode = (SColumnNode*)pNode;
      SColumnInfoData* pColInfo = (SColumnInfoData*)taosArrayGet(pResBlock->pDataBlock, pSColumnNode->slotId);
      QUERY_CHECK_NULL(pColInfo, code, lino, end, terrno);
      code = colDataAssign(output.columnData, pColInfo, rows, NULL);
    } else if (nodeType(pNode) == QUERY_NODE_VALUE) {
      continue;
    } else {
      code = calculatePartitionExpr(pNode, pBlockList, &output, pTableListInfo->partitionInputs, pUidTagList,
                                    taosArrayGetSize(groupData));
    }

    if (code != TSDB_CODE_SUCCESS) {
      releaseColInfoData(output.columnData);
      goto end;
    }

    // Input columns are deduplicated; mark the evaluated result slot.
    if (fmIsCanonicalTbnameFunction(pNode) ||
        (nodeType(pNode) == QUERY_NODE_COLUMN && ((SColumnNode*)pNode)->colType == COLUMN_TYPE_TBNAME)) {
      tbNameIndex = taosArrayGetSize(groupData);
    }
    if (taosArrayPush(groupData, &output.columnData) == NULL) {
      releaseColInfoData(output.columnData);
      code = terrno;
      goto end;
    }
  }

  for (int i = 0; i < rows; i++) {
    gInfo = taosArrayInit(taosArrayGetSize(groupData), sizeof(SStreamGroupValue));
    QUERY_CHECK_NULL(gInfo, code, lino, end, terrno);

    STableKeyInfo* info = taosArrayGet(pTableListInfo->pTableList, i);
    QUERY_CHECK_NULL(info, code, lino, end, terrno);

    for (int j = 0; j < taosArrayGetSize(groupData); j++) {
      SColumnInfoData* pValue = (SColumnInfoData*)taosArrayGetP(groupData, j);
      code = buildGroupInfo(pValue, i, gInfo);
      if (code != TSDB_CODE_SUCCESS) {
        qError("buildGroupInfo failed at line %d since %s", __LINE__, tstrerror(code));
        goto end;
      }
      if (j == tbNameIndex) {
        SStreamGroupValue* v = taosArrayGetLast(gInfo);
        if (v != NULL) {
          v->isTbname = true;
          v->uid = info->uid;
        }
      }
    }

    code = taosHashPut(groupIdMap, &info->uid, sizeof(info->uid), &gInfo, POINTER_BYTES);
    if (code != TSDB_CODE_SUCCESS) {
      qError("put groupid to map failed at line %d since %s", __LINE__, tstrerror(code));
      goto end;
    }
    qDebug("put groupid to map gid:%" PRIu64, info->uid);
    gInfo = NULL;
  }

end:
  blockDataDestroy(pResBlock);
  taosArrayDestroy(pBlockList);
  taosArrayDestroyEx(pUidTagList, freeItem);
  taosMemoryFree(pTableNames);
  taosArrayDestroy(pColList);
  taosArrayDestroyP(groupData, releaseColInfoData);
  taosArrayDestroyEx(gInfo, tDestroySStreamGroupValue);

  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Only the group keys actually mapped to a scan output slot are ever read back
// as reusable scalar results. Release every other entry instead of keeping it
// alive until tableListClear: the array is built for all candidate tables and
// group keys, and an unconsumed key can hold wide string values for the whole
// table list. A raw tag column is also released because it is a per-table copy
// (colDataAssign), never a reusable scalar result; its slot is left NULL so a
// consumer falls back to the table tags.
static void retainReferencedGroupData(STableListInfo* pTableListInfo, SArray* groupData, SNodeList* group) {
  int32_t numOfGroupData = groupData != NULL ? (int32_t)taosArrayGetSize(groupData) : 0;
  if (numOfGroupData <= 0) {
    return;
  }

  bool* pReferenced = taosMemoryCalloc(numOfGroupData, sizeof(bool));
  if (NULL == pReferenced) {
    // Keeping every entry is the safe fallback: a consumer that expected a
    // released placeholder already handles the tag-column case, but guessing
    // here could drop a value an output slot still reads.
    return;
  }

  if (pTableListInfo->pGroupDataSlots != NULL) {
    // pGroupDataSlots maps output slot -> groupData index; the hash values are
    // the indexes themselves.
    void* pIter = taosHashIterate(pTableListInfo->pGroupDataSlots, NULL);
    while (NULL != pIter) {
      int32_t index = *(int32_t*)pIter;
      if (index >= 0 && index < numOfGroupData) {
        pReferenced[index] = true;
      }
      pIter = taosHashIterate(pTableListInfo->pGroupDataSlots, pIter);
    }
  }

  int32_t groupCursor = 0;
  for (int32_t j = 0; j < numOfGroupData; ++j) {
    while (groupCursor < LIST_LENGTH(group) &&
           QUERY_NODE_VALUE == nodeType(nodesListGetNode(group, groupCursor))) {
      ++groupCursor;
    }
    // The loop above only guarantees groupCursor never passed the end before
    // skipping VALUE nodes; keep the lookup defensive so a future expression
    // kind that does not produce a groupData entry cannot dereference NULL.
    SNode* pGroupExpr = groupCursor < LIST_LENGTH(group) ? nodesListGetNode(group, groupCursor++) : NULL;
    bool keep = (NULL != pGroupExpr && QUERY_NODE_COLUMN != nodeType(pGroupExpr) && pReferenced[j]);
    if (!keep) {
      SColumnInfoData* pValue = taosArrayGetP(groupData, j);
      releaseColInfoData(pValue);
      void* pNull = NULL;
      taosArraySet(groupData, j, &pNull);
    }
  }

  taosMemoryFree(pReferenced);
}

#if defined(BUILD_TEST)
void execUtilTestRetainReferencedGroupData(STableListInfo* pTableListInfo, SArray* groupData, SNodeList* group) {
  retainReferencedGroupData(pTableListInfo, groupData, group);
}
#endif

// Batch meta txn: whether a txn read must keep away from the shared tag filter / table-group caches. They hold the
// committed view and are keyed without any txn identity. A txn reader sees that same view as long as this vnode holds
// no uncommitted txn entry (no PRE_CREATE / PRE_ALTER / PRE_DROP of any txn), so the caches stay usable then. Decide
// once per call and use the answer for both the cache read and the cache write.
static bool txnReadBypassesTagCaches(SStorageAPI* pAPI, void* pVnode, int64_t txnId) {
  if (txnId == 0) return false;
  return pAPI->metaFn.hasPendingTxnEntries == NULL || pAPI->metaFn.hasPendingTxnEntries(pVnode);
}

static void clearEmptyTagGroups(STableListInfo* list) {
  taosMemoryFreeClear(list->pEmptyGroupSlot);
  taosMemoryFreeClear(list->pEmptyGroupBitmap);
  list->numEmptyGroups = 0;
}

static int32_t assignEmptyGroupSlot(STableListInfo* list, SSHashObj* slots,
                                    int32_t row, void* buf, int32_t len) {
  SCompactHashKey key = {0};
  TAOS_CHECK_RETURN(taosEncodeHashKey(buf, len, sizeof(uint64_t), &key));
  uint32_t* slot = tSimpleHashGet(slots, key.data, key.len);
  if (slot) {
    list->pEmptyGroupSlot[row] = *slot;
  } else {
    uint32_t next = list->numEmptyGroups;
    TAOS_CHECK_RETURN(tSimpleHashPut(slots, key.data, key.len, &next,
                                     sizeof(next)));
    list->pEmptyGroupSlot[row] = next;
    ++list->numEmptyGroups;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getColInfoResultForGroupby(SReadHandle* pHandle, SNodeList* group,
                                   STableListInfo* pTableListInfo,
                                   uint8_t* digest, SStorageAPI* pAPI,
                                   bool initRemainGroups, SHashObj* groupIdMap,
                                   bool gIdFromBaseId, int32_t innerCols) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SArray*      pBlockList = NULL;
  SSDataBlock* pResBlock = NULL;
  void*        keyBuf = NULL;
  SArray*      groupData = NULL;
  SArray*      pUidTagList = NULL;
  SArray*      tableList = NULL;
  SArray*      gInfo = NULL;
  SArray*      pColList = NULL;
  void*        pVnode = pHandle->vnode;

  int32_t rows = taosArrayGetSize(pTableListInfo->pTableList);
  if (rows == 0) {
    return TSDB_CODE_SUCCESS;
  } 

  T_MD5_CTX context = {0};
  // Batch meta txn: the table-group cache is shared by every session and keyed without any txn identity, and a
  // txn may have changed child tag values (SET TAG) that are not committed yet. A group-by on tags has no tag
  // condition, so digest[0] alone does not tell: bypass the cache (read and write) when the txn's view can differ.
  const bool txnBypass = txnReadBypassesTagCaches(pAPI, pVnode, pHandle->txnId);
  SSHashObj* slots = NULL;
  // The group-id-only cache cannot supply materialized scalar group outputs.
  if (tbGroupCacheAllowed(pTableListInfo, groupIdMap, digest, txnBypass)) {
    SNodeListNode* listNode = NULL;
    code = nodesMakeNode(QUERY_NODE_NODE_LIST, (SNode**)&listNode);
    if (TSDB_CODE_SUCCESS != code) {
      goto end;
    }
    listNode->pNodeList = group;
    code = genTbGroupDigest((SNode*)listNode, digest, &context);
    QUERY_CHECK_CODE(code, lino, end);

    nodesFree(listNode);

    code = pAPI->metaFn.metaGetCachedTbGroup(pVnode, pTableListInfo->idInfo.suid, context.digest,
                                             tListLen(context.digest), &tableList);
    QUERY_CHECK_CODE(code, lino, end);

    if (tableList) {
      taosArrayDestroy(pTableListInfo->pTableList);
      pTableListInfo->pTableList = tableList;
      qDebug("retrieve tb group list from cache, numOfTables:%d",
             (int32_t)taosArrayGetSize(pTableListInfo->pTableList));
      goto end;
    }
  }

  pUidTagList = taosArrayInit(8, sizeof(STUidTagInfo));
  QUERY_CHECK_NULL(pUidTagList, code, lino, end, terrno);

  for (int32_t i = 0; i < rows; ++i) {
    STableKeyInfo* pkeyInfo = taosArrayGet(pTableListInfo->pTableList, i);
    QUERY_CHECK_NULL(pkeyInfo, code, lino, end, terrno);
    STUidTagInfo info = {.uid = pkeyInfo->uid};
    void*        tmp = taosArrayPush(pUidTagList, &info);
    QUERY_CHECK_NULL(tmp, code, lino, end, terrno);
  }

  if (taosArrayGetSize(pUidTagList) > 0) {
    // Batch queries read current tags. WAL-version pinning is limited to the
    // stream-specific path.
    code = pAPI->metaFn.getTableTagsByUidVersion(pVnode, pTableListInfo->idInfo.suid, pUidTagList, -1, pHandle->txnId);
  } else {
    code = pAPI->metaFn.getTableTags(pVnode, pTableListInfo->idInfo.suid, pUidTagList, pHandle->txnId);
  }
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  // For triggers sourced from a virtual super table, vchild tags may be col-refs
  // (possibly multi-hop / cross-vnode). Always invoke resolveVTableTagChain;
  // the vnode-side implementation no-ops when suid is not a virtual stable, and
  // for virtual stables it merges chain-resolved tags onto literal tags so the
  // partition-by-tag groupId computed below sees the correct values. Only the group
  // columns' TAGs are resolved: they are the only ones read below, and resolving
  // unrelated TAGs would block on cross-vnode ref resolution.
  // A resolve failure is fatal here: the vnode helper rebuilds tags per uid and only
  // reports a missing uid at the end, so continuing would group the uids it could
  // not rebuild under a NULL tag and merge unrelated groups together.
  code = qGetColumnsFromNodeList(group, true, &pColList);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  if (pAPI->metaFn.resolveVTableTagChain != NULL) {
    SArray* pGroupCids = qBuildTagCidList(pColList);
    int32_t rc = pAPI->metaFn.resolveVTableTagChain(pVnode, pTableListInfo->idInfo.suid, pUidTagList, pGroupCids,
                                                    pHandle->txnId);
    if (pGroupCids != NULL) {
      taosArrayDestroy(pGroupCids);
    }
    if (rc != TSDB_CODE_SUCCESS) {
      qError("%s resolveVTableTagChain rc=0x%x suid=%" PRIu64, __func__, rc,
             (uint64_t)pTableListInfo->idInfo.suid);
      code = rc;
      goto end;
    }
  }

  int32_t numOfTables = taosArrayGetSize(pUidTagList);
  pResBlock = createTagValBlockForFilter(pColList, numOfTables, pUidTagList, pVnode, pAPI, 0);
  taosArrayDestroy(pColList);
  pColList = NULL;
  if (pResBlock == NULL) {
    code = terrno;
    goto end;
  }
  code = saveStreamPartitionInputs(pTableListInfo->partitionInputs, group, pResBlock, pUidTagList);
  QUERY_CHECK_CODE(code, lino, end);

  //  int64_t st1 = taosGetTimestampUs();
  //  qDebug("generate tag block rows:%d, cost:%ld us", rows, st1-st);

  pBlockList = taosArrayInit(2, POINTER_BYTES);
  QUERY_CHECK_NULL(pBlockList, code, lino, end, terrno);

  void* tmp = taosArrayPush(pBlockList, &pResBlock);
  QUERY_CHECK_NULL(tmp, code, lino, end, terrno);

  groupData = taosArrayInit(2, POINTER_BYTES);
  QUERY_CHECK_NULL(groupData, code, lino, end, terrno);

  SNode* pNode = NULL;
  FOREACH(pNode, group) {
    SScalarParam output = {0};

    switch (nodeType(pNode)) {
      case QUERY_NODE_VALUE:
        break;
      case QUERY_NODE_COLUMN:
      case QUERY_NODE_OPERATOR:
      case QUERY_NODE_CASE_WHEN:
      case QUERY_NODE_LOGIC_CONDITION:
      case QUERY_NODE_FUNCTION: {
        SExprNode* expNode = (SExprNode*)pNode;
        code = createResultData(&expNode->resType, rows, &output);
        if (code != TSDB_CODE_SUCCESS) {
          goto end;
        }
        break;
      }
      case QUERY_NODE_REMOTE_VALUE: {
        SRemoteValueNode* pRemote = (SRemoteValueNode*)pNode;
        code = qFetchRemoteNode(gTaskScalarExtra.pSubJobCtx, pRemote->subQIdx, pNode);
        QUERY_CHECK_CODE(code, lino, end);
        break;
      }
      
      default:
        code = TSDB_CODE_OPS_NOT_SUPPORT;
        goto end;
    }

    if (nodeType(pNode) == QUERY_NODE_COLUMN) {
      SColumnNode*     pSColumnNode = (SColumnNode*)pNode;
      SColumnInfoData* pColInfo = (SColumnInfoData*)taosArrayGet(pResBlock->pDataBlock, pSColumnNode->slotId);
      QUERY_CHECK_NULL(pColInfo, code, lino, end, terrno);
      code = colDataAssign(output.columnData, pColInfo, rows, NULL);
    } else if (nodeType(pNode) == QUERY_NODE_VALUE) {
      continue;
    } else {
      code = calculatePartitionExpr(pNode, pBlockList, &output, pTableListInfo->partitionInputs, pUidTagList,
                                    taosArrayGetSize(groupData));
    }

    if (code != TSDB_CODE_SUCCESS) {
      releaseColInfoData(output.columnData);
      goto end;
    }

    void* tmp = taosArrayPush(groupData, &output.columnData);
    QUERY_CHECK_NULL(tmp, code, lino, end, terrno);
  }

  // Outer constants have no column. Every appended inner key needs one,
  // or the split between the partition and group keys would shift.
  int32_t numOfGroupDataEntries = 0;
  int32_t outerCols = 0;
  int32_t remaining = LIST_LENGTH(group);
  FOREACH(pNode, group) {
    if (nodeType(pNode) != QUERY_NODE_VALUE) {
      ++numOfGroupDataEntries;
      if (remaining > innerCols) ++outerCols;
    }
    --remaining;
  }
  int32_t entries = (int32_t)taosArrayGetSize(groupData);
  if (entries != numOfGroupDataEntries ||
      numOfGroupDataEntries - outerCols != innerCols) {
    qError("%s group columns:%d expected:%d, inner columns:%d expected:%d",
           __func__, entries, numOfGroupDataEntries,
           numOfGroupDataEntries - outerCols, innerCols);
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    goto end;
  }

  int32_t baseIdLen = gIdFromBaseId ? sizeof(int64_t) : 0;
  int32_t keyLen = baseIdLen;
  if (innerCols > 0) {
    keyLen += sizeof(uint64_t);
    slots = tSimpleHashInit(64, taosPrefixedKeyHash);
    QUERY_CHECK_NULL(slots, code, lino, end, terrno);
    pTableListInfo->pEmptyGroupSlot = taosMemoryCalloc(rows, sizeof(uint32_t));
    QUERY_CHECK_NULL(pTableListInfo->pEmptyGroupSlot, code, lino, end, terrno);
  }
  SNode*  node;
  FOREACH(node, group) {
    SExprNode* pExpr = (SExprNode*)node;
    keyLen += pExpr->resType.bytes;
  }

  int32_t nullFlagSize = sizeof(int8_t) * LIST_LENGTH(group);
  keyLen += nullFlagSize;

  keyBuf = taosMemoryCalloc(1, keyLen);
  if (keyBuf == NULL) {
    code = terrno;
    goto end;
  }

  if (initRemainGroups) {
    pTableListInfo->remainGroups =
        taosHashInit(rows, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    if (pTableListInfo->remainGroups == NULL) {
      code = terrno;
      goto end;
    }
  }

  if (pTableListInfo->pGroupDataSlots != NULL) {
    // A rescan rebuilds the per-table row map; release the previous one first so
    // the rebuild cannot leak it.
    taosHashCleanup(pTableListInfo->pGroupDataRows);
    pTableListInfo->pGroupDataRows =
        taosHashInit(rows, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    QUERY_CHECK_NULL(pTableListInfo->pGroupDataRows, code, lino, end, terrno);
  }

  for (int i = 0; i < rows; i++) {
    STableKeyInfo* info = taosArrayGet(pTableListInfo->pTableList, i);
    QUERY_CHECK_NULL(info, code, lino, end, terrno);
    if (pTableListInfo->pGroupDataRows != NULL) {
      code = taosHashPut(pTableListInfo->pGroupDataRows, &info->uid, sizeof(info->uid), &i, sizeof(i));
      QUERY_CHECK_CODE(code, lino, end);
    }

    if (groupIdMap != NULL){
      gInfo = taosArrayInit(taosArrayGetSize(groupData), sizeof(SStreamGroupValue));
    }

    if (baseIdLen > 0) {
      *(uint64_t*)keyBuf = info->baseGId;
    }
    char* keyStart = keyBuf;
    char* isNull = keyStart + baseIdLen;
    char* pStart = isNull + nullFlagSize - innerCols;
    // groupData skips QUERY_NODE_VALUE nodes while keyLen above sums the whole list, so
    // the per-column expression must be located with a cursor that skips them too.
    SListCell* pGroupCell = NULL != group ? group->pHead : NULL;
    for (int j = 0; j < taosArrayGetSize(groupData); j++) {
      if (j == outerCols) {
        // Append the inner key after the partition key. Its constant
        // expressions can leave unused NULL flags that must stay zero.
        info->groupId = calcGroupId(keyStart, pStart - keyStart);
        keyStart = pStart;
        memcpy(keyStart, &info->groupId, sizeof(info->groupId));
        isNull = keyStart + sizeof(info->groupId);
        pStart = isNull + innerCols;
      }
      int32_t nullIndex = j < outerCols ? j : j - outerCols;
      while (NULL != pGroupCell && nodeType(pGroupCell->pNode) == QUERY_NODE_VALUE) {
        pGroupCell = pGroupCell->pNext;
      }
      SExprNode* pGroupExprAligned = NULL != pGroupCell ? (SExprNode*)pGroupCell->pNode : NULL;
      if (NULL != pGroupCell) {
        pGroupCell = pGroupCell->pNext;
      }
      SColumnInfoData* pValue = (SColumnInfoData*)taosArrayGetP(groupData, j);

      if (groupIdMap != NULL && gInfo != NULL) {
        int32_t ret = buildGroupInfo(pValue, i, gInfo);
        if (ret != TSDB_CODE_SUCCESS) {
          qError("buildGroupInfo failed at line %d since %s", __LINE__, tstrerror(ret));
          taosArrayDestroyEx(gInfo, tDestroySStreamGroupValue);
          gInfo = NULL;
        }
      }
      
      // keyBuf is budgeted from the group expressions' resType.bytes (see keyLen above),
      // so the per-column ceiling is the matching expression's width, not the source
      // column's info.bytes (which a virtual table may have widened beyond the budget).
      int32_t colCap = (NULL != pGroupExprAligned) ? pGroupExprAligned->resType.bytes : pValue->info.bytes;
      if (colDataIsNull_s(pValue, i)) {
        isNull[nullIndex] = 1;
      } else {
        isNull[nullIndex] = 0;
        char* data = colDataGetData(pValue, i);
        if (pValue->info.type == TSDB_DATA_TYPE_JSON) {
          // if (tTagIsJson(data)) {
          //   code = TSDB_CODE_QRY_JSON_IN_GROUP_ERROR;
          //   goto end;
          // }
          if (tTagIsJsonNull(data)) {
            isNull[nullIndex] = 1;
            continue;
          }
          int32_t len = getJsonValueLen(data);
          // A virtual table column may carry a value wider than declared -- refuse to
          // overrun the key buffer.
          if (len > colCap) {
            code = TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
            goto end;
          }
          memcpy(pStart, data, len);
          pStart += len;
        } else if (IS_VAR_DATA_TYPE(pValue->info.type)) {
          // Same ceiling basis as the JSON branch above, including for BLOB (the value's
          // own byte length, not the global BLOB maximum).
          if (IS_STR_DATA_BLOB(pValue->info.type)) {
            if (blobDataTLen(data) > colCap) {
              code = TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
              goto end;
            }
            memcpy(pStart, data, blobDataTLen(data));
            pStart += blobDataTLen(data);
          } else {
            if (varDataTLen(data) > colCap) {
              code = TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
              goto end;
            }
            memcpy(pStart, data, varDataTLen(data));
            pStart += varDataTLen(data);
          }
        } else {
          memcpy(pStart, data, pValue->info.bytes);
          pStart += pValue->info.bytes;
        }
      }
    }

    int32_t len = (int32_t)(pStart - keyStart);
    if (slots) {
      code = assignEmptyGroupSlot(pTableListInfo, slots, i, keyStart, len);
      QUERY_CHECK_CODE(code, lino, end);
    } else {
      info->groupId = calcGroupId(keyBuf, len);
    }
    if (groupIdMap != NULL && gInfo != NULL) {
      int32_t ret = taosHashPut(groupIdMap, &info->groupId, sizeof(info->groupId), &gInfo, POINTER_BYTES);
      if (ret != TSDB_CODE_SUCCESS) {
        qError("put groupid to map failed at line %d since %s", __LINE__, tstrerror(ret));
        taosArrayDestroyEx(gInfo, tDestroySStreamGroupValue);
      }
      qDebug("put groupid to map gid:%" PRIu64, info->groupId);
      gInfo = NULL;
    }
    if (initRemainGroups) {
      // groupId ~ table uid
      code = taosHashPut(pTableListInfo->remainGroups, &(info->groupId), sizeof(info->groupId), &(info->uid),
                         sizeof(info->uid));
      if (code == TSDB_CODE_DUP_KEY) {
        code = TSDB_CODE_SUCCESS;
      }
      QUERY_CHECK_CODE(code, lino, end);
    }
  }

  // Materialized scalar results need fresh evaluation, so the shared gate in
  // putTbGroupToCache bypasses the write for exactly the same states that
  // bypass the read above; the txn decision is one of them.
  code = putTbGroupToCache(pTableListInfo, groupIdMap, pAPI, pVnode, digest, context.digest,
                           (int32_t)tListLen(context.digest), txnBypass);
  QUERY_CHECK_CODE(code, lino, end);

  if (pTableListInfo->pGroupDataSlots != NULL) {
    // Release any previous array first so a rebuild without tableListClear
    // cannot leak it.
    taosArrayDestroyP(pTableListInfo->pGroupData, releaseColInfoData);
    pTableListInfo->pGroupData = groupData;
    groupData = NULL;
    retainReferencedGroupData(pTableListInfo, pTableListInfo->pGroupData, group);
  }

  //  int64_t st2 = taosGetTimestampUs();
  //  qDebug("calculate tag block rows:%d, cost:%ld us", rows, st2-st1);

end:
  tSimpleHashCleanup(slots);
  taosMemoryFreeClear(keyBuf);
  blockDataDestroy(pResBlock);
  taosArrayDestroy(pBlockList);
  taosArrayDestroyEx(pUidTagList, freeItem);
  taosArrayDestroyP(groupData, releaseColInfoData);
  taosArrayDestroyEx(gInfo, tDestroySStreamGroupValue);
  taosArrayDestroy(pColList);

  if (code != TSDB_CODE_SUCCESS) {
    // A partially filled row map must not outlive this failed build: the row
    // map and the group data it indexes are produced together, so drop both.
    // Keep pGroupDataSlots: it is derived from the plan by
    // initGroupDataSlotMap() and stays valid across rebuilds, and dropping it
    // here would silently disable result reuse for a reused table list. The
    // consumer already treats a slot without a row/data entry as "not
    // materialized" and falls back to the table tags.
    resetGroupData(pTableListInfo, true);
    qError("%s failed at line %d since %s, reusable group data dropped (slots kept:%d)", __func__, lino,
           tstrerror(code), pTableListInfo->pGroupDataSlots != NULL);
  }
  return code;
}

static int32_t nameComparFn(const void* p1, const void* p2) {
  const char* pName1 = *(const char**)p1;
  const char* pName2 = *(const char**)p2;

  int32_t ret = strcmp(pName1, pName2);
  if (ret == 0) {
    return 0;
  } else {
    return (ret > 0) ? 1 : -1;
  }
}

static SArray* getTableNameList(const SNodeListNode* pList) {
  int32_t    code = TSDB_CODE_SUCCESS;
  int32_t    lino = 0;
  int32_t    len = LIST_LENGTH(pList->pNodeList);
  SListCell* cell = pList->pNodeList->pHead;
  SArray*    pNewList = NULL;

  SArray* pTbList = taosArrayInit(len, POINTER_BYTES);
  QUERY_CHECK_NULL(pTbList, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

  for (int i = 0; i < pList->pNodeList->length; i++) {
    SValueNode* valueNode = (SValueNode*)cell->pNode;
    if (!IS_VAR_DATA_TYPE(valueNode->node.resType.type)) {
      terrno = TSDB_CODE_INVALID_PARA;
      taosArrayDestroy(pTbList);
      return NULL;
    }

    char* name = varDataVal(valueNode->datum.p);
    void* tmp = taosArrayPush(pTbList, &name);
    QUERY_CHECK_NULL(tmp, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
    cell = cell->pNext;
  }

  size_t numOfTables = taosArrayGetSize(pTbList);

  // order the name
  taosArraySort(pTbList, nameComparFn);

  // remove the duplicates
  pNewList = taosArrayInit(taosArrayGetSize(pTbList), sizeof(void*));
  QUERY_CHECK_NULL(pNewList, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  void* tmpTbl = taosArrayGet(pTbList, 0);
  QUERY_CHECK_NULL(tmpTbl, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  void* tmp = taosArrayPush(pNewList, tmpTbl);
  QUERY_CHECK_NULL(tmp, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

  for (int32_t i = 1; i < numOfTables; ++i) {
    char** name = taosArrayGetLast(pNewList);
    char** nameInOldList = taosArrayGet(pTbList, i);
    QUERY_CHECK_NULL(nameInOldList, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    if (strcmp(*name, *nameInOldList) == 0) {
      continue;
    }

    tmp = taosArrayPush(pNewList, nameInOldList);
    QUERY_CHECK_NULL(tmp, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  }

_end:
  taosArrayDestroy(pTbList);
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(pNewList);
    terrno = code;
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    return NULL;
  }
  return pNewList;
}

static int tableUidCompare(const void* a, const void* b) {
  uint64_t u1 = *(uint64_t*)a;
  uint64_t u2 = *(uint64_t*)b;

  if (u1 == u2) {
    return 0;
  }

  return u1 < u2 ? -1 : 1;
}

static int32_t filterTableInfoCompare(const void* a, const void* b) {
  STUidTagInfo* p1 = (STUidTagInfo*)a;
  STUidTagInfo* p2 = (STUidTagInfo*)b;

  if (p1->uid == p2->uid) {
    return 0;
  }

  return p1->uid < p2->uid ? -1 : 1;
}

static int32_t doInWithAnd(SNode* cond, void* pVnode, SArray* list, SStorageAPI* pAPI, uint64_t suid, int64_t txnId) {
  if (nodeType(cond) != QUERY_NODE_LOGIC_CONDITION || ((SLogicConditionNode*)cond)->condType != LOGIC_COND_TYPE_AND) {
    return -1;
  }

  SLogicConditionNode* pNode = (SLogicConditionNode*)cond;
  SNodeList*           pList = (SNodeList*)pNode->pParameterList;

  int32_t len = LIST_LENGTH(pList);
  if (len <= 0) {
    return -1;
  }

  SListCell* cell = pList->pHead;
  for (int i = 0; i < len; i++) {
    if (cell == NULL) break;
    if (nodeType(cell->pNode) == QUERY_NODE_OPERATOR &&
        optimizeTbnameInCondImpl(pVnode, list, cell->pNode, pAPI, suid, txnId) == 0) {
      return 0;
    }
    cell = cell->pNext;
  }
  return -1;
}

static int32_t optimizeTbnameInCond(void* pVnode, int64_t suid, SArray* list, SNode* cond, SStorageAPI* pAPI,
                                    int64_t version, int64_t txnId) {
  int32_t code = 0;
  int32_t lino = 0;
  if (nodeType(cond) == QUERY_NODE_OPERATOR) {
    code = optimizeTbnameInCondImpl(pVnode, list, cond, pAPI, suid, txnId);
  } else {
    code = doInWithAnd(cond, pVnode, list, pAPI, suid, txnId);
    if (0 != code) {
      // an OR built only from tbname equal conditions is a name-set lookup, resolve it the
      // same way; -1 (any other parameter shape) keeps the generic tag-filter path
      code = doTbnameEqWithOr(cond, pVnode, list, pAPI, suid, txnId);
    }
    QUERY_CHECK_CODE(code, lino, end);
    code = pAPI->metaFn.getTableTagsByUidVersion(pVnode, suid, list, version, txnId);
  }
  
end:
  return code;
}

// Resolve a list of table names (char* array aliasing value-node memory) to the uids of child
// tables of suid, replacing pExistedUidList with the result. When pExistedUidList comes in
// non-empty (e.g. candidates from the tag index), the result is intersected with it.
// code 0 with an empty list out is a valid "no name matched" outcome.
static int32_t getTableListByNames(void* pVnode, SArray* pTbList, SArray* pExistedUidList,
                                   SStorageAPI* pStoreAPI, uint64_t suid, int64_t txnId) {
  int32_t   code = 0;
  int32_t   numOfTables = taosArrayGetSize(pTbList);
  SArray*   pTableInfos = NULL;
  SHashObj* uHash = NULL;

  pTableInfos = taosArrayInit(numOfTables, sizeof(SMetaTableBatchInfo));
  if (NULL == pTableInfos) {
    code = terrno;
    goto end;
  }
  code = pStoreAPI->metaFn.getTableInfosByNames(pVnode, pTbList, pTableInfos, txnId);
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  size_t numOfExisted = taosArrayGetSize(pExistedUidList);  // len > 0 means there already have uids
  if (numOfExisted > 0) {
    uHash = taosHashInit(numOfExisted / 0.7, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    if (!uHash) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      code = terrno;
      goto end;
    }

    for (int i = 0; i < numOfExisted; i++) {
      STUidTagInfo* pTInfo = taosArrayGet(pExistedUidList, i);
      if (!pTInfo) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        code = terrno;
        goto end;
      }
      code = taosHashPut(uHash, &pTInfo->uid, sizeof(uint64_t), &i, sizeof(i));
      if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_DUP_KEY) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        goto end;
      }
    }
  }
  taosArrayClear(pExistedUidList);

  for (int i = 0; i < numOfTables; i++) {
    char                *name = taosArrayGetP(pTbList, i);
    SMetaTableBatchInfo *pInfo = taosArrayGet(pTableInfos, i);
    if (NULL == pInfo || pInfo->code != TSDB_CODE_SUCCESS || pInfo->uid == 0) {
      continue;
    }
    uint64_t uid = pInfo->uid;

    if ((pInfo->type == TSDB_CHILD_TABLE || pInfo->type == TSDB_VIRTUAL_CHILD_TABLE) && pInfo->suid == suid) {
      if (NULL == uHash || taosHashGet(uHash, &uid, sizeof(uid)) != NULL) {
        STUidTagInfo s = {.uid = uid, .name = name, .pTagVal = NULL};
        void*        tmp = taosArrayPush(pExistedUidList, &s);
        if (!tmp) {
          code = terrno;
          goto end;
        }
      }
    }
  }
  taosArraySort(pExistedUidList, filterTableInfoCompare);
  taosArrayRemoveDuplicate(pExistedUidList, filterTableInfoCompare, NULL);
end:
  taosArrayDestroy(pTableInfos);
  taosHashCleanup(uHash);
  return code;
}

static int32_t getTableListInInOperator(void* pVnode, SArray* pExistedUidList, SNodeListNode* pList,
                                        SStorageAPI* pStoreAPI, uint64_t suid, int64_t txnId) {
  SArray* pTbList = getTableNameList(pList);
  if (NULL == pTbList) {
    qDebug("%s failed to get table name list since %s", __func__, tstrerror(terrno));
    return terrno;
  }

  int32_t code = getTableListByNames(pVnode, pTbList, pExistedUidList, pStoreAPI, suid, txnId);
  taosArrayDestroy(pTbList);
  return code;
}

static bool isTbnameNode(const SNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    return FUNCTION_TYPE_TBNAME == ((SFunctionNode*)pNode)->funcType;
  }
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    return COLUMN_TYPE_TBNAME == ((SColumnNode*)pNode)->colType;
  }
  return false;
}

// value operand of a "tbname = <const>" operator: the tbname side may be either operand, and
// the value must be a non-NULL constant var-data node; NULL means the shape does not qualify
static SValueNode* getTbnameEqValue(SOperatorNode* pNode) {
  SValueNode* pValue = NULL;
  if (isTbnameNode(pNode->pLeft) && NULL != pNode->pRight && QUERY_NODE_VALUE == nodeType(pNode->pRight)) {
    pValue = (SValueNode*)pNode->pRight;
  } else if (isTbnameNode(pNode->pRight) && NULL != pNode->pLeft && QUERY_NODE_VALUE == nodeType(pNode->pLeft)) {
    pValue = (SValueNode*)pNode->pLeft;
  }
  if (NULL == pValue || !IS_VAR_DATA_TYPE(pValue->node.resType.type) || NULL == pValue->datum.p) {
    return NULL;
  }
  return pValue;
}

// tbname = 'const': resolve the name to uids via name.idx point lookups instead of fetching and
// scalar-filtering the tags of every child table of the super table. Both operand orders are
// accepted; only a constant var-data value qualifies, anything else falls back to the generic
// tag-filter path (the caller treats -1 as "not applicable").
static int32_t getTableListInEqualOperator(void* pVnode, SArray* pExistedUidList, SOperatorNode* pNode,
                                           SStorageAPI* pStoreAPI, uint64_t suid, int64_t txnId) {
  SValueNode* pValue = getTbnameEqValue(pNode);
  if (NULL == pValue) {
    return -1;
  }

  char*  name = varDataVal(pValue->datum.p);
  SArray* pTbList = taosArrayInit(1, POINTER_BYTES);
  if (NULL == pTbList) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    return terrno;
  }
  if (NULL == taosArrayPush(pTbList, &name)) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    taosArrayDestroy(pTbList);
    return terrno;
  }

  int32_t code = getTableListByNames(pVnode, pTbList, pExistedUidList, pStoreAPI, suid, txnId);
  taosArrayDestroy(pTbList);
  return code;
}

// tbname = 'a' or tbname = 'b' ...: when every parameter of the OR is a tbname equal condition,
// the whole condition is equivalent to a name-set lookup and resolves through name.idx point
// gets (result uids are deduped by getTableListByNames, so duplicate names are fine). Any other
// parameter shape returns -1 and keeps the generic tag-filter path.
static int32_t doTbnameEqWithOr(SNode* cond, void* pVnode, SArray* list, SStorageAPI* pAPI, uint64_t suid,
                                int64_t txnId) {
  if (nodeType(cond) != QUERY_NODE_LOGIC_CONDITION || ((SLogicConditionNode*)cond)->condType != LOGIC_COND_TYPE_OR) {
    return -1;
  }

  SLogicConditionNode* pNode = (SLogicConditionNode*)cond;
  SNodeList*           pList = (SNodeList*)pNode->pParameterList;

  int32_t len = LIST_LENGTH(pList);
  if (len <= 0) {
    return -1;
  }

  SArray* pTbList = taosArrayInit(len, POINTER_BYTES);
  if (NULL == pTbList) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    return terrno;
  }

  SListCell* cell = pList->pHead;
  for (int i = 0; i < len; i++) {
    if (cell == NULL) break;
    SValueNode* pValue = NULL;
    if (nodeType(cell->pNode) == QUERY_NODE_OPERATOR &&
        OP_TYPE_EQUAL == ((SOperatorNode*)cell->pNode)->opType) {
      pValue = getTbnameEqValue((SOperatorNode*)cell->pNode);
    }
    if (NULL == pValue) {
      taosArrayDestroy(pTbList);
      return -1;
    }
    char* name = varDataVal(pValue->datum.p);
    if (NULL == taosArrayPush(pTbList, &name)) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      taosArrayDestroy(pTbList);
      return terrno;
    }
    cell = cell->pNext;
  }

  int32_t code = getTableListByNames(pVnode, pTbList, list, pAPI, suid, txnId);
  taosArrayDestroy(pTbList);
  return code;
}

// only return uid that does not contained in pExistedUidList
static int32_t optimizeTbnameInCondImpl(void* pVnode, SArray* pExistedUidList, SNode* pTagCond, SStorageAPI* pStoreAPI,
                                        uint64_t suid, int64_t txnId) {
  SOperatorNode* pNode = (SOperatorNode*)pTagCond;
  if (OP_TYPE_EQUAL == pNode->opType) {
    return getTableListInEqualOperator(pVnode, pExistedUidList, pNode, pStoreAPI, suid, txnId);
  }
  if (pNode->opType != OP_TYPE_IN) {
    return -1;
  }

  if ((pNode->pLeft != NULL && ((nodeType(pNode->pLeft) == QUERY_NODE_FUNCTION &&
                                 ((SFunctionNode*)pNode->pLeft)->funcType == FUNCTION_TYPE_TBNAME)) ||
       (nodeType(pNode->pLeft) == QUERY_NODE_COLUMN && ((SColumnNode*)pNode->pLeft)->colType == COLUMN_TYPE_TBNAME)) &&
      (pNode->pRight != NULL && nodeType(pNode->pRight) == QUERY_NODE_NODE_LIST)) {
    SNodeListNode* pList = (SNodeListNode*)pNode->pRight;

    int32_t len = LIST_LENGTH(pList->pNodeList);
    if (len <= 0) {
      return -1;
    }

    return getTableListInInOperator(pVnode, pExistedUidList, pList, pStoreAPI, suid, txnId);
  }

  return -1;
}

SSDataBlock* createTagValBlockForFilter(SArray* pColList, int32_t numOfTables, SArray* pUidTagList, void* pVnode,
                                        SStorageAPI* pStorageAPI, int64_t txnId) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pResBlock = NULL;
  code = createDataBlock(&pResBlock);
  QUERY_CHECK_CODE(code, lino, _end);

  for (int32_t i = 0; i < taosArrayGetSize(pColList); ++i) {
    SColumnInfoData colInfo = {0};
    void*           tmp = taosArrayGet(pColList, i);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
    colInfo.info = *(SColumnInfo*)tmp;
    code = blockDataAppendColInfo(pResBlock, &colInfo);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  code = blockDataEnsureCapacity(pResBlock, numOfTables);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    blockDataDestroy(pResBlock);
    return NULL;
  }

  pResBlock->info.rows = numOfTables;

  int32_t numOfCols = taosArrayGetSize(pResBlock->pDataBlock);

  for (int32_t i = 0; i < numOfTables; i++) {
    STUidTagInfo* p1 = taosArrayGet(pUidTagList, i);
    QUERY_CHECK_NULL(p1, code, lino, _end, terrno);

    for (int32_t j = 0; j < numOfCols; j++) {
      SColumnInfoData* pColInfo = (SColumnInfoData*)taosArrayGet(pResBlock->pDataBlock, j);
      QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);

      if (pColInfo->info.colId == -1) {  // tbname
        char str[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
        if (p1->name != NULL) {
          STR_TO_VARSTR(str, p1->name);
        } else {  // name is not retrieved during filter
          code = pStorageAPI->metaFn.getTableNameByUid(pVnode, p1->uid, str, txnId);
          QUERY_CHECK_CODE(code, lino, _end);
        }

        code = colDataSetVal(pColInfo, i, str, false);
        QUERY_CHECK_CODE(code, lino, _end);
#if TAG_FILTER_DEBUG
        qDebug("tagfilter uid:%ld, tbname:%s", *uid, str + 2);
#endif
      } else {
        STagVal tagVal = {0};
        tagVal.cid = pColInfo->info.colId;
        if (p1->pTagVal == NULL) {
          colDataSetNULL(pColInfo, i);
        } else {
          const char* p = pStorageAPI->metaFn.extractTagVal(p1->pTagVal, pColInfo->info.type, &tagVal);

          if (p == NULL || (pColInfo->info.type == TSDB_DATA_TYPE_JSON && ((STag*)p)->nTag == 0)) {
            colDataSetNULL(pColInfo, i);
          } else if (pColInfo->info.type == TSDB_DATA_TYPE_JSON) {
            code = colDataSetVal(pColInfo, i, p, false);
            QUERY_CHECK_CODE(code, lino, _end);
          } else if (IS_VAR_DATA_TYPE(pColInfo->info.type)) {
            if (IS_STR_DATA_BLOB(pColInfo->info.type)) {
              QUERY_CHECK_CODE(code = TSDB_CODE_BLOB_NOT_SUPPORT_TAG, lino, _end);
            }
            char* tmp = taosMemoryMalloc(tagVal.nData + VARSTR_HEADER_SIZE + 1);
            QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
            varDataSetLen(tmp, tagVal.nData);
            memcpy(tmp + VARSTR_HEADER_SIZE, tagVal.pData, tagVal.nData);
            code = colDataSetVal(pColInfo, i, tmp, false);
#if TAG_FILTER_DEBUG
            qDebug("tagfilter varch:%s", tmp + 2);
#endif
            taosMemoryFree(tmp);
            QUERY_CHECK_CODE(code, lino, _end);
          } else {
            code = colDataSetVal(pColInfo, i, (const char*)&tagVal.i64, false);
            QUERY_CHECK_CODE(code, lino, _end);
#if TAG_FILTER_DEBUG
            if (pColInfo->info.type == TSDB_DATA_TYPE_INT) {
              qDebug("tagfilter int:%d", *(int*)(&tagVal.i64));
            } else if (pColInfo->info.type == TSDB_DATA_TYPE_DOUBLE) {
              qDebug("tagfilter double:%f", *(double*)(&tagVal.i64));
            }
#endif
          }
        }
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pResBlock);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    terrno = code;
    return NULL;
  }
  return pResBlock;
}

static int32_t doSetQualifiedUid(SArray* pUidList, const SArray* pUidTagList, SColumnInfoData* colData,
                                 STableListInfo* pTableListInfo) {
  taosArrayClear(pUidList);

  int32_t       numOfTables = taosArrayGetSize(pUidTagList);
  bool* pResultList = colData == NULL ? NULL : (bool*)colData->pData;
  for (int32_t i = 0; i < numOfTables; ++i) {
    if (pResultList != NULL && !pResultList[i]) {
       continue;
    }
    STUidTagInfo* tmpTag = (STUidTagInfo*)taosArrayGet(pUidTagList, i);
    if (!tmpTag) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    uint64_t uid = tmpTag->uid;
    qDebug("tagfilter get uid:%" PRId64, uid);

    void* tmp = taosArrayPush(pUidList, &uid);
    if (tmp == NULL) {
      return terrno;
    }

    if (pTableListInfo != NULL && tmpTag->name != NULL) {
      int32_t code = tableListPutTbname(pTableListInfo, uid, tmpTag->name);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t copyExistedUids(SArray* pUidTagList, const SArray* pUidList) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numOfExisted = taosArrayGetSize(pUidList);
  if (numOfExisted == 0) {
    return code;
  }

  for (int32_t i = 0; i < numOfExisted; ++i) {
    uint64_t* uid = taosArrayGet(pUidList, i);
    if (!uid) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    STUidTagInfo info = {.uid = *uid};
    void*        tmp = taosArrayPush(pUidTagList, &info);
    if (!tmp) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return code;
    }
  }
  return code;
}

static EDealRes getCids(SNode** pNode, void* pContext) {
  SHashObj* colHash = (SHashObj*)pContext;
  col_id_t colId = 0;
  if (QUERY_NODE_COLUMN == nodeType((*pNode))) {
    colId = (*(SColumnNode**)pNode)->colId;
  } else {
    return DEAL_RES_CONTINUE;
  }

  int32_t tempRes = taosHashPut(colHash, &colId, sizeof(colId), pNode, sizeof((*pNode)));
  if (tempRes != TSDB_CODE_SUCCESS ) {
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

SNode* getTagCondNodeForQueryTmq(void* tinfo) {
  SExecTaskInfo* pTaskInfo = (SExecTaskInfo*)tinfo;
  const char*    id = GET_TASKID(pTaskInfo);
  int32_t        code = 0;

  // traverse to the stream scanner node to add this table id
  SOperatorInfo* pInfo = NULL;
  code = extractOperatorInTree(pTaskInfo->pRoot, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, id, &pInfo);
  if (code != 0 || pInfo == NULL) {
    return NULL;
  }

  STmqQueryScanInfo* pScanInfo = pInfo->info;
  return pScanInfo->pTagCond;
}

SNode* getTagCondNodeForStableTmq(void* node) {
  return node == NULL ? NULL : ((SSubplan*)node)->pTagCond;
}

bool checkCidInTagCondition(SNode* pTagCond, SArray* cidList) {
  if (pTagCond == NULL) { 
    return false;
  }
  bool result = true;
  SHashObj *colHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT), true, HASH_NO_LOCK);
  if (colHash == NULL) {
    goto end;
  }

  nodesRewriteExprPostOrder(&pTagCond, getCids, (void*)colHash);
  if (cidList != NULL) {
    int32_t numOfCols = taosArrayGetSize(cidList);
    int32_t i = 0;
    for (; i < numOfCols; ++i) {
      col_id_t* pCid = taosArrayGet(cidList, i);
      void* data = taosHashGet(colHash, pCid, sizeof(*pCid));
      if (data != NULL) break;
    }
    if (i == numOfCols) { // no tag column involved in condition
      result = false;
      goto end;
    }
  }

end:
  taosHashCleanup(colHash);
  return result;
}

typedef struct {
  int64_t         suid;
  int64_t         txnId;
  void*           pVnode;
  SStorageAPI*    pAPI;
  STableListInfo* pTableListInfo;
  SNode*          pCond;
  SArray*         pCols;
  SRefChainCtx    refs;
} STagRefChildFilterCtx;

static EDealRes queryFilterHasRefTag(SNode* pNode, void* pContext) {
  if (nodeType(pNode) == QUERY_NODE_COLUMN && ((SColumnNode*)pNode)->colType == COLUMN_TYPE_TAG &&
      ((SColumnNode*)pNode)->hasRef) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t filterTagRefChildBatch(STagRefChildFilterCtx* pCtx, SArray* pTags, SArray* pMatches) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;
  SArray*      pBlocks = NULL;
  SScalarParam output = {0};
  SDataType    type = {.type = TSDB_DATA_TYPE_BOOL, .bytes = sizeof(bool)};
  int32_t      rows = taosArrayGetSize(pTags);

  code = pCtx->pAPI->metaFn.getTableTagsByUidVersion(pCtx->pVnode, pCtx->suid, pTags, -1, pCtx->txnId);
  QUERY_CHECK_CODE(code, lino, _end);
  code = resolveQueryVirtualTags(&pCtx->refs, pTags, pCtx->pCols);
  QUERY_CHECK_CODE(code, lino, _end);
  // TagScan keeps positional slots, but scalar filtering must not see deleted
  // children: an IS NULL predicate could otherwise accept a missing UID.
  for (int32_t i = rows - 1; i >= 0; --i) {
    STUidTagInfo* pTag = taosArrayGet(pTags, i);
    if (pTag->uid == 0) {
      freeItem(pTag);
      taosArrayRemove(pTags, i);
    }
  }
  rows = taosArrayGetSize(pTags);
  if (rows == 0) goto _end;
  pBlock = createTagValBlockForFilter(pCtx->pCols, rows, pTags, pCtx->pVnode, pCtx->pAPI, pCtx->txnId);
  QUERY_CHECK_NULL(pBlock, code, lino, _end, terrno);
  pBlocks = taosArrayInit(1, POINTER_BYTES);
  QUERY_CHECK_NULL(pBlocks, code, lino, _end, terrno);
  QUERY_CHECK_NULL(taosArrayPush(pBlocks, &pBlock), code, lino, _end, terrno);
  code = createResultData(&type, rows, &output);
  QUERY_CHECK_CODE(code, lino, _end);
  gTaskScalarExtra.pStreamInfo = NULL;
  gTaskScalarExtra.pStreamRange = NULL;
  code = scalarCalculate(pCtx->pCond, pBlocks, &output, &gTaskScalarExtra);
  QUERY_CHECK_CODE(code, lino, _end);

  for (int32_t i = 0; i < rows; ++i) {
    if (!colDataIsNull_f(output.columnData, i) && ((bool*)output.columnData->pData)[i]) {
      STUidTagInfo* pTag = taosArrayGet(pTags, i);
      QUERY_CHECK_NULL(taosArrayPush(pMatches, &pTag->uid), code, lino, _end, terrno);
      if (pTag->name != NULL) {
        code = tableListPutTbname(pCtx->pTableListInfo, pTag->uid, pTag->name);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }

_end:
  blockDataDestroy(pBlock);
  taosArrayDestroy(pBlocks);
  colDataDestroy(output.columnData);
  taosMemoryFree(output.columnData);
  if (code != TSDB_CODE_SUCCESS) qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

// Resolve only predicate tags, in bounded batches, before collecting full
// column refs. Keep the stream path on its existing metadata transaction flow.
static int32_t filterChildTableListByTagRef(STagRefChildFilterCtx* pCtx, SArray* pUids) {
  enum { kTagRefFilterBatchSize = 1024 };
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SArray* pTags = NULL;
  SArray* pMatches = NULL;
  SArray* pNamedTags = NULL;
  bool narrowed = false;

  code = qGetColumnsFromNodeList(pCtx->pCond, false, &pCtx->pCols);
  QUERY_CHECK_CODE(code, lino, _end);
  pNamedTags = taosArrayInit(8, sizeof(STUidTagInfo));
  QUERY_CHECK_NULL(pNamedTags, code, lino, _end, terrno);
  code = copyExistedUids(pNamedTags, pUids);
  QUERY_CHECK_CODE(code, lino, _end);
  code = optimizeTbnameInCond(pCtx->pVnode, pCtx->suid, pNamedTags, pCtx->pCond, pCtx->pAPI, -1, pCtx->txnId);
  narrowed = (code == TSDB_CODE_SUCCESS);
  if (code == -1) code = TSDB_CODE_SUCCESS;  // No supported tbname restriction.
  QUERY_CHECK_CODE(code, lino, _end);
  if (!narrowed && taosArrayGetSize(pUids) == 0) {
    code = pCtx->pAPI->metaFn.getChildTableList(pCtx->pVnode, pCtx->suid, pUids);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  pTags = taosArrayInit(kTagRefFilterBatchSize, sizeof(STUidTagInfo));
  QUERY_CHECK_NULL(pTags, code, lino, _end, terrno);
  pMatches = taosArrayInit(8, sizeof(uint64_t));
  QUERY_CHECK_NULL(pMatches, code, lino, _end, terrno);
  int32_t total = narrowed ? taosArrayGetSize(pNamedTags) : taosArrayGetSize(pUids);
  for (int32_t start = 0; start < total; start += kTagRefFilterBatchSize) {
    taosArrayClearEx(pTags, freeItem);
    int32_t end = TMIN(start + kTagRefFilterBatchSize, total);
    for (int32_t i = start; i < end; ++i) {
      STUidTagInfo* pNamedTag = NULL;
      STUidTagInfo tag = {0};
      if (narrowed) {
        pNamedTag = taosArrayGet(pNamedTags, i);
        tag = *pNamedTag;
      } else {
        tag.uid = *(uint64_t*)taosArrayGet(pUids, i);
      }
      QUERY_CHECK_NULL(taosArrayPush(pTags, &tag), code, lino, _end, terrno);
      if (pNamedTag != NULL) pNamedTag->pTagVal = NULL;  // Ownership moves to the batch.
    }
    code = filterTagRefChildBatch(pCtx, pTags, pMatches);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  taosArrayClear(pUids);
  if (taosArrayGetSize(pMatches) > 0) {
    QUERY_CHECK_NULL(taosArrayAddBatch(pUids, taosArrayGet(pMatches, 0), taosArrayGetSize(pMatches)),
                     code, lino, _end, terrno);
  }

_end:
  taosArrayDestroyEx(pTags, freeItem);
  taosArrayDestroyEx(pNamedTags, freeItem);
  taosArrayDestroy(pMatches);
  taosArrayDestroy(pCtx->pCols);
  clearQueryTagRefContext(&pCtx->refs);
  if (code != TSDB_CODE_SUCCESS) qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

int32_t doFilterByTagCond(int64_t suid, SArray* pUidList, int64_t version, SNode* pTagCond, void* pVnode,
                          SIdxFltStatus status, SStorageAPI* pAPI, void* pStreamInfo, int64_t txnId,
                          STableListInfo* pTableListInfo) {
  if (pTagCond == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  terrno = TSDB_CODE_SUCCESS;

  if (status == SFLT_ACCURATE_INDEX) {
    // The tag index already returned the exact matching child table UIDs for pTagCond,
    // so skip fetching each table's tags and re-evaluating the condition.
    qDebug("skip tag filter because tag index result is accurate, suid:%" PRId64 ", tables:%d", suid,
           (int32_t)taosArrayGetSize(pUidList));
    return TSDB_CODE_SUCCESS;
  }

  int32_t      lino = 0;
  int32_t      code = TSDB_CODE_SUCCESS;
  SArray*      pBlockList = NULL;
  SSDataBlock* pResBlock = NULL;
  SScalarParam output = {0};
  SArray*      pUidTagList = NULL;
  SArray*      pColList = NULL;
  int64_t      generation[2] = {0};
  const int64_t* allChildrenGeneration = NULL;

  SDataType type = {.type = TSDB_DATA_TYPE_BOOL, .bytes = sizeof(bool)};

  pUidTagList = taosArrayInit(10, sizeof(STUidTagInfo));
  QUERY_CHECK_NULL(pUidTagList, code, lino, end, terrno);

  // pUidList size is 0 if tagIndex is NULL and in query condition
  code = copyExistedUids(pUidTagList, pUidList);
  QUERY_CHECK_CODE(code, lino, end);

  // Narrow down the scope of the tablelist set if there is tbname in condition and And Logical operator
  code = optimizeTbnameInCond(pVnode, suid, pUidTagList, pTagCond, pAPI, version, txnId);
  if (code == 0) {
    if (nodeType(pTagCond) == QUERY_NODE_OPERATOR) {
      goto end;
    }
  } else {
    qDebug("pUidTagList size:%d", (int32_t)taosArrayGetSize(pUidTagList));

    // A non-NOT_INDEX index result is a candidate superset for every logic shape:
    // AND intersects supersets and OR unions supersets, so the scalar re-check over
    // the candidate uids stays exact. ACCURATE already returned early above.
    // The second clause keeps externally supplied candidates (e.g. child table tagCond).
    if (status != SFLT_NOT_INDEX || taosArrayGetSize(pUidTagList) > 0) {
      code = pAPI->metaFn.getTableTagsByUidVersion(pVnode, suid, pUidTagList, version, txnId);
    } else {
      taosArrayClearEx(pUidTagList, freeItem);  // no candidate uid: evaluate over all child tables
      if (pStreamInfo != NULL && version == -1 && txnId == 0 &&
          pAPI->metaFn.getStreamLiteralTagGeneration != NULL &&
          pAPI->metaFn.getStreamLiteralTagGeneration(pVnode, suid, 0, generation)) {
        allChildrenGeneration = generation;
      }
      code = pAPI->metaFn.getTableTags(pVnode, suid, pUidTagList, txnId);
    }
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to get table tags from meta, reason:%s, suid:%" PRIu64, tstrerror(code),suid);
      terrno = code;
      QUERY_CHECK_CODE(code, lino, end);
    }
  }

  qDebug("final pUidTagList size:%d", (int32_t)taosArrayGetSize(pUidTagList));

  int32_t numOfTables = taosArrayGetSize(pUidTagList);
  if (numOfTables == 0) {
    goto end;
  }

  // Extract the TAG columns the condition really reads before touching any ref
  // chain: only those CIDs have to be resolved below.
  code = qGetColumnsFromNodeList(pTagCond, false, &pColList); 
  if (code != TSDB_CODE_SUCCESS) {
    goto end;
  }

  // A virtual child table stores a tag column that is a reference (`TAGS (... from
  // db.tb.tag)`) as NULL in its own tag blob; the literal value only exists behind the
  // ref chain and is resolved at query time. Resolve those refs before evaluating the
  // condition, otherwise every virtual child is rejected here and a condition over a
  // referenced TAG (e.g. a stream PRE_FILTER) prunes the whole virtual super table --
  // the stream reader would then have no source table at all.
  // Only the condition's TAG CIDs are passed down. Resolving unrelated TAGs would block
  // on cross-vnode ref resolution (bounded by STREAM_VTB_RPC_TIMEOUT_MS) while the
  // stream reader holds its own write lock, and a condition written on literal TAGs
  // must not pay for any ref resolution at all.
  // The vnode-side helper merges the chain-resolved values into pTagVal and is a no-op
  // when suid is not a virtual stable. txnId keeps the caller's batch metadata snapshot:
  // a virtual child created in the same transaction must stay visible here, otherwise
  // the resolve reports it as missing and aborts a query whose literal TAGs are fine.
  if (pAPI->metaFn.resolveVTableTagChain != NULL) {
    SArray* pTagCids = qBuildTagCidList(pColList);
    int32_t rc = pStreamInfo != NULL && version == -1 && txnId == 0 &&
                         pAPI->metaFn.resolveStreamVTableFilterTags != NULL
                     ? pAPI->metaFn.resolveStreamVTableFilterTags(pVnode, suid, pUidTagList, pTagCids,
                                                                allChildrenGeneration)
                     : pAPI->metaFn.resolveVTableTagChain(pVnode, suid, pUidTagList, pTagCids, txnId);
    if (rc != TSDB_CODE_SUCCESS) {
      qError("%s resolveVTableTagChain rc=0x%x suid=%" PRIu64 " nCids=%d", __func__, rc, (uint64_t)suid,
            pTagCids == NULL ? -1 : (int32_t)taosArrayGetSize(pTagCids));
    }
    if (pTagCids != NULL) {
      taosArrayDestroy(pTagCids);
    }
    code = rc;
    QUERY_CHECK_CODE(code, lino, end);
  }

  pResBlock = createTagValBlockForFilter(pColList, numOfTables, pUidTagList, pVnode, pAPI, txnId);
  taosArrayDestroy(pColList);
  pColList = NULL;
  if (pResBlock == NULL) {
    code = terrno;
    QUERY_CHECK_CODE(code, lino, end);
  }

  //fprintDataBlock(pResBlock, "tagFilter", "", 0);

  //  int64_t st1 = taosGetTimestampUs();
  //  qDebug("generate tag block rows:%d, cost:%ld us", rows, st1-st);
  pBlockList = taosArrayInit(2, POINTER_BYTES);
  QUERY_CHECK_NULL(pBlockList, code, lino, end, terrno);

  void* tmp = taosArrayPush(pBlockList, &pResBlock);
  QUERY_CHECK_NULL(tmp, code, lino, end, terrno);

  code = createResultData(&type, numOfTables, &output);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    QUERY_CHECK_CODE(code, lino, end);
  }

  gTaskScalarExtra.pStreamInfo = pStreamInfo;
  gTaskScalarExtra.pStreamRange = NULL;
  code = scalarCalculate(pTagCond, pBlockList, &output, &gTaskScalarExtra);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to calculate scalar, reason:%s", tstrerror(code));
    terrno = code;
    QUERY_CHECK_CODE(code, lino, end);
  }

end:
  if (code == 0) {
    code = doSetQualifiedUid(pUidList, pUidTagList, output.columnData, pTableListInfo);
    lino = __LINE__;
  }
  
  if (code != 0) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  taosArrayDestroy(pColList);
  blockDataDestroy(pResBlock);
  taosArrayDestroy(pBlockList);
  taosArrayDestroyEx(pUidTagList, freeItem);

  colDataDestroy(output.columnData);
  taosMemoryFreeClear(output.columnData);
  return code;
}

typedef struct {
  int32_t                 code;
  SStreamRuntimeFuncInfo* pStreamRuntimeInfo;
  bool                    useNullSafeTagEquality;
} PlaceHolderContext;

static EDealRes replacePlaceHolderColumn(SNode** pNode, void* pContext) {
  PlaceHolderContext* pData = (PlaceHolderContext*)pContext;
  if (pData->useNullSafeTagEquality && nodeType(*pNode) == QUERY_NODE_OPERATOR) {
    SOperatorNode* pOp = (SOperatorNode*)*pNode;
    if (pOp->opType == OP_TYPE_EQUAL && fmIsStreamTagPartitionEquality(pOp)) {
      pOp->opType = OP_TYPE_NULL_SAFE_EQUAL;
      qTrace("rewrite stream TAG partition equality as NULL-safe comparison");
    }
  }
  if (QUERY_NODE_FUNCTION != nodeType((*pNode))) {
    return DEAL_RES_CONTINUE;
  }
  SFunctionNode* pFuncNode = *(SFunctionNode**)(pNode);
  if (!fmIsStreamPesudoColVal(pFuncNode->funcId)) {
    return DEAL_RES_CONTINUE;
  }
  pData->code = fmSetStreamPseudoFuncParamVal(pFuncNode->funcId, pFuncNode->pParameterList, pData->pStreamRuntimeInfo);
  if (pData->code != TSDB_CODE_SUCCESS) {
    return DEAL_RES_ERROR;
  }
  SNode* pFirstParam = nodesListGetNode(pFuncNode->pParameterList, 0);
  ((SValueNode*)pFirstParam)->translate = true;
  SValueNode* res = NULL;
  pData->code = nodesCloneNode(pFirstParam, (SNode**)&res);
  if (NULL == res) {
    return DEAL_RES_ERROR;
  }
  nodesDestroyNode(*pNode);
  *pNode = (SNode*)res;

  return DEAL_RES_CONTINUE;
}

static int32_t extractTagColId(SOperatorNode* pOpNode, SArray* pColIdArray) {
  SNode* pLeft = pOpNode->pLeft;
  SNode* pRight = pOpNode->pRight;
  SColumnNode* pColNode = nodeType(pLeft) == QUERY_NODE_COLUMN ?
    (SColumnNode*)pLeft : (SColumnNode*)pRight;

  col_id_t colId = pColNode->colId;
  return taosArrayPush(pColIdArray, &colId) == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t buildTagCondKey(
  const SNode* pTagCond, char** pTagCondKey,
  int32_t* tagCondKeyLen, SArray** pTagColIds) {
  if (NULL == pTagCond ||
    (nodeType(pTagCond) != QUERY_NODE_OPERATOR &&
      nodeType(pTagCond) != QUERY_NODE_LOGIC_CONDITION)) {
    qError("invalid parameter to extract tag filter symbol");
    return TSDB_CODE_INTERNAL_ERROR;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  *pTagColIds = taosArrayInit(4, sizeof(col_id_t));
  QUERY_CHECK_NULL(*pTagColIds, code, lino, _end, terrno);

  if (nodeType(pTagCond) == QUERY_NODE_OPERATOR) {
    code = extractTagColId((SOperatorNode*)pTagCond, *pTagColIds);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (nodeType(pTagCond) == QUERY_NODE_LOGIC_CONDITION) {
    SNode* pChild = NULL;
    FOREACH(pChild, ((SLogicConditionNode*)pTagCond)->pParameterList) {
      code = extractTagColId((SOperatorNode*)pChild, *pTagColIds);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  taosArraySort(*pTagColIds, compareUint16Val);

  // encode ordered colIds into key string, separated by ','
  *tagCondKeyLen =
    (int32_t)(taosArrayGetSize(*pTagColIds) * (sizeof(col_id_t) + 1) - 1);
  *pTagCondKey = (char*)taosMemoryCalloc(1, *tagCondKeyLen);
  TSDB_CHECK_NULL(*pTagCondKey, code, lino, _end, terrno);
  char* pStart = *pTagCondKey;
  for (int32_t i = 0; i < taosArrayGetSize(*pTagColIds); ++i) {
    col_id_t* pColId = (col_id_t*)taosArrayGet(*pTagColIds, i);
    TSDB_CHECK_NULL(pColId, code, lino, _end, terrno);
    memcpy(pStart, pColId, sizeof(col_id_t));
    pStart += sizeof(col_id_t);
    if (i != taosArrayGetSize(*pTagColIds) - 1) {
      *pStart = ',';
      pStart += 1;
    }
  }

_end:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    terrno = code;
  }
  return code;
}

static bool tagFilterIntegerFits(int8_t tagType, const SValueNode* pValue) {
  int8_t valueType = pValue->node.resType.type;
  if ((!IS_INTEGER_TYPE(tagType) && tagType != TSDB_DATA_TYPE_BOOL) || !IS_INTEGER_TYPE(valueType)) return false;
  if (IS_UNSIGNED_NUMERIC_TYPE(valueType)) {
    return pValue->datum.u <= (uint64_t)tDataTypes[tagType].maxValue;
  }
  if (IS_UNSIGNED_NUMERIC_TYPE(tagType)) {
    return pValue->datum.i >= 0 && (uint64_t)pValue->datum.i <= (uint64_t)tDataTypes[tagType].maxValue;
  }
  return pValue->datum.i >= tDataTypes[tagType].minValue && pValue->datum.i <= tDataTypes[tagType].maxValue;
}

static bool tagFilterValueFits(SDataType type, const SValueNode* pValue) {
  return !pValue->isNull &&
         (tagFilterIntegerFits(type.type, pValue) ||
          (type.type == pValue->node.resType.type &&
           (type.type == TSDB_DATA_TYPE_BOOL || type.type == TSDB_DATA_TYPE_TIMESTAMP ||
            type.type == TSDB_DATA_TYPE_VARCHAR || type.type == TSDB_DATA_TYPE_VARBINARY ||
            type.type == TSDB_DATA_TYPE_NCHAR))) &&
         (!IS_VAR_DATA_TYPE(type.type) ||
          (pValue->datum.p != NULL && varDataLen(pValue->datum.p) <= type.bytes - VARSTR_HEADER_SIZE));
}

static bool tagFilterNullKeySupported(int8_t type) {
  return IS_INTEGER_TYPE(type) || type == TSDB_DATA_TYPE_BOOL || type == TSDB_DATA_TYPE_TIMESTAMP ||
         type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_VARBINARY || type == TSDB_DATA_TYPE_NCHAR;
}

static EDealRes canOptimizeTagCondFilter(SNode* pTagCond, void* pContext) {
  if (NULL == pTagCond) {
    *(bool*)pContext = false;
    return DEAL_RES_END;
  }
  if (nodeType(pTagCond) == QUERY_NODE_VALUE ||
    nodeType(pTagCond) == QUERY_NODE_COLUMN) {
    return DEAL_RES_CONTINUE;
  }
  if (nodeType(pTagCond) == QUERY_NODE_OPERATOR &&
      (((SOperatorNode*)pTagCond)->opType == OP_TYPE_EQUAL ||
       ((SOperatorNode*)pTagCond)->opType == OP_TYPE_NULL_SAFE_EQUAL)) {
    SOperatorNode* pOp = (SOperatorNode*)pTagCond;
    SNode*         pColumn = nodeType(pOp->pLeft) == QUERY_NODE_COLUMN ? pOp->pLeft : pOp->pRight;
    SNode*         pOther = pColumn == pOp->pLeft ? pOp->pRight : pOp->pLeft;
    if (nodeType(pColumn) == QUERY_NODE_COLUMN && nodeType(pOther) == QUERY_NODE_FUNCTION &&
        fmIsStreamPesudoColVal(((SFunctionNode*)pOther)->funcId)) {
      return DEAL_RES_CONTINUE;  // Recheck after replacing the placeholder with its value.
    }
    if (nodeType(pColumn) == QUERY_NODE_COLUMN && nodeType(pOther) == QUERY_NODE_VALUE) {
      const SColumnNode* pTag = (const SColumnNode*)pColumn;
      const SValueNode* pValue = (const SValueNode*)pOther;
      SDataType         type = pTag->node.resType;
      // Complete-map misses are only meaningful for the metadata key representation.
      // Encoding conversions and tolerance-based floating equality need ordinary filtering.
      if (tagFilterValueFits(type, pValue) ||
          (pOp->opType == OP_TYPE_NULL_SAFE_EQUAL && pValue->isNull && pTag->colType == COLUMN_TYPE_TAG &&
           pTag->colId > 0 && tagFilterNullKeySupported(type.type))) {
        return DEAL_RES_CONTINUE;
      }
    }
    *(bool*)pContext = false;
    return DEAL_RES_END;
  }
  if (nodeType(pTagCond) == QUERY_NODE_LOGIC_CONDITION &&
    ((SLogicConditionNode*)pTagCond)->condType == LOGIC_COND_TYPE_AND) {
    return DEAL_RES_CONTINUE;
  }
  if (nodeType(pTagCond) == QUERY_NODE_FUNCTION &&
    fmIsStreamPesudoColVal(((SFunctionNode*)pTagCond)->funcId)) {
    return DEAL_RES_CONTINUE;
  }
  *(bool*)pContext = false;
  return DEAL_RES_END;
}

typedef struct {
  STagDataEntry data;
  SDataType     type;
  SNode*        pSource;
  SValueNode*   pInitialValue;
  bool          nullSafe;
} SStreamTagLookupEntry;

struct SStreamTagLookupPlan {
  SArray* pEntries;
  SArray* pTagColIds;
  char*   pTagCondKey;
  int32_t tagCondKeyLen;
  char*   pPayload;
};

static bool streamTagLookupEquality(const SNode* pNode, const SColumnNode** ppColumn, const SNode** ppSource) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_OPERATOR) return false;
  const SOperatorNode* pOp = (const SOperatorNode*)pNode;
  if (pOp->opType != OP_TYPE_EQUAL || pOp->pLeft == NULL || pOp->pRight == NULL) return false;
  const SNode* pColumn = nodeType(pOp->pLeft) == QUERY_NODE_COLUMN ? pOp->pLeft : pOp->pRight;
  const SNode* pSource = pColumn == pOp->pLeft ? pOp->pRight : pOp->pLeft;
  if (nodeType(pColumn) != QUERY_NODE_COLUMN || ((const SColumnNode*)pColumn)->colType != COLUMN_TYPE_TAG) {
    return false;
  }
  const SValueNode* pValue = NULL;
  if (nodeType(pSource) == QUERY_NODE_VALUE) {
    pValue = (const SValueNode*)pSource;
  } else if (nodeType(pSource) == QUERY_NODE_FUNCTION &&
             fmIsStreamPesudoColVal(((const SFunctionNode*)pSource)->funcId)) {
    SNode* pParam = nodesListGetNode(((const SFunctionNode*)pSource)->pParameterList, 0);
    if (pParam == NULL || nodeType(pParam) != QUERY_NODE_VALUE) return false;
    pValue = (const SValueNode*)pParam;
  } else {
    return false;
  }
  int8_t type = ((const SColumnNode*)pColumn)->node.resType.type;
  int8_t valueType = pValue->node.resType.type;
  if (!(((IS_INTEGER_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) && IS_INTEGER_TYPE(valueType)) ||
        (type == valueType &&
         (type == TSDB_DATA_TYPE_BOOL || type == TSDB_DATA_TYPE_TIMESTAMP || type == TSDB_DATA_TYPE_VARCHAR ||
          type == TSDB_DATA_TYPE_VARBINARY || type == TSDB_DATA_TYPE_NCHAR)))) {
    return false;
  }
  *ppColumn = (const SColumnNode*)pColumn;
  *ppSource = pSource;
  return true;
}

static void streamTagLookupDestroyEntry(void* pItem) {
  SStreamTagLookupEntry* pEntry = pItem;
  nodesDestroyNode(pEntry->pSource);
  nodesDestroyNode((SNode*)pEntry->pInitialValue);
}

void streamTagLookupDestroy(SStreamTagLookupPlan* pPlan) {
  if (pPlan == NULL) return;
  taosArrayDestroyEx(pPlan->pEntries, streamTagLookupDestroyEntry);
  taosArrayDestroy(pPlan->pTagColIds);
  taosMemoryFree(pPlan->pTagCondKey);
  taosMemoryFree(pPlan->pPayload);
  taosMemoryFree(pPlan);
}

static int32_t streamTagLookupAddEntry(SStreamTagLookupPlan* pPlan, const SNode* pNode) {
  const SColumnNode* pColumn = NULL;
  const SNode*       pSource = NULL;
  (void)streamTagLookupEquality(pNode, &pColumn, &pSource);
  SStreamTagLookupEntry entry = {.data = {.colId = pColumn->colId, .bytes = pColumn->node.resType.bytes},
                                 .type = pColumn->node.resType,
                                 .nullSafe = fmIsStreamTagPartitionEquality((const SOperatorNode*)pNode)};
  int32_t               code = nodesCloneNode(pSource, &entry.pSource);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if (nodeType(entry.pSource) == QUERY_NODE_FUNCTION) {
    entry.data.pValueNode = nodesListGetNode(((SFunctionNode*)entry.pSource)->pParameterList, 0);
    code = nodesCloneNode(entry.data.pValueNode, (SNode**)&entry.pInitialValue);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  } else {
    entry.data.pValueNode = entry.pSource;
  }
  if (taosArrayPush(pPlan->pEntries, &entry) == NULL) {
    code = terrno;
    goto _exit;
  }
  return TSDB_CODE_SUCCESS;
_exit:
  streamTagLookupDestroyEntry(&entry);
  return code;
}

int32_t streamTagLookupPrepare(const SNode* pTagCond, SStreamTagLookupPlan** ppPlan) {
  *ppPlan = NULL;
  if (pTagCond == NULL) return TSDB_CODE_SUCCESS;
  const SColumnNode* pColumn = NULL;
  const SNode*       pSource = NULL;
  int32_t            count = 1;
  if (nodeType(pTagCond) == QUERY_NODE_LOGIC_CONDITION) {
    const SLogicConditionNode* pLogic = (const SLogicConditionNode*)pTagCond;
    if (pLogic->condType != LOGIC_COND_TYPE_AND || LIST_LENGTH(pLogic->pParameterList) == 0) {
      return TSDB_CODE_SUCCESS;
    }
    count = LIST_LENGTH(pLogic->pParameterList);
    SNode* pChild = NULL;
    FOREACH(pChild, pLogic->pParameterList) {
      if (!streamTagLookupEquality(pChild, &pColumn, &pSource)) return TSDB_CODE_SUCCESS;
    }
  } else if (!streamTagLookupEquality(pTagCond, &pColumn, &pSource)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t               code = TSDB_CODE_SUCCESS;
  int32_t               lino = 0;
  int64_t               payloadSize = 0;
  SStreamTagLookupPlan* pPlan = taosMemoryCalloc(1, sizeof(SStreamTagLookupPlan));
  QUERY_CHECK_NULL(pPlan, code, lino, _exit, terrno);
  pPlan->pEntries = taosArrayInit(count, sizeof(SStreamTagLookupEntry));
  QUERY_CHECK_NULL(pPlan->pEntries, code, lino, _exit, terrno);
  if (nodeType(pTagCond) == QUERY_NODE_OPERATOR) {
    TAOS_CHECK_EXIT(streamTagLookupAddEntry(pPlan, pTagCond));
  } else {
    SNode* pChild = NULL;
    FOREACH(pChild, ((const SLogicConditionNode*)pTagCond)->pParameterList) {
      TAOS_CHECK_EXIT(streamTagLookupAddEntry(pPlan, pChild));
    }
  }
  taosArraySort(pPlan->pEntries, compareTagDataEntry);
  TAOS_CHECK_EXIT(buildTagCondKey(pTagCond, &pPlan->pTagCondKey, &pPlan->tagCondKeyLen, &pPlan->pTagColIds));
  for (int32_t i = 0; i < count; ++i) {
    SStreamTagLookupEntry* pEntry = taosArrayGet(pPlan->pEntries, i);
    payloadSize += sizeof(col_id_t) + pEntry->type.bytes + (IS_VAR_DATA_TYPE(pEntry->type.type) ? sizeof(uint32_t) : 0);
  }
  if (payloadSize > INT32_MAX) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  pPlan->pPayload = taosMemoryMalloc(payloadSize);
  QUERY_CHECK_NULL(pPlan->pPayload, code, lino, _exit, terrno);
  *ppPlan = pPlan;
  return TSDB_CODE_SUCCESS;
_exit:
  streamTagLookupDestroy(pPlan);
  return code;
}

static int32_t streamTagLookupResetValue(SStreamTagLookupEntry* pEntry) {
  SValueNode* pValue = (SValueNode*)pEntry->data.pValueNode;
  SValueNode* pInitial = pEntry->pInitialValue;
  // The tbname binder may leave the value unchanged. Match a fresh legacy clone,
  // including groups with no tbname, rather than keeping a previous group's value.
  if (IS_VAR_DATA_TYPE(pValue->node.resType.type)) {
    taosMemoryFreeClear(pValue->datum.p);
    if (pInitial->datum.p != NULL) {
      pValue->datum.p = taosMemoryMalloc(varDataTLen(pInitial->datum.p));
      if (pValue->datum.p == NULL) return terrno;
      memcpy(pValue->datum.p, pInitial->datum.p, varDataTLen(pInitial->datum.p));
    }
  } else {
    pValue->datum = pInitial->datum;
    pValue->typeData = pInitial->typeData;
  }
  pValue->isNull = pInitial->isNull;
  return TSDB_CODE_SUCCESS;
}

int32_t streamTagLookupBind(SStreamTagLookupPlan* pPlan, SStreamRuntimeFuncInfo* pRuntime, SStreamTagLookupKey* pKey,
                            bool* pSupported) {
  memset(pKey, 0, sizeof(*pKey));
  *pSupported = false;
  char* pStart = pPlan->pPayload;
  for (int32_t i = 0; i < taosArrayGetSize(pPlan->pEntries); ++i) {
    SStreamTagLookupEntry* pEntry = taosArrayGet(pPlan->pEntries, i);
    if (pEntry->pInitialValue != NULL) {
      int32_t code = streamTagLookupResetValue(pEntry);
      if (code != TSDB_CODE_SUCCESS) return code;
      SFunctionNode* pFunction = (SFunctionNode*)pEntry->pSource;
      code = fmSetStreamPseudoFuncParamVal(pFunction->funcId, pFunction->pParameterList, pRuntime);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  // Bind all placeholders before reporting unsupported values, as the legacy
  // rewrite does, so a NULL in one entry cannot hide another entry's bind error.
  for (int32_t i = 0; i < taosArrayGetSize(pPlan->pEntries); ++i) {
    SStreamTagLookupEntry* pEntry = taosArrayGet(pPlan->pEntries, i);
    const SValueNode* pValue = (const SValueNode*)pEntry->data.pValueNode;
    if (pEntry->nullSafe && pValue->isNull && pEntry->data.colId > 0) {
      qTrace("bind NULL stream TAG partition cache key, colId:%d", pEntry->data.colId);
    } else if (!tagFilterValueFits(pEntry->type, pValue)) {
      return TSDB_CODE_SUCCESS;
    }
    int32_t code = encodeTagDataEntryKey(&pEntry->data, &pStart);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  T_MD5_CTX context = {0};
  tMD5Init(&context);
  tMD5Update(&context, (uint8_t*)pPlan->pPayload, pStart - pPlan->pPayload);
  tMD5Final(&context);
  pKey->pTagCondKey = pPlan->pTagCondKey;
  pKey->tagCondKeyLen = pPlan->tagCondKeyLen;
  pKey->pTagColIds = pPlan->pTagColIds;
  memcpy(pKey->digest, context.digest, sizeof(pKey->digest));
  *pSupported = true;
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  col_id_t cid;
  bool     supported;
} SStreamLiteralTagCondition;

static EDealRes checkStreamLiteralTagCondition(SNode* pNode, void* context) {
  SStreamLiteralTagCondition* condition = context;
  switch (nodeType(pNode)) {
    case QUERY_NODE_COLUMN: {
      const SColumnNode* column = (const SColumnNode*)pNode;
      if (column->colType != COLUMN_TYPE_TAG || column->node.resType.type != TSDB_DATA_TYPE_VARCHAR ||
          column->colId <= 0 || (condition->cid != 0 && condition->cid != column->colId)) break;
      condition->cid = column->colId;
      return DEAL_RES_CONTINUE;
    }
    case QUERY_NODE_VALUE:
      if (((const SValueNode*)pNode)->node.resType.type == TSDB_DATA_TYPE_VARCHAR) return DEAL_RES_CONTINUE;
      break;
    case QUERY_NODE_LOGIC_CONDITION: {
      ELogicConditionType type = ((const SLogicConditionNode*)pNode)->condType;
      if (type == LOGIC_COND_TYPE_AND || type == LOGIC_COND_TYPE_OR) return DEAL_RES_CONTINUE;
      break;
    }
    case QUERY_NODE_OPERATOR: {
      EOperatorType type = ((const SOperatorNode*)pNode)->opType;
      if (type == OP_TYPE_EQUAL || type == OP_TYPE_GREATER_EQUAL || type == OP_TYPE_LOWER_THAN) {
        return DEAL_RES_CONTINUE;
      }
      break;
    }
    case QUERY_NODE_FUNCTION:
      if (((const SFunctionNode*)pNode)->funcType == FUNCTION_TYPE_CONCAT) return DEAL_RES_CONTINUE;
      break;
    default:
      break;
  }
  condition->supported = false;
  return DEAL_RES_END;
}

static int32_t getTableListImpl(void* pVnode, SScanPhysiNode* pScanNode, SNode* pTagCond, SNode* pTagIndexCond,
                                STableListInfo* pListInfo, uint8_t* digest, const char* idstr, SStorageAPI* pStorageAPI,
                                void* pStreamInfo, int64_t txnId, SStreamTagLookupPlan* pTagLookupPlan,
                                SExecTaskInfo* pTaskInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  size_t  numOfTables = 0;

  pListInfo->idInfo.suid = pScanNode->suid;
  pListInfo->idInfo.tableType = pScanNode->tableType;

  SArray*             pUidList = NULL;
  bool                preparedKey = false;
  SStreamTagLookupKey key = {0};
  char*   pTagCondKey = NULL;
  int32_t tagCondKeyLen = 0;
  SArray* pTagColIds = NULL;
  char*   pPayload = NULL;
  SIdxFltStatus status = SFLT_NOT_INDEX;
  pUidList = taosArrayInit(8, sizeof(uint64_t));
  QUERY_CHECK_NULL(pUidList, code, lino, end, terrno);

  qTrace("getTableList called, suid:%" PRIu64
    ", tagCond:%p, tagIndexCond:%p, %d %d", pScanNode->suid, pTagCond,
    pTagIndexCond, pScanNode->tableType, pScanNode->virtualStableScan);
  if (pScanNode->tableType != TSDB_SUPER_TABLE && !pScanNode->virtualStableScan) {
    pListInfo->idInfo.uid = pScanNode->uid;
    if (pStorageAPI->metaFn.isTableExisted(pVnode, pScanNode->uid)) {
      void* tmp = taosArrayPush(pUidList, &pScanNode->uid);
      QUERY_CHECK_NULL(tmp, code, lino, end, terrno);
    }
    code = doFilterByTagCond(pScanNode->suid, pUidList, -1, pTagCond, pVnode, status, pStorageAPI, pStreamInfo,
                             txnId, pListInfo);
    QUERY_CHECK_CODE(code, lino, end);
  } else {
    bool      isStream = (pStreamInfo != NULL);
    bool      hasTagCond = (pTagCond != NULL);
    bool      canCacheTagEqCondFilter = false;
    bool      needStableTagCacheWarmup = false;
    int64_t   stableCacheMissGeneration = 0;
    T_MD5_CTX context = {0};

    // A TAG of a virtual super table may be a ref (`TAGS (... from db.tb.tag)`) whose value
    // lives outside this table's own meta entry. Updating the source TAG only invalidates
    // the caches of the source stable, never this virtual stable's, so a cached uid list
    // would keep matching stale TAG values. Until dependency-driven invalidation exists,
    // bypass the tag filter caches on both read and write for such conditions.
    bool bypassTagFilterCache = false;
    bool isVirtualStable = false;
    if (hasTagCond && pStorageAPI->metaFn.isVirtualSuperTable != NULL) {
      isVirtualStable = pStorageAPI->metaFn.isVirtualSuperTable(pVnode, pScanNode->suid, txnId);
      bypassTagFilterCache = isVirtualStable;
      if (bypassTagFilterCache) {
        qDebug("suid:%" PRIu64 ", %s virtual stable tag condition bypasses tag filter cache", pScanNode->suid,
               idstr);
        // Mark the digest as "tag condition present but not cacheable": the downstream
        // table-group cache keys only on the group expression when no tag digest is
        // appended, so it must not read or write an entry keyed without this condition.
        if (digest != NULL) {
          digest[0] = TB_GROUP_DIGEST_NO_CACHE;
        }
      }
    }

    // Batch meta txn: the tag filter caches are shared by every session and hold the committed view.
    // A txn may have modified child tag values that are not yet committed (SET TAG), so its result
    // must neither be served from nor written to them (see txnReadBypassesTagCaches).
    if (hasTagCond && !bypassTagFilterCache && txnReadBypassesTagCaches(pStorageAPI, pVnode, txnId)) {
      bypassTagFilterCache = true;
      qDebug("suid:%" PRIu64 ", %s txn:%" PRId64 " tag condition bypasses tag filter cache", pScanNode->suid, idstr,
             txnId);
      if (digest != NULL) {
        digest[0] = TB_GROUP_DIGEST_NO_CACHE;
      }
    }

    qTrace("start to get table list by tag filter, suid:%" PRIu64 ",tsStableTagFilterCache:%d, tsTagFilterCache:%d",
           pScanNode->suid, tsStableTagFilterCache, tsTagFilterCache);

    bool acquired = false;
    // Batch meta txn: the stable tag filter cache (stream readers) is maintained incrementally by the meta writes
    // themselves, and those happen when a txn statement runs, not at COMMIT: a child created (PRE_CREATE) or
    // re-tagged (SET TAG, PRE_ALTER) by a txn that has not committed yet is already in it. While this vnode holds any
    // uncommitted txn entry the cache may therefore show what no reader may see yet, so keep away from it (no read,
    // no warmup); the uid cache path below serves the committed view meanwhile. COMMIT / ROLLBACK drop the cache
    // entries of the super tables the txn touched (vnodeTxnInvalidateTagCaches), so nothing of it survives the txn.
    const bool stableCacheHasTxnState = isStream && hasTagCond && pStorageAPI->metaFn.hasPendingTxnEntries != NULL &&
                                        pStorageAPI->metaFn.hasPendingTxnEntries(pVnode);
    int64_t literalGeneration[2] = {0};
    SStreamLiteralTagCondition literalCondition = {.supported = true};
    bool cacheLiteralResult = false;
    uint8_t literalKey[16] = {0};
    // Literal tag selections are stream vtable source metadata cached alongside the vc_cols scan results, so
    // they share the stream vtable cache master switch; size 0 disables both caches.
    if (tsStreamVcColsCache && tsStreamVcColsCacheSize > 0 && isStream && hasTagCond && bypassTagFilterCache &&
        txnId == 0 && !stableCacheHasTxnState && pVnode != NULL && pScanNode->virtualStableScan &&
        pTagIndexCond == NULL &&
        pStorageAPI->metaFn.getStreamLiteralTagGeneration != NULL &&
        pStorageAPI->metaFn.getCachedTableList != NULL && pStorageAPI->metaFn.putCachedTableList != NULL) {
      nodesWalkExpr(pTagCond, checkStreamLiteralTagCondition, &literalCondition);
      int64_t certifiedGeneration[2] = {0};
      if (literalCondition.supported && literalCondition.cid != 0 &&
          pStorageAPI->metaFn.getStreamLiteralTagGeneration(pVnode, pScanNode->suid, 0, literalGeneration)) {
        T_MD5_CTX predicate = {0};
        code = genTagFilterDigest(pTagCond, &predicate);
        QUERY_CHECK_CODE(code, lino, end);
        T_MD5_CTX versioned = {0};
        tMD5Init(&versioned);
        tMD5Update(&versioned, predicate.digest, sizeof(predicate.digest));
        tMD5Update(&versioned, (uint8_t*)literalGeneration, sizeof(literalGeneration));
        tMD5Final(&versioned);
        memcpy(literalKey, versioned.digest, sizeof(literalKey));
        cacheLiteralResult = true;
        if (pStorageAPI->metaFn.getStreamLiteralTagGeneration(pVnode, pScanNode->suid, literalCondition.cid,
                                                             certifiedGeneration) &&
            memcmp(literalGeneration, certifiedGeneration, sizeof(literalGeneration)) == 0) {
          code = pStorageAPI->metaFn.getCachedTableList(pVnode, pScanNode->suid, literalKey, sizeof(literalKey),
                                                       pUidList, &acquired);
          QUERY_CHECK_CODE(code, lino, end);
        }
        if (acquired) {
          int64_t currentGeneration[2] = {0};
          if (pStorageAPI->metaFn.getStreamLiteralTagGeneration(pVnode, pScanNode->suid, literalCondition.cid,
                                                               currentGeneration) &&
              memcmp(literalGeneration, currentGeneration, sizeof(literalGeneration)) == 0) {
            qDebug("%s reused stream literal tag selection, suid:%" PRIu64 ", tables:%zu",
                   idstr, pScanNode->suid, taosArrayGetSize(pUidList));
            goto end;
          }
          taosArrayClear(pUidList);
          acquired = false;
          cacheLiteralResult = false;
        }
      }
    }
    // first, check whether we can use stable tag filter cache
    if (!bypassTagFilterCache && !stableCacheHasTxnState && tsStableTagFilterCache && isStream && hasTagCond) {
      if (pTagLookupPlan != NULL) {
        code = streamTagLookupBind(pTagLookupPlan, pStreamInfo, &key, &canCacheTagEqCondFilter);
        QUERY_CHECK_CODE(code, lino, end);
        preparedKey = canCacheTagEqCondFilter;
        if (preparedKey) memcpy(context.digest, key.digest, sizeof(key.digest));
      }
      if (!preparedKey) {
        canCacheTagEqCondFilter = true;
        nodesWalkExpr(pTagCond, canOptimizeTagCondFilter, (void*)&canCacheTagEqCondFilter);
      }
    }
    if (canCacheTagEqCondFilter && !preparedKey) {
      if (((SStreamRuntimeFuncInfo*)pStreamInfo)->hasPlaceHolder) {
        SNode* tmp = NULL;
        code = nodesCloneNode((SNode*)pTagCond, &tmp);
        QUERY_CHECK_CODE(code, lino, end);

        PlaceHolderContext ctx = {.code = TSDB_CODE_SUCCESS,
                                  .pStreamRuntimeInfo = (SStreamRuntimeFuncInfo*)pStreamInfo,
                                  .useNullSafeTagEquality = true};
        nodesRewriteExpr(&tmp, replacePlaceHolderColumn, (void*)&ctx);
        if (TSDB_CODE_SUCCESS != ctx.code) {
          nodesDestroyNode(tmp);
          code = ctx.code;
          goto end;
        }
        nodesWalkExpr(tmp, canOptimizeTagCondFilter, &canCacheTagEqCondFilter);
        if (canCacheTagEqCondFilter) {
          code = genStableTagFilterDigest(tmp, &context);
        }
        nodesDestroyNode(tmp);
      } else {
        code = genStableTagFilterDigest(pTagCond, &context);
      }
      QUERY_CHECK_CODE(code, lino, end);
    }

    if (!bypassTagFilterCache && canCacheTagEqCondFilter) {
      qDebug("%s, stable tag filter condition can be optimized", idstr);
      if (preparedKey) {
        pTagCondKey = (char*)key.pTagCondKey;
        tagCondKeyLen = key.tagCondKeyLen;
      } else {
        code = buildTagCondKey(pTagCond, &pTagCondKey, &tagCondKeyLen, &pTagColIds);
        QUERY_CHECK_CODE(code, lino, end);
      }
      code = pStorageAPI->metaFn.getStableCachedTableList(pVnode, pScanNode->suid, pTagCondKey, tagCondKeyLen,
                                                          context.digest, tListLen(context.digest), pUidList, &acquired,
                                                          &needStableTagCacheWarmup, &stableCacheMissGeneration);
      QUERY_CHECK_CODE(code, lino, end);

      if (!acquired && needStableTagCacheWarmup && pStorageAPI->metaFn.warmupStableCachedTableList != NULL) {
        code = pStorageAPI->metaFn.warmupStableCachedTableList(
            pVnode, pScanNode->suid, pTagCondKey, tagCondKeyLen, context.digest, tListLen(context.digest),
            preparedKey ? key.pTagColIds : pTagColIds, pUidList, &acquired);
        QUERY_CHECK_CODE(code, lino, end);
      }
    } else if (!bypassTagFilterCache && tsTagFilterCache) {
      // second, try to use normal tag filter cache
      qDebug("%s using normal tag filter cache", idstr);
      if (pStreamInfo != NULL && ((SStreamRuntimeFuncInfo*)pStreamInfo)->hasPlaceHolder) {
        SNode* tmp = NULL;
        code = nodesCloneNode((SNode*)pTagCond, &tmp);
        QUERY_CHECK_CODE(code, lino, end);

        PlaceHolderContext ctx = {.code = TSDB_CODE_SUCCESS,
                                  .pStreamRuntimeInfo = (SStreamRuntimeFuncInfo*)pStreamInfo,
                                  .useNullSafeTagEquality = true};
        nodesRewriteExpr(&tmp, replacePlaceHolderColumn, (void*)&ctx);
        if (TSDB_CODE_SUCCESS != ctx.code) {
          nodesDestroyNode(tmp);
          code = ctx.code;
          goto end;
        }
        code = genTagFilterDigest(tmp, &context);
        nodesDestroyNode(tmp);
      } else {
        code = genTagFilterDigest(pTagCond, &context);
      }
      // try to retrieve the result from meta cache
      QUERY_CHECK_CODE(code, lino, end);
      code = pStorageAPI->metaFn.getCachedTableList(pVnode, pScanNode->suid, context.digest, tListLen(context.digest),
                                                    pUidList, &acquired);
      QUERY_CHECK_CODE(code, lino, end);
    }
    if (acquired) {
      taosArrayDestroy(pTagColIds);
      pTagColIds = NULL;
      
      if (digest != NULL) {
        digest[0] = 1;
        memcpy(digest + 1, context.digest, tListLen(context.digest));
      }
      
      if (canCacheTagEqCondFilter) {
        qDebug("suid:%" PRIu64 ", %s retrieve table uid list from stable tag filter cache, numOfTables:%d",
               pScanNode->suid, idstr, (int32_t)taosArrayGetSize(pUidList));
      } else {
        qDebug("suid:%" PRIu64 ", %s retrieve table uid list from cache, numOfTables:%d", pScanNode->suid, idstr,
               (int32_t)taosArrayGetSize(pUidList));
      }
      goto end;
    } else {
      qDebug("suid:%" PRIu64 ", failed to get table uid list from cache", pScanNode->suid);
    }

    if (!pTagCond) {  // no tag filter condition exists, let's fetch all tables of this super table
      code = pStorageAPI->metaFn.getChildTableList(pVnode, pScanNode->suid, pUidList);
      QUERY_CHECK_CODE(code, lino, end);
      qTrace("no tag filter, get all child tables, numOfTables:%d", (int32_t)taosArrayGetSize(pUidList));
    } else {
      status = SFLT_NOT_INDEX;
      bool refTagIndex = false;
      nodesWalkExpr(pTagCond, queryFilterHasRefTag, &refTagIndex);
      // Pending batch-txn entries are already reflected in the tag index before COMMIT,
      // so the index must not prune the table list for any session while a txn is open.
      // doFilterByTagCond re-evaluates the condition with the caller's txn snapshot.
      bool hasPendingTxn = pStorageAPI->metaFn.hasPendingTxnEntries != NULL &&
                           pStorageAPI->metaFn.hasPendingTxnEntries(pVnode);
      // A virtual super table may bind a ref TAG per child (`TAGS (... from db.tb.tag)`)
      // while its table-level column nodes carry no hasRef flag, and the local tag index
      // stores the ref TAG as NULL. Never let the local tag index prune virtual tables;
      // doFilterByTagCond resolves the ref chains and evaluates the full condition.
      if (pTagCond != NULL && pTagIndexCond && !refTagIndex && !isVirtualStable && !hasPendingTxn) {
        void* pIndex = pStorageAPI->metaFn.getInvertIndex(pVnode);

        SIndexMetaArg metaArg = {.metaEx = pVnode,
                                 .idx = pStorageAPI->metaFn.storeGetIndexInfo(pVnode),
                                 .ivtIdx = pIndex,
                                 .suid = pScanNode->uid};
        // Evaluate the full tag condition so an accurate result covers every tag predicate,
        // including tag columns or operators that were not pushed down to the index.
        code = doFilterTag(pTagCond, &metaArg, pUidList, &status, &pStorageAPI->metaFilter);
        if (code != TSDB_CODE_SUCCESS) {
          // doFilterTag() can fail after deciding to use the index (e.g. appending the candidate
          // UIDs runs out of memory), leaving pUidList empty or partial. Propagate the error
          // instead of letting doFilterByTagCond() read that as an authoritative empty result
          // and, when caching is enabled, write the bogus empty set to the cache.
          qError("failed to get tableIds from index, suid:%" PRIu64 ", reason:%s", pScanNode->uid, tstrerror(code));
          QUERY_CHECK_CODE(code, lino, end);
        }
        if (status == SFLT_NOT_INDEX) {  // temporarily disable it for performance sake
          qDebug("failed to get tableIds from index, suid:%" PRIu64 ", uidListSize:%d", pScanNode->uid, (int32_t)taosArrayGetSize(pUidList));
        } else {
          qDebug("succ to get filter result, table num: %d", (int)taosArrayGetSize(pUidList));
        }
      }
    }
    qTrace("after index filter, pTagCond:%p uidListSize:%d", pTagCond, (int32_t)taosArrayGetSize(pUidList));
    bool queryTagFilter = false;
    if (bypassTagFilterCache && pStreamInfo == NULL && txnId == 0 && pTaskInfo != NULL &&
        pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH) {
      nodesWalkExpr(pTagCond, queryFilterHasTag, &queryTagFilter);
    }
    if (queryTagFilter) {
      STagRefChildFilterCtx ctx = {.suid = pScanNode->suid, .txnId = txnId, .pVnode = pVnode,
                                   .pAPI = pStorageAPI, .pTableListInfo = pListInfo, .pCond = pTagCond};
      SReadHandle handle = {.vnode = pVnode, .txnId = txnId};
      SEpSet epSet = {0};
      code = initQueryTagRefContext(&ctx.refs, &handle, pTaskInfo, pScanNode->tableName.acctId, &epSet);
      QUERY_CHECK_CODE(code, lino, end);
      code = filterChildTableListByTagRef(&ctx, pUidList);
    } else {
      code = doFilterByTagCond(pScanNode->suid, pUidList, -1, pTagCond, pVnode, status, pStorageAPI, pStreamInfo,
                               txnId, pListInfo);
    }
    QUERY_CHECK_CODE(code, lino, end);

    // let's add the filter results into meta-cache
    numOfTables = taosArrayGetSize(pUidList);
    if (tsStreamVcColsCache && tsStreamVcColsCacheSize > 0 && cacheLiteralResult && numOfTables <= 4096) {
      int64_t currentGeneration[2] = {0};
      if (pStorageAPI->metaFn.getStreamLiteralTagGeneration(pVnode, pScanNode->suid, literalCondition.cid,
                                                           currentGeneration) &&
          memcmp(literalGeneration, currentGeneration, sizeof(literalGeneration)) == 0) {
        int32_t bytes = sizeof(int32_t) + numOfTables * sizeof(uint64_t);
        void* selection = taosMemoryMalloc(bytes);
        if (selection != NULL) {
          *(int32_t*)selection = (int32_t)numOfTables;
          if (numOfTables > 0) {
            memcpy((char*)selection + sizeof(int32_t), taosArrayGet(pUidList, 0), numOfTables * sizeof(uint64_t));
          }
          int32_t cacheCode = pStorageAPI->metaFn.putCachedTableList(pVnode, pScanNode->suid, literalKey,
                                                                    sizeof(literalKey), selection, bytes, 0);
          if (cacheCode != TSDB_CODE_SUCCESS) taosMemoryFree(selection);
          qDebug("%s cached stream literal tag selection, suid:%" PRIu64 ", tables:%zu, code:0x%x",
                 idstr, pScanNode->suid, numOfTables, cacheCode);
        }
      }
    }

    if (!bypassTagFilterCache && canCacheTagEqCondFilter) {
      qDebug("%s, suid:%" PRIu64 ", add uid list to stable tag filter cache, "
            "uidListSize:%d, origin key:%" PRIu64 ",%" PRIu64,
            idstr, pScanNode->suid, (int32_t)numOfTables,
            *(uint64_t*)context.digest, *(uint64_t*)(context.digest + 8));

      if (preparedKey) {
        // put consumes the array; the preparation retains its own fixed column IDs.
        pTagColIds = taosArrayDup(key.pTagColIds, NULL);
        QUERY_CHECK_NULL(pTagColIds, code, lino, end, terrno);
      }
      bool cacheable = false;
      code = pStorageAPI->metaFn.putStableCachedTableList(
          pVnode, pScanNode->suid, pTagCondKey, tagCondKeyLen, context.digest, tListLen(context.digest), pUidList,
          &pTagColIds, stableCacheMissGeneration, &cacheable);
      QUERY_CHECK_CODE(code, lino, end);

      if (digest != NULL) {
        digest[0] = cacheable ? 1 : TB_GROUP_DIGEST_NO_CACHE;
        if (cacheable) memcpy(digest + 1, context.digest, tListLen(context.digest));
      }
    } else if (!bypassTagFilterCache && tsTagFilterCache) {
      qInfo("%s, suid:%" PRIu64 ", add uid list to normal tag filter cache, "
            "uidListSize:%d, origin key:%" PRIu64 ",%" PRIu64,
            idstr, pScanNode->suid, (int32_t)numOfTables,
            *(uint64_t*)context.digest, *(uint64_t*)(context.digest + 8));
      size_t size = numOfTables * sizeof(uint64_t) + sizeof(int32_t);
      pPayload = taosMemoryMalloc(size);
      QUERY_CHECK_NULL(pPayload, code, lino, end, terrno);

      *(int32_t*)pPayload = (int32_t)numOfTables;
      if (numOfTables > 0) {
        void* tmp = taosArrayGet(pUidList, 0);
        QUERY_CHECK_NULL(tmp, code, lino, end, terrno);
        memcpy(pPayload + sizeof(int32_t), tmp, numOfTables * sizeof(uint64_t));
      }

      code = pStorageAPI->metaFn.putCachedTableList(pVnode, pScanNode->suid, context.digest, tListLen(context.digest),
                                                    pPayload, size, 1);
      if (TSDB_CODE_SUCCESS == code) {
        /*
          data referenced by pPayload is used in lru cache,
          reset pPayload to NULL to avoid being freed in _error block
        */
        pPayload = NULL;
      } else {
        if (TSDB_CODE_DUP_KEY == code) {
          /*
            another thread has already put the same key into cache,
            we can just ignore this error
          */
          code = TSDB_CODE_SUCCESS;
        }
        QUERY_CHECK_CODE(code, lino, end);
      }

      if (digest != NULL) {
        digest[0] = 1;
        memcpy(digest + 1, context.digest, tListLen(context.digest));
      }
    }
  }

  qDebug("%s, table list with %d uids built", idstr, (int32_t)numOfTables);

end:
  if (code == 0) {
     STableKeyInfo info = {.uid = 0, .groupId = 0};
    for (int32_t i = 0; i < taosArrayGetSize(pUidList); ++i) {
      int64_t* uid = (int64_t*)taosArrayGet(pUidList, i);
      QUERY_CHECK_NULL(uid, code, lino, end, terrno);

      info.uid = *uid;
        //qInfo("doSetQualifiedUid row:%d added to pTableList", i);
      void* p = taosArrayPush(pListInfo->pTableList, &info);
      QUERY_CHECK_NULL(p, code, lino, end, terrno);
    }
  } else {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  taosArrayDestroy(pUidList);
  taosArrayDestroy(pTagColIds);
  if (!preparedKey) taosMemFreeClear(pTagCondKey);
  taosMemFreeClear(pPayload);
  return code;
}

int32_t getTableList(void* pVnode, SScanPhysiNode* pScanNode, SNode* pTagCond, SNode* pTagIndexCond,
                     STableListInfo* pListInfo, uint8_t* digest, const char* idstr, SStorageAPI* pStorageAPI,
                     void* pStreamInfo, int64_t txnId) {
  return getTableListImpl(pVnode, pScanNode, pTagCond, pTagIndexCond, pListInfo, digest, idstr, pStorageAPI,
                          pStreamInfo, txnId, NULL, NULL);
}

int32_t qGetTableList(int64_t suid, void* pVnode, void* node, SArray** tableList, void* pTaskInfo) {
  return qGetTableListByApi(suid, pVnode, node, tableList, &((SExecTaskInfo*)pTaskInfo)->storageAPI);
}

int32_t qGetTableListByApi(int64_t suid, void* pVnode, void* node, SArray** tableList, SStorageAPI* pStorageAPI) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SSubplan*      pSubplan = (SSubplan*)node;
  SScanPhysiNode pNode = {0};
  pNode.suid = suid;
  pNode.uid = suid;
  pNode.tableType = TSDB_SUPER_TABLE;

  STableListInfo* pTableListInfo = tableListCreate();
  QUERY_CHECK_NULL(pTableListInfo, code, lino, _end, terrno);
  code = getTableList(pVnode, &pNode, pSubplan ? pSubplan->pTagCond : NULL, pSubplan ? pSubplan->pTagIndexCond : NULL,
                      pTableListInfo, NULL, "qGetTableList", pStorageAPI, NULL, 0);
  QUERY_CHECK_CODE(code, lino, _end);
  *tableList = pTableListInfo->pTableList;
  pTableListInfo->pTableList = NULL;

_end:
  tableListDestroy(pTableListInfo);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

size_t getTableTagsBufLen(const SNodeList* pGroups) {
  size_t keyLen = 0;

  SNode* node;
  FOREACH(node, pGroups) {
    SExprNode* pExpr = (SExprNode*)node;
    keyLen += pExpr->resType.bytes;
  }

  keyLen += sizeof(int8_t) * LIST_LENGTH(pGroups);
  return keyLen;
}

int32_t getGroupIdFromTagsVal(void* pVnode, uint64_t uid, SNodeList* pGroupNode, char* keyBuf, uint64_t* pGroupId,
                              SStorageAPI* pAPI) {
  SMetaReader mr = {0};

  pAPI->metaReaderFn.initReader(&mr, pVnode, META_READER_LOCK, &pAPI->metaFn, 0);
  if (pAPI->metaReaderFn.getEntryGetUidCache(&mr, uid) != 0) {  // table not exist
    pAPI->metaReaderFn.clearReader(&mr);
    return TSDB_CODE_PAR_TABLE_NOT_EXIST;
  }

  SNodeList* groupNew = NULL;
  int32_t    code = nodesCloneList(pGroupNode, &groupNew);
  if (TSDB_CODE_SUCCESS != code) {
    pAPI->metaReaderFn.clearReader(&mr);
    return code;
  }

  STransTagExprCtx ctx = {.code = 0, .pReader = &mr};
  nodesRewriteExprsPostOrder(groupNew, doTranslateTagExpr, &ctx);
  if (TSDB_CODE_SUCCESS != ctx.code) {
    nodesDestroyList(groupNew);
    pAPI->metaReaderFn.clearReader(&mr);
    return code;
  }
  char* isNull = (char*)keyBuf;
  char* pStart = (char*)keyBuf + sizeof(int8_t) * LIST_LENGTH(pGroupNode);

  SNode*  pNode;
  int32_t index = 0;
  FOREACH(pNode, groupNew) {
    SNode*  pNew = NULL;
    int32_t code = scalarCalculateConstants(pNode, &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      REPLACE_NODE(pNew);
    } else {
      nodesDestroyList(groupNew);
      pAPI->metaReaderFn.clearReader(&mr);
      return code;
    }

    if (nodeType(pNew) != QUERY_NODE_VALUE) {
      nodesDestroyList(groupNew);
      pAPI->metaReaderFn.clearReader(&mr);
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR));
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    SValueNode* pValue = (SValueNode*)pNew;

    if (pValue->node.resType.type == TSDB_DATA_TYPE_NULL || pValue->isNull) {
      isNull[index++] = 1;
      continue;
    } else {
      isNull[index++] = 0;
      char* data = nodesGetValueFromNode(pValue);
      if (pValue->node.resType.type == TSDB_DATA_TYPE_JSON) {
        if (tTagIsJson(data)) {
          terrno = TSDB_CODE_QRY_JSON_IN_GROUP_ERROR;
          nodesDestroyList(groupNew);
          pAPI->metaReaderFn.clearReader(&mr);
          return terrno;
        }
        int32_t len = getJsonValueLen(data);
        memcpy(pStart, data, len);
        pStart += len;
      } else if (IS_VAR_DATA_TYPE(pValue->node.resType.type)) {
        if (IS_STR_DATA_BLOB(pValue->node.resType.type)) {
          nodesDestroyList(groupNew);
          pAPI->metaReaderFn.clearReader(&mr);
          return TSDB_CODE_BLOB_NOT_SUPPORT_TAG;
        }
        memcpy(pStart, data, varDataTLen(data));
        pStart += varDataTLen(data);
      } else {
        memcpy(pStart, data, pValue->node.resType.bytes);
        pStart += pValue->node.resType.bytes;
      }
    }
  }

  int32_t len = (int32_t)(pStart - (char*)keyBuf);
  *pGroupId = calcGroupId(keyBuf, len);

  nodesDestroyList(groupNew);
  pAPI->metaReaderFn.clearReader(&mr);

  return TSDB_CODE_SUCCESS;
}

SArray* makeColumnArrayFromList(SNodeList* pNodeList) {
  if (!pNodeList) {
    return NULL;
  }

  size_t  numOfCols = LIST_LENGTH(pNodeList);
  SArray* pList = taosArrayInit(numOfCols, sizeof(SColumn));
  if (pList == NULL) {
    return NULL;
  }

  SNode* pListNode = NULL;
  FOREACH(pListNode, pNodeList) {
    SColumnNode* pColNode = (SColumnNode*)pListNode;
    if (!pColNode) {
      taosArrayDestroy(pList);
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR));
      return NULL;
    }

    SColumn c = extractColumnFromColumnNode(pColNode);
    void* tmp = taosArrayPush(pList, &c);
    if (!tmp) {
      taosArrayDestroy(pList);
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return NULL;
    }
  }

  return pList;
}

int32_t extractColMatchInfo(SNodeList* pNodeList, SDataBlockDescNode* pOutputNodeList, int32_t* numOfOutputCols,
                            int32_t type, SColMatchInfo* pMatchInfo) {
  size_t  numOfCols = LIST_LENGTH(pNodeList);
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  bool    colIdOrdered = true;
  bool    hasPrevColId = false;
  int32_t prevColId = 0;

  pMatchInfo->matchType = type;

  SArray* pList = taosArrayInit(numOfCols, sizeof(SColMatchItem));
  if (pList == NULL) {
    code = terrno;
    return code;
  }

  SColMatchItem** infoBySlot = NULL;
  if (numOfCols > 0) {
    infoBySlot = taosMemoryCalloc(numOfCols, sizeof(*infoBySlot));
    if (infoBySlot == NULL) {
      code = terrno;
      goto _end;
    }
  }

  SNode* node = NULL;
  FOREACH(node, pNodeList) {
    STargetNode* pNode = (STargetNode*)node;
    QUERY_CHECK_NULL(pNode, code, lino, _end, terrno);
    if (nodeType(pNode->pExpr) == QUERY_NODE_COLUMN) {
      SColumnNode* pColNode = (SColumnNode*)pNode->pExpr;

      SColMatchItem c = {.needOutput = true};
      c.colId = pColNode->colId;
      c.srcSlotId = pColNode->slotId;
      c.dstSlotId = pNode->slotId;
      c.isPk = pColNode->isPk;
      c.dataType = pColNode->node.resType;
      void* tmp = taosArrayPush(pList, &c);
      QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
      if (hasPrevColId) {
        if (c.colId < prevColId) {
          colIdOrdered = false;
        }
      } else {
        hasPrevColId = true;
      }
      prevColId = c.colId;
      if (pNode->slotId >= 0 && pNode->slotId < numOfCols) {
        infoBySlot[pNode->slotId] = (SColMatchItem*)taosArrayGet(pList, taosArrayGetSize(pList) - 1);
      }
    }
  }
  // set the output flag for each column in SColMatchInfo, according to the
  *numOfOutputCols = 0;
  SNode* slotNode = NULL;
  FOREACH(slotNode, pOutputNodeList->pSlots) {
    SSlotDescNode* pNode = (SSlotDescNode*)slotNode;
    QUERY_CHECK_NULL(pNode, code, lino, _end, terrno);

    // todo: add reserve flag check
    // it is a column reserved for the arithmetic expression calculation
    if (pNode->slotId >= numOfCols) {
      (*numOfOutputCols) += 1;
      continue;
    }

    SColMatchItem* info = infoBySlot ? infoBySlot[pNode->slotId] : NULL;

    if (pNode->output) {
      (*numOfOutputCols) += 1;
    } else if (info != NULL) {
      // select distinct tbname from stb where tbname='abc';
      info->needOutput = false;
    }
  }

  pMatchInfo->pList = pList;
  pMatchInfo->colIdOrdered = colIdOrdered;

_end:
  taosMemoryFree(infoBySlot);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static SResSchema createResSchema(int32_t type, int32_t bytes, int32_t slotId, int32_t scale, int32_t precision,
                                  const char* name) {
  SResSchema s = {0};
  s.scale = scale;
  s.type = type;
  s.bytes = bytes;
  s.slotId = slotId;
  s.precision = precision;
  tstrncpy(s.name, name, tListLen(s.name));

  return s;
}

static SColumn* createColumn(int32_t blockId, int32_t slotId, int32_t colId, SDataType* pType, EColumnType colType) {
  SColumn* pCol = taosMemoryCalloc(1, sizeof(SColumn));
  if (pCol == NULL) {
    return NULL;
  }

  pCol->slotId = slotId;
  pCol->colId = colId;
  pCol->bytes = pType->bytes;
  pCol->type = pType->type;
  pCol->scale = pType->scale;
  pCol->precision = pType->precision;
  pCol->dataBlockId = blockId;
  pCol->colType = colType;
  return pCol;
}

int32_t createExprFromOneNode(SExprInfo* pExp, SNode* pNode, int16_t slotId) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  pExp->base.numOfParams = 0;
  pExp->base.pParam = NULL;
  pExp->pExpr = taosMemoryCalloc(1, sizeof(tExprNode));
  QUERY_CHECK_NULL(pExp->pExpr, code, lino, _end, terrno);

  pExp->pExpr->_function.num = 1;
  pExp->pExpr->_function.functionId = -1;

  int32_t type = nodeType(pNode);
  // it is a project query, or group by column
  if (type == QUERY_NODE_COLUMN) {
    pExp->pExpr->nodeType = QUERY_NODE_COLUMN;
    SColumnNode* pColNode = (SColumnNode*)pNode;

    pExp->base.pParam = taosMemoryCalloc(1, sizeof(SFunctParam));
    QUERY_CHECK_NULL(pExp->base.pParam, code, lino, _end, terrno);

    pExp->base.numOfParams = 1;

    SDataType* pType = &pColNode->node.resType;
    pExp->base.resSchema =
        createResSchema(pType->type, pType->bytes, slotId, pType->scale, pType->precision, pColNode->colName);

    pExp->base.pParam[0].pCol =
        createColumn(pColNode->dataBlockId, pColNode->slotId, pColNode->colId, pType, pColNode->colType);
    QUERY_CHECK_NULL(pExp->base.pParam[0].pCol, code, lino, _end, terrno);

    pExp->base.pParam[0].type = FUNC_PARAM_TYPE_COLUMN;
  } else if (type == QUERY_NODE_VALUE) {
    pExp->pExpr->nodeType = QUERY_NODE_VALUE;
    SValueNode* pValNode = (SValueNode*)pNode;

    pExp->base.pParam = taosMemoryCalloc(1, sizeof(SFunctParam));
    QUERY_CHECK_NULL(pExp->base.pParam, code, lino, _end, terrno);

    pExp->base.numOfParams = 1;

    SDataType* pType = &pValNode->node.resType;
    pExp->base.resSchema =
        createResSchema(pType->type, pType->bytes, slotId, pType->scale, pType->precision, pValNode->node.aliasName);
    pExp->base.pParam[0].type = FUNC_PARAM_TYPE_VALUE;
    pExp->base.pParam[0].notReserved = pValNode->notReserved;
    pExp->base.pParam[0].scale = pValNode->node.resType.scale;
    pExp->base.pParam[0].precision = pValNode->node.resType.precision;
    code = nodesValueNodeToVariant(pValNode, &pExp->base.pParam[0].param);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (type == QUERY_NODE_REMOTE_VALUE) {
    SRemoteValueNode* pRemote = (SRemoteValueNode*)pNode;
    code = qFetchRemoteNode(gTaskScalarExtra.pSubJobCtx, pRemote->subQIdx, pNode);
    QUERY_CHECK_CODE(code, lino, _end);

    pExp->pExpr->nodeType = QUERY_NODE_VALUE;
    SValueNode* pValNode = (SValueNode*)pNode;

    pExp->base.pParam = taosMemoryCalloc(1, sizeof(SFunctParam));
    QUERY_CHECK_NULL(pExp->base.pParam, code, lino, _end, terrno);

    pExp->base.numOfParams = 1;

    SDataType* pType = &pValNode->node.resType;
    pExp->base.resSchema =
        createResSchema(pType->type, pType->bytes, slotId, pType->scale, pType->precision, pValNode->node.aliasName);
    pExp->base.pParam[0].type = FUNC_PARAM_TYPE_VALUE;
    pExp->base.pParam[0].notReserved = pValNode->notReserved;
    pExp->base.pParam[0].scale = pValNode->node.resType.scale;
    pExp->base.pParam[0].precision = pValNode->node.resType.precision;
    code = nodesValueNodeToVariant(pValNode, &pExp->base.pParam[0].param);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (type == QUERY_NODE_FUNCTION) {
    pExp->pExpr->nodeType = QUERY_NODE_FUNCTION;
    SFunctionNode* pFuncNode = (SFunctionNode*)pNode;

    SDataType* pType = &pFuncNode->node.resType;
    pExp->base.resSchema =
        createResSchema(pType->type, pType->bytes, slotId, pType->scale, pType->precision, pFuncNode->node.aliasName);
    tExprNode* pExprNode = pExp->pExpr;

    pExprNode->_function.functionId = pFuncNode->funcId;
    pExprNode->_function.pFunctNode = pFuncNode;
    pExprNode->_function.functionType = pFuncNode->funcType;

    tstrncpy(pExprNode->_function.functionName, pFuncNode->functionName, tListLen(pExprNode->_function.functionName));

    pExp->base.pParamList = pFuncNode->pParameterList;
#if 1
    // todo refactor: add the parameter for tbname function
    const char* name = "tbname";
    int32_t     len = strlen(name);

    if (!pFuncNode->pParameterList && (memcmp(pExprNode->_function.functionName, name, len) == 0) &&
        pExprNode->_function.functionName[len] == 0) {
      pFuncNode->pParameterList = NULL;
      int32_t     code = nodesMakeList(&pFuncNode->pParameterList);
      SValueNode* res = NULL;
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&res);
      }
      QUERY_CHECK_CODE(code, lino, _end);
      res->node.resType = (SDataType){.bytes = sizeof(int64_t), .type = TSDB_DATA_TYPE_BIGINT};
      code = nodesListAppend(pFuncNode->pParameterList, (SNode*)res);
      if (code != TSDB_CODE_SUCCESS) {
        nodesDestroyNode((SNode*)res);
        res = NULL;
      }
      QUERY_CHECK_CODE(code, lino, _end);
    }
#endif

    char errBuf[256] = {0};
    code = fmValidateFuncNode(pFuncNode, errBuf, sizeof(errBuf));
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d, %s", __func__, __LINE__, errBuf);
    }
    QUERY_CHECK_CODE(code, lino, _end);

    int32_t numOfParam = LIST_LENGTH(pFuncNode->pParameterList);

    pExp->base.pParam = taosMemoryCalloc(numOfParam, sizeof(SFunctParam));
    QUERY_CHECK_NULL(pExp->base.pParam, code, lino, _end, terrno);
    pExp->base.numOfParams = numOfParam;

    SListCell* pParameterCell =
        NULL != pFuncNode->pParameterList ? pFuncNode->pParameterList->pHead : NULL;
    for (int32_t j = 0; j < numOfParam && TSDB_CODE_SUCCESS == code;
         ++j, pParameterCell = (NULL != pParameterCell ? pParameterCell->pNext : NULL)) {
      SNode* p1 = (NULL != pParameterCell ? pParameterCell->pNode : NULL);
      QUERY_CHECK_NULL(p1, code, lino, _end, terrno);
      if (p1->type == QUERY_NODE_COLUMN) {
        SColumnNode* pcn = (SColumnNode*)p1;

        pExp->base.pParam[j].type = FUNC_PARAM_TYPE_COLUMN;
        pExp->base.pParam[j].pCol =
            createColumn(pcn->dataBlockId, pcn->slotId, pcn->colId, &pcn->node.resType, pcn->colType);
        QUERY_CHECK_NULL(pExp->base.pParam[j].pCol, code, lino, _end, terrno);
      } else if (p1->type == QUERY_NODE_VALUE) {
        SValueNode* pvn = (SValueNode*)p1;
        pExp->base.pParam[j].type = FUNC_PARAM_TYPE_VALUE;
        pExp->base.pParam[j].notReserved = pvn->notReserved;
        pExp->base.pParam[j].scale = pvn->node.resType.scale;
        pExp->base.pParam[j].precision = pvn->node.resType.precision;
        code = nodesValueNodeToVariant(pvn, &pExp->base.pParam[j].param);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (p1->type == QUERY_NODE_REMOTE_VALUE) {
        SRemoteValueNode* pRemote = (SRemoteValueNode*)p1;
        code = qFetchRemoteNode(gTaskScalarExtra.pSubJobCtx, pRemote->subQIdx, p1);
        QUERY_CHECK_CODE(code, lino, _end);

        SValueNode* pvn = (SValueNode*)pRemote;
        pExp->base.pParam[j].type = FUNC_PARAM_TYPE_VALUE;
        pExp->base.pParam[j].notReserved = pvn->notReserved;
        pExp->base.pParam[j].scale = pvn->node.resType.scale;
        pExp->base.pParam[j].precision = pvn->node.resType.precision;
        code = nodesValueNodeToVariant(pvn, &pExp->base.pParam[j].param);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (fmIsSampleM4(pFuncNode) ||
                 pFuncNode->sampleParamIdx) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
    pExp->pExpr->_function.bindExprID = ((SExprNode*)pNode)->bindExprID;
  } else if (type == QUERY_NODE_OPERATOR || type == QUERY_NODE_CORRELATED_SUBQUERY) {
    pExp->pExpr->nodeType = QUERY_NODE_OPERATOR;
    SExprNode* pExprNode = (SExprNode*)pNode;

    pExp->base.pParam = taosMemoryCalloc(1, sizeof(SFunctParam));
    QUERY_CHECK_NULL(pExp->base.pParam, code, lino, _end, terrno);
    pExp->base.numOfParams = 1;

    SDataType* pType = &pExprNode->resType;
    pExp->base.resSchema =
        createResSchema(pType->type, pType->bytes, slotId, pType->scale, pType->precision, pExprNode->aliasName);
    pExp->pExpr->_optrRoot.pRootNode = pNode;
  } else if (type == QUERY_NODE_CASE_WHEN) {
    pExp->pExpr->nodeType = QUERY_NODE_OPERATOR;
    SCaseWhenNode* pCaseNode = (SCaseWhenNode*)pNode;

    pExp->base.pParam = taosMemoryCalloc(1, sizeof(SFunctParam));
    QUERY_CHECK_NULL(pExp->base.pParam, code, lino, _end, terrno);
    pExp->base.numOfParams = 1;

    SDataType* pType = &pCaseNode->node.resType;
    pExp->base.resSchema =
        createResSchema(pType->type, pType->bytes, slotId, pType->scale, pType->precision, pCaseNode->node.aliasName);
    pExp->pExpr->_optrRoot.pRootNode = pNode;
  } else if (type == QUERY_NODE_LOGIC_CONDITION) {
    pExp->pExpr->nodeType = QUERY_NODE_OPERATOR;
    SLogicConditionNode* pCond = (SLogicConditionNode*)pNode;
    pExp->base.pParam = taosMemoryCalloc(1, sizeof(SFunctParam));
    QUERY_CHECK_NULL(pExp->base.pParam, code, lino, _end, terrno);
    pExp->base.numOfParams = 1;
    SDataType* pType = &pCond->node.resType;
    pExp->base.resSchema =
        createResSchema(pType->type, pType->bytes, slotId, pType->scale, pType->precision, pCond->node.aliasName);
    pExp->pExpr->_optrRoot.pRootNode = pNode;
  } else {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  pExp->pExpr->relatedTo = ((SExprNode*)pNode)->relatedTo;
_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t createExprFromTargetNode(SExprInfo* pExp, STargetNode* pTargetNode) {
  return createExprFromOneNode(pExp, pTargetNode->pExpr, pTargetNode->slotId);
}

SExprInfo* createExpr(SNodeList* pNodeList, int32_t* numOfExprs) {
  *numOfExprs = LIST_LENGTH(pNodeList);
  SExprInfo* pExprs = taosMemoryCalloc(*numOfExprs, sizeof(SExprInfo));
  if (!pExprs) {
    return NULL;
  }

  SListCell* pNodeCell = NULL != pNodeList ? pNodeList->pHead : NULL;
  for (int32_t i = 0; i < (*numOfExprs);
       ++i, pNodeCell = (NULL != pNodeCell ? pNodeCell->pNext : NULL)) {
    SExprInfo* pExp = &pExprs[i];
    int32_t code =
        createExprFromOneNode(pExp, NULL != pNodeCell ? pNodeCell->pNode : NULL, i + UD_TAG_COLUMN_INDEX);
    if (code != TSDB_CODE_SUCCESS) {
      destroyExprInfo(pExprs, *numOfExprs);
      taosMemoryFreeClear(pExprs);
      terrno = code;
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      return NULL;
    }
  }

  return pExprs;
}

int32_t createExprInfo(SNodeList* pNodeList, SNodeList* pGroupKeys, SExprInfo** pExprInfo, int32_t* numOfExprs) {
  QRY_PARAM_CHECK(pExprInfo);

  int32_t code = 0;
  int32_t lino = 0;
  int32_t numOfFuncs = LIST_LENGTH(pNodeList);
  int32_t numOfGroupKeys = 0;
  if (pGroupKeys != NULL) {
    numOfGroupKeys = LIST_LENGTH(pGroupKeys);
  }

  *numOfExprs = numOfFuncs + numOfGroupKeys;
  if (*numOfExprs == 0) {
    return code;
  }

  SExprInfo* pExprs = taosMemoryCalloc(*numOfExprs, sizeof(SExprInfo));
  QUERY_CHECK_NULL(pExprs, code, lino, _return, terrno);

  int32_t i = 0;
  if (pNodeList != NULL) {
    SNode* node = NULL;
    FOREACH(node, pNodeList) {
      STargetNode* pTargetNode = (STargetNode*)node;
      SExprInfo*   pExp = &pExprs[i++];
      code = createExprFromTargetNode(pExp, pTargetNode);
      QUERY_CHECK_CODE(code, lino, _return);
    }
  }

  if (pGroupKeys != NULL) {
    SNode* node = NULL;
    FOREACH(node, pGroupKeys) {
      STargetNode* pTargetNode = (STargetNode*)node;
      SExprInfo*   pExp = &pExprs[i++];
      code = createExprFromTargetNode(pExp, pTargetNode);
      QUERY_CHECK_CODE(code, lino, _return);
    }
  }

  *pExprInfo = pExprs;
  return code;

_return:
  qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  if (pExprs != NULL) {
    destroyExprInfo(pExprs, *numOfExprs);
    taosMemoryFreeClear(pExprs);
  }
  return code;
}

static void deleteSubsidiareCtx(void* pData) {
  SSubsidiaryResInfo* pCtx = (SSubsidiaryResInfo*)pData;
  if (pCtx->pCtx) {
    taosMemoryFreeClear(pCtx->pCtx);
  }
}

// set the output buffer for the selectivity + tag query
static int32_t setSelectValueColumnInfo(SqlFunctionCtx* pCtx, int32_t numOfOutput) {
  int32_t num = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  SArray* pValCtxArray = NULL;
  for (int32_t i = numOfOutput - 1; i > 0; --i) {  // select Func is at the end of the list
    int32_t funcIdx = pCtx[i].pExpr->pExpr->_function.bindExprID;
    if (funcIdx > 0) {
      if (pValCtxArray == NULL) {
        // the end of the list is the select function of biggest index
        pValCtxArray = taosArrayInit_s(sizeof(SSubsidiaryResInfo*), funcIdx);
        if (pValCtxArray == NULL) {
          return terrno;
        }
      }
      if (funcIdx > pValCtxArray->size) {
        qError("funcIdx:%d is out of range", funcIdx);
        taosArrayDestroyP(pValCtxArray, deleteSubsidiareCtx);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      SSubsidiaryResInfo* pSubsidiary = &pCtx[i].subsidiaries;
      pSubsidiary->pCtx = taosMemoryCalloc(numOfOutput, POINTER_BYTES);
      if (pSubsidiary->pCtx == NULL) {
        taosArrayDestroyP(pValCtxArray, deleteSubsidiareCtx);
        return terrno;
      }
      pSubsidiary->num = 0;
      taosArraySet(pValCtxArray, funcIdx - 1, &pSubsidiary);
    }
  }

  SqlFunctionCtx*  p = NULL;
  SqlFunctionCtx** pValCtx = NULL;
  if (pValCtxArray == NULL) {
    pValCtx = taosMemoryCalloc(numOfOutput, POINTER_BYTES);
    if (pValCtx == NULL) {
      QUERY_CHECK_CODE(terrno, lino, _end);
    }
  }

  for (int32_t i = 0; i < numOfOutput; ++i) {
    const char* pName = pCtx[i].pExpr->pExpr->_function.functionName;
    if ((strcmp(pName, "_select_value") == 0)) {
      if (pValCtxArray == NULL) {
        pValCtx[num++] = &pCtx[i];
      } else {
        int32_t bindFuncIndex = pCtx[i].pExpr->pExpr->relatedTo;  // start from index 1;
        if (bindFuncIndex > 0) {                                  // 0 is default index related to the select function
          bindFuncIndex -= 1;
        }
        SSubsidiaryResInfo** pSubsidiary = taosArrayGet(pValCtxArray, bindFuncIndex);
        if (pSubsidiary == NULL) {
          QUERY_CHECK_CODE(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR, lino, _end);
        }
        (*pSubsidiary)->pCtx[(*pSubsidiary)->num] = &pCtx[i];
        (*pSubsidiary)->num++;
      }
    } else if (fmIsSelectFunc(pCtx[i].functionId)) {
      if (pValCtxArray == NULL) {
        p = &pCtx[i];
      }
    }
  }

  if (p != NULL) {
    p->subsidiaries.pCtx = pValCtx;
    p->subsidiaries.num = num;
  } else {
    taosMemoryFreeClear(pValCtx);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroyP(pValCtxArray, deleteSubsidiareCtx);
    taosMemoryFreeClear(pValCtx);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  } else {
    taosArrayDestroy(pValCtxArray);
  }
  return code;
}

SqlFunctionCtx* createSqlFunctionCtx(SExprInfo* pExprInfo, int32_t numOfOutput, int32_t** rowEntryInfoOffset,
                                     SFunctionStateStore* pStore) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SqlFunctionCtx* pFuncCtx = (SqlFunctionCtx*)taosMemoryCalloc(numOfOutput, sizeof(SqlFunctionCtx));
  if (pFuncCtx == NULL) {
    return NULL;
  }

  *rowEntryInfoOffset = taosMemoryCalloc(numOfOutput, sizeof(int32_t));
  if (*rowEntryInfoOffset == 0) {
    taosMemoryFreeClear(pFuncCtx);
    return NULL;
  }

  bool hasRowCount = false;
  for (int32_t i = 0; i < numOfOutput; ++i) {
    SExprInfo* pExpr = &pExprInfo[i];

    SExprBasicInfo* pFunct = &pExpr->base;
    SqlFunctionCtx* pCtx = &pFuncCtx[i];

    pCtx->functionId = -1;
    pCtx->pExpr = pExpr;

    if (pExpr->pExpr->nodeType == QUERY_NODE_FUNCTION) {
      SFuncExecEnv env = {0};
      pCtx->functionId = pExpr->pExpr->_function.pFunctNode->funcId;
      pCtx->isPseudoFunc = fmIsWindowPseudoColumnFunc(pCtx->functionId) || fmIsPlaceHolderFunc(pCtx->functionId);
      pCtx->isNotNullFunc = fmIsNotNullOutputFunc(pCtx->functionId);
      SFunctionNode* func = pExpr->pExpr->_function.pFunctNode;
      pCtx->ignoreResultRowCount = func->ignoreResultRowCount;
      pCtx->definesResultRowCount = fmIsSampleM4(func);
      if (pCtx->definesResultRowCount) {
        QUERY_CHECK_CONDITION(!hasRowCount, code, lino, _end,
                              TSDB_CODE_QRY_INVALID_INPUT);
        hasRowCount = true;
      }
      // Cache the DISTINCT flag now, while the plan node is still alive. The cleanup path must not
      // reach back into pFunctNode: some operators (e.g. tdRollupCtxCleanup) destroy the target
      // node list before calling cleanupExprSupp, so reading it there is a use-after-free.
      pCtx->isDistinctFunc = pExpr->pExpr->_function.pFunctNode->isDistinct;

      bool isUdaf = fmIsUserDefinedFunc(pCtx->functionId);
      if (fmIsAggFunc(pCtx->functionId) || fmIsIndefiniteRowsFunc(pCtx->functionId) ||
          fmIsProcessByRowFunc(pCtx->functionId)) {
        if (!isUdaf) {
          code = fmGetFuncExecFuncs(pCtx->functionId, &pCtx->fpSet);
          QUERY_CHECK_CODE(code, lino, _end);
        } else {
          char* udfName = pExpr->pExpr->_function.pFunctNode->functionName;
          pCtx->udfName = taosStrdup(udfName);
          QUERY_CHECK_NULL(pCtx->udfName, code, lino, _end, terrno);

          code = fmGetUdafExecFuncs(pCtx->functionId, &pCtx->fpSet);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        bool tmp = pCtx->fpSet.getEnv(pExpr->pExpr->_function.pFunctNode, &env);
        if (!tmp) {
          code = terrno;
          QUERY_CHECK_CODE(code, lino, _end);
        }
      } else {
        if (fmIsPlaceHolderFunc(pCtx->functionId)) {
          code = fmGetStreamPesudoFuncEnv(pCtx->functionId, pExpr->base.pParamList, &env);
          QUERY_CHECK_CODE(code, lino, _end);
        }      
        
        code = fmGetScalarFuncExecFuncs(pCtx->functionId, &pCtx->sfp);
        if (code != TSDB_CODE_SUCCESS && isUdaf) {
          code = TSDB_CODE_SUCCESS;
        }
        QUERY_CHECK_CODE(code, lino, _end);

        if (pCtx->sfp.getEnv != NULL) {
          bool tmp = pCtx->sfp.getEnv(pExpr->pExpr->_function.pFunctNode, &env);
          if (!tmp) {
            code = terrno;
            QUERY_CHECK_CODE(code, lino, _end);
          }
        }
      }
      pCtx->resDataInfo.interBufSize = env.calcMemSize;
    } else if (pExpr->pExpr->nodeType == QUERY_NODE_COLUMN || pExpr->pExpr->nodeType == QUERY_NODE_OPERATOR ||
               pExpr->pExpr->nodeType == QUERY_NODE_VALUE) {
      // for simple column, the result buffer needs to hold at least one element.
      pCtx->resDataInfo.interBufSize = pFunct->resSchema.bytes;
    }

    pCtx->input.numOfInputCols = pFunct->numOfParams;
    pCtx->input.pData = taosMemoryCalloc(pFunct->numOfParams, POINTER_BYTES);
    QUERY_CHECK_NULL(pCtx->input.pData, code, lino, _end, terrno);
    pCtx->input.pColumnDataAgg = taosMemoryCalloc(pFunct->numOfParams, POINTER_BYTES);
    QUERY_CHECK_NULL(pCtx->input.pColumnDataAgg, code, lino, _end, terrno);

    pCtx->pTsOutput = NULL;
    pCtx->resDataInfo.bytes = pFunct->resSchema.bytes;
    pCtx->resDataInfo.type = pFunct->resSchema.type;
    pCtx->order = TSDB_ORDER_ASC;
    pCtx->start.key = INT64_MIN;
    pCtx->end.key = INT64_MIN;
    pCtx->numOfParams = pExpr->base.numOfParams;
    pCtx->param = pFunct->pParam;
    pCtx->saveHandle.currentPage = -1;
    pCtx->pStore = pStore;
    pCtx->hasWindowOrGroup = false;
    pCtx->needCleanup = false;
    pCtx->pendingCleanup = 0;
    pCtx->skipDynDataCheck = false;
  }

  code = getResultRowLayout(pFuncCtx, numOfOutput, *rowEntryInfoOffset, NULL);
  QUERY_CHECK_CODE(code, lino, _end);

  code = setSelectValueColumnInfo(pFuncCtx, numOfOutput);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    for (int32_t i = 0; i < numOfOutput; ++i) {
      taosMemoryFree(pFuncCtx[i].input.pData);
      taosMemoryFree(pFuncCtx[i].input.pColumnDataAgg);
    }
    taosMemoryFreeClear(*rowEntryInfoOffset);
    taosMemoryFreeClear(pFuncCtx);

    terrno = code;
    return NULL;
  }
  return pFuncCtx;
}

// NOTE: sources columns are more than the destination SSDatablock columns.
// doFilter in table scan needs every column even its output is false
int32_t relocateColumnData(SSDataBlock* pBlock, const SArray* pColMatchInfo, SArray* pCols, bool outputEveryColumn) {
  int32_t code = TSDB_CODE_SUCCESS;
  size_t  numOfSrcCols = taosArrayGetSize(pCols);

  int32_t i = 0, j = 0;
  while (i < numOfSrcCols && j < taosArrayGetSize(pColMatchInfo)) {
    SColumnInfoData* p = taosArrayGet(pCols, i);
    if (!p) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    SColMatchItem* pmInfo = taosArrayGet(pColMatchInfo, j);
    if (!pmInfo) {
      return terrno;
    }

    if (p->info.colId == pmInfo->colId) {
      SColumnInfoData* pDst = taosArrayGet(pBlock->pDataBlock, pmInfo->dstSlotId);
      if (!pDst) {
        return terrno;
      }
      code = colDataAssign(pDst, p, pBlock->info.rows, &pBlock->info);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        return code;
      }
      i++;
      j++;
    } else if (p->info.colId < pmInfo->colId) {
      i++;
    } else {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR));
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
  }
  return code;
}

SInterval extractIntervalInfo(const STableScanPhysiNode* pTableScanNode) {
  SInterval interval = {
      .interval = pTableScanNode->interval,
      .sliding = pTableScanNode->sliding,
      .intervalUnit = pTableScanNode->intervalUnit,
      .slidingUnit = pTableScanNode->slidingUnit,
      .offset = pTableScanNode->offset,
      .precision = pTableScanNode->scan.node.pOutputDataBlockDesc->precision,
      .timeRange = pTableScanNode->scanRange,
      .firstDayOfWeek = pTableScanNode->firstDayOfWeek,
      .timezone = pTableScanNode->timezone,
  };
  calcIntervalAutoOffset(&interval);

  return interval;
}

SColumn extractColumnFromColumnNode(SColumnNode* pColNode) {
  SColumn c = {0};

  c.slotId = pColNode->slotId;
  c.colId = pColNode->colId;
  c.type = pColNode->node.resType.type;
  c.bytes = pColNode->node.resType.bytes;
  c.scale = pColNode->node.resType.scale;
  c.precision = pColNode->node.resType.precision;
  tstrncpy(c.name, pColNode->colName, tListLen(c.name));
  return c;
}


/**
 * @brief Determine the actual time range for reading data based on the RANGE clause and the WHERE conditions.
 * @param[in] cond The range specified by WHERE condition.
 * @param[in] range The range specified by RANGE clause.
 * @param[out] twindow The range to be read in DESC order, and only one record is needed.
 * @param[out] extTwindow The external range to read for only one record, which is used for FILL clause.
 * @note `cond` and `twindow` may be the same address.
 */
typedef struct SDeferredQueryTimeContext {
  STimeWindow range;
  int32_t code;
} SDeferredQueryTimeContext;

static EDealRes initDeferredQueryTimeValue(SNode* pNode, void* pContext) {
  if (QUERY_NODE_VALUE != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }
  SValueNode* pValue = (SValueNode*)pNode;
  int32_t flag = pValue->flag & VALUE_FLAG_DEFERRED_QUERY_TIME;
  if (0 == flag) {
    return DEAL_RES_CONTINUE;
  }
  SDeferredQueryTimeContext* pInit = (SDeferredQueryTimeContext*)pContext;
  int64_t value = 0;
  bool isNull = false;
  if (VALUE_FLAG_DEFERRED_QSTART == flag) {
    value = pInit->range.skey;
    isNull = INT64_MIN == value || INT64_MAX == value;
  } else if (VALUE_FLAG_DEFERRED_QEND == flag) {
    value = pInit->range.ekey;
    isNull = INT64_MIN == value || INT64_MAX == value;
  } else if (VALUE_FLAG_DEFERRED_QDURATION == flag) {
    isNull = INT64_MIN == pInit->range.skey || INT64_MAX == pInit->range.ekey;
    if (!isNull) {
      value = (int64_t)((uint64_t)pInit->range.ekey - (uint64_t)pInit->range.skey + 1);
    }
  } else {
    pInit->code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    return DEAL_RES_ERROR;
  }

  char* pLiteral = NULL;
  if (!isNull) {
    char buf[32];
    snprintf(buf, sizeof(buf), "%" PRId64, value);
    pLiteral = taosStrdup(buf);
    if (NULL == pLiteral) {
      pInit->code = terrno;
      return DEAL_RES_ERROR;
    }
  }
  taosMemoryFree(pValue->literal);
  pValue->literal = pLiteral;
  pValue->isNull = isNull;
  if (isNull) {
    pValue->datum.i = 0;
    pValue->typeData = 0;
  } else {
    pInit->code = nodesSetValueNodeValue(pValue, &value);
    if (TSDB_CODE_SUCCESS != pInit->code) {
      return DEAL_RES_ERROR;
    }
  }
  pValue->flag &= ~VALUE_FLAG_DEFERRED_QUERY_TIME;
  return DEAL_RES_CONTINUE;
}

static SPhysiNode* findTimeRangeInitTarget(SPhysiNode* pNode, const SCorrelationTimeRangeInitNode* pInit,
                                           int32_t* pMatches) {
  if (NULL == pNode) {
    return NULL;
  }
  SPhysiNode* pFound = NULL;
  if (nodeType((SNode*)pNode) == pInit->targetNodeType && NULL != pNode->pOutputDataBlockDesc &&
      pNode->pOutputDataBlockDesc->dataBlockId == pInit->targetBlockId) {
    ++*pMatches;
    pFound = pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SPhysiNode* pOther = findTimeRangeInitTarget((SPhysiNode*)pChild, pInit, pMatches);
    if (NULL != pOther) {
      pFound = pOther;
    }
  }
  return pFound;
}

static void resolveDeferredAutoOffset(int64_t* pOffset, int64_t interval, int64_t sliding,
                                      int8_t intervalUnit, int8_t slidingUnit, int8_t precision,
                                      int8_t firstDayOfWeek, void* timezone, STimeWindow range) {
  if (AUTO_DURATION_VALUE != *pOffset) {
    return;
  }
  SInterval info = {.interval = interval,
                    .sliding = sliding,
                    .intervalUnit = intervalUnit,
                    .slidingUnit = slidingUnit,
                    .offset = *pOffset,
                    .precision = precision,
                    .firstDayOfWeek = firstDayOfWeek,
                    .timezone = timezone,
                    .timeRange = range};
  calcIntervalAutoOffset(&info);
  *pOffset = info.offset;
}

static int32_t initTimeRangeTarget(SPhysiNode* pNode, const SCorrelationTimeRangeInitNode* pInit,
                                   STimeWindow range) {
  switch (nodeType((SNode*)pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT: {
      SDeferredQueryTimeContext cxt = {.range = range, .code = TSDB_CODE_SUCCESS};
      nodesWalkExprs(((SProjectPhysiNode*)pNode)->pProjections, initDeferredQueryTimeValue, &cxt);
      return cxt.code;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL: {
      SIntervalPhysiNode* pInterval = (SIntervalPhysiNode*)pNode;
      pInterval->timeRange = range;
      resolveDeferredAutoOffset(&pInterval->offset, pInterval->interval, pInterval->sliding,
                                pInterval->intervalUnit, pInterval->slidingUnit, pInit->precision,
                                pInterval->firstDayOfWeek, pInterval->timezone, range);
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      ((SExternalWindowPhysiNode*)pNode)->timeRange = range;
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC: {
      SInterpFuncPhysiNode* pInterp = (SInterpFuncPhysiNode*)pNode;
      if (FILL_MODE_NONE != pInterp->fillMode) {
        int32_t code = filterValidateFillTimeRange(&range, pInterp->interval, pInterp->intervalUnit,
                                                    pInit->precision, false);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      pInterp->timeRange = range;
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FILL: {
      SFillPhysiNode* pFill = (SFillPhysiNode*)pNode;
      if (FILL_MODE_NONE != pFill->mode) {
        int32_t code = filterValidateFillTimeRange(&range, pFill->interval, pFill->intervalUnit,
                                                    pInit->precision, pInit->allowNoTimeRange);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      pFill->timeRange = range;
      resolveDeferredAutoOffset(&pFill->offset, pFill->interval, pFill->sliding,
                                pFill->intervalUnit, pFill->slidingUnit, pInit->precision,
                                pFill->firstDayOfWeek, pFill->timezone, range);
      return TSDB_CODE_SUCCESS;
    }
    default:
      return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
  }
}

int32_t qInitCorrelationTimeRange(SSubplan* pSubplan, const SNodeList* pTimeRangeInit) {
  if (NULL == pSubplan) {
    return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
  }
  SNode* pDescriptor = NULL;
  FOREACH(pDescriptor, pTimeRangeInit) {
    if (QUERY_NODE_CORRELATION_TIME_RANGE_INIT != nodeType(pDescriptor)) {
      return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    }
    const SCorrelationTimeRangeInitNode* pInit = (const SCorrelationTimeRangeInitNode*)pDescriptor;
    if (pInit->targetSubplanId.queryId != pSubplan->id.queryId ||
        pInit->targetSubplanId.groupId != pSubplan->id.groupId ||
        pInit->targetSubplanId.subplanId != pSubplan->id.subplanId) {
      continue;
    }
    if (NULL == pInit->pRangeExpr) {
      return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    }
    STimeWindow range = TSWINDOW_INITIALIZER;
    int32_t code = filterCalcSemanticTimeRange(pInit->pRangeExpr, pInit->interpRange, &range);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to calculate time range since %s", __func__, tstrerror(code));
      return code;
    }
    int32_t matches = 0;
    SPhysiNode* pNode = findTimeRangeInitTarget(pSubplan->pNode, pInit, &matches);
    if (1 != matches || NULL == pNode) {
      return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    }
    code = initTimeRangeTarget(pNode, pInit, range);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to initialize time range since %s", __func__, tstrerror(code));
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct SCorrelationBindContext {
  const SArray* pDefs;
  const SArray* pValues;
  int32_t code;
  int32_t lino;
  bool verify;
} SCorrelationBindContext;

static EDealRes qReplaceCorrelationParam(SNode** ppNode, void* pContext) {
  SCorrelationBindContext* pCtx = pContext;
  if (QUERY_NODE_CORRELATION_PARAM != nodeType(*ppNode)) {
    return DEAL_RES_CONTINUE;
  }

  SValueNode* pValue = NULL;
  void*       pDatum = NULL;
  bool        ownsDatum = false;

  const SCorrelationParamNode* pParam = (const SCorrelationParamNode*)*ppNode;
  const SCorrelationParamDef* pDef = NULL;
  const SCorrelationWireValue* pBound = NULL;
  for (int32_t i = 0; i < taosArrayGetSize(pCtx->pDefs); ++i) {
    const SCorrelationParamDef* pCandidate = taosArrayGet(pCtx->pDefs, i);
    if (pCandidate->paramId == pParam->paramId) {
      pDef = pCandidate;
      break;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(pCtx->pValues); ++i) {
    const SCorrelationWireValue* pCandidate = taosArrayGet(pCtx->pValues, i);
    if (pCandidate->paramId == pParam->paramId) {
      pBound = pCandidate;
      break;
    }
  }
  QUERY_CHECK_NULL(pDef, pCtx->code, pCtx->lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(pBound, pCtx->code, pCtx->lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_CONDITION(pParam->node.resType.type == pDef->dataType.type &&
                            pParam->node.resType.precision == pDef->dataType.precision &&
                            pParam->node.resType.scale == pDef->dataType.scale &&
                            pParam->node.resType.bytes == pDef->dataType.bytes,
                        pCtx->code, pCtx->lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);

  pCtx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValue);
  QUERY_CHECK_CODE(pCtx->code, pCtx->lino, _return);
  pValue->node.resType = pDef->dataType;
  pValue->translate = true;
  pValue->isNull = pBound->isNull;
  if (!pBound->isNull) {
    pDatum = pBound->pData;
    if (IS_VAR_DATA_TYPE(pDef->dataType.type) || TSDB_DATA_TYPE_DECIMAL == pDef->dataType.type) {
      pDatum = taosMemoryMalloc(pBound->dataLen);
      QUERY_CHECK_NULL(pDatum, pCtx->code, pCtx->lino, _return, terrno);
      ownsDatum = true;
      memcpy(pDatum, pBound->pData, pBound->dataLen);
    }
    pCtx->code = nodesSetValueNodeValue(pValue, pDatum);
    QUERY_CHECK_CODE(pCtx->code, pCtx->lino, _return);
  }
  SCorrelationParamNode* pOld = (SCorrelationParamNode*)*ppNode;
  pValue->node = pOld->node;
  pValue->node.type = QUERY_NODE_VALUE;
  pValue->node.asParam = false;
  pOld->node.pAssociation = NULL;
  nodesDestroyNode(*ppNode);
  *ppNode = (SNode*)pValue;
  return DEAL_RES_IGNORE_CHILD;

_return:
  if (ownsDatum && NULL != pValue && NULL == pValue->datum.p) {
    taosMemoryFree(pDatum);
  }
  nodesDestroyNode((SNode*)pValue);
  return DEAL_RES_ERROR;
}

static EDealRes qFindUnboundCorrelationParam(SNode* pNode, void* pContext) {
  SCorrelationBindContext* pCtx = pContext;
  if (QUERY_NODE_CORRELATION_PARAM == nodeType(pNode) || QUERY_NODE_OUTER_REF == nodeType(pNode)) {
    pCtx->code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_CONTINUE;
}

static void qVisitPhysicalCorrelationExprs(SPhysiNode* pNode, SCorrelationBindContext* pCtx) {
  if (NULL == pNode || TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }
#define VISIT_EXPR(field)                                                                        \
  do {                                                                                           \
    if (TSDB_CODE_SUCCESS == pCtx->code) {                                                        \
      if (pCtx->verify) {                                                                         \
        nodesWalkExpr((field), qFindUnboundCorrelationParam, pCtx);                                \
      } else {                                                                                    \
        nodesRewriteExpr(&(field), qReplaceCorrelationParam, pCtx);                               \
      }                                                                                           \
    }                                                                                            \
  } while (0)
#define VISIT_EXPRS(field)                                                                       \
  do {                                                                                           \
    if (TSDB_CODE_SUCCESS == pCtx->code) {                                                        \
      if (pCtx->verify) {                                                                         \
        nodesWalkExprs((field), qFindUnboundCorrelationParam, pCtx);                               \
      } else {                                                                                    \
        nodesRewriteExprs((field), qReplaceCorrelationParam, pCtx);                               \
      }                                                                                           \
    }                                                                                            \
  } while (0)

  VISIT_EXPR(pNode->pConditions);
  VISIT_EXPR(pNode->pLimit);
  VISIT_EXPR(pNode->pSlimit);
  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN: {
      SScanPhysiNode* pScan = (SScanPhysiNode*)pNode;
      VISIT_EXPRS(pScan->pScanCols);
      VISIT_EXPRS(pScan->pScanPseudoCols);
      VISIT_EXPR(pScan->pTagCond);
      VISIT_EXPR(pScan->pTagIndexCond);
      if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType(pNode) ||
          QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == nodeType(pNode) ||
          QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN == nodeType(pNode) ||
          QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN == nodeType(pNode)) {
        STableScanPhysiNode* pTable = (STableScanPhysiNode*)pNode;
        VISIT_EXPR(pTable->pPrimaryCond);
        VISIT_EXPR(pTable->pTimeRange);
        VISIT_EXPR(pTable->pExtTimeRange);
        VISIT_EXPRS(pTable->pDynamicScanFuncs);
        VISIT_EXPRS(pTable->pGroupTags);
        VISIT_EXPRS(pTable->pTags);
        VISIT_EXPR(pTable->pSubtable);
      } else if (QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN == nodeType(pNode)) {
        SVirtualScanPhysiNode* pVirtual = (SVirtualScanPhysiNode*)pNode;
        VISIT_EXPRS(pVirtual->pGroupTags);
        VISIT_EXPRS(pVirtual->pTargets);
        VISIT_EXPRS(pVirtual->pTags);
        VISIT_EXPRS(pVirtual->pLocalTags);
        VISIT_EXPRS(pVirtual->pRefTagCols);
        VISIT_EXPR(pVirtual->pSubtable);
        VISIT_EXPR(pVirtual->pTagFilterCond);
      } else if (QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN == nodeType(pNode) ||
                 QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN == nodeType(pNode)) {
        SLastRowScanPhysiNode* pLast = (SLastRowScanPhysiNode*)pNode;
        VISIT_EXPRS(pLast->pGroupTags);
        VISIT_EXPRS(pLast->pTargets);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN: {
      SFederatedScanPhysiNode* pScan = (SFederatedScanPhysiNode*)pNode;
      VISIT_EXPRS(pScan->pScanCols);
      VISIT_EXPR(pScan->pExtTable);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE: {
      STagRefSourcePhysiNode* pSource = (STagRefSourcePhysiNode*)pNode;
      VISIT_EXPRS(pSource->pRefCols);
      VISIT_EXPRS(pSource->pScanCols);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      VISIT_EXPRS(((SProjectPhysiNode*)pNode)->pProjections);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG: {
      SAggPhysiNode* pAgg = (SAggPhysiNode*)pNode;
      VISIT_EXPRS(pAgg->pExprs);
      VISIT_EXPRS(pAgg->pGroupKeys);
      VISIT_EXPRS(pAgg->pAggFuncs);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT: {
      SSortPhysiNode* pSort = (SSortPhysiNode*)pNode;
      VISIT_EXPRS(pSort->pExprs);
      VISIT_EXPRS(pSort->pSortKeys);
      VISIT_EXPRS(pSort->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION: {
      SPartitionPhysiNode* pPart = (SPartitionPhysiNode*)pNode;
      VISIT_EXPRS(pPart->pExprs);
      VISIT_EXPRS(pPart->pPartitionKeys);
      VISIT_EXPRS(pPart->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE: {
      SMergePhysiNode* pMerge = (SMergePhysiNode*)pNode;
      VISIT_EXPRS(pMerge->pMergeKeys);
      VISIT_EXPRS(pMerge->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      VISIT_EXPRS(((SGroupCachePhysiNode*)pNode)->pGroupCols);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL: {
      SDynQueryCtrlPhysiNode* pCtrl = (SDynQueryCtrlPhysiNode*)pNode;
      VISIT_EXPRS(pCtrl->vtbScan.pScanCols);
      VISIT_EXPRS(pCtrl->vtbScan.pRefTagCols);
      VISIT_EXPR(pCtrl->vtbScan.pTagFilterCond);
      VISIT_EXPRS(pCtrl->vtbWindow.pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN: {
      SSortMergeJoinPhysiNode* pJoin = (SSortMergeJoinPhysiNode*)pNode;
      VISIT_EXPR(pJoin->pWindowOffset);
      VISIT_EXPR(pJoin->pJLimit);
      VISIT_EXPR(pJoin->leftPrimExpr);
      VISIT_EXPR(pJoin->rightPrimExpr);
      VISIT_EXPRS(pJoin->pEqLeft);
      VISIT_EXPRS(pJoin->pEqRight);
      VISIT_EXPR(pJoin->pColOnCond);
      VISIT_EXPR(pJoin->pFullOnCond);
      VISIT_EXPRS(pJoin->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN: {
      SHashJoinPhysiNode* pJoin = (SHashJoinPhysiNode*)pNode;
      VISIT_EXPR(pJoin->pWindowOffset);
      VISIT_EXPR(pJoin->pJLimit);
      VISIT_EXPRS(pJoin->pOnLeft);
      VISIT_EXPRS(pJoin->pOnRight);
      VISIT_EXPR(pJoin->leftPrimExpr);
      VISIT_EXPR(pJoin->rightPrimExpr);
      VISIT_EXPR(pJoin->pLeftOnCond);
      VISIT_EXPR(pJoin->pRightOnCond);
      VISIT_EXPR(pJoin->pFullOnCond);
      VISIT_EXPRS(pJoin->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL: {
      SWindowPhysiNode* pWindow = (SWindowPhysiNode*)pNode;
      VISIT_EXPRS(pWindow->pExprs);
      VISIT_EXPRS(pWindow->pFuncs);
      VISIT_EXPRS(pWindow->pProjs);
      VISIT_EXPR(pWindow->pTspk);
      VISIT_EXPR(pWindow->pTsEnd);
      if (QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE == nodeType(pNode)) {
        VISIT_EXPRS(((SStateWindowPhysiNode*)pNode)->pStateKeys);
      } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT == nodeType(pNode)) {
        VISIT_EXPR(((SEventWinodwPhysiNode*)pNode)->pStartCond);
        VISIT_EXPR(((SEventWinodwPhysiNode*)pNode)->pEndCond);
      } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY == nodeType(pNode)) {
        VISIT_EXPRS(((SAnomalyWindowPhysiNode*)pNode)->pAnomalyKeys);
      } else if (QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL == nodeType(pNode) ||
                 QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL == nodeType(pNode)) {
        SExternalWindowPhysiNode* pExternal = (SExternalWindowPhysiNode*)pNode;
        VISIT_EXPR(pExternal->pTimeRange);
        VISIT_EXPR(pExternal->pWindowConditions);
        VISIT_EXPRS(pExternal->extFill.pFillExprs);
        VISIT_EXPR(pExternal->extFill.pFillValues);
        VISIT_EXPR(pExternal->pSubquery);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC: {
      SWindowFuncPhysiNode* pWindow = (SWindowFuncPhysiNode*)pNode;
      VISIT_EXPRS(pWindow->pExprs);
      VISIT_EXPRS(pWindow->pPartitionKeys);
      VISIT_EXPRS(pWindow->pOrderKeys);
      VISIT_EXPRS(pWindow->pFuncs);
      VISIT_EXPR(pWindow->pFrame);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FILL: {
      SFillPhysiNode* pFill = (SFillPhysiNode*)pNode;
      VISIT_EXPRS(pFill->pFillExprs);
      VISIT_EXPRS(pFill->pNotFillExprs);
      VISIT_EXPRS(pFill->pFillNullExprs);
      VISIT_EXPR(pFill->pWStartTs);
      VISIT_EXPR(pFill->pValues);
      VISIT_EXPR(pFill->pTimeRange);
      VISIT_EXPR(pFill->pSurroundingTime);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC: {
      SInterpFuncPhysiNode* pInterp = (SInterpFuncPhysiNode*)pNode;
      VISIT_EXPRS(pInterp->pExprs);
      VISIT_EXPRS(pInterp->pFuncs);
      VISIT_EXPR(pInterp->pTimeRange);
      VISIT_EXPR(pInterp->pFillValues);
      VISIT_EXPR(pInterp->pTimeSeries);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC: {
      SIndefRowsFuncPhysiNode* pFunc = (SIndefRowsFuncPhysiNode*)pNode;
      VISIT_EXPRS(pFunc->pExprs);
      VISIT_EXPRS(pFunc->pFuncs);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER: {
      SDistinctFilterPhysiNode* pDistinct = (SDistinctFilterPhysiNode*)pNode;
      VISIT_EXPRS(pDistinct->pExprs);
      VISIT_EXPRS(pDistinct->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC: {
      SForecastFuncPhysiNode* pFunc = (SForecastFuncPhysiNode*)pNode;
      VISIT_EXPRS(pFunc->pExprs);
      VISIT_EXPRS(pFunc->pFuncs);
      break;
    }
    default:
      break;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    qVisitPhysicalCorrelationExprs((SPhysiNode*)pChild, pCtx);
  }
#undef VISIT_EXPR
#undef VISIT_EXPRS
}

static void qVisitCorrelationSinkExprs(SDataSinkNode* pSink, SCorrelationBindContext* pCtx) {
  if (NULL == pSink || TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT == nodeType(pSink)) {
    SQueryInserterNode* pInsert = (SQueryInserterNode*)pSink;
    if (pCtx->verify) {
      nodesWalkExprs(pInsert->pCols, qFindUnboundCorrelationParam, pCtx);
    } else {
      nodesRewriteExprs(pInsert->pCols, qReplaceCorrelationParam, pCtx);
    }
  } else if (QUERY_NODE_PHYSICAL_PLAN_DELETE == nodeType(pSink)) {
    SDataDeleterNode* pDelete = (SDataDeleterNode*)pSink;
    if (pCtx->verify) {
      nodesWalkExpr(pDelete->pAffectedRows, qFindUnboundCorrelationParam, pCtx);
      if (TSDB_CODE_SUCCESS == pCtx->code) {
        nodesWalkExpr(pDelete->pStartTs, qFindUnboundCorrelationParam, pCtx);
      }
      if (TSDB_CODE_SUCCESS == pCtx->code) {
        nodesWalkExpr(pDelete->pEndTs, qFindUnboundCorrelationParam, pCtx);
      }
    } else {
      nodesRewriteExpr(&pDelete->pAffectedRows, qReplaceCorrelationParam, pCtx);
      if (TSDB_CODE_SUCCESS == pCtx->code) {
        nodesRewriteExpr(&pDelete->pStartTs, qReplaceCorrelationParam, pCtx);
      }
      if (TSDB_CODE_SUCCESS == pCtx->code) {
        nodesRewriteExpr(&pDelete->pEndTs, qReplaceCorrelationParam, pCtx);
      }
    }
  }
}

int32_t qBindCorrelationSubplan(SSubplan* pSubplan, const SArray* pDefs, const SArray* pValues,
                               SNodeList* pTimeRangeInit) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  QUERY_CHECK_NULL(pSubplan, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  code = tValidateCorrelationParams(pDefs, pValues);
  QUERY_CHECK_CODE(code, lino, _return);

  SCorrelationBindContext ctx = {.pDefs = pDefs, .pValues = pValues, .code = TSDB_CODE_SUCCESS};
  qVisitPhysicalCorrelationExprs(pSubplan->pNode, &ctx);
  qVisitCorrelationSinkExprs(pSubplan->pDataSink, &ctx);
  if (TSDB_CODE_SUCCESS == ctx.code) {
    nodesRewriteExpr(&pSubplan->pTagCond, qReplaceCorrelationParam, &ctx);
  }
  if (TSDB_CODE_SUCCESS == ctx.code) {
    nodesRewriteExpr(&pSubplan->pTagIndexCond, qReplaceCorrelationParam, &ctx);
  }
  SNode* pDescriptor = NULL;
  FOREACH(pDescriptor, pTimeRangeInit) {
    if (TSDB_CODE_SUCCESS != ctx.code) {
      break;
    }
    if (QUERY_NODE_CORRELATION_TIME_RANGE_INIT != nodeType(pDescriptor)) {
      ctx.code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      break;
    }
    nodesRewriteExpr(&((SCorrelationTimeRangeInitNode*)pDescriptor)->pRangeExpr, qReplaceCorrelationParam, &ctx);
  }
  code = ctx.code;
  QUERY_CHECK_CODE(code, lino, _return);

  ctx.verify = true;
  qVisitPhysicalCorrelationExprs(pSubplan->pNode, &ctx);
  qVisitCorrelationSinkExprs(pSubplan->pDataSink, &ctx);
  if (TSDB_CODE_SUCCESS == ctx.code) {
    nodesWalkExpr(pSubplan->pTagCond, qFindUnboundCorrelationParam, &ctx);
  }
  if (TSDB_CODE_SUCCESS == ctx.code) {
    nodesWalkExpr(pSubplan->pTagIndexCond, qFindUnboundCorrelationParam, &ctx);
  }
  FOREACH(pDescriptor, pTimeRangeInit) {
    if (TSDB_CODE_SUCCESS != ctx.code) {
      break;
    }
    nodesWalkExpr(((SCorrelationTimeRangeInitNode*)pDescriptor)->pRangeExpr, qFindUnboundCorrelationParam, &ctx);
  }
  code = ctx.code;
  QUERY_CHECK_CODE(code, lino, _return);
  code = qInitCorrelationTimeRange(pSubplan, pTimeRangeInit);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t getQueryExtWindow(const STimeWindow* cond, const STimeWindow* range, STimeWindow* twindow,
                                 STimeWindow* extTwindows) {
  int32_t     code = TSDB_CODE_SUCCESS;

  if (cond->skey > cond->ekey || range->skey > range->ekey) {
    *twindow = extTwindows[0] = extTwindows[1] = TSWINDOW_DESC_INITIALIZER;
    return code;
  }

  if (range->ekey < cond->skey) {
    extTwindows[1] = *cond;
    *twindow = extTwindows[0] = TSWINDOW_DESC_INITIALIZER;
    return code;
  }

  if (cond->ekey < range->skey) {
    extTwindows[0] = *cond;
    *twindow = extTwindows[1] = TSWINDOW_DESC_INITIALIZER;
    return code;
  }

  // Only scan data in the time range intersecion.
  extTwindows[0] = extTwindows[1] = *cond;
  twindow->skey = TMAX(cond->skey, range->skey);
  twindow->ekey = TMIN(cond->ekey, range->ekey);
  // skey == INT64_MIN has no earlier time to extend into, and skey - 1
  // would underflow; mark the PREV window empty instead of wrapping around.
  if (twindow->skey == INT64_MIN) {
    extTwindows[0] = TSWINDOW_DESC_INITIALIZER;
  } else {
    extTwindows[0].ekey = twindow->skey - 1;
  }

  // Symmetric guard: ekey == INT64_MAX has no later time to extend into,
  // and ekey + 1 would overflow; mark the NEXT window empty.
  if (twindow->ekey == INT64_MAX) {
    extTwindows[1] = TSWINDOW_DESC_INITIALIZER;
  } else {
    extTwindows[1].skey = twindow->ekey + 1;
  }

  return code;
}

// Initialize the three scan windows without changing the caller's WHERE
// range. MULTI_GROUP does not need side rows for NULL or VALUE fill; other
// non-column modes retain both sides so side-only groups remain discoverable.
int32_t initInterpPhaseWindows(SQueryTableDataCond* pCond,
                               const STimeWindow* pRange,
                               int8_t interpMode,
                               int8_t interpFillMode) {
  int32_t code = getQueryExtWindow(&pCond->twindows, pRange,
                                   &pCond->twindows,
                                   pCond->extTwindows);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  bool pruneBothSides = interpFillMode == FILL_MODE_NULL ||
                        interpFillMode == FILL_MODE_NULL_F ||
                        interpFillMode == FILL_MODE_VALUE ||
                        interpFillMode == FILL_MODE_VALUE_F;
  if (interpMode == INTERP_MODE_MULTI_GROUP && pruneBothSides) {
    // MULTI_GROUP only emits groups whose key appears in MAIN; a group
    // visible solely through side (PREV/NEXT) data is never output. So
    // unlike the general path below, NULL/VALUE fill gains nothing from
    // scanning either side here and both can be pruned.
    pCond->extTwindows[0] = TSWINDOW_DESC_INITIALIZER;
    pCond->extTwindows[1] = TSWINDOW_DESC_INITIALIZER;
  } else {
    interpPruneExtWindows(interpFillMode, pCond->extTwindows);
  }

  return TSDB_CODE_SUCCESS;
}

bool interpMainFirstNotifyMatchesPhase(int8_t phase,
                                       const STimeWindow* pWindow,
                                       uint64_t currentEpoch,
                                       uint64_t notifyEpoch,
                                       TSKEY notifyTs) {
  if (pWindow == NULL || pWindow->skey > pWindow->ekey ||
      currentEpoch != notifyEpoch) {
    return false;
  }

  switch (phase) {
    case SCAN_PHASE_MAIN:
      return notifyTs > pWindow->ekey;
    case SCAN_PHASE_NEXT:
      return notifyTs >= pWindow->skey;
    case SCAN_PHASE_PREV:
      return notifyTs <= pWindow->ekey;
    default:
      return false;
  }
}

bool interpMainFirstNotifyMatchesSource(
    int8_t currentPhase, uint64_t currentScanGroupId,
    const STimeWindow* pWindow, uint64_t currentEpoch,
    const STableScanOperatorParam* pNotify) {
  if (pNotify == NULL || pNotify->notifyPhase != currentPhase ||
      pNotify->notifyScanGroupId != currentScanGroupId) {
    return false;
  }
  return interpMainFirstNotifyMatchesPhase(
      currentPhase, pWindow, currentEpoch, pNotify->groupid,
      pNotify->notifyTs);
}

// @brief Empty the prev (extTwindows[0]) or next (extTwindows[1]) ext window
// that the interp fill mode never reads, so the storage layer skips scanning
// for a fill-reference row on that side. interpFillMode carries the EFillMode
// pushed down from the interp operator; 0 (unset) keeps both sides.
//
// Only FILL(PREV) and FILL(NEXT) are pruned, dropping the side opposite to the
// one they read. NULL/VALUE are intentionally NOT pruned even though they read
// no reference row: when the main window is empty (RANGE outside the WHERE data
// range) the ext rows are the only input that makes the interp operator
// materialize the group and emit its NULL/constant fill points, so dropping
// them would wrongly yield zero rows. LINEAR/NEAR/NONE need both sides.
void interpPruneExtWindows(int8_t interpFillMode, STimeWindow* extTwindows) {
  if (FILL_MODE_PREV == interpFillMode) {
    extTwindows[1] = TSWINDOW_DESC_INITIALIZER;  // never reads the next side
  } else if (FILL_MODE_NEXT == interpFillMode) {
    extTwindows[0] = TSWINDOW_DESC_INITIALIZER;  // never reads the prev side
  }
}

// Debug-log-only operator type name used by interp notify tracing.
const char* interpNotifyTargetOpName(int32_t operatorType) {
  if (operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    return "table";
  }
  if (operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    return "table_merge";
  }
  if (operatorType == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
    return "exchange";
  }
  if (operatorType == QUERY_NODE_PHYSICAL_PLAN_MERGE) {
    return "merge_exchange";
  }
  return "other";
}

static EDealRes condHasRemoteValueWalker(SNode* pNode, void* pContext) {
  if (nodeType(pNode) == QUERY_NODE_REMOTE_VALUE ||
      nodeType(pNode) == QUERY_NODE_REMOTE_VALUE_LIST ||
      nodeType(pNode) == QUERY_NODE_REMOTE_ROW ||
      nodeType(pNode) == QUERY_NODE_REMOTE_TABLE ||
      nodeType(pNode) == QUERY_NODE_REMOTE_ZERO_ROWS) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static bool condHasRemoteValue(SNode* pNode) {
  bool found = false;
  nodesWalkExpr(pNode, condHasRemoteValueWalker, &found);
  return found;
}

// Extract static (non-remote) primary-key time bounds from an AND condition
// that may contain remote subquery references.  Remote-bearing children are
// stripped; the remaining literal comparisons are passed to filterGetTimeRange.
// Returns TSDB_CODE_SUCCESS with extracted range, or error on clone/filter failure.
// If no static bound can be extracted, *pExtracted remains at TSWINDOW_INITIALIZER.
static int32_t extractStaticTimeRangeFromAndCond(SNode* pCond, STimeWindow* pExtracted, bool* pStrict) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pProbe = NULL;

  code = nodesCloneNode(pCond, &pProbe);
  if (code != TSDB_CODE_SUCCESS || pProbe == NULL) {
    nodesDestroyNode(pProbe);
    return code;
  }

  if (nodeType(pProbe) == QUERY_NODE_LOGIC_CONDITION &&
      ((SLogicConditionNode*)pProbe)->condType == LOGIC_COND_TYPE_AND) {
    SLogicConditionNode* pAnd = (SLogicConditionNode*)pProbe;
    SListCell* pCell = pAnd->pParameterList ? pAnd->pParameterList->pHead : NULL;
    while (pCell != NULL) {
      if (condHasRemoteValue(pCell->pNode)) {
        pCell = nodesListErase(pAnd->pParameterList, pCell);
      } else {
        pCell = pCell->pNext;
      }
    }
    int32_t remaining = pAnd->pParameterList ? (int32_t)pAnd->pParameterList->length : 0;
    if (remaining == 0) {
      nodesDestroyNode(pProbe);
      return TSDB_CODE_SUCCESS;
    }
    if (remaining == 1) {
      SNode* pOnly = pAnd->pParameterList->pHead->pNode;
      pAnd->pParameterList->pHead->pNode = NULL;
      nodesDestroyNode(pProbe);
      pProbe = pOnly;
    }
  } else if (condHasRemoteValue(pProbe)) {
    // Non-AND node that is itself remote  -  no static bound extractable.
    nodesDestroyNode(pProbe);
    return TSDB_CODE_SUCCESS;
  }

  code = filterGetTimeRange(pProbe, pExtracted, pStrict, NULL);
  nodesDestroyNode(pProbe);
  return code;
}

static int32_t getPrimaryTimeRange(SNode** pPrimaryKeyCond, STimeWindow* pTimeRange, bool* isStrict, bool isStream) {
  // In stream mode, a WHERE primary-key cond that references a remote
  // subquery (e.g. WHERE ts >= (SELECT last_row(ts) FROM ref)) must not be
  // folded to a literal time range here; doing so freezes the bound at
  // task-build time and the same range is reused for every trigger event.
  // Keep the original cond intact so the caller merges it into pConditions
  // and the runtime filter re-evaluates the RemoteValueNode per fetch.
  if (isStream && condHasRemoteValue(*pPrimaryKeyCond)) {
    *isStrict = false;
    STimeWindow incoming = *pTimeRange;
    STimeWindow extracted = TSWINDOW_INITIALIZER;
    bool probeStrict = true;

    int32_t code = extractStaticTimeRangeFromAndCond(*pPrimaryKeyCond, &extracted, &probeStrict);
    if (TSDB_CODE_SUCCESS == code && extracted.skey != INT64_MIN) {
      // Intersect the extracted literal range with the incoming window.
      pTimeRange->skey = TMAX(incoming.skey, extracted.skey);
      pTimeRange->ekey = TMIN(incoming.ekey, extracted.ekey);
    } else if (code != TSDB_CODE_SUCCESS) {
      *pTimeRange = incoming;
    }
    *isStrict = false;
    return code;
  }

  SNode*  pNew = NULL;
  int32_t code = scalarCalculateRemoteConstants(*pPrimaryKeyCond, &pNew);
  if (TSDB_CODE_SUCCESS == code) {
    *pPrimaryKeyCond = pNew;
    if (nodeType(pNew) != QUERY_NODE_VALUE) {
      STimeWindow extracted = TSWINDOW_INITIALIZER;
      code = filterGetTimeRange(*pPrimaryKeyCond, &extracted, isStrict, NULL);
      if (!code) {
        pTimeRange->skey = TMAX(pTimeRange->skey, extracted.skey);
        pTimeRange->ekey = TMIN(pTimeRange->ekey, extracted.ekey);
      }
    }
  }
  return code;
}

static int32_t getReaderBlockRowLimit(const STableScanPhysiNode* pTableScanNode,
                                      const SQueryTableDataCond* pCond) {
  int32_t primaryKeyCols = 0;
  int64_t limit = getLimit(pTableScanNode->scan.node.pLimit);
  int64_t offset = getOffset(pTableScanNode->scan.node.pLimit);

  if (limit <= 0 || limit > INT32_MAX || offset > 0 || pTableScanNode->scan.node.pSlimit != NULL ||
      pTableScanNode->scan.node.pConditions != NULL || pTableScanNode->pExtScanRange != NULL ||
      pTableScanNode->interval != 0 || pTableScanNode->scanSeq[0] + pTableScanNode->scanSeq[1] != 1) {
    return 0;
  }

  for (int32_t i = 0; i < pCond->numOfCols; ++i) {
    if (pCond->colList[i].colId == PRIMARYKEY_TIMESTAMP_COL_ID || pCond->colList[i].pk) {
      primaryKeyCols += 1;
    }
  }

  return primaryKeyCols == 1 ? (int32_t)limit : 0;
}

typedef struct SLastScanColumns {
  SQueryTableDataCond* pCond;
  SArray* pIds;
  int32_t code;
  bool valid;
  bool filter;
} SLastScanColumns;

static EDealRes collectLastScanColumn(SNode* pNode, void* pContext) {
  SLastScanColumns* pContextInfo = pContext;
  if (nodeType(pNode) == QUERY_NODE_REMOTE_VALUE) {
    pContextInfo->valid = false;
    return DEAL_RES_END;
  }
  if (nodeType(pNode) != QUERY_NODE_COLUMN) {
    return DEAL_RES_CONTINUE;
  }
  SColumnNode* pCol = (SColumnNode*)pNode;
  if (pCol->colType != COLUMN_TYPE_COLUMN ||
      (pContextInfo->filter &&
       pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID)) {
    pContextInfo->valid = false;
    return DEAL_RES_END;
  }
  SQueryTableDataCond* pCond = pContextInfo->pCond;
  for (int32_t i = 0; i < pCond->numOfCols; ++i) {
    if (pCond->colList[i].colId == pCol->colId &&
        pCond->pSlotList[i] == pCol->slotId &&
        pCond->colList[i].type == pCol->node.resType.type) {
      int16_t colId = pCol->colId;
      if (taosArrayPush(pContextInfo->pIds, &colId) == NULL) {
        pContextInfo->code = terrno;
        return DEAL_RES_ERROR;
      }
      return DEAL_RES_CONTINUE;
    }
  }
  pContextInfo->valid = false;
  return DEAL_RES_END;
}

static void clearLastScanColumns(SQueryTableDataCond* pCond) {
  taosArrayDestroy(pCond->pFilterInputColIds);
  taosArrayDestroy(pCond->pLastInputColIds);
  pCond->pFilterInputColIds = NULL;
  pCond->pLastInputColIds = NULL;
  pCond->allowLastScanTail = false;
}

static int32_t prepareLastScanColumns(SQueryTableDataCond* pCond,
                                     STableScanPhysiNode* pScan) {
  clearLastScanColumns(pCond);
  if (pCond->lastScanType < LAST_SCAN_LAST_ONLY ||
      pCond->lastScanType > LAST_SCAN_MIXED) {
    pCond->lastScanType = LAST_SCAN_NONE;
    return TSDB_CODE_SUCCESS;
  }
  bool valid = pCond->order == TSDB_ORDER_DESC &&
               pCond->type == TIMEWINDOW_RANGE_CONTAINED &&
               pCond->colList != NULL && pCond->pSlotList != NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  if (valid && pScan->scan.node.pConditions != NULL) {
    pCond->pFilterInputColIds = taosArrayInit(4, sizeof(int16_t));
    if (pCond->pFilterInputColIds == NULL) {
      return terrno;
    }
    SLastScanColumns context = {.pCond = pCond,
                               .pIds = pCond->pFilterInputColIds,
                               .valid = true, .filter = true};
    nodesWalkExpr(pScan->scan.node.pConditions, collectLastScanColumn,
                  &context);
    valid = context.valid;
    code = context.code;
  }
  if (code == TSDB_CODE_SUCCESS && valid &&
      pCond->lastScanType == LAST_SCAN_MIXED) {
    SPhysiNode* pParent = pScan->scan.node.pParent;
    valid = pParent != NULL &&
            nodeType(pParent) == QUERY_NODE_PHYSICAL_PLAN_HASH_AGG;
    if (valid) {
      pCond->pLastInputColIds = taosArrayInit(4, sizeof(int16_t));
      if (pCond->pLastInputColIds == NULL) {
        code = terrno;
      } else {
        SLastScanColumns context = {.pCond = pCond,
                                   .pIds = pCond->pLastInputColIds,
                                   .valid = true};
        SNode* pNode = NULL;
        FOREACH(pNode, ((SAggPhysiNode*)pParent)->pAggFuncs) {
          SNode* pExpr = nodeType(pNode) == QUERY_NODE_TARGET
                             ? ((STargetNode*)pNode)->pExpr : pNode;
          if (pExpr == NULL || nodeType(pExpr) != QUERY_NODE_FUNCTION) {
            valid = false;
            break;
          }
          SFunctionNode* pFunc = (SFunctionNode*)pExpr;
          if (!fmIsIgnoreNullFunc(pFunc->funcId) ||
              !(fmIsLastFunc(pFunc->funcId) ||
                pFunc->funcId == fmGetFuncId("_last_partial"))) {
            continue;
          }
          SNode* pInput = nodesListGetNode(pFunc->pParameterList, 0);
          if (pInput == NULL || nodeType(pInput) != QUERY_NODE_COLUMN) {
            valid = false;
            break;
          }
          collectLastScanColumn(pInput, &context);
          if (!context.valid || context.code != TSDB_CODE_SUCCESS) {
            break;
          }
        }
        code = context.code;
        valid = valid && context.valid &&
                taosArrayGetSize(pCond->pLastInputColIds) > 0;
      }
    }
  }
  if (code != TSDB_CODE_SUCCESS || !valid) {
    clearLastScanColumns(pCond);
    pCond->lastScanType = LAST_SCAN_NONE;
    return code;
  }
  if (pCond->pFilterInputColIds != NULL) {
    taosArraySort(pCond->pFilterInputColIds, compareInt16Val);
    taosArrayRemoveDuplicate(pCond->pFilterInputColIds, compareInt16Val,
                             NULL);
  }
  if (pCond->pLastInputColIds != NULL) {
    taosArraySort(pCond->pLastInputColIds, compareInt16Val);
    taosArrayRemoveDuplicate(pCond->pLastInputColIds, compareInt16Val, NULL);
  }
  pCond->allowLastScanTail = pScan->scan.node.pConditions == NULL;
  return TSDB_CODE_SUCCESS;
}

static int32_t extendStreamAlignSourceRange(const STableScanPhysiNode* scan, STimeWindow* window) {
  const STimeRangeNode* range = (const STimeRangeNode*)scan->pTimeRange;
  if (!range) return TSDB_CODE_SUCCESS;
  window->skey = TMAX(window->skey, scan->scanRange.skey);
  window->ekey = TMIN(window->ekey, scan->scanRange.ekey);
  if (!range->pAlignRangeCols || window->skey == TSKEY_MIN || window->skey > window->ekey) return TSDB_CODE_SUCCESS;
  const int8_t precision = scan->scan.node.pOutputDataBlockDesc->precision;
  const TSKEY  start = window->skey;
  timezone_t   tz = NULL;
  int32_t      code = TSDB_CODE_SUCCESS;
  SNode*       rule = NULL;
  FOREACH(rule, range->pAlignRangeCols) {
    const SColumnNode* col = (const SColumnNode*)rule;
    if (!tz && IS_CALENDAR_TIME_DURATION(col->alignSpanUnit) && scan->timezoneName[0]) {
      code = taosValidateTimezone(scan->timezoneName, &tz);
      if (code) break;
    }
    TSKEY bound;
    code = fillAlignScanBound(start, col->alignSpanValue, col->alignSpanUnit, precision, tz, false, &bound);
    if (code) break;
    window->skey = TMIN(window->skey, bound);
  }
  if (tz) tzfree(tz);
  return code;
}

static int32_t initQueryTableDataCondImpl(SQueryTableDataCond* pCond, STableScanPhysiNode* pTableScanNode,
                                          const SReadHandle* readHandle, bool applyExtWin, bool initColumns) {
  int32_t code = 0;                             
  pCond->order = pTableScanNode->scanSeq[0] > 0 ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
  if (initColumns) {
    pCond->numOfCols = LIST_LENGTH(pTableScanNode->scan.pScanCols);

    pCond->colList = taosMemoryCalloc(pCond->numOfCols, sizeof(SColumnInfo));
    if (!pCond->colList) {
      return terrno;
    }
    pCond->pSlotList = taosMemoryMalloc(sizeof(int32_t) * pCond->numOfCols);
    if (pCond->pSlotList == NULL) {
      taosMemoryFreeClear(pCond->colList);
      return terrno;
    }
  }

  // TODO: get it from stable scan node
  pCond->twindows = pTableScanNode->scanRange;
  pCond->suid = pTableScanNode->scan.suid;
  pCond->type = TIMEWINDOW_RANGE_CONTAINED;
  pCond->startVersion = -1;
  pCond->endVersion = -1;
  pCond->mainFirst = false;
  pCond->skipRollup = readHandle->skipRollup;
  if (pTableScanNode->temporalWinExpand) {
    STimeWindow base = readHandle->winRangeValid ? readHandle->winRange : pTableScanNode->scanRange;
    pCond->twindows = taosOffsetTimeWindow(base, pTableScanNode->temporalWinBeginOffset,
                                           pTableScanNode->temporalWinEndOffset);
  } else if (readHandle->winRangeValid) {
    pCond->twindows = readHandle->winRange;
    if (pTableScanNode->alignSourceRange) {
      TAOS_CHECK_RETURN(extendStreamAlignSourceRange(pTableScanNode, &pCond->twindows));
    }
  }
  pCond->cacheSttStatis = readHandle->cacheSttStatis;
  pCond->lastScanType = pTableScanNode->lastScanType;
  pCond->allowLastScanTail = false;

  if (initColumns) {
    int32_t j = 0;
    SNode*  node = NULL;
    FOREACH(node, pTableScanNode->scan.pScanCols) {
      STargetNode* pNode = (STargetNode*)node;
      if (!pNode) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }
      SColumnNode* pColNode = (SColumnNode*)pNode->pExpr;
      if (pColNode->colType == COLUMN_TYPE_TAG) {
        continue;
      }

      pCond->colList[j].type = pColNode->node.resType.type;
      pCond->colList[j].bytes = pColNode->node.resType.bytes;
      pCond->colList[j].colId = pColNode->colId;
      pCond->colList[j].pk = pColNode->isPk;

      pCond->pSlotList[j] = pNode->slotId;
      j += 1;
    }

    pCond->numOfCols = j;
  }

  if (applyExtWin) {
    if (NULL != pTableScanNode->pExtScanRange) {
      pCond->type = TIMEWINDOW_RANGE_EXTERNAL;
      code = initInterpPhaseWindows(pCond, pTableScanNode->pExtScanRange,
                                    pTableScanNode->interpMode,
                                    pTableScanNode->interpFillMode);
    } else if (readHandle->extWinRangeValid) {
      pCond->type = TIMEWINDOW_RANGE_EXTERNAL;
      if (pTableScanNode->interpMode == INTERP_MODE_LEGACY) {
        code = getQueryExtWindow(&pCond->twindows,
                                 &readHandle->extWinRange,
                                 &pCond->twindows,
                                 pCond->extTwindows);
      } else {
        code = initInterpPhaseWindows(pCond, &readHandle->extWinRange,
                                      pTableScanNode->interpMode,
                                      pTableScanNode->interpFillMode);
      }
    }
  }

  const SStreamRuntimeInfo* pRuntime = readHandle->streamRtInfo;
  bool externalWindowNeedsPrevRow = pRuntime != NULL && pRuntime->funcInfo.withExternalWindow &&
                                    pRuntime->funcInfo.externalWindowNeedsPrevRow;
  if (applyExtWin && externalWindowNeedsPrevRow && pCond->type != TIMEWINDOW_RANGE_EXTERNAL) {
    pCond->type = TIMEWINDOW_RANGE_EXTERNAL;
    pCond->extTwindows[0] = TSWINDOW_DESC_INITIALIZER;
    pCond->extTwindows[1] = TSWINDOW_DESC_INITIALIZER;
    if (pCond->twindows.skey != INT64_MIN) {
      pCond->extTwindows[0].skey = INT64_MIN;
      pCond->extTwindows[0].ekey = pCond->twindows.skey - 1;
    }
  }
  pCond->mainFirst = pCond->type == TIMEWINDOW_RANGE_EXTERNAL &&
                     (pTableScanNode->interpMode != INTERP_MODE_LEGACY || externalWindowNeedsPrevRow);
  if (pCond->mainFirst && pRuntime != NULL) {
    if (pRuntime->funcInfo.withExternalWindow && pRuntime->funcInfo.externalWindowNeedsPrevRow &&
        pCond->extTwindows[0].skey <= pCond->extTwindows[0].ekey) {
      // Widen only the PREV phase after MAIN has been intersected with both
      // ranges. Mutating readHandle->winRange earlier loses an independent
      // scan bound when winRange and extWinRange differ.
      pCond->extTwindows[0].skey = INT64_MIN;
    }
  }

  if (pTableScanNode->pPrimaryCond) {
    bool isStrict = false;
    bool isStream = (readHandle != NULL && readHandle->streamRtInfo != NULL);
    code = getPrimaryTimeRange((SNode**)&pTableScanNode->pPrimaryCond, &pCond->twindows, &isStrict, isStream);
    if (code || !isStrict) {
      pCond->lastScanType = LAST_SCAN_NONE;
      code = nodesMergeNode((SNode**)&pTableScanNode->scan.node.pConditions, &pTableScanNode->pPrimaryCond);
    }
  }

  if (code == TSDB_CODE_SUCCESS) {
    // allowed read stt file optimization mode
    pCond->notLoadData = (pTableScanNode->dataRequired == FUNC_DATA_REQUIRED_NOT_LOAD) &&
                         (pTableScanNode->scan.node.pConditions == NULL) && (pTableScanNode->interval == 0);
    code = prepareLastScanColumns(pCond, pTableScanNode);
    pCond->blockRowLimit = getReaderBlockRowLimit(pTableScanNode, pCond);
  }
  return code;
}

int32_t initQueryTableDataCond(SQueryTableDataCond* pCond, STableScanPhysiNode* pTableScanNode,
                               const SReadHandle* readHandle, bool applyExtWin) {
  return initQueryTableDataCondImpl(pCond, pTableScanNode, readHandle, applyExtWin, true);
}

int32_t resetQueryTableDataCond(SQueryTableDataCond* pCond, STableScanPhysiNode* pTableScanNode,
                                const SReadHandle* readHandle, bool applyExtWin) {
  if (pCond == NULL) return TSDB_CODE_INVALID_PARA;
  if (pCond->colList == NULL || pCond->pSlotList == NULL || pTableScanNode->scan.node.dynamicOp ||
      pTableScanNode->scan.virtualStableScan || pTableScanNode->pPrimaryCond != NULL ||
      (applyExtWin && (pTableScanNode->pExtScanRange != NULL || readHandle->extWinRangeValid))) {
    cleanupQueryTableDataCond(pCond);
    return initQueryTableDataCond(pCond, pTableScanNode, readHandle, applyExtWin);
  }
  clearLastScanColumns(pCond);
  SColumnInfo* columns = pCond->colList;
  int32_t*     slots = pCond->pSlotList;
  int32_t      numOfCols = pCond->numOfCols;
  memset(pCond, 0, sizeof(*pCond));
  pCond->colList = columns;
  pCond->pSlotList = slots;
  pCond->numOfCols = numOfCols;
  int32_t code = initQueryTableDataCondImpl(pCond, pTableScanNode, readHandle, applyExtWin, false);
  return code;
}

static int32_t mapVtableLastScanColIds(SArray* pColArray, const SQueryTableDataCond* pCond,
                                       SArray* pIds, SArray** ppMapped) {
  *ppMapped = NULL;
  if (NULL == pIds || 0 == taosArrayGetSize(pIds)) {
    return TSDB_CODE_SUCCESS;
  }

  SArray* mapped = taosArrayInit(taosArrayGetSize(pIds), sizeof(int16_t));
  if (NULL == mapped) {
    return terrno;
  }

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pIds); ++i) {
    const int16_t* pVtbColId = (const int16_t*)taosArrayGet(pIds, i);
    if (NULL == pVtbColId) {
      taosArrayDestroy(mapped);
      return TSDB_CODE_NOT_FOUND;
    }

    col_id_t orgColId = -1;
    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pColArray); ++j) {
      const SColIdPair* pPair = (const SColIdPair*)taosArrayGet(pColArray, j);
      if (NULL != pPair && pPair->vtbColId == *pVtbColId) {
        orgColId = pPair->orgColId;
        break;
      }
    }
    if (orgColId < 0) {
      taosArrayDestroy(mapped);
      return TSDB_CODE_NOT_FOUND;
    }

    bool found = false;
    for (int32_t j = 0; j < pCond->numOfCols; ++j) {
      if (pCond->colList[j].colId == orgColId) {
        int16_t cid = (int16_t)orgColId;
        if (NULL == taosArrayPush(mapped, &cid)) {
          taosArrayDestroy(mapped);
          return terrno;
        }
        found = true;
        break;
      }
    }
    if (!found) {
      taosArrayDestroy(mapped);
      return TSDB_CODE_NOT_FOUND;
    }
  }

  taosArraySort(mapped, compareInt16Val);
  taosArrayRemoveDuplicate(mapped, compareInt16Val, NULL);
  *ppMapped = mapped;
  return TSDB_CODE_SUCCESS;
}

static bool vtableLastScanInputColsMapped(const SQueryTableDataCond* pOrgCond,
                                          const SQueryTableDataCond* pCond,
                                          SArray* pColArray) {
  for (int32_t i = 0; i < pOrgCond->numOfCols; ++i) {
    col_id_t vtbColId = pOrgCond->colList[i].colId;
    if (vtbColId == PRIMARYKEY_TIMESTAMP_COL_ID) continue;
    col_id_t orgColId = -1;
    for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pColArray); ++j) {
      const SColIdPair* pPair = (const SColIdPair*)taosArrayGet(pColArray, j);
      if (NULL != pPair && pPair->vtbColId == vtbColId) {
        orgColId = pPair->orgColId;
        break;
      }
    }
    if (orgColId < 0) return false;
    bool found = false;
    for (int32_t j = 0; j < pCond->numOfCols; ++j) {
      if (pCond->colList[j].colId == orgColId) {
        found = true;
        break;
      }
    }
    if (!found) return false;
  }
  return true;
}

int32_t initQueryTableDataCondWithColArray(SQueryTableDataCond* pCond, SQueryTableDataCond* pOrgCond,
                                           const SReadHandle* readHandle, SArray* colArray) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t numOfMappedCols = 0;
  int32_t numOfSkippedCols = 0;
  int32_t numOfCandidates = (int32_t)taosArrayGetSize(colArray);

  clearLastScanColumns(pCond);
  pCond->lastScanType = LAST_SCAN_NONE;

  // colArray carries every column mapped by the dynamic scan parameter, which can be a
  // superset of the columns this operator's own plan requests (pOrgCond). Only the
  // requested subset is read; the remaining slots of the output block stay NULL and are
  // rebuilt from the vtable template by the caller.
  if (numOfCandidates <= 0) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(TSDB_CODE_NOT_FOUND));
    return TSDB_CODE_NOT_FOUND;
  }

  pCond->order = TSDB_ORDER_ASC;
  pCond->numOfCols = numOfCandidates;

  pCond->colList = taosMemoryCalloc(pCond->numOfCols, sizeof(SColumnInfo));
  QUERY_CHECK_NULL(pCond->colList, code, lino, _return, terrno);

  pCond->pSlotList = taosMemoryMalloc(sizeof(int32_t) * pCond->numOfCols);
  QUERY_CHECK_NULL(pCond->pSlotList, code, lino, _return, terrno);

  pCond->twindows = pOrgCond->twindows;
  pCond->order = pOrgCond->order;
  pCond->type = pOrgCond->type;
  pCond->startVersion = -1;
  pCond->endVersion = -1;
  pCond->skipRollup = true;
  pCond->notLoadData = false;
  pCond->cacheSttStatis = readHandle != NULL && readHandle->cacheSttStatis;

  for (int32_t i = 0; i < numOfCandidates; ++i) {
    SColIdPair* pColPair = taosArrayGet(colArray, i);
    QUERY_CHECK_NULL(pColPair, code, lino, _return, terrno);

    bool find = false;
    for (int32_t j = 0; j < pOrgCond->numOfCols; ++j) {
      if (pOrgCond->colList[j].colId == pColPair->vtbColId) {
        pCond->colList[numOfMappedCols].type = pOrgCond->colList[j].type;
        // For variable-length types (nchar/binary/varchar/varbinary), use the source table's bytes
        // to avoid tsdb reader doCopyColVal length check failure when source data is longer
        // than the virtual table's defined length.
        if (IS_VAR_DATA_TYPE(pOrgCond->colList[j].type) && pColPair->type.bytes > 0) {
          pCond->colList[numOfMappedCols].bytes = TMAX(pOrgCond->colList[j].bytes, pColPair->type.bytes);
        } else {
          pCond->colList[numOfMappedCols].bytes = pOrgCond->colList[j].bytes;
        }
        pCond->colList[numOfMappedCols].colId = pColPair->orgColId;
        pCond->colList[numOfMappedCols].pk = pOrgCond->colList[j].pk;
        pCond->pSlotList[numOfMappedCols] = numOfMappedCols;
        find = true;
        qDebug("%s mapped vtb colId:%d to org colId:%d, type:%d, bytes:%d", __func__, pColPair->vtbColId,
               pColPair->orgColId, pCond->colList[numOfMappedCols].type, pCond->colList[numOfMappedCols].bytes);
        break;
      }
    }

    if (!find) {
      if (pColPair->vtbColId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        // The primary timestamp is mandatory for a time-series reader; keep it even when the
        // plan-level column list was pruned. Type information comes from the parameter itself.
        // Both callers push the timestamp pair first, so this mapping always lands in slot 0.
        SColumnInfo* pCol = &pCond->colList[numOfMappedCols];
        pCol->type = TSDB_DATA_TYPE_TIMESTAMP;
        pCol->bytes = (int32_t)sizeof(int64_t);
        pCol->colId = pColPair->orgColId;
        pCol->pk = true;
        pCond->pSlotList[numOfMappedCols] = numOfMappedCols;
        numOfMappedCols += 1;
        continue;
      }

      // Not requested by this scan's own plan, so it does not need to be read. Failing here
      // used to mark the whole stream task as failed when scanAllCols pushed every mapped
      // column while the plan only referenced the primary timestamp.
      numOfSkippedCols += 1;
      continue;
    }

    numOfMappedCols += 1;
  }

  pCond->numOfCols = numOfMappedCols;
  if (numOfMappedCols <= 0) {
    // Nothing can be read for this origin table: keep failing instead of handing a
    // zero-column condition to the reader.
    code = TSDB_CODE_NOT_FOUND;
    lino = __LINE__;
    goto _return;
  }
  if (numOfSkippedCols > 0) {
    qDebug("%s read %d of %d mapped columns, %d not requested by the scan plan", __func__, numOfMappedCols,
           numOfCandidates, numOfSkippedCols);
  }

  if (pOrgCond->lastScanType >= LAST_SCAN_LAST_ONLY &&
      pOrgCond->lastScanType <= LAST_SCAN_LAST_ROW_ONLY &&
      pOrgCond->allowLastScanTail && pCond->order == TSDB_ORDER_DESC &&
      pCond->type == TIMEWINDOW_RANGE_CONTAINED) {
    bool hasDataCol = false;
    for (int32_t i = 0; i < pCond->numOfCols; ++i) {
      if (pCond->colList[i].colId != PRIMARYKEY_TIMESTAMP_COL_ID && !pCond->colList[i].pk) {
        hasDataCol = true;
        break;
      }
    }
    // LAST_ONLY/LAST_ROW_ONLY may not carry explicit input id lists. Every
    // requested physical column still has to map before tail pruning is safe.
    if (hasDataCol && vtableLastScanInputColsMapped(pOrgCond, pCond, colArray)) {
      SArray* pLastIds = NULL;
      SArray* pFilterIds = NULL;
      int32_t mapCode = mapVtableLastScanColIds(colArray, pCond, pOrgCond->pLastInputColIds, &pLastIds);
      if (TSDB_CODE_SUCCESS == mapCode) {
        mapCode = mapVtableLastScanColIds(colArray, pCond, pOrgCond->pFilterInputColIds, &pFilterIds);
      }
      if (TSDB_CODE_SUCCESS == mapCode) {
        pCond->lastScanType = pOrgCond->lastScanType;
        pCond->allowLastScanTail = true;
        pCond->pLastInputColIds = pLastIds;
        pCond->pFilterInputColIds = pFilterIds;
      } else {
        taosArrayDestroy(pLastIds);
        taosArrayDestroy(pFilterIds);
        if (TSDB_CODE_NOT_FOUND != mapCode) {
          code = mapCode;
          lino = __LINE__;
          goto _return;
        }
      }
    }
  }

  return code;
_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  clearLastScanColumns(pCond);
  pCond->lastScanType = LAST_SCAN_NONE;
  taosMemoryFreeClear(pCond->colList);
  taosMemoryFreeClear(pCond->pSlotList);
  pCond->numOfCols = 0;
  return code;
}

void cleanupQueryTableDataCond(SQueryTableDataCond* pCond) {
  clearLastScanColumns(pCond);
  taosMemoryFreeClear(pCond->colList);
  taosMemoryFreeClear(pCond->pSlotList);
}

int32_t convertFillType(int32_t mode) {
  int32_t type = TSDB_FILL_NONE;
  switch (mode) {
    case FILL_MODE_PREV:
      type = TSDB_FILL_PREV;
      break;
    case FILL_MODE_NONE:
      type = TSDB_FILL_NONE;
      break;
    case FILL_MODE_NULL:
      type = TSDB_FILL_NULL;
      break;
    case FILL_MODE_NULL_F:
      type = TSDB_FILL_NULL_F;
      break;
    case FILL_MODE_NEXT:
      type = TSDB_FILL_NEXT;
      break;
    case FILL_MODE_VALUE:
      type = TSDB_FILL_SET_VALUE;
      break;
    case FILL_MODE_VALUE_F:
      type = TSDB_FILL_SET_VALUE_F;
      break;
    case FILL_MODE_LINEAR:
      type = TSDB_FILL_LINEAR;
      break;
    case FILL_MODE_NEAR:
      type = TSDB_FILL_NEAR;
      break;
    default:
      type = TSDB_FILL_NONE;
  }

  return type;
}

void getInitialStartTimeWindow(SInterval* pInterval, TSKEY ts, STimeWindow* w, bool ascQuery) {
  if (ascQuery) {
    *w = getAlignQueryTimeWindow(pInterval, ts);
  } else {
    // the start position of the first time window in the endpoint that spreads beyond the queried last timestamp
    *w = getAlignQueryTimeWindow(pInterval, ts);

    int64_t key = w->skey;
    TSKEY   end = w->ekey;
    while (key < ts) {  // moving towards end
      int64_t next = taosTimeNextFromEnd(pInterval, key, end, TSDB_ORDER_ASC);
      if (next <= key) {  // the time addition overflowed; the window can no longer advance
        break;
      }
      key = next;
      // The aligned end belongs only to the first probe.
      end = TSKEY_MIN;
      if (key > ts) {
        break;
      }

      w->skey = key;
    }
    w->ekey = taosTimeGetIntervalEnd(w->skey, pInterval);
  }
}

static STimeWindow doCalculateTimeWindow(int64_t ts, SInterval* pInterval) {
  STimeWindow w = {0};

  w.skey = taosTimeTruncate(ts, pInterval);
  w.ekey = taosTimeGetIntervalEnd(w.skey, pInterval);
  return w;
}

STimeWindow getFirstQualifiedTimeWindow(int64_t ts, STimeWindow* pWindow, SInterval* pInterval, int32_t order) {
  STimeWindow win = *pWindow;
  STimeWindow save = win;
  while (win.skey <= ts && win.ekey >= ts) {
    save = win;
    // get previous time window
    getNextTimeWindow(pInterval, &win, order == TSDB_ORDER_DESC ? TSDB_ORDER_ASC : TSDB_ORDER_DESC);
    if (win.skey == save.skey) {  // time addition overflowed: no further window exists
      break;
    }
  }

  return save;
}

// get the correct time window according to the handled timestamp
// todo refactor
STimeWindow getActiveTimeWindow(SDiskbasedBuf* pBuf, SResultRowInfo* pResultRowInfo, int64_t ts, SInterval* pInterval,
                                int32_t order) {
  STimeWindow w = {0};
  if (pResultRowInfo->cur.pageId == -1) {  // the first window, from the previous stored value
    getInitialStartTimeWindow(pInterval, ts, &w, (order != TSDB_ORDER_DESC));
    return w;
  }

  SResultRow* pRow = getResultRowByPos(pBuf, &pResultRowInfo->cur, false);
  if (pRow) {
    TAOS_SET_OBJ_ALIGNED(&w, pRow->win);
  }

  // in case of typical time window, we can calculate time window directly.
  if (w.skey > ts || w.ekey < ts) {
    w = doCalculateTimeWindow(ts, pInterval);
  }

  if (pInterval->interval != pInterval->sliding) {
    // it is an sliding window query, in which sliding value is not equalled to
    // interval value, and we need to find the first qualified time window.
    w = getFirstQualifiedTimeWindow(ts, &w, pInterval, order);
  }

  return w;
}

void getNextTimeWindow(const SInterval* pInterval, STimeWindow* tw, int32_t order) {
  tw->skey = taosTimeNextFromEnd(pInterval, tw->skey, tw->ekey, order);
  tw->ekey = taosTimeGetIntervalEnd(tw->skey, pInterval);
}

bool hasLimitOffsetInfo(SLimitInfo* pLimitInfo) {
  return (pLimitInfo->limit.limit != -1 || pLimitInfo->limit.offset != -1 || pLimitInfo->slimit.limit != -1 ||
          pLimitInfo->slimit.offset != -1);
}

bool hasSlimitOffsetInfo(SLimitInfo* pLimitInfo) {
  return (pLimitInfo->slimit.limit != -1 || pLimitInfo->slimit.offset != -1);
}

void initLimitInfo(const SNode* pLimit, const SNode* pSLimit, SLimitInfo* pLimitInfo) {
  SLimit limit = {.limit = getLimit(pLimit), .offset = getOffset(pLimit)};
  SLimit slimit = {.limit = getLimit(pSLimit), .offset = getOffset(pSLimit)};

  pLimitInfo->limit = limit;
  pLimitInfo->slimit = slimit;
  pLimitInfo->remainOffset = limit.offset;
  pLimitInfo->remainGroupOffset = slimit.offset;
  pLimitInfo->numOfOutputRows = 0;
  pLimitInfo->numOfOutputGroups = 0;
  pLimitInfo->currentGroupId = 0;
}

void resetLimitInfoForNextGroup(SLimitInfo* pLimitInfo) {
  pLimitInfo->numOfOutputRows = 0;
  pLimitInfo->remainOffset = pLimitInfo->limit.offset;
}

int32_t tableListGetSize(const STableListInfo* pTableList, int32_t* pRes) {
  if (pTableList->groupOffset == NULL && taosArrayGetSize(pTableList->pTableList) != taosHashGetSize(pTableList->map)) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR));
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  (*pRes) = taosArrayGetSize(pTableList->pTableList);
  return TSDB_CODE_SUCCESS;
}

uint64_t tableListGetSuid(const STableListInfo* pTableList) { return pTableList->idInfo.suid; }

STableKeyInfo* tableListGetInfo(const STableListInfo* pTableList, int32_t index) {
  if (taosArrayGetSize(pTableList->pTableList) == 0) {
    return NULL;
  }

  return taosArrayGet(pTableList->pTableList, index);
}

int32_t tableListFind(const STableListInfo* pTableList, uint64_t uid, int32_t startIndex) {
  int32_t numOfTables = taosArrayGetSize(pTableList->pTableList);
  if (startIndex >= numOfTables) {
    return -1;
  }

  for (int32_t i = startIndex; i < numOfTables; ++i) {
    STableKeyInfo* p = taosArrayGet(pTableList->pTableList, i);
    if (!p) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return -1;
    }
    if (p->uid == uid) {
      return i;
    }
  }
  return -1;
}

int32_t tableListPutTbname(STableListInfo* pTableList, uint64_t uid, const char* pTbname) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pTableList == NULL || pTbname == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pTableList->pTbnameMap == NULL) {
    pTableList->pTbnameMap =
        taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
    if (pTableList->pTbnameMap == NULL) {
      code = terrno;
      qError("failed to create table name cache for uid:%" PRIu64 " since %s", uid, tstrerror(code));
      return code;
    }
  }

  code = taosHashPut(pTableList->pTbnameMap, &uid, sizeof(uid), pTbname, strlen(pTbname) + 1);
  if (code == TSDB_CODE_DUP_KEY) {
    const char* pCachedName = taosHashGet(pTableList->pTbnameMap, &uid, sizeof(uid));
    // Multi-group stream scans can resolve the same child table more than once.
    if (pCachedName != NULL && strcmp(pCachedName, pTbname) == 0) {
      return TSDB_CODE_SUCCESS;
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to cache table name:%s for uid:%" PRIu64 " since %s", pTbname, uid, tstrerror(code));
  }
  return code;
}

const char* tableListGetTbname(const STableListInfo* pTableList, uint64_t uid) {
  if (pTableList == NULL || pTableList->pTbnameMap == NULL) {
    return NULL;
  }
  return taosHashGet(pTableList->pTbnameMap, &uid, sizeof(uid));
}

void tableListGetSourceTableInfo(const STableListInfo* pTableList, uint64_t* psuid, uint64_t* uid, int32_t* type) {
  *psuid = pTableList->idInfo.suid;
  *uid = pTableList->idInfo.uid;
  *type = pTableList->idInfo.tableType;
}

int32_t tableListGetTableGroupId(const STableListInfo* pTableList, uint64_t tableUid, uint64_t* gid, uint64_t* baseGid) {
  int32_t* slot = taosHashGet(pTableList->map, &tableUid, sizeof(tableUid));
  if (slot == NULL) {
    qDebug("table:%" PRIu64 " not found in table list", tableUid);
    return TSDB_CODE_PAR_TABLE_NOT_EXIST;
  }

  STableKeyInfo* pKeyInfo = taosArrayGet(pTableList->pTableList, *slot);
  if (pKeyInfo == NULL) {
    qDebug("table:%" PRIu64 " not found in table list", tableUid);
    return TSDB_CODE_PAR_TABLE_NOT_EXIST;
  }

  *gid = pKeyInfo->groupId;
  *baseGid = pKeyInfo->baseGId;
  
  return 0;
}

// TODO handle the group offset info, fix it, the rule of group output will be broken by this function
// int32_t tableListRemoveTableInfo(STableListInfo* pTableList, uint64_t uid) {
//   int32_t code = TSDB_CODE_SUCCESS;
//   int32_t lino = 0;

//   int32_t* slot = taosHashGet(pTableList->map, &uid, sizeof(uid));
//   if (slot == NULL) {
//     qDebug("table:%" PRIu64 " not found in table list", uid);
//     return 0;
//   }

//   taosArrayRemove(pTableList->pTableList, *slot);
//   code = taosHashRemove(pTableList->map, &uid, sizeof(uid));

//   _end:
//   if (code != TSDB_CODE_SUCCESS) {
//     qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
//   } else {
//     qDebug("uid:%" PRIu64 ", remove from table list", uid);
//   }

//   return code;
// }

int32_t tableListAddTableInfo(STableListInfo* pTableList, uint64_t uid, uint64_t gid) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t slot = -1;
  if (pTableList->map == NULL) {
    pTableList->map = taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    QUERY_CHECK_NULL(pTableList->map, code, lino, _end, terrno);
  }

  STableKeyInfo keyInfo = {.uid = uid, .groupId = gid};
  void*         p = taosHashGet(pTableList->map, &uid, sizeof(uid));
  if (p != NULL) {
    qInfo("table:%" PRId64 " already in tableIdList, ignore it", uid);
    goto _end;
  }

  void* tmp = taosArrayPush(pTableList->pTableList, &keyInfo);
  QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);

  slot = (int32_t)taosArrayGetSize(pTableList->pTableList) - 1;
  code = taosHashPut(pTableList->map, &uid, sizeof(uid), &slot, sizeof(slot));
  if (code != TSDB_CODE_SUCCESS) {
    // we have checked the existence of uid in hash map above
    QUERY_CHECK_CONDITION((code != TSDB_CODE_DUP_KEY), code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    taosArrayPopTailBatch(pTableList->pTableList, 1);  // let's pop the last element in the array list
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  } else if (slot >= 0) {
    qDebug("uid:%" PRIu64 ", groupId:%" PRIu64 " added into table list, slot:%d, total:%d", uid, gid, slot, slot + 1);
  }

  return code;
}

int32_t qCreateQueryTableListFromLegacy(const STableListInfo* pLegacy, SQueryTableList** ppList) {
  if (pLegacy == NULL || ppList == NULL || pLegacy->pTableList == NULL) {
    qError("%s invalid parameter, legacy:%p, output:%p", __func__, pLegacy, ppList);
    return TSDB_CODE_INVALID_PARA;
  }

  SQueryTableList* pList = taosMemoryCalloc(1, sizeof(*pList));
  if (pList == NULL) {
    qError("%s failed to allocate table-list snapshot, code:%s", __func__, tstrerror(terrno));
    return terrno;
  }
  pList->refCount = 1;
  int64_t snapshotVersion = atomic_add_fetch_64(&gQueryTableListSnapshotVersion, 1);
  if (snapshotVersion <= 0) {
    qError("%s table-list snapshot version overflow", __func__);
    taosMemoryFree(pList);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  pList->version = (uint64_t)snapshotVersion;
  pList->catalogEpoch = (uint64_t)snapshotVersion;
  pList->idInfo = pLegacy->idInfo;
  pList->oneTableForEachGroup = pLegacy->oneTableForEachGroup;
  pList->numOfGroups = pLegacy->numOfOuputGroups;
  pList->pTableList = taosArrayDup(pLegacy->pTableList, NULL);
  if (pList->pTableList == NULL) {
    qError("%s failed to clone table list, code:%s", __func__, tstrerror(terrno));
    qReleaseQueryTableList(pList);
    return terrno;
  }
  if (pLegacy->groupOffset != NULL && pLegacy->numOfOuputGroups > 0) {
    size_t bytes = sizeof(int32_t) * (size_t)pLegacy->numOfOuputGroups;
    pList->pGroupOffset = taosMemoryMalloc(bytes);
    if (pList->pGroupOffset == NULL) {
      qError("%s failed to clone group offsets, code:%s", __func__, tstrerror(terrno));
      qReleaseQueryTableList(pList);
      return terrno;
    }
    memcpy(pList->pGroupOffset, pLegacy->groupOffset, bytes);
  }
  pList->pTableMap = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
  if (pList->pTableMap == NULL) {
    qError("%s failed to create table map, code:%s", __func__, tstrerror(terrno));
    qReleaseQueryTableList(pList);
    return terrno;
  }
  pList->pGroupIdMap = taosHashInit(TMAX(pList->numOfGroups, 1),
                                    taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false, HASH_ENTRY_LOCK);
  if (pList->pGroupIdMap == NULL) {
    qError("%s failed to create group map, code:%s", __func__, tstrerror(terrno));
    qReleaseQueryTableList(pList);
    return terrno;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pList->pTableList); ++i) {
    STableKeyInfo* pKey = taosArrayGet(pList->pTableList, i);
    if (pKey == NULL || taosHashPut(pList->pTableMap, &pKey->uid, sizeof(pKey->uid), &i, sizeof(i)) != TSDB_CODE_SUCCESS) {
      qError("%s failed to build table map at index:%d", __func__, i);
      qReleaseQueryTableList(pList);
      return terrno;
    }
    if (taosHashGet(pList->pGroupIdMap, &pKey->groupId, sizeof(pKey->groupId)) == NULL &&
        taosHashPut(pList->pGroupIdMap, &pKey->groupId, sizeof(pKey->groupId), &i, sizeof(i)) != TSDB_CODE_SUCCESS) {
      qError("%s failed to build group map at index:%d", __func__, i);
      qReleaseQueryTableList(pList);
      return terrno;
    }
  }
  *ppList = pList;
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateQueryTableListSlice(const SQueryTableList* pList, int32_t tableBegin, int32_t tableEnd,
                                   int32_t groupBegin, int32_t groupEnd, SQueryTableListSlice* pSlice) {
  if (pList == NULL || pSlice == NULL || tableBegin < 0 || tableEnd < tableBegin ||
      tableEnd > taosArrayGetSize(pList->pTableList) || groupBegin < 0 || groupEnd < groupBegin ||
      groupEnd > pList->numOfGroups) {
    qError("%s invalid slice, list:%p, table:[%d,%d), group:[%d,%d)", __func__, pList, tableBegin, tableEnd,
           groupBegin, groupEnd);
    return TSDB_CODE_INVALID_PARA;
  }
  pSlice->pList = (SQueryTableList*)pList;
  pSlice->tableBegin = tableBegin;
  pSlice->tableEnd = tableEnd;
  pSlice->groupBegin = groupBegin;
  pSlice->groupEnd = groupEnd;
  qAcquireQueryTableList(pSlice->pList);
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateScanTableListSliceMap(SQueryTableList* pList, int64_t scanNodeId, const SParaRange* pRange,
                                     SHashObj** ppSlices) {
  if (pList == NULL || pRange == NULL || ppSlices == NULL) {
    qError("%s invalid parameter, list:%p, range:%p, output:%p", __func__, pList, pRange, ppSlices);
    return TSDB_CODE_INVALID_PARA;
  }
  if ((pRange->type == PARA_EXEC_TABLE || pRange->type == PARA_EXEC_GROUP) &&
      pRange->tableListVersion != pList->version) {
    qError("%s table-list version mismatch, range:%" PRIu64 ", snapshot:%" PRIu64, __func__,
           pRange->tableListVersion, pList->version);
    return TSDB_CODE_CTG_VG_META_MISMATCH;
  }

  int32_t tableCount = (int32_t)taosArrayGetSize(pList->pTableList);
  int32_t code = qValidateParaRange(pRange, tableCount, pList->numOfGroups);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SScanTableListSlice scanSlice = {.scanNodeId = scanNodeId};
  int32_t tableBegin = 0;
  int32_t tableEnd = tableCount;
  int32_t groupBegin = 0;
  int32_t groupEnd = pList->numOfGroups;
  if (pRange->type == PARA_EXEC_TABLE) {
    tableBegin = pRange->range.ordinal.begin;
    tableEnd = pRange->range.ordinal.end;
    if (pList->pGroupOffset != NULL && tableBegin != tableEnd && (tableBegin != 0 || tableEnd != tableCount)) {
      qError("%s table range splits immutable output groups, tables:[%d,%d), total:%d", __func__, tableBegin,
             tableEnd, tableCount);
      return TSDB_CODE_INVALID_PARA;
    }
  } else if (pRange->type == PARA_EXEC_GROUP) {
    groupBegin = pRange->range.ordinal.begin;
    groupEnd = pRange->range.ordinal.end;
    if (pList->pGroupOffset == NULL) {
      qError("%s group range requires immutable group offsets, groups:[%d,%d)", __func__, groupBegin, groupEnd);
      return TSDB_CODE_INVALID_PARA;
    }
    if (groupBegin == groupEnd) {
      tableBegin = groupBegin == pList->numOfGroups ? tableCount : pList->pGroupOffset[groupBegin];
      tableEnd = tableBegin;
    } else {
      tableBegin = pList->pGroupOffset[groupBegin];
      tableEnd = groupEnd == pList->numOfGroups ? tableCount : pList->pGroupOffset[groupEnd];
    }
  } else {
    qError("%s unsupported scan input type:%d", __func__, pRange->type);
    return TSDB_CODE_INVALID_PARA;
  }

  code = qCreateQueryTableListSlice(pList, tableBegin, tableEnd, groupBegin, groupEnd, &scanSlice.slice);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SHashObj* pSlices = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
  if (pSlices == NULL) {
    qReleaseQueryTableList(scanSlice.slice.pList);
    return terrno;
  }
  code = taosHashPut(pSlices, &scanNodeId, sizeof(scanNodeId), &scanSlice, sizeof(scanSlice));
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseQueryTableList(scanSlice.slice.pList);
    taosHashCleanup(pSlices);
    return code;
  }

  *ppSlices = pSlices;
  return TSDB_CODE_SUCCESS;
}

int32_t qGetQueryTableListSnapshotInfo(const SQueryTableList* pList, uint64_t* pCatalogEpoch,
                                       uint64_t* pTableListVersion) {
  if (pList == NULL || pCatalogEpoch == NULL || pTableListVersion == NULL || pList->catalogEpoch == 0 ||
      pList->version == 0) {
    qError("%s invalid snapshot, list:%p, epoch:%p, version:%p", __func__, pList, pCatalogEpoch,
           pTableListVersion);
    return TSDB_CODE_INVALID_PARA;
  }
  *pCatalogEpoch = pList->catalogEpoch;
  *pTableListVersion = pList->version;
  return TSDB_CODE_SUCCESS;
}

void qDestroyScanTableListSliceMap(SHashObj* pSlices) {
  if (pSlices == NULL) {
    return;
  }

  void* iter = taosHashIterate(pSlices, NULL);
  while (iter != NULL) {
    SScanTableListSlice* pSlice = iter;
    if (pSlice->slice.pList != NULL) {
      qReleaseQueryTableList(pSlice->slice.pList);
      pSlice->slice.pList = NULL;
    }
    iter = taosHashIterate(pSlices, iter);
  }
  taosHashCleanup(pSlices);
}

static int32_t qResetScanRuntimeRemainGroups(STableListInfo* pTableList) {
  if (NULL == pTableList || NULL == pTableList->pTableList) {
    qError("%s invalid table list:%p", __func__, pTableList);
    return TSDB_CODE_INVALID_PARA;
  }

  if (NULL != pTableList->groupOffset || 0 == taosArrayGetSize(pTableList->pTableList)) {
    taosHashCleanup(pTableList->remainGroups);
    pTableList->remainGroups = NULL;
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == pTableList->remainGroups) {
    int32_t capacity = TMAX(1, TMIN(pTableList->numOfOuputGroups,
                                    (int32_t)taosArrayGetSize(pTableList->pTableList)));
    pTableList->remainGroups = taosHashInit(capacity, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false,
                                            HASH_NO_LOCK);
    if (NULL == pTableList->remainGroups) {
      qError("%s failed to create remaining-group map, code:%s", __func__, tstrerror(terrno));
      return terrno;
    }
  } else {
    taosHashClear(pTableList->remainGroups);
  }

  /*
   * A plain table list gives every table the same groupId (0 unless a grouped
   * scan assigned one). Detecting that common case first turns the per-executor
   * 125k-table hash rebuild into a single entry, without changing the map for
   * real grouped slices.
   */
  int32_t tableCount = (int32_t)taosArrayGetSize(pTableList->pTableList);
  STableKeyInfo* first = tableCount > 0 ? (STableKeyInfo*)taosArrayGet(pTableList->pTableList, 0) : NULL;
  if (first == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  bool singleGroup = true;
  for (int32_t i = 1; i < tableCount; ++i) {
    STableKeyInfo* pKey = (STableKeyInfo*)taosArrayGet(pTableList->pTableList, i);
    if (pKey == NULL) {
      qError("%s invalid table key at index:%d", __func__, i);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (pKey->groupId != first->groupId) {
      singleGroup = false;
      break;
    }
  }
  if (singleGroup) {
    int32_t code = taosHashPut(pTableList->remainGroups, &first->groupId, sizeof(first->groupId), &first->uid,
                               sizeof(first->uid));
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed to record remaining group:%" PRIu64 ", code:%s", __func__, first->groupId,
             tstrerror(code));
    }
    return code;
  }
  for (int32_t i = 0; i < tableCount; ++i) {
    STableKeyInfo* pKey = taosArrayGet(pTableList->pTableList, i);
    if (NULL == pKey) {
      qError("%s invalid table key at index:%d", __func__, i);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int32_t code = taosHashPut(pTableList->remainGroups, &pKey->groupId, sizeof(pKey->groupId), &pKey->uid,
                               sizeof(pKey->uid));
    if (TSDB_CODE_DUP_KEY == code) {
      continue;
    }
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to record remaining group:%" PRIu64 ", code:%s", __func__, pKey->groupId,
             tstrerror(code));
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateTableListInfoFromQuerySlice(const SQueryTableListSlice* pSlice, STableListInfo** ppTableList) {
  if (pSlice == NULL || pSlice->pList == NULL || ppTableList == NULL || pSlice->tableBegin < 0 ||
      pSlice->tableEnd < pSlice->tableBegin || pSlice->tableEnd > taosArrayGetSize(pSlice->pList->pTableList) ||
      pSlice->groupBegin < 0 || pSlice->groupEnd < pSlice->groupBegin || pSlice->groupEnd > pSlice->pList->numOfGroups) {
    qError("%s invalid parameter, slice:%p, list:%p, output:%p", __func__, pSlice,
           pSlice == NULL ? NULL : pSlice->pList, ppTableList);
    return TSDB_CODE_INVALID_PARA;
  }

  STableListInfo* pTableList = tableListCreate();
  if (pTableList == NULL) {
    return terrno;
  }
  pTableList->idInfo = pSlice->pList->idInfo;
  pTableList->oneTableForEachGroup = pSlice->pList->oneTableForEachGroup;
  taosArrayClear(pTableList->pTableList);
  taosHashClear(pTableList->map);

  /*
   * A full-range slice shares the snapshot's immutable uid map instead of rebuilding it:
   * every parallel scan task of a vgroup materializes the same full table list, and the
   * per-task rebuild costs O(tables) (tens of ms for a large stable) per execution slice.
   * Partial slices keep their own map because the slots are slice-relative.
   */
  int32_t tableCount = pSlice->tableEnd - pSlice->tableBegin;
  bool    fullRange = tableCount == taosArrayGetSize(pSlice->pList->pTableList) && pSlice->tableBegin == 0;
  if (fullRange && pSlice->pList->pTableMap != NULL &&
      taosHashGetSize(pSlice->pList->pTableMap) == tableCount) {
    taosHashCleanup(pTableList->map);
    pTableList->map = pSlice->pList->pTableMap;
    pTableList->sharedMap = true;
    if (fullRange && tableCount > 0) {
      void* data = taosArrayGet(pSlice->pList->pTableList, 0);
      if (data == NULL || taosArrayAddBatch(pTableList->pTableList, data, tableCount) == NULL) {
        tableListDestroy(pTableList);
        return data == NULL ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : terrno;
      }
    } else {
      for (int32_t i = pSlice->tableBegin; i < pSlice->tableEnd; ++i) {
        STableKeyInfo* pKey = taosArrayGet(pSlice->pList->pTableList, i);
        if (pKey == NULL || taosArrayPush(pTableList->pTableList, pKey) == NULL) {
          tableListDestroy(pTableList);
          return pKey == NULL ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : terrno;
        }
      }
    }
  } else {
    for (int32_t i = pSlice->tableBegin; i < pSlice->tableEnd; ++i) {
      STableKeyInfo* pKey = taosArrayGet(pSlice->pList->pTableList, i);
      if (pKey == NULL || taosArrayPush(pTableList->pTableList, pKey) == NULL) {
        tableListDestroy(pTableList);
        return pKey == NULL ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : terrno;
      }
      int32_t slot = i - pSlice->tableBegin;
      int32_t code = taosHashPut(pTableList->map, &pKey->uid, sizeof(pKey->uid), &slot, sizeof(slot));
      if (code != TSDB_CODE_SUCCESS) {
        tableListDestroy(pTableList);
        return code;
      }
    }
  }

  if (tableCount == 0) {
    pTableList->numOfOuputGroups = 0;
  } else if (pSlice->pList->pGroupOffset != NULL && pSlice->groupEnd > pSlice->groupBegin) {
    int32_t expectedTableBegin = pSlice->pList->pGroupOffset[pSlice->groupBegin];
    int32_t expectedTableEnd = pSlice->groupEnd == pSlice->pList->numOfGroups
                                   ? taosArrayGetSize(pSlice->pList->pTableList)
                                   : pSlice->pList->pGroupOffset[pSlice->groupEnd];
    if (pSlice->tableBegin != expectedTableBegin || pSlice->tableEnd != expectedTableEnd) {
      qError("%s slice cuts immutable output groups, tables:[%d,%d), groups:[%d,%d)", __func__,
             pSlice->tableBegin, pSlice->tableEnd, pSlice->groupBegin, pSlice->groupEnd);
      tableListDestroy(pTableList);
      return TSDB_CODE_INVALID_PARA;
    }
    int32_t groupCount = pSlice->groupEnd - pSlice->groupBegin;
    pTableList->groupOffset = taosMemoryCalloc(groupCount, sizeof(int32_t));
    if (pTableList->groupOffset == NULL) {
      tableListDestroy(pTableList);
      return terrno;
    }
    for (int32_t i = 0; i < groupCount; ++i) {
      pTableList->groupOffset[i] = pSlice->pList->pGroupOffset[pSlice->groupBegin + i] - pSlice->tableBegin;
    }
    pTableList->numOfOuputGroups = groupCount;
  } else {
    pTableList->numOfOuputGroups = 1;
  }

  int32_t code = qResetScanRuntimeRemainGroups(pTableList);
  if (TSDB_CODE_SUCCESS != code) {
    tableListDestroy(pTableList);
    return code;
  }

  *ppTableList = pTableList;
  return TSDB_CODE_SUCCESS;
}

int32_t qCreateScanTableRuntime(const SQueryTableListSlice* pSlice, SScanTableRuntime** ppRuntime) {
  if (NULL == pSlice || NULL == pSlice->pList || NULL == ppRuntime) {
    qError("%s invalid parameter, slice:%p, list:%p, output:%p", __func__, pSlice,
           NULL == pSlice ? NULL : pSlice->pList, ppRuntime);
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SScanTableRuntime* pRuntime = taosMemoryCalloc(1, sizeof(*pRuntime));
  if (NULL == pRuntime) {
    return terrno;
  }

  pRuntime->slice = *pSlice;
  qAcquireQueryTableList(pRuntime->slice.pList);
  code = qCreateTableListInfoFromQuerySlice(&pRuntime->slice, &pRuntime->pLegacy);
  if (TSDB_CODE_SUCCESS != code) {
    qDestroyScanTableRuntime(pRuntime);
    return code;
  }

  *ppRuntime = pRuntime;
  return TSDB_CODE_SUCCESS;
}

int32_t qResetScanTableRuntime(SScanTableRuntime* pRuntime) {
  if (NULL == pRuntime || NULL == pRuntime->slice.pList || NULL == pRuntime->pLegacy) {
    qError("%s invalid runtime:%p", __func__, pRuntime);
    return TSDB_CODE_INVALID_PARA;
  }
  return qResetScanRuntimeRemainGroups(pRuntime->pLegacy);
}

void qDestroyScanTableRuntime(SScanTableRuntime* pRuntime) {
  if (NULL == pRuntime) {
    return;
  }
  tableListDestroy(pRuntime->pLegacy);
  pRuntime->pLegacy = NULL;
  qReleaseQueryTableList(pRuntime->slice.pList);
  pRuntime->slice.pList = NULL;
  taosMemoryFree(pRuntime);
}

int32_t qValidateParaRange(const SParaRange* pRange, int32_t tableCount, int32_t groupCount) {
  if (pRange == NULL || tableCount < 0 || groupCount < 0) {
    qError("%s invalid parameter, range:%p, tables:%d, groups:%d", __func__, pRange, tableCount, groupCount);
    return TSDB_CODE_INVALID_PARA;
  }
  switch (pRange->type) {
    case PARA_EXEC_TABLE:
      if (pRange->tableListVersion == 0 || pRange->range.ordinal.begin < 0 ||
          pRange->range.ordinal.end < pRange->range.ordinal.begin || pRange->range.ordinal.end > tableCount) {
        qError("%s invalid table range [%d,%d), count:%d, version:%" PRIu64, __func__,
               pRange->range.ordinal.begin, pRange->range.ordinal.end, tableCount, pRange->tableListVersion);
        return TSDB_CODE_INVALID_PARA;
      }
      return TSDB_CODE_SUCCESS;
    case PARA_EXEC_GROUP:
      if (pRange->tableListVersion == 0 || pRange->range.ordinal.begin < 0 ||
          pRange->range.ordinal.end < pRange->range.ordinal.begin || pRange->range.ordinal.end > groupCount) {
        qError("%s invalid group range [%d,%d), count:%d, version:%" PRIu64, __func__,
               pRange->range.ordinal.begin, pRange->range.ordinal.end, groupCount, pRange->tableListVersion);
        return TSDB_CODE_INVALID_PARA;
      }
      return TSDB_CODE_SUCCESS;
    case PARA_EXEC_TIME_RANGE:
      if (pRange->tableListVersion != 0 || pRange->range.timeRange.begin >= pRange->range.timeRange.endExclusive) {
        qError("%s invalid time range [%" PRId64 ",%" PRId64 "), version:%" PRIu64, __func__,
               pRange->range.timeRange.begin, pRange->range.timeRange.endExclusive, pRange->tableListVersion);
        return TSDB_CODE_INVALID_PARA;
      }
      return TSDB_CODE_SUCCESS;
    default:
      qError("%s unsupported input type:%d", __func__, pRange->type);
      return TSDB_CODE_INVALID_PARA;
  }
}

void qAcquireQueryTableList(SQueryTableList* pList) {
  if (pList == NULL) {
    qError("%s received NULL list", __func__);
    return;
  }
  int32_t refCount = atomic_add_fetch_32(&pList->refCount, 1);
  if (refCount <= 1) {
    qError("%s invalid reference count:%d", __func__, refCount);
  }
}

void qReleaseQueryTableList(SQueryTableList* pList) {
  if (pList == NULL) {
    qError("%s received NULL list", __func__);
    return;
  }
  int32_t refCount = atomic_sub_fetch_32(&pList->refCount, 1);
  if (refCount > 0) {
    return;
  }
  if (refCount < 0) {
    qError("%s invalid reference count:%d", __func__, refCount);
    return;
  }
  taosArrayDestroy(pList->pTableList);
  taosHashCleanup(pList->pTableMap);
  taosHashCleanup(pList->pGroupIdMap);
  taosMemoryFreeClear(pList->pGroupOffset);
  taosMemoryFree(pList);
}

int32_t tableListGetGroupList(const STableListInfo* pTableList, int32_t ordinalGroupIndex, STableKeyInfo** pKeyInfo,
                              int32_t* size) {
  int32_t totalGroups = tableListGetOutputGroups(pTableList);
  int32_t numOfTables = 0;
  int32_t code = tableListGetSize(pTableList, &numOfTables);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    return code;
  }

  if (ordinalGroupIndex < 0 || ordinalGroupIndex >= totalGroups) {
    return TSDB_CODE_INVALID_PARA;
  }

  // here handle two special cases:
  // 1. only one group exists, and 2. one table exists for each group.
  if (totalGroups == 1) {
    *size = numOfTables;
    *pKeyInfo = (*size == 0) ? NULL : taosArrayGet(pTableList->pTableList, 0);
    return TSDB_CODE_SUCCESS;
  } else if (totalGroups == numOfTables) {
    *size = 1;
    *pKeyInfo = taosArrayGet(pTableList->pTableList, ordinalGroupIndex);
    return TSDB_CODE_SUCCESS;
  }

  int32_t offset = pTableList->groupOffset[ordinalGroupIndex];
  if (ordinalGroupIndex < totalGroups - 1) {
    *size = pTableList->groupOffset[ordinalGroupIndex + 1] - offset;
  } else {
    *size = numOfTables - offset;
  }

  *pKeyInfo = taosArrayGet(pTableList->pTableList, offset);
  return TSDB_CODE_SUCCESS;
}

int32_t tableListGetOutputGroups(const STableListInfo* pTableList) { return pTableList->numOfOuputGroups; }

bool oneTableForEachGroup(const STableListInfo* pTableList) { return pTableList->oneTableForEachGroup; }

STableListInfo* tableListCreate() {
  STableListInfo* pListInfo = taosMemoryCalloc(1, sizeof(STableListInfo));
  if (pListInfo == NULL) {
    return NULL;
  }

  pListInfo->remainGroups = NULL;
  pListInfo->pTableList = taosArrayInit(4, sizeof(STableKeyInfo));
  if (pListInfo->pTableList == NULL) {
    goto _error;
  }

  pListInfo->map = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
  if (pListInfo->map == NULL) {
    goto _error;
  }

  pListInfo->numOfOuputGroups = 1;
  return pListInfo;

_error:
  tableListDestroy(pListInfo);
  return NULL;
}

// Release the reusable scalar group state that is rebuilt as one unit: the
// materialized group data, the per-table row map that indexes it and, unless
// the caller keeps the slot mappings derived from the plan, the slot map. Every
// released member is set to NULL so a later build can rebuild from scratch.
static void resetGroupData(STableListInfo* pTableListInfo, bool keepSlots) {
  taosHashCleanup(pTableListInfo->pGroupDataRows);
  pTableListInfo->pGroupDataRows = NULL;
  if (!keepSlots) {
    taosHashCleanup(pTableListInfo->pGroupDataSlots);
    pTableListInfo->pGroupDataSlots = NULL;
  }
  taosArrayDestroyP(pTableListInfo->pGroupData, releaseColInfoData);
  pTableListInfo->pGroupData = NULL;
}

void tableListDestroy(STableListInfo* pTableListInfo) {
  if (pTableListInfo == NULL) {
    return;
  }

  taosArrayDestroy(pTableListInfo->pTableList);
  resetGroupData(pTableListInfo, false);
  clearEmptyTagGroups(pTableListInfo);
  taosMemoryFreeClear(pTableListInfo->groupOffset);

  if (!pTableListInfo->sharedMap) {
    taosHashCleanup(pTableListInfo->map);
  }
  taosHashCleanup(pTableListInfo->pTbnameMap);
  taosHashCleanup(pTableListInfo->remainGroups);
  pTableListInfo->pTableList = NULL;
  pTableListInfo->map = NULL;
  pTableListInfo->pTbnameMap = NULL;
  taosMemoryFree(pTableListInfo);
}

void tableListClear(STableListInfo* pTableListInfo) {
  if (pTableListInfo == NULL) {
    return;
  }

  taosArrayClear(pTableListInfo->pTableList);
  resetGroupData(pTableListInfo, false);
  clearEmptyTagGroups(pTableListInfo);
  if (!pTableListInfo->sharedMap) {
    taosHashClear(pTableListInfo->map);
  }
  taosHashClear(pTableListInfo->pTbnameMap);
  taosHashClear(pTableListInfo->remainGroups);
  taosMemoryFreeClear(pTableListInfo->groupOffset);
  pTableListInfo->numOfOuputGroups = 1;
  pTableListInfo->oneTableForEachGroup = false;
}

static int32_t orderbyGroupIdComparFn(const void* p1, const void* p2) {
  STableKeyInfo* pInfo1 = (STableKeyInfo*)p1;
  STableKeyInfo* pInfo2 = (STableKeyInfo*)p2;

  if (pInfo1->groupId == pInfo2->groupId) {
    return 0;
  } else {
    return pInfo1->groupId < pInfo2->groupId ? -1 : 1;
  }
}

static int32_t orderbyStreamGroupIdComparFn(const void* p1, const void* p2) {
  const STableKeyInfo* pInfo1 = p1;
  const STableKeyInfo* pInfo2 = p2;

  if (pInfo1->baseGId != pInfo2->baseGId) {
    return pInfo1->baseGId < pInfo2->baseGId ? -1 : 1;
  }
  if (pInfo1->groupId != pInfo2->groupId) {
    return pInfo1->groupId < pInfo2->groupId ? -1 : 1;
  }
  if (pInfo1->uid == pInfo2->uid) {
    return 0;
  }
  return pInfo1->uid < pInfo2->uid ? -1 : 1;
}

static int32_t streamGroupSortHashPut(SHashObj* pMap, const STableKeyInfo* pInfo, int32_t index) {
#if defined(BUILD_TEST)
  if (g_execUtilTestStreamGroupSortPutsBeforeFailure == 0) {
    g_execUtilTestStreamGroupSortPutsBeforeFailure = -1;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (g_execUtilTestStreamGroupSortPutsBeforeFailure > 0) --g_execUtilTestStreamGroupSortPutsBeforeFailure;
#endif
  return taosHashPut(pMap, &pInfo->uid, sizeof(pInfo->uid), &index, sizeof(index));
}

static int32_t sortStreamTableGroups(STableListInfo* pTableListInfo) {
  int32_t numOfTables = taosArrayGetSize(pTableListInfo->pTableList);
  if (numOfTables == 0) {
    pTableListInfo->numOfOuputGroups = 0;
    return TSDB_CODE_SUCCESS;
  }

  SArray* pSortedTableList = taosArrayDup(pTableListInfo->pTableList, NULL);
  if (pSortedTableList == NULL) return terrno;
  taosArraySort(pSortedTableList, orderbyStreamGroupIdComparFn);

  int32_t  numOfGroups = 0;
  uint64_t baseGId = 0;
  uint64_t groupId = 0;
  for (int32_t i = 0; i < numOfTables; ++i) {
    const STableKeyInfo* pInfo = taosArrayGet(pSortedTableList, i);
    if (pInfo == NULL) {
      taosArrayDestroy(pSortedTableList);
      return TSDB_CODE_INVALID_PARA;
    }
    if (i == 0 || pInfo->baseGId != baseGId || pInfo->groupId != groupId) {
      ++numOfGroups;
      baseGId = pInfo->baseGId;
      groupId = pInfo->groupId;
    }
  }

  int32_t* pGroupOffset = taosMemoryMalloc(sizeof(*pGroupOffset) * numOfGroups);
  if (pGroupOffset == NULL) {
    taosArrayDestroy(pSortedTableList);
    return terrno;
  }

  SHashObj* pMap =
      taosHashInit(TMAX(numOfTables, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (pMap == NULL) {
    taosArrayDestroy(pSortedTableList);
    taosMemoryFree(pGroupOffset);
    return terrno;
  }
  int32_t groupIndex = 0;
  for (int32_t i = 0; i < numOfTables; ++i) {
    const STableKeyInfo* pInfo = taosArrayGet(pSortedTableList, i);
    if (pInfo == NULL) {
      taosArrayDestroy(pSortedTableList);
      taosHashCleanup(pMap);
      taosMemoryFree(pGroupOffset);
      return TSDB_CODE_INVALID_PARA;
    }
    if (i == 0 || pInfo->baseGId != baseGId || pInfo->groupId != groupId) {
      pGroupOffset[groupIndex++] = i;
      baseGId = pInfo->baseGId;
      groupId = pInfo->groupId;
    }
    int32_t code = streamGroupSortHashPut(pMap, pInfo, i);
    if (code == TSDB_CODE_DUP_KEY) {
      code = TSDB_CODE_SUCCESS;
    }
    if (code != TSDB_CODE_SUCCESS) {
      taosArrayDestroy(pSortedTableList);
      taosHashCleanup(pMap);
      taosMemoryFree(pGroupOffset);
      return code;
    }
  }

  taosArrayDestroy(pTableListInfo->pTableList);
  if (!pTableListInfo->sharedMap) {
    taosHashCleanup(pTableListInfo->map);
  }
  taosMemoryFree(pTableListInfo->groupOffset);
  pTableListInfo->pTableList = pSortedTableList;
  pTableListInfo->map = pMap;
  pTableListInfo->groupOffset = pGroupOffset;
  pTableListInfo->numOfOuputGroups = numOfGroups;
  return TSDB_CODE_SUCCESS;
}

#if defined(BUILD_TEST)
int32_t execUtilTestSortStreamTableGroups(STableListInfo* pTableListInfo) {
  return sortStreamTableGroups(pTableListInfo);
}
#endif

static int32_t compareTableIndices(const void* a, const void* b,
                                   const void* ctx) {
  const STableKeyInfo* tables = ctx;
  int32_t i = *(const int32_t*)a;
  int32_t j = *(const int32_t*)b;
  int32_t cmp = orderbyGroupIdComparFn(&tables[i], &tables[j]);
  return cmp ? cmp : i - j;
}

static int32_t sortTablesWithSlots(STableListInfo* list, int32_t size) {
  if (size < 2) return TSDB_CODE_SUCCESS;

  int32_t* order = taosMemoryCalloc(size, sizeof(int32_t));
  if (!order) return terrno;
  for (int32_t i = 0; i < size; ++i) order[i] = i;
  STableKeyInfo* tables = taosArrayGet(list->pTableList, 0);
  uint32_t* slots = list->pEmptyGroupSlot;
  int32_t code = taosqsort(order, size, sizeof(*order), tables,
                           compareTableIndices);
  if (code == TSDB_CODE_SUCCESS) {
    // order[dst] is the source row. Close each cycle with its saved pair.
    for (int32_t i = 0; i < size; ++i) {
      if (order[i] == i) continue;
      STableKeyInfo table = tables[i];
      uint32_t slot = slots[i];
      int32_t dst = i;
      while (order[dst] != i) {
        int32_t src = order[dst];
        tables[dst] = tables[src];
        slots[dst] = slots[src];
        order[dst] = dst;
        dst = src;
      }
      tables[dst] = table;
      slots[dst] = slot;
      order[dst] = dst;
    }
  }
  taosMemoryFree(order);
  return code;
}

int32_t sortTableGroup(STableListInfo* pTableListInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t size = taosArrayGetSize(pTableListInfo->pTableList);
  if (pTableListInfo->pEmptyGroupSlot) {
    TAOS_CHECK_RETURN(sortTablesWithSlots(pTableListInfo, size));
  } else {
    taosArraySort(pTableListInfo->pTableList, orderbyGroupIdComparFn);
  }
  if (size == 0) {
    pTableListInfo->numOfOuputGroups = 0;
    return code;
  }

  SArray* pList = taosArrayInit(4, sizeof(int32_t));
  if (!pList) {
    code = terrno;
    goto end;
  }

  STableKeyInfo* pInfo = taosArrayGet(pTableListInfo->pTableList, 0);
  if (pInfo == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    code = terrno;
    goto end;
  }
  uint64_t gid = pInfo->groupId;

  int32_t start = 0;
  void*   tmp = taosArrayPush(pList, &start);
  if (tmp == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    code = terrno;
    goto end;
  }

  for (int32_t i = 1; i < size; ++i) {
    pInfo = taosArrayGet(pTableListInfo->pTableList, i);
    if (pInfo == NULL) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      code = terrno;
      goto end;
    }
    if (pInfo->groupId != gid) {
      tmp = taosArrayPush(pList, &i);
      if (tmp == NULL) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        code = terrno;
        goto end;
      }
      gid = pInfo->groupId;
    }
  }

  pTableListInfo->numOfOuputGroups = taosArrayGetSize(pList);
  pTableListInfo->groupOffset = taosMemoryMalloc(sizeof(int32_t) * pTableListInfo->numOfOuputGroups);
  if (pTableListInfo->groupOffset == NULL) {
    code = terrno;
    goto end;
  }

  memcpy(pTableListInfo->groupOffset, taosArrayGet(pList, 0), sizeof(int32_t) * pTableListInfo->numOfOuputGroups);

end:
  taosArrayDestroy(pList);
  return code;
}

static int32_t initGroupDataSlotMap(STableListInfo* pTableListInfo, SScanPhysiNode* pScanNode, SNodeList* group) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pPseudo = NULL;

  // Rebuild from scratch. tableListClear normally drops the whole unit, but a
  // reused table list after a failed build could otherwise keep stale slot
  // mappings: the row map is rebuilt by getColInfoResultForGroupby right after
  // this function and the group data it indexes is installed there as well, so
  // a rebuild that does not reach that step must never pair a new slot map with
  // old group data.
  resetGroupData(pTableListInfo, false);

  // getColInfoResultForGroupby materializes one group data column per non-VALUE
  // group key, in plan order, so the position in this index is exactly the
  // group data index. Build it once instead of re-walking (and re-skipping
  // VALUE entries) for every pseudo column.
  SArray* pGroupKeys = taosArrayInit(LIST_LENGTH(group), POINTER_BYTES);
  if (pGroupKeys == NULL) {
    return terrno;
  }
  SNode* pKey = NULL;
  FOREACH(pKey, group) {
    if (QUERY_NODE_VALUE == nodeType(pKey)) {
      continue;
    }
    if (taosArrayPush(pGroupKeys, &pKey) == NULL) {
      code = terrno;
      goto end;
    }
  }

  FOREACH(pPseudo, pScanNode->pScanPseudoCols) {
    if (QUERY_NODE_TARGET != nodeType(pPseudo)) {
      continue;
    }
    SNode* pExpr = ((STargetNode*)pPseudo)->pExpr;
    if (QUERY_NODE_COLUMN == nodeType(pExpr) || QUERY_NODE_VALUE == nodeType(pExpr) ||
        (QUERY_NODE_FUNCTION == nodeType(pExpr) &&
         fmIsScanPseudoColumnFunc(((SFunctionNode*)pExpr)->funcId))) {
      continue;
    }

    int32_t groupDataIndex = -1;
    for (int32_t i = 0; i < taosArrayGetSize(pGroupKeys); ++i) {
      if (nodesEqualNode(pExpr, taosArrayGetP(pGroupKeys, i))) {
        groupDataIndex = i;
        break;
      }
    }
    if (groupDataIndex < 0) {
      continue;
    }

    if (pTableListInfo->pGroupDataSlots == NULL) {
      // Size the map from the number of pseudo columns so the common case does
      // not rehash while it is being filled.
      int32_t initCap = TMAX(2, LIST_LENGTH(pScanNode->pScanPseudoCols));
      pTableListInfo->pGroupDataSlots =
          taosHashInit(initCap, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
      if (pTableListInfo->pGroupDataSlots == NULL) {
        code = terrno;
        goto end;
      }
    }
    int32_t slotId = ((STargetNode*)pPseudo)->slotId;
    int32_t* pMapped = taosHashGet(pTableListInfo->pGroupDataSlots, &slotId, sizeof(slotId));
    if (pMapped != NULL && *pMapped != groupDataIndex) {
      // Two different group expressions were folded into one output slot by an
      // earlier planner pass, so the slot cannot stand for either groupData
      // column. Drop reuse entirely and let every consumer evaluate the
      // expression from the table tags instead of answering with one of them.
      qError("%s output slot:%d maps to group data %d and %d, disable reusable group data", __func__, slotId,
             *pMapped, groupDataIndex);
      taosHashCleanup(pTableListInfo->pGroupDataSlots);
      pTableListInfo->pGroupDataSlots = NULL;
      code = TSDB_CODE_SUCCESS;
      goto end;
    }
    // Several slots mapping to one group data index is not a conflict: it means
    // two outputs publish the same group expression, so reusing the same value
    // is correct. Only one slot pointing at two different values is ambiguous.
    // A false nodesEqualNode() match between different expressions would be a
    // nodes-library defect that also corrupts group-id computation, so it is
    // not guarded here.
    code = taosHashPut(pTableListInfo->pGroupDataSlots, &slotId, sizeof(slotId), &groupDataIndex,
                       sizeof(groupDataIndex));
    if (code != TSDB_CODE_SUCCESS) {
      goto end;
    }
  }

end:
  taosArrayDestroy(pGroupKeys);
  return code;
}

#if defined(BUILD_TEST)
int32_t execUtilTestInitGroupDataSlotMap(STableListInfo* pTableListInfo, SScanPhysiNode* pScanNode, SNodeList* group) {
  return initGroupDataSlotMap(pTableListInfo, pScanNode, group);
}
#endif

static int32_t buildEmptyTagGroups(STableListInfo* list, SReadHandle* handle,
                                    SStorageAPI* api, SNodeList* outer,
                                    SNodeList* inner) {
  int32_t n = LIST_LENGTH(inner);
  SNode* expr = NULL;
  FOREACH(expr, inner) {
    // A bare tbname makes every table its own slot, even after sorting.
    if (isTbnameNode(expr)) {
      n = 0;
      break;
    }
  }

  SNodeList* all = NULL;
  TAOS_CHECK_RETURN(nodesCloneList(outer, &all));
  int32_t code = TSDB_CODE_SUCCESS;
  if (n) {
    SNodeList* extra = NULL;
    code = nodesCloneList(inner, &extra);
    if (!code) code = nodesListStrictAppendList(all, extra);
  }
  if (!code) {
    // A cached table list contains only the outer ID, never the slots.
    code = getColInfoResultForGroupby(handle, all, list, NULL, api, false,
                                      NULL, false, n);
  }
  nodesDestroyList(all);
  if (code) return code;

  if (!n) list->numEmptyGroups = taosArrayGetSize(list->pTableList);
  list->pEmptyGroupBitmap = taosMemoryCalloc((list->numEmptyGroups + 7) / 8,
                                             sizeof(uint8_t));
  return list->pEmptyGroupBitmap ? TSDB_CODE_SUCCESS : terrno;
}

int32_t buildGroupIdMapForAllTables(STableListInfo* pTableListInfo, SReadHandle* pHandle, SScanPhysiNode* pScanNode,
                                    SNodeList* group, bool groupSort, uint8_t* digest, SStorageAPI* pAPI, SHashObj* groupIdMap, bool gIdFromBaseId) {
  int32_t code = TSDB_CODE_SUCCESS;

  clearEmptyTagGroups(pTableListInfo);
  // Only stream Reader supplies groupIdMap; batch/TMQ retain their grouping path.
  bool   groupByTbname = groupIdMap != NULL ? qStreamPartitionByTbname(group) : groupbyTbname(group);
  size_t numOfTables = taosArrayGetSize(pTableListInfo->pTableList);
  if (!numOfTables) {
    return code;
  }
  if (!groupByTbname) {
    code = initGroupDataSlotMap(pTableListInfo, pScanNode, group);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  } else {
    // UID grouping produces no per-group scalar column. Drop any slot/row map
    // and group data left by a previous build of a reused table list so
    // setScalarGroupColumnData cannot map a stale index into this round.
    resetGroupData(pTableListInfo, false);
  }
  qDebug("numOfTables:%zu, groupByTbname:%d, group:%p", numOfTables, groupByTbname, group);
  if (group == NULL || groupByTbname) {
    if (tsCountAlwaysReturnValue && QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType(pScanNode) &&
        ((STableScanPhysiNode*)pScanNode)->needCountEmptyTable) {
      pTableListInfo->remainGroups =
          taosHashInit(numOfTables, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
      if (pTableListInfo->remainGroups == NULL) {
        return terrno;
      }

      for (int i = 0; i < numOfTables; i++) {
        STableKeyInfo* info = taosArrayGet(pTableListInfo->pTableList, i);
        if (!info) {
          qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
          return terrno;
        }
        info->groupId = groupByTbname ? info->uid : 0;
        int32_t tempRes = taosHashPut(pTableListInfo->remainGroups, &(info->groupId), sizeof(info->groupId),
                                      &(info->uid), sizeof(info->uid));
        if (tempRes != TSDB_CODE_SUCCESS && tempRes != TSDB_CODE_DUP_KEY) {
          qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(tempRes));
          return tempRes;
        }
      }
    } else {
      for (int32_t i = 0; i < numOfTables; i++) {
        STableKeyInfo* info = taosArrayGet(pTableListInfo->pTableList, i);
        if (!info) {
          qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
          return terrno;
        }
        info->groupId = groupByTbname ? info->uid : 0;
        
      }
    }
    if (groupIdMap && group != NULL) {
      code = getColInfoResultForGroupbyForStream(pHandle->vnode, group, pTableListInfo, pHandle->version, pAPI,
                                                 groupIdMap, pHandle->txnId);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        return code;
      }
      numOfTables = taosArrayGetSize(pTableListInfo->pTableList);
      if (numOfTables == 0) {
        pTableListInfo->numOfOuputGroups = 0;
        return TSDB_CODE_SUCCESS;
      }
    }

    pTableListInfo->oneTableForEachGroup = groupByTbname;
    if (numOfTables == 1 && pTableListInfo->idInfo.tableType == TSDB_CHILD_TABLE) {
      pTableListInfo->oneTableForEachGroup = true;
    }

    if (groupSort && groupByTbname) {
      taosArraySort(pTableListInfo->pTableList, orderbyGroupIdComparFn);
      pTableListInfo->numOfOuputGroups = numOfTables;
    } else if (groupByTbname && pScanNode->groupOrderScan) {
      pTableListInfo->numOfOuputGroups = numOfTables;
    } else {
      pTableListInfo->numOfOuputGroups = 1;
    }
    if (groupSort || pScanNode->groupOrderScan) {
      code = sortTableGroup(pTableListInfo);
    }
  } else {
    bool initRemainGroups = false;
    SNodeList* inner = NULL;
    bool tableScan = nodeType(pScanNode) == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
    if (tsCountAlwaysReturnValue &&
        (tableScan ||
         nodeType(pScanNode) == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN)) {
      STableScanPhysiNode* scan = (STableScanPhysiNode*)pScanNode;
      if (scan->needCountEmptyTable) {
        if (!groupIdMap && !gIdFromBaseId) inner = scan->pEmptyGroupTags;
        initRemainGroups =
            tableScan && !groupSort && !pScanNode->groupOrderScan;
      }
    }

    if (inner) {
      code = buildEmptyTagGroups(pTableListInfo, pHandle, pAPI, group, inner);
    } else {
      code = getColInfoResultForGroupby(pHandle, group, pTableListInfo, digest,
                                        pAPI, initRemainGroups, groupIdMap,
                                        gIdFromBaseId, 0);
    }
    if (code != TSDB_CODE_SUCCESS) goto end;

    if (pScanNode->groupOrderScan) pTableListInfo->numOfOuputGroups = taosArrayGetSize(pTableListInfo->pTableList);

    if (groupSort || pScanNode->groupOrderScan) {
      code = sortTableGroup(pTableListInfo);
    }
  }

  qDebug("EXEC_GROUP_TRACE build_group_map done scanType:%d group:%p groupByTbname:%d groupSort:%d groupOrderScan:%d "
         "oneTableEachGroup:%d numTables:%zu numOutputGroups:%d code:%d",
         nodeType((SNode*)pScanNode), group, groupByTbname, groupSort, pScanNode->groupOrderScan,
         pTableListInfo->oneTableForEachGroup, taosArrayGetSize(pTableListInfo->pTableList),
         pTableListInfo->numOfOuputGroups, code);

  if (code != TSDB_CODE_SUCCESS) goto end;
  // add all table entry in the hash map
  size_t size = taosArrayGetSize(pTableListInfo->pTableList);
  for (int32_t i = 0; i < size; ++i) {
    STableKeyInfo* p = taosArrayGet(pTableListInfo->pTableList, i);
    if (!p) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      code = terrno;
      goto end;
    }
    int32_t tempRes = taosHashPut(pTableListInfo->map, &p->uid, sizeof(uint64_t), &i, sizeof(int32_t));
    if (tempRes != TSDB_CODE_SUCCESS && tempRes != TSDB_CODE_DUP_KEY) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(tempRes));
      code = tempRes;
      goto end;
    }
  }

end:
  if (code != TSDB_CODE_SUCCESS) clearEmptyTagGroups(pTableListInfo);
  return code;
}

typedef struct {
  const SArray* pValues;
  bool          found;
} SNullTagPartitionBinding;

static EDealRes findNullTagPartitionBinding(SNode* pNode, void* pContext) {
  if (nodeType(pNode) != QUERY_NODE_OPERATOR || !fmIsStreamTagPartitionEquality((const SOperatorNode*)pNode)) {
    return DEAL_RES_CONTINUE;
  }

  const SOperatorNode* pOp = (const SOperatorNode*)pNode;
  const SFunctionNode* pPlaceholder =
      (const SFunctionNode*)(nodeType(pOp->pLeft) == QUERY_NODE_FUNCTION ? pOp->pLeft : pOp->pRight);
  const SValueNode* pIndex = (const SValueNode*)nodesListGetNode(pPlaceholder->pParameterList, 1);
  if (pIndex == NULL || nodeType(pIndex) != QUERY_NODE_VALUE) return DEAL_RES_CONTINUE;

  SNullTagPartitionBinding* pBinding = pContext;
  int64_t                   index = pIndex->datum.i;
  if (index <= 0 || index > (int64_t)taosArrayGetSize(pBinding->pValues)) return DEAL_RES_CONTINUE;
  const SStreamGroupValue* pValue = taosArrayGet(pBinding->pValues, index - 1);
  if (pValue == NULL || !pValue->isNull) return DEAL_RES_CONTINUE;

  pBinding->found = true;
  return DEAL_RES_END;
}

static int32_t createNonStreamScanTableListInfo(SScanPhysiNode* pScanNode, SNodeList* pGroupTags, bool groupSort,
                                                SReadHandle* pHandle, STableListInfo* pTableListInfo, SNode* pTagCond,
                                                SNode* pTagIndexCond, SExecTaskInfo* pTaskInfo, SHashObj* groupIdMap,
                                                SStreamTagLookupPlan* pTagLookupPlan) {
  int64_t     st = taosGetTimestampUs();
  const char* idStr = GET_TASKID(pTaskInfo);

  if (pHandle == NULL) {
    qError("invalid handle, in creating operator tree, %s", idStr);
    return TSDB_CODE_INVALID_PARA;
  }

  if (pHandle->uid != 0) {
    pScanNode->uid = pHandle->uid;
    pScanNode->tableType = TSDB_CHILD_TABLE;
  }
  uint8_t digest[17] = {0};
  int32_t code =
      getTableListImpl(pHandle->vnode, pScanNode, pTagCond, pTagIndexCond, pTableListInfo, digest, idStr,
                       &pTaskInfo->storageAPI, pTaskInfo->pStreamRuntimeInfo, pHandle->txnId, pTagLookupPlan, pTaskInfo);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to getTableList, code:%s", tstrerror(code));
    return code;
  }

  int32_t numOfTables = taosArrayGetSize(pTableListInfo->pTableList);

  int64_t st1 = taosGetTimestampUs();
  pTaskInfo->cost.extractListTime = (st1 - st) / 1000.0;
  qDebug("extract queried table list completed, %d tables, elapsed time:%.2f ms %s", numOfTables,
         pTaskInfo->cost.extractListTime, idStr);

  if (numOfTables == 0) {
    qDebug("no table qualified for query, %s", idStr);
    return TSDB_CODE_SUCCESS;
  }

  const SStreamRuntimeFuncInfo* pRuntime = GET_STM_RTINFO(pTaskInfo);
  if (tsTagFilterCache && pGroupTags != NULL && groupIdMap == NULL && digest[0] != TB_GROUP_DIGEST_NO_CACHE &&
      pRuntime != NULL && pRuntime->pStreamPartColVals != NULL && pTagCond != NULL) {
    SNullTagPartitionBinding binding = {.pValues = pRuntime->pStreamPartColVals};
    nodesWalkExpr(pTagCond, findNullTagPartitionBinding, &binding);
    if (binding.found) {
      digest[0] = TB_GROUP_DIGEST_NO_CACHE;
      qDebug("%s bypass table-group cache for NULL stream TAG partition, suid:%" PRIu64, idStr, pScanNode->suid);
    }
  }

  code = buildGroupIdMapForAllTables(pTableListInfo, pHandle, pScanNode, pGroupTags, groupSort, digest,
                                     &pTaskInfo->storageAPI, groupIdMap, false);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pTaskInfo->cost.groupIdMapTime = (taosGetTimestampUs() - st1) / 1000.0;
  qDebug("generate group id map completed, elapsed time:%.2f ms %s", pTaskInfo->cost.groupIdMapTime, idStr);

  return TSDB_CODE_SUCCESS;
}

int32_t createStreamGrpTableListFromCond(SScanPhysiNode* pScanNode, SReadHandle* pHandle, SExecTaskInfo* pTaskInfo,
                                         SStreamRuntimeFuncInfo* pStream, STableListInfo* pTableListInfo,
                                         SNode* pTagCond, SNode* pTagIndexCond, int32_t grpNum, bool hasCalcGrp) {
  int32_t code = 0, lino = 0;
  SHashObj*     pSeenGids = NULL;
  const int32_t initialSize = taosArrayGetSize(pTableListInfo->pTableList);
  pSeenGids = taosHashInit(grpNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(pSeenGids, code, lino, _exit, terrno);
  for (int32_t i = 0; i < grpNum; ++i) {
    const SSTriggerGroupReadInfo* pGrpRead = taosArrayGet(pStream->curGrpRead, i);
    if (pGrpRead == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    if (taosHashGet(pSeenGids, &pGrpRead->gid, sizeof(pGrpRead->gid)) != NULL) continue;
    TAOS_CHECK_EXIT(
        taosHashPut(pSeenGids, &pGrpRead->gid, sizeof(pGrpRead->gid), &pGrpRead->gid, sizeof(pGrpRead->gid)));
    SSTriggerGroupCalcInfo* pGrpCalc = tSimpleHashGet(pStream->pGroupCalcInfos, &pGrpRead->gid, sizeof(pGrpRead->gid));
    if (pGrpCalc == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }

    pStream->pStreamPartColVals = pGrpCalc->pGroupColVals;
    const int32_t oldSize = taosArrayGetSize(pTableListInfo->pTableList);
    TAOS_CHECK_EXIT(getTableList(pHandle->vnode, pScanNode, pTagCond, pTagIndexCond, pTableListInfo, NULL,
                                 GET_TASKID(pTaskInfo), &pTaskInfo->storageAPI, pTaskInfo->pStreamRuntimeInfo, 0));
    const int32_t newSize = taosArrayGetSize(pTableListInfo->pTableList);
    for (int32_t j = oldSize; j < newSize; ++j) {
      STableKeyInfo* pKey = taosArrayGet(pTableListInfo->pTableList, j);
      pKey->baseGId = pGrpRead->gid;
      if (!hasCalcGrp) pKey->groupId = pGrpRead->gid;
    }
  }

  qDebug("%s get total %d tables in table list from cond", GET_TASKID(pTaskInfo),
         (int32_t)taosArrayGetSize(pTableListInfo->pTableList));

_exit:

  if (code != TSDB_CODE_SUCCESS) {
    while (taosArrayGetSize(pTableListInfo->pTableList) > initialSize) taosArrayPop(pTableListInfo->pTableList);
  }

  taosHashCleanup(pSeenGids);

  if (code) {
    qError("%s %s failed at line %d since %s", GET_TASKID(pTaskInfo), __func__, __LINE__, tstrerror(code));
  }

  return code;
}

int32_t createStreamGrpTableListFromTrig(SExecTaskInfo* pTaskInfo, SStreamRuntimeFuncInfo* pStream,
                                         STableListInfo* pTableListInfo, int32_t grpNum, bool hasCalcGrp) {
  STableKeyInfo tableKey = {0};
  int32_t       idx = 0;
  int32_t       code = 0, lino = 0;
  const int32_t initialSize = taosArrayGetSize(pTableListInfo->pTableList);
  SHashObj*     pSeen = NULL;
  SArray*       pInsertedMapKeys = NULL;

  if (!hasCalcGrp) {
    pTableListInfo->numOfOuputGroups = grpNum;
    // Reserve the worst case before mutating map so rollback bookkeeping cannot allocate after a successful put.
    size_t insertedMapKeyCapacity = pStream->stbPartByTbname ? grpNum : 0;
    if (!pStream->stbPartByTbname) {
      for (int32_t i = 0; i < grpNum; ++i) {
        const SSTriggerGroupReadInfo* pGrp = taosArrayGet(pStream->curGrpRead, i);
        if (pGrp == NULL || SIZE_MAX - insertedMapKeyCapacity < taosArrayGetSize(pGrp->pTables)) {
          code = TSDB_CODE_INVALID_PARA;
          goto _exit;
        }
        insertedMapKeyCapacity += taosArrayGetSize(pGrp->pTables);
      }
    }
    if (insertedMapKeyCapacity > SIZE_MAX / sizeof(uint64_t)) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    pInsertedMapKeys = taosArrayInit(insertedMapKeyCapacity, sizeof(uint64_t));
    TSDB_CHECK_NULL(pInsertedMapKeys, code, lino, _exit, terrno);
  }

  if (pStream->stbPartByTbname) {
    pTableListInfo->oneTableForEachGroup = !hasCalcGrp;
    pSeen = taosHashInit(grpNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    TSDB_CHECK_NULL(pSeen, code, lino, _exit, terrno);
    for (int32_t i = 0; i < grpNum; ++i) {
      const SSTriggerGroupReadInfo* pGrp = taosArrayGet(pStream->curGrpRead, i);
      if (pGrp == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      if (taosHashGet(pSeen, &pGrp->gid, sizeof(pGrp->gid)) != NULL) continue;
      TAOS_CHECK_EXIT(taosHashPut(pSeen, &pGrp->gid, sizeof(pGrp->gid), &pGrp->gid, sizeof(pGrp->gid)));
      tableKey.uid = pGrp->gid;
      tableKey.baseGId = pGrp->gid;
      if (!hasCalcGrp) tableKey.groupId = pGrp->gid;
      TSDB_CHECK_NULL(taosArrayPush(pTableListInfo->pTableList, &tableKey), code, lino, _exit, terrno);
      if (!hasCalcGrp) {
        int32_t tempRes = taosHashPut(pTableListInfo->map, &tableKey.uid, sizeof(uint64_t), &idx, sizeof(int32_t));
        if (tempRes != TSDB_CODE_SUCCESS && tempRes != TSDB_CODE_DUP_KEY) {
          TAOS_CHECK_EXIT(tempRes);
        }
        if (tempRes == TSDB_CODE_SUCCESS && taosArrayPush(pInsertedMapKeys, &tableKey.uid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
      ++idx;
    }
    goto _done;
  }

  pSeen = taosHashInit(grpNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(pSeen, code, lino, _exit, terrno);
  for (int32_t i = 0; i < grpNum; ++i) {
    const SSTriggerGroupReadInfo* pGrp = taosArrayGet(pStream->curGrpRead, i);
    if (pGrp == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    tableKey.baseGId = pGrp->gid;
    if (!hasCalcGrp) tableKey.groupId = pGrp->gid;
    for (int32_t n = 0; n < taosArrayGetSize(pGrp->pTables); ++n) {
      uint64_t* pUid = taosArrayGet(pGrp->pTables, n);
      if (pUid == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      const int64_t* pSeenGid = taosHashGet(pSeen, pUid, sizeof(*pUid));
      if (pSeenGid != NULL) {
        if (*pSeenGid != pGrp->gid) {
          while (taosArrayGetSize(pTableListInfo->pTableList) > initialSize) taosArrayPop(pTableListInfo->pTableList);
          code = TSDB_CODE_INVALID_PARA;
          goto _exit;
        }
        continue;
      }
      TAOS_CHECK_EXIT(taosHashPut(pSeen, pUid, sizeof(*pUid), &pGrp->gid, sizeof(pGrp->gid)));
      tableKey.uid = *pUid;
      TSDB_CHECK_NULL(taosArrayPush(pTableListInfo->pTableList, &tableKey), code, lino, _exit, terrno);
      if (!hasCalcGrp) {
        int32_t tempRes = taosHashPut(pTableListInfo->map, &tableKey.uid, sizeof(uint64_t), &idx, sizeof(int32_t));
        if (tempRes != TSDB_CODE_SUCCESS && tempRes != TSDB_CODE_DUP_KEY) {
          TAOS_CHECK_EXIT(tempRes);
        }
        if (tempRes == TSDB_CODE_SUCCESS && taosArrayPush(pInsertedMapKeys, &tableKey.uid) == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
      qDebug("%s gid:%" PRIu64 " table:%" PRIu64 " added to stream table list", GET_TASKID(pTaskInfo), tableKey.groupId,
             tableKey.uid);
      ++idx;
    }
  }

_done:
  qDebug("%s get total %d tables in table list from trig", GET_TASKID(pTaskInfo),
         (int32_t)taosArrayGetSize(pTableListInfo->pTableList));

_exit:

  if (code != TSDB_CODE_SUCCESS) {
    while (taosArrayGetSize(pTableListInfo->pTableList) > initialSize) taosArrayPop(pTableListInfo->pTableList);
    for (int32_t i = 0; i < taosArrayGetSize(pInsertedMapKeys); ++i) {
      const uint64_t* pUid = taosArrayGet(pInsertedMapKeys, i);
      if (pUid != NULL) taosHashRemove(pTableListInfo->map, pUid, sizeof(*pUid));
    }
  }
  taosHashCleanup(pSeen);
  taosArrayDestroy(pInsertedMapKeys);

  if (code) {
    qError("%s %s failed at line %d since %s", GET_TASKID(pTaskInfo), __func__, __LINE__, tstrerror(code));
  }

  return code;
}

int32_t createStreamMultiGrpTableListInfo(SScanPhysiNode* pScanNode, SNodeList* pGroupTags, bool groupSort,
                                          SReadHandle* pHandle, STableListInfo* pTableListInfo, SNode* pTagCond,
                                          SNode* pTagIndexCond, SExecTaskInfo* pTaskInfo, SHashObj* groupIdMap) {
  int32_t                 code = 0, lino = 0;
  const char*             idStr = GET_TASKID(pTaskInfo);
  SStreamRuntimeFuncInfo* pStream = &pTaskInfo->pStreamRuntimeInfo->funcInfo;
  bool                    hasCalcGrp = (pGroupTags && pGroupTags->length > 0);
  int32_t                 grpNum = taosArrayGetSize(pStream->curGrpRead);
  if (grpNum <= 0) return TSDB_CODE_INVALID_PARA;
  int64_t st = taosGetTimestampUs();

  qDebug("%s start to create table list, hasCalcGrp:%d, tgrpNum:%d", idStr, hasCalcGrp, grpNum);

  if (pScanNode->useTriggerTableList) {
    TAOS_CHECK_EXIT(createStreamGrpTableListFromTrig(pTaskInfo, pStream, pTableListInfo, grpNum, hasCalcGrp));
  } else {
    TAOS_CHECK_EXIT(createStreamGrpTableListFromCond(pScanNode, pHandle, pTaskInfo, pStream, pTableListInfo, pTagCond,
                                                     pTagIndexCond, grpNum, hasCalcGrp));
  }

  pTableListInfo->idInfo.suid = pScanNode->suid;
  pTableListInfo->idInfo.tableType = pScanNode->tableType;

  int32_t numOfTables = taosArrayGetSize(pTableListInfo->pTableList);

  int64_t st1 = taosGetTimestampUs();
  qDebug("%s build multi tgrp table list completed, elapsed time:%.2f ms", idStr, (st1 - st) / 1000.0);

  if (numOfTables == 0) {
    qDebug("%s no table qualified for stream multi tgrp", idStr);
    return TSDB_CODE_SUCCESS;
  }

  // Batch external_window matches outer partitions to trigger groups by their
  // original group id. Stream readers keep the trigger id in the hash key so
  // independent trigger executions cannot collide.
  bool gIdFromBaseId = (pTaskInfo->execModel == OPTR_EXEC_MODEL_STREAM);
  code = buildGroupIdMapForAllTables(pTableListInfo, pHandle, pScanNode, pGroupTags, groupSort, NULL,
                                     &pTaskInfo->storageAPI, groupIdMap, gIdFromBaseId);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = sortStreamTableGroups(pTableListInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pTaskInfo->cost.groupIdMapTime = (taosGetTimestampUs() - st1) / 1000.0;
  qDebug("%s generate stream group id map completed, elapsed time:%.2f ms", idStr, pTaskInfo->cost.groupIdMapTime);

_exit:

  if (code) {
    qError("%s %s failed at line %d since %s", GET_TASKID(pTaskInfo), __func__, lino, tstrerror(code));
  }

  return code;
}

static int32_t createCurrentGroupReadFromCalc(SStreamRuntimeFuncInfo* pStream) {
  if (pStream == NULL || pStream->pGroupCalcInfos == NULL) return TSDB_CODE_INVALID_PARA;
  SSTriggerGroupCalcInfo* pCalc = tSimpleHashGet(pStream->pGroupCalcInfos, &pStream->groupId, sizeof(pStream->groupId));
  const int32_t           paramCount = taosArrayGetSize(pCalc == NULL ? NULL : pCalc->pParams);
  if (pCalc == NULL || paramCount <= 0) return TSDB_CODE_INVALID_PARA;

  SArray* pReads = taosArrayInit(1, sizeof(SSTriggerGroupReadInfo));
  if (pReads == NULL) return terrno;
  SSTriggerGroupReadInfo    read = {.gid = pStream->groupId};
  const SSTriggerCalcParam* pFirst = taosArrayGet(pCalc->pParams, 0);
  const SSTriggerCalcParam* pLast = taosArrayGet(pCalc->pParams, paramCount - 1);
  if (pFirst == NULL || pLast == NULL) {
    taosArrayDestroy(pReads);
    return TSDB_CODE_INVALID_PARA;
  }
  tCopySTriggerCalcParamValues(&read.firstParam, pFirst);
  tCopySTriggerCalcParamValues(&read.lastParam, pLast);
  if (taosArrayPush(pReads, &read) == NULL) {
    taosArrayDestroy(pReads);
    return terrno;
  }

  tClearStreamCurrentGroupRead(pStream);
  pStream->curGrpRead = pReads;
  pStream->curGrpReadOwnership = STREAM_GRP_READ_OWNED_SHALLOW_VIEW;
  return TSDB_CODE_SUCCESS;
}

// splitmix64 finalizer: cheap avalanche mixer that turns a weakly-random 64-bit
// value into a well-mixed one. Raw table uids are NOT uniformly random (see
// tGenIdPI64: process prefix + 256ms time slice + a low 20-bit serial), so the
// fingerprint must not combine them with linear ops only.
static uint64_t mixUidForFingerprint(uint64_t x) {
  x ^= x >> 30;
  x *= 0xbf58476d1ce4e5b9ULL;
  x ^= x >> 27;
  x *= 0x94d049bb133111ebULL;
  x ^= x >> 31;
  return x;
}

// Compute an order-independent 128-bit fingerprint of the qualified child-table
// uids. The fingerprint is built over pTableListInfo->map (the de-duplicated uid
// set actually used for filtering), NOT over pTableList: multi-group scans append
// one entry per gid for the same table, so pTableList can hold duplicate uids
// whose XOR contributions cancel out pairwise and would make every single-table
// group fingerprint (0,0). Two scans that qualify different child-table sets get
// different fingerprints, so they must not share a vc_cols cache entry even when
// they read the same virtual super table. XOR is commutative and associative,
// so the same uid set maps to the same fingerprint regardless of the order the
// table list was built in.
static void computeTableListFingerprint(STableListInfo* pTableListInfo) {
  uint64_t h1 = 0;
  uint64_t h2 = 0;
  if (pTableListInfo->map != NULL) {
    void *pIter = taosHashIterate(pTableListInfo->map, NULL);
    while (pIter != NULL) {
      size_t keyLen = 0;
      void  *pKey = taosHashGetKey(pIter, &keyLen);
      if (pKey != NULL && keyLen == sizeof(uint64_t)) {
        uint64_t uid = *(uint64_t *)pKey;
        // Mix each uid before accumulation: consecutive uids differ only in the
        // low bits (tGenIdPI64 serial), so raw XOR over them collides
        // deterministically. The second lane feeds the mixed value through a
        // different constant so the two lanes stay decorrelated.
        h1 ^= mixUidForFingerprint(uid);
        h2 ^= mixUidForFingerprint(uid ^ 0x9e3779b97f4a7c15ULL);
      }
      pIter = taosHashIterate(pTableListInfo->map, pIter);
    }
  } else {
    int32_t n = taosArrayGetSize(pTableListInfo->pTableList);
    for (int32_t i = 0; i < n; ++i) {
      STableKeyInfo* pKey = taosArrayGet(pTableListInfo->pTableList, i);
      uint64_t       uid = pKey->uid;
      h1 ^= mixUidForFingerprint(uid);
      h2 ^= mixUidForFingerprint(uid ^ 0x9e3779b97f4a7c15ULL);
    }
  }
  pTableListInfo->mapFingerprint[0] = h1;
  pTableListInfo->mapFingerprint[1] = h2;
}

#if defined(BUILD_TEST)
void execTestComputeTableListFingerprint(STableListInfo* pTableListInfo) {
  computeTableListFingerprint(pTableListInfo);
}
#endif

int32_t createPreparedScanTableListInfo(SScanPhysiNode* pScanNode, SNodeList* pGroupTags, bool groupSort,
                                        SReadHandle* pHandle, STableListInfo* pTableListInfo, SNode* pTagCond,
                                        SNode* pTagIndexCond, SExecTaskInfo* pTaskInfo, SHashObj* groupIdMap,
                                        SStreamTagLookupPlan* pTagLookupPlan) {
  int32_t code = 0;
  // Ensure curGrpRead is prepared from pre-initialized group calc infos for non-stream external-window initialization.
  if (pTaskInfo->pStreamRuntimeInfo) {
    SStreamRuntimeFuncInfo* pStream = GET_STM_RTINFO(pTaskInfo);
    if (pStream->isMultiGroupCalc && pStream->curGrpRead == NULL && pStream->pGroupCalcInfos != NULL) {
      code = createCurrentGroupReadFromCalc(pStream);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  if (pTaskInfo->pStreamRuntimeInfo && GET_STM_RTINFO(pTaskInfo)->isMultiGroupCalc
      /*&&got table list*/) {
    code = createStreamMultiGrpTableListInfo(pScanNode, pGroupTags, groupSort, pHandle, pTableListInfo, pTagCond,
                                             pTagIndexCond, pTaskInfo, groupIdMap);
    if (code) {
      qError("%s failed to createStreamMultiGrpTableListInfo, code:%s", __func__, tstrerror(code));
      return code;
    }
  } else if (!pScanNode->node.dynamicOp) {
    code = createNonStreamScanTableListInfo(pScanNode, pGroupTags, groupSort, pHandle, pTableListInfo, pTagCond,
                                            pTagIndexCond, pTaskInfo, groupIdMap, pTagLookupPlan);
    if (code) {
      qError("%s failed to createScanTableListInfo, code:%s", __func__, tstrerror(code));
      return code;
    }
  }

  computeTableListFingerprint(pTableListInfo);
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  const SStreamRuntimeFuncInfo* pRuntime;
  bool                         hasGroupPlaceholder;
  bool                         canBind;
} SVcColsTagBinding;

static EDealRes checkVcColsTagBinding(SNode* pNode, void* pContext) {
  if (nodeType(pNode) != QUERY_NODE_FUNCTION ||
      ((SFunctionNode*)pNode)->funcType != FUNCTION_TYPE_PLACEHOLDER_COLUMN) {
    return DEAL_RES_CONTINUE;
  }
  SVcColsTagBinding* pBinding = pContext;
  pBinding->hasGroupPlaceholder = true;
  const SFunctionNode* pFunction = (const SFunctionNode*)pNode;
  const SNode* pValue = nodesListGetNode(pFunction->pParameterList, 0);
  const SNode* pIndex = nodesListGetNode(pFunction->pParameterList, 1);
  if (pBinding->pRuntime->isMultiGroupCalc || pValue == NULL || nodeType(pValue) != QUERY_NODE_VALUE ||
      pIndex == NULL || nodeType(pIndex) != QUERY_NODE_VALUE) {
    pBinding->canBind = false;
    return DEAL_RES_END;
  }
  int64_t index = ((const SValueNode*)pIndex)->datum.i;
  if (index <= 0 || index > taosArrayGetSize(pBinding->pRuntime->pStreamPartColVals)) {
    pBinding->canBind = false;
    return DEAL_RES_END;
  }
  const SStreamGroupValue* pGroupValue = taosArrayGet(pBinding->pRuntime->pStreamPartColVals, index - 1);
  if (pGroupValue == NULL || pGroupValue->isNull ||
      pGroupValue->data.type != ((const SValueNode*)pValue)->node.resType.type) {
    pBinding->canBind = false;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t bindVcColsTagCondition(const SStreamRuntimeFuncInfo* pRuntime, SNode** ppCond) {
  SNode* pCond = *ppCond;
  if (nodeType(pCond) == QUERY_NODE_LOGIC_CONDITION &&
      ((SLogicConditionNode*)pCond)->condType == LOGIC_COND_TYPE_AND) {
    SNodeList* pList = ((SLogicConditionNode*)pCond)->pParameterList;
    SListCell* pCell = pList->pHead;
    while (pCell != NULL) {
      int32_t code = bindVcColsTagCondition(pRuntime, &pCell->pNode);
      if (code != TSDB_CODE_SUCCESS) return code;
      pCell = pCell->pNode == NULL ? nodesListErase(pList, pCell) : pCell->pNext;
    }
    if (LIST_LENGTH(pList) <= 1) {
      *ppCond = nodesListGetNode(pList, 0);
      nodesClearList(pList);
      ((SLogicConditionNode*)pCond)->pParameterList = NULL;
      nodesDestroyNode(pCond);
    }
    return TSDB_CODE_SUCCESS;
  }

  SVcColsTagBinding binding = {.pRuntime = pRuntime, .canBind = true};
  nodesWalkExpr(pCond, checkVcColsTagBinding, &binding);
  if (!binding.hasGroupPlaceholder) return TSDB_CODE_SUCCESS;
  if (!binding.canBind) {
    nodesDestroyNode(pCond);
    *ppCond = NULL;
    return TSDB_CODE_SUCCESS;
  }
  PlaceHolderContext context = {.pStreamRuntimeInfo = (SStreamRuntimeFuncInfo*)pRuntime};
  nodesRewriteExpr(ppCond, replacePlaceHolderColumn, &context);
  return context.code;
}

int32_t createScanTableListInfo(SScanPhysiNode* pScanNode, SNodeList* pGroupTags, bool groupSort, SReadHandle* pHandle,
                                STableListInfo* pTableListInfo, SNode* pTagCond, SNode* pTagIndexCond,
                                SExecTaskInfo* pTaskInfo, SHashObj* groupIdMap) {
  SNode*  pBoundCond = NULL;
  bool    bindTagCond = false;
  int32_t code = TSDB_CODE_SUCCESS;
  if (pTagCond != NULL && pTaskInfo->pStreamRuntimeInfo != NULL && pScanNode->virtualStableScan &&
      pScanNode->tableName.type == TSDB_TABLE_NAME_T &&
      strcmp(tNameGetTableName(&pScanNode->tableName), TSDB_INS_TABLE_VC_COLS) == 0) {
    const SStreamRuntimeFuncInfo* pRuntime = GET_STM_RTINFO(pTaskInfo);
    SVcColsTagBinding binding = {.pRuntime = pRuntime, .canBind = true};
    nodesWalkExpr(pTagCond, checkVcColsTagBinding, &binding);
    bindTagCond = binding.hasGroupPlaceholder;
    if (bindTagCond) {
      code = nodesCloneNode(pTagCond, &pBoundCond);
      if (code == TSDB_CODE_SUCCESS) code = bindVcColsTagCondition(pRuntime, &pBoundCond);
      qDebug("%s bind vc_cols tag conditions, suid:%" PRIu64 ", retained:%d, code:%d",
             GET_TASKID(pTaskInfo), pScanNode->suid, pBoundCond != NULL, code);
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = createPreparedScanTableListInfo(pScanNode, pGroupTags, groupSort, pHandle, pTableListInfo,
                                           bindTagCond ? pBoundCond : pTagCond, pTagIndexCond, pTaskInfo,
                                           groupIdMap, NULL);
  }
  nodesDestroyNode(pBoundCond);
  return code;
}

char* getStreamOpName(uint16_t opType) {
  switch (opType) {
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      return "stream scan";
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      return "project";
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      return "external window";
  }
  return "error name";
}

void printDataBlock(SSDataBlock* pBlock, const char* flag, const char* taskIdStr, int64_t qId, void *charsetCxt) {
  if (qDebugFlag & DEBUG_TRACE) {
    if (!pBlock) {
      qDebug("%" PRIx64 " %s %s %s: Block is Null", qId, taskIdStr, flag, __func__);
      return;
    } else if (pBlock->info.rows == 0) {
      qDebug("%" PRIx64 " %s %s %s: Block is Empty.", qId, taskIdStr, flag, __func__);
      return;
    }
    
    char*   pBuf = NULL;
    int32_t code = dumpBlockData(pBlock, flag, &pBuf, taskIdStr, qId, charsetCxt);
    if (code == 0) {
      qDebugL("%" PRIx64 " %s %s", qId, __func__, pBuf);
      taosMemoryFree(pBuf);
    }
  }
}

void printSpecDataBlock(SSDataBlock* pBlock, const char* flag, const char* opStr, const char* taskIdStr, void *charsetCxt) {
  if (!pBlock) {
    qDebug("%s===stream===%s %s: Block is Null", taskIdStr, flag, opStr);
    return;
  } else if (pBlock->info.rows == 0) {
    qDebug("%s===stream===%s %s: Block is Empty.skey:%" PRId64 ",ekey:%" PRId64 ",version%" PRId64,
           taskIdStr, flag, opStr, pBlock->info.window.skey, pBlock->info.window.ekey,
           pBlock->info.version);
    return;
  }
  if (qDebugFlag & DEBUG_TRACE) {
    char* pBuf = NULL;
    char  flagBuf[64];
    snprintf(flagBuf, sizeof(flagBuf), "%s %s", flag, opStr);
    int32_t code = dumpBlockData(pBlock, flagBuf, &pBuf, taskIdStr, 0, charsetCxt);
    if (code == 0) {
      qDebug("%s", pBuf);
      taosMemoryFree(pBuf);
    }
  }
}

TSKEY getStartTsKey(STimeWindow* win, const TSKEY* tsCols) { return tsCols == NULL ? win->skey : tsCols[0]; }

void updateTimeWindowInfo(SColumnInfoData* pColData, const STimeWindow* pWin, int64_t delta) {
  int64_t* ts = (int64_t*)pColData->pData;

  int64_t duration = pWin->ekey > pWin->skey ? pWin->ekey - pWin->skey + delta : pWin->skey - pWin->ekey + delta;
  ts[2] = duration;            // set the duration
  ts[3] = pWin->skey;          // window start key
  ts[4] = pWin->ekey + delta;  // window end key
}

int32_t compKeys(const SArray* pSortGroupCols, const char* oldkeyBuf, int32_t oldKeysLen, const SSDataBlock* pBlock,
                 int32_t rowIndex) {
  SColumnDataAgg* pColAgg = NULL;
  const char*     isNull = oldkeyBuf;
  const char*     p = oldkeyBuf + sizeof(int8_t) * pSortGroupCols->size;

  for (int32_t i = 0; i < pSortGroupCols->size; ++i) {
    const SColumn*         pCol = (SColumn*)TARRAY_GET_ELEM(pSortGroupCols, i);
    const SColumnInfoData* pColInfoData = TARRAY_GET_ELEM(pBlock->pDataBlock, pCol->slotId);
    if (pBlock->pBlockAgg) pColAgg = &pBlock->pBlockAgg[pCol->slotId];

    if (colDataIsNull(pColInfoData, pBlock->info.rows, rowIndex, pColAgg)) {
      if (isNull[i] != 1) return 1;
    } else {
      if (isNull[i] != 0) return 1;
      const char* val = colDataGetData(pColInfoData, rowIndex);
      if (IS_VAR_DATA_TYPE(pCol->type)) {
        int32_t len = calcStrBytesByType(pCol->type, (char*)val);
        // A value wider than the declared key width cannot be stored in the key buffer
        // (see buildKeys); treat it as a different key without reading past the buffer.
        // A negative length (blob header wider than int32 can express) must be rejected
        // as well, or it turns into a huge size_t in memcmp.
        if (len < 0 || len > pCol->bytes) return 1;
        if (memcmp(p, val, len) != 0) return 1;
        p += len;
      } else {
        if (0 != memcmp(p, val, pCol->bytes)) return 1;
        p += pCol->bytes;
      }
    }
  }
  if ((int32_t)(p - oldkeyBuf) != oldKeysLen) return 1;
  return 0;
}

// Copy one variable-length cell (varstr/blob/json, header dispatch via
// calcStrBytesByType) into a buffer whose capacity is cap -- the declared width the cell
// was sized from.  A virtual table column may carry a value wider than declared (the full
// source value is returned by design) -- refuse to overrun it.  *pLen receives the copied
// byte count when non-NULL.
int32_t copyVarLenCellChecked(char* dst, int32_t type, const char* src, int32_t cap, int32_t* pLen) {
  int32_t bytes = calcStrBytesByType(type, (char*)src);
  // A negative length (blob header wider than int32 can express) would bypass a plain
  // upper-bound test and turn into a huge size_t in memcpy -- refuse it as well.
  if (bytes < 0 || bytes > cap) {
    qError("varlen value needs %d bytes, buffer width is %d", bytes, cap);
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }
  memcpy(dst, src, bytes);
  if (pLen != NULL) {
    *pLen = bytes;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t buildKeys(char* keyBuf, const SArray* pSortGroupCols, const SSDataBlock* pBlock, int32_t rowIndex) {
  uint32_t        colNum = pSortGroupCols->size;
  SColumnDataAgg* pColAgg = NULL;
  char*           isNull = keyBuf;
  char*           p = keyBuf + sizeof(int8_t) * colNum;

  for (int32_t i = 0; i < colNum; ++i) {
    const SColumn*         pCol = (SColumn*)TARRAY_GET_ELEM(pSortGroupCols, i);
    const SColumnInfoData* pColInfoData = TARRAY_GET_ELEM(pBlock->pDataBlock, pCol->slotId);
    if (pCol->slotId > pBlock->pDataBlock->size) continue;

    if (pBlock->pBlockAgg) pColAgg = &pBlock->pBlockAgg[pCol->slotId];

    if (colDataIsNull(pColInfoData, pBlock->info.rows, rowIndex, pColAgg)) {
      isNull[i] = 1;
    } else {
      isNull[i] = 0;
      const char* val = colDataGetData(pColInfoData, rowIndex);
      if (IS_VAR_DATA_TYPE(pCol->type)) {
        // The key buffer is sized by the declared key widths (see extractKeysLen); a
        // virtual table column may carry a value wider than declared (the full source
        // value is returned by design) -- refuse to overrun it.  Error codes are
        // negative by TAOS_DEF_ERROR_CODE convention, so the sign test in
        // tsortCompAndBuildKeys catches this directly.
        int32_t len = calcStrBytesByType(pCol->type, (char*)val);
        if (len < 0 || len > pCol->bytes) {
          qError("buildKeys key needs %d bytes, buffer width is %d", len, pCol->bytes);
          return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
        }
        memcpy(p, val, len);
        p += len;
      } else {
        memcpy(p, val, pCol->bytes);
        p += pCol->bytes;
      }
    }
  }
  return (int32_t)(p - keyBuf);
}

uint64_t calcGroupId(char* pData, int32_t len) {
  /*
   * The id only names a group inside this query (block packing and result display). It is never
   * persisted and no result depends on its exact value, only on it being the same for the same
   * key. A 64-bit murmur is that and is far cheaper than the MD5 this used to be: a
   * high-cardinality group-by calls this once per group run, so the digest was a measurable
   * share of the query.
   */
  uint64_t id = MurmurHash3_64(pData, (uint32_t)len);
  return id == 0 ? 1 : id;
}

SNodeList* makeColsNodeArrFromSortKeys(SNodeList* pSortKeys) {
  SNode*     node;
  SNodeList* ret = NULL;
  FOREACH(node, pSortKeys) {
    SOrderByExprNode* pSortKey = (SOrderByExprNode*)node;
    int32_t           code = nodesListMakeAppend(&ret, pSortKey->pExpr);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      terrno = code;
      return NULL;
    }
  }
  return ret;
}

int32_t extractKeysLen(const SArray* keys, int32_t* pLen) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t len = 0;
  int32_t keyNum = taosArrayGetSize(keys);
  for (int32_t i = 0; i < keyNum; ++i) {
    SColumn* pCol = (SColumn*)taosArrayGet(keys, i);
    QUERY_CHECK_NULL(pCol, code, lino, _end, terrno);
    len += pCol->bytes;
  }
  len += sizeof(int8_t) * keyNum;  // null flag
  *pLen = len;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t cacheAnalysisGroupKeys(SExprInfo* pExprs, int32_t numOfExprs, SSDataBlock* pInput, SSDataBlock* pOutput,
                               SSDataBlock** ppKeys) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (*ppKeys != NULL) {
    blockDataCleanup(*ppKeys);
  }
  for (int32_t i = 0; i < numOfExprs; ++i) {
    SExprInfo* pExpr = &pExprs[i];
    if (pExpr->pExpr->nodeType != QUERY_NODE_FUNCTION ||
        pExpr->pExpr->_function.functionType != FUNCTION_TYPE_GROUP_KEY) {
      continue;
    }
    if (*ppKeys == NULL) {
      code = createOneDataBlock(pOutput, false, ppKeys);
      if (code != TSDB_CODE_SUCCESS) return code;
      code = blockDataEnsureCapacity(*ppKeys, 1);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    SColumnInfoData* pSrc = taosArrayGet(pInput->pDataBlock, pExpr->base.pParam[0].pCol->slotId);
    SColumnInfoData* pDst = taosArrayGet((*ppKeys)->pDataBlock, pExpr->base.resSchema.slotId);
    bool             isNull = colDataIsNull_s(pSrc, 0);
    code = colDataSetVal(pDst, 0, isNull ? NULL : colDataGetData(pSrc, 0), isNull);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  if (*ppKeys != NULL) {
    (*ppKeys)->info.rows = 1;
  }
  return code;
}

int32_t fillAnalysisGroupKeys(SExprInfo* pExprs, int32_t numOfExprs, SSDataBlock* pKeys, SSDataBlock* pOutput) {
  if (pKeys == NULL || pOutput->info.rows == 0) {
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < numOfExprs; ++i) {
    SExprInfo* pExpr = &pExprs[i];
    if (pExpr->pExpr->nodeType != QUERY_NODE_FUNCTION ||
        pExpr->pExpr->_function.functionType != FUNCTION_TYPE_GROUP_KEY) {
      continue;
    }
    int32_t          slot = pExpr->base.resSchema.slotId;
    SColumnInfoData* pSrc = taosArrayGet(pKeys->pDataBlock, slot);
    SColumnInfoData* pDst = taosArrayGet(pOutput->pDataBlock, slot);
    if (colDataIsNull_s(pSrc, 0)) {
      colDataSetNItemsNull(pDst, 0, pOutput->info.rows);
    } else {
      int32_t code = colDataSetNItems(pDst, 0, colDataGetData(pSrc, 0), pOutput->info.rows, 1, false);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t parseErrorMsgFromAnalyticServer(SJson* pJson, const char* typeStr, const char* pId) {
  int32_t code = TSDB_CODE_ANA_ANODE_RETURN_ERROR;
  char*   pMsg = NULL;
  if (pJson == NULL) {
    return code;
  }

  int32_t ret = tjsonDupStringValue(pJson, "msg", &pMsg);
  if (ret == 0 && pMsg != NULL) {
    qError("%s failed to exec %s operation, msg:%s", pId, typeStr, pMsg);
    if (strstr(pMsg, "white noise") != NULL) {
      code = TSDB_CODE_ANA_WN_DATA;
    } else if (strstr(pMsg, "white-noise") != NULL) {
      code = TSDB_CODE_ANA_WN_DATA;
    } else if (strstr(pMsg, "[Errno 111] Connection refused") != NULL) {
      code = TSDB_CODE_ANA_ALGO_NOT_LOAD;
    } else if (strstr(pMsg, "failed to load model") != NULL) {
      code = TSDB_CODE_ANA_ALGO_NOT_LOAD;
    }
  } else {
    qError("%s failed to extract msg from server, unknown error", pId);
  }

  taosMemoryFreeClear(pMsg);
  return code;
}


int32_t createExprSubQResBlock(SSDataBlock** ppBlock, SDataType* pResType, int32_t cols) {
  int32_t code = 0;
  SSDataBlock* pBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
  if (pBlock == NULL) {
    return terrno;
  }

  pBlock->pDataBlock = taosArrayInit(cols, sizeof(SColumnInfoData));
  if (pBlock->pDataBlock == NULL) {
    code = terrno;
    taosMemoryFree(pBlock);
    return code;
  }

  for (int32_t i = 0; i < cols; ++i) {
    SColumnInfoData idata = {0};
    if (pResType) {
      idata = createColumnInfoData(pResType->type, pResType->bytes, 0);
      idata.info.scale = pResType->scale;
      idata.info.precision = pResType->precision;
    }
    
    code = blockDataAppendColInfo(pBlock, &idata);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      blockDataDestroy(pBlock);
      *ppBlock = NULL;
      return code;
    }
  }

  *ppBlock = pBlock;

  return code;
}


int32_t extractSingleRspBlock(SRetrieveTableRsp* pRetrieveRsp, int32_t rspLen, SSDataBlock* pb, bool dynamicSchema) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  void*   decompBuf = NULL;

  char* pStart = pRetrieveRsp->data;

#if defined(BUILD_TEST)
  if (TSDB_CODE_SUCCESS != g_execUtilTestExtractSingleRspBlockFailCode) {
    code = g_execUtilTestExtractSingleRspBlockFailCode;
    g_execUtilTestExtractSingleRspBlockFailCode = TSDB_CODE_SUCCESS;
    goto _end;
  }
#endif

  if (rspLen < (int32_t)sizeof(*pRetrieveRsp) + PAYLOAD_PREFIX_LEN || pRetrieveRsp->numOfBlocks != 1) {
    code = TSDB_CODE_INVALID_MSG;
    goto _end;
  }
  int32_t payloadLen = rspLen - (int32_t)sizeof(*pRetrieveRsp);
  if (pRetrieveRsp->compLen <= 0 || pRetrieveRsp->compLen > payloadLen || pRetrieveRsp->payloadLen <= 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _end;
  }

  int32_t compLen = 0;
  memcpy(&compLen, pStart, sizeof(compLen));
  pStart += sizeof(int32_t);

  int32_t rawLen = 0;
  memcpy(&rawLen, pStart, sizeof(rawLen));
  pStart += sizeof(int32_t);
  QUERY_CHECK_CONDITION((compLen > 0 && rawLen > 0 && compLen <= rawLen &&
                         compLen <= payloadLen - PAYLOAD_PREFIX_LEN &&
                         (pRetrieveRsp->compressed || compLen == rawLen) &&
                         pRetrieveRsp->payloadLen >= rawLen), code, lino, _end, TSDB_CODE_INVALID_MSG);

  if (pRetrieveRsp->compressed && (compLen < rawLen)) {
    decompBuf = taosMemoryMalloc((size_t)rawLen);
    QUERY_CHECK_NULL(decompBuf, code, lino, _end, terrno);
    int32_t t = tsDecompressString(pStart, compLen, 1, decompBuf, rawLen, ONE_STAGE_COMP, NULL, 0);
    QUERY_CHECK_CONDITION((t == rawLen), code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    pStart = decompBuf;
  }

  size_t expectedCols = taosArrayGetSize(pb->pDataBlock);
  bool nullWireColumn = false;
  if (!dynamicSchema && expectedCols == 1) {
    code = blockIsSingleNullColumnEncoded(pStart, (size_t)rawLen, &nullWireColumn);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  if (dynamicSchema || nullWireColumn) blockDataFreeRes(pb);
  code = blockDecodeInternalBounded(pb, pStart, (size_t)rawLen, NULL);
  if (code == TSDB_CODE_SUCCESS && expectedCols > 0 && taosArrayGetSize(pb->pDataBlock) != expectedCols) {
    code = TSDB_CODE_INVALID_MSG;
  }

_end:
  taosMemoryFree(decompBuf);
  if (code != TSDB_CODE_SUCCESS) {
    // The response block is created and destroyed by the caller on both
    // success and failure paths.
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t setValueFromResBlock(STaskSubJobCtx* ctx, SValueNode* pRes, SSDataBlock* pBlock) {
  int32_t code = 0;
  bool needFree = true;
  int32_t colNum = taosArrayGetSize(pBlock->pDataBlock);
  if (NULL == pBlock->pDataBlock || 1 > colNum || pBlock->info.rows > 1) {
    qError("%s invalid scl fetch res block, pDataBlock:%p, colNum:%d, rows:%" PRId64, 
      ctx->idStr, pBlock->pDataBlock, colNum, pBlock->info.rows);
    return TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_ROWS;
  }
  
  pRes->flag &= (~VALUE_FLAG_VAL_UNSET);
  pRes->translate = true;
  // Reset isNull so a previously-NULL placeholder (e.g. from an earlier
  // stream event whose subquery returned no rows) isn't re-emitted as
  // NULL when this fetch produced a real value.
  pRes->isNull = false;

  // For variable-length / DECIMAL types, datum.p owns a heap buffer that
  // was transferred from the response block on the previous fetch.  In
  // stream mode this function is called per trigger event, so free the
  // prior buffer before nodesSetValueNodeValueExt overwrites datum.p,
  // otherwise we leak one buffer per event.
  if (IS_VAR_DATA_TYPE(pRes->node.resType.type) ||
      pRes->node.resType.type == TSDB_DATA_TYPE_DECIMAL) {
    taosMemoryFreeClear(pRes->datum.p);
  }

  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, 0);
  if (colDataIsNull_s(pCol, 0)) {
    pRes->isNull = true;
  } else {
    code = nodesSetValueNodeValueExt(pRes, colDataGetData(pCol, 0), &needFree);
  }

  if (!needFree) {
    pCol->pData = NULL;
  }

  return code;
}

void handleRemoteValueRes(SScalarFetchParam* pParam, STaskSubJobCtx* ctx, SRetrieveTableRsp* pRsp, bool* fetchDone) {
  SSDataBlock*      pResBlock = NULL;
  SExecTaskInfo*    pTaskInfo = ctx->pTaskInfo;
  SRemoteValueNode* pRemote = (SRemoteValueNode*)pParam->pRes;

  qDebug("%s scl fetch value rsp received, subQIdx:%d, rows:%" PRId64 , ctx->idStr, pParam->subQIdx, pRsp->numOfRows);

  if (IS_STREAM_MODE(pTaskInfo)) {
    SNode** ppRes = taosArrayGet(ctx->subResNodes, pParam->subQIdx);
    if (NULL == *ppRes && 0 == pRsp->numOfRows) {
      // First-call empty result: keep node type as REMOTE_VALUE so the
      // scalar walker re-dispatches sclWalkRemoteValue per evaluation.
      pRemote->val.isNull = true;
      pRemote->val.translate = true;
      pRemote->val.flag &= (~VALUE_FLAG_VAL_UNSET);
      taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
    } else if (pRsp->numOfRows > 0 || pRsp->numOfBlocks > 0) {
      ctx->code = createExprSubQResBlock(&pResBlock, &((SRemoteValueNode*)pParam->pRes)->val.node.resType, 1);
      if (TSDB_CODE_SUCCESS == ctx->code) {
        ctx->code = blockDataEnsureCapacity(pResBlock, 1);
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        ctx->code = extractSingleRspBlock(pRsp, ctx->rspLen, pResBlock, false);
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        ctx->code = setValueFromResBlock(ctx, &pRemote->val, pResBlock);
        pRemote->val.node.type = QUERY_NODE_REMOTE_VALUE;
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
      }

      blockDataDestroy(pResBlock);
    } else if (NULL != *ppRes && 0 == pRsp->numOfRows) {
      pRsp->completed = true;
    }

    *fetchDone = (TSDB_CODE_SUCCESS != ctx->code || pRsp->completed) ? true : false;

    if (!(*fetchDone)) {
      int32_t code = sendFetchRemoteNodeReq(ctx, pParam->subQIdx, pParam->pRes, false);
      if (TSDB_CODE_SUCCESS != code) {
        ctx->code = code;
        *fetchDone = true;
      }
    }

    return;
  }

  *fetchDone = true;

  if (pRsp->numOfRows > 1 || pRsp->numOfBlocks > 1 || !pRsp->completed) {
    qError("%s invalid scl value fetch rsp received, subQIdx:%d, rows:%" PRId64 ", blocks:%d, completed:%d", 
      ctx->idStr, pParam->subQIdx, pRsp->numOfRows, pRsp->numOfBlocks, pRsp->completed);
    ctx->code = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_ROWS;

    return;
  }

  if (1 != pRsp->numOfCols && pRsp->numOfRows > 0) {
    qError("%s invalid scl value fetch rsp received, subQIdx:%d, cols:%" PRId64, ctx->idStr, pParam->subQIdx, pRsp->numOfCols);
    ctx->code = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_COLS;

    return;
  }

  if (0 == pRsp->numOfRows) {
    pRemote->val.node.type = QUERY_NODE_VALUE;
    pRemote->val.flag |= VALUE_FLAG_REMOTE_PLAN;
    pRemote->val.isNull = true;
    pRemote->val.translate = true;
    pRemote->val.flag &= (~VALUE_FLAG_VAL_UNSET);
    taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);

    return;
  }
  
  ctx->code = createExprSubQResBlock(&pResBlock, &((SRemoteValueNode*)pParam->pRes)->val.node.resType, 1);
  if (TSDB_CODE_SUCCESS == ctx->code) {
    ctx->code = blockDataEnsureCapacity(pResBlock, 1);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    ctx->code = extractSingleRspBlock(pRsp, ctx->rspLen, pResBlock, false);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    ctx->code = setValueFromResBlock(ctx, &pRemote->val, pResBlock);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    pRemote->val.node.type = QUERY_NODE_VALUE;
    pRemote->val.flag |= VALUE_FLAG_REMOTE_PLAN;
    taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
  }

  blockDataDestroy(pResBlock);  
}


static int32_t setValueListFromResBlock(char* idStr, SRemoteValueListNode* pRes, SSDataBlock* pBlock) {
  int32_t code = 0, lino = 0;
  int32_t colNum = taosArrayGetSize(pBlock->pDataBlock);
  if (NULL == pBlock->pDataBlock || 1 != colNum) {
    qError("%s invalid scl fetch res block, pDataBlock:%p, colNum:%d", idStr, pBlock->pDataBlock, colNum);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pRes->hasValue = true;

  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, 0);
  TAOS_CHECK_EXIT(scalarBuildRemoteListHash(idStr, pRes, pCol, pBlock->info.rows));

_exit:

  if (code) {
    qError("%s %s failed with error: %s", idStr, __func__, tstrerror(code));
  }

  return code;
}

int32_t qApplyRemoteValueListRspBlock(char* idStr, SRemoteValueListNode* pRemote, SRetrieveTableRsp* pRsp,
                                  int32_t rspLen, bool* fetchDone) {
  int32_t code = TSDB_CODE_SUCCESS;
  SSDataBlock* pResBlock = NULL;

  if (pRsp->numOfRows > 0) {
    if (1 != pRsp->numOfCols) {
      qError("%s invalid value list fetch response, cols:%d", idStr, (int32_t)pRsp->numOfCols);
      code = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_COLS;
      *fetchDone = true;
      return code;
    }

    code = createExprSubQResBlock(&pResBlock, &pRemote->node.resType, 1);
    if (TSDB_CODE_SUCCESS == code) {
      code = blockDataEnsureCapacity(pResBlock, pRsp->numOfRows);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = extractSingleRspBlock(pRsp, rspLen, pResBlock, false);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = setValueListFromResBlock(idStr, pRemote, pResBlock);
    }
    if (TSDB_CODE_SUCCESS == code && pRsp->completed) {
      pRemote->flag &= (~VALUELIST_FLAG_VAL_UNSET);
    }

    blockDataDestroy(pResBlock);
  } else if (0 == pRsp->numOfRows && pRsp->completed) {
    if (!pRemote->hasValue) {
      code = scalarBuildRemoteListHash(idStr, pRemote, NULL, 0);
    }
    if (TSDB_CODE_SUCCESS == code) {
      pRemote->flag &= (~VALUELIST_FLAG_VAL_UNSET);
    }
  }
  *fetchDone = code != TSDB_CODE_SUCCESS || pRsp->completed;
  return code;
}

void handleRemoteValueListRes(SScalarFetchParam* pParam, STaskSubJobCtx* ctx, SRetrieveTableRsp* pRsp, bool* fetchDone) {
  SRemoteValueListNode* pRemote = (SRemoteValueListNode*)pParam->pRes;
  SExecTaskInfo* pTaskInfo = ctx->pTaskInfo;

  qDebug("%s scl fetch valueList rsp received, subQIdx:%d, rows:%" PRId64 , ctx->idStr, pParam->subQIdx, pRsp->numOfRows);

  ctx->code = qApplyRemoteValueListRspBlock(ctx->idStr, pRemote, pRsp, ctx->rspLen, fetchDone);
  if (IS_STREAM_MODE(pTaskInfo) && 0 == pRsp->numOfRows) {
    if (!pRemote->hasValue) {
      ctx->code = scalarBuildRemoteListHash(ctx->idStr, pRemote, NULL, 0);
    }
    if (TSDB_CODE_SUCCESS == ctx->code) {
      pRemote->flag &= (~VALUELIST_FLAG_VAL_UNSET);
    }

    pRsp->completed = true;
  }

  if (ctx->code == TSDB_CODE_SUCCESS && pRsp->completed) {
    taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
  }
  *fetchDone = (TSDB_CODE_SUCCESS != ctx->code || pRsp->completed) ? true : false;

  if (!(*fetchDone)) {
    int32_t code = sendFetchRemoteNodeReq(ctx, pParam->subQIdx, pParam->pRes, false);
    if (TSDB_CODE_SUCCESS != code) {
      ctx->code = code;
      *fetchDone = true;
    }
  }
}

int32_t setRowHasNullFromResBlock(STaskSubJobCtx* ctx, bool* hasNull, SSDataBlock* pBlock) {
  int32_t code = 0;
  int32_t colNum = taosArrayGetSize(pBlock->pDataBlock);
  if (2 != colNum) {
    qError("%s invalid scl fetch res block, colNum:%d", ctx->idStr, colNum);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, 1);
  if (colDataIsNull_s(pCol, 0)) {
    qError("%s invalid has_null res since it is null", ctx->idStr);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  } else {
    *hasNull = *(bool*)colDataGetData(pCol, 0);
  }

  return code;
}

void handleRemoteRowRes(SScalarFetchParam* pParam, STaskSubJobCtx* ctx, SRetrieveTableRsp* pRsp, bool* fetchDone) {
  SSDataBlock* pResBlock = NULL;
  SExecTaskInfo* pTaskInfo = ctx->pTaskInfo;

  qDebug("%s scl fetch row rsp received, subQIdx:%d, rows:%" PRId64 , ctx->idStr, pParam->subQIdx, pRsp->numOfRows);

  SRemoteRowNode* pRemote = (SRemoteRowNode*)pParam->pRes;

  if (IS_STREAM_MODE(pTaskInfo)) {
    SNode** ppRes = taosArrayGet(ctx->subResNodes, pParam->subQIdx);
    if (NULL == *ppRes && 0 == pRsp->numOfRows) {
      pRemote->valSet = true;
      pRemote->hasValue = false;
      pRemote->hasNull = false;
      pRemote->val.isNull = true;
      pRemote->val.translate = true;
      pRemote->val.flag &= (~VALUE_FLAG_VAL_UNSET);
      taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
    } else if (pRsp->numOfRows > 0 || pRsp->numOfBlocks > 0) {
      if (2 != pRsp->numOfCols) {
        qError("%s invalid scl fetch row rsp received, subQIdx:%d, cols:%" PRId64, ctx->idStr, pParam->subQIdx, pRsp->numOfCols);
        ctx->code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        *fetchDone = true;
        return;
      }

      ctx->code = createExprSubQResBlock(&pResBlock, &pRemote->val.node.resType, 1);
      if (TSDB_CODE_SUCCESS == ctx->code) {
        SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_BOOL, tDataTypes[TSDB_DATA_TYPE_BOOL].bytes, 0);
        ctx->code = blockDataAppendColInfo(pResBlock, &idata);
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        ctx->code = blockDataEnsureCapacity(pResBlock, 1);
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        ctx->code = extractSingleRspBlock(pRsp, ctx->rspLen, pResBlock, false);
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        ctx->code = setValueFromResBlock(ctx, &pRemote->val, pResBlock);
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        ctx->code = setRowHasNullFromResBlock(ctx, &pRemote->hasNull, pResBlock);
      }
      if (TSDB_CODE_SUCCESS == ctx->code) {
        pRemote->valSet = true;
        pRemote->hasValue = true;
        pRemote->val.node.type = QUERY_NODE_REMOTE_ROW;
        taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
      }

#if defined(BUILD_TEST)
      if (NULL != pResBlock) {
        ++g_execUtilTestHandleRemoteRowResDestroyCount;
      }
#endif
      blockDataDestroy(pResBlock);
      pResBlock = NULL;
    } else if (NULL != *ppRes && 0 == pRsp->numOfRows) {
      // EOF after data in stream mode: keep the node typed as REMOTE_ROW
      // (do NOT rewrite to QUERY_NODE_VALUE) so the next per-event walker
      // pass re-dispatches the case in sclInitParam and re-fires the
      // fetch; otherwise > ANY / row subqueries would permanently replay
      // the previous event's value.
      pRsp->completed = true;
    }

    *fetchDone = (TSDB_CODE_SUCCESS != ctx->code || pRsp->completed) ? true : false;

    if (!(*fetchDone)) {
      ctx->code = sendFetchRemoteNodeReq(ctx, pParam->subQIdx, pParam->pRes, false);
      if (TSDB_CODE_SUCCESS != ctx->code) {
        *fetchDone = true;
      }
    }

    return;
  }

  *fetchDone = true;

  if (pRsp->numOfRows > 1 || pRsp->numOfBlocks > 1 || !pRsp->completed) {
    qError("%s invalid scl fetch row rsp received, subQIdx:%d, rows:%" PRId64 ", blocks:%d, completed:%d",
      ctx->idStr, pParam->subQIdx, pRsp->numOfRows, pRsp->numOfBlocks, pRsp->completed);
    ctx->code = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_ROWS;

    return;
  }

  if (0 == pRsp->numOfRows) {
    pRemote->valSet = true;
    pRemote->hasValue = false;
    pRemote->hasNull = false;
    pRemote->val.isNull = true;
    pRemote->val.translate = true;
    pRemote->val.flag &= (~VALUE_FLAG_VAL_UNSET);
    taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);

    return;
  }

  if (2 != pRsp->numOfCols) {
    qError("%s invalid scl fetch row rsp received, subQIdx:%d, cols:%" PRId64, ctx->idStr, pParam->subQIdx, pRsp->numOfCols);
    ctx->code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;

    return;
  }

  ctx->code = createExprSubQResBlock(&pResBlock, &pRemote->val.node.resType, 1);
  if (TSDB_CODE_SUCCESS == ctx->code) {
    SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_BOOL, tDataTypes[TSDB_DATA_TYPE_BOOL].bytes, 0);
    ctx->code = blockDataAppendColInfo(pResBlock, &idata);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    ctx->code = blockDataEnsureCapacity(pResBlock, 1);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    ctx->code = extractSingleRspBlock(pRsp, ctx->rspLen, pResBlock, false);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    ctx->code = setValueFromResBlock(ctx, &pRemote->val, pResBlock);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    ctx->code = setRowHasNullFromResBlock(ctx, &pRemote->hasNull, pResBlock);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
  }
  if (TSDB_CODE_SUCCESS == ctx->code) {
    pRemote->valSet = true;
    pRemote->hasValue = true;
  }

#if defined(BUILD_TEST)
  if (NULL != pResBlock) {
    ++g_execUtilTestHandleRemoteRowResDestroyCount;
  }
#endif
  blockDataDestroy(pResBlock);
  pResBlock = NULL;
}


int32_t setZeroRowsResValue(STaskSubJobCtx* ctx, SValueNode* pRes, int32_t rows) {
  pRes->node.type = QUERY_NODE_VALUE;
  pRes->flag &= (~VALUE_FLAG_VAL_UNSET);
  pRes->translate = true;
  
  return nodesSetValueNodeValue(pRes, &rows);
}

void handleRemoteZeroRowsRes(SScalarFetchParam* pParam, STaskSubJobCtx* ctx, SRetrieveTableRsp* pRsp, bool* fetchDone) {
  SRemoteZeroRowsNode* pRemote = (SRemoteZeroRowsNode*)pParam->pRes;
  SExecTaskInfo* pTaskInfo = ctx->pTaskInfo;

  qDebug("%s scl fetch zeroRows rsp received, subQIdx:%d, rows:%" PRId64 , ctx->idStr, pParam->subQIdx, pRsp->numOfRows);

  int32_t resRows = (pRsp->numOfRows > 0) ? 1 : 0;
  if (resRows > 0 || pRsp->completed) {
    ctx->code = setZeroRowsResValue(ctx, &pRemote->val, resRows);
    if (TSDB_CODE_SUCCESS == ctx->code) {
      taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
    }

    *fetchDone = true;
  } else {
    *fetchDone = false;
  }

  if (IS_STREAM_MODE(pTaskInfo) && 0 == pRsp->numOfRows) {
    ctx->code = setZeroRowsResValue(ctx, &pRemote->val, 0);
    if (TSDB_CODE_SUCCESS == ctx->code) {
      taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
    }

    pRsp->completed = true;
    *fetchDone = true;
  }

  if (!(*fetchDone)) {
    int32_t code = sendFetchRemoteNodeReq(ctx, pParam->subQIdx, pParam->pRes, false);
    if (TSDB_CODE_SUCCESS != code) {
      ctx->code = code;
      *fetchDone = true;
    }
  }
}



static int32_t setTableFromResBlock(SRemoteTableNode* pRes, SSDataBlock** ppBlock) {
  int32_t code = 0, lino = 0;

  if (NULL == pRes->pResBlks) {
    pRes->pResBlks = taosArrayInit(10, POINTER_BYTES);
    TSDB_CHECK_NULL(pRes->pResBlks, code, lino, _exit, terrno);
    pRes->flag |= REMOTE_TABLE_FLAG_RES_ALLOCED;
  }

  TSDB_CHECK_NULL(taosArrayPush(pRes->pResBlks, ppBlock), code, lino, _exit, terrno);

_exit:

  if (code) {
    blockDataDestroy(*ppBlock);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  *ppBlock = NULL;

  return code;
}

int32_t qApplyRemoteTableRspBlock(char* idStr, SRemoteTableNode* pRemote, SRetrieveTableRsp* pRsp,
                                  int32_t rspLen, bool* fetchDone) {
  int32_t code = TSDB_CODE_SUCCESS;
  SSDataBlock* pResBlock = NULL;

  if (pRsp->numOfRows > 0) {
    code = createExprSubQResBlock(&pResBlock, NULL, pRemote->resCols);
    if (TSDB_CODE_SUCCESS == code) {
      code = extractSingleRspBlock(pRsp, rspLen, pResBlock, true);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = setTableFromResBlock(pRemote, &pResBlock);
    }
    if (TSDB_CODE_SUCCESS == code && pRsp->completed) {
      pRemote->flag &= (~REMOTE_TABLE_FLAG_VAL_UNSET);
    }

    blockDataDestroy(pResBlock);
  } else if (0 == pRsp->numOfRows && pRsp->completed) {
    pRemote->flag &= (~REMOTE_TABLE_FLAG_VAL_UNSET);
  }
  *fetchDone = code != TSDB_CODE_SUCCESS || pRsp->completed;
  return code;
}

void handleRemoteTableRes(SScalarFetchParam* pParam, STaskSubJobCtx* ctx, SRetrieveTableRsp* pRsp, bool* fetchDone) {
  SRemoteTableNode* pRemote = (SRemoteTableNode*)pParam->pRes;

  qDebug("%s scl fetch remoteTable rsp received, subQIdx:%d, rows:%" PRId64 ", cols:%" PRId64, ctx->idStr, pParam->subQIdx, pRsp->numOfRows, pRsp->numOfCols);

  ctx->code = qApplyRemoteTableRspBlock(ctx->idStr, pRemote, pRsp, ctx->rspLen, fetchDone);
  if (ctx->code == TSDB_CODE_SUCCESS && pRsp->completed) {
    taosArraySet(ctx->subResNodes, pParam->subQIdx, &pParam->pRes);
  }
  *fetchDone = (TSDB_CODE_SUCCESS != ctx->code || pRsp->completed) ? true : false;

  if (!(*fetchDone)) {
    int32_t code = sendFetchRemoteNodeReq(ctx, pParam->subQIdx, pParam->pRes, false);
    if (TSDB_CODE_SUCCESS != code) {
      ctx->code = code;
      *fetchDone = true;
    }
  }
}


// Releases the transport handle of the fetch request that this response completes. Every request
// owns exactly one handle (see SScalarFetchParam), so the handle is released even when the sub-job
// context has already been destroyed.
static void remoteFetchReleaseHandle(SScalarFetchParam* pParam, const char* idStr) {
  if (pParam->transId <= 0) {
    return;
  }

  int32_t ret = asyncFreeConnById(pParam->pTransporter, pParam->transId);
  if (ret != 0) {
    qWarn("%s failed to free subQ rpc handle, code:%s, subQIdx:%d, sid:%" PRId64, idStr != NULL ? idStr : "remote fetch",
          tstrerror(ret), pParam->subQIdx, pParam->transId);
  }
  pParam->transId = 0;
}

int32_t remoteFetchCallBack(void* param, SDataBuf* pMsg, int32_t code) {
  taosMemoryFreeClear(pMsg->pEpSet);

  SScalarFetchParam* pParam = (SScalarFetchParam*)param;
  STaskSubJobCtx* ctx = taosAcquireRef(fetchObjRefPool, pParam->subJobRefId);
  if (ctx == NULL) {
    qWarn("failed to acquire subJobCtx, since it may have been released, refId:%" PRIu64, pParam->subJobRefId);
    remoteFetchReleaseHandle(pParam, NULL);
    taosMemoryFree(pMsg->pData);
    return TSDB_CODE_SUCCESS;
  }

  // Copy idStr to a local buffer immediately. ctx->idStr points into the task
  // memory pool which may be freed by doDestroyTask on a concurrent thread
  // after the ref is acquired but before the log calls below execute.
  char idStr[64];
  tstrncpy(idStr, ctx->idStr, sizeof(idStr));

  qDebug("%s subQIdx %d got rsp, blockIdx:%" PRId64 ", code:%d, rsp:%p", idStr, pParam->subQIdx, ctx->blockIdx, code, pMsg->pData);

  remoteFetchReleaseHandle(pParam, idStr);

  if (0 == code && (NULL == pMsg->pData || pMsg->len < (int32_t)sizeof(SRetrieveTableRsp))) {
    qError("%s invalid rsp msg, msgType:%d, len:%d", idStr, pMsg->msgType, pMsg->len);
    code = TSDB_CODE_QRY_INVALID_MSG;
  }

  if (code == TSDB_CODE_SUCCESS) {
    ctx->rspLen = pMsg->len;
    SRetrieveTableRsp* pRsp = pMsg->pData;
    pRsp->numOfRows = htobe64(pRsp->numOfRows);
    pRsp->compLen = htonl(pRsp->compLen);
    pRsp->payloadLen = htonl(pRsp->payloadLen);
    pRsp->numOfCols = htonl(pRsp->numOfCols);
    pRsp->useconds = htobe64(pRsp->useconds);
    pRsp->numOfBlocks = htonl(pRsp->numOfBlocks);

    qDebug("%s subQIdx %d blockIdx:%" PRIu64 " rsp detail, numOfBlocks:%d, numOfRows:%" PRId64 ", numOfCols:%" PRId64 ", completed:%d", 
      idStr, pParam->subQIdx, ctx->blockIdx, pRsp->numOfBlocks, pRsp->numOfRows, pRsp->numOfCols, pRsp->completed);

    ctx->blockIdx++;

    switch (nodeType(pParam->pRes)) {
      case QUERY_NODE_REMOTE_VALUE: {
        bool fetchDone = false;
        handleRemoteValueRes(pParam, ctx, pRsp, &fetchDone);
        qDebug("%s subQIdx %d handle remote value, fetchDone:%d", idStr, pParam->subQIdx, fetchDone);
        if (!fetchDone) {
          goto _exit;
        }
        break;
      }
      case QUERY_NODE_REMOTE_VALUE_LIST: {
        bool fetchDone = false;
        handleRemoteValueListRes(pParam, ctx, pRsp, &fetchDone);
        qDebug("%s subQIdx %d handle remote value list finished, fetchDone:%d", idStr, pParam->subQIdx, fetchDone);
        if (!fetchDone) {
          goto _exit;
        }
        break;
      }  
      case QUERY_NODE_REMOTE_ROW: {
        bool fetchDone = false;
        handleRemoteRowRes(pParam, ctx, pRsp, &fetchDone);
        qDebug("%s subQIdx %d handle remote row finished, fetchDone:%d", idStr, pParam->subQIdx, fetchDone);
        if (!fetchDone) {
          goto _exit;
        }
        break;
      }
      case QUERY_NODE_REMOTE_ZERO_ROWS: {
        bool fetchDone = false;
        handleRemoteZeroRowsRes(pParam, ctx, pRsp, &fetchDone);
        qDebug("%s subQIdx %d handle remote zeroRows finished, fetchDone:%d", idStr, pParam->subQIdx, fetchDone);
        if (!fetchDone) {
          goto _exit;
        }
        break;
      }
      case QUERY_NODE_REMOTE_TABLE: {
        bool fetchDone = false;
        handleRemoteTableRes(pParam, ctx, pRsp, &fetchDone);
        qDebug("%s subQIdx %d handle remote table finished, fetchDone:%d", idStr, pParam->subQIdx, fetchDone);
        if (!fetchDone) {
          goto _exit;
        }
        break;
      }
      default:
        qError("%s invalid scl fetch res node %d, subQIdx:%d", idStr, nodeType(pParam->pRes), pParam->subQIdx);
        ctx->code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        break;
    }
  } else {
    ctx->code = rpcCvtErrCode(code);
    if (ctx->code != code) {
      qError("%s scl fetch rsp received, subQIdx:%d, error:%s, cvted error: %s", idStr, pParam->subQIdx,
             tstrerror(code), tstrerror(ctx->code));
    } else {
      qError("%s scl fetch rsp received, subQIdx:%d, error:%s", idStr, pParam->subQIdx, tstrerror(code));
    }
  }

  qDebug("%s subQIdx %d sem_post subQ ready", idStr, pParam->subQIdx);
  
  code = tsem_post(&ctx->ready);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to invoke post when scl fetch rsp is ready, code:%s", tstrerror(code));
  }

_exit:

  code = taosReleaseRef(fetchObjRefPool, pParam->subJobRefId);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  }

  taosMemoryFree(pMsg->pData);

  return code;
}

#define STREAM_TASK_REPLICA_NUM 5
#define STREAM_TASK_DEPLOY_NUM 3

bool streamCanForwardRunnerContext(const SStreamRuntimeInfo* pRuntime, const SStreamRuntimeFuncInfo* pInfo,
                                   int32_t msgType, bool reset) {
  if (pRuntime == NULL || pInfo == NULL || msgType != TDMT_STREAM_FETCH_FROM_RUNNER || !reset) return false;
  const SStreamRuntimeFuncInfo* pCanonical = &pRuntime->funcInfo;
  return pCanonical->isMultiGroupCalc && pInfo->isMultiGroupCalc && pInfo->pGroupCalcInfos != NULL &&
         pInfo->pGroupCalcInfos == pCanonical->pGroupCalcInfos &&
         pInfo->pGroupReadInfos == pCanonical->pGroupReadInfos && pInfo->pContextPolicy == pCanonical->pContextPolicy &&
         pInfo->pAncestorContext == pCanonical->pAncestorContext;
}

int32_t buildStreamRunnerFetchRtInfo(const SStreamRuntimeFuncInfo* pSrc, SStreamRuntimeFuncInfo* pDst) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (pSrc == NULL || pDst == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pDst = *pSrc;
  pDst->pStreamPesudoFuncVals = NULL;
  pDst->pGroupCalcOrder = NULL;
  pDst->pContextPolicy = NULL;
  pDst->pAncestorContext = NULL;

  if (pSrc->isMultiGroupCalc) {
    return tProjectStreamCalcContextForFetch(pSrc, true, false, &pDst->pContextPolicy, &pDst->pAncestorContext);
  }

  int32_t winNum = taosArrayGetSize(pSrc->pStreamPesudoFuncVals);
  if (pSrc->curIdx < 0 || pSrc->curIdx >= winNum) {
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SSTriggerCalcParam* pSrcParam = taosArrayGet(pSrc->pStreamPesudoFuncVals, pSrc->curIdx);
  QUERY_CHECK_NULL(pSrcParam, code, lino, _exit, terrno);

  pDst->pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  QUERY_CHECK_NULL(pDst->pStreamPesudoFuncVals, code, lino, _exit, terrno);

  SSTriggerCalcParam* pDstParam = taosArrayGet(pDst->pStreamPesudoFuncVals, 0);
  QUERY_CHECK_NULL(pDstParam, code, lino, _exit, terrno);

  tCopySTriggerCalcParamValues(pDstParam, pSrcParam);
  pDst->curIdx = 0;
  pDst->curOutIdx = 0;
  TAOS_CHECK_EXIT(
      tProjectStreamCalcContextForFetch(pSrc, false, false, &pDst->pContextPolicy, &pDst->pAncestorContext));
  if (pDst->pContextPolicy != NULL) {
    SStreamContextPolicyEntry* pEntry = taosArrayGet(pDst->pContextPolicy->pEntries, 0);
    QUERY_CHECK_NULL(pEntry, code, lino, _exit, TSDB_CODE_INVALID_PARA);
    pEntry->paramIndex = 0;
  }
  if (pDst->pAncestorContext != NULL) {
    SStreamAncestorParamContext* pParam = taosArrayGet(pDst->pAncestorContext->pParamContexts, 0);
    QUERY_CHECK_NULL(pParam, code, lino, _exit, TSDB_CODE_INVALID_PARA);
    pParam->paramIndex = 0;
    tSimpleHashCleanup(pDst->pAncestorContext->pParamIndex);
    pDst->pAncestorContext->pParamIndex = NULL;
    TAOS_CHECK_EXIT(tPrepareStreamAncestorParamIndex(pDst->pAncestorContext));
  }
  TAOS_CHECK_EXIT(tAdmitStreamContext(pDst->pContextPolicy, pDst->pAncestorContext,
                                      pDst->pContextPolicy != NULL || pDst->pAncestorContext != NULL));

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    cleanupStreamRunnerFetchRtInfo(pDst);
  }
  return code;
}

void cleanupStreamRunnerFetchRtInfo(SStreamRuntimeFuncInfo* pInfo) {
  if (pInfo == NULL) {
    return;
  }

  taosArrayDestroy(pInfo->pStreamPesudoFuncVals);
  pInfo->pStreamPesudoFuncVals = NULL;
  tDestroyStreamContextPolicy(&pInfo->pContextPolicy);
  tDestroyStreamAncestorContext(&pInfo->pAncestorContext);
}

int32_t sendFetchRemoteNodeReq(STaskSubJobCtx* ctx, int32_t subQIdx, SNode* pRes, bool reset) {
  int32_t                code = TSDB_CODE_SUCCESS;
  int32_t                lino = 0;
  int32_t                endpointIndex = subQIdx;
  SExecTaskInfo*         pTaskInfo = ctx->pTaskInfo;
  bool                   needStreamPesudoFuncVals = false;
  bool                   forwardContext = false;
  SStreamRuntimeFuncInfo rtInfo = {0};

  if (IS_STREAM_MODE(pTaskInfo)) {
    const SSubplan* plan = pTaskInfo->pSubplan;
    // The legacy stride indexes the endpoint list but does not bound the number of deployments.
    bool hasDeployCount = plan && plan->streamRunnerDeploys > 0;
    int32_t deploys = hasDeployCount ? plan->streamRunnerDeploys : STREAM_TASK_DEPLOY_NUM;
    int32_t replicas = plan && plan->streamRunnerReplicas > 0 ? plan->streamRunnerReplicas : STREAM_TASK_REPLICA_NUM;
    int32_t execId = pTaskInfo->pStreamRuntimeInfo->execId;
    int32_t deployId = execId / replicas;
    if (subQIdx < 0 || execId < 0 || (hasDeployCount && deployId >= deploys) ||
        subQIdx > (INT32_MAX - deployId) / deploys) {
      return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
    }
    endpointIndex = subQIdx * deploys + deployId;
  }

  if (endpointIndex < 0 || endpointIndex >= taosArrayGetSize(ctx->subEndPoints)) {
    return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
  }
  SDownstreamSourceNode* pSource = (SDownstreamSourceNode*)taosArrayGetP(ctx->subEndPoints, endpointIndex);
  if (NULL == pSource || 0 == pSource->fetchMsgType) {
    return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
  }

  SResFetchReq req = {0};
  req.header.vgId = pSource->addr.nodeId;
  req.sId = pSource->sId;
  req.clientId = pSource->clientId;
  req.taskId = pSource->taskId;
  req.srcTaskId = ctx->taskId;
  req.blockIdx = ctx->blockIdx;
  req.queryId = pSource->producerQueryId ? pSource->producerQueryId : ctx->queryId;
  req.execId = pSource->execId;
  req.allowFollowerRead = pSource->allowFollowerRead;

  if (IS_STREAM_MODE(pTaskInfo)) {
    SStreamRuntimeFuncInfo* pStream = GET_STM_RTINFO(pTaskInfo);
    req.queryId = pSource->clientId;
    // Use deterministic execId from stream runtime (unique per reader task execution)
    req.execId = pTaskInfo->pStreamRuntimeInfo->execId;
    forwardContext =
        streamCanForwardRunnerContext(pTaskInfo->pStreamRuntimeInfo, pStream, pSource->fetchMsgType, reset);
    if (forwardContext || nodeType(pRes) == QUERY_NODE_REMOTE_TABLE) {
      req.pStRtFuncInfo = pStream;
    } else {
      code = buildStreamRunnerFetchRtInfo(pStream, &rtInfo);
      QUERY_CHECK_CODE(code, lino, _end);
      req.pStRtFuncInfo = &rtInfo;
    }
    req.reset = reset;
    req.forceFetchCompleted = (nodeType(pRes) == QUERY_NODE_REMOTE_VALUE || nodeType(pRes) == QUERY_NODE_REMOTE_ROW ||
                               nodeType(pRes) == QUERY_NODE_REMOTE_ZERO_ROWS);

    needStreamPesudoFuncVals = true;
  }

  int32_t msgSize = 0;
  void*   msg = NULL;
  if (forwardContext) {
    code = tBuildStreamRunnerFetchReq(&req, pTaskInfo->pStreamRuntimeInfo->pContextFrames, &msg, &msgSize);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    msgSize = tSerializeSResFetchReq(NULL, 0, &req, needStreamPesudoFuncVals, false);
    if (msgSize < 0) {
      code = msgSize;
      goto _end;
    }

    msg = taosMemoryCalloc(1, msgSize);
    if (NULL == msg) {
      code = terrno;
      goto _end;
    }

    msgSize = tSerializeSResFetchReq(msg, msgSize, &req, needStreamPesudoFuncVals, false);
    if (msgSize < 0) {
      taosMemoryFree(msg);
      code = msgSize;
      goto _end;
    }
  }

  qDebug("%s scl build fetch msg and send to nodeId:%d, ep:%s, clientId:0x%" PRIx64 " taskId:0x%" PRIx64
         ", execId:%d, blockIdx:%" PRId64 ", reset:%d",
         ctx->idStr, pSource->addr.nodeId, pSource->addr.epSet.eps[0].fqdn, pSource->clientId,
         pSource->taskId, req.execId, req.blockIdx, req.reset);

  // send the fetch remote task result reques
  SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (NULL == pMsgSendInfo) {
    taosMemoryFreeClear(msg);
    qError("%s prepare message %d failed", ctx->idStr, (int32_t)sizeof(SMsgSendInfo));
    code = terrno;
    goto _end;
  }

  SScalarFetchParam* param = taosMemoryCalloc(1, sizeof(SScalarFetchParam));
  if (NULL == param) {
    taosMemoryFreeClear(msg);
    taosMemoryFreeClear(pMsgSendInfo);
    qError("%s prepare param %d failed", ctx->idStr, (int32_t)sizeof(SScalarFetchParam));
    code = terrno;
    goto _end;
  }

  if (ctx->code) {
    qError("task has been killed, error:%s", tstrerror(ctx->code));
    taosMemoryFree(param);
    taosMemoryFreeClear(msg);
    taosMemoryFreeClear(pMsgSendInfo);
    code = ctx->code;
    goto _end;
  }

  param->subQIdx = subQIdx;
  param->pRes = pRes;
  param->subJobRefId = ctx->subJobRefId;
  param->transId = 0;
  param->pTransporter = ctx->rpcHandle;

  pMsgSendInfo->param = param;
  pMsgSendInfo->paramFreeFp = taosAutoMemoryFree;
  pMsgSendInfo->msgInfo.pData = msg;
  pMsgSendInfo->msgInfo.len = msgSize;
  pMsgSendInfo->msgType = pSource->fetchMsgType;
  pMsgSendInfo->fp = remoteFetchCallBack;
  pMsgSendInfo->requestId = ctx->queryId;

  // The transport stores the handle of this request into param->transId before the message can be
  // dispatched, so the response callback always releases the handle of the request it completes.
  code = asyncSendMsgToServer(ctx->rpcHandle, &pSource->addr.epSet, &param->transId, pMsgSendInfo);
  QUERY_CHECK_CODE(code, lino, _end);

_end:

  if (code != TSDB_CODE_SUCCESS) {
    qError("%s %s failed at line %d since %s", ctx->idStr, __func__, lino, tstrerror(code));
  }
  cleanupStreamRunnerFetchRtInfo(&rtInfo);

  return code;
}

int32_t fetchRemoteNodeImpl(STaskSubJobCtx* ctx, int32_t subQIdx, SNode* pRes) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  int32_t          retryCount = 0;
  const int32_t    maxRetries = 100;
  SExecTaskInfo*   pTask = (SExecTaskInfo*)ctx->pTaskInfo;
  bool             blocking = false;

_retry:
  ctx->blockIdx = 0;
  ctx->code = TSDB_CODE_SUCCESS;

  code = sendFetchRemoteNodeReq(ctx, subQIdx, pRes, true);
  QUERY_CHECK_CODE(code, lino, _end);

  if (!blocking && pTask->pWorkerCb) {
    code = pTask->pWorkerCb->beforeBlocking(pTask->pWorkerCb->pPool);
    if (code != TSDB_CODE_SUCCESS) {
      pTask->code = code;
      lino = __LINE__;
      goto _end;
    }
    blocking = true;
  }

  int32_t waitCount = 0;
  while (true) {
    int32_t ret = tsem_timewait(&ctx->ready, 1000);  // 1s timeout
    if (ret == 0) {
      break;  // semaphore posted  -  got response
    }
    if (isTaskKilled(ctx->pTaskInfo)) {
      qWarn("%s task killed while waiting for remote fetch response", ctx->idStr);
      code = getTaskCode(ctx->pTaskInfo);
      goto _after_wait;
    }
    waitCount++;
    if (waitCount >= 100) {
      qError("%s remote fetch response not received after %d seconds", ctx->idStr, waitCount);
      code = TSDB_CODE_TIMEOUT_ERROR;
      goto _after_wait;
    }
  }

_after_wait:
  if (code == TSDB_CODE_SUCCESS) {
    if (isTaskKilled(ctx->pTaskInfo)) {
      code = getTaskCode(ctx->pTaskInfo);
    } else {
      code = ctx->code;
    }
  }

  // If the runner slot is busy (another vnode's request is using it), retry
  // after a short delay until the slot becomes free.
  if (code == TSDB_CODE_STREAM_TASK_IVLD_STATUS && retryCount < maxRetries) {
    retryCount++;
    if (retryCount % 10 == 1) {
      qDebug("%s subQIdx %d runner slot busy, retry %d", ctx->idStr, subQIdx, retryCount);
    }
    if (isTaskKilled(ctx->pTaskInfo)) {
      code = getTaskCode(ctx->pTaskInfo);
      goto _end;
    }
    taosMsleep(300 + taosRand() % 201);
    code = TSDB_CODE_SUCCESS;
    goto _retry;
  }

_end:
  if (blocking && pTask->pWorkerCb) {
    int32_t ret = pTask->pWorkerCb->afterRecoverFromBlocking(pTask->pWorkerCb->pPool);
    if (ret != TSDB_CODE_SUCCESS && code == TSDB_CODE_SUCCESS) {
      code = ret;
      pTask->code = code;
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    qError("%s %s failed at line %d since %s", ctx->idStr, __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t replaceValueNode(const SValueNode* pSrc, SValueNode* pDst) {
  SValueNode value = *pSrc;
  // Resolved remote values use datum, not the original consumer SQL literal.
  value.literal = NULL;
  SValueNode copied = {0};
  int32_t    code = valueNodeCopy(&value, &copied);
  if (TSDB_CODE_SUCCESS != code) {
    nodesClearValueNode(&copied);
    return code;
  }

  // The result may come from a different SQL position in a shared producer.
  // Keep the destination's alias, bindings, type and projection metadata.
  copied.node = pDst->node;
  nodesClearValueNode(pDst);
  *pDst = copied;
  return TSDB_CODE_SUCCESS;
}

int32_t remoteNodeCopy(SNode* pSrc, SNode* pDst) {
  int32_t code = 0, lino = 0;
  
  switch (nodeType(pSrc)) {
    case QUERY_NODE_VALUE: {
      SRemoteValueNode* pRemote = (SRemoteValueNode*)pDst;
      TAOS_CHECK_EXIT(replaceValueNode((SValueNode*)pSrc, &pRemote->val));
      pRemote->val.node.type = QUERY_NODE_VALUE;
      pRemote->val.flag |= VALUE_FLAG_REMOTE_PLAN;
      break;
    }
    case QUERY_NODE_REMOTE_VALUE_LIST: {
      SRemoteValueListNode* pSrcNode = (SRemoteValueListNode*)pSrc;
      SRemoteValueListNode* pDstNode = (SRemoteValueListNode*)pDst;

      // The two AST nodes share a resolved hash for the same subquery, but each
      // keeps ownership of its expression metadata and remote SQL/plan.
      pDstNode->flag                 = pSrcNode->flag;
      pDstNode->hasValue             = pSrcNode->hasValue;
      pDstNode->hasNull              = pSrcNode->hasNull;
      pDstNode->hasNotNull           = pSrcNode->hasNotNull;
      pDstNode->otherKeyType         = pSrcNode->otherKeyType;
      pDstNode->droppedKey           = pSrcNode->droppedKey;
      pDstNode->bounds               = pSrcNode->bounds;
      pDstNode->pHashFilter          = pSrcNode->pHashFilter;
      pDstNode->pHashFilterOthers    = pSrcNode->pHashFilterOthers;
      pDstNode->filterValueType      = pSrcNode->filterValueType;
      pDstNode->filterValueTypeMod   = pSrcNode->filterValueTypeMod;
      pDstNode->streamGen            = pSrcNode->streamGen;
      pDstNode->hashAllocated        = false;
      break;
    } 
    case QUERY_NODE_REMOTE_ROW: {
      SRemoteRowNode* pRemote = (SRemoteRowNode*)pDst;
      TAOS_CHECK_EXIT(replaceValueNode((SValueNode*)pSrc, &pRemote->val));
      pRemote->valSet = true;
      pRemote->hasValue = ((SRemoteRowNode*)pSrc)->hasValue;
      pRemote->hasNull = ((SRemoteRowNode*)pSrc)->hasNull;
      break;
    }
    case QUERY_NODE_REMOTE_TABLE: {
      SRemoteTableNode* pDstNode = (SRemoteTableNode*)pDst;
      SRemoteTableNode* pSrcNode = (SRemoteTableNode*)pSrc;
      int32_t keep = pDstNode->flag & REMOTE_TABLE_FLAG_EXT_PART_KEYS_MATCH;
      pDstNode->pResBlks = pSrcNode->pResBlks;
      pDstNode->flag = keep | (pSrcNode->flag & ~(REMOTE_TABLE_FLAG_RES_ALLOCED | REMOTE_TABLE_FLAG_EXT_PART_KEYS_MATCH));
      break;
    }
    case QUERY_NODE_REMOTE_ZERO_ROWS: {
      SRemoteZeroRowsNode* pRemote = (SRemoteZeroRowsNode*)pDst;
      TAOS_CHECK_EXIT(replaceValueNode((SValueNode*)pSrc, &pRemote->val));
      pRemote->val.node.type = QUERY_NODE_VALUE;
      pRemote->val.flag |= VALUE_FLAG_REMOTE_PLAN;
      break;
    }
    default:
      break;
  }

_exit:

  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

int32_t qCloneRemoteResult(SNode* pSrc, SNode** ppResult) {
  SNode*  pResult = NULL;
  int32_t code = nodesMakeNode(nodeType(pSrc), &pResult);
  *ppResult = NULL;
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pResult);
    return code;
  }

  // Cache only resolved values. Consumer SQL, render plans and expression
  // bindings stay with the consumer and are not cloned on every first fetch.
  if (nodesIsExprNode(pSrc)) {
    ((SExprNode*)pResult)->resType = ((const SExprNode*)pSrc)->resType;
  }
  code = remoteNodeCopy(pSrc, pResult);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pResult);
    return code;
  }

  if (QUERY_NODE_VALUE == nodeType(pSrc)) {
    // This is a plain value allocation, with no trailing remote-plan fields.
    ((SValueNode*)pResult)->flag &= ~VALUE_FLAG_REMOTE_PLAN;
  } else if (QUERY_NODE_REMOTE_VALUE_LIST == nodeType(pSrc)) {
    SRemoteValueListNode* pSource = (SRemoteValueListNode*)pSrc;
    SRemoteValueListNode* pCached = (SRemoteValueListNode*)pResult;
    // Keep one owner so folding the first consumer cannot invalidate the hash.
    pCached->hashAllocated = pSource->hashAllocated;
    pSource->hashAllocated = false;
  } else if (QUERY_NODE_REMOTE_TABLE == nodeType(pSrc)) {
    SRemoteTableNode* pSource = (SRemoteTableNode*)pSrc;
    SRemoteTableNode* pCached = (SRemoteTableNode*)pResult;
    pCached->resCols = pSource->resCols;
    pCached->pResBlks = pSource->pResBlks;
    if (pSource->flag & REMOTE_TABLE_FLAG_RES_ALLOCED) {
      pCached->flag |= REMOTE_TABLE_FLAG_RES_ALLOCED;
      pSource->flag &= ~REMOTE_TABLE_FLAG_RES_ALLOCED;
    }
  }

  *ppResult = pResult;
  return TSDB_CODE_SUCCESS;
}

const SNode* qPeekRemoteResult(void* pCtx, int32_t subQIdx) {
  STaskSubJobCtx* ctx = pCtx;
  if (!ctx || ctx->isStream || subQIdx < 0) return NULL;
  if (subQIdx < taosArrayGetSize(ctx->subCacheEntries)) {
    SSubQCacheEntry* pEntry = taosArrayGetP(ctx->subCacheEntries, subQIdx);
    if (pEntry) return qSubQCacheEntryResult(pEntry);
  }
  if (subQIdx < taosArrayGetSize(ctx->subResCache)) {
    const SNode* pCached = taosArrayGetP(ctx->subResCache, subQIdx);
    if (pCached) return pCached;
  }
  return qSubQCachePeek(ctx, subQIdx);
}

// Copy only the resolved datum. The Reader's expression retains its original SQL,
// bindings and REMOTE_VALUE type for the next scan.
static int32_t restoreStreamScalarValue(const SValueNode* cached, SValueNode* consumer) {
  SValueNode copy = {0};
  int32_t code = valueNodeCopy(cached, &copy);
  if (code == TSDB_CODE_SUCCESS) {
    TSWAP(copy.datum, consumer->datum);
    consumer->typeData = copy.typeData;
    consumer->isNull = copy.isNull;
    consumer->translate = true;
    consumer->flag &= ~VALUE_FLAG_VAL_UNSET;
  }
  nodesClearValueNode(&copy);
  return code;
}

int32_t qFetchRemoteNode(void* pCtx, int32_t subQIdx, SNode* pRes) {
  if (!pCtx) return TSDB_CODE_QRY_SUBQ_NOT_FOUND;

  STaskSubJobCtx*  ctx = (STaskSubJobCtx*)pCtx;
  int32_t code = 0, lino = 0;
  if (NULL == ctx || NULL == ctx->subEndPoints) {
    qError("%s no subquery context (endpoint array missing), subQIdx:%d", __func__, subQIdx);
    return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
  }
  int32_t       subEndPoinsNum = taosArrayGetSize(ctx->subEndPoints);
  if (subQIdx < 0 || subQIdx >= subEndPoinsNum) {
    qError("%s invalid subQIdx %d, subEndPointsNum:%d", ctx->idStr, subQIdx, subEndPoinsNum);
    return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
  }
  if (!ctx->isStream) {
    const SDownstreamSourceNode* pSource = taosArrayGetP(ctx->subEndPoints, subQIdx);
    if (NULL == pSource || 0 == pSource->fetchMsgType) {
      return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
    }
  }

  SNode** ppRes = taosArrayGet(ctx->isStream ? ctx->subResNodes : ctx->subResCache, subQIdx);
  if (ctx->isStream) {
    // Only an uncorrelated scalar in a single-table, single-window Reader has a scan cache.
    bool cacheScalar = ctx->cacheStreamScalars && nodeType(pRes) == QUERY_NODE_REMOTE_VALUE;
    const SValueNode* cached = cacheScalar && ctx->subResCache ? taosArrayGetP(ctx->subResCache, subQIdx) : NULL;
    if (cached) {
      TAOS_CHECK_EXIT(restoreStreamScalarValue(cached, (SValueNode*)pRes));
      return TSDB_CODE_SUCCESS;
    }

    // The response handler uses this borrowed slot to distinguish data from the completion sentinel.
    SNode* prevRes = ppRes ? *ppRes : NULL;
    if (ppRes) {
      *ppRes = NULL;
    }
    code = fetchRemoteNodeImpl(ctx, subQIdx, pRes);
    if (code != TSDB_CODE_SUCCESS && ppRes) {
      *ppRes = prevRes;
    }
    TAOS_CHECK_EXIT(code);
    if (cacheScalar) {
      if (ctx->subResCache == NULL) {
        ctx->subResCache = taosArrayInit_s(POINTER_BYTES, subEndPoinsNum);
        TSDB_CHECK_NULL(ctx->subResCache, code, lino, _exit, terrno);
      }
      SValueNode value = ((SRemoteValueNode*)pRes)->val;
      value.node.type = QUERY_NODE_VALUE;
      TAOS_CHECK_EXIT(qCloneRemoteResult((SNode*)&value, taosArrayGet(ctx->subResCache, subQIdx)));
    }
  } else if (ctx->pSubQCache && (nodeType(pRes) == QUERY_NODE_REMOTE_VALUE_LIST ||
                                nodeType(pRes) == QUERY_NODE_REMOTE_TABLE)) {
    TAOS_CHECK_EXIT(qSubQCacheFetch(ctx, subQIdx, pRes));
  } else if (NULL == *ppRes) {
    code = fetchRemoteNodeImpl(ctx, subQIdx, pRes);
    TAOS_CHECK_EXIT(code);
    TAOS_CHECK_EXIT(qCloneRemoteResult(pRes, ppRes));
  } else {
    TAOS_CHECK_EXIT(remoteNodeCopy(*ppRes, pRes));
  }

_exit:

  if (code) {
    qError("%s %s failed at line %d since %s", ctx->idStr, __func__, lino, tstrerror(code));
  } else {
    qDebug("%s %s subQIdx %d succeed", ctx->idStr, __func__, subQIdx);
  }

  return code;
}

int32_t findDataBlockColIndexBySlotId(const SSDataBlock* pBlock, int32_t slotId) {
  if (NULL == pBlock || NULL == pBlock->pDataBlock) {
    return -1;
  }

  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  if (slotId >= 0 && slotId < numOfCols) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
    if (NULL != pCol && pCol->info.slotId == slotId) {
      return slotId;
    }
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (NULL != pCol && pCol->info.slotId == slotId) {
      return i;
    }
  }

  return -1;
}

SColumnInfoData* getDataBlockColBySlotId(const SSDataBlock* pBlock, int32_t slotId, int32_t* pIndex) {
  int32_t index = findDataBlockColIndexBySlotId(pBlock, slotId);
  if (NULL != pIndex) {
    *pIndex = index;
  }
  return (index >= 0) ? taosArrayGet(pBlock->pDataBlock, index) : NULL;
}

SColumnInfoData* getBitDurationInputColumn(const SqlFunctionCtx* pCtx, const SSDataBlock* pBlock) {
  if (pCtx == NULL || pBlock == NULL || pBlock->pDataBlock == NULL || pCtx->numOfParams < 1 ||
      pCtx->param == NULL || pCtx->param[0].pCol == NULL) {
    return NULL;
  }

  int32_t slotId = pCtx->param[0].pCol->slotId;
  return getDataBlockColBySlotId(pBlock, slotId, NULL);
}

static bool isBitDurationInterpInputType(int8_t type) {
  return !IS_INVALID_TYPE(type) && (IS_INTEGER_TYPE(type) || type == TSDB_DATA_TYPE_BOOL);
}

int32_t prepareBitDurationInterpCache(SBitDurationInterpCache* pCache, const SqlFunctionCtx* pCtx,
                                      SColumnInfoData* pCol, const TSKEY* tsCols, int32_t rows,
                                      const SSDataBlock* pBlock) {
  if (pCache != NULL) {
    // A prepare attempt starts a new mapping generation. Invalidate the
    // borrowed block identity before validation so a failed or empty prepare
    // cannot expose mappings from an earlier object at the same address.
    pCache->preparedRows = 0;
    pCache->preparedLatestRow = -1;
    pCache->pPreparedBlock = NULL;
  }
  if (pCache == NULL || pCtx == NULL || pCtx->numOfParams < 1 || pCtx->param == NULL ||
      pCtx->param[0].pCol == NULL || pBlock == NULL || rows < 0 || rows != pBlock->info.rows) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pCtx->numOfParams > 1 && pCtx->param[1].type == FUNC_PARAM_TYPE_VALUE &&
      pCtx->param[1].param.i == 0) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pCol == NULL || !isBitDurationInterpInputType(pCol->info.type) ||
      pCol->info.bytes != tDataTypes[pCol->info.type].bytes) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int32_t inputSlotId = pCtx->param[0].pCol->slotId;
  if (pCol->info.slotId != inputSlotId) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  STypeMod inputTypeMod = typeGetTypeModFromColInfo(&pCol->info);
  bool inputTypeChanged = pCache->hasInputMetadata &&
                          (pCache->inputSlotId != inputSlotId || pCache->inputType != pCol->info.type ||
                           pCache->inputTypeMod != inputTypeMod);
  if (rows == 0) {
    if (inputTypeChanged) {
      // pSavedData is reusable allocation owned by the cache. Invalidate its
      // payload metadata here; resetBitDurationInterpCache follows the same rule.
      pCache->hasSavedValue = false;
      pCache->savedTs = 0;
      pCache->savedValueBytes = 0;
    }
    pCache->inputSlotId = inputSlotId;
    pCache->inputType = pCol->info.type;
    pCache->inputTypeMod = inputTypeMod;
    pCache->hasInputMetadata = true;
    // No row exists to advance prevTs; compatible saved history remains reusable.
    return TSDB_CODE_SUCCESS;
  }
  if (tsCols == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  char*    newSavedData = NULL;
  int32_t* newPrevRows = NULL;
  int32_t  newCapacity = pCache->capacity;
  if (pCache->capacity < rows) {
    newCapacity = rows;
    if (pCache->capacity > 0 && pCache->capacity <= INT32_MAX / 2) {
      newCapacity = TMAX(rows, pCache->capacity * 2);
    }
    newPrevRows = taosMemoryMalloc(sizeof(int32_t) * newCapacity);
    if (newPrevRows == NULL) {
      qError("%s failed to allocate bit_duration row cache, rows:%d, code:%s", __func__, newCapacity,
             tstrerror(terrno));
      return terrno;
    }
  }

  // savedDataCapacity is buffer capacity. Keep a larger allocation when a later input
  // is narrower; savedValueBytes records the width of the valid payload.
  if (pCache->savedDataCapacity < pCol->info.bytes) {
    newSavedData = taosMemoryMalloc(pCol->info.bytes);
    if (newSavedData == NULL) {
      taosMemoryFree(newPrevRows);
      qError("%s failed to allocate bit_duration saved-value cache, bytes:%d, code:%s", __func__,
             pCol->info.bytes, tstrerror(terrno));
      return terrno;
    }
  }

  if (newSavedData != NULL) {
    taosMemoryFreeClear(pCache->pSavedData);
    pCache->pSavedData = newSavedData;
    pCache->savedDataCapacity = pCol->info.bytes;
    pCache->hasSavedValue = false;
    pCache->savedTs = 0;
    pCache->savedValueBytes = 0;
  }
  if (newPrevRows != NULL) {
    taosMemoryFreeClear(pCache->pPrevRows);
    pCache->pPrevRows = newPrevRows;
    pCache->capacity = newCapacity;
  }
  if (inputTypeChanged) {
    pCache->hasSavedValue = false;
    pCache->savedTs = 0;
    pCache->savedValueBytes = 0;
  }
  pCache->inputSlotId = inputSlotId;
  pCache->hasPrimaryKey = pCtx->hasPrimaryKey;
  pCache->inputType = pCol->info.type;
  pCache->inputTypeMod = inputTypeMod;
  pCache->hasInputMetadata = true;

  int32_t prevValidRow = -1;
  for (int32_t row = 0; row < rows; ++row) {
    bool selectedPkRow = !pCtx->hasPrimaryKey;
    if (!selectedPkRow) {
      if (row == 0) {
        selectedPkRow = !pCache->hasPrevTs || tsCols[row] != pCache->prevTs;
      } else {
        selectedPkRow = tsCols[row] != tsCols[row - 1];
      }
    }
    if (selectedPkRow && !colDataIsNull_s(pCol, row)) {
      prevValidRow = row;
      if (pCache->preparedLatestRow < 0 || tsCols[row] > tsCols[pCache->preparedLatestRow]) {
        pCache->preparedLatestRow = row;
      }
    }
    pCache->pPrevRows[row] = prevValidRow;
  }
  if (pBlock->info.scanPhase == SCAN_PHASE_PREV && pCtx->hasPrimaryKey) {
    int32_t previousGroupRow = -1;
    int32_t nearestGroupRow = -1;
    for (int32_t groupStart = 0; groupStart < rows;) {
      int32_t groupEnd = groupStart + 1;
      while (groupEnd < rows && tsCols[groupEnd] == tsCols[groupStart]) {
        ++groupEnd;
      }
      for (int32_t row = groupStart; row < groupEnd; ++row) {
        pCache->pPrevRows[row] = previousGroupRow;
      }
      int32_t representativeRow = groupEnd - 1;
      if (!colDataIsNull_s(pCol, representativeRow)) {
        previousGroupRow = representativeRow;
        if (nearestGroupRow < 0) {
          nearestGroupRow = representativeRow;
        }
      }
      groupStart = groupEnd;
    }
    pCache->preparedLatestRow = nearestGroupRow;
  }
  pCache->preparedRows = rows;
  pCache->pPreparedBlock = pBlock;

  return TSDB_CODE_SUCCESS;
}

bool getBitDurationInterpState(const SBitDurationInterpCache* pCache, const SqlFunctionCtx* pCtx,
                               SColumnInfoData* pCol, int32_t prevRowIndex, const SSDataBlock* pBlock,
                               bool* pNonZero, bool* pMappingMismatch) {
  if (pMappingMismatch != NULL) {
    *pMappingMismatch = false;
  }
  if (pCache == NULL || pCtx == NULL || pCtx->numOfParams < 1 || pCtx->param == NULL ||
      pCtx->param[0].pCol == NULL || pNonZero == NULL ||
      pCtx->param[0].pCol->slotId != pCache->inputSlotId) {
    return false;
  }
  if (pCtx->numOfParams > 1 && pCtx->param[1].type == FUNC_PARAM_TYPE_VALUE &&
      pCtx->param[1].param.i == 0) {
    if (pMappingMismatch != NULL) {
      *pMappingMismatch = true;
    }
    return false;
  }

  const char* pData = NULL;
  int8_t      inputType = pCache->inputType;
  STypeMod    inputTypeMod = pCache->inputTypeMod;
  if (prevRowIndex >= 0) {
    bool validColumnType = pCol != NULL && isBitDurationInterpInputType(pCol->info.type);
    bool currentMappingValid = pBlock != NULL && pCache->pPreparedBlock == pBlock && validColumnType &&
                               pCache->preparedRows == pBlock->info.rows &&
                               pCol->info.slotId == pCache->inputSlotId &&
                               pCache->pPrevRows != NULL && prevRowIndex < pCache->preparedRows &&
                               pCol->info.type == pCache->inputType &&
                               pCol->info.bytes == tDataTypes[pCol->info.type].bytes &&
                               typeGetTypeModFromColInfo(&pCol->info) == pCache->inputTypeMod;
    if (currentMappingValid) {
      int32_t selectedRow = pCache->pPrevRows[prevRowIndex];
      if (selectedRow >= pCache->preparedRows || selectedRow >= pBlock->info.rows) {
        if (pMappingMismatch != NULL) {
          *pMappingMismatch = true;
        }
        return false;
      }
      if (selectedRow >= 0) {
        pData = colDataGetData(pCol, selectedRow);
        if (pData == NULL) {
          if (pMappingMismatch != NULL) {
            *pMappingMismatch = true;
          }
          return false;
        }
      }
    } else {
      if (pMappingMismatch != NULL) {
        *pMappingMismatch = true;
      }
      return false;
    }
  }
  if (pData == NULL && pCache->hasSavedValue) {
    bool validSavedType = isBitDurationInterpInputType(pCache->inputType);
    if (!validSavedType || pCache->pSavedData == NULL ||
        pCache->savedValueBytes > pCache->savedDataCapacity) {
      if (pMappingMismatch != NULL) {
        *pMappingMismatch = true;
      }
      return false;
    }
    if (pCache->savedValueBytes != tDataTypes[pCache->inputType].bytes) {
      if (pMappingMismatch != NULL) {
        *pMappingMismatch = true;
      }
      return false;
    }
    // prepareBitDurationInterpCache invalidates saved history before changing its type metadata.
    pData = pCache->pSavedData;
  }
  if (pData == NULL) {
    return false;
  }
  if (!isBitDurationInterpInputType(inputType)) {
    return false;
  }

  uint64_t value = 0;
  uint64_t mask = 1;
  GET_TYPED_DATA(value, uint64_t, inputType, pData, inputTypeMod);
  int32_t valueBytes = tDataTypes[inputType].bytes;
  if (valueBytes > 0 && valueBytes < sizeof(value)) {
    // GET_TYPED_DATA sign-extends signed 8/16/32-bit inputs when storing them
    // in uint64_t. Keep only the source-width bits before applying the mask.
    value &= UINT64_MAX >> ((sizeof(value) - valueBytes) * CHAR_BIT);
  }
  if (pCtx->numOfParams > 1 && pCtx->param[1].type == FUNC_PARAM_TYPE_VALUE) {
    mask = (uint64_t)pCtx->param[1].param.i;
  }
  *pNonZero = (value & mask) != 0;
  return true;
}

void saveBitDurationInterpCacheHistory(SBitDurationInterpCache* pCache, const SColumnInfoData* pCol,
                                       const TSKEY* tsCols, int32_t rows, const SSDataBlock* pBlock) {
  if (pCache == NULL || tsCols == NULL || rows <= 0 || pBlock == NULL || rows != pBlock->info.rows) {
    return;
  }

  if (pCol == NULL || !isBitDurationInterpInputType(pCol->info.type)) {
    return;
  }
  if (pBlock->info.scanPhase == SCAN_PHASE_PREV &&
      pCache->savedScanPhase != SCAN_PHASE_PREV) {
    pCache->hasSavedValue = false;
    pCache->savedValueBytes = 0;
    pCache->savedTs = 0;
  }
  int32_t valueBytes = tDataTypes[pCol->info.type].bytes;
  if (pCache->pPreparedBlock != pBlock ||
      pCache->preparedRows != rows ||
      pCol->info.bytes != valueBytes ||
      pCache->inputSlotId != pCol->info.slotId || pCache->inputType != pCol->info.type ||
      pCache->inputTypeMod != typeGetTypeModFromColInfo(&pCol->info)) {
    return;
  }

  // Saving a predecessor value is a separate best-effort step.
  if (pCache->pPrevRows == NULL || pCache->pSavedData == NULL ||
      pCache->savedDataCapacity < valueBytes) {
    return;
  }

  bool prevPkScan = pBlock->info.scanPhase == SCAN_PHASE_PREV && pCache->hasPrimaryKey;
  if (prevPkScan && pCache->hasSavedValue) {
    if (tsCols[0] < pCache->savedTs) {
      pCache->savedPkGroupComplete = true;
      pCache->hasPrevTs = true;
      pCache->prevTs = tsCols[rows - 1];
      return;
    }
    if (!pCache->savedPkGroupComplete && tsCols[0] == pCache->savedTs) {
      int32_t groupEnd = 1;
      while (groupEnd < rows && tsCols[groupEnd] == tsCols[0]) {
        ++groupEnd;
      }
      int32_t representativeRow = groupEnd - 1;
      if (colDataIsNull_s(pCol, representativeRow)) {
        pCache->hasSavedValue = false;
        pCache->savedValueBytes = 0;
        pCache->savedTs = 0;
      }
    }
  }

  pCache->hasPrevTs = true;
  pCache->prevTs = tsCols[rows - 1];

  int32_t selectedRow = pCache->preparedLatestRow;
  if (selectedRow < 0 || selectedRow >= rows) {
    return;
  }
  if (prevPkScan && pCache->hasSavedValue && tsCols[selectedRow] < pCache->savedTs) {
    pCache->savedPkGroupComplete = true;
    return;
  }
  if (!pCache->hasSavedValue || tsCols[selectedRow] > pCache->savedTs ||
      (prevPkScan && tsCols[selectedRow] == pCache->savedTs)) {
    const char* pSource = colDataGetData(pCol, selectedRow);
    if (pSource == NULL) {
      return;
    }
    memcpy(pCache->pSavedData, pSource, valueBytes);
    pCache->hasSavedValue = true;
    pCache->savedValueBytes = valueBytes;
    pCache->savedTs = tsCols[selectedRow];
    pCache->savedScanPhase = pBlock->info.scanPhase;
    pCache->savedPkGroupComplete = !prevPkScan || selectedRow < rows - 1;
  }
}

void resetBitDurationInterpCache(SBitDurationInterpCache* pCache) {
  if (pCache == NULL) {
    return;
  }

  // Keep owned allocations and their capacities for reuse. All validity and
  // mapping metadata is cleared, so retained bytes cannot be observed.
  pCache->preparedRows = 0;
  pCache->preparedLatestRow = -1;
  pCache->savedValueBytes = 0;
  pCache->inputSlotId = 0;
  pCache->inputType = 0;
  pCache->savedScanPhase = 0;
  pCache->inputTypeMod = 0;
  pCache->hasInputMetadata = false;
  pCache->hasSavedValue = false;
  pCache->hasPrevTs = false;
  pCache->hasPrimaryKey = false;
  pCache->savedPkGroupComplete = false;
  pCache->pPreparedBlock = NULL;
  pCache->savedTs = 0;
  pCache->prevTs = 0;
}

void destroyBitDurationInterpCache(void* param) {
  SBitDurationInterpCache* pCache = param;
  if (pCache == NULL) {
    return;
  }
  taosMemoryFreeClear(pCache->pPrevRows);
  taosMemoryFreeClear(pCache->pSavedData);
  memset(pCache, 0, sizeof(*pCache));
}
