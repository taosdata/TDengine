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

#ifndef _TD_NODES_H_
#define _TD_NODES_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "tdef.h"
#include "tmsg.h"

#define nodeType(nodeptr)              (((const SNode*)(nodeptr))->type)
#define setNodeType(nodeptr, nodetype) (((SNode*)(nodeptr))->type = (nodetype))
#define isSubQueryNode(nodeptr) (nodeptr && ((QUERY_NODE_SELECT_STMT == nodeType(nodeptr)) || (QUERY_NODE_SET_OPERATOR == nodeType(nodeptr))))

#define LIST_LENGTH(l) (NULL != (l) ? (l)->length : 0)

#define FOREACH(node, list)                                                                                   \
  for (SListCell* cell = (NULL != (list) ? (list)->pHead : NULL), *pNext;                                     \
       (NULL != cell ? (node = cell->pNode, pNext = cell->pNext, true) : (node = NULL, pNext = NULL, false)); \
       cell = pNext)

#define FOREACH_R(node, list)                                                                                   \
  for (SListCell* cell = (NULL != (list) ? (list)->pTail : NULL), *pPrev;                                     \
       (NULL != cell ? (node = cell->pNode, pPrev = cell->pPrev, true) : (node = NULL, pPrev = NULL, false)); \
       cell = pPrev)

#define REPLACE_NODE(newNode) cell->pNode = (SNode*)(newNode)

#define INSERT_LIST(target, src) nodesListInsertList((target), cell, src)

#define WHERE_EACH(node, list)                               \
  SListCell* cell = (NULL != (list) ? (list)->pHead : NULL); \
  while (NULL != cell ? (node = cell->pNode, true) : (node = NULL, false))

#define WHERE_NEXT cell = cell->pNext

// only be use in WHERE_EACH
#define ERASE_NODE(list) cell = nodesListErase((list), cell)

// only be use in WHERE_EACH
// iterate from the first element AGAIN
#define WHERE_FIRST(list) cell = (NULL != (list) ? (list)->pHead : NULL);

#define FORBOTH(node1, list1, node2, list2)                                               \
  for (SListCell* cell1 = (NULL != (list1) ? (list1)->pHead : NULL),                      \
                  *cell2 = (NULL != (list2) ? (list2)->pHead : NULL);                     \
       (NULL == cell1 ? (node1 = NULL, false) : (node1 = cell1->pNode, true)),            \
                  (NULL == cell2 ? (node2 = NULL, false) : (node2 = cell2->pNode, true)), \
                  (node1 != NULL && node2 != NULL);                                       \
       cell1 = cell1->pNext, cell2 = cell2->pNext)

#define REPLACE_LIST1_NODE(newNode) cell1->pNode = (SNode*)(newNode)
#define REPLACE_LIST2_NODE(newNode) cell2->pNode = (SNode*)(newNode)

#define FOREACH_FOR_REWRITE(node, list)                           \
  for (SListCell* cell = (NULL != (list) ? (list)->pHead : NULL); \
       (NULL != cell ? (node = &(cell->pNode), true) : (node = NULL, false)); cell = cell->pNext)

#define NODES_DESTORY_NODE(node) \
  do {                           \
    nodesDestroyNode((node));    \
    (node) = NULL;               \
  } while (0)

#define NODES_DESTORY_LIST(list) \
  do {                           \
    nodesDestroyList((list));    \
    (list) = NULL;               \
  } while (0)

#define NODES_CLEAR_LIST(list) \
  do {                         \
    nodesClearList((list));    \
    (list) = NULL;             \
  } while (0)

/**
 * The first field of a node of any type is guaranteed to be the ENodeType.
 * Hence the type of any node can be gotten by casting it to SNode.
 */
typedef struct SNode {
  ENodeType type;
} SNode;

typedef struct SListCell {
  struct SListCell* pPrev;
  struct SListCell* pNext;
  SNode*            pNode;
} SListCell;

typedef struct SNodeList {
  int32_t    length;
  SListCell* pHead;
  SListCell* pTail;
} SNodeList;

typedef struct SNodeAllocator SNodeAllocator;

int32_t nodesInitAllocatorSet();
void    nodesDestroyAllocatorSet();
// Release the timezone handles cached by plan decode/clone. Process cleanup only, after all
// plans/nodes are destroyed.
void    nodesCleanupTimezoneCache();
// Validate a nonempty name using the bounded cache shared with plan decoding.
int32_t nodesValidateTimezoneName(const char* pTimezoneName);
int32_t nodesCreateAllocator(int64_t queryId, int32_t chunkSize, int64_t* pAllocatorId);
int32_t nodesSimAcquireAllocator(int64_t allocatorId);
int32_t nodesSimReleaseAllocator(int64_t allocatorId);
int32_t nodesAcquireAllocator(int64_t allocatorId);
int32_t nodesReleaseAllocator(int64_t allocatorId);
int64_t nodesMakeAllocatorWeakRef(int64_t allocatorId);
int64_t nodesReleaseAllocatorWeakRef(int64_t allocatorId);
void    nodesDestroyAllocator(int64_t allocatorId);

int32_t nodesMakeNode(ENodeType type, SNode** ppNodeOut);
bool   nodesIsValidPhysiJoin(ENodeType type, int32_t joinType, int32_t subType);

/*
 * Single source of truth for "can this physical operator hand its output blocks over by
 * ownership transfer?". The planner consults it before it writes BLOCK_HANDOFF_TRANSFER, and
 * the executor's contract tests assert against it. Adding support for an operator means adding
 * it here *and* registering the operator's result fields (or a bespoke refill hook) in its
 * constructor -- never one without the other.
 */
bool qNodeSupportsBlockHandoff(ENodeType type);

/*
 * Every physical plan node must leave the planner with a decided handoff mode. UNSET reaching
 * the executor is a plan defect, so the planner validates the whole tree before returning it.
 * SQueryPlan is defined in plannodes.h, which includes this header, hence the forward
 * declaration here and the struct-tag spelling in the prototype.
 */
struct SQueryPlan;

int32_t qPlanValidateBlockHandoff(const struct SQueryPlan* pPlan);

void   nodesDestroyNode(SNode* pNode);
void   nodesFree(void* p);

int32_t    nodesMakeList(SNodeList** ppListOut);
int32_t    nodesListAppend(SNodeList* pList, SNode* pNode);
int32_t    nodesListStrictAppend(SNodeList* pList, SNode* pNode);
int32_t    nodesListMakeAppend(SNodeList** pList, SNode* pNode);
int32_t    nodesListMakeStrictAppend(SNodeList** pList, SNode* pNode);
int32_t    nodesListAppendList(SNodeList* pTarget, SNodeList* pSrc);
int32_t    nodesListStrictAppendList(SNodeList* pTarget, SNodeList* pSrc);
int32_t    nodesListMakeStrictAppendList(SNodeList** pTarget, SNodeList* pSrc);
int32_t    nodesListPushFront(SNodeList* pList, SNode* pNode);
int32_t    nodesListMakePushFront(SNodeList** pList, SNode* pNode);
SListCell* nodesListErase(SNodeList* pList, SListCell* pCell);
void       nodesListInsertList(SNodeList* pTarget, SListCell* pPos, SNodeList* pSrc);
void       nodesListInsertListAfterPos(SNodeList* pTarget, SListCell* pPos, SNodeList* pSrc);
SNode*     nodesListGetNode(SNodeList* pList, int32_t index);
SListCell* nodesListGetCell(SNodeList* pList, int32_t index);
void       nodesDestroyList(SNodeList* pList);
bool       nodesListMatch(const SNodeList* pList, const SNodeList* pSubList);

// Only clear the linked list structure, without releasing the elements inside
void nodesClearList(SNodeList* pList);

typedef enum EDealRes { DEAL_RES_CONTINUE = 1, DEAL_RES_IGNORE_CHILD, DEAL_RES_ERROR, DEAL_RES_END } EDealRes;

typedef EDealRes (*FNodeWalker)(SNode* pNode, void* pContext);
void nodesWalkExpr(SNode* pNode, FNodeWalker walker, void* pContext);
void nodesWalkExprs(SNodeList* pList, FNodeWalker walker, void* pContext);
void nodesWalkExprPostOrder(SNode* pNode, FNodeWalker walker, void* pContext);
void nodesWalkExprsPostOrder(SNodeList* pList, FNodeWalker walker, void* pContext);

typedef EDealRes (*FNodeRewriter)(SNode** pNode, void* pContext);
void nodesRewriteExpr(SNode** pNode, FNodeRewriter rewriter, void* pContext);
void nodesRewriteExprs(SNodeList* pList, FNodeRewriter rewriter, void* pContext);
void nodesRewriteExprPostOrder(SNode** pNode, FNodeRewriter rewriter, void* pContext);
void nodesRewriteExprsPostOrder(SNodeList* pList, FNodeRewriter rewriter, void* pContext);

bool nodesEqualNode(const SNode* a, const SNode* b);

bool nodesMatchNode(const SNode* pSub, const SNode* pNode);

int32_t nodesCloneNode(const SNode* pNode, SNode** ppNodeOut);
int32_t nodesCloneList(const SNodeList* pList, SNodeList** ppList);

const char* nodesNodeName(ENodeType type);
int32_t     nodesNodeToString(const SNode* pNode, bool format, char** pStr, int32_t* pLen);
int32_t     nodesStringToNode(const char* pStr, SNode** pNode);

int32_t nodesListToString(const SNodeList* pList, bool format, char** pStr, int32_t* pLen);
int32_t nodesStringToList(const char* pStr, SNodeList** pList);

int32_t nodesNodeToMsg(const SNode* pNode, char** pMsg, int32_t* pLen);
int32_t nodesMsgToNode(const char* pStr, int32_t len, SNode** pNode);
// Validate decoded nodes, including nodes nested inside a plan; NULL disables validation.
// A validator returns TSDB_CODE_SUCCESS or a TSDB error code. After its first error,
// decoding continues without further validation so ownership of the tree is preserved.
// A decoding error takes precedence over the first validation error. On any error,
// the decoded tree is destroyed and *pNode is NULL; on success the caller owns *pNode.
int32_t nodesMsgToNodeWithValidator(const char* pStr, int32_t len, SNode** pNode,
                                    int32_t (*validator)(const SNode*));

// Restore a borrowed charset context (SConvInfo*, process-cached, never freed by
// the caller) from a serialized charset name. An empty name, or a name equal to
// the server charset, leaves *pCharsetCxt untouched (callers must pre-init it to
// NULL, which every conversion site treats as the server default tsCharsetCxt).
int32_t nodesDecodeCharsetName(const char* pCharsetName, void** pCharsetCxt);

int32_t nodesNodeToSQL(SNode* pNode, char* buf, int32_t bufSize, int32_t* len);
int32_t nodesNodeToSQLFormat(SNode* pNode, char* buf, int32_t bufSize, int32_t* len, bool longFormat);
int32_t nodesNodeToExplainSQL(SNode* pNode, char* buf, int32_t bufSize, int32_t* len);
char*   nodesGetNameFromColumnNode(SNode* pNode);
int32_t nodesGetOutputNumFromSlotList(SNodeList* pSlots);
void    nodesSortList(SNodeList** pList, int32_t (*)(SNode* pNode1, SNode* pNode2));
void    destroyFuncParam(void* pFuncStruct);
int32_t nodesListDeduplicate(SNodeList** pList);
bool    nodesIsScalarSubQuery(SNode* pNode);
char*   nodesGetSubSql(SNode* pNode);
void    nodesGetSubQType(SNode* pNode, int32_t* pType);

// Snapshot the metadata that binds an InfluxDB 1.8 scan, including Tag roles.
struct SExtTableNode;
int32_t nodesCaptureInfluxSchema(struct SExtTableNode* pTable);

int32_t nodesFormatReferenceSource(const SColRef *pRef, const SReferenceEntry *pReference,
                                   char *buffer, int32_t capacity);

#ifdef __cplusplus
}
#endif

#endif /*_TD_NODES_H_*/
