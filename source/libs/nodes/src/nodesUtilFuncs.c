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

#include "cmdnodes.h"
#include "decimal.h"
#include "extTypeMap.h"
#include "functionMgt.h"
#include "nodes.h"
#include "nodesUtil.h"
#include "ttime.h"
#include "osMemory.h"
#include "plannodes.h"
#include "query.h"
#include "querynodes.h"
#include "taos.h"
#include "taoserror.h"
#include "tconv.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "thash.h"
#include "tmsg.h"
#include "tref.h"
#include "tutil.h"

const SSchema describeStreamResultSchema[DESCRIBE_STREAM_RESULT_COLS] = {
    {.name = "field", .type = TSDB_DATA_TYPE_VARCHAR, .bytes = TSDB_COL_NAME_LEN - 1 + VARSTR_HEADER_SIZE, .colId = 1},
    {.name = "type", .type = TSDB_DATA_TYPE_VARCHAR, .bytes = DESCRIBE_RESULT_TYPE_LEN, .colId = 2},
    {.name = "length", .type = TSDB_DATA_TYPE_INT, .bytes = sizeof(int32_t), .colId = 3},
    {.name = "precision", .type = TSDB_DATA_TYPE_INT, .bytes = sizeof(int32_t), .colId = 4},
    {.name = "scale", .type = TSDB_DATA_TYPE_INT, .bytes = sizeof(int32_t), .colId = 5},
    {.name = "is_timestamp", .type = TSDB_DATA_TYPE_BOOL, .bytes = sizeof(bool), .colId = 6},
};

typedef struct SNodeMemChunk {
  int32_t               availableSize;
  int32_t               usedSize;
  char*                 pBuf;
  struct SNodeMemChunk* pNext;
} SNodeMemChunk;

struct SNodeAllocator {
  int64_t        self;
  int64_t        queryId;
  int32_t        chunkSize;
  int32_t        chunkNum;
  SNodeMemChunk* pCurrChunk;
  SNodeMemChunk* pChunks;
  TdThreadMutex  mutex;
};

static threadlocal SNodeAllocator* g_pNodeAllocator;
static int32_t                     g_allocatorReqRefPool = -1;
#if defined(BUILD_TEST)
static threadlocal bool g_nodesTestStrictAppendFailOnce = false;
static threadlocal bool g_nodesTestCollectColumnsHashFailOnce = false;
static threadlocal int64_t g_nodesTestLiveAllocations = 0;
#endif

int32_t nodesGetLocalSubplanNum(const SQueryPlan* pPlan, int32_t* pNum) {
  if (NULL == pPlan || NULL == pNum) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  int64_t      num = 0;
  const SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    if (QUERY_NODE_NODE_LIST != nodeType(pLevel)) {
      nodesError("invalid subplan level node type %d, queryId:%" PRIu64, nodeType(pLevel), pPlan->queryId);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }

    const SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((const SNodeListNode*)pLevel)->pNodeList) {
      if (QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pSubplan)) {
        nodesError("invalid subplan node type %d, queryId:%" PRIu64, nodeType(pSubplan), pPlan->queryId);
        return TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
      if (num >= INT32_MAX) {
        nodesError("too many local subplans, queryId:%" PRIu64, pPlan->queryId);
        return TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
      ++num;
    }
  }

  *pNum = (int32_t)num;
  return TSDB_CODE_SUCCESS;
}

int32_t nodesGetTotalSubplanNum(const SQueryPlan* pPlan, int32_t* pNum) {
  int32_t code = nodesGetLocalSubplanNum(pPlan, pNum);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  int64_t      num = *pNum;
  const SNode* pChild = NULL;
  FOREACH(pChild, pPlan->pChildren) {
    if (QUERY_NODE_PHYSICAL_PLAN != nodeType(pChild)) {
      nodesError("invalid child query plan node type %d, queryId:%" PRIu64, nodeType(pChild), pPlan->queryId);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }

    int32_t childNum = ((const SQueryPlan*)pChild)->numOfSubplans;
    if (childNum < 0 || num > INT32_MAX - childNum) {
      nodesError("invalid total subplan number, queryId:%" PRIu64 ", childSubplans:%d", pPlan->queryId,
                 childNum);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
    num += childNum;
  }

  *pNum = (int32_t)num;
  return TSDB_CODE_SUCCESS;
}

bool nodesIsValidPhysiJoin(ENodeType type, int32_t joinType, int32_t subType) {
  if ((QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN != type && QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN != type &&
       QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN != type) ||
      joinType < JOIN_TYPE_INNER || joinType >= JOIN_TYPE_MAX_VALUE ||
      subType < JOIN_STYPE_NONE || subType >= JOIN_STYPE_MAX_VALUE) {
    return false;
  }
  switch (joinType) {
    case JOIN_TYPE_INNER:
      /* A null-rejecting post-join filter rewrites a LEFT ASOF to INNER; the ASOF match
       * itself is merge-only and does not depend on the join type. */
      return JOIN_STYPE_NONE == subType ||
             (QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN == type &&
              (JOIN_STYPE_ASOF == subType || JOIN_STYPE_WIN == subType));
    case JOIN_TYPE_FULL:
      return JOIN_STYPE_OUTER == subType;
    case JOIN_TYPE_LEFT:
    case JOIN_TYPE_RIGHT:
      return JOIN_STYPE_OUTER == subType || JOIN_STYPE_SEMI == subType || JOIN_STYPE_ANTI == subType ||
             (QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN == type &&
              (JOIN_STYPE_ASOF == subType || JOIN_STYPE_WIN == subType));
    default:
      return false;
  }
}

void nodesClearPlanExportView(SPlanExportView* view) {
  if (!view->instances) return;
  SNode* level = NULL;
  FOREACH(level, view->plan.pSubplans) {
    SNodeListNode* group = (SNodeListNode*)level;
    SNode* item = NULL;
    FOREACH(item, group->pNodeList) {
      nodesClearList(((SSubplan*)item)->pChildren);
    }
    nodesClearList(group->pNodeList);
    group->pNodeList = NULL;
  }
  nodesDestroyList(view->plan.pSubplans);
  taosMemoryFree(view->instances);
}

int32_t nodesCountPlanAndSubqueries(const SQueryPlan* plan, int32_t localCount, int32_t* total) {
  int32_t count = localCount;
  SNode* child = NULL;
  FOREACH(child, plan->pChildren) {
    if (!child || nodeType(child) != QUERY_NODE_PHYSICAL_PLAN) return TSDB_CODE_PLAN_INTERNAL_ERROR;
    int32_t tasks = ((const SQueryPlan*)child)->numOfSubplans;
    if (tasks < 0 || count > INT32_MAX - tasks) return TSDB_CODE_PLAN_INTERNAL_ERROR;
    count += tasks;
  }
  *total = count;
  return TSDB_CODE_SUCCESS;
}

int32_t nodesBuildPlanExportView(const SQueryPlan* plan, SPlanExportView* view) {
  view->plan = *plan;
  int32_t count = 0;
  bool hasTemplate = false;
  SNode* level = NULL;
  FOREACH(level, plan->pSubplans) {
    if (nodeType(level) != QUERY_NODE_NODE_LIST) return TSDB_CODE_PLAN_INTERNAL_ERROR;
    SNode* node = NULL;
    FOREACH(node, ((SNodeListNode*)level)->pNodeList) {
      if (nodeType(node) != QUERY_NODE_PHYSICAL_SUBPLAN) return TSDB_CODE_PLAN_INTERNAL_ERROR;
      int32_t targets = subplanGetTargetCount((SSubplan*)node);
      if (count > INT32_MAX - targets) return TSDB_CODE_PLAN_INTERNAL_ERROR;
      count += targets;
      hasTemplate |= targets > 1;
    }
  }
  // The scheduler also counts retained subquery jobs in its root task budget.
  // A serialized DAG describes only its own levels and carries each child job separately.
  if (plan->pChildren && count != plan->numOfSubplans) {
    int32_t total = 0;
    NODES_ERR_RET(nodesCountPlanAndSubqueries(plan, count, &total));
    if (total != plan->numOfSubplans) return TSDB_CODE_PLAN_INTERNAL_ERROR;
    view->plan.numOfSubplans = count;
  }
  if (!hasTemplate) return TSDB_CODE_SUCCESS;
  if (count != view->plan.numOfSubplans) return TSDB_CODE_PLAN_INTERNAL_ERROR;

  view->plan.pSubplans = NULL;
  view->instances = taosMemoryCalloc(count, sizeof(SSubplan));
  if (!view->instances) return terrno;
  SHashObj* byPlan = taosHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (!byPlan) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t offset = 0;
  FOREACH(level, plan->pSubplans) {
    SNodeListNode* group = NULL;
    NODES_ERR_JRET(nodesMakeNode(QUERY_NODE_NODE_LIST, (SNode**)&group));
    NODES_ERR_JRET(nodesListMakeStrictAppend(&view->plan.pSubplans, (SNode*)group));
    SNode* node = NULL;
    FOREACH(node, ((SNodeListNode*)level)->pNodeList) {
      const SSubplan* original = (const SSubplan*)node;
      int32_t targets = subplanGetTargetCount(original);
      NODES_ERR_JRET(taosHashPut(byPlan, &node, POINTER_BYTES, &offset, sizeof(offset)));
      for (int32_t i = 0; i < targets; ++i) {
        SSubplan* instance = &view->instances[offset++];
        *instance = *original;
        instance->pChildren = NULL;
        instance->pParents = NULL;
        instance->pExecTargets = NULL;
        if (targets > 1) {
          const SSubplanTarget* target = taosArrayGet(original->pExecTargets, i);
          instance->id.subplanId = target->subplanId;
          instance->execNode = target->execNode;
          instance->execNodeStat = target->execNodeStat;
        }
        NODES_ERR_JRET(nodesListMakeAppend(&group->pNodeList, (SNode*)instance));
      }
    }
  }

  offset = 0;
  FOREACH(level, plan->pSubplans) {
    SNode* node = NULL;
    FOREACH(node, ((SNodeListNode*)level)->pNodeList) {
      const SSubplan* parent = (const SSubplan*)node;
      SSubplan* instance = &view->instances[offset];
      offset += subplanGetTargetCount(parent);
      // A template is a leaf. Each original parent still depends on all its targets.
      SNode* child = NULL;
      FOREACH(child, parent->pChildren) {
        if (nodeType(child) != QUERY_NODE_PHYSICAL_SUBPLAN) {
          NODES_ERR_JRET(nodesListMakeAppend(&instance->pChildren, child));
          continue;
        }
        const int32_t* start = taosHashGet(byPlan, &child, POINTER_BYTES);
        if (!start) NODES_ERR_JRET(TSDB_CODE_PLAN_INTERNAL_ERROR);
        int32_t targets = subplanGetTargetCount((SSubplan*)child);
        for (int32_t i = 0; i < targets; ++i) {
          NODES_ERR_JRET(nodesListMakeAppend(&instance->pChildren, (SNode*)&view->instances[*start + i]));
        }
      }
    }
  }
_return:
  taosHashCleanup(byPlan);
  return code;
}

/*
 * The one place that answers "may this physical operator hand its output blocks over by
 * ownership transfer?".
 *
 * A node is listed here only when its executor constructor registers the output-block fields its
 * getNextFn hands out (optrRegisterResField) or installs a bespoke refill hook
 * (setOperatorRefillResultFn). The two must move together: the planner uses this table to decide
 * whether to write BLOCK_HANDOFF_TRANSFER, and the executor fails the query when a TRANSFER node
 * turns out to have no refill hook. There is no fallback -- a missing implementation is an
 * error, not a silent copy.
 *
 * Deliberately absent:
 *   - sinks and control nodes (DISPATCH / INSERT / QUERY_INSERT / DELETE / DYN_QUERY_CTRL):
 *     they never return a block, so there is nothing to hand over;
 *   - operators whose result block belongs to a child or to an external component and is
 *     therefore not theirs to transfer (DISTINCT_FILTER pass-through, GROUP_CACHE, MERGE_JOIN,
 *     ROWSET_SOURCE, FEDERATED_SCAN);
 *   - the external-window family (HASH_EXTERNAL / MERGE_ALIGNED_EXTERNAL):
 *     a scalar external window returns blocks popped from pOutputBlocks, which the window owns
 *     and recycles through pLastBlkNode, so the pointer that reaches getNext is not a per-operator
 *     output field and needs a bespoke refill hook;
 *   - TABLE_SEQ_SCAN: no constructor path creates it (its factory has no callers), so there is
 *     nothing that could implement a refill hook;
 *   - every stream-only operator (STREAM_SCAN, STREAM_INSERT, EXCHANGE): stream tasks are forced
 *     to COPY by the planner and rejected by the executor, so they must never appear here.
 */
bool qNodeSupportsBlockHandoff(ENodeType type) {
  switch (type) {
    // scans
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
    // projection and aggregation
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
    // window operators
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
    // merge / sort / join / fill
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
    // function operators
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
      return true;
    default:
      return false;
  }
}

static int32_t qPlanValidateBlockHandoffNode(const SPhysiNode* pNode, const SSubplan* pSub) {
  if (pNode == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  if (pNode->blockHandoff == BLOCK_HANDOFF_UNSET) {
    nodesError("physical node %s(%d) left the planner with an undecided block handoff mode",
               nodesNodeName(nodeType(pNode)), (int32_t)nodeType(pNode));
    return TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN;
  }

  if (pNode->blockHandoff == BLOCK_HANDOFF_TRANSFER && !qNodeSupportsBlockHandoff(nodeType(pNode))) {
    nodesError("physical node %s(%d) is planned for block handoff but does not implement it",
               nodesNodeName(nodeType(pNode)), (int32_t)nodeType(pNode));
    return TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED;
  }

  if (nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
    // An exchange is the consumer half of the contract. Every source it will build must carry a
    // decided mode, and all of them must agree with the exchange's own decision: half a source list
    // transferring blocks and half copying them is not a mode, it is a bug.
    const SExchangePhysiNode* pExchange = (const SExchangePhysiNode*)pNode;
    EBlockHandoffMode         expected =
        pExchange->localBlockExchange ? BLOCK_HANDOFF_TRANSFER : BLOCK_HANDOFF_COPY;

    if (pExchange->localBlockExchange && (pSub == NULL || !pSub->execOnChildNode)) {
      // The consumer must run where the producer runs, otherwise a transferred block would have to
      // cross a process boundary and could not stay a pointer. The scheduler reads this flag off
      // the subplan that owns the exchange (schTask.c), so the requirement belongs to that subplan
      // -- not to the producer below it, which carries localBlockExchange instead.
      nodesError("subplan %d hosts a local block exchange but is not pinned to its child's execution node",
                 pSub == NULL ? -1 : pSub->id.groupId);
      return TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN;
    }

    const SNode* pSource = NULL;
    FOREACH(pSource, pExchange->pSrcEndPoints) {
      const SDownstreamSourceNode* pSrc = (const SDownstreamSourceNode*)pSource;
      if (pSrc->blockHandoff == BLOCK_HANDOFF_UNSET) {
        nodesError("exchange source %" PRId64 " left the planner with an undecided block handoff mode",
                   pSrc->taskId);
        return TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN;
      }
      if (pSrc->blockHandoff != expected) {
        nodesError("exchange source %" PRId64 " is planned for %d but the exchange is planned for %d", pSrc->taskId,
                   (int32_t)pSrc->blockHandoff, (int32_t)expected);
        return TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN;
      }
    }
  }

  const SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = qPlanValidateBlockHandoffNode((const SPhysiNode*)pChild, pSub);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t qPlanValidateBlockHandoffPlan(const SQueryPlan* pPlan) {
  if (pPlan == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  const SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    if (nodeType(pLevel) != QUERY_NODE_NODE_LIST) {
      continue;
    }

    const SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((const SNodeListNode*)pLevel)->pNodeList) {
      if (nodeType(pSubplan) != QUERY_NODE_PHYSICAL_SUBPLAN) {
        continue;
      }

      const SSubplan* pSub = (const SSubplan*)pSubplan;
      // The producer (scan) subplan carries localBlockExchange; the consumer above it carries
      // execOnChildNode and hosts the exchange. They are never the same subplan, so the locality
      // requirement is checked where the exchange actually lives -- inside the node walk below.
      int32_t code = qPlanValidateBlockHandoffNode(pSub->pNode, pSub);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  }

  const SNode* pChildPlan = NULL;
  FOREACH(pChildPlan, pPlan->pChildren) {
    int32_t code = qPlanValidateBlockHandoffPlan((const SQueryPlan*)pChildPlan);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qPlanValidateBlockHandoff(const SQueryPlan* pPlan) {
  return qPlanValidateBlockHandoffPlan(pPlan);
}

int32_t nodesRestoreSubplanDag(SQueryPlan* pPlan, const SArray* pLinks) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  SHashObj* pById = NULL;
  QUERY_CHECK_NULL(pPlan, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
  QUERY_CHECK_NULL(pLinks, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
  if (0 == pPlan->numOfSubplans && 0 == taosArrayGetSize(pLinks) && 0 == LIST_LENGTH(pPlan->pSubplans)) {
    goto _return;
  }
  QUERY_CHECK_NULL(pPlan->pSubplans, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
  QUERY_CHECK_CONDITION(LIST_LENGTH(pPlan->pSubplans) > 0, code, lino, _return,
                        TSDB_CODE_PLAN_INTERNAL_ERROR);

  int32_t count = 0;
  SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    QUERY_CHECK_CONDITION(QUERY_NODE_NODE_LIST == nodeType(pLevel), code, lino, _return,
                          TSDB_CODE_PLAN_INTERNAL_ERROR);
    int32_t levelCount = LIST_LENGTH(((SNodeListNode*)pLevel)->pNodeList);
    QUERY_CHECK_CONDITION(levelCount >= 0 && count <= INT32_MAX - levelCount, code, lino, _return,
                          TSDB_CODE_PLAN_INTERNAL_ERROR);
    count += levelCount;
  }
  QUERY_CHECK_CONDITION(count > 0 && count == pPlan->numOfSubplans, code, lino, _return,
                        TSDB_CODE_PLAN_INTERNAL_ERROR);

  pById = taosHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  QUERY_CHECK_NULL(pById, code, lino, _return, terrno);

  int32_t level = 0;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pEntity = NULL;
    FOREACH(pEntity, ((SNodeListNode*)pLevel)->pNodeList) {
      QUERY_CHECK_CONDITION(QUERY_NODE_PHYSICAL_SUBPLAN == nodeType(pEntity), code, lino, _return,
                            TSDB_CODE_PLAN_INTERNAL_ERROR);
      SSubplan* pSubplan = (SSubplan*)pEntity;
      QUERY_CHECK_CONDITION(pSubplan->level == level &&
                                (0 != level || NULL != pSubplan->pNode || NULL != pSubplan->pDataSink) &&
                                NULL == taosHashGet(pById, &pSubplan->id, sizeof(pSubplan->id)),
                            code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
      SNode* pChild = NULL;
      FOREACH(pChild, pSubplan->pChildren) {
        QUERY_CHECK_CONDITION(QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(pChild), code, lino, _return,
                              TSDB_CODE_PLAN_INTERNAL_ERROR);
      }
      code = taosHashPut(pById, &pSubplan->id, sizeof(pSubplan->id), &pSubplan, POINTER_BYTES);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    ++level;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pLinks); ++i) {
    const SSubplanLink* pLink = taosArrayGet(pLinks, i);
    QUERY_CHECK_NULL(pLink, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
    SSubplan** ppParent = taosHashGet(pById, &pLink->parentId, sizeof(pLink->parentId));
    SSubplan** ppChild = taosHashGet(pById, &pLink->childId, sizeof(pLink->childId));
    QUERY_CHECK_NULL(ppParent, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
    QUERY_CHECK_NULL(ppChild, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
    QUERY_CHECK_CONDITION((*ppChild)->level == (*ppParent)->level + 1, code, lino, _return,
                          TSDB_CODE_PLAN_INTERNAL_ERROR);
    SNode* pExisting = NULL;
    FOREACH(pExisting, (*ppParent)->pChildren) {
      QUERY_CHECK_CONDITION(pExisting != (SNode*)*ppChild, code, lino, _return,
                            TSDB_CODE_PLAN_INTERNAL_ERROR);
    }
    code = nodesListMakeAppend(&(*ppParent)->pChildren, (SNode*)*ppChild);
    QUERY_CHECK_CODE(code, lino, _return);
    code = nodesListMakeAppend(&(*ppChild)->pParents, (SNode*)*ppParent);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  level = 0;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pEntity = NULL;
    FOREACH(pEntity, ((SNodeListNode*)pLevel)->pNodeList) {
      if (level > 0) {
        QUERY_CHECK_NULL(((SSubplan*)pEntity)->pParents, code, lino, _return,
                         TSDB_CODE_PLAN_INTERNAL_ERROR);
      }
    }
    ++level;
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("%s failed at line %d since %s, queryId:%" PRIu64, __func__, lino, tstrerror(code),
               NULL == pPlan ? 0 : pPlan->queryId);
  }
  taosHashCleanup(pById);
  return code;
}

// Process-wide cache of validated timezone handles, keyed by timezone name.
// Decoding/cloning a plan used to tzalloc() (which reads and parses the zoneinfo file) once per
// node that carries a timezone name, e.g. every operator node of every subplan on every vgroup.
// Cached handles are shared read-only (localtime_rz/mktime_z don't mutate them): nodes only
// borrow them and never tzfree() one. The cache owns them and releases them all in
// nodesCleanupTimezoneCache().
//
// The key is the name as sent by the client, and the number of spellings that resolve to the
// same zone file is not bounded by the IANA list ("Asia//Shanghai", "Asia/./Shanghai", ...).
// So the cache is bounded explicitly: only canonical names are admitted, and at most
// NODES_TZ_CACHE_MAX entries. A name that is not admitted gets a handle that the node owns
// (ownsTimezone = true), exactly as before the cache existed.
#define NODES_TZ_CACHE_MAX 128

static SHashObj* g_nodesTimezoneCache = NULL;  // accessed with atomic_*_ptr
static int32_t   g_nodesTimezoneCacheCnt = 0;  // admitted entries, accessed atomically
static int32_t   g_nodesTimezoneCacheMax = NODES_TZ_CACHE_MAX;

#if defined(BUILD_TEST)
void nodesTestSetTimezoneCacheMax(int32_t max) { g_nodesTimezoneCacheMax = max; }
#endif

// True for a plain "Area/Location" style name or an offset/UTC form: no absolute path and no
// empty, "." or ".." path segment, so every distinct canonical spelling is a distinct zone.
static bool nodesIsCacheableTimezoneName(const char* pName) {
  if (pName[0] == '/') {
    return false;
  }
  const char* seg = pName;
  while (true) {
    const char* end = seg;
    while (*end != '\0' && *end != '/') ++end;
    size_t len = (size_t)(end - seg);
    if (len == 0 || (len == 1 && seg[0] == '.') || (len == 2 && seg[0] == '.' && seg[1] == '.')) {
      return false;
    }
    if (*end == '\0') {
      return true;
    }
    seg = end + 1;
  }
}

static void nodesFreeCachedTimezone(void* p) {
  timezone_t tz = *(timezone_t*)p;
  if (tz != NULL) {
    tzfree(tz);
  }
}

// Lazily create the cache. Not a pthread_once: the cache can be re-created if it is used
// again after nodesCleanupTimezoneCache().
static SHashObj* nodesAcquireTimezoneCache(void) {
  SHashObj* pCache = atomic_load_ptr(&g_nodesTimezoneCache);
  if (pCache != NULL) {
    return pCache;
  }

  SHashObj* pNew = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (pNew == NULL) {
    return NULL;
  }
  taosHashSetFreeFp(pNew, nodesFreeCachedTimezone);

  pCache = atomic_val_compare_exchange_ptr(&g_nodesTimezoneCache, NULL, pNew);
  if (pCache != NULL) {
    taosHashCleanup(pNew);  // another thread installed its cache first
    return pCache;
  }
  return pNew;
}

// Resolve a timezone name to a handle. *pOwned is false when the handle is borrowed from the
// cache, and true when the cache was unavailable and the caller has to tzfree() it.
static int32_t nodesGetCachedTimezone(const char* pTimezoneName, timezone_t* pTz, bool* pOwned) {
  SHashObj* pCache = nodesAcquireTimezoneCache();
  size_t    keyLen = strlen(pTimezoneName);

  if (pCache != NULL) {
    timezone_t* pCached = taosHashGet(pCache, pTimezoneName, keyLen);
    if (pCached != NULL && *pCached != NULL) {
      *pTz = *pCached;
      *pOwned = false;
      return TSDB_CODE_SUCCESS;
    }
  }

  timezone_t tz = NULL;
  int32_t    code = taosValidateTimezone(pTimezoneName, &tz);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  if (pCache != NULL && nodesIsCacheableTimezoneName(pTimezoneName)) {
    // Reserve a slot first so concurrent threads cannot overshoot the limit.
    if (atomic_add_fetch_32(&g_nodesTimezoneCacheCnt, 1) <= g_nodesTimezoneCacheMax) {
      if (taosHashPut(pCache, pTimezoneName, keyLen, &tz, sizeof(timezone_t)) == 0) {
        *pTz = tz;  // now owned by the cache
        *pOwned = false;
        return TSDB_CODE_SUCCESS;
      }
      // Another thread inserted the same name first: use its handle and drop ours. A failed
      // put does not take ownership (the dup-key path frees only the hash node).
      (void)atomic_sub_fetch_32(&g_nodesTimezoneCacheCnt, 1);
      timezone_t* pCached = taosHashGet(pCache, pTimezoneName, keyLen);
      if (pCached != NULL && *pCached != NULL) {
        tzfree(tz);
        *pTz = *pCached;
        *pOwned = false;
        return TSDB_CODE_SUCCESS;
      }
    } else {
      (void)atomic_sub_fetch_32(&g_nodesTimezoneCacheCnt, 1);  // full: not admitted
    }
  }

  // Not cached (non-canonical name, cache full or unavailable): the node owns the handle and
  // frees it with the node, as before the cache existed.
  *pTz = tz;
  *pOwned = true;
  return TSDB_CODE_SUCCESS;
}

int32_t nodesValidateTimezoneName(const char* pTimezoneName) {
  timezone_t tz = NULL;
  bool owned = false;
  int32_t code = nodesGetCachedTimezone(pTimezoneName, &tz, &owned);
  if (owned) tzfree(tz);
  return code;
}

// Release every cached timezone handle. Call only at process cleanup, after all plans/nodes
// that may borrow a cached handle are destroyed and no thread decodes plans any more.
void nodesCleanupTimezoneCache() {
  SHashObj* pCache = atomic_exchange_ptr(&g_nodesTimezoneCache, NULL);
  taosHashCleanup(pCache);  // tzfree()s each handle via nodesFreeCachedTimezone
  atomic_store_32(&g_nodesTimezoneCacheCnt, 0);
}

int32_t nodesDecodeTimezoneName(const char* pTimezoneName, char* pTimezoneBuf, int32_t bufSize,
                               void** pTimezone, bool* pOwnsTimezone) {
  if (pTimezoneName == NULL || pTimezoneName[0] == '\0') {
    return TSDB_CODE_SUCCESS;
  }

  timezone_t tz = NULL;
  bool       owned = false;
  int32_t    code = nodesGetCachedTimezone(pTimezoneName, &tz, &owned);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  tstrncpy(pTimezoneBuf, pTimezoneName, bufSize);
  *pTimezone = tz;
  *pOwnsTimezone = owned;
  return TSDB_CODE_SUCCESS;
}

int32_t nodesDecodeTimezoneNameInPlace(const char* pTimezoneName,
                                       void** pTimezone, bool* pOwnsTimezone) {
  if (pTimezoneName == NULL || pTimezoneName[0] == '\0') {
    return TSDB_CODE_SUCCESS;
  }

  timezone_t tz = NULL;
  bool       owned = false;
  int32_t    code = nodesGetCachedTimezone(pTimezoneName, &tz, &owned);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  *pTimezone = tz;
  *pOwnsTimezone = owned;
  return TSDB_CODE_SUCCESS;
}

const char* nodesGetCharsetName(const void* pCharsetCxt) {
  return taosConvCharset(pCharsetCxt);
}

int32_t nodesDecodeCharsetName(const char* pCharsetName, void** pCharsetCxt) {
  if (pCharsetName == NULL || pCharsetName[0] == '\0') {
    return TSDB_CODE_SUCCESS;
  }

  // Same as the process default: leave *pCharsetCxt untouched -- NULL already
  // means tsCharset at every conversion site -- and skip the conv registry.
  // taosConvInit is itself a process-wide cache keyed by name, so it is the
  // single source of truth; do not add a second cache layer here (a thread-
  // local memo would dangle across taosConvDestroy / taos_cleanup).
  if (strcasecmp(pCharsetName, tsCharset) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  void* pCxt = taosConvInit(pCharsetName);
  if (pCxt == NULL) {
    int32_t code =
        (terrno != TSDB_CODE_SUCCESS) ? terrno : TSDB_CODE_TSC_INVALID_VALUE;
    nodesError("failed to init charset context for charset:%s, code:0x%x",
               pCharsetName, code);
    return code;
  }

  *pCharsetCxt = pCxt;
  return TSDB_CODE_SUCCESS;
}

char* getJoinTypeString(EJoinType type) {
  static char* joinType[] = {"", "INNER", "LEFT", "RIGHT", "FULL"};
  return joinType[type];
}

char* getJoinSTypeString(EJoinSubType type) {
  static char* joinSType[] = {"", "", "OUTER", "SEMI", "ANTI", "ANY", "ASOF", "WINDOW"};
  return joinSType[type];
}

char* getFullJoinTypeString(EJoinType type, EJoinSubType stype) {
  static char* joinFullType[][8] = {
      {"INNER", "INNER", "INNER", "INNER", "INNER", "INNER ANY", "INNER", "INNER"},
      {"LEFT", "LEFT", "LEFT OUTER", "LEFT SEMI", "LEFT ANTI", "LEFT ANY", "LEFT ASOF", "LEFT WINDOW"},
      {"RIGHT", "RIGHT", "RIGHT OUTER", "RIGHT SEMI", "RIGHT ANTI", "RIGHT ANY", "RIGHT ASOF", "RIGHT WINDOW"},
      {"FULL", "FULL", "FULL OUTER", "FULL", "FULL", "FULL ANY", "FULL", "FULL"}};
  return joinFullType[type][stype];
}

int32_t mergeJoinConds(SNode** ppDst, SNode** ppSrc) {
  if (NULL == *ppSrc) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == *ppDst) {
    *ppDst = *ppSrc;
    *ppSrc = NULL;
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(*ppSrc) &&
      ((SLogicConditionNode*)(*ppSrc))->condType == LOGIC_COND_TYPE_AND) {
    TSWAP(*ppDst, *ppSrc);
  }
  int32_t code = 0;
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(*ppDst)) {
    SLogicConditionNode* pDst = (SLogicConditionNode*)*ppDst;
    if (pDst->condType == LOGIC_COND_TYPE_AND) {
      if (QUERY_NODE_LOGIC_CONDITION == nodeType(*ppSrc) &&
          ((SLogicConditionNode*)(*ppSrc))->condType == LOGIC_COND_TYPE_AND) {
        code = nodesListStrictAppendList(pDst->pParameterList, ((SLogicConditionNode*)(*ppSrc))->pParameterList);
        ((SLogicConditionNode*)(*ppSrc))->pParameterList = NULL;
      } else {
        code = nodesListStrictAppend(pDst->pParameterList, *ppSrc);
        *ppSrc = NULL;
      }
      nodesDestroyNode(*ppSrc);
      *ppSrc = NULL;

      return code;
    }
  }

  SLogicConditionNode* pLogicCond = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogicCond);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pLogicCond->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pLogicCond->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  pLogicCond->condType = LOGIC_COND_TYPE_AND;
  pLogicCond->pParameterList = NULL;
  code = nodesListMakeStrictAppend(&pLogicCond->pParameterList, *ppSrc);
  if (TSDB_CODE_SUCCESS == code) {
    *ppSrc = NULL;
    code = nodesListMakeStrictAppend(&pLogicCond->pParameterList, *ppDst);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *ppDst = (SNode*)pLogicCond;
  }
  return code;
}

static int32_t callocNodeChunk(SNodeAllocator* pAllocator, SNodeMemChunk** pOutChunk) {
  SNodeMemChunk* pNewChunk = taosMemoryCalloc(1, sizeof(SNodeMemChunk) + pAllocator->chunkSize);
  if (NULL == pNewChunk) {
    if (pOutChunk) *pOutChunk = NULL;
    return terrno;
  }
  pNewChunk->pBuf = (char*)(pNewChunk + 1);
  pNewChunk->availableSize = pAllocator->chunkSize;
  pNewChunk->usedSize = 0;
  pNewChunk->pNext = NULL;
  if (NULL != pAllocator->pCurrChunk) {
    pAllocator->pCurrChunk->pNext = pNewChunk;
  }
  pAllocator->pCurrChunk = pNewChunk;
  if (NULL == pAllocator->pChunks) {
    pAllocator->pChunks = pNewChunk;
  }
  ++(pAllocator->chunkNum);
  if (pOutChunk) *pOutChunk = pNewChunk;
  return TSDB_CODE_SUCCESS;
}

static int32_t nodesCallocImpl(int32_t size, void** pOut) {
  if (NULL == g_pNodeAllocator) {
    *pOut = taosMemoryCalloc(1, size);
    if (!*pOut) return terrno;
    return TSDB_CODE_SUCCESS;
  }

  int32_t alignedSize = size;
#ifdef NO_UNALIGNED_ACCESS
  alignedSize = (size + 3) & (~3);
#endif
  if (g_pNodeAllocator->pCurrChunk->usedSize + alignedSize > g_pNodeAllocator->pCurrChunk->availableSize) {
    int32_t code = callocNodeChunk(g_pNodeAllocator, NULL);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemFreeClear(*pOut);
      return code;
    }
  }
  void* p = g_pNodeAllocator->pCurrChunk->pBuf + g_pNodeAllocator->pCurrChunk->usedSize;
  g_pNodeAllocator->pCurrChunk->usedSize += alignedSize;
  *pOut = p;
  return TSDB_CODE_SUCCESS;
  ;
}

#ifdef NO_UNALIGNED_ACCESS
#define NODE_ALLOCATOR_HEAD_LEN 4
#else
#define NODE_ALLOCATOR_HEAD_LEN 1
#endif

static int32_t nodesCalloc(int32_t num, int32_t size, void** pOut) {
  void*   p = NULL;
  int32_t code = nodesCallocImpl(num * size + NODE_ALLOCATOR_HEAD_LEN, &p);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  *(char*)p = (NULL != g_pNodeAllocator) ? 1 : 0;
  *pOut = (char*)p + NODE_ALLOCATOR_HEAD_LEN;
#if defined(BUILD_TEST)
  if (NULL == g_pNodeAllocator) {
    ++g_nodesTestLiveAllocations;
  }
#endif
  return TSDB_CODE_SUCCESS;
}

void nodesFree(void* p) {
  char* ptr = (char*)p - NODE_ALLOCATOR_HEAD_LEN;
  if (0 == *ptr) {
#if defined(BUILD_TEST)
    --g_nodesTestLiveAllocations;
#endif
    taosMemoryFree(ptr);
  }
  return;
}

#if defined(BUILD_TEST)
int64_t nodesTestGetLiveAllocations(void) {
  return g_nodesTestLiveAllocations;
}
#endif

static int32_t createNodeAllocator(int32_t chunkSize, SNodeAllocator** pAllocator) {
  *pAllocator = taosMemoryCalloc(1, sizeof(SNodeAllocator));
  if (NULL == *pAllocator) {
    return terrno;
  }
  (*pAllocator)->chunkSize = chunkSize;
  int32_t code = callocNodeChunk(*pAllocator, NULL);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFreeClear(*pAllocator);
    return code;
  }
  if (0 != taosThreadMutexInit(&(*pAllocator)->mutex, NULL)) {
    return TAOS_SYSTEM_ERROR(ERRNO);
  }
  return TSDB_CODE_SUCCESS;
}

static void destroyNodeAllocator(void* p) {
  if (NULL == p) {
    return;
  }

  SNodeAllocator* pAllocator = p;

  nodesDebug("QID:0x%" PRIx64 ", destroy allocatorId:0x%" PRIx64 ", chunkNum:%d, chunkTotakSize:%d",
             pAllocator->queryId, pAllocator->self, pAllocator->chunkNum, pAllocator->chunkNum * pAllocator->chunkSize);

  SNodeMemChunk* pChunk = pAllocator->pChunks;
  while (NULL != pChunk) {
    SNodeMemChunk* pTemp = pChunk->pNext;
    taosMemoryFree(pChunk);
    pChunk = pTemp;
  }
  (void)taosThreadMutexDestroy(&pAllocator->mutex);
  taosMemoryFree(pAllocator);
}

int32_t nodesInitAllocatorSet() {
  if (g_allocatorReqRefPool >= 0) {
    nodesWarn("nodes already initialized");
    return TSDB_CODE_SUCCESS;
  }

  g_allocatorReqRefPool = taosOpenRef(1024, destroyNodeAllocator);
  if (g_allocatorReqRefPool < 0) {
    nodesError("init nodes failed");
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  return TSDB_CODE_SUCCESS;
}

void nodesDestroyAllocatorSet() {
  if (g_allocatorReqRefPool >= 0) {
    SNodeAllocator* pAllocator = taosIterateRef(g_allocatorReqRefPool, 0);
    int64_t         refId = 0;
    while (NULL != pAllocator) {
      refId = pAllocator->self;
      int32_t code = taosRemoveRef(g_allocatorReqRefPool, refId);
      if (TSDB_CODE_SUCCESS != code) {
        nodesError("failed to remove ref at %s:%d, rsetId:%d, refId:%" PRId64, __func__, __LINE__,
                   g_allocatorReqRefPool, refId);
      }
      pAllocator = taosIterateRef(g_allocatorReqRefPool, refId);
    }
    taosCloseRef(g_allocatorReqRefPool);
  }
}

int32_t nodesCreateAllocator(int64_t queryId, int32_t chunkSize, int64_t* pAllocatorId) {
  SNodeAllocator* pAllocator = NULL;
  int32_t         code = createNodeAllocator(chunkSize, &pAllocator);
  if (TSDB_CODE_SUCCESS == code) {
    pAllocator->self = taosAddRef(g_allocatorReqRefPool, pAllocator);
    if (pAllocator->self <= 0) {
      return terrno;
    }
    pAllocator->queryId = queryId;
    *pAllocatorId = pAllocator->self;
  }
  return code;
}

int32_t nodesSimAcquireAllocator(int64_t allocatorId) {
  if (allocatorId <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SNodeAllocator* pAllocator = taosAcquireRef(g_allocatorReqRefPool, allocatorId);
  if (NULL == pAllocator) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t nodesSimReleaseAllocator(int64_t allocatorId) {
  if (allocatorId <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  return taosReleaseRef(g_allocatorReqRefPool, allocatorId);
}

int32_t nodesAcquireAllocator(int64_t allocatorId) {
  if (allocatorId <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SNodeAllocator* pAllocator = taosAcquireRef(g_allocatorReqRefPool, allocatorId);
  if (NULL == pAllocator) {
    return terrno;
  }
  (void)taosThreadMutexLock(&pAllocator->mutex);
  g_pNodeAllocator = pAllocator;
  return TSDB_CODE_SUCCESS;
}

int32_t nodesReleaseAllocator(int64_t allocatorId) {
  if (allocatorId <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == g_pNodeAllocator) {
    nodesError("allocatorId:0x%" PRIx64
               ", release failed, The nodesReleaseAllocator function needs to be called after the "
               "nodesAcquireAllocator function is called!",
               allocatorId);
    return TSDB_CODE_FAILED;
  }
  SNodeAllocator* pAllocator = g_pNodeAllocator;
  g_pNodeAllocator = NULL;
  (void)taosThreadMutexUnlock(&pAllocator->mutex);
  return taosReleaseRef(g_allocatorReqRefPool, allocatorId);
}

int64_t nodesMakeAllocatorWeakRef(int64_t allocatorId) {
  if (allocatorId <= 0) {
    return 0;
  }

  SNodeAllocator* pAllocator = taosAcquireRef(g_allocatorReqRefPool, allocatorId);
  if (NULL == pAllocator) {
    nodesError("allocatorId:0x%" PRIx64 ", weak reference failed", allocatorId);
    return -1;
  }
  return pAllocator->self;
}

int64_t nodesReleaseAllocatorWeakRef(int64_t allocatorId) { return taosReleaseRef(g_allocatorReqRefPool, allocatorId); }

void nodesDestroyAllocator(int64_t allocatorId) {
  if (allocatorId <= 0) {
    return;
  }

  int32_t code = taosRemoveRef(g_allocatorReqRefPool, allocatorId);
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("failed to remove ref at %s:%d, rsetId:%d, refId:%" PRId64, __func__, __LINE__, g_allocatorReqRefPool,
               allocatorId);
  }
}

static int32_t makeNode(ENodeType type, int32_t size, SNode** ppNode) {
  SNode*  p = NULL;
  int32_t code = nodesCalloc(1, size, (void**)&p);
  if (TSDB_CODE_SUCCESS == code) {
    setNodeType(p, type);
    *ppNode = p;
  }
  return code;
}

int32_t nodesMakeNode(ENodeType type, SNode** ppNodeOut) {
  SNode*  pNode = NULL;
  int32_t code = 0;
  switch (type) {
    case QUERY_NODE_CQ_WINDOW_PARAM:
      code = makeNode(type, sizeof(SCqWindowParamNode), &pNode);
      break;
    case QUERY_NODE_OUTER_REF:
      code = makeNode(type, sizeof(SOuterRefNode), &pNode);
      break;
    case QUERY_NODE_CORRELATION_PARAM:
      code = makeNode(type, sizeof(SCorrelationParamNode), &pNode);
      if (TSDB_CODE_SUCCESS == code) {
        ((SCorrelationParamNode*)pNode)->paramId = -1;
      }
      break;
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
      code = makeNode(type, sizeof(SCorrelationParamBindingNode), &pNode);
      if (TSDB_CODE_SUCCESS == code) {
        SCorrelationParamBindingNode* pBinding = (SCorrelationParamBindingNode*)pNode;
        pBinding->paramId = -1;
        pBinding->sourceBlockId = -1;
        pBinding->sourceSlotId = -1;
        pBinding->inheritedParamId = -1;
      }
      break;
    case QUERY_NODE_CORRELATED_SUBQUERY:
      code = makeNode(type, sizeof(SCorrelatedSubqueryNode), &pNode);
      if (TSDB_CODE_SUCCESS == code) {
        ((SCorrelatedSubqueryNode*)pNode)->templateId = -1;
      }
      break;
    case QUERY_NODE_CORRELATION_TEMPLATE:
      code = makeNode(type, sizeof(SCorrelationTemplateNode), &pNode);
      if (TSDB_CODE_SUCCESS == code) {
        ((SCorrelationTemplateNode*)pNode)->templateId = -1;
      }
      break;
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      code = makeNode(type, sizeof(SCorrelationTimeRangeInitNode), &pNode);
      if (TSDB_CODE_SUCCESS == code) {
        ((SCorrelationTimeRangeInitNode*)pNode)->targetBlockId = -1;
      }
      break;
    case QUERY_NODE_COLUMN:
      code = makeNode(type, sizeof(SColumnNode), &pNode);
      break;
    case QUERY_NODE_VALUE:
      code = makeNode(type, sizeof(SValueNode), &pNode);
      break;
    case QUERY_NODE_OPERATOR:
      code = makeNode(type, sizeof(SOperatorNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_CONDITION:
      code = makeNode(type, sizeof(SLogicConditionNode), &pNode);
      break;
    case QUERY_NODE_FUNCTION:
      code = makeNode(type, sizeof(SFunctionNode), &pNode);
      break;
    case QUERY_NODE_REAL_TABLE:
      code = makeNode(type, sizeof(SRealTableNode), &pNode);
      break;
    case QUERY_NODE_VIRTUAL_TABLE:
      code = makeNode(type, sizeof(SVirtualTableNode), &pNode);
      break;
    case QUERY_NODE_TEMP_TABLE:
      code = makeNode(type, sizeof(STempTableNode), &pNode);
      break;
    case QUERY_NODE_TEXT_TABLE:
      code = makeNode(type, sizeof(STextTableNode), &pNode);
      break;
    case QUERY_NODE_FILE_TABLE:
      code = makeNode(type, sizeof(SFileTableNode), &pNode);
      break;
    case QUERY_NODE_PLACE_HOLDER_TABLE:
      code = makeNode(type, sizeof(SPlaceHolderTableNode), &pNode);
      break;
    case QUERY_NODE_TIME_RANGE:
      code = makeNode(type, sizeof(STimeRangeNode), &pNode);
      break;
    case QUERY_NODE_STREAM:
      code = makeNode(type, sizeof(SStreamNode), &pNode);
      break;
    case QUERY_NODE_STREAM_OUT_TABLE:
      code = makeNode(type, sizeof(SStreamOutTableNode), &pNode);
      break;
    case QUERY_NODE_JOIN_TABLE:
      code = makeNode(type, sizeof(SJoinTableNode), &pNode);
      break;
    case QUERY_NODE_GROUPING_SET:
      code = makeNode(type, sizeof(SGroupingSetNode), &pNode);
      break;
    case QUERY_NODE_ORDER_BY_EXPR:
      code = makeNode(type, sizeof(SOrderByExprNode), &pNode);
      break;
    case QUERY_NODE_LIMIT:
      code = makeNode(type, sizeof(SLimitNode), &pNode);
      break;
    case QUERY_NODE_STATE_WINDOW:
      code = makeNode(type, sizeof(SStateWindowNode), &pNode);
      break;
    case QUERY_NODE_SESSION_WINDOW:
      code = makeNode(type, sizeof(SSessionWindowNode), &pNode);
      break;
    case QUERY_NODE_INTERVAL_WINDOW:
      code = makeNode(type, sizeof(SIntervalWindowNode), &pNode);
      break;
    case QUERY_NODE_SLIDING_WINDOW:
      code = makeNode(type, sizeof(SSlidingWindowNode), &pNode);
      break;
    case QUERY_NODE_PERIOD_WINDOW:
      code = makeNode(type, sizeof(SPeriodWindowNode), &pNode);
      break;
    case QUERY_NODE_STREAM_TRIGGER:
      code = makeNode(type, sizeof(SStreamTriggerNode), &pNode);
      break;
    case QUERY_NODE_STREAM_CALC_RANGE:
      code = makeNode(type, sizeof(SStreamCalcRangeNode), &pNode);
      break;
    case QUERY_NODE_STREAM_TAG_DEF:
      code = makeNode(type, sizeof(SStreamTagDefNode), &pNode);
      break;
    case QUERY_NODE_NODE_LIST:
      code = makeNode(type, sizeof(SNodeListNode), &pNode);
      break;
    case QUERY_NODE_SURROUND:
      code = makeNode(type, sizeof(SSurroundNode), &pNode);
      break;
    case QUERY_NODE_FILL:
      code = makeNode(type, sizeof(SFillNode), &pNode);
      break;
    case QUERY_NODE_RAW_EXPR:
      code = makeNode(type, sizeof(SRawExprNode), &pNode);
      break;
    case QUERY_NODE_TARGET:
      code = makeNode(type, sizeof(STargetNode), &pNode);
      break;
    case QUERY_NODE_DATABLOCK_DESC:
      code = makeNode(type, sizeof(SDataBlockDescNode), &pNode);
      break;
    case QUERY_NODE_SLOT_DESC:
      code = makeNode(type, sizeof(SSlotDescNode), &pNode);
      break;
    case QUERY_NODE_COLUMN_DEF:
      code = makeNode(type, sizeof(SColumnDefNode), &pNode);
      break;
    case QUERY_NODE_DOWNSTREAM_SOURCE:
      code = makeNode(type, sizeof(SDownstreamSourceNode), &pNode);
      break;
    case QUERY_NODE_DATABASE_OPTIONS:
      code = makeNode(type, sizeof(SDatabaseOptions), &pNode);
      break;
    case QUERY_NODE_TABLE_OPTIONS:
      code = makeNode(type, sizeof(STableOptions), &pNode);
      break;
    case QUERY_NODE_COLUMN_OPTIONS:
      code = makeNode(type, sizeof(SColumnOptions), &pNode);
      break;
    case QUERY_NODE_INDEX_OPTIONS:
      code = makeNode(type, sizeof(SIndexOptions), &pNode);
      break;
    case QUERY_NODE_EXPLAIN_OPTIONS:
      code = makeNode(type, sizeof(SExplainOptions), &pNode);
      break;
    case QUERY_NODE_STREAM_TRIGGER_OPTIONS:
      code = makeNode(type, sizeof(SStreamTriggerOptions), &pNode);
      break;
    case QUERY_NODE_STREAM_WINDOW_PLAN:
      code = makeNode(type, sizeof(SStreamWindowPlanNode), &pNode);
      break;
    case QUERY_NODE_STREAM_WINDOW_LAYER:
      code = makeNode(type, sizeof(SStreamWindowLayerNode), &pNode);
      break;
    case QUERY_NODE_TIME_ALIGN_TABLE:
      code = makeNode(type, sizeof(STimeAlignTableNode), &pNode);
      break;
    case QUERY_NODE_LEFT_VALUE:
      code = makeNode(type, sizeof(SLeftValueNode), &pNode);
      break;
    case QUERY_NODE_COLUMN_REF:
      code = makeNode(type, sizeof(SColumnRefNode), &pNode);
      break;
    case QUERY_NODE_TAG_REF_COLUMN:
      code = makeNode(type, sizeof(STagRefColumn), &pNode);
      break;
    case QUERY_NODE_WHEN_THEN:
      code = makeNode(type, sizeof(SWhenThenNode), &pNode);
      break;
    case QUERY_NODE_CASE_WHEN:
      code = makeNode(type, sizeof(SCaseWhenNode), &pNode);
      break;
    case QUERY_NODE_EVENT_WINDOW:
      code = makeNode(type, sizeof(SEventWindowNode), &pNode);
      break;
    case QUERY_NODE_EVENT_START_LEAF:
      code = makeNode(type, sizeof(SEventStartLeafNode), &pNode);
      break;
    case QUERY_NODE_COUNT_WINDOW:
      code = makeNode(type, sizeof(SCountWindowNode), &pNode);
      break;
    case QUERY_NODE_COUNT_WINDOW_ARGS:
      code = makeNode(type, sizeof(SCountWindowArgs), &pNode);
      break;
    case QUERY_NODE_ANOMALY_WINDOW:
      code = makeNode(type, sizeof(SAnomalyWindowNode), &pNode);
      break;
    case QUERY_NODE_EXTERNAL_WINDOW:
      code = makeNode(type, sizeof(SExternalWindowNode), &pNode);
      break;
    case QUERY_NODE_HINT:
      code = makeNode(type, sizeof(SHintNode), &pNode);
      break;
    case QUERY_NODE_VIEW:
      code = makeNode(type, sizeof(SViewNode), &pNode);
      break;
    case QUERY_NODE_WINDOW_OFFSET:
      code = makeNode(type, sizeof(SWindowOffsetNode), &pNode);
      break;
    case QUERY_NODE_SQL_WINDOW_SPEC:
      code = makeNode(type, sizeof(SWindowSpecNode), &pNode);
      break;
    case QUERY_NODE_SQL_WINDOW_FRAME:
      code = makeNode(type, sizeof(SWindowFrameNode), &pNode);
      break;
    case QUERY_NODE_SQL_NAMED_WINDOW:
      code = makeNode(type, sizeof(SNamedWindowNode), &pNode);
      break;
    case QUERY_NODE_RANGE_AROUND:
      code = makeNode(type, sizeof(SRangeAroundNode), &pNode);
      break;
    case QUERY_NODE_STREAM_NOTIFY_OPTIONS:
      code = makeNode(type, sizeof(SStreamNotifyOptions), &pNode);
      break;
    case QUERY_NODE_REMOTE_VALUE:
      code = makeNode(type, sizeof(SRemoteValueNode), &pNode);
      break;
    case QUERY_NODE_REMOTE_VALUE_LIST:
      code = makeNode(type, sizeof(SRemoteValueListNode), &pNode);
      break;
    case QUERY_NODE_REMOTE_ROW:
      code = makeNode(type, sizeof(SRemoteRowNode), &pNode);
      break;
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      code = makeNode(type, sizeof(SRemoteZeroRowsNode), &pNode);
      break;
    case QUERY_NODE_REMOTE_TABLE:
      code = makeNode(type, sizeof(SRemoteTableNode), &pNode);
      break;
    case QUERY_NODE_UPDATE_TAG_VALUE:
      code = makeNode(type, sizeof(SUpdateTagValueNode), &pNode);
      break;
    case QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE:
      code = makeNode(type, sizeof(SAlterTableUpdateTagValClause), &pNode);
      break;
    case QUERY_NODE_TRUE_FOR:
      code = makeNode(type, sizeof(STrueForNode), &pNode);
      break;
    case QUERY_NODE_SET_OPERATOR:
      code = makeNode(type, sizeof(SSetOperator), &pNode);
      break;
    case QUERY_NODE_SELECT_STMT:
      code = makeNode(type, sizeof(SSelectStmt), &pNode);
      break;
    case QUERY_NODE_VNODE_MODIFY_STMT:
      code = makeNode(type, sizeof(SVnodeModifyOpStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_DATABASE_STMT:
      code = makeNode(type, sizeof(SCreateDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_DROP_DATABASE_STMT:
      code = makeNode(type, sizeof(SDropDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_DATABASE_STMT:
      code = makeNode(type, sizeof(SAlterDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_FLUSH_DATABASE_STMT:
      code = makeNode(type, sizeof(SFlushDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_TRIM_DATABASE_STMT:
      code = makeNode(type, sizeof(STrimDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_SSMIGRATE_DATABASE_STMT:
      code = makeNode(type, sizeof(SSsMigrateDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_TABLE_STMT:
      code = makeNode(type, sizeof(SCreateTableStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_SUBTABLE_CLAUSE:
      code = makeNode(type, sizeof(SCreateSubTableClause), &pNode);
      break;
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
      code = makeNode(type, sizeof(SCreateVTableStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
      code = makeNode(type, sizeof(SCreateVSubTableStmt), &pNode);
      break;
    case QUERY_NODE_REFERENCE_DECL:
      code = makeNode(type, sizeof(SReferenceDeclNode), &pNode);
      break;
    case QUERY_NODE_SERIES_DECL:
      code = makeNode(type, sizeof(SSeriesDeclNode), &pNode);
      break;
    case QUERY_NODE_SERIES_TAG_ASSIGN:
      code = makeNode(type, sizeof(SNode), &pNode);
      break;
    case QUERY_NODE_CREATE_SUBTABLE_FROM_FILE_CLAUSE:
      code = makeNode(type, sizeof(SCreateSubTableFromFileClause), &pNode);
      break;
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
      code = makeNode(type, sizeof(SCreateMultiTablesStmt), &pNode);
      break;
    case QUERY_NODE_DROP_TABLE_CLAUSE:
      code = makeNode(type, sizeof(SDropTableClause), &pNode);
      break;
    case QUERY_NODE_DROP_TABLE_STMT:
      code = makeNode(type, sizeof(SDropTableStmt), &pNode);
      break;
    case QUERY_NODE_DROP_SUPER_TABLE_STMT:
      code = makeNode(type, sizeof(SDropSuperTableStmt), &pNode);
      break;
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      code = makeNode(type, sizeof(SDropVirtualTableStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_TABLE_STMT:
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT:
      code = makeNode(type, sizeof(SAlterTableStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_MOUNT_STMT:
      code = makeNode(type, sizeof(SCreateMountStmt), &pNode);
      break;
    case QUERY_NODE_DROP_MOUNT_STMT:
      code = makeNode(type, sizeof(SDropMountStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_RSMA_STMT:
      code = makeNode(type, sizeof(SCreateRsmaStmt), &pNode);
      break;
    case QUERY_NODE_DROP_RSMA_STMT:
      code = makeNode(type, sizeof(SDropRsmaStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_RSMA_STMT:
      code = makeNode(type, sizeof(SAlterRsmaStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_USER_STMT:
      code = makeNode(type, sizeof(SCreateUserStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_ENCRYPT_ALGORITHMS_STMT:
      code = makeNode(type, sizeof(SCreateEncryptAlgrStmt), &pNode);
      break;
    case QUERY_NODE_DROP_ENCRYPT_ALGR_STMT:
      code = makeNode(type, sizeof(SDropEncryptAlgrStmt), &pNode);
      break;
    case QUERY_NODE_BEGIN_TRANS_STMT:
      code = makeNode(type, sizeof(SBeginTransStmt), &pNode);
      break;
    case QUERY_NODE_COMMIT_TRANS_STMT:
      code = makeNode(type, sizeof(SCommitTransStmt), &pNode);
      break;
    case QUERY_NODE_ROLLBACK_TRANS_STMT:
      code = makeNode(type, sizeof(SRollbackTransStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_USER_STMT:
      code = makeNode(type, sizeof(SAlterUserStmt), &pNode);
      break;
    case QUERY_NODE_DROP_USER_STMT:
      code = makeNode(type, sizeof(SDropUserStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_ROLE_STMT:
      code = makeNode(type, sizeof(SCreateRoleStmt), &pNode);
      break;
    case QUERY_NODE_DROP_ROLE_STMT:
      code = makeNode(type, sizeof(SDropRoleStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_ROLE_STMT:
      code = makeNode(type, sizeof(SAlterRoleStmt), &pNode);
      break;
    case QUERY_NODE_USE_DATABASE_STMT:
      code = makeNode(type, sizeof(SUseDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_USE_EXT_SOURCE_STMT:
      code = makeNode(type, sizeof(SUseExtSourceStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_DNODE_STMT:
      code = makeNode(type, sizeof(SCreateDnodeStmt), &pNode);
      break;
    case QUERY_NODE_DROP_DNODE_STMT:
      code = makeNode(type, sizeof(SDropDnodeStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_DNODE_STMT:
      code = makeNode(type, sizeof(SAlterDnodeStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_ANODE_STMT:
      code = makeNode(type, sizeof(SCreateAnodeStmt), &pNode);
      break;
    case QUERY_NODE_DROP_ANODE_STMT:
      code = makeNode(type, sizeof(SDropAnodeStmt), &pNode);
      break;
    case QUERY_NODE_UPDATE_ANODE_STMT:
      code = makeNode(type, sizeof(SUpdateAnodeStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_BNODE_STMT:
      code = makeNode(type, sizeof(SCreateBnodeStmt), &pNode);
      break;
    case QUERY_NODE_DROP_BNODE_STMT:
      code = makeNode(type, sizeof(SDropBnodeStmt), &pNode);
      break;
    case QUERY_NODE_BNODE_OPTIONS:
      code = makeNode(type, sizeof(SBnodeOptions), &pNode);
      break;
    case QUERY_NODE_DATE_TIME_RANGE:
      code = makeNode(type, sizeof(SDateTimeRangeNode), &pNode);
      break;
    case QUERY_NODE_IP_RANGE:
      code = makeNode(type, sizeof(SIpRangeNode), &pNode);
      break;
    case QUERY_NODE_USER_OPTIONS:
      code = makeNode(type, sizeof(SUserOptions), &pNode);
      break;
    case QUERY_NODE_TOKEN_OPTIONS:
      code = makeNode(type, sizeof(STokenOptions), &pNode);
      break;
    case QUERY_NODE_CREATE_INDEX_STMT:
      code = makeNode(type, sizeof(SCreateIndexStmt), &pNode);
      break;
    case QUERY_NODE_DROP_INDEX_STMT:
      code = makeNode(type, sizeof(SDropIndexStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_QNODE_STMT:
    case QUERY_NODE_CREATE_BACKUP_NODE_STMT:
    case QUERY_NODE_CREATE_SNODE_STMT:
    case QUERY_NODE_CREATE_MNODE_STMT:
      code = makeNode(type, sizeof(SCreateComponentNodeStmt), &pNode);
      break;
    case QUERY_NODE_DROP_QNODE_STMT:
    case QUERY_NODE_DROP_BACKUP_NODE_STMT:
    case QUERY_NODE_DROP_SNODE_STMT:
    case QUERY_NODE_DROP_MNODE_STMT:
      code = makeNode(type, sizeof(SDropComponentNodeStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_TOPIC_STMT:
      code = makeNode(type, sizeof(SCreateTopicStmt), &pNode);
      break;
    case QUERY_NODE_DROP_TOPIC_STMT:
      code = makeNode(type, sizeof(SDropTopicStmt), &pNode);
      break;
    case QUERY_NODE_SEEK_TOPIC_STMT:
      code = makeNode(type, sizeof(SSeekTopicStmt), &pNode);
      break;
    case QUERY_NODE_DROP_CGROUP_STMT:
      code = makeNode(type, sizeof(SDropCGroupStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_LOCAL_STMT:
      code = makeNode(type, sizeof(SAlterLocalStmt), &pNode);
      break;
    case QUERY_NODE_SET_TIMEZONE_STMT:
      code = makeNode(type, sizeof(SSetTimezoneStmt), &pNode);
      break;
    case QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT:
      code = makeNode(type, sizeof(SSetFirstDayOfWeekStmt), &pNode);
      break;
    case QUERY_NODE_EXPLAIN_STMT:
      code = makeNode(type, sizeof(SExplainStmt), &pNode);
      break;
    case QUERY_NODE_DESCRIBE_STMT:
      code = makeNode(type, sizeof(SDescribeStmt), &pNode);
      break;
    case QUERY_NODE_RESET_QUERY_CACHE_STMT:
      code = makeNode(type, sizeof(SResetQueryCacheStmt), &pNode);
      break;
    case QUERY_NODE_COMPACT_DATABASE_STMT:
      code = makeNode(type, sizeof(SCompactDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_BACKUP_STMT:
      code = makeNode(type, sizeof(SCreateBackupStmt), &pNode);
      break;
    case QUERY_NODE_ROLLUP_DATABASE_STMT:
      code = makeNode(type, sizeof(SRollupDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_SCAN_DATABASE_STMT:
      code = makeNode(type, sizeof(SScanDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_COMPACT_VGROUPS_STMT:
      code = makeNode(type, sizeof(SCompactVgroupsStmt), &pNode);
      break;
    case QUERY_NODE_ROLLUP_VGROUPS_STMT:
      code = makeNode(type, sizeof(SRollupVgroupsStmt), &pNode);
      break;
    case QUERY_NODE_SCAN_VGROUPS_STMT:
      code = makeNode(type, sizeof(SScanVgroupsStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_FUNCTION_STMT:
      code = makeNode(type, sizeof(SCreateFunctionStmt), &pNode);
      break;
    case QUERY_NODE_DROP_FUNCTION_STMT:
      code = makeNode(type, sizeof(SDropFunctionStmt), &pNode);
      break;
    case QUERY_NODE_DESCRIBE_STREAM_STMT:
      code = makeNode(type, sizeof(SDescribeStreamStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_STREAM_STMT:
      code = makeNode(type, sizeof(SCreateStreamStmt), &pNode);
      break;
    case QUERY_NODE_DROP_STREAM_STMT:
      code = makeNode(type, sizeof(SDropStreamStmt), &pNode);
      break;
    case QUERY_NODE_RELOAD_STREAM_STMT:
      code = makeNode(type, sizeof(SReloadStreamStmt), &pNode);
      break;
    case QUERY_NODE_PAUSE_STREAM_STMT:
      code = makeNode(type, sizeof(SPauseStreamStmt), &pNode);
      break;
    case QUERY_NODE_RESUME_STREAM_STMT:
      code = makeNode(type, sizeof(SResumeStreamStmt), &pNode);
      break;
    case QUERY_NODE_RECALCULATE_STREAM_STMT:
      code = makeNode(type, sizeof(SRecalcStreamStmt), &pNode);
      break;

    case QUERY_NODE_BALANCE_VGROUP_STMT:
      code = makeNode(type, sizeof(SBalanceVgroupStmt), &pNode);
      break;
    case QUERY_NODE_FLUSH_MNODE_STMT:
      code = makeNode(type, sizeof(SFlushMnodeStmt), &pNode);
      break;
    case QUERY_NODE_ASSIGN_LEADER_STMT:
      code = makeNode(type, sizeof(SAssignLeaderStmt), &pNode);
      break;
    case QUERY_NODE_BALANCE_VGROUP_LEADER_STMT:
      code = makeNode(type, sizeof(SBalanceVgroupLeaderStmt), &pNode);
      break;
    case QUERY_NODE_BALANCE_VGROUP_LEADER_DATABASE_STMT:
      code = makeNode(type, sizeof(SBalanceVgroupLeaderStmt), &pNode);
      break;
    case QUERY_NODE_SET_VGROUP_KEEP_VERSION_STMT:
      code = makeNode(type, sizeof(SSetVgroupKeepVersionStmt), &pNode);
      break;
    case QUERY_NODE_TRIM_DATABASE_WAL_STMT:
      code = makeNode(type, sizeof(STrimDbWalStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_TOKEN_STMT:
      code = makeNode(type, sizeof(SCreateTokenStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_TOKEN_STMT:
      code = makeNode(type, sizeof(SAlterTokenStmt), &pNode);
      break;
    case QUERY_NODE_DROP_TOKEN_STMT:
      code = makeNode(type, sizeof(SDropTokenStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_TOTP_SECRET_STMT:
      code = makeNode(type, sizeof(SCreateTotpSecretStmt), &pNode);
      break;
    case QUERY_NODE_DROP_TOTP_SECRET_STMT:
      code = makeNode(type, sizeof(SDropTotpSecretStmt), &pNode);
      break;
    case QUERY_NODE_MERGE_VGROUP_STMT:
      code = makeNode(type, sizeof(SMergeVgroupStmt), &pNode);
      break;
    case QUERY_NODE_REDISTRIBUTE_VGROUP_STMT:
      code = makeNode(type, sizeof(SRedistributeVgroupStmt), &pNode);
      break;
    case QUERY_NODE_SPLIT_VGROUP_STMT:
      code = makeNode(type, sizeof(SSplitVgroupStmt), &pNode);
      break;
    case QUERY_NODE_CLOSE_VNODE_STMT:
      code = makeNode(type, sizeof(SCloseVnodeStmt), &pNode);
      break;
    case QUERY_NODE_OPEN_VNODE_STMT:
      code = makeNode(type, sizeof(SOpenVnodeStmt), &pNode);
      break;
    case QUERY_NODE_SYNCDB_STMT:
      break;
    case QUERY_NODE_GRANT_STMT:
      code = makeNode(type, sizeof(SGrantStmt), &pNode);
      break;
    case QUERY_NODE_REVOKE_STMT:
      code = makeNode(type, sizeof(SRevokeStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_CLUSTER_STMT:
      code = makeNode(type, sizeof(SAlterClusterStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_DNODES_STMT:
    case QUERY_NODE_SHOW_MNODES_STMT:
    case QUERY_NODE_SHOW_MODULES_STMT:
    case QUERY_NODE_SHOW_QNODES_STMT:
    case QUERY_NODE_SHOW_ANODES_STMT:
    case QUERY_NODE_SHOW_ANODES_FULL_STMT:
    case QUERY_NODE_SHOW_BNODES_STMT:
    case QUERY_NODE_SHOW_XNODES_STMT:
    case QUERY_NODE_SHOW_XNODE_TASKS_STMT:
    case QUERY_NODE_SHOW_XNODE_AGENTS_STMT:
    case QUERY_NODE_SHOW_XNODE_JOBS_STMT:
    case QUERY_NODE_SHOW_SNODES_STMT:
    case QUERY_NODE_SHOW_BACKUP_NODES_STMT:
    case QUERY_NODE_SHOW_ARBGROUPS_STMT:
    case QUERY_NODE_SHOW_CLUSTER_STMT:
    case QUERY_NODE_SHOW_SECURITY_POLICIES_STMT:
    case QUERY_NODE_SHOW_DATABASES_STMT:
    case QUERY_NODE_SHOW_FUNCTIONS_STMT:
    case QUERY_NODE_SHOW_INDEXES_STMT:
    case QUERY_NODE_SHOW_STABLES_STMT:
    case QUERY_NODE_SHOW_STREAMS_STMT:
    case QUERY_NODE_SHOW_TABLES_STMT:
    case QUERY_NODE_SHOW_VTABLES_STMT:
    case QUERY_NODE_SHOW_USERS_STMT:
    case QUERY_NODE_SHOW_USERS_FULL_STMT:
    case QUERY_NODE_SHOW_ROLES_STMT:
    case QUERY_NODE_SHOW_LICENCES_STMT:
    case QUERY_NODE_SHOW_VGROUPS_STMT:
    case QUERY_NODE_SHOW_TOPICS_STMT:
    case QUERY_NODE_SHOW_CONSUMERS_STMT:
    case QUERY_NODE_SHOW_CONNECTIONS_STMT:
    case QUERY_NODE_SHOW_QUERIES_STMT:
    case QUERY_NODE_SHOW_VNODES_STMT:
    case QUERY_NODE_SHOW_APPS_STMT:
    case QUERY_NODE_SHOW_VARIABLES_STMT:
    case QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT:
    case QUERY_NODE_SHOW_TRANSACTIONS_STMT:
    case QUERY_NODE_SHOW_TRANSACTION_LOGS_STMT:
    case QUERY_NODE_SHOW_TRANSACTION_ORPHANS_STMT:
    case QUERY_NODE_SHOW_SUBSCRIPTIONS_STMT:
    case QUERY_NODE_SHOW_TAGS_STMT:
    case QUERY_NODE_SHOW_USER_PRIVILEGES_STMT:
    case QUERY_NODE_SHOW_ROLE_PRIVILEGES_STMT:
    case QUERY_NODE_SHOW_ROLE_COL_PRIVILEGES_STMT:
    case QUERY_NODE_SHOW_VIEWS_STMT:
    case QUERY_NODE_SHOW_GRANTS_FULL_STMT:
    case QUERY_NODE_SHOW_GRANTS_LOGS_STMT:
    case QUERY_NODE_SHOW_CLUSTER_MACHINES_STMT:
    case QUERY_NODE_SHOW_ENCRYPTIONS_STMT:
    case QUERY_NODE_SHOW_CPU_ALLOCATION_STMT:
    case QUERY_NODE_SHOW_TSMAS_STMT:
    case QUERY_NODE_SHOW_USAGE_STMT:
    case QUERY_NODE_SHOW_MOUNTS_STMT:
    case QUERY_NODE_SHOW_RSMAS_STMT:
    case QUERY_NODE_SHOW_RETENTIONS_STMT:
    case QUERY_NODE_SHOW_INSTANCES_STMT:
    case QUERY_NODE_SHOW_ENCRYPT_ALGORITHMS_STMT:
    case QUERY_NODE_SHOW_ENCRYPT_STATUS_STMT:
    case QUERY_NODE_SHOW_VSTABLE_INHERITS_STMT:
      code = makeNode(type, sizeof(SShowStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_TABLE_TAGS_STMT:
      code = makeNode(type, sizeof(SShowTableTagsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_DNODE_VARIABLES_STMT:
      code = makeNode(type, sizeof(SShowDnodeVariablesStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_CREATE_DATABASE_STMT:
      code = makeNode(type, sizeof(SShowCreateDatabaseStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_DB_ALIVE_STMT:
    case QUERY_NODE_SHOW_CLUSTER_ALIVE_STMT:
      code = makeNode(type, sizeof(SShowAliveStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_CREATE_TABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_VTABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_STABLE_STMT:
      code = makeNode(type, sizeof(SShowCreateTableStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_CREATE_VIEW_STMT:
      code = makeNode(type, sizeof(SShowCreateViewStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_CREATE_RSMA_STMT:
      code = makeNode(type, sizeof(SShowCreateRsmaStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_CREATE_STREAM_STMT:
      code = makeNode(type, sizeof(SShowCreateStreamStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_TABLE_DISTRIBUTED_STMT:
      code = makeNode(type, sizeof(SShowTableDistributedStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_COMPACTS_STMT:
      code = makeNode(type, sizeof(SShowCompactsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_REBUILDS_STMT:
      code = makeNode(type, sizeof(SShowCompactsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_REBUILD_DETAILS_STMT:
      code = makeNode(type, sizeof(SShowCompactDetailsStmt), &pNode);
      break;
    case QUERY_NODE_REBUILD_LAST_CACHE_STMT:
      code = makeNode(type, sizeof(SRebuildLastCacheStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_BACKUPS_STMT:
      code = makeNode(type, sizeof(SShowBackupsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_SCANS_STMT:
      code = makeNode(type, sizeof(SShowScansStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_COMPACT_DETAILS_STMT:
      code = makeNode(type, sizeof(SShowCompactDetailsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_RETENTION_DETAILS_STMT:
      code = makeNode(type, sizeof(SShowRetentionDetailsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_SCAN_DETAILS_STMT:
      code = makeNode(type, sizeof(SShowScanDetailsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_TRANSACTION_DETAILS_STMT:
      code = makeNode(type, sizeof(SShowTransactionDetailsStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_SSMIGRATES_STMT:
      code = makeNode(type, sizeof(SShowSsMigratesStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_TOKENS_STMT:
      code = makeNode(type, sizeof(SShowTokensStmt), &pNode);
      break;
    case QUERY_NODE_KILL_QUERY_STMT:
      code = makeNode(type, sizeof(SKillQueryStmt), &pNode);
      break;
    case QUERY_NODE_KILL_TRANSACTION_STMT:
      code = makeNode(type, sizeof(SKillTransStmt), &pNode);
      break;
    case QUERY_NODE_KILL_BACKUP_STMT:
      code = makeNode(type, sizeof(SKillBackupStmt), &pNode);
      break;
    case QUERY_NODE_KILL_CONNECTION_STMT:
    case QUERY_NODE_KILL_COMPACT_STMT:
    case QUERY_NODE_KILL_REBUILD_STMT:
    case QUERY_NODE_KILL_RETENTION_STMT:
    case QUERY_NODE_KILL_SCAN_STMT:
    case QUERY_NODE_KILL_SSMIGRATE_STMT:
      code = makeNode(type, sizeof(SKillStmt), &pNode);
      break;
    case QUERY_NODE_DELETE_STMT:
      code = makeNode(type, sizeof(SDeleteStmt), &pNode);
      break;
    case QUERY_NODE_INSERT_STMT:
      code = makeNode(type, sizeof(SInsertStmt), &pNode);
      break;
    case QUERY_NODE_QUERY:
      code = makeNode(type, sizeof(SQuery), &pNode);
      break;
    case QUERY_NODE_RESTORE_DNODE_STMT:
    case QUERY_NODE_RESTORE_QNODE_STMT:
    case QUERY_NODE_RESTORE_MNODE_STMT:
    case QUERY_NODE_RESTORE_VNODE_STMT:
      code = makeNode(type, sizeof(SRestoreComponentNodeStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_VIEW_STMT:
      code = makeNode(type, sizeof(SCreateViewStmt), &pNode);
      break;
    case QUERY_NODE_DROP_VIEW_STMT:
      code = makeNode(type, sizeof(SDropViewStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_TSMA_STMT:
      code = makeNode(type, sizeof(SCreateTSMAStmt), &pNode);
      break;
    case QUERY_NODE_DROP_TSMA_STMT:
      code = makeNode(type, sizeof(SDropTSMAStmt), &pNode);
      break;
    case QUERY_NODE_TSMA_OPTIONS:
      code = makeNode(type, sizeof(STSMAOptions), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      code = makeNode(type, sizeof(SScanLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      code = makeNode(type, sizeof(SJoinLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_AGG:
      code = makeNode(type, sizeof(SAggLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      code = makeNode(type, sizeof(SProjectLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY:
      code = makeNode(type, sizeof(SVnodeModifyLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_EXCHANGE:
      code = makeNode(type, sizeof(SExchangeLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_MERGE:
      code = makeNode(type, sizeof(SMergeLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      code = makeNode(type, sizeof(SWindowLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC:
      code = makeNode(type, sizeof(SWindowFuncLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_FILL:
      code = makeNode(type, sizeof(SFillLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_SORT:
      code = makeNode(type, sizeof(SSortLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      code = makeNode(type, sizeof(SPartitionLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_DISTINCT_FILTER:
      code = makeNode(type, sizeof(SDistinctFilterLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      code = makeNode(type, sizeof(SIndefRowsFuncLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
      code = makeNode(type, sizeof(SInterpFuncLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC:
      code = makeNode(type, sizeof(SForecastFuncLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC:
      code = makeNode(type, sizeof(SGenericAnalysisLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE:
      code = makeNode(type, sizeof(SRowsetSourceLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_GROUP_CACHE:
      code = makeNode(type, sizeof(SGroupCacheLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL:
      code = makeNode(type, sizeof(SDynQueryCtrlLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN:
      code = makeNode(type, sizeof(SVirtualScanLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE:
      code = makeNode(type, sizeof(STagRefSourceLogicNode), &pNode);
      break;
    case QUERY_NODE_LOGIC_SUBPLAN:
      code = makeNode(type, sizeof(SLogicSubplan), &pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN:
      code = makeNode(type, sizeof(SQueryLogicPlan), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      code = makeNode(type, sizeof(STagScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
      code = makeNode(type, sizeof(STableScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
      code = makeNode(type, sizeof(STableSeqScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
      code = makeNode(type, sizeof(STableMergeScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      code = makeNode(type, sizeof(SStreamScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      code = makeNode(type, sizeof(SSystemTableScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      code = makeNode(type, sizeof(SBlockDistScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
      code = makeNode(type, sizeof(SLastRowScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
      code = makeNode(type, sizeof(STableCountScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      code = makeNode(type, sizeof(SProjectPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      code = makeNode(type, sizeof(SSortMergeJoinPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
      code = makeNode(type, sizeof(SHashJoinPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
      code = makeNode(type, sizeof(SThetaJoinPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      code = makeNode(type, sizeof(SAggPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      code = makeNode(type, sizeof(SExchangePhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      code = makeNode(type, sizeof(SMergePhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
      code = makeNode(type, sizeof(SSortPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      code = makeNode(type, sizeof(SGroupSortPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
      code = makeNode(type, sizeof(SIntervalPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
      code = makeNode(type, sizeof(SMergeIntervalPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      code = makeNode(type, sizeof(SMergeAlignedIntervalPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      code = makeNode(type, sizeof(SFillPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
      code = makeNode(type, sizeof(SWindowFuncPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      code = makeNode(type, sizeof(SSessionWinodwPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      code = makeNode(type, sizeof(SStateWindowPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
      code = makeNode(type, sizeof(SEventWinodwPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
      code = makeNode(type, sizeof(SCountWindowPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
      code = makeNode(type, sizeof(SRowsetSourcePhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY:
      code = makeNode(type, sizeof(SAnomalyWindowPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      code = makeNode(type, sizeof(SPartitionPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER:
      code = makeNode(type, sizeof(SDistinctFilterPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
      code = makeNode(type, sizeof(SIndefRowsFuncPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      code = makeNode(type, sizeof(SInterpFuncPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC:
      code = makeNode(type, sizeof(SForecastFuncLogicNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
      code = makeNode(type, sizeof(SGenericAnalysisPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      code = makeNode(type, sizeof(SDataDispatcherNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
      code = makeNode(type, sizeof(SDataSharderNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INSERT:
      code = makeNode(type, sizeof(SDataInserterNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
      code = makeNode(type, sizeof(SQueryInserterNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
      code = makeNode(type, sizeof(SDataDeleterNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      code = makeNode(type, sizeof(SGroupCachePhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      code = makeNode(type, sizeof(SDynQueryCtrlPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      code = makeNode(type, sizeof(SSubplan), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN:
      code = makeNode(type, sizeof(SQueryPlan), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      code = makeNode(type, sizeof(SVirtualScanPhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      code = makeNode(type, sizeof(STagRefSourcePhysiNode), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      code = makeNode(type, sizeof(SExternalWindowPhysiNode), &pNode);
      break;
    case QUERY_NODE_SHOW_SCORES_STMT:
      code = TSDB_CODE_OPS_NOT_SUPPORT;
      break;
    case QUERY_NODE_XNODE_TASK_OPTIONS:
      code = makeNode(type, sizeof(SXnodeTaskOptions), &pNode);
      break;
    case QUERY_NODE_XNODE_TASK_SOURCE_OPT:
      code = makeNode(type, sizeof(SXTaskSource), &pNode);
      break;
    case QUERY_NODE_XNODE_TASK_SINK_OPT:
      code = makeNode(type, sizeof(SXTaskSink), &pNode);
      break;
    case QUERY_NODE_CREATE_XNODE_STMT:
      code = makeNode(type, sizeof(SCreateXnodeStmt), &pNode);
      break;
    case QUERY_NODE_DROP_XNODE_STMT:
      code = makeNode(type, sizeof(SDropXnodeStmt), &pNode);
      break;
    case QUERY_NODE_DRAIN_XNODE_STMT:
    case QUERY_NODE_UNDRAIN_XNODE_STMT:
      code = makeNode(type, sizeof(SDrainXnodeStmt), &pNode);
      break;
    case QUERY_NODE_RESTART_XNODE_STMT:
      code = makeNode(type, sizeof(SRestartXnodeStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_XNODE_STMT:
      code = makeNode(type, sizeof(SAlterXnodeStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_XNODE_TASK_STMT:
      code = makeNode(type, sizeof(SCreateXnodeTaskStmt), &pNode);
      break;
    case QUERY_NODE_START_XNODE_TASK_STMT:
      code = makeNode(type, sizeof(SStartXnodeTaskStmt), &pNode);
      break;
    case QUERY_NODE_STOP_XNODE_TASK_STMT:
      code = makeNode(type, sizeof(SStopXnodeTaskStmt), &pNode);
      break;
    case QUERY_NODE_UPDATE_XNODE_TASK_STMT:
      code = makeNode(type, sizeof(SUpdateXnodeTaskStmt), &pNode);
      break;
    case QUERY_NODE_DROP_XNODE_TASK_STMT:
      code = makeNode(type, sizeof(SDropXnodeTaskStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_XNODE_JOB_STMT:
      code = makeNode(type, sizeof(SCreateXnodeJobStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_XNODE_JOB_STMT:
      code = makeNode(type, sizeof(SAlterXnodeJobStmt), &pNode);
      break;
    case QUERY_NODE_REBALANCE_XNODE_JOB_STMT:
      code = makeNode(type, sizeof(SRebalanceXnodeJobStmt), &pNode);
      break;
    case QUERY_NODE_REBALANCE_XNODE_JOB_WHERE_STMT:
      code = makeNode(type, sizeof(SRebalanceXnodeJobWhereStmt), &pNode);
      break;
    case QUERY_NODE_DROP_XNODE_JOB_STMT:
      code = makeNode(type, sizeof(SDropXnodeJobStmt), &pNode);
      break;
    case QUERY_NODE_CREATE_XNODE_AGENT_STMT:
      code = makeNode(type, sizeof(SCreateXnodeAgentStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_XNODE_AGENT_STMT:
      code = makeNode(type, sizeof(SAlterXnodeAgentStmt), &pNode);
      break;
    case QUERY_NODE_DROP_XNODE_AGENT_STMT:
      code = makeNode(type, sizeof(SDropXnodeAgentStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_DNODES_RELOAD_TLS_STMT:
      code = makeNode(type, sizeof(SAlterDnodeStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_ENCRYPT_KEY_STMT:
      code = makeNode(type, sizeof(SAlterEncryptKeyStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_KEY_EXPIRATION_STMT:
      code = makeNode(type, sizeof(SAlterKeyExpirationStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT:
      code = makeNode(type, sizeof(SShowValidateVirtualTable), &pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      code = makeNode(type, sizeof(SFederatedScanPhysiNode), &pNode);
      if (TSDB_CODE_SUCCESS == code && pNode) {
        SFederatedScanPhysiNode* pFedScan = (SFederatedScanPhysiNode*)pNode;
        pFedScan->scanRange.skey = INT64_MIN;
        pFedScan->scanRange.ekey = INT64_MAX;
      }
      break;
    case QUERY_NODE_EXTERNAL_TABLE:
      code = makeNode(type, sizeof(SExtTableNode), &pNode);
      break;
    case QUERY_NODE_CREATE_EXT_SOURCE_STMT:
      code = makeNode(type, sizeof(SCreateExtSourceStmt), &pNode);
      break;
    case QUERY_NODE_ALTER_EXT_SOURCE_STMT:
      code = makeNode(type, sizeof(SAlterExtSourceStmt), &pNode);
      break;
    case QUERY_NODE_DROP_EXT_SOURCE_STMT:
      code = makeNode(type, sizeof(SDropExtSourceStmt), &pNode);
      break;
    case QUERY_NODE_REFRESH_EXT_SOURCE_STMT:
      code = makeNode(type, sizeof(SRefreshExtSourceStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_EXT_SOURCES_STMT:
      code = makeNode(type, sizeof(SShowExtSourcesStmt), &pNode);
      break;
    case QUERY_NODE_DESCRIBE_EXT_SOURCE_STMT:
      code = makeNode(type, sizeof(SDescribeExtSourceStmt), &pNode);
      break;
    case QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT:
      code = makeNode(type, sizeof(SShowExtSourceCapabilityStmt), &pNode);
      break;
    case QUERY_NODE_EXT_OPTION:
      code = makeNode(type, sizeof(SExtOptionNode), &pNode);
      break;
    case QUERY_NODE_EXT_ALTER_CLAUSE:
      code = makeNode(type, sizeof(SExtAlterClauseNode), &pNode);
      break;
    default:

      code = TSDB_CODE_OPS_NOT_SUPPORT;
      break;
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesError("nodesMakeNode unknown node = %s", nodesNodeName(type));
  } else
    *ppNodeOut = pNode;
  return code;
}

static void destroyVgDataBlockArray(SArray* pArray) {
  size_t size = taosArrayGetSize(pArray);
  for (size_t i = 0; i < size; ++i) {
    SVgDataBlocks* pVg = taosArrayGetP(pArray, i);
    taosMemoryFreeClear(pVg->pData);
    taosMemoryFreeClear(pVg);
  }
  taosArrayDestroy(pArray);
}

static void destroyLogicNode(SLogicNode* pNode) {
  nodesDestroyList(pNode->pTargets);
  nodesDestroyNode(pNode->pConditions);
  nodesDestroyList(pNode->pChildren);
  nodesDestroyNode(pNode->pLimit);
  nodesDestroyNode(pNode->pSlimit);
  nodesDestroyList(pNode->pHint);
  if (pNode->paraPlan.para.pRangeBoundsOwned && pNode->paraPlan.para.pRangeBounds != NULL) {
    taosArrayDestroy(pNode->paraPlan.para.pRangeBounds);
    pNode->paraPlan.para.pRangeBounds = NULL;
    pNode->paraPlan.para.pRangeBoundsOwned = false;
  }
}

static void destroyPhysiNode(SPhysiNode* pNode) {
  nodesDestroyList(pNode->pChildren);
  nodesDestroyNode(pNode->pConditions);
  nodesDestroyNode((SNode*)pNode->pOutputDataBlockDesc);
  nodesDestroyNode(pNode->pLimit);
  nodesDestroyNode(pNode->pSlimit);
  if (pNode->paraPlan.para.pRangeBoundsOwned && pNode->paraPlan.para.pRangeBounds != NULL) {
    taosArrayDestroy(pNode->paraPlan.para.pRangeBounds);
    pNode->paraPlan.para.pRangeBounds = NULL;
    pNode->paraPlan.para.pRangeBoundsOwned = false;
  }
}

static void destroyWinodwPhysiNode(SWindowPhysiNode* pNode) {
  destroyPhysiNode((SPhysiNode*)pNode);
  nodesDestroyList(pNode->pExprs);
  nodesDestroyList(pNode->pFuncs);
  nodesDestroyNode(pNode->pTspk);
  nodesDestroyNode(pNode->pTsEnd);
  nodesDestroyList(pNode->pProjs);
}

static void destroyExtWindowFillInfo(SExtWindowFillInfo* pFill) {
  nodesDestroyList(pFill->pFillExprs);
  nodesDestroyNode(pFill->pFillValues);
}

static void destroyPartitionPhysiNode(SPartitionPhysiNode* pNode) {
  destroyPhysiNode((SPhysiNode*)pNode);
  nodesDestroyList(pNode->pExprs);
  nodesDestroyList(pNode->pPartitionKeys);
  nodesDestroyList(pNode->pTargets);
}

static void destroyScanPhysiNode(SScanPhysiNode* pNode) {
  destroyPhysiNode((SPhysiNode*)pNode);
  nodesDestroyList(pNode->pScanCols);
  nodesDestroyList(pNode->pScanPseudoCols);
  nodesDestroyNode(pNode->pTagCond);
  nodesDestroyNode(pNode->pTagIndexCond);
}

static void destroyDataSinkNode(SDataSinkNode* pNode) { nodesDestroyNode((SNode*)pNode->pInputDataBlockDesc); }

static void destroyExprNode(SExprNode* pExpr) { taosArrayDestroy(pExpr->pAssociation); }

static void destroyTableCfg(STableCfg* pCfg) {
  if (NULL == pCfg) {
    return;
  }
  taosArrayDestroy(pCfg->pFuncs);
  taosMemoryFree(pCfg->pComment);
  taosMemoryFree(pCfg->pSchemas);
  taosMemoryFree(pCfg->pSchemaExt);
  queryFreeColRefTagConds(pCfg->pColRefs, pCfg->numOfColumns);
  taosMemoryFree(pCfg->pColRefs);
  queryFreeColRefTagConds(pCfg->pTagRefs, pCfg->numOfTagRefs);
  taosMemoryFree(pCfg->pTagRefs);
  taosMemoryFree(pCfg->pTags);
  taosMemoryFree(pCfg);
}

void destroyFuncParam(void* pValue) { taosMemoryFree(((SFunctParam*)pValue)->pCol); }

static void destroyHintParam(void* pParam) { taosMemoryFree(((SHintParam*)pParam)->value); }

static void destroyHintValue(EHintOption option, void* value) {
  switch (option) {
    case HINT_PARA_CONTROL: {
      SParaControlHint* hint = (SParaControlHint*)value;
      if (hint != NULL) {
        taosMemoryFreeClear(hint->rawRules);
        if (hint->pOperatorRules != NULL) {
          for (int32_t i = 0; i < taosArrayGetSize(hint->pOperatorRules); ++i) {
            SParaOperatorRuleHint* pRule = taosArrayGet(hint->pOperatorRules, i);
            taosArrayDestroy(pRule->pOrdinals);
          }
          taosArrayDestroy(hint->pOperatorRules);
          hint->pOperatorRules = NULL;
        }
      }
      break;
    }
    default:
      break;
  }

  taosMemoryFree(value);
}

void destroySSDataBlock(void* param) {
  if (NULL == param) {
    return;
  }

  SSDataBlock* pBlock = (SSDataBlock*)param;
  blockDataDestroy(pBlock);
}

static void destroySqlWindowBound(SSqlWindowBound* pBound) {
  if (pBound != NULL) {
    nodesDestroyNode(pBound->pOffset);
    pBound->pOffset = NULL;
  }
}

static void destroySqlWindowFrame(SWindowFrameNode* pNode) {
  destroySqlWindowBound(&pNode->start);
  destroySqlWindowBound(&pNode->end);
}

static void destroySqlWindowSpec(SWindowSpecNode* pNode) {
  nodesDestroyList(pNode->pPartitionByList);
  nodesDestroyList(pNode->pOrderByList);
  nodesDestroyNode(pNode->pFrame);
}

static void destroySqlNamedWindow(SNamedWindowNode* pNode) { nodesDestroyNode(pNode->pSpec); }

static void destroyStreamCreateTimeInfo(SStreamCreateTimeInfo* pInfo) {
  if (pInfo == NULL) {
    return;
  }
  if (pInfo->timezone != NULL) {
    tzfree(pInfo->timezone);
  }
  taosArrayDestroy(pInfo->pNonConfigOptionSpans);
  taosMemoryFree(pInfo);
}

void nodesClearValueNode(SValueNode* pValue) {
  if (NULL == pValue) {
    return;
  }

  destroyExprNode(&pValue->node);
  taosMemoryFreeClear(pValue->literal);
  if (IS_VAR_DATA_TYPE(pValue->node.resType.type) || pValue->node.resType.type == TSDB_DATA_TYPE_DECIMAL) {
    taosMemoryFreeClear(pValue->datum.p);
  }
  TAOS_MEMSET(pValue, 0, sizeof(*pValue));
}

void nodesDestroyNode(SNode* pNode) {
  if (NULL == pNode) {
    return;
  }

  switch (nodeType(pNode)) {
    case QUERY_NODE_CQ_WINDOW_PARAM:
    case QUERY_NODE_OUTER_REF:
    case QUERY_NODE_CORRELATION_PARAM:
      destroyExprNode((SExprNode*)pNode);
      break;
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
      nodesDestroyNode(((SCorrelationParamBindingNode*)pNode)->pSource);
      break;
    case QUERY_NODE_CORRELATED_SUBQUERY: {
      SCorrelatedSubqueryNode* pSubquery = (SCorrelatedSubqueryNode*)pNode;
      destroyExprNode(&pSubquery->node);
      nodesDestroyList(pSubquery->pParamBindings);
      taosMemoryFreeClear(pSubquery->pSubquerySql);
      break;
    }
    case QUERY_NODE_CORRELATION_TEMPLATE: {
      SCorrelationTemplateNode* pTemplate = (SCorrelationTemplateNode*)pNode;
      nodesDestroyList(pTemplate->pParams);
      nodesDestroyList(pTemplate->pNestedTemplates);
      nodesDestroyList(pTemplate->pTimeRangeInit);
      taosMemoryFreeClear(pTemplate->pPlan);
      break;
    }
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      nodesDestroyNode(((SCorrelationTimeRangeInitNode*)pNode)->pRangeExpr);
      break;
    case QUERY_NODE_COLUMN:
      destroyExprNode((SExprNode*)pNode);
      break;
    case QUERY_NODE_REMOTE_ROW: {
      SRemoteRowNode* pRow = (SRemoteRowNode*)pNode;
      nodesClearValueNode(&pRow->val);
      taosMemoryFreeClear(pRow->pSubquerySql);
      nodesDestroyNode(pRow->pRemotePlan);
      break;
    }
    case QUERY_NODE_REMOTE_VALUE:
    case QUERY_NODE_REMOTE_ZERO_ROWS: {
      SRemoteValueNode* pRemoteVal = (SRemoteValueNode*)pNode;
      nodesClearValueNode(&pRemoteVal->val);
      nodesDestroyNode(pRemoteVal->pRemotePlan);
      break;
    }
    case QUERY_NODE_VALUE: {
      SValueNode* pValue = (SValueNode*)pNode;
      bool        hasRemotePlan = pValue->flag & VALUE_FLAG_REMOTE_PLAN;
      nodesClearValueNode(pValue);
      if (hasRemotePlan) {
        SRemoteValueNode* pRemote = (SRemoteValueNode*)pNode;
        nodesDestroyNode(pRemote->pRemotePlan);
      }
      break;
    }
    case QUERY_NODE_REMOTE_VALUE_LIST: {
      SRemoteValueListNode* pRemote = (SRemoteValueListNode*)pNode;
      destroyExprNode((SExprNode*)pNode);
      if (pRemote->hashAllocated) {
        taosHashCleanup(pRemote->pHashFilter);
        taosHashCleanup(pRemote->pHashFilterOthers);
      }
      taosMemoryFree(pRemote->inSubquerySql);
      pRemote->inSubquerySql = NULL;
      nodesDestroyNode(pRemote->pRemotePlan);
      break;
    }
    case QUERY_NODE_REMOTE_TABLE: {
      SRemoteTableNode* pRemote = (SRemoteTableNode*)pNode;
      if (pRemote->pResBlks && (pRemote->flag & REMOTE_TABLE_FLAG_RES_ALLOCED)) {
        taosArrayDestroyP(pRemote->pResBlks, destroySSDataBlock);
      }
      pRemote->pResBlks = NULL;
      break;
    }
    case QUERY_NODE_UPDATE_TAG_VALUE: {
      SUpdateTagValueNode* pTagVal = (SUpdateTagValueNode*)pNode;
      nodesDestroyNode((SNode*)pTagVal->pVal);
      taosMemoryFree(pTagVal->regexp);
      taosMemoryFree(pTagVal->replacement);
      break;
    }
    case QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE: {
      SAlterTableUpdateTagValClause* pClause = (SAlterTableUpdateTagValClause*)pNode;
      nodesDestroyList(pClause->pTagList);
      break;
    }
    case QUERY_NODE_OPERATOR: {
      SOperatorNode* pOp = (SOperatorNode*)pNode;
      if (pOp->ownsTimezone) {
        tzfree(pOp->tz);
      }
      destroyExprNode((SExprNode*)pNode);
      nodesDestroyNode(pOp->pLeft);
      nodesDestroyNode(pOp->pRight);
      break;
    }
    case QUERY_NODE_LOGIC_CONDITION:
      destroyExprNode((SExprNode*)pNode);
      nodesDestroyList(((SLogicConditionNode*)pNode)->pParameterList);
      break;
    case QUERY_NODE_FUNCTION: {
      SFunctionNode* pFn = (SFunctionNode*)pNode;
      destroyExprNode((SExprNode*)pFn);
      nodesDestroyList(pFn->pParameterList);
      nodesDestroyNode(pFn->pOver);
      if (pFn->tzAllocated && pFn->tz != NULL) {
        tzfree(pFn->tz);
      }
      break;
    }
    case QUERY_NODE_REAL_TABLE: {
      SRealTableNode* pReal = (SRealTableNode*)pNode;
      queryFreeTableMeta(pReal->pMeta);
      pReal->pMeta = NULL;
      taosMemoryFreeClear(pReal->pVgroupList);
      taosArrayDestroyP(pReal->tsmaTargetTbVgInfo, NULL);
      taosArrayDestroy(pReal->tsmaTargetTbInfo);
      nodesDestroyNode(pReal->pExtTableNode);
      taosArrayDestroy(pReal->pAlignCols);
      pReal->pAlignCols = NULL;
      break;
    }
    case QUERY_NODE_VIRTUAL_TABLE: {
      SVirtualTableNode* pVirtual = (SVirtualTableNode*)pNode;
      queryFreeTableMeta(pVirtual->pMeta);
      pVirtual->pMeta = NULL;
      taosMemoryFreeClear(pVirtual->pVgroupList);
      nodesDestroyList(pVirtual->refTables);
      taosArrayDestroyP(pVirtual->pExtSourceNames, NULL);
      taosArrayDestroy(pVirtual->pAlignCols);
      pVirtual->pAlignCols = NULL;
      break;
    }
    case QUERY_NODE_TEMP_TABLE: {
      STempTableNode* pTemp = (STempTableNode*)pNode;
      nodesDestroyNode(pTemp->pSubquery);
      taosArrayDestroy(pTemp->pAlignCols);
      pTemp->pAlignCols = NULL;
      break;
    }
    case QUERY_NODE_TEXT_TABLE: {
      STextTableNode* pText = (STextTableNode*)pNode;
      nodesDestroyList(pText->pColDefs);
      nodesDestroyList(pText->pRows);  // may already be NULL after normalization
      if (pText->pBlockBuf != NULL) {
        taosMemoryFree(pText->pBlockBuf);
        pText->pBlockBuf = NULL;
      }
      break;
    }
    case QUERY_NODE_FILE_TABLE: {
      SFileTableNode* pFile = (SFileTableNode*)pNode;
      taosMemoryFreeClear(pFile->path);
      taosMemoryFreeClear(pFile->schemaDecl);
      nodesDestroyList(pFile->pColDefs);
      if (pFile->pBlockBuf != NULL) {
        taosMemoryFree(pFile->pBlockBuf);
        pFile->pBlockBuf = NULL;
      }
      break;
    }
    case QUERY_NODE_TIME_ALIGN_TABLE: {
      STimeAlignTableNode* pAlign = (STimeAlignTableNode*)pNode;
      taosMemoryFreeClear(pAlign->columnList);
      nodesDestroyNode(pAlign->pRealTableNode);
      pAlign->pRealTableNode = NULL;
      break;
    }
    case QUERY_NODE_PLACE_HOLDER_TABLE: {
      SPlaceHolderTableNode* pPlaceHolder = (SPlaceHolderTableNode*)pNode;
      queryFreeTableMeta(pPlaceHolder->pMeta);
      pPlaceHolder->pMeta = NULL;
      taosMemoryFreeClear(pPlaceHolder->pVgroupList);
      break;
    }
    case QUERY_NODE_TIME_RANGE: {
      STimeRangeNode* pTimeRange = (STimeRangeNode*)pNode;
      nodesDestroyNode((SNode*)pTimeRange->pStart);
      nodesDestroyNode((SNode*)pTimeRange->pEnd);
      nodesDestroyList(pTimeRange->pAlignRangeCols);
      break;
    }
    case QUERY_NODE_STREAM: {
      SStreamNode* pStream = (SStreamNode*)pNode;
      destroyExprNode((SExprNode*)pNode);
      break;
    }
    case QUERY_NODE_STREAM_OUT_TABLE: {
      SStreamOutTableNode* pOut = (SStreamOutTableNode*)pNode;
      nodesDestroyNode(pOut->pOutTable);
      nodesDestroyNode(pOut->pSubtable);
      nodesDestroyList(pOut->pTags);
      nodesDestroyList(pOut->pCols);
      break;
    }
    case QUERY_NODE_JOIN_TABLE: {
      SJoinTableNode* pJoin = (SJoinTableNode*)pNode;
      nodesDestroyList(pJoin->pWindowTime);
      nodesDestroyNode(pJoin->pWindowOffset);
      nodesDestroyNode(pJoin->pJLimit);
      nodesDestroyNode(pJoin->addPrimCond);
      nodesDestroyNode(pJoin->pLeft);
      nodesDestroyNode(pJoin->pRight);
      nodesDestroyNode(pJoin->pOnCond);
      break;
    }
    case QUERY_NODE_GROUPING_SET:
      nodesDestroyList(((SGroupingSetNode*)pNode)->pParameterList);
      break;
    case QUERY_NODE_ORDER_BY_EXPR:
      nodesDestroyNode(((SOrderByExprNode*)pNode)->pExpr);
      break;
    case QUERY_NODE_LIMIT: {
      SLimitNode* pLimit = (SLimitNode*)pNode;
      nodesDestroyNode((SNode*)pLimit->limit);
      nodesDestroyNode((SNode*)pLimit->offset);
      break;
    }
    case QUERY_NODE_STATE_WINDOW: {
      SStateWindowNode* pState = (SStateWindowNode*)pNode;
      nodesDestroyNode(pState->pCol);
      nodesDestroyList(pState->pExprList);
      nodesDestroyNode(pState->pTrueForLimit);
      nodesDestroyNode(pState->pExtend);
      nodesDestroyList(pState->pZerothList);
      break;
    }
    case QUERY_NODE_SESSION_WINDOW: {
      SSessionWindowNode* pSession = (SSessionWindowNode*)pNode;
      nodesDestroyNode((SNode*)pSession->pCol);
      nodesDestroyNode((SNode*)pSession->pGap);
      break;
    }
    case QUERY_NODE_INTERVAL_WINDOW: {
      SIntervalWindowNode* pInterval = (SIntervalWindowNode*)pNode;
      nodesDestroyNode(pInterval->pCol);
      nodesDestroyNode(pInterval->pInterval);
      nodesDestroyNode(pInterval->pOffset);
      nodesDestroyNode(pInterval->pSliding);
      nodesDestroyNode(pInterval->pSOffset);
      nodesDestroyList(pInterval->pSourceCols);
      nodesDestroyNode(pInterval->pFill);
      break;
    }
    case QUERY_NODE_SLIDING_WINDOW: {
      SSlidingWindowNode* pSliding = (SSlidingWindowNode*)pNode;
      nodesDestroyNode(pSliding->pSlidingVal);
      nodesDestroyNode(pSliding->pOffset);
      nodesDestroyList(pSliding->pSourceCols);
      break;
    }
    case QUERY_NODE_PERIOD_WINDOW: {
      SPeriodWindowNode* pPeriod = (SPeriodWindowNode*)pNode;
      nodesDestroyNode(pPeriod->pPeroid);
      nodesDestroyNode(pPeriod->pOffset);
      break;
    }
    case QUERY_NODE_NODE_LIST:
      nodesDestroyList(((SNodeListNode*)pNode)->pNodeList);
      break;
    case QUERY_NODE_SURROUND: {
      SSurroundNode* pSurround = (SSurroundNode*)pNode;
      nodesDestroyNode(pSurround->pSurroundingTime);
      nodesDestroyNode(pSurround->pValues);
      break;
    }
    case QUERY_NODE_FILL: {
      SFillNode* pFill = (SFillNode*)pNode;
      nodesDestroyNode(pFill->pValues);
      nodesDestroyNode(pFill->pWStartTs);
      nodesDestroyNode(pFill->pTimeRange);
      nodesDestroyNode(pFill->pSurroundingTime);
      break;
    }
    case QUERY_NODE_RAW_EXPR:
      nodesDestroyNode(((SRawExprNode*)pNode)->pNode);
      break;
    case QUERY_NODE_STREAM_TAG_DEF:
      nodesDestroyNode(((SStreamTagDefNode*)pNode)->pTagExpr);
      break;
    case QUERY_NODE_TARGET:
      nodesDestroyNode(((STargetNode*)pNode)->pExpr);
      break;
    case QUERY_NODE_DATABLOCK_DESC:
      nodesDestroyList(((SDataBlockDescNode*)pNode)->pSlots);
      break;
    case QUERY_NODE_SLOT_DESC:  // no pointer field
      break;
    case QUERY_NODE_COLUMN_DEF:
      nodesDestroyNode(((SColumnDefNode*)pNode)->pOptions);
      nodesDestroyNode(((SColumnDefNode*)pNode)->pTagVal);
      break;
    case QUERY_NODE_DOWNSTREAM_SOURCE:  // no pointer field
      break;
    case QUERY_NODE_DATABASE_OPTIONS: {
      SDatabaseOptions* pOptions = (SDatabaseOptions*)pNode;
      nodesDestroyNode((SNode*)pOptions->pDaysPerFile);
      nodesDestroyNode((SNode*)pOptions->ssKeepLocalStr);
      nodesDestroyList(pOptions->pKeep);
      nodesDestroyList(pOptions->pRetentions);
      nodesDestroyNode((SNode*)pOptions->pCompactIntervalNode);
      nodesDestroyList(pOptions->pCompactTimeRangeList);
      nodesDestroyNode((SNode*)pOptions->pCompactTimeOffsetNode);
      nodesDestroyNode((SNode*)pOptions->pKeepTimeOffsetNode);
      break;
    }
    case QUERY_NODE_TABLE_OPTIONS: {
      STableOptions* pOptions = (STableOptions*)pNode;
      nodesDestroyList(pOptions->pMaxDelay);
      nodesDestroyList(pOptions->pWatermark);
      nodesDestroyList(pOptions->pRollupFuncs);
      nodesDestroyList(pOptions->pSma);
      nodesDestroyList(pOptions->pDeleteMark);
      nodesDestroyNode((SNode*)pOptions->pKeepNode);
      break;
    }
    case QUERY_NODE_COLUMN_OPTIONS: {
      SColumnOptions* pOptions = (SColumnOptions*)pNode;
      nodesDestroyNode(pOptions->pTagCond);
      pOptions->pTagCond = NULL;
      nodesDestroyNode(pOptions->pFilterCond);
      pOptions->pFilterCond = NULL;
      break;
    }
    case QUERY_NODE_INDEX_OPTIONS: {
      SIndexOptions* pOptions = (SIndexOptions*)pNode;
      nodesDestroyList(pOptions->pFuncs);
      nodesDestroyNode(pOptions->pInterval);
      nodesDestroyNode(pOptions->pOffset);
      nodesDestroyNode(pOptions->pSliding);
      nodesDestroyNode(pOptions->pStreamOptions);
      break;
    }
    case QUERY_NODE_EXPLAIN_OPTIONS:  // no pointer field
      break;
    case QUERY_NODE_STREAM_TRIGGER: {
      SStreamTriggerNode* pTrigger = (SStreamTriggerNode*)pNode;
      nodesDestroyNode(pTrigger->pTriggerWindow);
      nodesDestroyNode(pTrigger->pTrigerTable);
      nodesDestroyNode(pTrigger->pOptions);
      nodesDestroyNode(pTrigger->pNotify);
      nodesDestroyList(pTrigger->pPartitionList);
      nodesDestroyList(pTrigger->pRollupTagList);
      break;
    }
    case QUERY_NODE_STREAM_WINDOW_PLAN:
      nodesDestroyList(((SStreamWindowPlanNode*)pNode)->pLayers);
      break;
    case QUERY_NODE_STREAM_WINDOW_LAYER:
      nodesDestroyNode(((SStreamWindowLayerNode*)pNode)->pWindow);
      break;
    case QUERY_NODE_STREAM_CALC_RANGE: {
      SStreamCalcRangeNode* pRange = (SStreamCalcRangeNode*)pNode;
      nodesDestroyNode(pRange->pStart);
      nodesDestroyNode(pRange->pEnd);
      break;
    }
    case QUERY_NODE_STREAM_TRIGGER_OPTIONS: {
      SStreamTriggerOptions* pOptions = (SStreamTriggerOptions*)pNode;
      nodesDestroyNode(pOptions->pPreFilter);
      nodesDestroyNode(pOptions->pMaxDelay);
      nodesDestroyNode(pOptions->pWaterMark);
      nodesDestroyNode(pOptions->pExpiredTime);
      nodesDestroyNode(pOptions->pFillHisStartTime);
      nodesDestroyNode(pOptions->pIdleTimeout);
      break;
    }
    case QUERY_NODE_TSMA_OPTIONS: {
      STSMAOptions* pOptions = (STSMAOptions*)pNode;
      nodesDestroyList(pOptions->pFuncs);
      nodesDestroyNode(pOptions->pInterval);
      break;
    }
    case QUERY_NODE_LEFT_VALUE:      // no pointer field
    case QUERY_NODE_TAG_REF_COLUMN:  // no pointer field
      break;
    case QUERY_NODE_COLUMN_REF: {
      SColumnRefNode* pRef = (SColumnRefNode*)pNode;
      nodesDestroyNode(pRef->pTagCond);
      pRef->pTagCond = NULL;
      nodesDestroyNode(pRef->pFilterCond);
      pRef->pFilterCond = NULL;
      break;
    }
    case QUERY_NODE_WHEN_THEN: {
      SWhenThenNode* pWhenThen = (SWhenThenNode*)pNode;
      destroyExprNode((SExprNode*)pNode);
      nodesDestroyNode(pWhenThen->pWhen);
      nodesDestroyNode(pWhenThen->pThen);
      break;
    }
    case QUERY_NODE_CASE_WHEN: {
      SCaseWhenNode* pCaseWhen = (SCaseWhenNode*)pNode;
      destroyExprNode((SExprNode*)pNode);
      nodesDestroyNode(pCaseWhen->pCase);
      nodesDestroyNode(pCaseWhen->pElse);
      nodesDestroyList(pCaseWhen->pWhenThenList);
      break;
    }
    case QUERY_NODE_EVENT_WINDOW: {
      SEventWindowNode* pEvent = (SEventWindowNode*)pNode;
      nodesDestroyNode(pEvent->pCol);
      nodesDestroyNode(pEvent->pStartCond);
      nodesDestroyNode(pEvent->pEndCond);
      nodesDestroyNode(pEvent->pTrueForLimit);
      break;
    }
    case QUERY_NODE_EVENT_START_LEAF: {
      SEventStartLeafNode* pLeaf = (SEventStartLeafNode*)pNode;
      nodesDestroyNode(pLeaf->pCond);
      nodesDestroyNode(pLeaf->pTrueFor);
      break;
    }
    case QUERY_NODE_COUNT_WINDOW: {
      SCountWindowNode* pEvent = (SCountWindowNode*)pNode;
      nodesDestroyNode(pEvent->pCol);
      nodesDestroyList(pEvent->pColList);
      break;
    }
    case QUERY_NODE_COUNT_WINDOW_ARGS: {
      SCountWindowArgs* pEvent = (SCountWindowArgs*)pNode;
      nodesDestroyList(pEvent->pColList);
      break;
    }
    case QUERY_NODE_ANOMALY_WINDOW: {
      SAnomalyWindowNode* pAnomaly = (SAnomalyWindowNode*)pNode;
      nodesDestroyNode(pAnomaly->pCol);
      nodesDestroyList(pAnomaly->pExpr);
      break;
    }
    case QUERY_NODE_EXTERNAL_WINDOW: {
      SExternalWindowNode* pExternal = (SExternalWindowNode*)pNode;
      nodesDestroyList(pExternal->pAggFuncList);
      nodesDestroyList(pExternal->pProjectionList);
      nodesDestroyNode(pExternal->pTimeRange);
      nodesDestroyNode(pExternal->pCol);
      nodesDestroyNode(pExternal->pSubquery);
      nodesDestroyNode(pExternal->pFill);
      break;
    }
    case QUERY_NODE_HINT: {
      SHintNode* pHint = (SHintNode*)pNode;
      taosArrayDestroyEx(pHint->pParams, destroyHintParam);
      destroyHintValue(pHint->option, pHint->value);
      break;
    }
    case QUERY_NODE_VIEW: {
      SViewNode* pView = (SViewNode*)pNode;
      taosMemoryFreeClear(pView->pMeta);
      taosMemoryFreeClear(pView->pVgroupList);
      break;
    }
    case QUERY_NODE_WINDOW_OFFSET: {
      SWindowOffsetNode* pWin = (SWindowOffsetNode*)pNode;
      nodesDestroyNode(pWin->pStartOffset);
      nodesDestroyNode(pWin->pEndOffset);
      break;
    }
    case QUERY_NODE_SQL_WINDOW_SPEC:
      destroySqlWindowSpec((SWindowSpecNode*)pNode);
      break;
    case QUERY_NODE_SQL_WINDOW_FRAME:
      destroySqlWindowFrame((SWindowFrameNode*)pNode);
      break;
    case QUERY_NODE_SQL_NAMED_WINDOW:
      destroySqlNamedWindow((SNamedWindowNode*)pNode);
      break;
    case QUERY_NODE_RANGE_AROUND: {
      SRangeAroundNode* pAround = (SRangeAroundNode*)pNode;
      nodesDestroyNode(pAround->pInterval);
      nodesDestroyNode(pAround->pRange);
      break;
    }
    case QUERY_NODE_STREAM_NOTIFY_OPTIONS: {
      SStreamNotifyOptions* pNotifyOptions = (SStreamNotifyOptions*)pNode;
      nodesDestroyList(pNotifyOptions->pAddrUrls);
      nodesDestroyNode(pNotifyOptions->pWhere);
      break;
    }
    case QUERY_NODE_TRUE_FOR: {
      STrueForNode* pTrueFor = (STrueForNode*)pNode;
      nodesDestroyNode(pTrueFor->pDuration);
      nodesDestroyNode(pTrueFor->pCount);
      nodesDestroyNode(pTrueFor->pStartLimit);
      nodesDestroyNode(pTrueFor->pEndLimit);
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pStmt = (SSetOperator*)pNode;
      nodesDestroyList(pStmt->pSubQueries);
      nodesDestroyList(pStmt->pProjectionList);
      nodesDestroyList(pStmt->pOperands);
      nodesDestroyNode(pStmt->pLeft);
      nodesDestroyNode(pStmt->pRight);
      nodesDestroyList(pStmt->pOrderByList);
      nodesDestroyNode(pStmt->pLimit);
      taosMemoryFreeClear(pStmt->pOrigSubquerySql);
      break;
    }
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pStmt = (SSelectStmt*)pNode;
      nodesDestroyList(pStmt->pSubQueries);
      nodesDestroyNode(pStmt->pTimeRange);
      nodesDestroyList(pStmt->pProjectionList);
      nodesDestroyList(pStmt->pProjectionBindList);
      nodesDestroyNode(pStmt->pFromTable);
      nodesDestroyNode(pStmt->pWhere);
      nodesDestroyList(pStmt->pPartitionByList);
      nodesDestroyNode(pStmt->pWindow);
      nodesDestroyList(pStmt->pWindowList);
      nodesDestroyList(pStmt->pGroupByList);
      nodesDestroyNode(pStmt->pHaving);
      nodesDestroyNode(pStmt->pRange);
      nodesDestroyNode(pStmt->pRangeAround);
      nodesDestroyNode(pStmt->pEvery);
      nodesDestroyNode(pStmt->pFill);
      nodesDestroyList(pStmt->pOrderByList);
      nodesDestroyNode((SNode*)pStmt->pLimit);
      nodesDestroyNode((SNode*)pStmt->pSlimit);
      nodesDestroyList(pStmt->pHint);
      taosMemoryFreeClear(pStmt->pOrigSubquerySql);
      break;
    }
    case QUERY_NODE_VNODE_MODIFY_STMT: {
      SVnodeModifyOpStmt* pStmt = (SVnodeModifyOpStmt*)pNode;
      destroyVgDataBlockArray(pStmt->pDataBlocks);
      taosMemoryFreeClear(pStmt->pTableMeta);
      if (pStmt->pTagCond) nodesDestroyNode(pStmt->pTagCond);
      if (pStmt->pPrivCols) taosArrayDestroy(pStmt->pPrivCols);
      if (pStmt->pTableTag) taosArrayDestroy(pStmt->pTableTag);
      taosHashCleanup(pStmt->pVgroupsHashObj);
      taosHashCleanup(pStmt->pSubTableHashObj);
      taosHashCleanup(pStmt->pSuperTableHashObj);
      taosHashCleanup(pStmt->pTableNameHashObj);
      taosHashCleanup(pStmt->pDbFNameHashObj);
      taosHashCleanup(pStmt->pTableCxtHashObj);
      if (pStmt->freeHashFunc) {
        pStmt->freeHashFunc(pStmt->pTableBlockHashObj);
      }
      if (pStmt->freeArrayFunc) {
        pStmt->freeArrayFunc(pStmt->pVgDataBlocks);
      }
      tdDestroySVCreateTbReq(pStmt->pCreateTblReq);
      taosMemoryFreeClear(pStmt->pCreateTblReq);
      if (pStmt->freeStbRowsCxtFunc) {
        pStmt->freeStbRowsCxtFunc(pStmt->pStbRowsCxt);
      }
      taosMemoryFreeClear(pStmt->pStbRowsCxt);

      taosMemoryFreeClear(pStmt->pCreateTbInfo);

      if (pStmt->destroyParseFileCxt) {
        pStmt->destroyParseFileCxt(&pStmt->pParFileCxt);
      }

      int32_t code = taosCloseFile(&pStmt->fp);
      if (TSDB_CODE_SUCCESS != code) {
        nodesError("failed to close file %s:%d", __func__, __LINE__);
      }
      break;
    }
    case QUERY_NODE_CREATE_DATABASE_STMT: {
      SDatabaseOptions* pOptions = ((SCreateDatabaseStmt*)pNode)->pOptions;
      taosMemoryFreeClear(pOptions->pDbCfg);
      nodesDestroyNode((SNode*)pOptions);
      break;
    }
    case QUERY_NODE_DROP_DATABASE_STMT:  // no pointer field
      break;
    case QUERY_NODE_ALTER_DATABASE_STMT: {
      SDatabaseOptions* pOptions = ((SAlterDatabaseStmt*)pNode)->pOptions;
      taosMemoryFreeClear(pOptions->pDbCfg);
      nodesDestroyNode((SNode*)pOptions);
      break;
    }
    case QUERY_NODE_FLUSH_DATABASE_STMT:  // no pointer field
    case QUERY_NODE_TRIM_DATABASE_STMT:   // no pointer field
      break;
    case QUERY_NODE_SSMIGRATE_DATABASE_STMT:  // no pointer field
      break;
    case QUERY_NODE_CREATE_TABLE_STMT: {
      SCreateTableStmt* pStmt = (SCreateTableStmt*)pNode;
      nodesDestroyList(pStmt->pCols);
      nodesDestroyList(pStmt->pTags);
      nodesDestroyNode((SNode*)pStmt->pOptions);
      nodesDestroyList(pStmt->pBaseOnList);
      break;
    }
    case QUERY_NODE_CREATE_SUBTABLE_CLAUSE: {
      SCreateSubTableClause* pStmt = (SCreateSubTableClause*)pNode;
      nodesDestroyList(pStmt->pSpecificTags);
      nodesDestroyList(pStmt->pValsOfTags);
      nodesDestroyNode((SNode*)pStmt->pOptions);
      break;
    }
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT: {
      SCreateVTableStmt* pStmt = (SCreateVTableStmt*)pNode;
      nodesDestroyList(pStmt->pCols);
      nodesDestroyList(pStmt->pSeriesList);
      nodesDestroyList(pStmt->pTags);
      break;
    }
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT: {
      SCreateVSubTableStmt* pStmt = (SCreateVSubTableStmt*)pNode;
      nodesDestroyList(pStmt->pSpecificColRefs);
      nodesDestroyList(pStmt->pColRefs);
      nodesDestroyList(pStmt->pSpecificTags);
      nodesDestroyList(pStmt->pValsOfTags);
      nodesDestroyList(pStmt->pSpecificTagRefs);
      nodesDestroyList(pStmt->pTagRefs);
      nodesDestroyList(pStmt->pSeriesList);
      nodesDestroyList(pStmt->pColDefs);
      break;
    }
    case QUERY_NODE_SERIES_DECL: {
      SSeriesDeclNode* pDecl = (SSeriesDeclNode*)pNode;
      nodesDestroyNode(pDecl->pTagCond);
      pDecl->pTagCond = NULL;
      break;
    }
    case QUERY_NODE_REFERENCE_DECL:
    case QUERY_NODE_SERIES_TAG_ASSIGN:
      break;
    case QUERY_NODE_CREATE_SUBTABLE_FROM_FILE_CLAUSE: {
      SCreateSubTableFromFileClause* pStmt = (SCreateSubTableFromFileClause*)pNode;
      nodesDestroyList(pStmt->pSpecificTags);
      break;
    }
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
      nodesDestroyList(((SCreateMultiTablesStmt*)pNode)->pSubTables);
      break;
    case QUERY_NODE_DROP_TABLE_CLAUSE:  // no pointer field
      break;
    case QUERY_NODE_DROP_TABLE_STMT:
      nodesDestroyList(((SDropTableStmt*)pNode)->pTables);
      break;
    case QUERY_NODE_DROP_SUPER_TABLE_STMT:  // no pointer field
      break;
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      nodesDestroyList(((SDropVirtualTableStmt*)pNode)->pTables);
      break;
    case QUERY_NODE_ALTER_TABLE_STMT:
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT: {
      SAlterTableStmt* pStmt = (SAlterTableStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pOptions);
      nodesDestroyNode((SNode*)pStmt->pColOptions);
      nodesDestroyNode((SNode*)pStmt->pVal);
      nodesDestroyNode(pStmt->pWhere);
      nodesDestroyNode(pStmt->pFilterCond);
      nodesDestroyNode(pStmt->pSeriesDecl);
      nodesDestroyList(pStmt->pList);
      break;
    }
    case QUERY_NODE_CREATE_MOUNT_STMT:  // no pointer field
      break;
    case QUERY_NODE_DROP_MOUNT_STMT:  // no pointer field
      break;
    case QUERY_NODE_CREATE_RSMA_STMT: {
      SCreateRsmaStmt* pStmt = (SCreateRsmaStmt*)pNode;
      nodesDestroyList(pStmt->pFuncs);
      nodesDestroyList(pStmt->pIntervals);
      break;
    }
    case QUERY_NODE_ALTER_RSMA_STMT: {
      SAlterRsmaStmt* pStmt = (SAlterRsmaStmt*)pNode;
      nodesDestroyList(pStmt->pFuncs);
      break;
    }
    case QUERY_NODE_CREATE_USER_STMT: {
      SCreateUserStmt* pStmt = (SCreateUserStmt*)pNode;
      taosMemoryFree(pStmt->pIpRanges);
      taosMemoryFree(pStmt->pTimeRanges);
      nodesDestroyList(pStmt->pSecurityLevels);
      break;
    }
    case QUERY_NODE_CREATE_ENCRYPT_ALGORITHMS_STMT: {
      break;
    }
    case QUERY_NODE_ALTER_USER_STMT: {
      SAlterUserStmt* pStmt = (SAlterUserStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pUserOptions);
      break;
    }
    case QUERY_NODE_ALTER_TOKEN_STMT: {
      SAlterTokenStmt* pStmt = (SAlterTokenStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pTokenOptions);
      break;
    }
    case QUERY_NODE_DROP_USER_STMT:                // no pointer field
    case QUERY_NODE_USE_DATABASE_STMT:             // no pointer field
    case QUERY_NODE_USE_EXT_SOURCE_STMT:           // no pointer field
    case QUERY_NODE_CREATE_DNODE_STMT:             // no pointer field
    case QUERY_NODE_DROP_DNODE_STMT:               // no pointer field
    case QUERY_NODE_ALTER_DNODE_STMT:              // no pointer field
    case QUERY_NODE_ALTER_DNODES_RELOAD_TLS_STMT:  // no pointer field
    case QUERY_NODE_CREATE_ANODE_STMT:             // no pointer field
    case QUERY_NODE_UPDATE_ANODE_STMT:             // no pointer field
    case QUERY_NODE_DROP_ANODE_STMT:               // no pointer field
    case QUERY_NODE_DROP_BNODE_STMT:               // no pointer field
    case QUERY_NODE_DROP_ENCRYPT_ALGR_STMT:        // no pointer field
      break;
    case QUERY_NODE_CREATE_BNODE_STMT: {
      SBnodeOptions* pOptions = ((SCreateBnodeStmt*)pNode)->pOptions;
      nodesDestroyNode((SNode*)pOptions);
      break;
    }
    case QUERY_NODE_BNODE_OPTIONS: {
      SBnodeOptions* pOptions = (SBnodeOptions*)pNode;
      // nodesDestroyList(pOptions->pProtocol);
      break;
    }
    case QUERY_NODE_DATE_TIME_RANGE:  // no pointer field
    case QUERY_NODE_IP_RANGE:         // no pointer field
    case QUERY_NODE_TOKEN_OPTIONS:    // no pointer field
      break;
    case QUERY_NODE_USER_OPTIONS: {
      SUserOptions* opts = (SUserOptions*)pNode;
      nodesDestroyList(opts->pIpRanges);
      nodesDestroyList(opts->pDropIpRanges);
      nodesDestroyList(opts->pTimeRanges);
      nodesDestroyList(opts->pDropTimeRanges);
      nodesDestroyList(opts->pSecurityLevels);
      break;
    }
    case QUERY_NODE_CREATE_INDEX_STMT: {
      SCreateIndexStmt* pStmt = (SCreateIndexStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pOptions);
      nodesDestroyList(pStmt->pCols);
      break;
    }
    case QUERY_NODE_DROP_INDEX_STMT:          // no pointer field
    case QUERY_NODE_CREATE_QNODE_STMT:        // no pointer field
    case QUERY_NODE_DROP_QNODE_STMT:          // no pointer field
    case QUERY_NODE_CREATE_BACKUP_NODE_STMT:  // no pointer field
    case QUERY_NODE_DROP_BACKUP_NODE_STMT:    // no pointer field
    case QUERY_NODE_CREATE_SNODE_STMT:        // no pointer field
    case QUERY_NODE_DROP_SNODE_STMT:          // no pointer field
    case QUERY_NODE_CREATE_MNODE_STMT:        // no pointer field
    case QUERY_NODE_DROP_MNODE_STMT:          // no pointer field
      break;
    case QUERY_NODE_CREATE_TOPIC_STMT: {
      SCreateTopicStmt* pStmt = (SCreateTopicStmt*)pNode;
      nodesDestroyNode(pStmt->pQuery);
      nodesDestroyNode(pStmt->pWhere);
      if (NULL != pStmt->pCqOptions) {
        nodesDestroyNode(pStmt->pCqOptions->pType);
        nodesDestroyNode(pStmt->pCqOptions->pStart);
        nodesDestroyNode(pStmt->pCqOptions->pEnd);
        nodesDestroyNode(pStmt->pCqOptions->pInterval);
        nodesDestroyNode(pStmt->pCqOptions->pDelay);
        taosMemoryFree(pStmt->pCqOptions);
      }
      taosMemoryFree(pStmt->pQuerySql);
      break;
    }
    case QUERY_NODE_DROP_TOPIC_STMT:   // no pointer field
    case QUERY_NODE_DROP_CGROUP_STMT:  // no pointer field
      break;
    case QUERY_NODE_SEEK_TOPIC_STMT:
      nodesDestroyNode(((SSeekTopicStmt*)pNode)->pTime);
      break;
    case QUERY_NODE_ALTER_LOCAL_STMT:  // no pointer field
    case QUERY_NODE_SET_TIMEZONE_STMT:  // no pointer field
    case QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT:  // no pointer field
      break;
    case QUERY_NODE_EXPLAIN_STMT: {
      SExplainStmt* pStmt = (SExplainStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pOptions);
      nodesDestroyNode(pStmt->pQuery);
      break;
    }
    case QUERY_NODE_DESCRIBE_STMT:
      queryFreeTableMeta(((SDescribeStmt*)pNode)->pMeta);
      ((SDescribeStmt*)pNode)->pMeta = NULL;
      break;
    case QUERY_NODE_RESET_QUERY_CACHE_STMT:  // no pointer field
      break;
    case QUERY_NODE_COMPACT_DATABASE_STMT: {
      SCompactDatabaseStmt* pStmt = (SCompactDatabaseStmt*)pNode;
      nodesDestroyNode(pStmt->pStart);
      nodesDestroyNode(pStmt->pEnd);
      break;
    }
    case QUERY_NODE_CREATE_BACKUP_STMT:  // no pointer field
      break;
    case QUERY_NODE_ROLLUP_DATABASE_STMT: {
      SRollupDatabaseStmt* pStmt = (SRollupDatabaseStmt*)pNode;
      nodesDestroyNode(pStmt->pStart);
      nodesDestroyNode(pStmt->pEnd);
      break;
    }
    case QUERY_NODE_SCAN_DATABASE_STMT: {
      SScanDatabaseStmt* pStmt = (SScanDatabaseStmt*)pNode;
      nodesDestroyNode(pStmt->pStart);
      nodesDestroyNode(pStmt->pEnd);
      break;
    }
    case QUERY_NODE_COMPACT_VGROUPS_STMT: {
      SCompactVgroupsStmt* pStmt = (SCompactVgroupsStmt*)pNode;
      nodesDestroyNode(pStmt->pDbName);
      nodesDestroyList(pStmt->vgidList);
      nodesDestroyNode(pStmt->pStart);
      nodesDestroyNode(pStmt->pEnd);
      break;
    }
    case QUERY_NODE_ROLLUP_VGROUPS_STMT: {
      SRollupVgroupsStmt* pStmt = (SRollupVgroupsStmt*)pNode;
      nodesDestroyNode(pStmt->pDbName);
      nodesDestroyList(pStmt->vgidList);
      nodesDestroyNode(pStmt->pStart);
      nodesDestroyNode(pStmt->pEnd);
      break;
    }
    case QUERY_NODE_SCAN_VGROUPS_STMT: {
      SScanVgroupsStmt* pStmt = (SScanVgroupsStmt*)pNode;
      nodesDestroyNode(pStmt->pDbName);
      nodesDestroyList(pStmt->vgidList);
      nodesDestroyNode(pStmt->pStart);
      nodesDestroyNode(pStmt->pEnd);
      break;
    }
    case QUERY_NODE_CREATE_FUNCTION_STMT:  // no pointer field
    case QUERY_NODE_DROP_FUNCTION_STMT:    // no pointer field
      break;
    case QUERY_NODE_DESCRIBE_STREAM_STMT: {
      SDescribeStreamStmt* pStmt = (SDescribeStreamStmt*)pNode;
      nodesDestroyNode(pStmt->pCreate);
      nodesDestroyList(pStmt->pResultCols);
      break;
    }
    case QUERY_NODE_CREATE_STREAM_STMT: {
      SCreateStreamStmt* pStmt = (SCreateStreamStmt*)pNode;
      ;
      nodesDestroyNode(pStmt->pQuery);
      nodesDestroyList(pStmt->pTags);
      nodesDestroyList(pStmt->pCols);
      nodesDestroyNode(pStmt->pSubtable);
      nodesDestroyNode(pStmt->pTrigger);
      destroyStreamCreateTimeInfo(pStmt->pTimeInfo);
      break;
    }
    case QUERY_NODE_DROP_STREAM_STMT:
      nodesDestroyList(((SDropStreamStmt*)pNode)->pStreamList);
      break;
    case QUERY_NODE_PAUSE_STREAM_STMT:                    // no pointer field
    case QUERY_NODE_RESUME_STREAM_STMT:                   // no pointer field
    case QUERY_NODE_BALANCE_VGROUP_STMT:                  // no pointer field
    case QUERY_NODE_FLUSH_MNODE_STMT:                     // no pointer field
    case QUERY_NODE_ASSIGN_LEADER_STMT:                   // no pointer field
    case QUERY_NODE_BALANCE_VGROUP_LEADER_STMT:           // no pointer field
    case QUERY_NODE_BALANCE_VGROUP_LEADER_DATABASE_STMT:  // no pointer field
    case QUERY_NODE_SET_VGROUP_KEEP_VERSION_STMT:         // no pointer field
    case QUERY_NODE_TRIM_DATABASE_WAL_STMT:               // no pointer field
    case QUERY_NODE_CREATE_TOKEN_STMT:                    // no pointer field
    case QUERY_NODE_DROP_TOKEN_STMT:                      // no pointer field
    case QUERY_NODE_CREATE_TOTP_SECRET_STMT:              // no pointer field
    case QUERY_NODE_DROP_TOTP_SECRET_STMT:                // no pointer field
    case QUERY_NODE_MERGE_VGROUP_STMT:                    // no pointer field
      break;
    case QUERY_NODE_REDISTRIBUTE_VGROUP_STMT:
      nodesDestroyList(((SRedistributeVgroupStmt*)pNode)->pDnodes);
      break;
    case QUERY_NODE_SPLIT_VGROUP_STMT:  // no pointer field
    case QUERY_NODE_CLOSE_VNODE_STMT:   // no pointer field
    case QUERY_NODE_OPEN_VNODE_STMT:    // no pointer field
    case QUERY_NODE_SYNCDB_STMT:        // no pointer field
      break;
    case QUERY_NODE_GRANT_STMT:
      nodesDestroyNode(((SGrantStmt*)pNode)->pCond);
      break;
    case QUERY_NODE_REVOKE_STMT:
      nodesDestroyNode(((SRevokeStmt*)pNode)->pCond);
      break;
    case QUERY_NODE_ALTER_CLUSTER_STMT:  // no pointer field
      break;
    case QUERY_NODE_SHOW_DNODES_STMT:
    case QUERY_NODE_SHOW_MNODES_STMT:
    case QUERY_NODE_SHOW_MODULES_STMT:
    case QUERY_NODE_SHOW_QNODES_STMT:
    case QUERY_NODE_SHOW_ANODES_STMT:
    case QUERY_NODE_SHOW_ANODES_FULL_STMT:
    case QUERY_NODE_SHOW_XNODES_STMT:
    case QUERY_NODE_SHOW_XNODE_TASKS_STMT:
    case QUERY_NODE_SHOW_XNODE_AGENTS_STMT:
    case QUERY_NODE_SHOW_XNODE_JOBS_STMT:
    case QUERY_NODE_SHOW_SNODES_STMT:
    case QUERY_NODE_SHOW_BACKUP_NODES_STMT:
    case QUERY_NODE_SHOW_ARBGROUPS_STMT:
    case QUERY_NODE_SHOW_CLUSTER_STMT:
    case QUERY_NODE_SHOW_SECURITY_POLICIES_STMT:
    case QUERY_NODE_SHOW_DATABASES_STMT:
    case QUERY_NODE_SHOW_FUNCTIONS_STMT:
    case QUERY_NODE_SHOW_INDEXES_STMT:
    case QUERY_NODE_SHOW_STABLES_STMT:
    case QUERY_NODE_SHOW_STREAMS_STMT:
    case QUERY_NODE_SHOW_TABLES_STMT:
    case QUERY_NODE_SHOW_VTABLES_STMT:
    case QUERY_NODE_SHOW_USERS_STMT:
    case QUERY_NODE_SHOW_USERS_FULL_STMT:
    case QUERY_NODE_SHOW_ROLES_STMT:
    case QUERY_NODE_SHOW_LICENCES_STMT:
    case QUERY_NODE_SHOW_VGROUPS_STMT:
    case QUERY_NODE_SHOW_TOPICS_STMT:
    case QUERY_NODE_SHOW_CONSUMERS_STMT:
    case QUERY_NODE_SHOW_CONNECTIONS_STMT:
    case QUERY_NODE_SHOW_QUERIES_STMT:
    case QUERY_NODE_SHOW_VNODES_STMT:
    case QUERY_NODE_SHOW_APPS_STMT:
    case QUERY_NODE_SHOW_SCORES_STMT:
    case QUERY_NODE_SHOW_VARIABLES_STMT:
    case QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT:
    case QUERY_NODE_SHOW_TRANSACTIONS_STMT:
    case QUERY_NODE_SHOW_TRANSACTION_LOGS_STMT:
    case QUERY_NODE_SHOW_TRANSACTION_ORPHANS_STMT:
    case QUERY_NODE_SHOW_SUBSCRIPTIONS_STMT:
    case QUERY_NODE_SHOW_TAGS_STMT:
    case QUERY_NODE_SHOW_USER_PRIVILEGES_STMT:
    case QUERY_NODE_SHOW_ROLE_PRIVILEGES_STMT:
    case QUERY_NODE_SHOW_ROLE_COL_PRIVILEGES_STMT:
    case QUERY_NODE_SHOW_VIEWS_STMT:
    case QUERY_NODE_SHOW_GRANTS_FULL_STMT:
    case QUERY_NODE_SHOW_GRANTS_LOGS_STMT:
    case QUERY_NODE_SHOW_CLUSTER_MACHINES_STMT:
    case QUERY_NODE_SHOW_ENCRYPTIONS_STMT:
    case QUERY_NODE_SHOW_CPU_ALLOCATION_STMT:
    case QUERY_NODE_SHOW_ENCRYPT_ALGORITHMS_STMT:
    case QUERY_NODE_SHOW_ENCRYPT_STATUS_STMT:
    case QUERY_NODE_SHOW_TSMAS_STMT:
    case QUERY_NODE_SHOW_USAGE_STMT:
    case QUERY_NODE_SHOW_MOUNTS_STMT:
    case QUERY_NODE_SHOW_RSMAS_STMT:
    case QUERY_NODE_SHOW_RETENTIONS_STMT:
    case QUERY_NODE_SHOW_INSTANCES_STMT:
    case QUERY_NODE_SHOW_VSTABLE_INHERITS_STMT: {
      SShowStmt* pStmt = (SShowStmt*)pNode;
      nodesDestroyNode(pStmt->pDbName);
      nodesDestroyNode(pStmt->pTbName);
      nodesDestroyNode(pStmt->pWhere);
      break;
    }
    case QUERY_NODE_SHOW_TABLE_TAGS_STMT: {
      SShowTableTagsStmt* pStmt = (SShowTableTagsStmt*)pNode;
      nodesDestroyNode(pStmt->pDbName);
      nodesDestroyNode(pStmt->pTbName);
      nodesDestroyList(pStmt->pTags);
      break;
    }
    case QUERY_NODE_SHOW_DNODE_VARIABLES_STMT:
      nodesDestroyNode(((SShowDnodeVariablesStmt*)pNode)->pDnodeId);
      nodesDestroyNode(((SShowDnodeVariablesStmt*)pNode)->pLikePattern);
      break;
    case QUERY_NODE_SHOW_COMPACTS_STMT:
    case QUERY_NODE_SHOW_REBUILDS_STMT:
    case QUERY_NODE_SHOW_BACKUPS_STMT:
    case QUERY_NODE_SHOW_SCANS_STMT:
    case QUERY_NODE_REBUILD_LAST_CACHE_STMT:
      break;
    case QUERY_NODE_SHOW_REBUILD_DETAILS_STMT:
    case QUERY_NODE_SHOW_COMPACT_DETAILS_STMT:
    case QUERY_NODE_SHOW_RETENTION_DETAILS_STMT: {
      SShowCompactDetailsStmt* pStmt = (SShowCompactDetailsStmt*)pNode;
      nodesDestroyNode(pStmt->pId);
      break;
    }
    case QUERY_NODE_SHOW_SCAN_DETAILS_STMT: {
      SShowScanDetailsStmt* pStmt = (SShowScanDetailsStmt*)pNode;
      nodesDestroyNode(pStmt->pScanId);
      break;
    }
    case QUERY_NODE_SHOW_SSMIGRATES_STMT:
      break;
    case QUERY_NODE_SHOW_TOKENS_STMT:
      break;
    case QUERY_NODE_SHOW_TRANSACTION_DETAILS_STMT: {
      SShowTransactionDetailsStmt* pStmt = (SShowTransactionDetailsStmt*)pNode;
      nodesDestroyNode(pStmt->pTransactionId);
      break;
    }
    case QUERY_NODE_SHOW_CREATE_DATABASE_STMT:
      taosMemoryFreeClear(((SShowCreateDatabaseStmt*)pNode)->pCfg);
      break;
    case QUERY_NODE_SHOW_CREATE_TABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_VTABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_STABLE_STMT:
      taosMemoryFreeClear(((SShowCreateTableStmt*)pNode)->pDbCfg);
      destroyTableCfg((STableCfg*)(((SShowCreateTableStmt*)pNode)->pTableCfg));
      break;
    case QUERY_NODE_SHOW_CREATE_VIEW_STMT:        // no pointer field
    case QUERY_NODE_SHOW_TABLE_DISTRIBUTED_STMT:  // no pointer field
    case QUERY_NODE_KILL_CONNECTION_STMT:         // no pointer field
    case QUERY_NODE_KILL_QUERY_STMT:              // no pointer field
    case QUERY_NODE_KILL_TRANSACTION_STMT:        // no pointer field
    case QUERY_NODE_KILL_COMPACT_STMT:            // no pointer field
    case QUERY_NODE_KILL_REBUILD_STMT:            // no pointer field
    case QUERY_NODE_KILL_BACKUP_STMT:             // no pointer field
    case QUERY_NODE_KILL_RETENTION_STMT:          // no pointer field
    case QUERY_NODE_KILL_SCAN_STMT:
    case QUERY_NODE_KILL_SSMIGRATE_STMT:  // no pointer field
      break;
    case QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT:
      taosMemoryFreeClear(((SShowValidateVirtualTable*)pNode)->pDbCfg);
      destroyTableCfg((STableCfg*)(((SShowValidateVirtualTable*)pNode)->pTableCfg));
      nodesDestroyNode(((SShowValidateVirtualTable*)pNode)->pLikePattern);
      break;
    case QUERY_NODE_SHOW_CREATE_RSMA_STMT: {
      SRsmaInfoRsp* pMeta = ((SShowCreateRsmaStmt*)pNode)->pRsmaMeta;
      if (pMeta != NULL) {
        tFreeRsmaInfoRsp(pMeta, true);
        taosMemFreeClear(((SShowCreateRsmaStmt*)pNode)->pRsmaMeta);
      }
      break;
    }
    case QUERY_NODE_SHOW_CREATE_STREAM_STMT:
      taosMemoryFreeClear(((SShowCreateStreamStmt*)pNode)->sql);
      break;
    case QUERY_NODE_DELETE_STMT: {
      SDeleteStmt* pStmt = (SDeleteStmt*)pNode;
      nodesDestroyNode(pStmt->pFromTable);
      nodesDestroyNode(pStmt->pWhere);
      nodesDestroyNode(pStmt->pCountFunc);
      nodesDestroyNode(pStmt->pFirstFunc);
      nodesDestroyNode(pStmt->pLastFunc);
      nodesDestroyNode(pStmt->pTagCond);
      nodesDestroyNode(pStmt->pTagIndexCond);
      nodesDestroyNode(pStmt->pColumnFilter);
      break;
    }
    case QUERY_NODE_INSERT_STMT: {
      SInsertStmt* pStmt = (SInsertStmt*)pNode;
      nodesDestroyNode(pStmt->pTable);
      nodesDestroyList(pStmt->pCols);
      nodesDestroyNode(pStmt->pQuery);
      break;
    }
    case QUERY_NODE_DESCRIBE_EXT_SOURCE_STMT: {
      SDescribeExtSourceStmt* pStmt = (SDescribeExtSourceStmt*)pNode;
      taosMemoryFree(pStmt->pExtSrcInfo);
      break;
    }
    case QUERY_NODE_QUERY: {
      SQuery* pQuery = (SQuery*)pNode;
      nodesDestroyNode(pQuery->pPrevRoot);
      nodesDestroyNode(pQuery->pRoot);
      nodesDestroyNode(pQuery->pPostRoot);
      taosMemoryFreeClear(pQuery->pResSchema);
      if (NULL != pQuery->pCmdMsg) {
        taosMemoryFreeClear(pQuery->pCmdMsg->pMsg);
        taosMemoryFreeClear(pQuery->pCmdMsg);
      }
      taosMemoryFreeClear(pQuery->pResExtSchema);
      taosArrayDestroy(pQuery->pDbList);
      taosArrayDestroy(pQuery->pTableList);
      taosArrayDestroy(pQuery->pTargetTableList);
      taosArrayDestroy(pQuery->pPlaceholderValues);
      nodesDestroyNode(pQuery->pPrepareRoot);
      break;
    }
    case QUERY_NODE_RESTORE_DNODE_STMT:  // no pointer field
    case QUERY_NODE_RESTORE_QNODE_STMT:  // no pointer field
    case QUERY_NODE_RESTORE_MNODE_STMT:  // no pointer field
    case QUERY_NODE_RESTORE_VNODE_STMT:  // no pointer field
      break;
    case QUERY_NODE_CREATE_VIEW_STMT: {
      SCreateViewStmt* pStmt = (SCreateViewStmt*)pNode;
      taosMemoryFree(pStmt->pQuerySql);
      tFreeSCMCreateViewReq(&pStmt->createReq);
      nodesDestroyNode(pStmt->pQuery);
      break;
    }
    case QUERY_NODE_DROP_VIEW_STMT:
      break;
    case QUERY_NODE_CREATE_TSMA_STMT: {
      SCreateTSMAStmt* pStmt = (SCreateTSMAStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pOptions);
      break;
    }
    case QUERY_NODE_RECALCULATE_STREAM_STMT: {
      SRecalcStreamStmt* pStmt = (SRecalcStreamStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pRange);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_SCAN: {
      SScanLogicNode* pLogicNode = (SScanLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pScanCols);
      nodesDestroyList(pLogicNode->pScanPseudoCols);
      nodesDestroyList(pLogicNode->pAlignCols);
      taosArrayDestroy(pLogicNode->pAlignSeedPrevCols);
      taosArrayDestroy(pLogicNode->pAlignSeedNextCols);
      taosMemoryFreeClear(pLogicNode->pVgroupList);
      nodesDestroyList(pLogicNode->pDynamicScanFuncs);
      nodesDestroyNode(pLogicNode->pTagCond);
      nodesDestroyNode(pLogicNode->pTagIndexCond);
      nodesDestroyList(pLogicNode->pGroupTags);
      nodesDestroyList(pLogicNode->pEmptyGroupTags);
      taosArrayDestroyEx(pLogicNode->pFuncTypes, destroyFuncParam);
      taosArrayDestroyP(pLogicNode->pTsmaTargetTbVgInfo, NULL);
      taosArrayDestroy(pLogicNode->pTsmaTargetTbInfo);
      taosMemoryFreeClear(pLogicNode->pExtScanRange);
      nodesDestroyNode(pLogicNode->pTimeRange);
      nodesDestroyNode(pLogicNode->pExtTimeRange);
      nodesDestroyNode(pLogicNode->pPrimaryCond);
      nodesDestroyNode(pLogicNode->pExtTableNode);
      nodesDestroyList(pLogicNode->pFqAggFuncs);
      nodesDestroyList(pLogicNode->pFqGroupKeys);
      nodesDestroyList(pLogicNode->pFqSortKeys);
      nodesDestroyNode(pLogicNode->pFqLimit);
      nodesDestroyList(pLogicNode->pFqJoinTables);
      nodesDestroyNode(pLogicNode->pRemoteLogicPlan);
      nodesDestroyNode(pLogicNode->pPushedConditions);
      nodesDestroyNode(pLogicNode->pReferenceFilter);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_JOIN: {
      SJoinLogicNode* pLogicNode = (SJoinLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyNode(pLogicNode->pWindowOffset);
      nodesDestroyNode(pLogicNode->pJLimit);
      nodesDestroyNode(pLogicNode->addPrimEqCond);
      nodesDestroyNode(pLogicNode->pPrimKeyEqCond);
      nodesDestroyNode(pLogicNode->pColEqCond);
      nodesDestroyNode(pLogicNode->pColOnCond);
      nodesDestroyNode(pLogicNode->pTagEqCond);
      nodesDestroyNode(pLogicNode->pTagOnCond);
      nodesDestroyNode(pLogicNode->pFullOnCond);
      nodesDestroyList(pLogicNode->pLeftEqNodes);
      nodesDestroyList(pLogicNode->pRightEqNodes);
      nodesDestroyNode(pLogicNode->pLeftOnCond);
      nodesDestroyNode(pLogicNode->pRightOnCond);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN: {
      SVirtualScanLogicNode* pLogicNode = (SVirtualScanLogicNode*)pNode;
      nodesDestroyList(pLogicNode->pDeferredSourceScans);
      nodesDestroyNode(pLogicNode->pDeferredPrimaryCond);
      nodesDestroyNode(pLogicNode->deferredSourceLimit);
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pScanCols);
      nodesDestroyList(pLogicNode->pScanPseudoCols);
      nodesDestroyList(pLogicNode->pAlignCols);
      taosMemoryFreeClear(pLogicNode->pVgroupList);
      nodesDestroyList(pLogicNode->pTagRefSources);
      nodesDestroyList(pLogicNode->pLocalTags);
      nodesDestroyList(pLogicNode->pRefTagCols);
      nodesDestroyList(pLogicNode->pConstRefTags);
      nodesDestroyNode(pLogicNode->pTagFilterCond);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE: {
      STagRefSourceLogicNode* pLogicNode = (STagRefSourceLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pRefCols);
      taosMemoryFreeClear(pLogicNode->pVgroupList);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_AGG: {
      SAggLogicNode* pLogicNode = (SAggLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pAggFuncs);
      nodesDestroyList(pLogicNode->pGroupKeys);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT: {
      SProjectLogicNode* pLogicNode = (SProjectLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pProjections);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY: {
      SVnodeModifyLogicNode* pLogicNode = (SVnodeModifyLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      destroyVgDataBlockArray(pLogicNode->pDataBlocks);
      // pVgDataBlocks is weak reference
      nodesDestroyNode(pLogicNode->pAffectedRows);
      nodesDestroyNode(pLogicNode->pStartTs);
      nodesDestroyNode(pLogicNode->pEndTs);
      taosMemoryFreeClear(pLogicNode->pVgroupList);
      nodesDestroyList(pLogicNode->pInsertCols);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_EXCHANGE:
      destroyLogicNode((SLogicNode*)pNode);
      break;
    case QUERY_NODE_LOGIC_PLAN_MERGE: {
      SMergeLogicNode* pLogicNode = (SMergeLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pMergeKeys);
      nodesDestroyList(pLogicNode->pInputs);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_WINDOW: {
      SWindowLogicNode* pLogicNode = (SWindowLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pFuncs);
      nodesDestroyNode(pLogicNode->pTspk);
      nodesDestroyNode(pLogicNode->pTimeRange);
      nodesDestroyNode(pLogicNode->pTsEnd);
      nodesDestroyList(pLogicNode->pStateExprs);
      nodesDestroyList(pLogicNode->pStateZeroths);
      nodesDestroyList(pLogicNode->pAnomalyExpr);
      nodesDestroyNode(pLogicNode->pStartCond);
      nodesDestroyNode(pLogicNode->pEndCond);
      nodesDestroyList(pLogicNode->pColList);
      nodesDestroyList(pLogicNode->pProjs);
      nodesDestroyNode(pLogicNode->pWindowConditions);
      destroyExtWindowFillInfo(&pLogicNode->extFill);
      nodesDestroyNode(pLogicNode->pSubquery);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC: {
      SWindowFuncLogicNode* pLogicNode = (SWindowFuncLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pPartitionKeys);
      nodesDestroyList(pLogicNode->pOrderKeys);
      nodesDestroyList(pLogicNode->pFuncs);
      nodesDestroyNode(pLogicNode->pFrame);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_FILL: {
      SFillLogicNode* pLogicNode = (SFillLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyNode(pLogicNode->pWStartTs);
      nodesDestroyNode(pLogicNode->pValues);
      nodesDestroyNode(pLogicNode->pTimeRange);
      nodesDestroyNode(pLogicNode->pSurroundingTime);
      nodesDestroyList(pLogicNode->pFillExprs);
      nodesDestroyList(pLogicNode->pNotFillExprs);
      nodesDestroyList(pLogicNode->pFillNullExprs);
      if (pLogicNode->ownsTimezone) {
        tzfree(pLogicNode->timezone);
      }
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_SORT: {
      SSortLogicNode* pLogicNode = (SSortLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pSortKeys);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_PARTITION: {
      SPartitionLogicNode* pLogicNode = (SPartitionLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pPartitionKeys);
      nodesDestroyList(pLogicNode->pTags);
      nodesDestroyNode(pLogicNode->pSubtable);
      nodesDestroyList(pLogicNode->pAggFuncs);
      nodesDestroyList(pLogicNode->pInterpPreSplitPartitionKeys);
      nodesDestroyList(pLogicNode->pInterpPreSplitGroupTags);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_DISTINCT_FILTER: {
      SDistinctFilterLogicNode* pLogicNode = (SDistinctFilterLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyNode(pLogicNode->pDistinctCol);
      nodesDestroyList(pLogicNode->pGroupKeys);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC: {
      SIndefRowsFuncLogicNode* pLogicNode = (SIndefRowsFuncLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pFuncs);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC: {
      SInterpFuncLogicNode* pLogicNode = (SInterpFuncLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pFuncs);
      nodesDestroyNode(pLogicNode->pTimeRange);
      nodesDestroyNode(pLogicNode->pFillValues);
      nodesDestroyNode(pLogicNode->pTimeSeries);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC: {
      SForecastFuncLogicNode* pLogicNode = (SForecastFuncLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pFuncs);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC: {
      SGenericAnalysisLogicNode* pLogicNode = (SGenericAnalysisLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pFuncs);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE: {
      SRowsetSourceLogicNode* pLogicNode = (SRowsetSourceLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      if (pLogicNode->pBlockBuf != NULL) {
        taosMemoryFree(pLogicNode->pBlockBuf);
        pLogicNode->pBlockBuf = NULL;
      }
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_GROUP_CACHE: {
      SGroupCacheLogicNode* pLogicNode = (SGroupCacheLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      nodesDestroyList(pLogicNode->pGroupCols);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL: {
      SDynQueryCtrlLogicNode* pLogicNode = (SDynQueryCtrlLogicNode*)pNode;
      destroyLogicNode((SLogicNode*)pLogicNode);
      if (pLogicNode->qType == DYN_QTYPE_VTB_SCAN || pLogicNode->qType == DYN_QTYPE_VTB_AGG ||
          pLogicNode->qType == DYN_QTYPE_VTB_INTERVAL || pLogicNode->qType == DYN_QTYPE_VTB_WINDOW ||
          pLogicNode->qType == DYN_QTYPE_VTB_TS_SCAN) {
        taosMemoryFreeClear(pLogicNode->vtbScan.pVgroupList);
        nodesDestroyList(pLogicNode->vtbScan.pOrgVgIds);
        nodesDestroyList(pLogicNode->vtbScan.pScanCols);
      }
      break;
    }
    case QUERY_NODE_LOGIC_SUBPLAN: {
      SLogicSubplan* pSubplan = (SLogicSubplan*)pNode;
      nodesDestroyList(pSubplan->pChildren);
      nodesDestroyNode((SNode*)pSubplan->pNode);
      nodesClearList(pSubplan->pParents);
      taosMemoryFreeClear(pSubplan->pVgroupList);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN:
      nodesDestroyList(((SQueryLogicPlan*)pNode)->pTopSubplans);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      taosMemoryFreeClear(((SSystemTableScanPhysiNode*)pNode)->pTxnStbSchemas);
      destroyScanPhysiNode((SScanPhysiNode*)pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN: {
      STagScanPhysiNode* pPhyNode = (STagScanPhysiNode*)pNode;
      destroyScanPhysiNode((SScanPhysiNode*)pNode);
      nodesDestroyList(pPhyNode->pGroupTags);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      destroyScanPhysiNode((SScanPhysiNode*)pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN: {
      SVirtualScanPhysiNode* pPhyNode = (SVirtualScanPhysiNode*)pNode;
      destroyScanPhysiNode((SScanPhysiNode*)pNode);
      nodesDestroyList(pPhyNode->pAlignCols);
      nodesDestroyList(pPhyNode->pGroupTags);
      nodesDestroyList(pPhyNode->pTargets);
      nodesDestroyList(pPhyNode->pTags);
      nodesDestroyNode(pPhyNode->pSubtable);
      nodesDestroyList(pPhyNode->pTagRefSources);
      nodesDestroyList(pPhyNode->pLocalTags);
      nodesDestroyList(pPhyNode->pRefTagCols);
      nodesDestroyList(pPhyNode->pConstRefTags);
      nodesDestroyNode(pPhyNode->pTagFilterCond);
      break;
    }
    case QUERY_NODE_DROP_EXT_SOURCE_STMT:   // no pointer fields
    case QUERY_NODE_REFRESH_EXT_SOURCE_STMT:  // no pointer fields
    case QUERY_NODE_EXT_OPTION:               // no pointer fields (char arrays only)
      break;
    case QUERY_NODE_EXT_ALTER_CLAUSE:
      nodesDestroyList(((SExtAlterClauseNode*)pNode)->pOptions);
      break;
    case QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT: {
      SShowExtSourceCapabilityStmt* pStmt = (SShowExtSourceCapabilityStmt*)pNode;
      if (NULL != pStmt->pExtCapability) {
        extCapDestroy((SExtSourceCapability*)pStmt->pExtCapability);
        taosMemoryFreeClear(pStmt->pExtCapability);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE: {
      STagRefSourcePhysiNode* pPhyNode = (STagRefSourcePhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pNode);
      nodesDestroyList(pPhyNode->pRefCols);
      nodesDestroyList(pPhyNode->pScanCols);
      taosMemoryFreeClear(pPhyNode->pVgroupList);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN: {
      SFederatedScanPhysiNode* pFedNode = (SFederatedScanPhysiNode*)pNode;
      nodesDestroyNode(pFedNode->pReferenceFilter);
      destroyPhysiNode((SPhysiNode*)pFedNode);
      nodesDestroyNode(pFedNode->pExtTable);
      nodesDestroyList(pFedNode->pScanCols);
      nodesDestroyNode(pFedNode->pRemotePlan);
      nodesDestroyNode(pFedNode->pTimeRange);
      taosMemoryFreeClear(pFedNode->pColTypeMappings);
      taosMemoryFreeClear(pFedNode->pTimestampTypeHints);
      taosMemoryFreeClear(pFedNode->pColumnRenderHints);
      break;
    }
    case QUERY_NODE_EXTERNAL_TABLE: {
      SExtTableNode* pExtTbl = (SExtTableNode*)pNode;
      nodesDestroyNode(pExtTbl->pSeriesCondition);
      nodesDestroyList(pExtTbl->pInfluxSchema);
      extCapDestroy(&pExtTbl->capability);
      if (pExtTbl->pExtMeta) {
        taosMemoryFree(pExtTbl->pExtMeta->pCols);
        taosMemoryFree(pExtTbl->pExtMeta);
        pExtTbl->pExtMeta = NULL;
      }
      break;
    }
    case QUERY_NODE_CREATE_EXT_SOURCE_STMT:
      nodesDestroyList(((SCreateExtSourceStmt*)pNode)->pOptions);
      break;
    case QUERY_NODE_ALTER_EXT_SOURCE_STMT:
      nodesDestroyList(((SAlterExtSourceStmt*)pNode)->pAlterItems);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL: {
      SExternalWindowPhysiNode* pPhyNode = (SExternalWindowPhysiNode*)pNode;
      nodesDestroyNode(pPhyNode->pSubquery);
      nodesDestroyNode(pPhyNode->pTimeRange);
      nodesDestroyNode(pPhyNode->pWindowConditions);
      destroyExtWindowFillInfo(&pPhyNode->extFill);
      destroyWinodwPhysiNode((SWindowPhysiNode*)pPhyNode);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC: {
      SWindowFuncPhysiNode* pPhyNode = (SWindowFuncPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pExprs);
      nodesDestroyList(pPhyNode->pPartitionKeys);
      nodesDestroyList(pPhyNode->pOrderKeys);
      nodesDestroyList(pPhyNode->pFuncs);
      nodesDestroyNode(pPhyNode->pFrame);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE: {
      SLastRowScanPhysiNode* pPhyNode = (SLastRowScanPhysiNode*)pNode;
      destroyScanPhysiNode((SScanPhysiNode*)pNode);
      nodesDestroyList(pPhyNode->pGroupTags);
      nodesDestroyList(pPhyNode->pTargets);
      taosArrayDestroy(pPhyNode->pFuncTypes);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN: {
      STableScanPhysiNode* pPhyNode = (STableScanPhysiNode*)pNode;
      if (pPhyNode->ownsTimezone) {
        tzfree(pPhyNode->timezone);
      }
      destroyScanPhysiNode((SScanPhysiNode*)pNode);
      nodesDestroyList(pPhyNode->pAlignCols);
      taosArrayDestroy(pPhyNode->pAlignSeedPrevCols);
      taosArrayDestroy(pPhyNode->pAlignSeedNextCols);
      nodesDestroyList(pPhyNode->pDynamicScanFuncs);
      nodesDestroyList(pPhyNode->pGroupTags);
      nodesDestroyList(pPhyNode->pEmptyGroupTags);
      nodesDestroyList(pPhyNode->pTags);
      nodesDestroyNode(pPhyNode->pSubtable);
      taosMemoryFreeClear(pPhyNode->pExtScanRange);
      nodesDestroyNode(pPhyNode->pTimeRange);
      nodesDestroyNode(pPhyNode->pExtTimeRange);
      nodesDestroyNode(pPhyNode->pPrimaryCond);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT: {
      SProjectPhysiNode* pPhyNode = (SProjectPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pProjections);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN: {
      SSortMergeJoinPhysiNode* pPhyNode = (SSortMergeJoinPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyNode(pPhyNode->pWindowOffset);
      nodesDestroyNode(pPhyNode->pJLimit);
      nodesDestroyNode(pPhyNode->leftPrimExpr);
      nodesDestroyNode(pPhyNode->rightPrimExpr);
      nodesDestroyList(pPhyNode->pEqLeft);
      nodesDestroyList(pPhyNode->pEqRight);
      nodesDestroyNode(pPhyNode->pPrimKeyCond);
      nodesDestroyNode(pPhyNode->pFullOnCond);
      nodesDestroyList(pPhyNode->pTargets);
      nodesDestroyNode(pPhyNode->pColEqCond);
      nodesDestroyNode(pPhyNode->pColOnCond);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN: {
      SHashJoinPhysiNode* pPhyNode = (SHashJoinPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyNode(pPhyNode->pWindowOffset);
      nodesDestroyNode(pPhyNode->pJLimit);
      nodesDestroyList(pPhyNode->pOnLeft);
      nodesDestroyList(pPhyNode->pOnRight);
      nodesDestroyNode(pPhyNode->leftPrimExpr);
      nodesDestroyNode(pPhyNode->rightPrimExpr);
      nodesDestroyNode(pPhyNode->pLeftOnCond);
      nodesDestroyNode(pPhyNode->pRightOnCond);
      nodesDestroyNode(pPhyNode->pFullOnCond);
      nodesDestroyList(pPhyNode->pTargets);

      nodesDestroyNode(pPhyNode->pPrimKeyCond);
      nodesDestroyNode(pPhyNode->pColEqCond);
      nodesDestroyNode(pPhyNode->pTagEqCond);

      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG: {
      SAggPhysiNode* pPhyNode = (SAggPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pExprs);
      nodesDestroyList(pPhyNode->pAggFuncs);
      nodesDestroyList(pPhyNode->pGroupKeys);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE: {
      SExchangePhysiNode* pPhyNode = (SExchangePhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pSrcEndPoints);
      taosArrayDestroy(pPhyNode->childrenVgIds);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE: {
      SMergePhysiNode* pPhyNode = (SMergePhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pMergeKeys);
      nodesDestroyList(pPhyNode->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT: {
      SSortPhysiNode* pPhyNode = (SSortPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pExprs);
      nodesDestroyList(pPhyNode->pSortKeys);
      nodesDestroyList(pPhyNode->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL: {
      SIntervalPhysiNode* pIntervalNode = (SIntervalPhysiNode*)pNode;
      if (pIntervalNode->ownsTimezone) {
        tzfree(pIntervalNode->timezone);
      }
      destroyWinodwPhysiNode((SWindowPhysiNode*)pNode);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_FILL: {
      SFillPhysiNode* pPhyNode = (SFillPhysiNode*)pNode;
      if (pPhyNode->ownsTimezone) {
        tzfree(pPhyNode->timezone);
      }
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pFillExprs);
      nodesDestroyList(pPhyNode->pNotFillExprs);
      nodesDestroyNode(pPhyNode->pWStartTs);
      nodesDestroyNode(pPhyNode->pValues);
      nodesDestroyList(pPhyNode->pFillNullExprs);
      nodesDestroyNode(pPhyNode->pTimeRange);
      nodesDestroyNode(pPhyNode->pSurroundingTime);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
      destroyWinodwPhysiNode((SWindowPhysiNode*)pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE: {
      SStateWindowPhysiNode* pPhyNode = (SStateWindowPhysiNode*)pNode;
      destroyWinodwPhysiNode((SWindowPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pStateKeys);
      nodesDestroyList(pPhyNode->pStateZeroths);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT: {
      SEventWinodwPhysiNode* pPhyNode = (SEventWinodwPhysiNode*)pNode;
      destroyWinodwPhysiNode((SWindowPhysiNode*)pPhyNode);
      nodesDestroyNode(pPhyNode->pStartCond);
      nodesDestroyNode(pPhyNode->pEndCond);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT: {
      SCountWindowPhysiNode* pPhyNode = (SCountWindowPhysiNode*)pNode;
      destroyWinodwPhysiNode((SWindowPhysiNode*)pPhyNode);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE: {
      SRowsetSourcePhysiNode* pPhyNode = (SRowsetSourcePhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      if (pPhyNode->pBlockBuf != NULL) {
        taosMemoryFree(pPhyNode->pBlockBuf);
        pPhyNode->pBlockBuf = NULL;
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY: {
      SAnomalyWindowPhysiNode* pPhyNode = (SAnomalyWindowPhysiNode*)pNode;
      destroyWinodwPhysiNode((SWindowPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pAnomalyKeys);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION: {
      destroyPartitionPhysiNode((SPartitionPhysiNode*)pNode);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER: {
      SDistinctFilterPhysiNode* pPhyNode = (SDistinctFilterPhysiNode*)pNode;
      if (pPhyNode->ownsTimezone) {
        tzfree(pPhyNode->timezone);
      }
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pExprs);
      nodesDestroyList(pPhyNode->pTargets);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC: {
      SIndefRowsFuncPhysiNode* pPhyNode = (SIndefRowsFuncPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pExprs);
      nodesDestroyList(pPhyNode->pFuncs);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC: {
      SInterpFuncPhysiNode* pPhyNode = (SInterpFuncPhysiNode*)pNode;
      if (pPhyNode->ownsTimezone) {
        tzfree(pPhyNode->timezone);
      }
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pExprs);
      nodesDestroyList(pPhyNode->pFuncs);
      nodesDestroyNode(pPhyNode->pTimeRange);
      nodesDestroyNode(pPhyNode->pFillValues);
      nodesDestroyNode(pPhyNode->pTimeSeries);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC: {
      SForecastFuncPhysiNode* pPhyNode = (SForecastFuncPhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pExprs);
      nodesDestroyList(pPhyNode->pFuncs);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      destroyDataSinkNode((SDataSinkNode*)pNode);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER: {
      SDataSharderNode* pSharder = (SDataSharderNode*)pNode;
      destroyDataSinkNode((SDataSinkNode*)pSharder);
      taosArrayDestroy(pSharder->pGroupKeySlots);
      pSharder->pGroupKeySlots = NULL;
      taosArrayDestroy(pSharder->pRangeBounds);
      pSharder->pRangeBounds = NULL;
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_INSERT: {
      SDataInserterNode* pSink = (SDataInserterNode*)pNode;
      destroyDataSinkNode((SDataSinkNode*)pSink);
      taosMemFreeClear(pSink->pData);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT: {
      SQueryInserterNode* pSink = (SQueryInserterNode*)pNode;
      destroyDataSinkNode((SDataSinkNode*)pSink);
      nodesDestroyList(pSink->pCols);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_DELETE: {
      SDataDeleterNode* pSink = (SDataDeleterNode*)pNode;
      destroyDataSinkNode((SDataSinkNode*)pSink);
      nodesDestroyNode(pSink->pAffectedRows);
      nodesDestroyNode(pSink->pStartTs);
      nodesDestroyNode(pSink->pEndTs);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE: {
      SGroupCachePhysiNode* pPhyNode = (SGroupCachePhysiNode*)pNode;
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      nodesDestroyList(pPhyNode->pGroupCols);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL: {
      SDynQueryCtrlPhysiNode* pPhyNode = (SDynQueryCtrlPhysiNode*)pNode;
      if (pPhyNode->qType == DYN_QTYPE_VTB_SCAN || pPhyNode->qType == DYN_QTYPE_VTB_TS_SCAN ||
          pPhyNode->qType == DYN_QTYPE_VTB_AGG || pPhyNode->qType == DYN_QTYPE_VTB_INTERVAL ||
          pPhyNode->qType == DYN_QTYPE_VTB_WINDOW) {
        nodesDestroyList(pPhyNode->vtbScan.pScanCols);
        nodesDestroyList(pPhyNode->vtbScan.pOrgVgIds);
        nodesDestroyNode(pPhyNode->vtbScan.pTagFilterCond);
        nodesDestroyList(pPhyNode->vtbScan.pRefTagCols);
      }
      if (pPhyNode->qType == DYN_QTYPE_VTB_WINDOW) {
        nodesDestroyList(pPhyNode->vtbWindow.pTargets);
      }
      destroyPhysiNode((SPhysiNode*)pPhyNode);
      break;
    }
    case QUERY_NODE_PHYSICAL_SUBPLAN: {
      SSubplan* pSubplan = (SSubplan*)pNode;
      SNode*    pTmp = NULL;
      WHERE_EACH(pTmp, pSubplan->pChildren) {
        if (QUERY_NODE_VALUE == nodeType(pTmp)) {
          ERASE_NODE(pSubplan->pChildren);
          continue;
        }
        WHERE_NEXT;
      }
      nodesClearList(pSubplan->pChildren);
      nodesDestroyNode((SNode*)pSubplan->pNode);
      nodesDestroyNode((SNode*)pSubplan->pDataSink);
      nodesDestroyList(pSubplan->pSubQ);
      taosArrayDestroy(pSubplan->pExecTargets);
      taosArrayDestroy(pSubplan->pSubqueryDeps);
      nodesDestroyNode((SNode*)pSubplan->pTagCond);
      nodesDestroyNode((SNode*)pSubplan->pTagIndexCond);
      taosArrayDestroy(pSubplan->para.pGroupKeySlots);
      if (pSubplan->para.pRangeBoundsOwned) {
        taosArrayDestroy(pSubplan->para.pRangeBounds);
      }
      pSubplan->para.pRangeBounds = NULL;
      pSubplan->para.pRangeBoundsOwned = false;
      if (NULL != pSubplan->pLocalMergeContract) {
        taosArrayDestroy(pSubplan->pLocalMergeContract->pProducerIds);
        taosMemoryFreeClear(pSubplan->pLocalMergeContract);
      }
      tSimpleHashCleanup(pSubplan->pVTables);
      nodesClearList(pSubplan->pParents);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN:
      nodesDestroyList(((SQueryPlan*)pNode)->pSubplans);
      nodesDestroyList(((SQueryPlan*)pNode)->pChildren);
      nodesDestroyList(((SQueryPlan*)pNode)->pCorrelationTemplates);
      taosArrayDestroy(((SQueryPlan*)pNode)->pSubqueryDeps);
      if (((SQueryPlan*)pNode)->ownsSubSql) {
        taosMemoryFree(((SQueryPlan*)pNode)->subSql);
      }
      break;
    case QUERY_NODE_XNODE_TASK_SOURCE_OPT:
      xFreeTaskSource(&((SXTaskSource*)pNode)->source);
      break;
    case QUERY_NODE_XNODE_TASK_SINK_OPT:
      xFreeTaskSink(&((SXTaskSink*)pNode)->sink);
      break;
    case QUERY_NODE_XNODE_TASK_OPTIONS: {
      // xFreeTaskOptions(&((SXnodeTaskOptions*)pNode)->opts);
      SXnodeTaskOptions* pOptions = (SXnodeTaskOptions*)pNode;
      taosMemFreeClear(pOptions->parser);
      for (int32_t i = 0; i < pOptions->optionsNum; ++i) {
        taosMemFreeClear(pOptions->options[i]);
      }
      break;
    }
    case QUERY_NODE_ALTER_XNODE_STMT: {
      SAlterXnodeStmt* pStmt = (SAlterXnodeStmt*)pNode;
      xFreeCowStr(&pStmt->url);
      xFreeCowStr(&pStmt->token);
      xFreeCowStr(&pStmt->user);
      xFreeCowStr(&pStmt->pass);
      nodesDestroyNode((SNode*)pStmt->options);
      break;
    }
    case QUERY_NODE_CREATE_XNODE_TASK_STMT: {
      SCreateXnodeTaskStmt* pStmt = (SCreateXnodeTaskStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->source);
      nodesDestroyNode((SNode*)pStmt->sink);
      nodesDestroyNode((SNode*)pStmt->options);
      break;
    }
    case QUERY_NODE_START_XNODE_TASK_STMT: {
      SStartXnodeTaskStmt* pStmt = (SStartXnodeTaskStmt*)pNode;
      xFreeCowStr(&pStmt->name);
      break;
    }
    case QUERY_NODE_STOP_XNODE_TASK_STMT: {
      SStopXnodeTaskStmt* pStmt = (SStopXnodeTaskStmt*)pNode;
      xFreeCowStr(&pStmt->name);
      break;
    }
    case QUERY_NODE_DROP_XNODE_TASK_STMT: {
      SDropXnodeTaskStmt* pStmt = (SDropXnodeTaskStmt*)pNode;
      taosMemFreeClear(pStmt->name);
      break;
    }
    case QUERY_NODE_CREATE_XNODE_JOB_STMT: {
      SCreateXnodeJobStmt* pStmt = (SCreateXnodeJobStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->options);
      break;
    }
    case QUERY_NODE_ALTER_XNODE_JOB_STMT: {
      SAlterXnodeJobStmt* pStmt = (SAlterXnodeJobStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->options);
      break;
    }
    case QUERY_NODE_UPDATE_XNODE_TASK_STMT: {
      SUpdateXnodeTaskStmt* pStmt = (SUpdateXnodeTaskStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->source);
      nodesDestroyNode((SNode*)pStmt->sink);
      nodesDestroyNode((SNode*)pStmt->options);
      xFreeCowStr(&pStmt->name);
      break;
    }
    case QUERY_NODE_REBALANCE_XNODE_JOB_STMT: {
      SRebalanceXnodeJobStmt* pStmt = (SRebalanceXnodeJobStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->options);
      break;
    }
    case QUERY_NODE_REBALANCE_XNODE_JOB_WHERE_STMT: {
      SRebalanceXnodeJobWhereStmt* pStmt = (SRebalanceXnodeJobWhereStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->pWhere);
      break;
    }
    case QUERY_NODE_DROP_XNODE_JOB_STMT: {
      SDropXnodeJobStmt* pStmt = (SDropXnodeJobStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->options);
      nodesDestroyNode((SNode*)pStmt->pWhere);
      break;
    }
    case QUERY_NODE_CREATE_XNODE_AGENT_STMT: {
      SCreateXnodeAgentStmt* pStmt = (SCreateXnodeAgentStmt*)pNode;
      nodesDestroyNode((SNode*)pStmt->options);
      break;
    }
    case QUERY_NODE_ALTER_XNODE_AGENT_STMT: {
      SAlterXnodeAgentStmt* pStmt = (SAlterXnodeAgentStmt*)pNode;
      xFreeCowStr(&pStmt->name);
      nodesDestroyNode((SNode*)pStmt->options);
      break;
    }
    case QUERY_NODE_DROP_XNODE_AGENT_STMT: {
      SDropXnodeAgentStmt* pStmt = (SDropXnodeAgentStmt*)pNode;
      taosMemFreeClear(pStmt->name);
      break;
    }
    default:
      break;
  }
  nodesFree(pNode);
  return;
}

int32_t nodesMakeList(SNodeList** ppListOut) {
  SNodeList* p = NULL;
  int32_t    code = nodesCalloc(1, sizeof(SNodeList), (void**)&p);
  if (TSDB_CODE_SUCCESS == code) {
    *ppListOut = p;
  }
  return code;
}

int32_t nodesListAppend(SNodeList* pList, SNode* pNode) {
  if (NULL == pList || NULL == pNode) {
    return TSDB_CODE_INVALID_PARA;
  }
  SListCell* p = NULL;
  int32_t    code = nodesCalloc(1, sizeof(SListCell), (void**)&p);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  p->pNode = pNode;
  if (NULL == pList->pHead) {
    pList->pHead = p;
  }
  if (NULL != pList->pTail) {
    pList->pTail->pNext = p;
  }
  p->pPrev = pList->pTail;
  pList->pTail = p;
  ++(pList->length);
  return TSDB_CODE_SUCCESS;
}

int32_t nodesListStrictAppend(SNodeList* pList, SNode* pNode) {
  if (NULL == pNode) {
    return TSDB_CODE_INVALID_PARA;
  }
#if defined(BUILD_TEST)
  if (g_nodesTestStrictAppendFailOnce) {
    g_nodesTestStrictAppendFailOnce = false;
    nodesDestroyNode(pNode);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
#endif
  int32_t code = nodesListAppend(pList, pNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pNode);
  }
  return code;
}

#if defined(BUILD_TEST)
void nodesTestSetStrictAppendFailOnce(void) { g_nodesTestStrictAppendFailOnce = true; }
#endif

int32_t nodesListMakeAppend(SNodeList** pList, SNode* pNode) {
  if (NULL == *pList) {
    int32_t code = nodesMakeList(pList);
    if (NULL == *pList) {
      return code;
    }
  }
  return nodesListAppend(*pList, pNode);
}

int32_t nodesListMakeStrictAppend(SNodeList** pList, SNode* pNode) {
  if (NULL == *pList) {
    int32_t code = nodesMakeList(pList);
    if (NULL == *pList) {
      nodesDestroyNode(pNode);
      return code;
    }
  }
  return nodesListStrictAppend(*pList, pNode);
}

int32_t nodesListAppendList(SNodeList* pTarget, SNodeList* pSrc) {
  if (NULL == pTarget || NULL == pSrc) {
    return TSDB_CODE_FAILED;
  }

  if (NULL == pTarget->pHead) {
    pTarget->pHead = pSrc->pHead;
  } else {
    pTarget->pTail->pNext = pSrc->pHead;
    if (NULL != pSrc->pHead) {
      pSrc->pHead->pPrev = pTarget->pTail;
    }
  }
  pTarget->pTail = pSrc->pTail;
  pTarget->length += pSrc->length;
  nodesFree(pSrc);

  return TSDB_CODE_SUCCESS;
}

int32_t nodesListStrictAppendList(SNodeList* pTarget, SNodeList* pSrc) {
  if (NULL == pSrc) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  int32_t code = nodesListAppendList(pTarget, pSrc);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(pSrc);
  }
  return code;
}

int32_t nodesListMakeStrictAppendList(SNodeList** pTarget, SNodeList* pSrc) {
  if (NULL == *pTarget) {
    int32_t code = nodesMakeList(pTarget);
    if (NULL == *pTarget) {
      return code;
    }
  }
  return nodesListStrictAppendList(*pTarget, pSrc);
}

int32_t nodesListMakePushFront(SNodeList** pList, SNode* pNode) {
  if (*pList == NULL) {
    int32_t code = nodesMakeList(pList);
    if (*pList == NULL) {
      return code;
    }
  }
  return nodesListPushFront(*pList, pNode);
}

int32_t nodesListPushFront(SNodeList* pList, SNode* pNode) {
  if (NULL == pList || NULL == pNode) {
    return TSDB_CODE_FAILED;
  }
  SListCell* p = NULL;
  int32_t    code = nodesCalloc(1, sizeof(SListCell), (void**)&p);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  p->pNode = pNode;
  if (NULL != pList->pHead) {
    pList->pHead->pPrev = p;
    p->pNext = pList->pHead;
  }
  pList->pHead = p;
  pList->pTail = pList->pTail ? pList->pTail : p;
  ++(pList->length);
  return TSDB_CODE_SUCCESS;
}

// remove current node from the list and return next node
SListCell* nodesListErase(SNodeList* pList, SListCell* pCell) {
  if (NULL == pCell->pPrev) {
    pList->pHead = pCell->pNext;
  } else {
    pCell->pPrev->pNext = pCell->pNext;
  }
  if (NULL == pCell->pNext) {
    pList->pTail = pCell->pPrev;
  } else {
    pCell->pNext->pPrev = pCell->pPrev;
  }
  SListCell* pNext = pCell->pNext;
  nodesDestroyNode(pCell->pNode);
  nodesFree(pCell);
  --(pList->length);
  return pNext;
}

void nodesListInsertList(SNodeList* pTarget, SListCell* pPos, SNodeList* pSrc) {
  if (NULL == pTarget || NULL == pPos || NULL == pSrc || NULL == pSrc->pHead) {
    return;
  }

  if (NULL == pPos->pPrev) {
    pTarget->pHead = pSrc->pHead;
  } else {
    pPos->pPrev->pNext = pSrc->pHead;
  }
  pSrc->pHead->pPrev = pPos->pPrev;
  pSrc->pTail->pNext = pPos;
  pPos->pPrev = pSrc->pTail;

  pTarget->length += pSrc->length;
  nodesFree(pSrc);
}

void nodesListInsertListAfterPos(SNodeList* pTarget, SListCell* pPos, SNodeList* pSrc) {
  if (NULL == pTarget || NULL == pPos || NULL == pSrc || NULL == pSrc->pHead) {
    return;
  }

  if (NULL == pPos->pNext) {
    pTarget->pTail = pSrc->pHead;
  } else {
    pPos->pNext->pPrev = pSrc->pHead;
  }

  pSrc->pHead->pPrev = pPos;
  pSrc->pTail->pNext = pPos->pNext;

  pPos->pNext = pSrc->pHead;

  pTarget->length += pSrc->length;
  nodesFree(pSrc);
}

SNode* nodesListGetNode(SNodeList* pList, int32_t index) {
  SNode* node;
  FOREACH(node, pList) {
    if (0 == index--) {
      return node;
    }
  }
  return NULL;
}

SListCell* nodesListGetCell(SNodeList* pList, int32_t index) {
  SNode* node;
  FOREACH(node, pList) {
    if (0 == index--) {
      return cell;
    }
  }
  return NULL;
}

void nodesDestroyList(SNodeList* pList) {
  if (NULL == pList) {
    return;
  }

  SListCell* pNext = pList->pHead;
  while (NULL != pNext) {
    pNext = nodesListErase(pList, pNext);
  }
  nodesFree(pList);
}

void nodesClearList(SNodeList* pList) {
  if (NULL == pList) {
    return;
  }

  SListCell* pNext = pList->pHead;
  while (NULL != pNext) {
    SListCell* tmp = pNext;
    pNext = pNext->pNext;
    nodesFree(tmp);
  }
  nodesFree(pList);
}

static int32_t parseTimeFromValueNode(SValueNode* pVal, void* charsetCxt, bool strict) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (IS_NUMERIC_TYPE(pVal->node.resType.type) || TSDB_DATA_TYPE_BOOL == pVal->node.resType.type) {
    if (!pVal->translate) {
      code = nodesConvertValueLiteral(pVal, pVal->node.resType, charsetCxt, false);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    int64_t value = 0;
    if (IS_UNSIGNED_NUMERIC_TYPE(pVal->node.resType.type)) {
      value = pVal->datum.u;
    } else if (IS_FLOAT_TYPE(pVal->node.resType.type)) {
      value = pVal->datum.d;
    } else if (TSDB_DATA_TYPE_BOOL == pVal->node.resType.type) {
      value = pVal->datum.b;
    } else {
      value = pVal->datum.i;
    }
    pVal->datum.i = value;
  } else if (IS_VAR_DATA_TYPE(pVal->node.resType.type) || TSDB_DATA_TYPE_TIMESTAMP == pVal->node.resType.type) {
    if (TSDB_CODE_SUCCESS ==
        taosParseTime(pVal->literal, &pVal->datum.i, strlen(pVal->literal), pVal->node.resType.precision, pVal->tz)) {
      goto _return;
    }
    char* pEnd = NULL;
    if (strict) ERRNO = 0;
    pVal->datum.i = taosStr2Int64(pVal->literal, &pEnd, 10);
    QUERY_CHECK_CONDITION(NULL != pEnd && '\0' == *pEnd, code, lino, _return, TSDB_CODE_PAR_WRONG_VALUE_TYPE);
    QUERY_CHECK_CONDITION(!strict || (pEnd != pVal->literal && ERRNO != ERANGE), code, lino, _return,
                          TSDB_CODE_PAR_WRONG_VALUE_TYPE);
  } else {
    code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
    QUERY_CHECK_CODE(code, lino, _return);
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t parseBoolFromValueNode(SValueNode* pVal) {
  if (IS_VAR_DATA_TYPE(pVal->node.resType.type) || TSDB_DATA_TYPE_BOOL == pVal->node.resType.type) {
    pVal->datum.b = (0 == strcasecmp(pVal->literal, "true"));
    return TSDB_CODE_SUCCESS;
  } else if (IS_INTEGER_TYPE(pVal->node.resType.type)) {
    pVal->datum.b = (0 != taosStr2Int64(pVal->literal, NULL, 10));
    return TSDB_CODE_SUCCESS;
  } else if (IS_FLOAT_TYPE(pVal->node.resType.type)) {
    pVal->datum.b = (0 != taosStr2Double(pVal->literal, NULL));
    return TSDB_CODE_SUCCESS;
  } else {
    return TSDB_CODE_PAR_WRONG_VALUE_TYPE;
  }
}

int32_t nodesConvertValueLiteral(SValueNode* pVal, SDataType targetDt, void* charsetCxt, bool strict) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  void*   pHexData = NULL;

  QUERY_CHECK_NULL(pVal, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pVal->literal, code, lino, _return, TSDB_CODE_PAR_WRONG_VALUE_TYPE);
  switch (targetDt.type) {
    case TSDB_DATA_TYPE_BOOL:
      if (TSDB_CODE_SUCCESS != parseBoolFromValueNode(pVal)) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(bool*)&pVal->typeData = pVal->datum.b;
      break;
    case TSDB_DATA_TYPE_TINYINT: {
      code = toInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.i);
      if (strict && (TSDB_CODE_SUCCESS != code || !IS_VALID_TINYINT(pVal->datum.i))) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(int8_t*)&pVal->typeData = pVal->datum.i;
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      code = toInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.i);
      if (strict && (TSDB_CODE_SUCCESS != code || !IS_VALID_SMALLINT(pVal->datum.i))) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(int16_t*)&pVal->typeData = pVal->datum.i;
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      code = toInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.i);
      if (strict && (TSDB_CODE_SUCCESS != code || !IS_VALID_INT(pVal->datum.i))) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(int32_t*)&pVal->typeData = pVal->datum.i;
      break;
    }
    case TSDB_DATA_TYPE_BIGINT: {
      code = toInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.i);
      if (strict && TSDB_CODE_SUCCESS != code) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(int64_t*)&pVal->typeData = pVal->datum.i;
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      code = toUInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.u);
      if (strict && (TSDB_CODE_SUCCESS != code || pVal->datum.u > UINT8_MAX)) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(uint8_t*)&pVal->typeData = pVal->datum.u;
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      code = toUInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.u);
      if (strict && (TSDB_CODE_SUCCESS != code || pVal->datum.u > UINT16_MAX)) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(uint16_t*)&pVal->typeData = pVal->datum.u;
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      code = toUInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.u);
      if (strict && (TSDB_CODE_SUCCESS != code || pVal->datum.u > UINT32_MAX)) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(uint32_t*)&pVal->typeData = pVal->datum.u;
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      code = toUInteger(pVal->literal, strlen(pVal->literal), 10, &pVal->datum.u);
      if (strict && TSDB_CODE_SUCCESS != code) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(uint64_t*)&pVal->typeData = pVal->datum.u;
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      pVal->datum.d = taosStr2Double(pVal->literal, NULL);
      if (strict && !IS_VALID_FLOAT(pVal->datum.d)) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(float*)&pVal->typeData = pVal->datum.d;
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      pVal->datum.d = taosStr2Double(pVal->literal, NULL);
      if (strict && (((pVal->datum.d == HUGE_VAL || pVal->datum.d == -HUGE_VAL) && ERRNO == ERANGE) ||
                     isinf(pVal->datum.d) || isnan(pVal->datum.d))) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(double*)&pVal->typeData = pVal->datum.d;
      break;
    }
    case TSDB_DATA_TYPE_VARBINARY: {
      if (pVal->node.resType.type != TSDB_DATA_TYPE_BINARY) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }

      void*    data = NULL;
      uint32_t size = 0;
      uint32_t vlen = strlen(pVal->literal);
      bool     isHexChar = isHex(pVal->literal, vlen);
      if (isHexChar) {
        if (!isValidateHex(pVal->literal, vlen)) {
          code = TSDB_CODE_PAR_INVALID_VARBINARY;
          QUERY_CHECK_CODE(code, lino, _return);
        }
        code = taosHex2Ascii(pVal->literal, vlen, &pHexData, &size);
        QUERY_CHECK_CONDITION(code >= 0, code, lino, _return, TSDB_CODE_OUT_OF_MEMORY);
        data = pHexData;
      } else {
        size = vlen;
        data = pVal->literal;
      }

      if (size + VARSTR_HEADER_SIZE > targetDt.bytes) {
        code = TSDB_CODE_PAR_VALUE_TOO_LONG;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      pVal->datum.p = taosMemoryCalloc(1, size + VARSTR_HEADER_SIZE);
      QUERY_CHECK_NULL(pVal->datum.p, code, lino, _return, terrno);
      varDataSetLen(pVal->datum.p, size);
      memcpy(varDataVal(pVal->datum.p), data, size);
      break;
    }
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_GEOMETRY: {
      int32_t vlen = IS_VAR_DATA_TYPE(pVal->node.resType.type) ? pVal->node.resType.bytes : strlen(pVal->literal);
      if (strict && (vlen > targetDt.bytes - VARSTR_HEADER_SIZE)) {
        code = TSDB_CODE_PAR_VALUE_TOO_LONG;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      int32_t len = TMIN(targetDt.bytes - VARSTR_HEADER_SIZE, vlen);
      pVal->datum.p = taosMemoryCalloc(1, len + VARSTR_HEADER_SIZE + 1);
      QUERY_CHECK_NULL(pVal->datum.p, code, lino, _return, terrno);
      varDataSetLen(pVal->datum.p, len);
      tstrncpy(varDataVal(pVal->datum.p), pVal->literal, len + 1);
      break;
    }
    case TSDB_DATA_TYPE_TIMESTAMP: {
      if (TSDB_CODE_SUCCESS != parseTimeFromValueNode(pVal, charsetCxt, strict)) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(int64_t*)&pVal->typeData = pVal->datum.i;
      break;
    }
    case TSDB_DATA_TYPE_NCHAR: {
      pVal->datum.p = taosMemoryCalloc(1, targetDt.bytes + 1);
      QUERY_CHECK_NULL(pVal->datum.p, code, lino, _return, terrno);

      int32_t len = 0;
      if (!taosMbsToUcs4(pVal->literal, strlen(pVal->literal), (TdUcs4*)varDataVal(pVal->datum.p),
                         targetDt.bytes - VARSTR_HEADER_SIZE, &len, charsetCxt)) {
        taosMemoryFreeClear(pVal->datum.p);
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      varDataSetLen(pVal->datum.p, len);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL64: {
      uint8_t   precision = targetDt.precision;
      uint8_t   scale = (uint8_t)targetDt.scale;
      Decimal64 dec = {0};
      int32_t   rc = decimal64FromStr(pVal->literal, strlen(pVal->literal), precision, scale, &dec);
      if (TSDB_CODE_SUCCESS != rc) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      *(int64_t*)&pVal->typeData = DECIMAL64_GET_VALUE(&dec);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL: {
      uint8_t    precision = targetDt.precision;
      uint8_t    scale = (uint8_t)targetDt.scale;
      Decimal128 dec = {0};
      int32_t    rc = decimal128FromStr(pVal->literal, strlen(pVal->literal), precision, scale, &dec);
      if (TSDB_CODE_SUCCESS != rc) {
        code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      pVal->datum.p = taosMemoryCalloc(1, sizeof(Decimal128));
      QUERY_CHECK_NULL(pVal->datum.p, code, lino, _return, terrno);
      memcpy(pVal->datum.p, &dec, sizeof(Decimal128));
      break;
    }
    case TSDB_DATA_TYPE_BLOB:
      code = TSDB_CODE_PAR_WRONG_VALUE_TYPE;
      QUERY_CHECK_CODE(code, lino, _return);
    default:
      break;
  }
  code = TSDB_CODE_SUCCESS;
_return:
  taosMemoryFree(pHexData);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

typedef struct SExternalFilterColState {
  bool          seen;
  EOperatorType opType;
} SExternalFilterColState;

typedef struct SExternalFilterCxt {
  EExtSourceType           sourceType;
  const SExtTableMeta*     pExtMeta;
  SExternalFilterColState* pColStates;
  timezone_t               timezone;
  void*                    charsetCxt;
  char*                    pMsg;
  int32_t                  msgLen;
  bool                     storedFilter;
  const SExternalBindingContext* pBinding;
  int32_t                  code;
} SExternalFilterCxt;

static int32_t externalFilterError(SExternalFilterCxt* pCxt, int32_t code, const char* pFormat, ...) {
  if (NULL != pCxt->pMsg && pCxt->msgLen > 0) {
    va_list args;
    va_start(args, pFormat);
    (void)vsnprintf(pCxt->pMsg, pCxt->msgLen, pFormat, args);
    va_end(args);
  }
  return code;
}

static bool isExternalFilterOperator(EOperatorType opType) {
  return OP_TYPE_EQUAL == opType || OP_TYPE_NOT_EQUAL == opType || OP_TYPE_GREATER_THAN == opType ||
         OP_TYPE_GREATER_EQUAL == opType || OP_TYPE_LOWER_THAN == opType || OP_TYPE_LOWER_EQUAL == opType;
}

static bool isExternalFilterLiteral(const SValueNode* pValue) {
  // VALUE_FLAG_STORED_TS_TEXT is set by the executor's literal restore and
  // says nothing about the value itself: the node is still a plain string
  // literal, so the stored-filter revalidation must accept it.
  if (NULL == pValue || NULL == pValue->literal || pValue->isNull || pValue->placeholderNo > 0 ||
      0 != (pValue->flag & ~VALUE_FLAG_STORED_TS_TEXT)) {
    return false;
  }

  int8_t type = pValue->node.resType.type;
  return IS_NUMERIC_TYPE(type) || TSDB_DATA_TYPE_BOOL == type || TSDB_DATA_TYPE_BINARY == type ||
         TSDB_DATA_TYPE_VARCHAR == type || TSDB_DATA_TYPE_NCHAR == type;
}

static bool isExternalFilterStringLiteral(const SValueNode* pValue) {
  int8_t type = pValue->node.resType.type;
  return TSDB_DATA_TYPE_BINARY == type || TSDB_DATA_TYPE_VARCHAR == type || TSDB_DATA_TYPE_NCHAR == type;
}

static int32_t findExternalFilterColumn(EExtSourceType sourceType, const SExtTableMeta* pExtMeta, const char* colName) {
  // The per-dialect rule (MySQL / SQL Server fold case; PostgreSQL, InfluxDB
  // and Oracle compare literally) is shared with the parser-side contract
  // externalColumnNamesEqual() through extColumnNameEqual().  TDengine applies
  // its identifier grammar before the reference reaches here, so an Oracle
  // name must match the resolved spelling exactly (DS 5.3.6 R1).
  //
  // extFindColumnIndex() also owns the exact-before-folded order: Oracle keeps
  // a quoted "Device" apart from a folded DEVICE, and TDengine has already
  // applied its identifier grammar by the time the reference gets here, so a
  // case-insensitive pass would map both spellings onto DEVICE and turn a
  // filter that pins both columns into a duplicate-column error (DS 5.3.6 R1).
  return extFindColumnIndex(sourceType, pExtMeta, colName);
}

typedef struct SExternalFilterLiteralCxt {
  bool    forDdl;
  int32_t code;
} SExternalFilterLiteralCxt;

static EDealRes restoreExternalFilterLiteral(SNode** ppNode, void* pContext) {
  if (QUERY_NODE_VALUE != nodeType(*ppNode)) {
    return DEAL_RES_CONTINUE;
  }

  SExternalFilterLiteralCxt* pCxt = pContext;
  SValueNode*                pValue = (SValueNode*)*ppNode;
  if (!pCxt->forDdl && TSDB_DATA_TYPE_TIMESTAMP != pValue->node.resType.type) {
    return DEAL_RES_CONTINUE;
  }

  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SValueNode* pLiteral = NULL;
  char*       literal = pValue->literal;
  // A stored timestamp keeps its wall-clock text; remember the declared
  // precision so the Oracle renderer can emit an ANSI TIMESTAMP literal.
  const int8_t storedTsPrecision = pValue->node.resType.precision;
  // The JSON decoder omits the literal for an empty string.
  if (NULL == literal && pValue->translate && IS_VAR_DATA_TYPE(pValue->node.resType.type) && NULL != pValue->datum.p &&
      0 == varDataLen(pValue->datum.p)) {
    literal = "";
  }
  QUERY_CHECK_NULL(literal, code, lino, _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  // Stored date/time strings belong to the remote column, not the DDL or query session timezone.
  // SHOW CREATE also restores other literals for replay through DDL type conversion.
  code = nodesMakeValueNodeFromString(literal, &pLiteral);
  QUERY_CHECK_CODE(code, lino, _return);
  if (!pCxt->forDdl && TSDB_DATA_TYPE_TIMESTAMP == pValue->node.resType.type) {
    pLiteral->flag |= VALUE_FLAG_STORED_TS_TEXT;
    pLiteral->node.resType.precision = storedTsPrecision;
  }
  nodesDestroyNode(*ppNode);
  *ppNode = (SNode*)pLiteral;

_return:
  pCxt->code = code;
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return TSDB_CODE_SUCCESS == code ? DEAL_RES_CONTINUE : DEAL_RES_ERROR;
}

int32_t nodesRestoreExternalFilterLiterals(SNode** ppFilterCond, bool forDdl) {
  SExternalFilterLiteralCxt cxt = {.forDdl = forDdl, .code = TSDB_CODE_SUCCESS};
  nodesRewriteExpr(ppFilterCond, restoreExternalFilterLiteral, &cxt);
  return cxt.code;
}

static int32_t resetStoredExternalFilterValue(SExternalFilterCxt* pCxt, SValueNode* pValue) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  QUERY_CHECK_NULL(pValue, code, lino, _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  QUERY_CHECK_CONDITION(!pValue->isNull && pValue->placeholderNo <= 0 &&
                            (pValue->flag & ~VALUE_FLAG_STORED_TS_TEXT) == 0,
                        code, lino, _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  // The node JSON decoder omits literal when LiteralSize is zero.
  if (NULL == pValue->literal && pValue->translate && IS_VAR_DATA_TYPE(pValue->node.resType.type) &&
      NULL != pValue->datum.p && 0 == varDataLen(pValue->datum.p)) {
    pValue->literal = taosStrdup("");
    QUERY_CHECK_NULL(pValue->literal, code, lino, _return, terrno);
  }
  QUERY_CHECK_NULL(pValue->literal, code, lino, _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);

  int8_t oldType = pValue->node.resType.type;
  if (IS_VAR_DATA_TYPE(oldType) || TSDB_DATA_TYPE_DECIMAL == oldType) {
    taosMemoryFreeClear(pValue->datum.p);
  }
  memset(&pValue->datum, 0, sizeof(pValue->datum));
  pValue->typeData = 0;
  pValue->unit = 0;
  pValue->node.resType = (SDataType){
      .type = TSDB_DATA_TYPE_BINARY,
      .bytes = (int32_t)strlen(pValue->literal),
  };
  pValue->translate = false;
  pValue->tz = pCxt->timezone;
  pValue->charsetCxt = pCxt->charsetCxt;

_return:
  if (TSDB_CODE_SUCCESS != code) {
    externalFilterError(pCxt, code, "saved external column filter contains an invalid literal");
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t validateExternalFilterOperator(SExternalFilterCxt* pCxt, SOperatorNode* pOp) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (!isExternalFilterOperator(pOp->opType) || NULL == pOp->pLeft || NULL == pOp->pRight ||
      QUERY_NODE_COLUMN != nodeType(pOp->pLeft) || QUERY_NODE_VALUE != nodeType(pOp->pRight)) {
    code = externalFilterError(
        pCxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER,
        "external column filter must compare an unqualified column with a literal using =, !=, <, <=, > or >=");
    QUERY_CHECK_CODE(code, lino, _return);
  }

  SColumnNode* pColumn = (SColumnNode*)pOp->pLeft;
  if ('\0' != pColumn->dbName[0] || '\0' != pColumn->tableName[0] || '\0' != pColumn->tableAlias[0]) {
    code = externalFilterError(pCxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER,
                               "external column filter column '%s' must be unqualified", pColumn->colName);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  int32_t colIdx = findExternalFilterColumn(pCxt->sourceType, pCxt->pExtMeta, pColumn->colName);
  if (colIdx < 0) {
    code = externalFilterError(pCxt, TSDB_CODE_EXT_COLUMN_NOT_EXIST, "filter column '%s' not found in external table",
                               pColumn->colName);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (pCxt->pColStates[colIdx].seen) {
    code = externalFilterError(pCxt, TSDB_CODE_VTABLE_DUPLICATE_EXT_FILTER_COLUMN,
                               "external column filter contains duplicate column '%s'", pColumn->colName);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  SValueNode* pValue = (SValueNode*)pOp->pRight;
  if (pCxt->storedFilter || pValue->translate) {
    code = resetStoredExternalFilterValue(pCxt, pValue);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (!isExternalFilterLiteral(pValue)) {
    code = externalFilterError(pCxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER,
                               "external column filter value for '%s' must be a number, string or boolean literal",
                               pColumn->colName);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  // SQL Server character ordering is collation-driven (case/accent/trailing
  // space rules) and a supplementary-plane literal cannot travel through the
  // ODBC SQL path.  Neither rejects the DDL: the planner keeps every predicate
  // the dialect cannot render exactly in the local FederatedScan filter
  // (fqSplitStoredFilterForLocal), so the declared filter still returns
  // TDengine-equivalent rows without a silent result difference.  DDL
  // validation therefore checks only the expression shape and the value type
  // (SQL Server DS 5.3.11, judged items 13 and 14).

  const SExtColumnDef* pExtCol = &pCxt->pExtMeta->pCols[colIdx];
  SDataType            mappedType = {0};
  code = extTypeNameToTDengineType(pCxt->sourceType, pExtCol->extTypeName, pExtCol->extCharsetName, &mappedType);
  QUERY_CHECK_CODE(code, lino, _return);
  if (TSDB_DATA_TYPE_TIMESTAMP == mappedType.type && !isExternalFilterStringLiteral(pValue)) {
    code = externalFilterError(pCxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER,
                               "timestamp filter value for '%s' must be a string literal", pColumn->colName);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (IS_NUMERIC_TYPE(mappedType.type)) {
    double value = 0;
    if ('\0' == pValue->literal[0] ||
        (IS_FLOAT_TYPE(mappedType.type) &&
         TSDB_CODE_SUCCESS != toDoubleEx(pValue->literal, strlen(pValue->literal), 0, &value))) {
      code = externalFilterError(pCxt, TSDB_CODE_PAR_WRONG_VALUE_TYPE, "invalid numeric filter value for column '%s'",
                                 pColumn->colName);
      QUERY_CHECK_CODE(code, lino, _return);
    }
  } else if (TSDB_DATA_TYPE_BOOL == mappedType.type &&
             (isExternalFilterStringLiteral(pValue) || TSDB_DATA_TYPE_BOOL == pValue->node.resType.type) &&
             0 != strcasecmp(pValue->literal, "true") && 0 != strcasecmp(pValue->literal, "false")) {
    code = externalFilterError(pCxt, TSDB_CODE_PAR_WRONG_VALUE_TYPE, "invalid boolean filter value for column '%s'",
                               pColumn->colName);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  SDataType valueType = mappedType;
  if (TSDB_DATA_TYPE_BINARY == valueType.type) {
    valueType.type = TSDB_DATA_TYPE_VARCHAR;
  }
  pValue->node.resType.precision = valueType.precision;
  pValue->tz = pCxt->timezone;
  pValue->charsetCxt = pCxt->charsetCxt;
  code = nodesConvertValueLiteral(pValue, valueType, pCxt->charsetCxt, true);
  // Keep ownership consistent with the converted datum, including on conversion failure.
  pValue->node.resType = valueType;
  pValue->translate = true;
  if (TSDB_CODE_SUCCESS != code) {
    externalFilterError(pCxt, code, "invalid external column filter value '%s' for column '%s': %s", pValue->literal,
                        pColumn->colName, tstrerror(code));
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (IS_VAR_DATA_TYPE(valueType.type)) {
    // A value carries its actual payload size, not the remote column capacity.
    pValue->node.resType.bytes = varDataTLen(pValue->datum.p);
  } else if (TSDB_DATA_TYPE_BOOL == valueType.type) {
    // Revalidation reads the literal again; retain the converted boolean value.
    char* pLiteral = taosStrdup(pValue->datum.b ? "true" : "false");
    QUERY_CHECK_NULL(pLiteral, code, lino, _return, terrno);
    taosMemoryFree(pValue->literal);
    pValue->literal = pLiteral;
  }

  tstrncpy(pColumn->colName, pExtCol->colName, sizeof(pColumn->colName));
  pColumn->colType = COLUMN_TYPE_COLUMN;
  pColumn->node.resType = mappedType;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  pCxt->pColStates[colIdx].seen = true;
  pCxt->pColStates[colIdx].opType = pOp->opType;

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static EDealRes validateExternalFilterWalker(SNode* pNode, void* pContext) {
  SExternalFilterCxt* pCxt = pContext;
  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_CONDITION: {
      SLogicConditionNode* pLogic = (SLogicConditionNode*)pNode;
      if (LOGIC_COND_TYPE_AND == pLogic->condType && NULL != pLogic->pParameterList &&
          LIST_LENGTH(pLogic->pParameterList) >= 2) {
        pLogic->node.resType.type = TSDB_DATA_TYPE_BOOL;
        pLogic->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
        return DEAL_RES_CONTINUE;
      }
      pCxt->code = externalFilterError(pCxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER,
                                       "external column filter only supports comparison expressions joined by AND");
      return DEAL_RES_ERROR;
    }
    case QUERY_NODE_OPERATOR:
      pCxt->code = validateExternalFilterOperator(pCxt, (SOperatorNode*)pNode);
      return TSDB_CODE_SUCCESS == pCxt->code ? DEAL_RES_IGNORE_CHILD : DEAL_RES_ERROR;
    default:
      pCxt->code = externalFilterError(pCxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER,
                                       "external column filter must contain only comparison expressions");
      return DEAL_RES_ERROR;
  }
}

static int32_t validateExternalFilterBinding(SExternalFilterCxt* pCxt, SNode* pFilterCond,
                                             int32_t* pTsPrimaryKeyIndex) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  bool                 hasRemotePrimaryKey = false;
  int32_t              tsPrimaryKeyCount = 0;
  int32_t              tsPrimaryKeyIndex = -1;
  const SExtTableMeta* pExtMeta = pCxt->pExtMeta;

  QUERY_CHECK_NULL(pTsPrimaryKeyIndex, code, lino, _return, TSDB_CODE_INVALID_PARA);
  *pTsPrimaryKeyIndex = -1;
  QUERY_CHECK_NULL(pExtMeta, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pExtMeta->pCols, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_CONDITION(pExtMeta->numOfCols > 0, code, lino, _return, TSDB_CODE_INVALID_PARA);

  bool explicitTime = NULL != pCxt->pBinding &&
                      VTABLE_BINDING_REFERENCE == pCxt->pBinding->bindingKind;
  if (EXT_SOURCE_MYSQL != pCxt->sourceType && EXT_SOURCE_POSTGRESQL != pCxt->sourceType &&
      EXT_SOURCE_SQLSERVER != pCxt->sourceType && EXT_SOURCE_ORACLE != pCxt->sourceType) {
    // Non-relational sources (InfluxDB) have no remote primary key, so a
    // declared filter cannot be bound; SQL Server and Oracle are relational
    // and follow the same primary-key coverage rules as MySQL / PostgreSQL.
    if (NULL != pFilterCond || explicitTime) {
      code =
          externalFilterError(pCxt, TSDB_CODE_VTABLE_EXT_FILTER_NOT_SUPPORTED,
                              "external column filters are supported only for direct MySQL, PostgreSQL, SQL Server or Oracle references");
      QUERY_CHECK_CODE(code, lino, _return);
    }
    // Connector metadata may expose multiple keys before normalization.
    for (int32_t i = 0; i < pExtMeta->numOfCols; ++i) {
      const SExtColumnDef* col = &pExtMeta->pCols[i];
      if (col->isTag || (!col->isPrimaryKey && !col->isRemotePrimaryKey)) {
        continue;
      }
      SDataType type = {0};
      code = extTypeNameToTDengineType(pCxt->sourceType, col->extTypeName,
                                       col->extCharsetName, &type);
      if (code == TSDB_CODE_EXT_TYPE_NOT_MAPPABLE) continue;
      QUERY_CHECK_CODE(code, lino, _return);
      if (IS_TIMESTAMP_TYPE(type.type)) {
        *pTsPrimaryKeyIndex = i;
        break;
      }
    }
    if (*pTsPrimaryKeyIndex < 0) {
      code = externalFilterError(pCxt, TSDB_CODE_EXT_NO_TS_PRIMARY_KEY,
                                 "external table has no timestamp primary key");
    }
    goto _return;
  }

  if (!explicitTime && EXT_OBJECT_VIEW == pExtMeta->objectKind) {
    code = externalFilterError(pCxt, TSDB_CODE_EXT_NO_TS_PRIMARY_KEY,
                               "direct virtual column references require a source table");
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (explicitTime) {
    QUERY_CHECK_CONDITION(NULL != pCxt->pBinding->timeColumn &&
                              '\0' != pCxt->pBinding->timeColumn[0],
                          code, lino, _return, TSDB_CODE_INVALID_PARA);
    tsPrimaryKeyIndex = extFindColumnIndex(pCxt->sourceType, pExtMeta,
                                         pCxt->pBinding->timeColumn);
    if (tsPrimaryKeyIndex < 0) {
      code = externalFilterError(pCxt, TSDB_CODE_EXT_COLUMN_NOT_EXIST,
                                 "reference time column '%s' does not exist",
                                 pCxt->pBinding->timeColumn);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    const SExtColumnDef* pTime = &pExtMeta->pCols[tsPrimaryKeyIndex];
    SDataType mappedType = {0};
    code = extTypeNameToTDengineType(pCxt->sourceType, pTime->extTypeName,
                                     pTime->extCharsetName, &mappedType);
    QUERY_CHECK_CODE(code, lino, _return);
    if (TSDB_DATA_TYPE_TIMESTAMP != mappedType.type) {
      code = externalFilterError(pCxt, TSDB_CODE_EXT_TYPE_NOT_MAPPABLE,
                                 "reference time column '%s' must map to TIMESTAMP",
                                 pTime->colName);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    hasRemotePrimaryKey = true;
    tsPrimaryKeyCount = 1;
  }

  for (int32_t i = 0; !explicitTime && i < pExtMeta->numOfCols; ++i) {
    const SExtColumnDef* pCol = &pExtMeta->pCols[i];
    if (!pCol->isRemotePrimaryKey) {
      continue;
    }
    hasRemotePrimaryKey = true;

    SDataType mappedType = {0};
    code = extTypeNameToTDengineType(pCxt->sourceType, pCol->extTypeName, pCol->extCharsetName, &mappedType);
    QUERY_CHECK_CODE(code, lino, _return);
    if (TSDB_DATA_TYPE_TIMESTAMP == mappedType.type) {
      ++tsPrimaryKeyCount;
      tsPrimaryKeyIndex = i;
    }
  }

  if (!hasRemotePrimaryKey) {
    code = externalFilterError(pCxt, TSDB_CODE_EXT_NO_TS_PRIMARY_KEY, "external table has no primary key");
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (1 != tsPrimaryKeyCount) {
    code = externalFilterError(pCxt, TSDB_CODE_EXT_NO_TS_PRIMARY_KEY,
                               "external table primary key must contain exactly one timestamp column");
    QUERY_CHECK_CODE(code, lino, _return);
  }

  pCxt->pColStates = taosMemoryCalloc(pExtMeta->numOfCols, sizeof(SExternalFilterColState));
  QUERY_CHECK_NULL(pCxt->pColStates, code, lino, _return, terrno);
  if (NULL != pFilterCond) {
    nodesWalkExpr(pFilterCond, validateExternalFilterWalker, pCxt);
    code = pCxt->code;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  for (int32_t i = 0; !explicitTime && i < pExtMeta->numOfCols; ++i) {
    if (!pExtMeta->pCols[i].isRemotePrimaryKey || i == tsPrimaryKeyIndex) {
      continue;
    }
    if (!pCxt->pColStates[i].seen) {
      code = externalFilterError(pCxt, TSDB_CODE_VTABLE_INCOMPLETE_EXT_PK_FILTER,
                                 "external column filter does not cover primary key column '%s'",
                                 pExtMeta->pCols[i].colName);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    if (OP_TYPE_EQUAL != pCxt->pColStates[i].opType) {
      code =
          externalFilterError(pCxt, TSDB_CODE_VTABLE_INCOMPLETE_EXT_PK_FILTER,
                              "primary key filter column '%s' must use = with a literal", pExtMeta->pCols[i].colName);
      QUERY_CHECK_CODE(code, lino, _return);
    }
  }
  *pTsPrimaryKeyIndex = tsPrimaryKeyIndex;

_return:
  taosMemoryFreeClear(pCxt->pColStates);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t nodesValidateExternalFilterEx(EExtSourceType sourceType, const SExtTableMeta* pExtMeta, SNode* pFilterCond,
                                    timezone_t timezone, void* charsetCxt, char* pMsg, int32_t msgLen,
                                    int32_t* pTsPrimaryKeyIndex, const SExternalBindingContext* pBinding) {
  SExternalFilterCxt cxt = {
      .pBinding = pBinding,
      .sourceType = sourceType,
      .pExtMeta = pExtMeta,
      .timezone = timezone,
      .charsetCxt = charsetCxt,
      .pMsg = pMsg,
      .msgLen = msgLen,
  };
  return validateExternalFilterBinding(&cxt, pFilterCond, pTsPrimaryKeyIndex);
}

int32_t nodesValidateExternalFilterCurrentMetaEx(EExtSourceType sourceType, const SExtTableMeta* pExtMeta,
                                               const char* pFilterCondJson, int32_t filterCondLen, timezone_t timezone,
                                               void* charsetCxt, char* pMsg, int32_t msgLen,
                                               int32_t* pTsPrimaryKeyIndex, const SExternalBindingContext* pBinding) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SNode*             pFilterCond = NULL;
  SExternalFilterCxt cxt = {
      .pBinding = pBinding,
      .sourceType = sourceType,
      .pExtMeta = pExtMeta,
      .timezone = timezone,
      .charsetCxt = charsetCxt,
      .pMsg = pMsg,
      .msgLen = msgLen,
      .storedFilter = true,
  };

  QUERY_CHECK_NULL(pTsPrimaryKeyIndex, code, lino, _return, TSDB_CODE_INVALID_PARA);
  *pTsPrimaryKeyIndex = -1;
  if (filterCondLen < 0 ||
      (filterCondLen > 0 &&
       (NULL == pFilterCondJson || strnlen(pFilterCondJson, (size_t)filterCondLen + 1) != filterCondLen))) {
    code = externalFilterError(&cxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER, "saved external column filter is invalid");
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (filterCondLen > 0) {
    code = nodesStringToNode(pFilterCondJson, &pFilterCond);
    if (TSDB_CODE_SUCCESS != code && TSDB_CODE_OUT_OF_MEMORY != code) {
      code = externalFilterError(&cxt, TSDB_CODE_VTABLE_INVALID_EXT_FILTER,
                                 "saved external column filter cannot be decoded: %s", tstrerror(code));
    }
    QUERY_CHECK_CODE(code, lino, _return);
    QUERY_CHECK_NULL(pFilterCond, code, lino, _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  }
  code = validateExternalFilterBinding(&cxt, pFilterCond, pTsPrimaryKeyIndex);
  switch (code) {
    case TSDB_CODE_EXT_COLUMN_NOT_EXIST:
    case TSDB_CODE_EXT_TYPE_NOT_MAPPABLE:
    case TSDB_CODE_EXT_NO_TS_PRIMARY_KEY:
    case TSDB_CODE_PAR_WRONG_VALUE_TYPE:
    case TSDB_CODE_PAR_VALUE_TOO_LONG:
    case TSDB_CODE_PAR_INVALID_VARBINARY:
      code = TSDB_CODE_EXT_SCHEMA_CHANGED;
      break;
    default:
      break;
  }
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  nodesDestroyNode(pFilterCond);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t nodesValidateExternalFilter(EExtSourceType sourceType, const SExtTableMeta* pExtMeta,
                                    SNode* pFilterCond, timezone_t timezone, void* charsetCxt,
                                    char* pMsg, int32_t msgLen, int32_t* pTsPrimaryKeyIndex) {
  return nodesValidateExternalFilterEx(sourceType, pExtMeta, pFilterCond, timezone,
                                      charsetCxt, pMsg, msgLen, pTsPrimaryKeyIndex, NULL);
}

int32_t nodesValidateExternalFilterCurrentMeta(EExtSourceType sourceType, const SExtTableMeta* pExtMeta,
                                               const char* pFilterCondJson, int32_t filterCondLen,
                                               timezone_t timezone, void* charsetCxt, char* pMsg,
                                               int32_t msgLen, int32_t* pTsPrimaryKeyIndex) {
  return nodesValidateExternalFilterCurrentMetaEx(sourceType, pExtMeta, pFilterCondJson,
                                                 filterCondLen, timezone, charsetCxt, pMsg,
                                                 msgLen, pTsPrimaryKeyIndex, NULL);
}

void* nodesGetValueFromNode(SValueNode* pNode) {
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
    case TSDB_DATA_TYPE_DECIMAL64:
      return (void*)&pNode->typeData;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
    case TSDB_DATA_TYPE_JSON:
    case TSDB_DATA_TYPE_GEOMETRY:
    case TSDB_DATA_TYPE_DECIMAL:
      return (void*)pNode->datum.p;
    default:
      break;
  }

  return NULL;
}

int32_t nodesSetValueNodeValue(SValueNode* pNode, void* value) {
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      break;
    case TSDB_DATA_TYPE_BOOL:
      pNode->datum.b = *(bool*)value;
      *(bool*)&pNode->typeData = pNode->datum.b;
      break;
    case TSDB_DATA_TYPE_TINYINT:
      pNode->datum.i = *(int8_t*)value;
      *(int8_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      pNode->datum.i = *(int16_t*)value;
      *(int16_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_INT:
      pNode->datum.i = *(int32_t*)value;
      *(int32_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_BIGINT:
      pNode->datum.i = *(int64_t*)value;
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_TIMESTAMP:
      pNode->datum.i = *(int64_t*)value;
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      pNode->datum.u = *(int8_t*)value;
      *(int8_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      pNode->datum.u = *(int16_t*)value;
      *(int16_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UINT:
      pNode->datum.u = *(int32_t*)value;
      *(int32_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      pNode->datum.u = *(uint64_t*)value;
      *(uint64_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      pNode->datum.d = *(float*)value;
      *(float*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      pNode->datum.d = *(double*)value;
      *(double*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_JSON:
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
    case TSDB_DATA_TYPE_GEOMETRY:
      pNode->datum.p = (char*)value;
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
      pNode->datum.i = *(int64_t*)value;
      pNode->typeData = *(int64_t*)value;
      break;
    case TSDB_DATA_TYPE_DECIMAL:
      pNode->datum.p = (char*)value;
      break;
    default:
      return TSDB_CODE_APP_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t nodesSetValueNodeValueExt(SValueNode* pNode, void* value, bool* needFree) {
  *needFree = true;

  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      break;
    case TSDB_DATA_TYPE_BOOL:
      pNode->datum.b = *(bool*)value;
      *(bool*)&pNode->typeData = pNode->datum.b;
      break;
    case TSDB_DATA_TYPE_TINYINT:
      pNode->datum.i = *(int8_t*)value;
      *(int8_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      pNode->datum.i = *(int16_t*)value;
      *(int16_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_INT:
      pNode->datum.i = *(int32_t*)value;
      *(int32_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_BIGINT:
      pNode->datum.i = *(int64_t*)value;
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_TIMESTAMP:
      pNode->datum.i = *(int64_t*)value;
      *(int64_t*)&pNode->typeData = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      pNode->datum.u = *(int8_t*)value;
      *(int8_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      pNode->datum.u = *(int16_t*)value;
      *(int16_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UINT:
      pNode->datum.u = *(int32_t*)value;
      *(int32_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      pNode->datum.u = *(uint64_t*)value;
      *(uint64_t*)&pNode->typeData = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      pNode->datum.d = *(float*)value;
      *(float*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      pNode->datum.d = *(double*)value;
      *(double*)&pNode->typeData = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_JSON:
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
    case TSDB_DATA_TYPE_GEOMETRY:
      pNode->datum.p = (char*)value;
      *needFree = false;
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
      pNode->datum.i = *(int64_t*)value;
      pNode->typeData = *(int64_t*)value;
      break;
    case TSDB_DATA_TYPE_DECIMAL:
      pNode->datum.p = (char*)value;
      *needFree = false;
      break;
    default:
      return TSDB_CODE_APP_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

static char* nodesBinaryDatumToSql(const SValueNode* pNode) {
  int8_t type = pNode->node.resType.type;
  bool blob = IS_STR_DATA_BLOB(type);
  int32_t header = blob ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
  int32_t capacity = pNode->node.resType.bytes;
  int32_t limit = blob ? TSDB_MAX_BLOB_LEN : TSDB_MAX_BINARY_LEN;
  if (pNode->datum.p == NULL || capacity < header || capacity > limit || IS_VAL_UNSET(pNode->flag)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  uint32_t len = blob ? blobDataLen(pNode->datum.p) : varDataLen(pNode->datum.p);
  if (len > (uint32_t)(capacity - header) || (type == TSDB_DATA_TYPE_NCHAR && len % TSDB_NCHAR_SIZE != 0)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  const unsigned char* data = (const unsigned char*)(blob ? blobDataVal(pNode->datum.p)
                                                          : varDataVal(pNode->datum.p));
  char* converted = NULL;
  if (type == TSDB_DATA_TYPE_NCHAR) {
    converted = taosMemoryCalloc(1, (size_t)len + 1);
    if (converted == NULL) return NULL;
    int32_t convertedLen = taosUcs4ToMbs((TdUcs4*)data, len, converted, pNode->charsetCxt);
    if (convertedLen < 0) {
      taosMemoryFree(converted);
      return NULL;
    }
    data = (const unsigned char*)converted;
    len = convertedLen;
  }

  const char* prefix = type == TSDB_DATA_TYPE_VARBINARY ? "X'" : "CAST(X'";
  char suffix[64] = "'";
  if (type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_NCHAR) {
    int32_t width = capacity - header;
    if (type == TSDB_DATA_TYPE_NCHAR) width /= TSDB_NCHAR_SIZE;
    (void)snprintf(suffix, sizeof(suffix), "' AS %s(%d))",
                   type == TSDB_DATA_TYPE_NCHAR ? "NCHAR" : "VARCHAR", TMAX(width, 1));
  } else if (blob) {
    (void)snprintf(suffix, sizeof(suffix), "' AS %s)",
                   type == TSDB_DATA_TYPE_BLOB ? "BLOB" : "MEDIUMBLOB");
  }

  size_t prefixLen = strlen(prefix);
  size_t suffixLen = strlen(suffix);
  size_t size = prefixLen + (size_t)len * 2 + suffixLen + 1;
  char* result = taosMemoryMalloc(size);
  if (result != NULL) {
    memcpy(result, prefix, prefixLen);
    int32_t code = taosHexEncode(data, result + prefixLen, len, len * 2 + 1);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(result);
      result = NULL;
      terrno = code;
    } else {
      memcpy(result + prefixLen + (size_t)len * 2, suffix, suffixLen + 1);
    }
  }
  taosMemoryFree(converted);
  return result;
}

char* nodesGetStrValueFromNode(SValueNode* pNode) {
  if (nodesIsBinaryLiteralDatum(pNode)) return nodesBinaryDatumToSql(pNode);
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL: {
      return tstrdup("NULL");
    }
    case TSDB_DATA_TYPE_BOOL: {
      void* buf = taosMemoryMalloc(MAX_NUM_STR_SIZE);
      if (NULL == buf) {
        return NULL;
      }

      snprintf(buf, MAX_NUM_STR_SIZE, "%s", pNode->datum.b ? "true" : "false");
      return buf;
    }
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: {
      void* buf = taosMemoryMalloc(MAX_NUM_STR_SIZE);
      if (NULL == buf) {
        return NULL;
      }

      snprintf(buf, MAX_NUM_STR_SIZE, "%" PRId64, pNode->datum.i);
      return buf;
    }
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT: {
      void* buf = taosMemoryMalloc(MAX_NUM_STR_SIZE);
      if (NULL == buf) {
        return NULL;
      }

      snprintf(buf, MAX_NUM_STR_SIZE, "%" PRIu64, pNode->datum.u);
      return buf;
    }
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE: {
      void* buf = taosMemoryMalloc(MAX_NUM_STR_SIZE);
      if (NULL == buf) {
        return NULL;
      }

      snprintf(buf, MAX_NUM_STR_SIZE, "%e", pNode->datum.d);
      return buf;
    }
    case TSDB_DATA_TYPE_NCHAR: {
      if (NULL == pNode->datum.p) {
        return NULL;
      }
      // An NCHAR payload is UCS-4, so printing it as a C string stops at the
      // first zero byte inside the first character and the text collapses to a
      // single character.  Convert to UTF-8 first, the way every other reader
      // of an NCHAR datum does.
      int32_t ucs4Len = varDataLen(pNode->datum.p);
      if (ucs4Len < 0 || (ucs4Len % TSDB_NCHAR_SIZE) != 0) {
        return NULL;
      }
      // calloc, not malloc: taosUcs4ToMbs() does not terminate the output and
      // '%s' below reads up to a NUL.
      char* mbs = taosMemoryCalloc(1, (size_t)ucs4Len + 1);
      if (NULL == mbs) {
        return NULL;
      }
      int32_t mbsLen = taosUcs4ToMbs((TdUcs4*)varDataVal(pNode->datum.p), ucs4Len, mbs, pNode->charsetCxt);
      if (mbsLen < 0) {
        taosMemoryFree(mbs);
        return NULL;
      }
      int32_t bufSize = mbsLen + 2 + 1;
      void*   buf = taosMemoryMalloc(bufSize);
      if (NULL == buf) {
        taosMemoryFree(mbs);
        return NULL;
      }

      snprintf(buf, bufSize, "'%s'", mbs);
      taosMemoryFree(mbs);
      return buf;
    }
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY: {
      if (NULL == pNode->datum.p) {
        return NULL;
      }
      int32_t bufSize = varDataLen(pNode->datum.p) + 2 + 1;
      void*   buf = taosMemoryMalloc(bufSize);
      if (NULL == buf) {
        return NULL;
      }

      snprintf(buf, bufSize, "'%s'", varDataVal(pNode->datum.p));
      return buf;
    }
    case TSDB_DATA_TYPE_BLOB: {
      int32_t bufSize = blobDataLen(pNode->datum.p) + 4 + 1;
      void*   buf = taosMemoryMalloc(bufSize);
      if (NULL == buf) {
        return NULL;
      }

      snprintf(buf, bufSize, "'%s'", blobDataVal(pNode->datum.p));
      return buf;
    }
    default:
      break;
  }

  return NULL;
}

bool nodesIsExprNode(const SNode* pNode) {
  ENodeType type = nodeType(pNode);
  return (QUERY_NODE_COLUMN == type || QUERY_NODE_VALUE == type || QUERY_NODE_OPERATOR == type ||
          QUERY_NODE_FUNCTION == type || QUERY_NODE_LOGIC_CONDITION == type || QUERY_NODE_CASE_WHEN == type ||
          QUERY_NODE_REMOTE_VALUE == type || QUERY_NODE_SELECT_STMT == type || QUERY_NODE_SET_OPERATOR == type ||
          QUERY_NODE_REMOTE_VALUE_LIST == type || QUERY_NODE_REMOTE_ROW == type || QUERY_NODE_REMOTE_ZERO_ROWS == type ||
          QUERY_NODE_OUTER_REF == type || QUERY_NODE_CORRELATION_PARAM == type || QUERY_NODE_CORRELATED_SUBQUERY == type ||
          QUERY_NODE_CQ_WINDOW_PARAM == type);
}

static bool correlationDataTypeValid(const SDataType* pType) {
  if (!isValidDataType(pType->type) || pType->bytes <= 0) {
    return false;
  }
  if (!IS_VAR_DATA_TYPE(pType->type) && pType->bytes != tDataTypes[pType->type].bytes) {
    return false;
  }
  if (IS_DECIMAL_TYPE(pType->type)) {
    uint8_t maxPrecision = (TSDB_DATA_TYPE_DECIMAL64 == pType->type) ? TSDB_DECIMAL64_MAX_PRECISION
                                                                 : TSDB_DECIMAL128_MAX_PRECISION;
    return pType->precision > 0 && pType->precision <= maxPrecision && pType->scale <= pType->precision;
  }
  if (TSDB_DATA_TYPE_TIMESTAMP == pType->type) {
    return pType->precision <= TSDB_TIME_PRECISION_NANO && 0 == pType->scale;
  }
  return true;
}

// The codec owns recursive validation; this checks only the list contract at its owner.
static bool correlationListValid(const SNodeList* pList, ENodeType type, bool uniqueParams) {
  if (NULL == pList) {
    return true;
  }
  for (const SListCell* pCell = pList->pHead; NULL != pCell; pCell = pCell->pNext) {
    const SNode* pNode = pCell->pNode;
    if (NULL == pNode || type != nodeType(pNode)) {
      return false;
    }
    if (uniqueParams) {
      int32_t paramId = (QUERY_NODE_CORRELATION_PARAM == type)
                            ? ((const SCorrelationParamNode*)pNode)->paramId
                            : ((const SCorrelationParamBindingNode*)pNode)->paramId;
      if (paramId < 0) {
        return false;
      }
      for (const SListCell* pPrevious = pList->pHead; pPrevious != pCell; pPrevious = pPrevious->pNext) {
        int32_t previousId = (QUERY_NODE_CORRELATION_PARAM == type)
                                 ? ((const SCorrelationParamNode*)pPrevious->pNode)->paramId
                                 : ((const SCorrelationParamBindingNode*)pPrevious->pNode)->paramId;
        if (previousId == paramId) {
          return false;
        }
      }
    }
  }
  return true;
}

int32_t nodesValidateCorrelationNode(const SNode* pNode) {
  if (NULL == pNode) {
    return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
  }
  switch (nodeType(pNode)) {
    case QUERY_NODE_OUTER_REF: {
      const SOuterRefNode* pRef = (const SOuterRefNode*)pNode;
      if (!correlationDataTypeValid(&pRef->node.resType) || pRef->scopeId <= 0 || pRef->bindingId <= 0 ||
          pRef->tableRefId < 0 || NULL == memchr(pRef->tableAlias, 0, sizeof(pRef->tableAlias)) ||
          NULL == memchr(pRef->colName, 0, sizeof(pRef->colName))) {
        return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      break;
    }
    case QUERY_NODE_CORRELATION_PARAM: {
      const SCorrelationParamNode* pParam = (const SCorrelationParamNode*)pNode;
      if (!correlationDataTypeValid(&pParam->node.resType) || pParam->paramId < 0) {
        return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      break;
    }
    case QUERY_NODE_CORRELATION_PARAM_BINDING: {
      const SCorrelationParamBindingNode* pBinding = (const SCorrelationParamBindingNode*)pNode;
      if (!correlationDataTypeValid(&pBinding->dataType) || pBinding->paramId < 0 || pBinding->scopeId <= 0 ||
          pBinding->bindingId <= 0 || pBinding->tableRefId < 0) {
        return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      switch (pBinding->sourceKind) {
        case CORRELATION_SOURCE_LOGICAL:
          if (pBinding->sourceBlockId != -1 || pBinding->sourceSlotId != -1 || pBinding->inheritedParamId != -1 ||
              NULL == pBinding->pSource || (QUERY_NODE_COLUMN != nodeType(pBinding->pSource) &&
                                            QUERY_NODE_OUTER_REF != nodeType(pBinding->pSource))) {
            return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
          }
          break;
        case CORRELATION_SOURCE_BLOCK:
          if (pBinding->sourceBlockId < 0 || pBinding->sourceSlotId < 0 || pBinding->inheritedParamId != -1 ||
              NULL == pBinding->pSource || QUERY_NODE_COLUMN != nodeType(pBinding->pSource)) {
            return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
          }
          break;
        case CORRELATION_SOURCE_INHERITED:
          if (pBinding->sourceBlockId != -1 || pBinding->sourceSlotId != -1 || pBinding->inheritedParamId < 0 ||
              NULL != pBinding->pSource) {
            return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
          }
          break;
        default:
          return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      if (NULL != pBinding->pSource) {
        const SDataType* pSourceType = &((const SExprNode*)pBinding->pSource)->resType;
        if (!correlationDataTypeValid(pSourceType) || pSourceType->type != pBinding->dataType.type ||
            pSourceType->bytes != pBinding->dataType.bytes ||
            pSourceType->precision != pBinding->dataType.precision || pSourceType->scale != pBinding->dataType.scale) {
          return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
        }
      }
      break;
    }
    case QUERY_NODE_CORRELATED_SUBQUERY: {
      const SCorrelatedSubqueryNode* pSubquery = (const SCorrelatedSubqueryNode*)pNode;
      if (!correlationDataTypeValid(&pSubquery->node.resType) || pSubquery->templateId < 0 ||
          pSubquery->exprId <= 0 || pSubquery->scopeId <= 0 || pSubquery->parentScopeId <= 0 ||
          !correlationListValid(pSubquery->pParamBindings, QUERY_NODE_CORRELATION_PARAM_BINDING, true)) {
        return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      break;
    }
    case QUERY_NODE_CORRELATION_TEMPLATE: {
      const SCorrelationTemplateNode* pTemplate = (const SCorrelationTemplateNode*)pNode;
      if (!correlationDataTypeValid(&pTemplate->resultType) || pTemplate->templateId < 0 ||
          pTemplate->scopeId <= 0 || pTemplate->planLen < 0 ||
          ((pTemplate->planLen > 0) != (NULL != pTemplate->pPlan)) ||
          NULL == memchr(pTemplate->resultName, 0, sizeof(pTemplate->resultName)) ||
          !correlationListValid(pTemplate->pParams, QUERY_NODE_CORRELATION_PARAM, true) ||
          !correlationListValid(pTemplate->pNestedTemplates, QUERY_NODE_CORRELATION_TEMPLATE, false) ||
          !correlationListValid(pTemplate->pTimeRangeInit, QUERY_NODE_CORRELATION_TIME_RANGE_INIT, false)) {
        return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      break;
    }
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT: {
      const SCorrelationTimeRangeInitNode* pInit = (const SCorrelationTimeRangeInitNode*)pNode;
      if (pInit->scopeId <= 0 || pInit->precision > TSDB_TIME_PRECISION_NANO ||
          pInit->targetSubplanId.queryId == 0 || pInit->targetBlockId < 0 || NULL == pInit->pRangeExpr) {
        return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      switch (pInit->targetNodeType) {
        case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
        case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
        case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
        case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
        case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
        case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
        case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
        case QUERY_NODE_PHYSICAL_PLAN_FILL:
          break;
        default:
          return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN: {
      const SQueryPlan* pPlan = (const SQueryPlan*)pNode;
      if (!correlationListValid(pPlan->pCorrelationTemplates, QUERY_NODE_CORRELATION_TEMPLATE, false)) {
        return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      }
      break;
    }
    default:
      break;
  }
  return TSDB_CODE_SUCCESS;
}

bool nodesIsUnaryOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_MINUS:
    case OP_TYPE_BIT_NOT:
    case OP_TYPE_IS_NULL:
    case OP_TYPE_IS_NOT_NULL:
    case OP_TYPE_IS_TRUE:
    case OP_TYPE_IS_FALSE:
    case OP_TYPE_IS_UNKNOWN:
    case OP_TYPE_IS_NOT_TRUE:
    case OP_TYPE_IS_NOT_FALSE:
    case OP_TYPE_IS_NOT_UNKNOWN:
      return true;
    default:
      break;
  }
  return false;
}

bool nodesIsArithmeticOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_ADD:
    case OP_TYPE_SUB:
    case OP_TYPE_MULTI:
    case OP_TYPE_DIV:
    case OP_TYPE_REM:
    case OP_TYPE_INT_DIV:
      return true;
    default:
      break;
  }
  return false;
}

bool nodesIsBasicArithmeticOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_ADD:
    case OP_TYPE_SUB:
    case OP_TYPE_MULTI:
    case OP_TYPE_DIV:
      return true;
    default:
      break;
  }
  return false;
}

bool nodesIsComparisonOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_GREATER_THAN:
    case OP_TYPE_GREATER_EQUAL:
    case OP_TYPE_LOWER_THAN:
    case OP_TYPE_LOWER_EQUAL:
    case OP_TYPE_EQUAL:
    case OP_TYPE_NOT_EQUAL:
    case OP_TYPE_IN:
    case OP_TYPE_NOT_IN:
    case OP_TYPE_LIKE:
    case OP_TYPE_NOT_LIKE:
    case OP_TYPE_MATCH:
    case OP_TYPE_NMATCH:
    case OP_TYPE_NULL_SAFE_EQUAL:
    case OP_TYPE_JSON_CONTAINS:
    case OP_TYPE_IS_NULL:
    case OP_TYPE_IS_NOT_NULL:
    case OP_TYPE_IS_TRUE:
    case OP_TYPE_IS_FALSE:
    case OP_TYPE_IS_UNKNOWN:
    case OP_TYPE_IS_NOT_TRUE:
    case OP_TYPE_IS_NOT_FALSE:
    case OP_TYPE_IS_NOT_UNKNOWN:
    case OP_TYPE_EXISTS:
    case OP_TYPE_NOT_EXISTS:
      return true;
    default:
      break;
  }
  return false;
}

bool nodesIsJsonOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_JSON_GET_VALUE:
    case OP_TYPE_JSON_CONTAINS:
      return true;
    default:
      break;
  }
  return false;
}

bool nodesIsRegularOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_LIKE:
    case OP_TYPE_NOT_LIKE:
    case OP_TYPE_MATCH:
    case OP_TYPE_NMATCH:
      return true;
    default:
      break;
  }
  return false;
}

bool nodesIsMatchRegularOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_MATCH:
    case OP_TYPE_NMATCH:
      return true;
    default:
      break;
  }
  return false;
}

bool nodesIsBitwiseOp(const SOperatorNode* pOp) {
  switch (pOp->opType) {
    case OP_TYPE_BIT_AND:
    case OP_TYPE_BIT_OR:
    case OP_TYPE_BIT_XOR:
    case OP_TYPE_BIT_LSHIFT:
    case OP_TYPE_BIT_RSHIFT:
    case OP_TYPE_BIT_NOT:
      return true;
    default:
      break;
  }
  return false;
}

typedef struct SCollectColumnsCxt {
  int32_t         errCode;
  const char*     pTableAlias;
  SSHashObj*      pMultiTableAlias;
  ECollectColType collectType;
  SNodeList*      pCols;
  SHashObj*       pColHash;
} SCollectColumnsCxt;

#if defined(BUILD_TEST)
void nodesTestSetCollectColumnsHashFailOnce(void) {
  g_nodesTestCollectColumnsHashFailOnce = true;
}
#endif

static SHashObj* createCollectColumnsHash(void) {
#if defined(BUILD_TEST)
  if (g_nodesTestCollectColumnsHashFailOnce) {
    g_nodesTestCollectColumnsHashFailOnce = false;
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }
#endif
  return taosHashInit(128, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                      true, HASH_NO_LOCK);
}

static EDealRes doCollect(SCollectColumnsCxt* pCxt, SColumnNode* pCol, SNode* pNode) {
  char    name[TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN];
  int32_t len = 0;
  if ('\0' == pCol->tableAlias[0]) {
    len = snprintf(name, sizeof(name), "%s", pCol->colName);
  } else {
    len = snprintf(name, sizeof(name), "%s.%s", pCol->tableAlias, pCol->colName);
  }
  if (pCol->projRefIdx > 0) {
    len = taosHashBinary(name, strlen(name), sizeof(name));
    len += snprintf(name + len, TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN - len, "_%d", pCol->projRefIdx);
  }
  SNode** pNodeFound = taosHashGet(pCxt->pColHash, name, len);
  if (pNodeFound == NULL) {
    SNode* pNew = NULL;
    pCxt->errCode = nodesCloneNode(pNode, &pNew);
    if (TSDB_CODE_SUCCESS == pCxt->errCode) {
      pCxt->errCode = nodesListStrictAppend(pCxt->pCols, pNew);
    }
    if (TSDB_CODE_SUCCESS == pCxt->errCode) {
      // Store cloned node pointer in hash so we can update its flags later
      pCxt->errCode = taosHashPut(pCxt->pColHash, name, len, &pNew, POINTER_BYTES);
    }
    return (TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_IGNORE_CHILD : DEAL_RES_ERROR);
  } else if (0 == pCol->appendByPrivCond) {
    SColumnNode* pExistCol = (SColumnNode*)(*pNodeFound);
    if (pExistCol->appendByPrivCond == 1) {
      pExistCol->appendByPrivCond = 0;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool isCollectType(ECollectColType collectType, EColumnType colType) {
  return COLLECT_COL_TYPE_ALL == collectType
             ? true
             : (COLLECT_COL_TYPE_TAG == collectType ? COLUMN_TYPE_TAG == colType
                                                    : (COLUMN_TYPE_TAG != colType && COLUMN_TYPE_TBNAME != colType));
}

static EDealRes collectColumns(SNode* pNode, void* pContext) {
  SCollectColumnsCxt* pCxt = (SCollectColumnsCxt*)pContext;
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    SColumnNode* pCol = (SColumnNode*)pNode;
    if (isCollectType(pCxt->collectType, pCol->colType) && 0 != strcmp(pCol->colName, "*") &&
        (NULL == pCxt->pTableAlias || 0 == strcmp(pCxt->pTableAlias, pCol->tableAlias))) {
      return doCollect(pCxt, pCol, pNode);
    }
  }
  return DEAL_RES_CONTINUE;
}

static EDealRes collectColumnsExt(SNode* pNode, void* pContext) {
  SCollectColumnsCxt* pCxt = (SCollectColumnsCxt*)pContext;
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    SColumnNode* pCol = (SColumnNode*)pNode;
    if (isCollectType(pCxt->collectType, pCol->colType) && 0 != strcmp(pCol->colName, "*") &&
        (NULL == pCxt->pMultiTableAlias ||
         NULL != (pCxt->pTableAlias =
                      tSimpleHashGet(pCxt->pMultiTableAlias, pCol->tableAlias, strlen(pCol->tableAlias))))) {
      return doCollect(pCxt, pCol, pNode);
    }
  }
  return DEAL_RES_CONTINUE;
}

int32_t nodesCollectColumns(SSelectStmt* pSelect, ESqlClause clause, const char* pTableAlias, ECollectColType type,
                            SNodeList** pCols) {
  if (NULL == pSelect || NULL == pCols) {
    return TSDB_CODE_FAILED;
  }
  SNodeList* pList = NULL;
  if (!*pCols) {
    int32_t code = nodesMakeList(&pList);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  SCollectColumnsCxt cxt = {
      .errCode = TSDB_CODE_SUCCESS,
      .pTableAlias = pTableAlias,
      .collectType = type,
      .pCols = (NULL == *pCols ? pList : *pCols),
      .pColHash = createCollectColumnsHash()};
  if (NULL == cxt.pCols || NULL == cxt.pColHash) {
    nodesDestroyList(pList);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  *pCols = NULL;
  nodesWalkSelectStmt(pSelect, clause, collectColumns, &cxt);
  taosHashCleanup(cxt.pColHash);
  if (TSDB_CODE_SUCCESS != cxt.errCode) {
    nodesDestroyList(cxt.pCols);
    return cxt.errCode;
  }
  if (LIST_LENGTH(cxt.pCols) > 0) {
    *pCols = cxt.pCols;
  } else {
    nodesDestroyList(cxt.pCols);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t nodesCollectColumnsExt(SSelectStmt* pSelect, ESqlClause clause, SSHashObj* pMultiTableAlias,
                               ECollectColType type, SNodeList** pCols) {
  if (NULL == pSelect || NULL == pCols) {
    return TSDB_CODE_FAILED;
  }

  SNodeList* pList = NULL;
  if (!*pCols) {
    int32_t code = nodesMakeList(&pList);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  SCollectColumnsCxt cxt = {
      .errCode = TSDB_CODE_SUCCESS,
      .pTableAlias = NULL,
      .pMultiTableAlias = pMultiTableAlias,
      .collectType = type,
      .pCols = (NULL == *pCols ? pList : *pCols),
      .pColHash = createCollectColumnsHash()};
  if (NULL == cxt.pCols || NULL == cxt.pColHash) {
    nodesDestroyList(pList);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  *pCols = NULL;
  nodesWalkSelectStmtImpl(pSelect, clause, collectColumnsExt, &cxt);
  taosHashCleanup(cxt.pColHash);
  if (TSDB_CODE_SUCCESS != cxt.errCode) {
    nodesDestroyList(cxt.pCols);
    return cxt.errCode;
  }
  if (LIST_LENGTH(cxt.pCols) > 0) {
    *pCols = cxt.pCols;
  } else {
    nodesDestroyList(cxt.pCols);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t nodesCollectColumnsFromMultiNodes(SNode** pNodes, int32_t numNodes, const char* pTableAlias,
                                          ECollectColType type, SNodeList** pCols) {
  if (NULL == pCols) {
    return TSDB_CODE_FAILED;
  }
  SNodeList* pList = NULL;
  if (!*pCols) {
    int32_t code = nodesMakeList(&pList);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  SCollectColumnsCxt cxt = {
      .errCode = TSDB_CODE_SUCCESS,
      .pTableAlias = pTableAlias,
      .collectType = type,
      .pCols = (NULL == *pCols ? pList : *pCols),
      .pColHash = createCollectColumnsHash()};
  if (NULL == cxt.pCols || NULL == cxt.pColHash) {
    nodesDestroyList(pList);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  *pCols = NULL;

  for (int32_t i = 0; i < numNodes; ++i) {
    nodesWalkExpr(pNodes[i], collectColumns, &cxt);
    if (TSDB_CODE_SUCCESS != cxt.errCode) {
      break;
    }
  }

  taosHashCleanup(cxt.pColHash);
  if (TSDB_CODE_SUCCESS != cxt.errCode) {
    nodesDestroyList(cxt.pCols);
    return cxt.errCode;
  }
  if (LIST_LENGTH(cxt.pCols) > 0) {
    *pCols = cxt.pCols;
  } else {
    nodesDestroyList(cxt.pCols);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t nodesCollectColumnsFromNode(SNode* node, const char* pTableAlias, ECollectColType type, SNodeList** pCols) {
  return nodesCollectColumnsFromMultiNodes(&node, 1, pTableAlias, type, pCols);
}

typedef struct SCollectFuncsCxt {
  int32_t         errCode;
  char*           tableAlias;
  FFuncClassifier classifier;
  SNodeList*      pFuncs;
} SCollectFuncsCxt;

static EDealRes collectFuncs(SNode* pNode, void* pContext) {
  SCollectFuncsCxt* pCxt = (SCollectFuncsCxt*)pContext;
  if (QUERY_NODE_FUNCTION == nodeType(pNode) && pCxt->classifier(((SFunctionNode*)pNode)->funcId)) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if (FUNCTION_TYPE_TBNAME == pFunc->funcType && pCxt->tableAlias) {
      SValueNode* pVal = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 0);
      if (pVal && strcmp(pVal->literal, pCxt->tableAlias)) {
        return DEAL_RES_CONTINUE;
      }
    }

    bool   bFound = false;
    SNode* pn = NULL;
    FOREACH(pn, pCxt->pFuncs) {
      if (nodesEqualNode(pn, pNode)) {
        bFound = true;
        break;
      }
    }
    if (!bFound) {
      SNode* pNew = NULL;
      pCxt->errCode = nodesCloneNode(pNode, &pNew);
      if (TSDB_CODE_SUCCESS == pCxt->errCode) {
        pCxt->errCode = nodesListStrictAppend(pCxt->pFuncs, pNew);
      }
    }
    return (TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_IGNORE_CHILD : DEAL_RES_ERROR);
  }
  return DEAL_RES_CONTINUE;
}

static uint32_t funcNodeHash(const char* pKey, uint32_t len) {
  SExprNode* pExpr = *(SExprNode**)pKey;
  return MurmurHash3_32(pExpr->aliasName, strlen(pExpr->aliasName));
}

static int32_t funcNodeEqual(const void* pLeft, const void* pRight, size_t len) {
  // if (0 != strcmp((*(const SExprNode**)pLeft)->aliasName, (*(const SExprNode**)pRight)->aliasName)) {
  //   return 1;
  // }
  return nodesEqualNode(*(const SNode**)pLeft, *(const SNode**)pRight) ? 0 : 1;
}

int32_t nodesCollectSelectFuncs(SSelectStmt* pSelect, ESqlClause clause, char* tableAlias, FFuncClassifier classifier,
                                SNodeList* pFuncs) {
  if (NULL == pSelect || NULL == pFuncs) {
    return TSDB_CODE_FAILED;
  }

  SCollectFuncsCxt cxt = {
      .errCode = TSDB_CODE_SUCCESS, .classifier = classifier, .tableAlias = tableAlias, .pFuncs = pFuncs};

  nodesWalkSelectStmt(pSelect, clause, collectFuncs, &cxt);
  return cxt.errCode;
}

int32_t nodesCollectFuncs(SSelectStmt* pSelect, ESqlClause clause, char* tableAlias, FFuncClassifier classifier,
                          SNodeList** pFuncs) {
  if (NULL == pSelect || NULL == pFuncs) {
    return TSDB_CODE_FAILED;
  }
  SNodeList* pList = NULL;
  if (!*pFuncs) {
    int32_t code = nodesMakeList(&pList);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  SCollectFuncsCxt cxt = {.errCode = TSDB_CODE_SUCCESS,
                          .classifier = classifier,
                          .tableAlias = tableAlias,
                          .pFuncs = (NULL == *pFuncs ? pList : *pFuncs)};
  if (NULL == cxt.pFuncs) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  *pFuncs = NULL;
  nodesWalkSelectStmt(pSelect, clause, collectFuncs, &cxt);
  if (TSDB_CODE_SUCCESS == cxt.errCode) {
    if (LIST_LENGTH(cxt.pFuncs) > 0) {
      *pFuncs = cxt.pFuncs;
    } else {
      nodesDestroyList(cxt.pFuncs);
    }
  } else {
    nodesDestroyList(cxt.pFuncs);
  }

  return cxt.errCode;
}

typedef struct SCollectSpecialNodesCxt {
  int32_t    errCode;
  ENodeType  type;
  SNodeList* pNodes;
} SCollectSpecialNodesCxt;

static EDealRes collectSpecialNodes(SNode* pNode, void* pContext) {
  SCollectSpecialNodesCxt* pCxt = (SCollectSpecialNodesCxt*)pContext;
  if (pCxt->type == nodeType(pNode)) {
    SNode* pNew = NULL;
    pCxt->errCode = nodesCloneNode(pNode, &pNew);
    if (TSDB_CODE_SUCCESS == pCxt->errCode) {
      pCxt->errCode = nodesListStrictAppend(pCxt->pNodes, pNew);
    }
    return (TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_IGNORE_CHILD : DEAL_RES_ERROR);
  }
  return DEAL_RES_CONTINUE;
}

int32_t nodesCollectSpecialNodes(SSelectStmt* pSelect, ESqlClause clause, ENodeType type, SNodeList** ppNodes) {
  if (NULL == pSelect || NULL == ppNodes) {
    return TSDB_CODE_FAILED;
  }
  SCollectSpecialNodesCxt cxt = {.errCode = TSDB_CODE_SUCCESS, .type = type, .pNodes = NULL};
  if (!*ppNodes) {
    cxt.errCode = nodesMakeList(&cxt.pNodes);
  } else {
    cxt.pNodes = *ppNodes;
  }
  if (NULL == cxt.pNodes) {
    return cxt.errCode;
  }
  *ppNodes = NULL;
  nodesWalkSelectStmt(pSelect, SQL_CLAUSE_GROUP_BY, collectSpecialNodes, &cxt);
  if (TSDB_CODE_SUCCESS != cxt.errCode) {
    nodesDestroyList(cxt.pNodes);
    return cxt.errCode;
  }
  if (LIST_LENGTH(cxt.pNodes) > 0) {
    *ppNodes = cxt.pNodes;
  } else {
    nodesDestroyList(cxt.pNodes);
  }

  return TSDB_CODE_SUCCESS;
}

static EDealRes hasColumn(SNode* pNode, void* pContext) {
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

bool nodesExprHasColumn(SNode* pNode) {
  bool hasCol = false;
  nodesWalkExprPostOrder(pNode, hasColumn, &hasCol);
  return hasCol;
}

bool nodesExprsHasColumn(SNodeList* pList) {
  bool hasCol = false;
  nodesWalkExprsPostOrder(pList, hasColumn, &hasCol);
  return hasCol;
}

static EDealRes hasCorrelation(SNode* pNode, void* pContext) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_OUTER_REF:
    case QUERY_NODE_CORRELATION_PARAM:
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
    case QUERY_NODE_CORRELATED_SUBQUERY:
      *(bool*)pContext = true;
      return DEAL_RES_END;
    case QUERY_NODE_VALUE:
      if (((SValueNode*)pNode)->flag & VALUE_FLAG_DEFERRED_QUERY_TIME) {
        *(bool*)pContext = true;
        return DEAL_RES_END;
      }
      return DEAL_RES_CONTINUE;
    default:
      return DEAL_RES_CONTINUE;
  }
}

bool nodesExprHasCorrelation(SNode* pNode) {
  bool found = false;
  nodesWalkExpr(pNode, hasCorrelation, &found);
  return found;
}

static EDealRes hasBinaryLiteral(SNode* pNode, void* pContext) {
  if ((nodeType(pNode) == QUERY_NODE_VALUE &&
       (((SValueNode*)pNode)->flag & (VALUE_FLAG_BINARY_LITERAL | VALUE_FLAG_BINARY_LITERAL_RESULT))) ||
      (nodeType(pNode) == QUERY_NODE_OPERATOR &&
        (((SOperatorNode*)pNode)->flag &
         (OPERATOR_FLAG_BINARY_LITERAL_COMPARE | OPERATOR_FLAG_BINARY_LITERAL_RESULT)))) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

bool nodesExprHasBinaryLiteral(SNode* pNode) {
  bool found = false;
  nodesWalkExpr(pNode, hasBinaryLiteral, &found);
  return found;
}

bool nodesExprsHasCorrelation(SNodeList* pList) {
  bool found = false;
  nodesWalkExprs(pList, hasCorrelation, &found);
  return found;
}

char* nodesGetFillModeString(EFillMode mode) {
  switch (mode) {
    case FILL_MODE_NONE:
      return "none";
    case FILL_MODE_VALUE:
      return "value";
    case FILL_MODE_VALUE_F:
      return "value_f";
    case FILL_MODE_PREV:
      return "prev";
    case FILL_MODE_NULL:
      return "null";
    case FILL_MODE_NULL_F:
      return "null_f";
    case FILL_MODE_LINEAR:
      return "linear";
    case FILL_MODE_NEXT:
      return "next";
    default:
      return "unknown";
  }
}

char* nodesGetNameFromColumnNode(SNode* pNode) {
  if (NULL == pNode || QUERY_NODE_COLUMN != pNode->type) {
    return "NULL";
  }

  return ((SColumnNode*)pNode)->node.userAlias;
}

int32_t nodesGetOutputNumFromSlotList(SNodeList* pSlots) {
  if (NULL == pSlots || pSlots->length <= 0) {
    return 0;
  }

  SNode*  pNode = NULL;
  int32_t num = 0;
  FOREACH(pNode, pSlots) {
    if (QUERY_NODE_SLOT_DESC != pNode->type) {
      continue;
    }

    SSlotDescNode* descNode = (SSlotDescNode*)pNode;
    if (descNode->output) {
      ++num;
    }
  }

  return num;
}

int32_t nodesValueNodeToVariant(const SValueNode* pNode, SVariant* pVal) {
  int32_t code = 0;
  if (pNode->isNull) {
    pVal->nType = TSDB_DATA_TYPE_NULL;
    pVal->nLen = tDataTypes[TSDB_DATA_TYPE_NULL].bytes;
    return code;
  }
  pVal->nType = pNode->node.resType.type;
  pVal->nLen = pNode->node.resType.bytes;
  switch (pNode->node.resType.type) {
    case TSDB_DATA_TYPE_NULL:
      break;
    case TSDB_DATA_TYPE_BOOL:
      pVal->i = pNode->datum.b;
      break;
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      pVal->i = pNode->datum.i;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      pVal->u = pNode->datum.u;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      pVal->f = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      pVal->d = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY:
      pVal->nLen += VARSTR_HEADER_SIZE;
      pVal->pz = taosMemoryCalloc(1, pVal->nLen + 1);
      if (pVal->pz) {
        memcpy(pVal->pz, pNode->datum.p, varDataTLen(pNode->datum.p));
      } else {
        code = terrno;
      }
      break;
    case TSDB_DATA_TYPE_JSON:
      pVal->nLen = getJsonValueLen(pNode->datum.p);
      pVal->pz = taosMemoryCalloc(1, pVal->nLen);
      if (pVal->pz) {
        memcpy(pVal->pz, pNode->datum.p, pVal->nLen);
      } else {
        code = terrno;
      }
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
      pVal->d = pNode->datum.d;
      break;
    case TSDB_DATA_TYPE_DECIMAL:
      pVal->pz = taosMemoryCalloc(1, pVal->nLen);
      if (!pVal->pz) {
        code = terrno;
        break;
      }
      memcpy(pVal->pz, pNode->datum.p, pVal->nLen);
      break;
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      // Keep the BLOBSTR_HEADER_SIZE prefix.  Consumers read the length out of the buffer
      // itself (colDataSetVal -> getDataLen -> blobDataTLen), so storing the bare payload
      // here made them interpret the payload's first 4 bytes as a length and copy from a
      // wild offset.  The VARCHAR/NCHAR case above keeps its header for the same reason.
      pVal->nLen = blobDataTLen(pNode->datum.p);
      pVal->pz = taosMemoryCalloc(1, pVal->nLen);
      if (pVal->pz) {
        memcpy(pVal->pz, pNode->datum.p, pVal->nLen);
      } else {
        code = terrno;
      }
      break;
    default:
      break;
  }
  return code;
}

int32_t nodesMergeConds(SNode** pDst, SNodeList** pSrc) {
  if (NULL == *pSrc) {
    return TSDB_CODE_SUCCESS;
  }

  if (1 == LIST_LENGTH(*pSrc)) {
    *pDst = nodesListGetNode(*pSrc, 0);
    nodesClearList(*pSrc);
  } else {
    SLogicConditionNode* pLogicCond = NULL;
    int32_t              code = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogicCond);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    pLogicCond->node.resType.type = TSDB_DATA_TYPE_BOOL;
    pLogicCond->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
    pLogicCond->condType = LOGIC_COND_TYPE_AND;
    pLogicCond->pParameterList = *pSrc;
    *pDst = (SNode*)pLogicCond;
  }
  *pSrc = NULL;

  return TSDB_CODE_SUCCESS;
}

const char* dataOrderStr(EDataOrderLevel order) {
  switch (order) {
    case DATA_ORDER_LEVEL_NONE:
      return "no order required";
    case DATA_ORDER_LEVEL_IN_BLOCK:
      return "in-datablock order";
    case DATA_ORDER_LEVEL_IN_GROUP:
      return "in-group order";
    case DATA_ORDER_LEVEL_GLOBAL:
      return "global order";
    default:
      break;
  }
  return "unknown";
}

int32_t nodesMakeDurationValueNodeFromString(char* literal, SValueNode** ppValNode) {
  int32_t     lenStr = strlen(literal);
  SValueNode* pValNode = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValNode);
  if (pValNode) {
    pValNode->node.resType.type = TSDB_DATA_TYPE_BIGINT;
    pValNode->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
    pValNode->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
    pValNode->literal = tstrdup(literal);
    pValNode->flag |= VALUE_FLAG_IS_DURATION;
    pValNode->translate = false;
    pValNode->isNull = false;
    *ppValNode = pValNode;
  }
  return code;
}

int32_t nodesMakeValueNodeFromString(char* literal, SValueNode** ppValNode) {
  int32_t     lenStr = strlen(literal);
  SValueNode* pValNode = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValNode);
  if (pValNode) {
    pValNode->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
    pValNode->node.resType.bytes = lenStr + VARSTR_HEADER_SIZE;
    char* p = taosMemoryMalloc(lenStr + 1 + VARSTR_HEADER_SIZE);
    if (p == NULL) {
      nodesDestroyNode((SNode*)pValNode);
      return terrno;
    }
    varDataSetLen(p, lenStr);
    memcpy(varDataVal(p), literal, lenStr + 1);
    pValNode->datum.p = p;
    pValNode->literal = tstrdup(literal);
    if(pValNode->literal == NULL) {
      // nodesDestroyNode releases datum.p, so it must not be freed here as well.
      nodesDestroyNode((SNode*)pValNode);
      return terrno;
    }
    pValNode->translate = true;
    pValNode->isNull = false;
    *ppValNode = pValNode;
  }
  return code;
}

int32_t nodesMakeValueNodeFromBool(bool b, SValueNode** ppValNode) {
  SValueNode* pValNode = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValNode);
  if (TSDB_CODE_SUCCESS == code) {
    pValNode->node.resType.type = TSDB_DATA_TYPE_BOOL;
    pValNode->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
    code = nodesSetValueNodeValue(pValNode, &b);
    if (TSDB_CODE_SUCCESS == code) {
      pValNode->translate = true;
      pValNode->isNull = false;
      *ppValNode = pValNode;
    } else {
      nodesDestroyNode((SNode*)pValNode);
    }
  }
  return code;
}

int32_t nodesMakeValueNodeFromInt32(int32_t value, SNode** ppNode) {
  SValueNode* pValNode = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValNode);
  if (TSDB_CODE_SUCCESS == code) {
    pValNode->node.resType.type = TSDB_DATA_TYPE_INT;
    pValNode->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes;
    code = nodesSetValueNodeValue(pValNode, &value);
    if (TSDB_CODE_SUCCESS == code) {
      pValNode->translate = true;
      pValNode->isNull = false;
      *ppNode = (SNode*)pValNode;
    } else {
      nodesDestroyNode((SNode*)pValNode);
    }
  }
  return code;
}

int32_t nodesMakeValueNodeFromInt64(int64_t value, SNode** ppNode) {
  SValueNode* pValNode = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValNode);
  if (TSDB_CODE_SUCCESS == code) {
    pValNode->node.resType.type = TSDB_DATA_TYPE_BIGINT;
    pValNode->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
    code = nodesSetValueNodeValue(pValNode, &value);
    if (TSDB_CODE_SUCCESS == code) {
      pValNode->translate = true;
      pValNode->isNull = false;
      *ppNode = (SNode*)pValNode;
    } else {
      nodesDestroyNode((SNode*)pValNode);
    }
  }
  return code;
}

int32_t nodesMakeValueNodeFromTimestamp(int64_t value, SNode** ppNode) {
  SValueNode* pValNode = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValNode);
  if (TSDB_CODE_SUCCESS == code) {
    pValNode->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
    pValNode->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
    code = nodesSetValueNodeValue(pValNode, &value);
    if (TSDB_CODE_SUCCESS == code) {
      pValNode->translate = true;
      pValNode->isNull = false;
      *ppNode = (SNode*)pValNode;
    } else {
      nodesDestroyNode((SNode*)pValNode);
    }
  }
  return code;
}

bool nodesIsStar(SNode* pNode) {
  return (QUERY_NODE_COLUMN == nodeType(pNode)) && ('\0' == ((SColumnNode*)pNode)->tableAlias[0]) &&
         (0 == strcmp(((SColumnNode*)pNode)->colName, "*"));
}

bool nodesIsTableStar(SNode* pNode) {
  return (QUERY_NODE_COLUMN == nodeType(pNode)) && ('\0' != ((SColumnNode*)pNode)->tableAlias[0]) &&
         (0 == strcmp(((SColumnNode*)pNode)->colName, "*"));
}

bool queryNodeSortKeysAreAscPrimTsPk(SNodeList* pKeys) {
  if (pKeys == NULL || LIST_LENGTH(pKeys) != 2) {
    return false;
  }

  SOrderByExprNode* pTsKey = (SOrderByExprNode*)nodesListGetNode(pKeys, 0);
  SOrderByExprNode* pPkKey = (SOrderByExprNode*)nodesListGetNode(pKeys, 1);
  if (pTsKey == NULL || pPkKey == NULL || pTsKey->pExpr == NULL || pPkKey->pExpr == NULL ||
      nodeType(pTsKey->pExpr) != QUERY_NODE_COLUMN || nodeType(pPkKey->pExpr) != QUERY_NODE_COLUMN ||
      pTsKey->order != ORDER_ASC || pPkKey->order != ORDER_ASC) {
    return false;
  }

  // Only the primary timestamp and a distinct fixed-width primary key can form
  // a storage-order pair. The width and distinct-column constraints live here,
  // in the shared predicate, so an executor-only caller cannot draw a wider
  // conclusion than the planner does.
  SColumnNode* pTsCol = (SColumnNode*)pTsKey->pExpr;
  SColumnNode* pPkCol = (SColumnNode*)pPkKey->pExpr;
  return pTsCol->isPrimTs && pTsCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID &&
         pTsCol->node.resType.type == TSDB_DATA_TYPE_TIMESTAMP && pPkCol->isPk &&
         pPkCol->colId != pTsCol->colId && !IS_VAR_DATA_TYPE(pPkCol->node.resType.type);
}

void nodesSortList(SNodeList** pList, int32_t (*comp)(SNode* pNode1, SNode* pNode2)) {
  if ((*pList)->length == 1) return;

  uint32_t   inSize = 1;
  SListCell* pHead = (*pList)->pHead;
  while (1) {
    SListCell* p = pHead;
    pHead = NULL;
    SListCell* pTail = NULL;

    uint32_t nMerges = 0;
    while (p) {
      ++nMerges;
      SListCell* q = p;
      uint32_t   pSize = 0;
      for (uint32_t i = 0; i < inSize; ++i) {
        ++pSize;
        q = q->pNext;
        if (!q) {
          break;
        }
      }

      uint32_t qSize = inSize;

      while (pSize > 0 || (qSize > 0 && q)) {
        SListCell* pCell;
        if (pSize == 0) {
          pCell = q;
          q = q->pNext;
          --qSize;
        } else if (qSize == 0 || !q) {
          pCell = p;
          p = p->pNext;
          --pSize;
        } else if (comp(q->pNode, p->pNode) >= 0) {
          pCell = p;
          p = p->pNext;
          --pSize;
        } else {
          pCell = q;
          q = q->pNext;
          --qSize;
        }

        if (pTail) {
          pTail->pNext = pCell;
          pCell->pPrev = pTail;
        } else {
          pHead = pCell;
          pHead->pPrev = NULL;
        }
        pTail = pCell;
      }
      p = q;
    }
    pTail->pNext = NULL;

    if (nMerges <= 1) {
      (*pList)->pHead = pHead;
      (*pList)->pTail = pTail;
      return;
    }
    inSize *= 2;
  }
}

static SNode* nodesListFindNode(SNodeList* pList, SNode* pNode) {
  SNode* pFound = NULL;
  FOREACH(pFound, pList) {
    if (nodesEqualNode(pFound, pNode)) {
      break;
    }
  }
  return pFound;
}

int32_t nodesListDeduplicate(SNodeList** ppList) {
  if (!ppList || LIST_LENGTH(*ppList) <= 1) return TSDB_CODE_SUCCESS;
  if (LIST_LENGTH(*ppList) == 2) {
    SNode* pNode1 = nodesListGetNode(*ppList, 0);
    SNode* pNode2 = nodesListGetNode(*ppList, 1);
    if (nodesEqualNode(pNode1, pNode2)) {
      SListCell* pCell = nodesListGetCell(*ppList, 1);
      (void)nodesListErase(*ppList, pCell);
    }
    return TSDB_CODE_SUCCESS;
  }
  SNodeList* pTmp = NULL;
  int32_t    code = nodesMakeList(&pTmp);
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pNode = NULL;
    FOREACH(pNode, *ppList) {
      SNode* pFound = nodesListFindNode(pTmp, pNode);
      if (NULL == pFound) {
        code = nodesCloneNode(pNode, &pFound);
        if (TSDB_CODE_SUCCESS == code) code = nodesListStrictAppend(pTmp, pFound);
        if (TSDB_CODE_SUCCESS != code) break;
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    nodesDestroyList(*ppList);
    *ppList = pTmp;
  } else {
    nodesDestroyList(pTmp);
  }
  return code;
}

void rewriteExprAliasName(SExprNode* pNode, int64_t num) {
  (void)tsnprintf(pNode->aliasName, TSDB_COL_NAME_LEN, "expr_%x", num);
  return;
}

bool isRelatedToOtherExpr(SExprNode* pExpr) { return pExpr->relatedTo != 0; }

typedef struct SContainsColCxt {
  bool containsCol;
} SContainsColCxt;

static EDealRes nodeContainsCol(SNode* pNode, void* pContext) {
  SContainsColCxt* pCxt = pContext;
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    pCxt->containsCol = true;
    return DEAL_RES_END;
  }

  return DEAL_RES_CONTINUE;
}

bool nodesContainsColumn(SNode* pNode) {
  if (NULL == pNode) {
    return false;
  }

  SContainsColCxt cxt = {0};
  nodesWalkExpr(pNode, nodeContainsCol, &cxt);

  return cxt.containsCol;
}

int32_t mergeNodeToLogic(SNode** pDst, SNode** pSrc) {
  SLogicConditionNode* pLogicCond = NULL;
  int32_t              code = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogicCond);
  if (NULL == pLogicCond) {
    return code;
  }
  pLogicCond->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pLogicCond->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  pLogicCond->condType = LOGIC_COND_TYPE_AND;
  code = nodesListMakeAppend(&pLogicCond->pParameterList, *pSrc);
  if (TSDB_CODE_SUCCESS == code) {
    *pSrc = NULL;
    code = nodesListMakeAppend(&pLogicCond->pParameterList, *pDst);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pDst = (SNode*)pLogicCond;
  } else {
    nodesDestroyNode((SNode*)pLogicCond);
  }
  return code;
}

int32_t nodesMergeNode(SNode** pCond, SNode** pAdditionalCond) {
  if (NULL == *pCond) {
    TSWAP(*pCond, *pAdditionalCond);
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(*pCond) &&
      LOGIC_COND_TYPE_AND == ((SLogicConditionNode*)*pCond)->condType) {
    code = nodesListAppend(((SLogicConditionNode*)*pCond)->pParameterList, *pAdditionalCond);
    if (TSDB_CODE_SUCCESS == code) {
      *pAdditionalCond = NULL;
    }
  } else {
    code = mergeNodeToLogic(pCond, pAdditionalCond);
  }

  return code;
}

void tFreeStreamVtbColName(void* param) {
  if (NULL == param) {
    return;
  }

  SColIdName* pColId = (SColIdName*)param;

  taosMemoryFreeClear(pColId->colName);
}

void tFreeStreamVtbOtbInfo(void* param) {
  SArray** ppArray = (SArray**)param;
  if (NULL == param || NULL == *ppArray) {
    return;
  }

  taosArrayDestroyEx(*ppArray, tFreeStreamVtbColName);
}

void tFreeStreamVtbVtbInfo(void* param) {
  SSHashObj** ppHash = (SSHashObj**)param;
  if (NULL == param || NULL == *ppHash) {
    return;
  }

  tSimpleHashCleanup(*ppHash);
}

void tFreeStreamVtbDbVgInfo(void* param) {
  SSHashObj** ppHash = (SSHashObj**)param;
  if (NULL == param || NULL == *ppHash) {
    return;
  }

  tSimpleHashCleanup(*ppHash);
}

bool nodesIsScalarSubQuery(SNode* pNode) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      return pSelect->subQType == E_SUB_QUERY_SCALAR;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      return pSet->subQType == E_SUB_QUERY_SCALAR;
    }
    default:
      break;
  }

  return false;
}

char* nodesGetSubSql(SNode* pNode) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      return pSelect->node.userAlias;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      return pSet->node.userAlias;
    }
    default:
      break;
  }

  return NULL;
}

void nodesGetSubQType(SNode* pNode, int32_t* pType) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      *pType = pSelect->subQType;
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      *pType = pSet->subQType;
      break;
    }
    default:
      *pType = E_SUB_QUERY_NOT_SET;
      break;
  }

  return;
}

SColumnNode* createColumnByExpr(const char* pStmtName, SExprNode* pExpr) {
  SColumnNode* pCol = NULL;
  terrno = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) {
    return NULL;
  }

  pCol->node.resType = pExpr->resType;
  snprintf(pCol->colName, sizeof(pCol->colName), "%s", pExpr->aliasName);
  if (NULL != pStmtName) {
    snprintf(pCol->tableAlias, sizeof(pCol->tableAlias), "%s", pStmtName);
  }
  snprintf(pCol->node.userAlias, sizeof(pCol->node.userAlias), "%s", pExpr->userAlias);
  pCol->node.relatedTo = pExpr->relatedTo;
  return pCol;
}

int32_t nodesCaptureInfluxSchema(SExtTableNode* pTable) {
  if (pTable == NULL || pTable->pExtMeta == NULL) return TSDB_CODE_INVALID_PARA;
  nodesDestroyList(pTable->pInfluxSchema);
  pTable->pInfluxSchema = NULL;
  tstrncpy(pTable->influxRp, pTable->pExtMeta->retentionPolicy, sizeof(pTable->influxRp));
  for (int32_t i = 0; i < pTable->pExtMeta->numOfCols; ++i) {
    const SExtColumnDef* pDef = &pTable->pExtMeta->pCols[i];
    SColumnNode* pCol = NULL;
    int32_t code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
    if (code == TSDB_CODE_SUCCESS) {
      tstrncpy(pCol->colName, pDef->colName, sizeof(pCol->colName));
      pCol->colType = pDef->isTag ? COLUMN_TYPE_TAG : COLUMN_TYPE_COLUMN;
      code = extTypeNameToTDengineType(pTable->sourceType, pDef->extTypeName,
                                       pDef->extCharsetName, &pCol->node.resType);
    }
    if (code == TSDB_CODE_SUCCESS) code = nodesListMakeStrictAppend(&pTable->pInfluxSchema, (SNode*)pCol);
    else nodesDestroyNode((SNode*)pCol);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t nodesFormatReferenceSource(const SColRef *pRef, const SReferenceEntry *pReference,
                                   char *buffer, int32_t capacity) {
  if (pRef == NULL || pReference == NULL || buffer == NULL || capacity <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t filterLen = 0;
  SNode *pFilter = NULL;
  char *filterSQL = NULL;
  if (pRef->filterCondJson != NULL) {
    code = nodesStringToNode(pRef->filterCondJson, &pFilter);
    if (code == TSDB_CODE_SUCCESS) code = nodesRestoreExternalFilterLiterals(&pFilter, true);
    if (code == TSDB_CODE_SUCCESS) {
      code = nodesExprToExtSQL(pFilter, EXT_SQL_DIALECT_MYSQL, NULL, 0, &filterLen);
    }
    if (code == TSDB_CODE_SUCCESS) {
      filterSQL = taosMemoryMalloc((size_t)filterLen + 1);
      if (filterSQL == NULL) code = terrno;
    }
    if (code == TSDB_CODE_SUCCESS) {
      code = nodesExprToExtSQL(pFilter, EXT_SQL_DIALECT_MYSQL, filterSQL, filterLen + 1, &filterLen);
    }
    nodesDestroyNode(pFilter);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(filterSQL);
      return code;
    }
  }
  size_t fullCapacity = strlen(pRef->refSourceName) + strlen(pRef->refDbName) +
      strlen(pRef->refSchemaName) + strlen(pRef->refTableName) + strlen(pRef->refColName) +
      strlen(pReference->timeColumn) + filterLen + 48;
  char *full = taosMemoryMalloc(fullCapacity);
  if (full == NULL) {
    taosMemoryFree(filterSQL);
    return terrno;
  }
  int32_t length = tsnprintf(full, fullCapacity, "%s.%s%s%s%s%s.%s (TIMESTAMP %s)%s%s",
                            pRef->refSourceName, pRef->refDbName, pRef->refDbName[0] ? "." : "",
                            pRef->refSchemaName, pRef->refSchemaName[0] ? "." : "", pRef->refTableName,
                            pRef->refColName, pReference->timeColumn,
                            filterSQL ? " WHERE " : "", filterSQL ? filterSQL : "");
  const char marker[] = "... [truncated]";
  size_t markerLen = sizeof(marker) - 1;
  if (length < capacity) {
    memcpy(buffer, full, length + 1);
  } else if ((size_t)capacity > markerLen) {
    size_t prefix = capacity - markerLen - 1;
    while (prefix > 0 && ((uint8_t)full[prefix] & 0xc0) == 0x80) --prefix;
    memcpy(buffer, full, prefix);
    memcpy(buffer + prefix, marker, markerLen + 1);
  } else {
    buffer[0] = '\0';
    code = TSDB_CODE_OUT_OF_BUFFER;
  }
  taosMemoryFree(full);
  taosMemoryFree(filterSQL);
  return code;
}
