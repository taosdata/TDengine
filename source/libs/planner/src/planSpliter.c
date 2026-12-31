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

#include "functionMgt.h"
#include "planInt.h"
#include "taoserror.h"
#include "tglobal.h"


#define SPLIT_FLAG_MASK(n) (1 << n)

#define SPLIT_FLAG_STABLE_SPLIT SPLIT_FLAG_MASK(0)
#define SPLIT_FLAG_INSERT_SPLIT SPLIT_FLAG_MASK(1)
// Marks a virtual-stable-agg partial-aggregate subplan (partAgg over org-table scan) so that the
// stream-only streamScanSplit pass does NOT peel the scan out into a separate reader. Keeping the
// partial agg fused with its scan makes the stream topology match batch: the partial agg is deployed
// on each original-table vgroup (nodeId == org vgId), and the top-level merge exchange reads those
// readers directly, so the org-vgId-keyed agg exchange param matches the source nodeId.
#define SPLIT_FLAG_VTB_AGG_PUSHDOWN SPLIT_FLAG_MASK(2)
#define SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE
/*
 * The parallel stage owns this fragment end to end: it generated the vgroup/reader/storage
 * boundaries together with the exchange, so the generic split must not reinterpret any part of
 * it. The flag lives on every subplan of the fragment; splMatch() stops at the fragment root so a
 * parent's split rule cannot descend into it either.
 */
#define SPLIT_FLAG_PARALLEL_OWNED SPLIT_FLAG_MASK(4)
#define FAST_INTERVAL_MAX_PARTIAL_ROW_BYTES 500

#define SPLIT_FLAG_SET_MASK(val, mask)  (val) |= (mask)
#define SPLIT_FLAG_TEST_MASK(val, mask) (((val) & (mask)) != 0)

typedef struct SSplitContext {
  SPlanContext* pPlanCxt;
  uint64_t      queryId;
  int32_t       groupId;
  bool          localBlockExchange;
  bool          split;
} SSplitContext;

/* The query reached parallel-execution analysis (auto-enable or an effective PARA_CONTROL
 * hint). Only such queries may use the parallel-only split shapes; everything else keeps the
 * serial plan. */
static bool splParaExecution(const SSplitContext* pCxt) {
  return NULL != pCxt && NULL != pCxt->pPlanCxt && pCxt->pPlanCxt->paraExecution;
}

typedef int32_t (*FSplit)(SSplitContext* pCxt, SLogicSubplan* pSubplan);

typedef struct SSplitRule {
  char*  pName;
  FSplit splitFunc;
} SSplitRule;

typedef struct SFindSplitNodeCtx {
  const SSplitContext* pSplitCtx;
  const SLogicSubplan* pSubplan;
} SFindSplitNodeCtx;

typedef bool (*FSplFindSplitNode)(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode, void* pInfo);

static int32_t cloneVgroups(SVgroupsInfo **pDst, SVgroupsInfo* pSrc) {
  if (pSrc == NULL) {
    *pDst = NULL;
    return TSDB_CODE_SUCCESS;
  }
  int32_t len = VGROUPS_INFO_SIZE(pSrc);
  *pDst = taosMemoryMalloc(len);
  if (NULL == *pDst) {
    return terrno;
  }
  memcpy(*pDst, pSrc, len);
  return TSDB_CODE_SUCCESS;
}

static int32_t stbSplCreateMergeKeys(SNodeList* pSortKeys, SNodeList* pTargets, SNodeList** pOutput);
int32_t stbSplFindPkFromScan(SScanLogicNode* pScan, SNode** ppNode);

static void splSetSubplanVgroups(SLogicSubplan* pSubplan, SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    TSWAP(pSubplan->pVgroupList, ((SScanLogicNode*)pNode)->pVgroupList);
  } else if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType(pNode)) {
    // do nothing, since virtual table scan node is SUBPLAN_TYPE_MERGE
  } else if (QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE == nodeType(pNode)) {
    // TagRefSource has its own vgroup list from the source table
    TSWAP(pSubplan->pVgroupList, ((STagRefSourceLogicNode*)pNode)->pVgroupList);
  } else if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pNode) && ((SDynQueryCtrlLogicNode *)pNode)->qType == DYN_QTYPE_VTB_SCAN) {
    TSWAP(pSubplan->pVgroupList, ((SDynQueryCtrlLogicNode*)pNode)->vtbScan.pVgroupList);
  } else {
    if (1 == LIST_LENGTH(pNode->pChildren)) {
      splSetSubplanVgroups(pSubplan, (SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
    }
  }
}

static SLogicSubplan* splCreateScanSubplanWithGroup(uint64_t queryId, SLogicNode* pNode, int32_t groupId,
                                                    int32_t flag) {
  SLogicSubplan* pSubplan = NULL;
  terrno = nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, (SNode**)&pSubplan);
  if (NULL == pSubplan) {
    return NULL;
  }
  pSubplan->id.queryId = queryId;
  pSubplan->id.groupId = groupId;
  // External scans and virtual-table scans do not bind directly to vnode
  // endpoints, so they must enter the scheduler as MERGE subplans.
  if (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN ||
      (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_SCAN &&
       ((SScanLogicNode*)pNode)->scanType == SCAN_TYPE_EXTERNAL)) {
    pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  } else {
    // TODO(smj):refact here.
    pSubplan->subplanType = SUBPLAN_TYPE_SCAN;
  }
  pSubplan->pNode = pNode;
  pSubplan->pNode->pParent = NULL;
  splSetSubplanVgroups(pSubplan, pNode);
  SPLIT_FLAG_SET_MASK(pSubplan->splitFlag, flag);
  return pSubplan;
}

static SLogicSubplan* splCreateScanSubplan(SSplitContext* pCxt, SLogicNode* pNode, int32_t flag) {
  return splCreateScanSubplanWithGroup(pCxt->queryId, pNode, pCxt->groupId, flag);
}

/*
 * Builds the producer half of a parallel aggregate: the stage hands over the subtree it detached
 * from the aggregate and the group id it allocated, and gets a scan subplan back. The stable-split
 * flag keeps the generic split from peeling the producer again; the stage already decided this
 * shape.
 */
SLogicSubplan* splCreateParaProducerSubplan(SPlanContext* pCxt, SLogicNode* pNode, int32_t groupId) {
  return splCreateScanSubplanWithGroup(pCxt->queryId, pNode, groupId, SPLIT_FLAG_STABLE_SPLIT);
}

bool splSubplanIsParaOwned(const SLogicSubplan* pSubplan) {
  return NULL != pSubplan && SPLIT_FLAG_TEST_MASK(pSubplan->splitFlag, SPLIT_FLAG_PARALLEL_OWNED);
}

void splMarkParaOwnedFragment(SLogicSubplan* pSubplan, const char* pReason) {
  if (NULL == pSubplan) {
    return;
  }

  SPLIT_FLAG_SET_MASK(pSubplan->splitFlag, SPLIT_FLAG_PARALLEL_OWNED);
  planDebug("QID:0x%" PRIx64 ", parallel stage owns fragment, groupId:%d, subplanType:%d, rootType:%d, reason:%s",
            pSubplan->id.queryId, pSubplan->id.groupId, (int)pSubplan->subplanType,
            NULL == pSubplan->pNode ? -1 : (int)nodeType((SNode*)pSubplan->pNode),
            NULL == pReason ? "" : pReason);

}

static bool splHasScan(SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    // External scans are not vnode scans; they are handled as MERGE subplans
    if (((SScanLogicNode*)pNode)->scanType == SCAN_TYPE_EXTERNAL) {
      return false;
    }
    return true;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild)) {
      if (((SScanLogicNode*)pChild)->scanType != SCAN_TYPE_EXTERNAL) {
        return true;
      }
      continue;
    }
    if (splHasScan((SLogicNode*)pChild)) {
      return true;
    }
  }

  return false;
}

static void splSetSubplanType(SLogicSubplan* pSubplan) {
  pSubplan->subplanType = splHasScan(pSubplan->pNode) ? SUBPLAN_TYPE_SCAN : SUBPLAN_TYPE_MERGE;
}

static int32_t splCreateSubplan(SSplitContext* pCxt, SLogicNode* pNode, SLogicSubplan** ppSubplan) {
  SLogicSubplan* pSubplan = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, (SNode**)&pSubplan);
  if (NULL == pSubplan) {
    return code;
  }
  pSubplan->id.queryId = pCxt->queryId;
  pSubplan->id.groupId = pCxt->groupId;
  pSubplan->pNode = pNode;
  pNode->pParent = NULL;
  splSetSubplanType(pSubplan);
  *ppSubplan = pSubplan;
  return code;
}

static int32_t splCreateExchangeNodeWithGroup(SLogicNode* pChild, int32_t groupId,
                                              SExchangeLogicNode** pOutput) {
  SExchangeLogicNode* pExchange = NULL;
  int32_t code = TSDB_CODE_SUCCESS;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_EXCHANGE, (SNode**)&pExchange));

  pExchange->srcStartGroupId = groupId;
  pExchange->srcEndGroupId = groupId;
  pExchange->node.precision = pChild->precision;
  pExchange->node.dynamicOp = pChild->dynamicOp;
  pExchange->node.inputTsOrder = pChild->inputTsOrder;
  pExchange->node.outputTsOrder = pChild->outputTsOrder;
  pExchange->node.requireDataOrder = pChild->requireDataOrder;
  pExchange->node.resultDataOrder = pChild->resultDataOrder;
  pExchange->node.pTargets = NULL;
  PLAN_ERR_JRET(nodesCloneList(pChild->pTargets, &pExchange->node.pTargets));

  if (NULL != pChild->pLimit) {
    pExchange->node.pLimit = NULL;
    PLAN_ERR_JRET(nodesCloneNode(pChild->pLimit, &pExchange->node.pLimit));
    if (limitHasFiniteRows(pChild->pLimit) && ((SLimitNode*)pChild->pLimit)->offset) {
      ((SLimitNode*)pChild->pLimit)->limit->datum.i += ((SLimitNode*)pChild->pLimit)->offset->datum.i;
      ((SLimitNode*)pChild->pLimit)->offset->datum.i = 0;
    } else if (!limitHasFiniteRows(pChild->pLimit)) {
      nodesDestroyNode(pChild->pLimit);
      pChild->pLimit = NULL;
    }
  }

  *pOutput = pExchange;

  return code;
_return:
  planError("failed to create exchange node, code:%d", code);
  nodesDestroyNode((SNode*)pExchange);
  return code;
}

static int32_t splCreateExchangeNode(SSplitContext* pCxt, SLogicNode* pChild, SExchangeLogicNode** pOutput) {
  return splCreateExchangeNodeWithGroup(pChild, pCxt->groupId, pOutput);
}

/*
 * Attaches the exchange the stage asked for under the consumer node and points it at the group id
 * the stage allocated. No decision is made here: the consumer's descriptor already says it takes
 * an exchange input, and the stage builds the contract from the producer descriptor.
 */
int32_t splCreateParaProducerExchange(SLogicNode* pParent, SLogicNode* pChild, int32_t groupId,
                                      SExchangeLogicNode** ppExchange) {
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splCreateExchangeNodeWithGroup(pChild, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS == code) {
    pExchange->node.pParent = pParent;
    code = nodesListMakeAppend(&pParent->pChildren, (SNode*)pExchange);
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pExchange);
    return code;
  }
  *ppExchange = pExchange;
  return TSDB_CODE_SUCCESS;
}

/*
 * The stage hands over a node that is still attached to its consumer (the virtual-stable DQC
 * under its projection, for instance): its former parent becomes the exchange consumer and the
 * node itself is about to become the producer subplan root. The exchange takes exactly the
 * node's place, so a parent with several inputs keeps the others untouched.
 */
int32_t splReplaceWithParaProducerExchange(SLogicSubplan* pSubplan, SLogicNode* pChild, int32_t groupId,
                                           SExchangeLogicNode** ppExchange) {
  if (NULL == pSubplan || NULL == pChild || NULL == ppExchange) {
    return TSDB_CODE_INVALID_PARA;
  }
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splCreateExchangeNodeWithGroup(pChild, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = replaceLogicNode(pSubplan, pChild, (SLogicNode*)pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("%s failed to replace the node with its parallel producer exchange, code:%s", __func__,
              tstrerror(code));
    nodesDestroyNode((SNode*)pExchange);
    return code;
  }
  *ppExchange = pExchange;
  return TSDB_CODE_SUCCESS;
}

// LEASTSQUARES(expr, start_val, step_val) derives its synthetic independent
// variable from row processing order. Cross-vgroup exchange must therefore
// consume sources in a stable sequence to keep slope/intercept deterministic.
static bool splAggHasLeastSquares(SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }

  for (SLogicNode* pCur = pNode; NULL != pCur; pCur = pCur->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_AGG != nodeType(pCur)) {
      continue;
    }

    SAggLogicNode* pAgg = (SAggLogicNode*)pCur;
    SNode*         pFunc = NULL;
    FOREACH(pFunc, pAgg->pAggFuncs) {
      if (QUERY_NODE_FUNCTION == nodeType(pFunc) &&
          FUNCTION_TYPE_LEASTSQUARES == ((SFunctionNode*)pFunc)->funcType) {
        return true;
      }
    }
  }

  return false;
}

static int32_t splCreateExchangeNodeForSubplan(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pSplitNode,
                                               ESubplanType subplanType, bool seqScan, bool localBlockExchange) {
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = TSDB_CODE_SUCCESS;

  PLAN_ERR_JRET(splCreateExchangeNode(pCxt, pSplitNode, &pExchange));

  // The stream cache supplies these rows without executing the scan subplan.
  if (inStreamCalcClause(pCxt->pPlanCxt) && QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pSplitNode) &&
      SP_PARTITION_ROWS == ((SScanLogicNode*)pSplitNode)->placeholderType) {
    PLAN_ERR_JRET(nodesCloneNode(pSplitNode->pConditions, &pExchange->node.pConditions));
  }

  pExchange->dynTbname = nodeType(pSplitNode) == QUERY_NODE_LOGIC_PLAN_SCAN ? ((SScanLogicNode*)pSplitNode)->phTbnameScan : false;
  // The exchange owns the externally visible output-shard fetch contract; its
  // own execution descriptor stays disabled because it does not create paras.
  // The contract is a projection of the producer descriptor the stage decided:
  // derive it through the one shared rule instead of re-deciding it here.
  if (pSplitNode->paraPlan.para.enabled && pSplitNode->paraPlan.para.outputMode != OUTPUT_SHARD_NONE) {
    planBuildExchangeParaContract(&pSplitNode->paraPlan.para, &pExchange->paraContract);
  }
  // Only force sequential receive for static (non-dynamic) exchanges. Dynamic
  // exchanges (virtual-table, federated, stream, ...) discover their sources at
  // runtime; forcing seqRecvData there drops or misorders rows. See
  // splAggHasLeastSquares().
  pExchange->seqRecvData = seqScan || pExchange->paraContract.exchangeFetchOrdered ||
                           (splAggHasLeastSquares(pSplitNode) && !pExchange->node.dynamicOp);
  pExchange->localBlockExchange = localBlockExchange;

  PLAN_ERR_JRET(replaceLogicNode(pSubplan, pSplitNode, (SLogicNode*)pExchange));
  pSubplan->subplanType = subplanType;

  return code;

_return:
  planError("failed to create exchange node for subplan, code:%d", code);
  nodesDestroyNode((SNode*)pExchange);
  return code;
}

static bool splIsChildSubplan(SLogicNode* pLogicNode, int32_t groupId) {
  if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType(pLogicNode)) {
    return groupId >= ((SExchangeLogicNode*)pLogicNode)->srcStartGroupId &&
           groupId <= ((SExchangeLogicNode*)pLogicNode)->srcEndGroupId;
  }

  // Column merges depend on child exchanges rather than a remote source range.
  if (QUERY_NODE_LOGIC_PLAN_MERGE == nodeType(pLogicNode) &&
      !((SMergeLogicNode*)pLogicNode)->colsMerge) {
    return ((SMergeLogicNode*)pLogicNode)->srcGroupId <= groupId &&
           ((SMergeLogicNode*)pLogicNode)->srcEndGroupId >= groupId;
  }

  SNode* pChild;
  FOREACH(pChild, pLogicNode->pChildren) {
    bool isChild = splIsChildSubplan((SLogicNode*)pChild, groupId);
    if (isChild) {
      return isChild;
    }
  }
  return false;
}

static int32_t splMountSubplan(SLogicSubplan* pParent, SNodeList* pChildren) {
  SNode* pChild = NULL;
  WHERE_EACH(pChild, pChildren) {
    if (splIsChildSubplan(pParent->pNode, ((SLogicSubplan*)pChild)->id.groupId)) {
      int32_t code = nodesListMakeAppend(&pParent->pChildren, pChild);
      if (TSDB_CODE_SUCCESS == code) {
        REPLACE_NODE(NULL);
        ERASE_NODE(pChildren);
        continue;
      } else {
        return code;
      }
    }
    WHERE_NEXT;
  }
  return TSDB_CODE_SUCCESS;
}

static bool splMatchByNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode, FSplFindSplitNode func,
                           void* pInfo) {
  if (!pNode->splitDone && func(pCxt, pSubplan, pNode, pInfo)) {
    return true;
  }
  SNode* pChild;
  FOREACH(pChild, pNode->pChildren) {
    if (splMatchByNode(pCxt, pSubplan, (SLogicNode*)pChild, func, pInfo)) {
      return true;
    }
  }
  return false;
}

static bool splMatch(SSplitContext* pCxt, SLogicSubplan* pSubplan, int32_t flag, FSplFindSplitNode func, void* pInfo) {
  if (splSubplanIsParaOwned(pSubplan)) {
    planDebug("QID:0x%" PRIx64 ", split skips parallel-owned fragment, groupId:%d, ruleFlag:%d", pCxt->queryId,
              pSubplan->id.groupId, flag);
    return false;
  }
  if (!SPLIT_FLAG_TEST_MASK(pSubplan->splitFlag, flag)) {
    if (splMatchByNode(pCxt, pSubplan, pSubplan->pNode, func, pInfo)) {
      return true;
    }
  }
  SNode* pChild;
  FOREACH(pChild, pSubplan->pChildren) {
    if (splMatch(pCxt, (SLogicSubplan*)pChild, flag, func, pInfo)) {
      return true;
    }
  }
  return false;
}

/*
 * A parallel-owned fragment marked dynamicShards is the virtual-stable producer. Its DQC must
 * still hand its scans to vnode subplans: exchange parameters are only understood by exchange
 * operators, so the DQC cannot run over local scans. The virtual-table rules may therefore
 * enter such a fragment; every other rule keeps skipping it.
 */
static bool splSubplanIsDynamicShards(const SLogicSubplan* pSubplan) {
  return NULL != pSubplan && NULL != pSubplan->pNode && pSubplan->pNode->paraPlan.para.dynamicShards;
}

/*
 * Mark a scan subplan produced inside a dynamic parallel fragment. It executes like any other
 * parallel scan producer -- execution shards sharing one sink -- except that the shard count is
 * a runtime capacity decided by the DQC above it: it starts with one shard and the others are
 * materialised when a fetch names them.
 */
static void splMarkDynamicShardSource(SLogicSubplan* pSubplan, const SLogicSubplan* pParent) {
  if (NULL == pSubplan || NULL == pSubplan->pNode || NULL == pParent || NULL == pParent->pNode) {
    return;
  }
  /*
   * Only a fragment that actually runs in parallel can grow scan shards. A descriptor can be
   * dynamic and disabled at the same time -- the DQC's copy inside a producer whose real
   * descriptor sits on an ancestor -- and that fragment stays at one execution shard, so its
   * children must stay one stream too.
   */
  if (!pParent->pNode->paraPlan.para.enabled) {
    return;
  }
  int32_t capacity = pParent->pNode->paraPlan.para.maxParaCount;
  if (capacity < 2) {
    return;
  }
  SParaExecDesc* pPara = &pSubplan->pNode->paraPlan.para;
  pPara->enabled = true;
  pPara->dynamicShards = true;
  /* Consumer side of the dynamic flow: fetches name the shards, so they are not advertised. */
  pPara->dynamicScanSource = true;
  pPara->inputType = PARA_EXEC_TABLE;
  pPara->inputMethod = PARA_METHOD_METADATA;
  pPara->outputMode = OUTPUT_SHARD_KEEP_INPUT;
  pPara->maxParaCount = capacity;
  pPara->outputDimValid = false;
  pPara->parentParaSuggestValid = false;
  pPara->selfOutputValid = false;
  pPara->isRoot = false;
}

static bool splSubplanHasDynamicShards(const SLogicSubplan* pSubplan) {
  if (NULL == pSubplan) {
    return false;
  }
  if (splSubplanIsDynamicShards(pSubplan)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (splSubplanHasDynamicShards((const SLogicSubplan*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool splMatchInDynamicFragment(SSplitContext* pCxt, SLogicSubplan* pSubplan, int32_t flag,
                                      FSplFindSplitNode func, void* pInfo) {
  if (splSubplanIsParaOwned(pSubplan) && !splSubplanIsDynamicShards(pSubplan)) {
    /*
     * A chained outer stage (sort/window/join) can own a wrapper fragment whose child
     * subplan is the dynamic virtual-stable producer. Descend into such children without
     * matching the wrapper's own node tree; other parallel-owned fragments stay skipped.
     */
    SNode* pChild = NULL;
    FOREACH(pChild, pSubplan->pChildren) {
      SLogicSubplan* pChildSubplan = (SLogicSubplan*)pChild;
      if (splSubplanHasDynamicShards(pChildSubplan) &&
          splMatchInDynamicFragment(pCxt, pChildSubplan, flag, func, pInfo)) {
        return true;
      }
    }
    planDebug("QID:0x%" PRIx64 ", split skips parallel-owned fragment, groupId:%d, ruleFlag:%d", pCxt->queryId,
              pSubplan->id.groupId, flag);
    return false;
  }
  if (!SPLIT_FLAG_TEST_MASK(pSubplan->splitFlag, flag)) {
    if (splMatchByNode(pCxt, pSubplan, pSubplan->pNode, func, pInfo)) {
      return true;
    }
  }
  SNode* pChild;
  FOREACH(pChild, pSubplan->pChildren) {
    if (splMatchInDynamicFragment(pCxt, (SLogicSubplan*)pChild, flag, func, pInfo)) {
      return true;
    }
  }
  return false;
}

static void splSetParent(SLogicNode* pNode) {
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) { ((SLogicNode*)pChild)->pParent = pNode; }
}

typedef struct SStableSplitInfo {
  SLogicNode*    pSplitNode;
  SLogicSubplan* pSubplan;
} SStableSplitInfo;

static bool stbSplHasGatherExecFunc(const SNodeList* pFuncs) {
  SNode* pFunc = NULL;
  FOREACH(pFunc, pFuncs) {
    if (!fmIsWindowPseudoColumnFunc(((SFunctionNode*)pFunc)->funcId) &&
        !fmIsDistExecFunc(((SFunctionNode*)pFunc)->funcId)) {
      return true;
    }
    // DISTINCT aggregations cannot be split  -  distinct set must be global
    if (((SFunctionNode*)pFunc)->isDistinct) {
      return true;
    }
  }
  return false;
}

static bool stbSplIsMultiTbScan(SScanLogicNode* pScan) {
  return ((NULL != pScan->pVgroupList && pScan->pVgroupList->numOfVgroups > 1) || pScan->needSplit) &&
         pScan->placeholderType != SP_PARTITION_TBNAME &&
         pScan->placeholderType != SP_PARTITION_ROWS &&
         !pScan->phTbnameScan && !pScan->virtualStableScan;
}

static bool stbSplHasMultiTbScan(SLogicNode* pNode) {
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  SNode* pChild = nodesListGetNode(pNode->pChildren, 0);
  if (QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType(pChild)) {
    if (1 != LIST_LENGTH(((SLogicNode*)pChild)->pChildren)) {
      return false;
    }
    pChild = nodesListGetNode(((SLogicNode*)pChild)->pChildren, 0);
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild) && stbSplIsMultiTbScan((SScanLogicNode*)pChild)) {
    return true;
  }

  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild)) {
    if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType(pNode) || (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType(pNode) &&
                                                         ((SWindowLogicNode*)pNode)->winType == WINDOW_TYPE_INTERVAL)) {
      return ((SScanLogicNode*)pChild)->needSplit;
    }
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType(pChild) &&
      ((SWindowLogicNode*)pChild)->winType == WINDOW_TYPE_EXTERNAL) {
    return stbSplHasMultiTbScan((SLogicNode*)pChild);
  }
  return false;
}

static bool stbSplIsMultiTbScanChild(SLogicNode* pNode) {
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  SNode* pChild = nodesListGetNode(pNode->pChildren, 0);
  return (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild) && stbSplIsMultiTbScan((SScanLogicNode*)pChild));
}

static bool stbSplNeedSplitWindow(SLogicNode* pNode) {
  SWindowLogicNode* pWindow = (SWindowLogicNode*)pNode;
  if (WINDOW_TYPE_INTERVAL == pWindow->winType) {
    return !stbSplHasGatherExecFunc(pWindow->pFuncs) && stbSplHasMultiTbScan(pNode);
  }

  if (WINDOW_TYPE_EXTERNAL == pWindow->winType) {
    return pWindow->pFuncs && !stbSplHasGatherExecFunc(pWindow->pFuncs) && stbSplHasMultiTbScan(pNode);
  }

  if (WINDOW_TYPE_SESSION == pWindow->winType || WINDOW_TYPE_STATE == pWindow->winType || WINDOW_TYPE_COUNT == pWindow->winType || WINDOW_TYPE_EVENT == pWindow->winType) {
    return stbSplHasMultiTbScan(pNode);
  }

  return false;
}

static bool joinChildrenAreAllExternalScan(const SJoinLogicNode* pJoin) {
  if (NULL == pJoin || NULL == pJoin->node.pChildren || LIST_LENGTH(pJoin->node.pChildren) != 2) {
    return false;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pJoin->node.pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pChild) ||
        ((SScanLogicNode*)pChild)->scanType != SCAN_TYPE_EXTERNAL) {
      return false;
    }
  }

  return true;
}

static bool stbSplNeedSplitJoin(SJoinLogicNode* pJoin) {
  if (pJoin->isSingleTableJoin || JOIN_ALGO_HASH == pJoin->joinAlgo || JOIN_ALGO_THETA == pJoin->joinAlgo) {
    return false;
  }
  if (joinChildrenAreAllExternalScan(pJoin)) {
    return false;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pJoin->node.pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pChild) && !stbSplNeedSplitJoin((SJoinLogicNode*)pChild)) {
      return false;
    }
    if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pChild) && QUERY_NODE_LOGIC_PLAN_JOIN != nodeType(pChild)) {
      return false;
    }
  }
  return true;
}

static bool stbSplIsTableCountQuery(SLogicNode* pNode) {
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  SNode* pChild = nodesListGetNode(pNode->pChildren, 0);
  if (QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType(pChild)) {
    if (1 != LIST_LENGTH(((SLogicNode*)pChild)->pChildren)) {
      return false;
    }
    pChild = nodesListGetNode(((SLogicNode*)pChild)->pChildren, 0);
  }
  return QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild) && SCAN_TYPE_TABLE_COUNT == ((SScanLogicNode*)pChild)->scanType;
}

/**
 * Check if TagRefSource node needs to be split across multiple vgroups
 * Similar to stbSplIsMultiTbScan, but for TagRefSource nodes.
 *
 * NOTE: TagRefSource nodes under VirtualScan should NOT be split by SuperTableSplit.
 * VirtualtableSplit will handle creating the proper exchange connections for them.
 * This prevents creating nested exchange nodes and ensures correct plan structure.
 */
static bool stbSplIsMultiVgroupTagRefSource(STagRefSourceLogicNode* pTagRefSource) {
  // Check if TagRefSource is a child of VirtualScan
  // If so, let VirtualtableSplit handle the exchange creation
  if (pTagRefSource->node.pParent &&
      QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType(pTagRefSource->node.pParent)) {
    return false;
  }
  // Otherwise, split if multiple vgroups
  return pTagRefSource->pVgroupList != NULL &&
         pTagRefSource->pVgroupList->numOfVgroups > 1;
}

static bool stbSplIsSqlWindowSort(SLogicNode* pNode) {
  return QUERY_NODE_LOGIC_PLAN_SORT == nodeType(pNode) && NULL != pNode->pParent &&
         QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC == nodeType(pNode->pParent);
}

static EDealRes splCheckRuntimeDependency(SNode* pNode, void* pContext) {
  bool* pDependent = pContext;
  *pDependent |= planExprIsRuntimeDependent(pNode);
  switch (nodeType(pNode)) {
    case QUERY_NODE_REMOTE_VALUE:
    case QUERY_NODE_REMOTE_VALUE_LIST:
    case QUERY_NODE_REMOTE_ROW:
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      *pDependent = true;
      break;
    default:
      break;
  }
  return *pDependent ? DEAL_RES_END : DEAL_RES_CONTINUE;
}

static EDealRes stbSplCheckLocalExpr(SNode* pNode, void* pContext) {
  bool* pUnsafe = pContext;
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
    int32_t id = pFunc->funcId;
    SFuncExecFuncs funcs = {0};
    // A different block boundary may publish rows before a later block
    // resolves pending output. Only built-ins expose this contract.
    *pUnsafe |= FUNCTION_TYPE_RAND == pFunc->funcType ||
                fmIsVolatileFunc(id) || fmIsNoPushdownFunc(id) ||
                TSDB_CODE_SUCCESS != fmGetFuncExecFuncs(id, &funcs) ||
                NULL != funcs.hasPending;
  }
  return splCheckRuntimeDependency(pNode, pUnsafe);
}

static bool stbSplHasGatherBarrier(SLogicNode* pNode) {
  if (pNode->dynamicOp || pNode->pLimit || pNode->pSlimit) {
    return true;
  }
  bool unsafe = false;
  planWalkLogicExprFields(pNode, stbSplCheckLocalExpr, &unsafe);
  return unsafe;
}

// A table belongs to one vnode; the local scan must also deliver the
// complete table in the order required by its consumer.
static bool stbSplHasLocalTableInput(SLogicNode* pNode) {
  if (!stbSplIsMultiTbScanChild(pNode)) {
    return false;
  }
  SScanLogicNode* pScan = (SScanLogicNode*)nodesListGetNode(pNode->pChildren,
                                                            0);
  return TSDB_SUPER_TABLE == pScan->tableType &&
         SCAN_TYPE_TABLE_MERGE == pScan->scanType &&
         1 == LIST_LENGTH(pScan->pGroupTags) &&
         keysHasTbname(pScan->pGroupTags) &&
         pNode->requireDataOrder <= DATA_ORDER_LEVEL_IN_GROUP &&
         pScan->node.resultDataOrder >= pNode->requireDataOrder &&
         !pScan->paraTablesSort && !pScan->pAlignCols &&
         !stbSplHasGatherBarrier(&pScan->node);
}

static bool stbSplAggAcceptsUnorderedInput(const SAggLogicNode* pAgg) {
  if (pAgg->hasGroupKeyOptimized ||
      pAgg->node.forceCreateNonBlockingOptr) {
    return false;
  }
  bool hasAggregate = false;
  SNode* pNode = NULL;
  FOREACH(pNode, pAgg->pAggFuncs) {
    if (NULL == pNode || QUERY_NODE_FUNCTION != nodeType(pNode)) {
      return false;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
    switch (pFunc->funcType) {
      case FUNCTION_TYPE_COUNT:
        if (pFunc->isDistinct && !pAgg->pGroupKeys) {
          return false;
        }
        hasAggregate = true;
        break;
      case FUNCTION_TYPE_MIN:
      case FUNCTION_TYPE_MAX: {
        int32_t type = pFunc->node.resType.type;
        // Floating extrema can depend on the order of NaN or signed zeros.
        if (pFunc->isDistinct || !IS_MATHABLE_TYPE(type) ||
            IS_FLOAT_TYPE(type)) {
          return false;
        }
        hasAggregate = true;
        break;
      }
      case FUNCTION_TYPE_GROUP_KEY:
        if (!pAgg->pGroupKeys) {
          return false;
        }
        break;
      default:
        return false;
    }
  }
  return hasAggregate;
}

static bool stbSplAcceptsUnorderedGroups(SLogicNode* pNode) {
  bool groupsCleared = false;
  for (SLogicNode* p = pNode->pParent; p; p = p->pParent) {
    // These consumers stay above the exchange. A limit or a volatile
    // expression can observe the changed arrival order of vnode blocks.
    if (1 != LIST_LENGTH(p->pChildren) || p->preserveGroupId ||
        GROUP_ACTION_KEEP == p->groupAction ||
        DATA_ORDER_LEVEL_NONE != p->requireDataOrder ||
        stbSplHasGatherBarrier(p)) {
      return false;
    }
    switch (nodeType(p)) {
      case QUERY_NODE_LOGIC_PLAN_PROJECT: {
        SProjectLogicNode* pProject = (SProjectLogicNode*)p;
        if (pProject->timeAlignProject || pProject->isSetOpProj) {
          return false;
        }
        groupsCleared |= pProject->ignoreGroupId;
        break;
      }
      case QUERY_NODE_LOGIC_PLAN_SORT: {
        SSortLogicNode* pSort = (SSortLogicNode*)p;
        if (pSort->groupSort || pSort->calcGroupId ||
            GROUP_ACTION_CLEAR != p->groupAction) {
          return false;
        }
        // Later consumers can still observe the order of tied sort keys.
        groupsCleared = true;
        break;
      }
      case QUERY_NODE_LOGIC_PLAN_AGG:
        // A global aggregate also needs a single input group after projection.
        if (!groupsCleared ||
            !stbSplAggAcceptsUnorderedInput((SAggLogicNode*)p)) {
          return false;
        }
        break;
      default:
        return false;
    }
  }
  return groupsCleared;
}

static bool stbSplCanGatherTableGroups(const SPlanContext* pCxt,
                                       SLogicNode* pNode) {
  return !pCxt->topicQuery && !pCxt->streamCxt.isCalc &&
         !pCxt->streamCxt.isTrigger && !pCxt->streamCxt.isVtableCalc &&
         !pCxt->forceNoMergeDataBlock && !pNode->preserveGroupId &&
         pNode->groupAction != GROUP_ACTION_KEEP &&
         stbSplHasLocalTableInput(pNode) && !stbSplHasGatherBarrier(pNode) &&
         stbSplAcceptsUnorderedGroups(pNode);
}

static bool stbSplNeedSplit(SFindSplitNodeCtx* pCtx, SLogicNode* pNode) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      return stbSplIsMultiTbScan((SScanLogicNode*)pNode);
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE:
      return stbSplIsMultiVgroupTagRefSource((STagRefSourceLogicNode*)pNode);
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      return stbSplNeedSplitJoin((SJoinLogicNode*)pNode);
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      return stbSplIsMultiTbScanChild(pNode);
    case QUERY_NODE_LOGIC_PLAN_AGG:
      /*
       * A parallel aggregate was already turned into its exchange topology by
       * the parallel stage and is marked splitDone, so it never reaches here.
       * An enabled descriptor that still does is not a split candidate: the
       * split does not know how to build the producer contract, and splitting
       * it as an ordinary aggregate would contradict the descriptor.
       */
      if (pNode->paraPlan.para.enabled) {
        planError("%s parallel aggregate reached the generic split without its exchange topology, node:%p",
                  __func__, pNode);
        return false;
      }
      return (!stbSplHasGatherExecFunc(((SAggLogicNode*)pNode)->pAggFuncs) ||
              isPartTableAgg((SAggLogicNode*)pNode)) &&
             (stbSplHasMultiTbScan(pNode) && !stbSplIsTableCountQuery(pNode));
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      return stbSplNeedSplitWindow(pNode);
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      return stbSplCanGatherTableGroups(pCtx->pSplitCtx->pPlanCxt, pNode);
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
      return isPartTableInterp((SInterpFuncLogicNode*)pNode) && stbSplHasMultiTbScan(pNode);
    case QUERY_NODE_LOGIC_PLAN_SORT:
      if (stbSplIsSqlWindowSort(pNode)) {
        return false;
      }
      if (1 == LIST_LENGTH(pNode->pChildren)) {
        SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
        if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType(pChild) &&
            WINDOW_TYPE_EXTERNAL == ((SWindowLogicNode*)pChild)->winType &&
            !((SWindowLogicNode*)pChild)->calcWithPartition) {
          return false;
        }
      }
      return stbSplHasMultiTbScan(pNode);

    default:
      break;
  }
  return false;
}

static bool stbSplFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                SStableSplitInfo* pInfo) {
  SFindSplitNodeCtx ctx = {.pSplitCtx = pCxt, .pSubplan = pSubplan};
  if (stbSplNeedSplit(&ctx, pNode)) {
    pInfo->pSplitNode = pNode;
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t stbSplRewriteFuns(const SNodeList* pFuncs, SNodeList** pPartialFuncs, SNodeList** pMidFuncs, SNodeList** pMergeFuncs) {
  SNode* pNode = NULL;
  FOREACH(pNode, pFuncs) {
    SFunctionNode* pPartFunc = NULL;
    SFunctionNode* pMidFunc = NULL;
    SFunctionNode* pMergeFunc = NULL;
    int32_t        code = TSDB_CODE_SUCCESS;

    if (nodeType(pNode) != QUERY_NODE_FUNCTION) {
      planError("%s failed, expect function node in function list, actual nodeType:%d", __FUNCTION__, nodeType(pNode));
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    } else {
      SFunctionNode* pFunc = (SFunctionNode*)pNode;
      if (fmIsWindowPseudoColumnFunc(pFunc->funcId) || fmIsPlaceHolderFunc(pFunc->funcId)) {
        code = nodesCloneNode(pNode, (SNode**)&pPartFunc);
        if (TSDB_CODE_SUCCESS == code) {
          code = nodesCloneNode(pNode, (SNode**)&pMergeFunc);
        }
        if (TSDB_CODE_SUCCESS == code && pMidFuncs != NULL) {
          code = nodesCloneNode(pNode, (SNode**)&pMidFunc);
          if (NULL == pMidFunc) {
            nodesDestroyNode((SNode*)pMidFunc);
          }
        }
      } else {
        code = fmGetDistMethod(pFunc, &pPartFunc, &pMidFunc, &pMergeFunc);
      }
    }

    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(pPartialFuncs, (SNode*)pPartFunc);
    }
    if (TSDB_CODE_SUCCESS == code) {
      if (pMidFuncs != NULL) {
        code = nodesListMakeStrictAppend(pMidFuncs, (SNode*)pMidFunc);
      } else {
        nodesDestroyNode((SNode*)pMidFunc);
      }
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(pMergeFuncs, (SNode*)pMergeFunc);
    }
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pPartFunc);
      nodesDestroyNode((SNode*)pMidFunc);
      nodesDestroyNode((SNode*)pMergeFunc);
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t stbSplAppendWStart(SNodeList** pFuncs, int32_t* pIndex, uint8_t precision) {
  int32_t index = 0;
  SNode*  pFunc = NULL;
  FOREACH(pFunc, *pFuncs) {
    if (nodeType(pFunc) == QUERY_NODE_FUNCTION && FUNCTION_TYPE_WSTART == ((SFunctionNode*)pFunc)->funcType) {
      *pIndex = index;
      return TSDB_CODE_SUCCESS;
    }
    ++index;
  }

  SFunctionNode* pWStart = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pWStart);
  if (NULL == pWStart) {
    return code;
  }
  tstrncpy(pWStart->functionName, "_wstart", TSDB_FUNC_NAME_LEN);
  int64_t pointer = (int64_t)pWStart;
  char name[TSDB_COL_NAME_LEN + TSDB_POINTER_PRINT_BYTES + TSDB_NAME_DELIMITER_LEN + 1] = {0};
  int32_t len = snprintf(name, sizeof(name) - 1, "%s.%" PRId64, pWStart->functionName, pointer);
  (void)taosHashBinary(name, len, sizeof(name));
  tstrncpy(pWStart->node.aliasName, name, TSDB_COL_NAME_LEN);
  pWStart->node.resType.precision = precision;

  code = fmGetFuncInfo(pWStart, NULL, 0);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(pFuncs, (SNode*)pWStart);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pIndex = index;
  } else {
    nodesDestroyNode((SNode*)pWStart);
  }
  return code;
}

// Appends the stream trigger window end placeholder (_twend) to the partial
// window output so shard results with the same _twstart can still be told
// apart by their window end during the merge.
static int32_t stbSplAppendTwEnd(SNodeList** pFuncs, int32_t* pIndex, uint8_t precision) {
  int32_t index = 0;
  SNode*  pFunc = NULL;
  FOREACH(pFunc, *pFuncs) {
    if (nodeType(pFunc) == QUERY_NODE_FUNCTION && FUNCTION_TYPE_TWEND == ((SFunctionNode*)pFunc)->funcType &&
        LIST_LENGTH(((SFunctionNode*)pFunc)->pParameterList) == 1) {
      *pIndex = index;
      return TSDB_CODE_SUCCESS;
    }
    ++index;
  }

  SFunctionNode* pTwEnd = NULL;
  SNode*         extraValue = NULL;
  bool           needFreeExtra = false;
  int32_t        code = TSDB_CODE_SUCCESS;
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pTwEnd));
  tstrncpy(pTwEnd->functionName, "_twend", TSDB_FUNC_NAME_LEN);
  int64_t pointer = (int64_t)pTwEnd;
  char    name[TSDB_COL_NAME_LEN + TSDB_POINTER_PRINT_BYTES + TSDB_NAME_DELIMITER_LEN + 1] = {0};
  int32_t len = snprintf(name, sizeof(name) - 1, "%s.%" PRId64, pTwEnd->functionName, pointer);
  (void)taosHashBinary(name, len, sizeof(name));
  tstrncpy(pTwEnd->node.aliasName, name, TSDB_COL_NAME_LEN);
  pTwEnd->node.resType.precision = precision;

  PLAN_ERR_JRET(fmGetFuncInfo(pTwEnd, NULL, 0));
  PLAN_ERR_JRET(nodesMakeValueNodeFromTimestamp(0, &extraValue));
  needFreeExtra = true;
  ((SValueNode*)extraValue)->node.resType.precision = pTwEnd->node.resType.precision;
  ((SValueNode*)extraValue)->notReserved = true;
  PLAN_ERR_JRET(nodesListMakePushFront(&pTwEnd->pParameterList, extraValue));
  needFreeExtra = false;
  code = nodesListStrictAppend(*pFuncs, (SNode*)pTwEnd);
  if (TSDB_CODE_SUCCESS != code) {
    // nodesListStrictAppend releases the node on failure.
    pTwEnd = NULL;
    goto _return;
  }
  *pIndex = index;
  return code;
_return:
  nodesDestroyNode((SNode*)pTwEnd);
  if (needFreeExtra) nodesDestroyNode(extraValue);
  return code;
}

static int32_t stbSplAppendWEnd(SWindowLogicNode* pWin, int32_t* pIndex) {
  int32_t index = 0;
  SNode*  pFunc = NULL;
  FOREACH(pFunc, pWin->pFuncs) {
    if (FUNCTION_TYPE_WEND == ((SFunctionNode*)pFunc)->funcType) {
      *pIndex = index;
      return TSDB_CODE_SUCCESS;
    }
    ++index;
  }

  SFunctionNode* pWEnd = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pWEnd);
  if (NULL == pWEnd) {
    return code;
  }
  tstrncpy(pWEnd->functionName, "_wend", TSDB_FUNC_NAME_LEN);
  int64_t pointer = (int64_t)pWEnd;
  char name[TSDB_COL_NAME_LEN + TSDB_POINTER_PRINT_BYTES + TSDB_NAME_DELIMITER_LEN + 1] = {0};
  int32_t len = snprintf(name, sizeof(name) - 1, "%s.%" PRId64, pWEnd->functionName, pointer);
  (void)taosHashBinary(name, len, sizeof(name));
  tstrncpy(pWEnd->node.aliasName, name, TSDB_COL_NAME_LEN);

  code = fmGetFuncInfo(pWEnd, NULL, 0);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListStrictAppend(pWin->pFuncs, (SNode*)pWEnd);
  }
  *pIndex = index;
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExpr(nodesListGetNode(pWin->pFuncs, index), &pWin->node.pTargets);
  }
  return code;
}

static int32_t stbSplAppendPlaceHolder(SNodeList* pFuncs, int32_t* pIndex, uint8_t precision, ENodeType winType) {
  int32_t index = 0;
  SNode*  pFunc = NULL;
  FOREACH(pFunc, pFuncs) {
    if (nodeType(pFunc) == QUERY_NODE_FUNCTION &&
        (FUNCTION_TYPE_TWSTART == ((SFunctionNode*)pFunc)->funcType ||
         FUNCTION_TYPE_TPREV_TS == ((SFunctionNode*)pFunc)->funcType ||
         FUNCTION_TYPE_TPREV_LOCALTIME == ((SFunctionNode*)pFunc)->funcType ||
         FUNCTION_TYPE_TIDLESTART == ((SFunctionNode*)pFunc)->funcType) &&
        LIST_LENGTH(((SFunctionNode*)pFunc)->pParameterList) == 1) {
      *pIndex = index;
      return TSDB_CODE_SUCCESS;
    }
    ++index;
  }

  int32_t        code = TSDB_CODE_SUCCESS;
  bool           needFreeExtra = false;
  SNode*         extraValue = NULL;
  SFunctionNode* pPlaceHolder = NULL;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pPlaceHolder));

  switch(winType) {
    case QUERY_NODE_SLIDING_WINDOW:
      tstrncpy(pPlaceHolder->functionName, "_tprev_ts", TSDB_FUNC_NAME_LEN);
      break;
    case QUERY_NODE_INTERVAL_WINDOW:
    case QUERY_NODE_STATE_WINDOW:
    case QUERY_NODE_EVENT_WINDOW:
    case QUERY_NODE_SESSION_WINDOW:
    case QUERY_NODE_COUNT_WINDOW:
      tstrncpy(pPlaceHolder->functionName, "_twstart", TSDB_FUNC_NAME_LEN);
      break;
    case QUERY_NODE_PERIOD_WINDOW:
      tstrncpy(pPlaceHolder->functionName, "_tprev_localtime", TSDB_FUNC_NAME_LEN);
      break;
    default:
      break;
  }

  int64_t pointer = (int64_t)pPlaceHolder;
  char name[TSDB_COL_NAME_LEN + TSDB_POINTER_PRINT_BYTES + TSDB_NAME_DELIMITER_LEN + 1] = {0};
  int32_t len = snprintf(name, sizeof(name) - 1, "%s.%" PRId64, pPlaceHolder->functionName, pointer);
  (void)taosHashBinary(name, len, sizeof(name));
  tstrncpy(pPlaceHolder->node.aliasName, name, TSDB_COL_NAME_LEN);
  pPlaceHolder->node.resType.precision = precision;

  PLAN_ERR_JRET(fmGetFuncInfo(pPlaceHolder, NULL, 0));
  PLAN_ERR_RET(nodesMakeValueNodeFromTimestamp(0, &extraValue));
  needFreeExtra = true;
  ((SValueNode*)extraValue)->node.resType.precision =
      pPlaceHolder->node.resType.precision;
  ((SValueNode*)extraValue)->notReserved = true;
  PLAN_ERR_JRET(nodesListMakePushFront(&pPlaceHolder->pParameterList, extraValue));
  needFreeExtra = false;
  PLAN_ERR_JRET(nodesListStrictAppend(pFuncs, (SNode*)pPlaceHolder));
  *pIndex = index;
  return code;
_return:
  nodesDestroyNode((SNode*)pPlaceHolder);
  if (needFreeExtra) {
    nodesDestroyNode(extraValue);
  }
  return code;
}

static int32_t stbSplCreateMergeKeysByPrimaryKey(SNode* pPrimaryKey, EOrder order, SNodeList** pMergeKeys);
static int32_t stbSplAppendSecondPrimaryKeyMergeKey(SLogicNode* pChild, EOrder order, SNodeList** pMergeKeys);

/*
 * Order keys for a window consumer that merges producer shards: group tags first so every group
 * stays contiguous, then the primary timestamp (and the second primary key for state windows).
 * The caller owns the returned list.
 */
int32_t splCreateWindowOrderKeys(SWindowLogicNode* pWindow, const SNodeList* pGroupTags, SLogicNode* pChild,
                                 SNodeList** pOrderKeys) {
  if (NULL == pWindow || NULL == pChild || NULL == pOrderKeys) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL != pGroupTags) {
    SNode* pTag = NULL;
    FOREACH(pTag, pGroupTags) {
      code = stbSplCreateMergeKeysByExpr(pTag, ORDER_ASC, pOrderKeys);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }
  code = stbSplCreateMergeKeysByPrimaryKey(pWindow->pTspk, pWindow->node.inputTsOrder, pOrderKeys);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (WINDOW_TYPE_STATE == pWindow->winType) {
    code = stbSplAppendSecondPrimaryKeyMergeKey(pChild, pWindow->node.inputTsOrder, pOrderKeys);
  }
  return code;
}

int32_t splCreatePartWindowNode(SPlanContext* pPlanCxt, SWindowLogicNode* pMergeWindow, SLogicNode** pPartWindow,
                                SNodeList** pMergeKeys) {
  int32_t    code = TSDB_CODE_SUCCESS;
  SNodeList* pFunc = pMergeWindow->pFuncs;
  pMergeWindow->pFuncs = NULL;
  SNodeList* pTargets = pMergeWindow->node.pTargets;
  pMergeWindow->node.pTargets = NULL;
  SNodeList* pChildren = pMergeWindow->node.pChildren;
  pMergeWindow->node.pChildren = NULL;
  SNode* pConditions = pMergeWindow->node.pConditions;
  pMergeWindow->node.pConditions = NULL;

  SWindowLogicNode* pPartWin = NULL;
  PLAN_ERR_JRET(nodesCloneNode((SNode*)pMergeWindow, (SNode**)&pPartWin));

  pPartWin->node.groupAction = GROUP_ACTION_KEEP;
  pMergeWindow->node.pTargets = pTargets;
  pMergeWindow->node.pConditions = pConditions;
  pPartWin->node.pChildren = pChildren;
  splSetParent((SLogicNode*)pPartWin);

  int32_t index = -1;
  int32_t indexExt = -1;
  int32_t indexExtEnd = -1;
  const SColumnNode* pMergeTspk = (const SColumnNode*)pMergeWindow->pTspk;
  PLAN_ERR_JRET(stbSplRewriteFuns(pFunc, &pPartWin->pFuncs, NULL, &pMergeWindow->pFuncs));
  if (inStreamCalcClause(pPlanCxt)) {
    /**
      For stream calc query, we need the _twstart or _tprev_ts placeholder
      in the part window to merge part results together. External windows can
      have several trigger windows sharing the same _twstart (only their end
      differs), so the external window partial output also carries _twend to
      identify the window on the merge side.
    */
    const SPlanStreamContext* stream = &pPlanCxt->streamCxt;
    PLAN_ERR_JRET(stbSplAppendPlaceHolder(pPartWin->pFuncs, &indexExt,
                                          stream->triggerPrecision,
                                          stream->triggerWinType));
    if (pMergeWindow->winType == WINDOW_TYPE_EXTERNAL) {
      PLAN_ERR_JRET(stbSplAppendTwEnd(&pPartWin->pFuncs, &indexExtEnd, stream->triggerPrecision));
    }
  }
  if (pMergeWindow->winType == WINDOW_TYPE_EXTERNAL && !inStreamCalcClause(pPlanCxt)) {
    /**
      For external window query, we still need an explicit _wstart placeholder
      on the partial window output so merged external-window aggregation can
      bind pTspk to window-start, instead of accidentally using the first
      aggregate output column (e.g. count/sum).
    */
    PLAN_ERR_JRET(stbSplAppendWStart(&pPartWin->pFuncs, &index,
                                     pMergeTspk->node.resType.precision));
  } else if (!pPlanCxt->streamCxt.hasExtWindow) {
    /**
      If the query is not an external window query, we need the _wstart
      placeholder for the merged INTERVAL window to do aggregation.
    */
    PLAN_ERR_JRET(stbSplAppendWStart(&pPartWin->pFuncs, &index,
                                     pMergeTspk->node.resType.precision));
  }
  if (index < 0 && indexExt < 0) {
    planError("%s failed since no pkts placeholder set", __FUNCTION__);
    code = TSDB_CODE_INTERNAL_ERROR;
    PLAN_ERR_JRET(code);
  }

  PLAN_ERR_JRET(createColumnByRewriteExprs(pPartWin->pFuncs, &pPartWin->node.pTargets));
  nodesDestroyNode(pMergeWindow->pTspk);
  pMergeWindow->pTspk = NULL;
  if (NULL != pMergeKeys) {
    /**
      Both _twstart and _wstart placeholders should be used as merge keys
      for INTERVAL window.
    */
    if (indexExt >= 0) {
      PLAN_ERR_JRET(stbSplCreateMergeKeysByExpr(nodesListGetNode(pPartWin->node.pTargets, indexExt),
                                                pMergeWindow->node.outputTsOrder, pMergeKeys));
    }
    if (indexExtEnd >= 0) {
      PLAN_ERR_JRET(stbSplCreateMergeKeysByExpr(nodesListGetNode(pPartWin->node.pTargets, indexExtEnd),
                                                pMergeWindow->node.outputTsOrder, pMergeKeys));
    }
    if (index >= 0) {
      PLAN_ERR_JRET(stbSplCreateMergeKeysByExpr(nodesListGetNode(pPartWin->node.pTargets, index),
                                                pMergeWindow->node.outputTsOrder, pMergeKeys));
    }
  }

  int32_t indexPkts = index >= 0 ? index: indexExt;
  PLAN_ERR_JRET(nodesCloneNode(nodesListGetNode(pPartWin->node.pTargets, indexPkts),
                               &pMergeWindow->pTspk));
  if (indexExtEnd >= 0) {
    // Reuse pTsEnd to hand the _twend child column slot to the merge window operator.
    nodesDestroyNode(pMergeWindow->pTsEnd);
    pMergeWindow->pTsEnd = NULL;
    PLAN_ERR_JRET(nodesCloneNode(nodesListGetNode(pPartWin->node.pTargets, indexExtEnd),
                                 &pMergeWindow->pTsEnd));
  }

  nodesDestroyList(pFunc);
  *pPartWindow = (SLogicNode*)pPartWin;

  return code;
_return:
  nodesDestroyNode((SNode*)pPartWin);
  return code;
}

static int32_t stbSplGetNumOfVgroups(SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    // Federated scans are already merge-style inputs; they do not own vnode
    // fanout metadata and must not be treated as multi-vgroup stable scans.
    if (pScan->scanType == SCAN_TYPE_EXTERNAL || NULL == pScan->pVgroupList) {
      return 1;
    }
    return pScan->pVgroupList->numOfVgroups;
  } else {
    if (1 == LIST_LENGTH(pNode->pChildren)) {
      return stbSplGetNumOfVgroups((SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
    }
  }
  return 0;
}

static int32_t stbSplRewriteFromMergeNode(SMergeLogicNode* pMerge, SLogicNode* pNode) {
  int32_t code = TSDB_CODE_SUCCESS;
  pMerge->node.inputTsOrder = pNode->outputTsOrder;
  pMerge->node.outputTsOrder = pNode->outputTsOrder;
  pMerge->node.requireDataOrder = pNode->resultDataOrder;
  pMerge->node.resultDataOrder = pNode->resultDataOrder;

  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_PLAN_PROJECT: {
      SProjectLogicNode *pLogicNode = (SProjectLogicNode*)pNode;
      if (pLogicNode->ignoreGroupId && (pMerge->node.pLimit || pMerge->node.pSlimit)) {
        pMerge->ignoreGroupId = true;
        pLogicNode->ignoreGroupId = false;
      }
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_WINDOW: {
      SWindowLogicNode* pWindow = (SWindowLogicNode*)pNode;
      if (pMerge->node.pLimit) {
        nodesDestroyNode(pMerge->node.pLimit);
        pMerge->node.pLimit = NULL;
      }
      if (pMerge->node.pSlimit) {
        nodesDestroyNode(pMerge->node.pSlimit);
        pMerge->node.pSlimit = NULL;
      }
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_SORT: {
      SSortLogicNode* pSort = (SSortLogicNode*)pNode;
      if (pSort->calcGroupId) pMerge->inputWithGroupId = true;
      break;
    }
    default:
      break;
  }

  return code;
}

static int32_t stbSplCreateMergeNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pSplitNode,
                                     SNodeList* pMergeKeys, SLogicNode* pPartChild, bool groupSort, bool needSort) {
  SMergeLogicNode* pMerge = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_MERGE, (SNode**)&pMerge);
  if (NULL == pMerge) {
    return code;
  }
  pMerge->needSort = needSort;
  pMerge->numOfChannels = stbSplGetNumOfVgroups(pPartChild);
  pMerge->srcGroupId = pCxt->groupId;
  pMerge->srcEndGroupId = pCxt->groupId;
  pMerge->node.precision = pPartChild->precision;
  pMerge->node.dynamicOp = pSplitNode->dynamicOp;
  if (!pMerge->node.dynamicOp && NULL != pSplitNode->pParent) {
    pMerge->node.dynamicOp = pSplitNode->pParent->dynamicOp;
  }
  pMerge->pMergeKeys = pMergeKeys;
  pMerge->groupSort = groupSort;
  pMerge->numOfSubplans = 1;

  pMerge->pInputs = NULL;
  code = nodesCloneList(pPartChild->pTargets, &pMerge->pInputs);
  if (TSDB_CODE_SUCCESS == code) {
    // NULL != pSubplan means 'merge node' replaces 'split node'.
    if (NULL == pSubplan) {
      code = nodesCloneList(pPartChild->pTargets, &pMerge->node.pTargets);
    } else {
      code = nodesCloneList(pSplitNode->pTargets, &pMerge->node.pTargets);
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pSplitNode->pLimit) {
    pMerge->node.pLimit = NULL;
    code = nodesCloneNode(pSplitNode->pLimit, &pMerge->node.pLimit);
    if (limitHasFiniteRows(pSplitNode->pLimit) && ((SLimitNode*)pSplitNode->pLimit)->offset) {
      ((SLimitNode*)pSplitNode->pLimit)->limit->datum.i += ((SLimitNode*)pSplitNode->pLimit)->offset->datum.i;
      ((SLimitNode*)pSplitNode->pLimit)->offset->datum.i = 0;
    } else if (!limitHasFiniteRows(pSplitNode->pLimit)) {
      nodesDestroyNode(pSplitNode->pLimit);
      pSplitNode->pLimit = NULL;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = stbSplRewriteFromMergeNode(pMerge, pSplitNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL == pSubplan) {
      code = nodesListMakeAppend(&pSplitNode->pChildren, (SNode*)pMerge);
    } else {
      code = replaceLogicNode(pSubplan, pSplitNode, (SLogicNode*)pMerge);
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pMerge);
  }
  return code;
}

static int32_t stbSplCreateExchangeNode(SSplitContext* pCxt, SLogicNode* pParent, SLogicNode* pPartChild) {
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splCreateExchangeNode(pCxt, pPartChild, &pExchange);
  if (TSDB_CODE_SUCCESS == code) {
    pExchange->node.pParent = pParent;
    code = nodesListMakeAppend(&pParent->pChildren, (SNode*)pExchange);
  }
  return code;
}

int32_t stbSplCreateMergeKeysByExpr(SNode* pExpr, EOrder order, SNodeList** pMergeKeys) {
  SOrderByExprNode* pOrderByExpr = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_ORDER_BY_EXPR, (SNode**)&pOrderByExpr);
  if (NULL == pOrderByExpr) {
    return code;
  }
  pOrderByExpr->pExpr = NULL;
  code = nodesCloneNode(pExpr, &pOrderByExpr->pExpr);
  if (NULL == pOrderByExpr->pExpr) {
    nodesDestroyNode((SNode*)pOrderByExpr);
    return code;
  }
  pOrderByExpr->order = order;
  pOrderByExpr->nullOrder = (order == ORDER_ASC) ? NULL_ORDER_FIRST : NULL_ORDER_LAST;
  return nodesListMakeStrictAppend(pMergeKeys, (SNode*)pOrderByExpr);
}

static int32_t stbSplCreateMergeKeysByPrimaryKey(SNode* pPrimaryKey, EOrder order, SNodeList** pMergeKeys) {
  return stbSplCreateMergeKeysByExpr(pPrimaryKey, order, pMergeKeys);
}

static bool stbSplIntervalBaseEligible(const SWindowLogicNode* pWindow, bool partialOnly) {
  if (pWindow == NULL) {
    return false;
  }

  if (pWindow->winType != WINDOW_TYPE_INTERVAL || pWindow->interval <= 0 ||
      pWindow->sliding != pWindow->interval ||
      pWindow->slidingUnit != pWindow->intervalUnit || pWindow->offset != 0 ||
      LIST_LENGTH(pWindow->node.pChildren) != 1 ||
      (!partialOnly && (pWindow->node.groupAction == GROUP_ACTION_KEEP ||
                       LIST_LENGTH(pWindow->pTsmaSubplans) != 0))) {
    return false;
  }

  for (const SLogicNode* pParent = pWindow->node.pParent; pParent != NULL; pParent = pParent->pParent) {
    if (nodeType((const SNode*)pParent) == QUERY_NODE_LOGIC_PLAN_FILL) {
      return false;
    }
  }

  // Optimized interval paths index windows with (wstart - firstWindowStart) / interval.
  // Calendar intervals require timezone-aware stepping and deliberately retain the legacy path.
  if (pWindow->intervalUnit == 'd' || pWindow->intervalUnit == 'w' || pWindow->intervalUnit == 'n' ||
      pWindow->intervalUnit == 'y') {
    return false;
  }

  if (pWindow->timeRange.skey == INT64_MIN || pWindow->timeRange.ekey == INT64_MAX ||
      pWindow->timeRange.ekey < pWindow->timeRange.skey) {
    return false;
  }

  uint64_t span = (uint64_t)pWindow->timeRange.ekey - (uint64_t)pWindow->timeRange.skey;
  return span / (uint64_t)pWindow->interval + 2 <= EX_INTERVAL_MAX_WINDOWS;
}

static bool stbSplFastIntervalShapeEligible(const SWindowLogicNode* pWindow, bool partialOnly) {
  if (NULL == pWindow || !stbSplIntervalBaseEligible(pWindow, partialOnly)) {
    return false;
  }

  if (partialOnly) {
    const SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pWindow->node.pChildren, 0);
    if (pChild == NULL || nodeType((const SNode*)pChild) != QUERY_NODE_LOGIC_PLAN_SCAN ||
        ((const SScanLogicNode*)pChild)->scanType != SCAN_TYPE_TABLE) {
      return false;
    }
  }

  SNode* pFunc = NULL;
  FOREACH(pFunc, pWindow->pFuncs) {
    if (NULL == pFunc || QUERY_NODE_FUNCTION != nodeType(pFunc) ||
        fmIsIntervalInterpoFunc(((SFunctionNode*)pFunc)->funcId)) {
      return false;
    }
  }

  if (pWindow->partType & WINDOW_PART_HAS) {
    SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pWindow->node.pChildren, 0);
    while (NULL != pChild && QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pChild) && 1 == LIST_LENGTH(pChild->pChildren)) {
      pChild = (SLogicNode*)nodesListGetNode(pChild->pChildren, 0);
    }
    if (NULL == pChild || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pChild)) {
      return false;
    }
    SNodeList* pGroupTags = ((SScanLogicNode*)pChild)->pGroupTags;
    if (NULL == pGroupTags || keysHasCol(pGroupTags)) {
      return false;
    }
    if (!keysHasTbname(pGroupTags)) {
      // Cross-table tag groups support FAST partial and merge aggregation. Keep
      // expressions and group limits on the legacy path in this first version.
      if (((SScanLogicNode*)pChild)->scanType != SCAN_TYPE_TABLE ||
          pChild != (SLogicNode*)nodesListGetNode(pWindow->node.pChildren, 0) ||
          pWindow->node.pLimit != NULL || pWindow->node.pSlimit != NULL) {
        return false;
      }
      SNode* pTag = NULL;
      FOREACH(pTag, pGroupTags) {
        if (nodeType(pTag) != QUERY_NODE_COLUMN || ((SColumnNode*)pTag)->colType != COLUMN_TYPE_TAG) {
          return false;
        }
      }
    }
  }

  return true;
}

static bool stbSplHasFastIntervalHint(const SWindowLogicNode* pWindow) {
  SLogicNode* pRoot = getLogicNodeRootNode((SLogicNode*)pWindow);
  return getOptHint(pWindow->node.pHint, HINT_FAST_INTERVAL) ||
         (NULL != pRoot && getOptHint(pRoot->pHint, HINT_FAST_INTERVAL));
}

static bool stbSplFastIntervalEligible(const SWindowLogicNode* pWindow) {
  return stbSplFastIntervalShapeEligible(pWindow, false) && stbSplHasFastIntervalHint(pWindow);
}

static bool stbSplExIntervalSingleDnode(const SLogicNode* pNode, const SEp** ppDnode, int32_t* pNumOfScans) {
  if (NULL == pNode || NULL == ppDnode || NULL == pNumOfScans) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
    if (NULL == pScan->pVgroupList || pScan->pVgroupList->numOfVgroups <= 0) {
      return false;
    }
    for (int32_t i = 0; i < pScan->pVgroupList->numOfVgroups; ++i) {
      const SEpSet* pEpSet = &pScan->pVgroupList->vgroups[i].epSet;
      if (1 != pEpSet->numOfEps || 0 != pEpSet->inUse || '\0' == pEpSet->eps[0].fqdn[0] || 0 == pEpSet->eps[0].port) {
        return false;
      }
      const SEp* pDnode = &pEpSet->eps[0];
      if (NULL == *ppDnode) {
        *ppDnode = pDnode;
      } else if ((*ppDnode)->port != pDnode->port || 0 != strcmp((*ppDnode)->fqdn, pDnode->fqdn)) {
        return false;
      }
    }
    ++(*pNumOfScans);
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (!stbSplExIntervalSingleDnode((const SLogicNode*)pChild, ppDnode, pNumOfScans)) {
      return false;
    }
  }
  return true;
}

static bool stbSplExIntervalFunctionEligible(const SFunctionNode* pFunction) {
  if (NULL == pFunction) {
    return false;
  }
  if (fmIsWindowPseudoColumnFunc(pFunction->funcId)) {
    return FUNCTION_TYPE_WSTART == pFunction->funcType || FUNCTION_TYPE_WEND == pFunction->funcType ||
           FUNCTION_TYPE_WDURATION == pFunction->funcType;
  }
  if (1 != LIST_LENGTH(pFunction->pParameterList)) {
    return false;
  }
  SNode* pParam = nodesListGetNode(pFunction->pParameterList, 0);
  if (NULL == pParam || QUERY_NODE_COLUMN != nodeType(pParam)) {
    return false;
  }
  const SColumnNode* pColumn = (const SColumnNode*)pParam;
  if (FUNCTION_TYPE_COUNT == pFunction->funcType) {
    return PRIMARYKEY_TIMESTAMP_COL_ID == pColumn->colId || COLUMN_TYPE_COLUMN == pColumn->colType;
  }
  return (FUNCTION_TYPE_SUM == pFunction->funcType || FUNCTION_TYPE_AVG == pFunction->funcType) &&
         COLUMN_TYPE_COLUMN == pColumn->colType &&
         (TSDB_DATA_TYPE_FLOAT == pColumn->node.resType.type || TSDB_DATA_TYPE_DOUBLE == pColumn->node.resType.type);
}

static bool stbSplExIntervalEligible(const SWindowLogicNode* pWindow) {
  if (NULL == pWindow || !stbSplIntervalBaseEligible(pWindow, false) || NULL == pWindow->pFuncs ||
      NULL != pWindow->node.pLimit || NULL != pWindow->node.pSlimit || (pWindow->partType & WINDOW_PART_HAS)) {
    return false;
  }
  SLogicNode* pRoot = getLogicNodeRootNode((SLogicNode*)pWindow);
  if (!getOptHint(pWindow->node.pHint, HINT_EX_INTERVAL) &&
      (NULL == pRoot || !getOptHint(pRoot->pHint, HINT_EX_INTERVAL))) {
    return false;
  }
  const SEp* pDnode = NULL;
  int32_t    numOfScans = 0;
  if (!stbSplExIntervalSingleDnode((const SLogicNode*)pWindow, &pDnode, &numOfScans) || NULL == pDnode || 1 != numOfScans) {
    return false;
  }
  int32_t numOfFuncs = 0;
  SNode* pFunc = NULL;
  FOREACH(pFunc, pWindow->pFuncs) {
    if (NULL == pFunc || QUERY_NODE_FUNCTION != nodeType(pFunc) || ++numOfFuncs > EX_INTERVAL_MAX_FUNCTIONS ||
        !stbSplExIntervalFunctionEligible((const SFunctionNode*)pFunc)) {
      return false;
    }
  }
  return numOfFuncs > 0;
}

static bool stbSplFastIntervalPartialRowEligible(const SLogicNode* pPartWindow) {
  if (pPartWindow == NULL || pPartWindow->pTargets == NULL) {
    return false;
  }

  int64_t totalRowSize = 0;
  SNode*  pTarget = NULL;
  FOREACH(pTarget, pPartWindow->pTargets) {
    if (pTarget == NULL) {
      return false;
    }

    int32_t bytes = ((SExprNode*)pTarget)->resType.bytes;
    if (bytes <= 0 || totalRowSize > INT64_MAX - bytes) {
      return false;
    }
    totalRowSize += bytes;
  }

  // Keep the contiguous FAST_INTERVAL partial-row cache bounded; rows at or
  // above this limit use legacy merging.
  return totalRowSize < FAST_INTERVAL_MAX_PARTIAL_ROW_BYTES;
}

static bool stbSplFastGroupedMergeEligible(const SWindowLogicNode* pWindow) {
  SNode* pNode = NULL;
  FOREACH(pNode, pWindow->pFuncs) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
    if (fmIsWindowPseudoColumnFunc(pFunc->funcId) ||
        fmIsPlaceHolderFunc(pFunc->funcId) ||
        fmIsGroupKeyFunc(pFunc->funcId) || fmIsSelectValueFunc(pFunc->funcId)) {
      continue;
    }
    if (pFunc->funcType != FUNCTION_TYPE_COUNT &&
        pFunc->funcType != FUNCTION_TYPE_SUM &&
        pFunc->funcType != FUNCTION_TYPE_AVG &&
        pFunc->funcType != FUNCTION_TYPE_AVG_MERGE &&
        pFunc->funcType != FUNCTION_TYPE_MIN &&
        pFunc->funcType != FUNCTION_TYPE_MAX) {
      return false;
    }
  }
  return true;
}

static int32_t stbSplMarkIntervalTableScan(SLogicNode* pNode, bool fastInterval, bool exInterval, int32_t* pNumOfScans) {
  if (pNode == NULL || pNumOfScans == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_SCAN) {
    ((SScanLogicNode*)pNode)->fastInterval = fastInterval;
    ((SScanLogicNode*)pNode)->exInterval = exInterval;
    *pNumOfScans += 1;
    return TSDB_CODE_SUCCESS;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = stbSplMarkIntervalTableScan((SLogicNode*)pChild, fastInterval, exInterval, pNumOfScans);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t stbSplSetExIntervalLocalMerge(SSplitContext* pCxt, SLogicNode* pProducer, SLogicNode* pConsumer) {
  if (NULL == pCxt || NULL == pProducer || NULL == pConsumer || pCxt->groupId <= 0 ||
      pProducer->paraPlan.para.localMergeScope != LOCAL_MERGE_NONE || pConsumer->paraPlan.para.localMergeScope != LOCAL_MERGE_NONE) {
    qError("%s invalid EX_INTERVAL local-merge topology, groupId:%d, producer:%p, consumer:%p", __func__,
           NULL == pCxt ? -1 : pCxt->groupId, pProducer, pConsumer);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  pProducer->paraPlan.para.localMergeScope = LOCAL_MERGE_DNODE_VNODE_TASKS;
  pProducer->paraPlan.para.localMergeRole = LOCAL_MERGE_ROLE_PRODUCER;
  pProducer->paraPlan.para.localMergeFunctionId = pCxt->groupId;
  pProducer->paraPlan.para.localMergeReducerId = LOCAL_MERGE_REDUCER_EX_INTERVAL;
  pConsumer->paraPlan.para.localMergeScope = LOCAL_MERGE_DNODE_VNODE_TASKS;
  pConsumer->paraPlan.para.localMergeRole = LOCAL_MERGE_ROLE_CONSUMER;
  pConsumer->paraPlan.para.localMergeFunctionId = pCxt->groupId;
  pConsumer->paraPlan.para.localMergeReducerId = LOCAL_MERGE_REDUCER_EX_INTERVAL;
  return TSDB_CODE_SUCCESS;
}

static int32_t stbSplSplitIntervalForBatch(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SWindowLogicNode* pWindow = (SWindowLogicNode*)pInfo->pSplitNode;
  if (pWindow->winType == WINDOW_TYPE_EXTERNAL) {
    if (!pWindow->pFuncs) {
      // only have projection in external window.
      return TSDB_CODE_SUCCESS;
    }
  }
  SLogicNode* pPartWindow = NULL;
  SNodeList*  pMergeKeys = NULL;
  bool        isStreamCalc = inStreamCalcClause(pCxt->pPlanCxt);
  bool        fastHint = !isStreamCalc && stbSplHasFastIntervalHint(pWindow);
  bool        hasTsmaSubplans = LIST_LENGTH(pWindow->pTsmaSubplans) > 0;
  bool        fastInterval = !isStreamCalc &&
                             (stbSplFastIntervalEligible(pWindow) ||
                              (hasTsmaSubplans && fastHint && stbSplFastIntervalShapeEligible(pWindow, true)));
  bool        fastMergeInterval = fastInterval &&
                                    ((!(pWindow->partType & WINDOW_PART_HAS) && !hasTsmaSubplans) ||
                                     stbSplFastGroupedMergeEligible(pWindow));
  bool        exInterval = !isStreamCalc && stbSplExIntervalEligible(pWindow);
  int32_t     code = splCreatePartWindowNode(pCxt->pPlanCxt, pWindow, &pPartWindow, &pMergeKeys);
  if (TSDB_CODE_SUCCESS == code && WINDOW_TYPE_EXTERNAL == pWindow->winType &&
      pWindow->node.paraPlan.para.enabled && PARA_EXEC_TIME_RANGE == pWindow->node.paraPlan.para.inputType) {
    /*
     * Window-run contract of a batch external window. The partial windows keep the producer
     * contract: each vgroup task cuts its own local scan into the subquery's contiguous window
     * runs and publishes one output shard per run. The merge-aligned coordinator becomes an
     * exchange consumer cloned once per published run: every clone aligns its run's partials
     * from all vgroups and outputs that run's final windows, so the shards concatenate to the
     * serial result and no global merge stage remains.
     */
    int32_t      shards = pWindow->node.paraPlan.para.maxParaCount;
    SParaExecDesc merge = {0};
    merge.enabled = true;
    merge.inputType = PARA_EXEC_EXCHANGE;
    merge.inputMethod = PARA_METHOD_HASH;
    merge.maxParaCount = shards;
    merge.allowAdjust = false;
    merge.force = false;
    merge.outputMode = OUTPUT_SHARD_KEEP_INPUT;
    merge.selfOutputValid = true;
    merge.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
    merge.selfOutputShardCount = shards;
    /* The client reads one stream: the sink concatenates the run shards in id order. */
    merge.shardOrderedOutput = true;
    merge.fetchMode = PARA_FETCH_CONCURRENT;
    merge.outputDimValid = true;
    merge.outputDim.type = OUTPUT_DIM_COLUMN;
    merge.outputDim.numColumns = 0;
    merge.serverSelectDimension = false;
    merge.serverSelectOutputMode = false;
    pWindow->node.paraPlan.para = merge;
  }
  if (TSDB_CODE_SUCCESS == code) {
    fastInterval = fastInterval && stbSplFastIntervalPartialRowEligible(pPartWindow);
    fastMergeInterval = fastMergeInterval && fastInterval;
    // TSMA and grouped FAST merge retain sorted, complete groups from all sources.
    bool sortedFastMerge = fastMergeInterval &&
                           ((pWindow->partType & WINDOW_PART_HAS) || hasTsmaSubplans);
    bool optimizedInterval = (fastMergeInterval && !sortedFastMerge) || exInterval;
    ((SWindowLogicNode*)pPartWindow)->windowAlgo = ((SWindowLogicNode*)pInfo->pSplitNode)->winType == WINDOW_TYPE_INTERVAL ? INTERVAL_ALGO_HASH : EXTERNAL_ALGO_HASH;
    ((SWindowLogicNode*)pInfo->pSplitNode)->windowAlgo = ((SWindowLogicNode*)pInfo->pSplitNode)->winType == WINDOW_TYPE_INTERVAL ? INTERVAL_ALGO_MERGE : EXTERNAL_ALGO_MERGE;
    ((SWindowLogicNode*)pPartWindow)->fastInterval = fastInterval;
    ((SWindowLogicNode*)pPartWindow)->exInterval = exInterval;
    pWindow->fastInterval = fastMergeInterval;
    pWindow->exInterval = exInterval;
    if (exInterval) {
      code = stbSplSetExIntervalLocalMerge(pCxt, pPartWindow, pInfo->pSplitNode);
      if (TSDB_CODE_SUCCESS != code) {
        nodesDestroyList(pMergeKeys);
        return code;
      }
    }
    if (fastInterval || exInterval) {
      int32_t numOfScans = 0;
      code = stbSplMarkIntervalTableScan(pPartWindow, fastInterval, exInterval, &numOfScans);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      if (numOfScans != 1) {
        qError("interval optimization requires exactly one table scan, actual:%d", numOfScans);
        return TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
    }
    // MergeAligned operator receives globally-sorted input from Merge(sort) and outputs unified
    // windows in monotonically increasing timestamp order. Without partition, all vnodes' data
    // merges into one group so output is globally ordered. With partition, output is per-group.
    if (!(((SWindowLogicNode*)pInfo->pSplitNode)->partType & WINDOW_PART_HAS)) {
      pInfo->pSplitNode->resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;
    }
    if (optimizedInterval) {
      SExchangeLogicNode* pExchange = NULL;
      code = splCreateExchangeNode(pCxt, pPartWindow, &pExchange);
      if (TSDB_CODE_SUCCESS == code) {
        if (fastMergeInterval) {
          pExchange->seqRecvData = false;
          pExchange->fastInterval = true;
        }
        pExchange->node.pParent = pInfo->pSplitNode;
        code = nodesListMakeAppend(&pInfo->pSplitNode->pChildren, (SNode*)pExchange);
        if (TSDB_CODE_SUCCESS != code) {
          nodesDestroyNode((SNode*)pExchange);
        }
      }
      nodesDestroyList(pMergeKeys);
    } else {
      code = stbSplCreateMergeNode(pCxt, NULL, pInfo->pSplitNode, pMergeKeys, pPartWindow, true, true);
      if (TSDB_CODE_SUCCESS != code) {
        nodesDestroyList(pMergeKeys);
      }
    }
  }
  SLogicSubplan* pSplitSubPlan = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    pSplitSubPlan = splCreateScanSubplan(pCxt, pPartWindow, SPLIT_FLAG_STABLE_SPLIT);
    if (!pSplitSubPlan) code = terrno;
  }
  if (code == TSDB_CODE_SUCCESS) {
    SNode* pNode;
    bool sortedFastMerge = fastMergeInterval &&
                           ((pWindow->partType & WINDOW_PART_HAS) || hasTsmaSubplans);
    bool optimizedInterval = (fastMergeInterval && !sortedFastMerge) || exInterval;
    SMergeLogicNode* pMerge = optimizedInterval ? NULL : (SMergeLogicNode*)pInfo->pSplitNode->pChildren->pHead->pNode;
    SWindowLogicNode* pWindow = (SWindowLogicNode*)pInfo->pSplitNode;
    if (!optimizedInterval && LIST_LENGTH(pWindow->pTsmaSubplans) > 0) {
      FOREACH(pNode, pWindow->pTsmaSubplans) {
        ++(pCxt->groupId);
        SLogicSubplan* pSubplan = (SLogicSubplan*)pNode;
        pSubplan->id.groupId = pCxt->groupId;
        pSubplan->id.queryId = pCxt->queryId;
        //pSubplan->splitFlag = SPLIT_FLAG_STABLE_SPLIT;
        splSetSubplanVgroups(pSubplan, pSubplan->pNode);
        SWindowLogicNode* pTsmaWindow = (SWindowLogicNode*)pSubplan->pNode;
        // TSMA leaf windows retain group ids for the cross-source merge and
        // use the owning SELECT's hint for their local partial state.
        bool tsmaFastInterval = fastHint && stbSplFastIntervalShapeEligible(pTsmaWindow, true);
        code = splCreatePartWindowNode(pCxt->pPlanCxt, pTsmaWindow, &pPartWindow, NULL);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
        tsmaFastInterval = tsmaFastInterval && stbSplFastIntervalPartialRowEligible(pPartWindow);
        ((SWindowLogicNode*)pPartWindow)->fastInterval = tsmaFastInterval;
        if (tsmaFastInterval) {
          int32_t numOfScans = 0;
          code = stbSplMarkIntervalTableScan(pPartWindow, true, false, &numOfScans);
          if (TSDB_CODE_SUCCESS == code && numOfScans != 1) {
            code = TSDB_CODE_PLAN_INTERNAL_ERROR;
          }
          if (TSDB_CODE_SUCCESS != code) {
            nodesDestroyNode((SNode*)pPartWindow);
            return code;
          }
        }
        nodesDestroyNode((SNode*)pSubplan->pNode);
        pSubplan->pNode = pPartWindow;
      }
      code = nodesListMakeStrictAppendList(&pInfo->pSubplan->pChildren, pWindow->pTsmaSubplans);
      pMerge->numOfSubplans = LIST_LENGTH(pInfo->pSubplan->pChildren) + 1;
    }
    if (optimizedInterval) {
      SExchangeLogicNode* pExchange = (SExchangeLogicNode*)pInfo->pSplitNode->pChildren->pHead->pNode;
      pExchange->srcEndGroupId = pCxt->groupId;
    } else {
      pMerge->srcEndGroupId = pCxt->groupId;
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = nodesListMakePushFront(&pInfo->pSubplan->pChildren, (SNode*)pSplitSubPlan);
  }
  pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);
  return code;
}

static void stbSplSetTableMergeScan(SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    // Hint SMALLDATA_SCAN_SORT: a flagged super-table scan already has a Sort
    // inserted above it (during data-requirement adjustment), so the per-vnode
    // order is provided by that Sort.  Leave it as a plain Table Scan instead of
    // promoting it back to a Table Merge Scan.
    if (scanIsSmallDataScanSortHinted(pScan)) {
      return;
    }
    planPromoteScanToTableMerge(pScan, pScan->node.requireDataOrder, pScan->node.resultDataOrder);
    if (NULL != pScan->pGroupTags) {
      pScan->groupSort = true;
    }
  } else {
    if (1 == LIST_LENGTH(pNode->pChildren)) {
      stbSplSetTableMergeScan((SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
    }
  }
}

static SScanLogicNode* stbSplFindSingleScan(SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    return (SScanLogicNode*)pNode;
  }
  if (1 == LIST_LENGTH(pNode->pChildren)) {
    return stbSplFindSingleScan((SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
  }
  return NULL;
}

static int32_t stbSplAppendSecondPrimaryKeyMergeKey(SLogicNode* pChild, EOrder order, SNodeList** pMergeKeys) {
  SScanLogicNode* pScan = stbSplFindSingleScan(pChild);
  if (NULL == pScan) {
    return TSDB_CODE_SUCCESS;
  }

  SNode*  pPk = NULL;
  int32_t code = stbSplFindPkFromScan(pScan, &pPk);
  if (TSDB_CODE_SUCCESS != code || NULL == pPk) {
    return code;
  }

  SColumnNode* pPkCol = (SColumnNode*)pPk;
  if ('\0' == pPkCol->node.aliasName[0]) {
    tstrncpy(pPkCol->node.aliasName, pPkCol->colName, TSDB_COL_NAME_LEN);
  }
  if ('\0' == pPkCol->node.userAlias[0]) {
    tstrncpy(pPkCol->node.userAlias, pPkCol->colName, TSDB_COL_NAME_LEN);
  }

  SNode* pMergePk = pPk;
  if ((SLogicNode*)pScan != pChild) {
    SNode* pTarget = NULL;
    FOREACH(pTarget, pChild->pTargets) {
      if (nodesEqualNode(pTarget, pPk)) {
        pMergePk = pTarget;
        break;
      }
    }
    if (NULL == pTarget) {
      pMergePk = NULL;
      code = nodesCloneNode(pPk, &pMergePk);
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesListStrictAppend(pChild->pTargets, pMergePk);
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = stbSplCreateMergeKeysByExpr(pMergePk, order, pMergeKeys);
  }
  return code;
}

static int32_t stbSplSplitSessionOrStateForBatch(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SLogicNode* pWindow = pInfo->pSplitNode;
  SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pWindow->pChildren, 0);

  SNodeList* pMergeKeys = NULL;
  int32_t    code = stbSplCreateMergeKeysByPrimaryKey(((SWindowLogicNode*)pWindow)->pTspk,
                                                      ((SWindowLogicNode*)pWindow)->node.inputTsOrder, &pMergeKeys);

  if (TSDB_CODE_SUCCESS == code && WINDOW_TYPE_STATE == ((SWindowLogicNode*)pWindow)->winType) {
    code = stbSplAppendSecondPrimaryKeyMergeKey(pChild, ((SWindowLogicNode*)pWindow)->node.inputTsOrder, &pMergeKeys);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = stbSplCreateMergeNode(pCxt, pInfo->pSubplan, pChild, pMergeKeys, (SLogicNode*)pChild, true, true);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pChild, SPLIT_FLAG_STABLE_SPLIT));
  }

  if (TSDB_CODE_SUCCESS == code) {
    stbSplSetTableMergeScan(pChild);
    pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
    //SPLIT_FLAG_SET_MASK(pInfo->pSubplan->splitFlag, SPLIT_FLAG_STABLE_SPLIT);
    ++(pCxt->groupId);
  } else {
    nodesDestroyList(pMergeKeys);
  }

  return code;
}

static int32_t stbSplSplitWindowForCrossTable(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SWindowLogicNode* pWin = (SWindowLogicNode*)pInfo->pSplitNode;
  SNode*            pChild = nodesListGetNode(pWin->node.pChildren, 0);

  if (pChild && nodeType(pChild) == QUERY_NODE_LOGIC_PLAN_WINDOW &&
      ((SWindowLogicNode*)pChild)->winType == WINDOW_TYPE_EXTERNAL) {
    ((SWindowLogicNode*)pChild)->needGroupSort = true;
  }

  if (pWin->winType == WINDOW_TYPE_EXTERNAL) {
    pWin->extWinSplit = true;
    pWin->needGroupSort = pWin->calcWithPartition;
  }

  switch (pWin->winType) {
    case WINDOW_TYPE_INTERVAL:
      // In projection mode (no agg funcs, only scalar projections), interval window reuses
      // session/state batch split since it only needs partition-level data without time-alignment
      // or cross-vnode merge that the normal interval split requires.
      if (!pWin->pFuncs && pWin->pProjs) {
        return stbSplSplitSessionOrStateForBatch(pCxt, pInfo);
      }
      return stbSplSplitIntervalForBatch(pCxt, pInfo);
    case WINDOW_TYPE_EXTERNAL:
      return stbSplSplitIntervalForBatch(pCxt, pInfo);
    case WINDOW_TYPE_SESSION:
    case WINDOW_TYPE_STATE:
    case WINDOW_TYPE_EVENT:
    case WINDOW_TYPE_COUNT:
    case WINDOW_TYPE_ANOMALY:
      return stbSplSplitSessionOrStateForBatch(pCxt, pInfo);
    default:
      break;
  }
  return TSDB_CODE_PLAN_INTERNAL_ERROR;
}

static bool stbSplNeedSeqRecvData(SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }

  if (NULL != pNode->pLimit || NULL != pNode->pSlimit) {
    return true;
  }
  return stbSplNeedSeqRecvData(pNode->pParent);
}

static int32_t stbSplSplitWindowForPartTable(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SWindowLogicNode* pWindow = (SWindowLogicNode*)pInfo->pSplitNode;
  bool fastInterval = !inStreamCalcClause(pCxt->pPlanCxt) && stbSplFastIntervalEligible(pWindow) &&
                      stbSplFastIntervalPartialRowEligible((SLogicNode*)pWindow);
  if (fastInterval) {
    int32_t numOfScans = 0;
    pWindow->fastInterval = true;
    int32_t code = stbSplMarkIntervalTableScan((SLogicNode*)pWindow, true, false, &numOfScans);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (1 != numOfScans) {
      qError("FAST_INTERVAL tbname partition requires exactly one table scan, actual:%d", numOfScans);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
  }
  if (NULL != pInfo->pSplitNode->pParent && QUERY_NODE_LOGIC_PLAN_FILL == nodeType(pInfo->pSplitNode->pParent)) {
    pInfo->pSplitNode = pInfo->pSplitNode->pParent;
  }
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splCreateExchangeNode(pCxt, pInfo->pSplitNode, &pExchange);
  if (TSDB_CODE_SUCCESS == code && pExchange) {
    code = replaceLogicNode(pInfo->pSubplan, pInfo->pSplitNode, (SLogicNode*)pExchange);
  }
  if (TSDB_CODE_SUCCESS == code && pExchange) {
    pExchange->seqRecvData = stbSplNeedSeqRecvData((SLogicNode*)pExchange);
    pExchange->dynTbname = false;
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pInfo->pSplitNode, SPLIT_FLAG_STABLE_SPLIT));
  }
  pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);
  return code;
}

static int32_t stbSplSplitWindowNode(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  if (isPartTableWinodw((SWindowLogicNode*)pInfo->pSplitNode) &&
      (LIST_LENGTH(((SWindowLogicNode*)pInfo->pSplitNode)->pTsmaSubplans) == 0)) {
    return stbSplSplitWindowForPartTable(pCxt, pInfo);
  } else {
    return stbSplSplitWindowForCrossTable(pCxt, pInfo);
  }
}

int32_t splCreatePartAggNode(SAggLogicNode* pMergeAgg, bool partialAgg, SLogicNode** pOutput) {
  SNodeList* pFunc = pMergeAgg->pAggFuncs;
  pMergeAgg->pAggFuncs = NULL;
  SNodeList* pGroupKeys = pMergeAgg->pGroupKeys;
  pMergeAgg->pGroupKeys = NULL;
  SNodeList* pTargets = pMergeAgg->node.pTargets;
  pMergeAgg->node.pTargets = NULL;
  SNodeList* pChildren = pMergeAgg->node.pChildren;
  pMergeAgg->node.pChildren = NULL;
  SNode* pConditions = pMergeAgg->node.pConditions;
  pMergeAgg->node.pConditions = NULL;

  SAggLogicNode* pPartAgg = NULL;
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;

  PLAN_ERR_JRET(nodesCloneNode((SNode*)pMergeAgg, (SNode**)&pPartAgg));

  pPartAgg->node.groupAction = GROUP_ACTION_KEEP;
  /*
   * The partial half publishes mergeable per-group states. In parallel execution marking it
   * lets the executing aggregate bound its group table and flush those states in batches; the
   * final aggregate merges every batch, so repeated rows per group are expected. The serial
   * split keeps the ordinary aggregate path: the paced flush is a parallel-execution feature.
   */
  pPartAgg->partialAgg = partialAgg;
  pMergeAgg->partialAgg = false;

  if (NULL != pGroupKeys) {
    pPartAgg->pGroupKeys = pGroupKeys;
    PLAN_ERR_JRET(createColumnByRewriteExprs(pPartAgg->pGroupKeys, &pPartAgg->node.pTargets));
    pMergeAgg->pGroupKeys = NULL;
    PLAN_ERR_JRET(nodesCloneList(pPartAgg->node.pTargets, &pMergeAgg->pGroupKeys));
  }

  pMergeAgg->node.pConditions = pConditions;
  pMergeAgg->node.pTargets = pTargets;
  pPartAgg->node.pChildren = pChildren;
  splSetParent((SLogicNode*)pPartAgg);

  PLAN_ERR_JRET(stbSplRewriteFuns(pFunc, &pPartAgg->pAggFuncs, NULL, &pMergeAgg->pAggFuncs));

  PLAN_ERR_JRET(createColumnByRewriteExprs(pPartAgg->pAggFuncs, &pPartAgg->node.pTargets));

  nodesDestroyList(pFunc);

  *pOutput = (SLogicNode*)pPartAgg;

  return code;
_return:
  if (code) {
    planError("%s failed at line %d, code: %d", __func__, lino, code);
    nodesDestroyNode((SNode*)pPartAgg);
  }
  nodesDestroyList(pFunc);
  return code;
}

static int32_t stbSplSplitAggNodeForPartTable(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  // A table partition can span several responses from the same vgroup.
  SLogicNode* node = pInfo->pSplitNode;
  bool seq = isPartitionedGroupAgg((SAggLogicNode*)node) &&
             stbSplNeedSeqRecvData(node);
  int32_t code = splCreateExchangeNodeForSubplan(pCxt, pInfo->pSubplan, node,
                                                 SUBPLAN_TYPE_MERGE, seq,
                                                 false);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pInfo->pSplitNode, SPLIT_FLAG_STABLE_SPLIT));
  }
  ++(pCxt->groupId);
  return code;
}


/**
 * @brief For pipelined agg node, add a SortMergeNode to merge result from vnodes.
 *        For agg + partition, results are sorted by group id, use group sort.
 *        For agg + sort for group, results are sorted by partition keys, not group id, merges keys should be the same
 *            as partition keys
 */
static int32_t stbSplAggNodeCreateMerge(SSplitContext* pCtx, SStableSplitInfo* pInfo, SLogicNode* pChildAgg) {
  bool       groupSort = true;
  SNodeList* pMergeKeys = NULL;
  int32_t    code = TSDB_CODE_SUCCESS;
  bool       sortForGroup = false;

  if (pChildAgg->pChildren->length != 1) return TSDB_CODE_TSC_INTERNAL_ERROR;

  SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pChildAgg->pChildren, 0);
  if (nodeType(pChild) == QUERY_NODE_LOGIC_PLAN_SORT) {
    SSortLogicNode* pSort = (SSortLogicNode*)pChild;
    if (pSort->calcGroupId) {
      SNode *node, *node2;
      groupSort = false;
      sortForGroup = true;
      SNodeList* extraAggFuncs = NULL;
      uint32_t   originalLen = LIST_LENGTH(pSort->node.pTargets), idx = 0;
      code = stbSplCreateMergeKeys(pSort->pSortKeys, pSort->node.pTargets, &pMergeKeys);
      if (TSDB_CODE_SUCCESS != code) return code;

      // Create group_key func for all sort keys.
      // We only need newly added nodes in pSort.node.pTargets when stbSplCreateMergeKeys
      FOREACH(node, pSort->node.pTargets) {
        if (idx++ < originalLen) continue;
        SFunctionNode* pGroupKeyFunc = createGroupKeyAggFunc((SExprNode*)node);
        if (!pGroupKeyFunc) {
          code = terrno;
          break;
        }
        code = nodesListMakeStrictAppend(&extraAggFuncs, (SNode*)pGroupKeyFunc);
        if (code != TSDB_CODE_SUCCESS) {
          nodesDestroyNode((SNode*)pGroupKeyFunc);
        }
      }

      if (TSDB_CODE_SUCCESS == code) {
        // add these extra group_key funcs into targets
        code = createColumnByRewriteExprs(extraAggFuncs, &pChildAgg->pTargets);
      }
      if (code == TSDB_CODE_SUCCESS) {
        code = nodesListAppendList(((SAggLogicNode*)pChildAgg)->pAggFuncs, extraAggFuncs);
        extraAggFuncs = NULL;
      }

      if (code == TSDB_CODE_SUCCESS) {
        FOREACH(node, pMergeKeys) {
          SOrderByExprNode* pOrder = (SOrderByExprNode*)node;
          SColumnNode*      pCol = (SColumnNode*)pOrder->pExpr;
          FOREACH(node2, ((SAggLogicNode*)pChildAgg)->pAggFuncs) {
            SFunctionNode* pFunc = (SFunctionNode*)node2;
            if (0 != strcmp(pFunc->functionName, "_group_key")) continue;
            SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
            if (!nodesEqualNode(pParam, (SNode*)pCol)) continue;

            // use the colName of group_key func to make sure finding the right slot id for merge keys.
            tstrncpy(pCol->colName, pFunc->node.aliasName, TSDB_COL_NAME_LEN);
            tstrncpy(pCol->node.aliasName, pFunc->node.aliasName, TSDB_COL_NAME_LEN);
            memset(pCol->tableAlias, 0, TSDB_TABLE_NAME_LEN);
            break;
          }
        }
      }
      if (TSDB_CODE_SUCCESS != code) {
        nodesDestroyList(pMergeKeys);
        nodesDestroyList(extraAggFuncs);
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = stbSplCreateMergeNode(pCtx, NULL, pInfo->pSplitNode, pMergeKeys, pChildAgg, groupSort, true);
  }
  if (TSDB_CODE_SUCCESS == code && sortForGroup) {
    SMergeLogicNode* pMerge =
        (SMergeLogicNode*)nodesListGetNode(pInfo->pSplitNode->pChildren, LIST_LENGTH(pInfo->pSplitNode->pChildren) - 1);
    pMerge->inputWithGroupId = true;
  }
  return code;
}

static int32_t stbSplSplitAggNodeForCrossTableMulSubplan(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SLogicNode*      pPartAgg = NULL;
  bool             hasExchange = false;
  SMergeLogicNode* pMergeNode = NULL;
  SLogicSubplan*   pFirstScanSubplan = NULL;
  int32_t          code = splCreatePartAggNode((SAggLogicNode*)pInfo->pSplitNode, splParaExecution(pCxt), &pPartAgg);

  if (TSDB_CODE_SUCCESS == code) {
    if (pInfo->pSplitNode->forceCreateNonBlockingOptr) {
      code = stbSplAggNodeCreateMerge(pCxt, pInfo, pPartAgg);
    } else {
      hasExchange = true;
      code = stbSplCreateMergeNode(pCxt, NULL, pInfo->pSplitNode, NULL, pPartAgg, false, false);
    }
    pMergeNode =
        (SMergeLogicNode*)nodesListGetNode(pInfo->pSplitNode->pChildren, LIST_LENGTH(pInfo->pSplitNode->pChildren) - 1);
  } else {
    nodesDestroyNode((SNode*)pPartAgg);
  }

  if (code == TSDB_CODE_SUCCESS) {
    pFirstScanSubplan = splCreateScanSubplan(pCxt, pPartAgg, SPLIT_FLAG_STABLE_SPLIT);
    if (!pFirstScanSubplan) code = terrno;
  }

  if (code == TSDB_CODE_SUCCESS) {
    SNode* pNode;
    SAggLogicNode* pAgg = (SAggLogicNode*)pInfo->pSplitNode;
    if (LIST_LENGTH(pAgg->pTsmaSubplans) > 0) {
      FOREACH(pNode, pAgg->pTsmaSubplans) {
        ++(pCxt->groupId);
        SLogicSubplan* pSubplan = (SLogicSubplan*)pNode;
        pSubplan->id.groupId = pCxt->groupId;
        pSubplan->id.queryId = pCxt->queryId;
        //pSubplan->splitFlag = SPLIT_FLAG_STABLE_SPLIT;
        splSetSubplanVgroups(pSubplan, pSubplan->pNode);
        code = splCreatePartAggNode((SAggLogicNode*)pSubplan->pNode, splParaExecution(pCxt), &pPartAgg);
        if (code) break;
        nodesDestroyNode((SNode*)pSubplan->pNode);
        pSubplan->pNode = pPartAgg;
      }
      code = nodesListMakeStrictAppendList(&pInfo->pSubplan->pChildren, pAgg->pTsmaSubplans);
      pMergeNode->numOfSubplans = LIST_LENGTH(pInfo->pSubplan->pChildren) + 1;
    }
    pMergeNode->srcEndGroupId = pCxt->groupId;
  }

  if (code == TSDB_CODE_SUCCESS) {
    code = nodesListMakeAppend(&pInfo->pSubplan->pChildren, (SNode*)pFirstScanSubplan);
  }

  if (code && pFirstScanSubplan) {
    nodesDestroyNode((SNode*)pFirstScanSubplan);
  }

  pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);
  return code;
}

static int32_t stbSplSplitAggNodeForCrossTable(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SLogicNode* pPartAgg = NULL;
  int32_t     code = splCreatePartAggNode((SAggLogicNode*)pInfo->pSplitNode, splParaExecution(pCxt), &pPartAgg);
  if (TSDB_CODE_SUCCESS == code) {
    // if slimit was pushed down to agg, agg will be pipelined mode, add sort merge before parent agg
    if (pInfo->pSplitNode->forceCreateNonBlockingOptr)
      code = stbSplAggNodeCreateMerge(pCxt, pInfo, pPartAgg);
    else {
      code = stbSplCreateExchangeNode(pCxt, pInfo->pSplitNode, pPartAgg);
    }
  } else {
    nodesDestroyNode((SNode*)pPartAgg);
  }

  SLogicSubplan* pScanSubplan = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    pScanSubplan = splCreateScanSubplan(pCxt, pPartAgg, SPLIT_FLAG_STABLE_SPLIT);
    if (!pScanSubplan) code = terrno;
  }

  if (code == TSDB_CODE_SUCCESS) {
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren, (SNode*)pScanSubplan);
  }

  pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);
  return code;
}

static int32_t stbSplSplitAggNode(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  if (LIST_LENGTH(((SAggLogicNode*)pInfo->pSplitNode)->pTsmaSubplans) > 0) {
    return stbSplSplitAggNodeForCrossTableMulSubplan(pCxt, pInfo);
  }
  if (isPartTableAgg((SAggLogicNode*)pInfo->pSplitNode)) {
    return stbSplSplitAggNodeForPartTable(pCxt, pInfo);
  }
  return stbSplSplitAggNodeForCrossTable(pCxt, pInfo);
}

static int32_t stbSplSplitTableFunc(SSplitContext* pCxt,
                                    SStableSplitInfo* pInfo) {
  SLogicNode* pNode = pInfo->pSplitNode;
  SExchangeLogicNode* pExchange = NULL;
  PLAN_ERR_RET(splCreateExchangeNode(pCxt, pNode, &pExchange));

  if (QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC == nodeType(pNode)) {
    SScanLogicNode* pScan =
        (SScanLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    pScan->groupSort = true;
    pExchange->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
    pExchange->node.outputTsOrder = TSDB_ORDER_NONE;
  }

  int32_t code = replaceLogicNode(pInfo->pSubplan, pNode, &pExchange->node);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pExchange);
    return code;
  }
  SLogicSubplan* pChild =
      splCreateScanSubplan(pCxt, pNode, SPLIT_FLAG_STABLE_SPLIT);
  if (!pChild) {
    code = terrno;
    nodesDestroyNode((SNode*)pNode);
  } else {
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)pChild);
  }
  if (TSDB_CODE_SUCCESS != code) {
    pInfo->pSplitNode = NULL;
    return code;
  }
  if (QUERY_NODE_LOGIC_PLAN_INTERP_FUNC == nodeType(pNode)) {
    pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  } else {
    splSetSubplanType(pInfo->pSubplan);
  }
  ++pCxt->groupId;
  return TSDB_CODE_SUCCESS;
}

static int32_t stbSplCreateColumnNode(SExprNode* pExpr, SNode** ppNode) {
  SColumnNode* pCol = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) {
    return code;
  }
  if (QUERY_NODE_COLUMN == nodeType(pExpr)) {
    tstrncpy(pCol->dbName, ((SColumnNode*)pExpr)->dbName, TSDB_DB_NAME_LEN);
    tstrncpy(pCol->tableName, ((SColumnNode*)pExpr)->tableName, TSDB_TABLE_NAME_LEN);
    tstrncpy(pCol->tableAlias, ((SColumnNode*)pExpr)->tableAlias, TSDB_TABLE_NAME_LEN);
    tstrncpy(pCol->colName, ((SColumnNode*)pExpr)->colName, TSDB_COL_NAME_LEN);
  } else {
    tstrncpy(pCol->colName, pExpr->aliasName, TSDB_COL_NAME_LEN);
  }
  tstrncpy(pCol->node.aliasName, pExpr->aliasName, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.userAlias, pExpr->userAlias, TSDB_COL_NAME_LEN);
  pCol->node.resType = pExpr->resType;
  *ppNode = (SNode*)pCol;
  return code;
}

static int32_t stbSplCreateOrderByExpr(SOrderByExprNode* pSortKey, SNode* pCol, SNode** ppNode) {
  SOrderByExprNode* pOutput = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_ORDER_BY_EXPR, (SNode**)&pOutput);
  if (NULL == pOutput) {
    return code;
  }
  pOutput->pExpr = NULL;
  code = nodesCloneNode(pCol, &pOutput->pExpr);
  if (NULL == pOutput->pExpr) {
    nodesDestroyNode((SNode*)pOutput);
    return code;
  }
  pOutput->order = pSortKey->order;
  pOutput->nullOrder = pSortKey->nullOrder;
  pOutput->isWindowKey = pSortKey->isWindowKey;
  pOutput->isQueryPartitionKey = pSortKey->isQueryPartitionKey;
  *ppNode = (SNode*)pOutput;
  return code;
}

static int32_t stbSplCreateMergeKeys(SNodeList* pSortKeys, SNodeList* pTargets, SNodeList** pOutput) {
  int32_t    code = TSDB_CODE_SUCCESS;
  SNodeList* pMergeKeys = NULL;
  SNode*     pNode = NULL;
  FOREACH(pNode, pSortKeys) {
    SOrderByExprNode* pSortKey = (SOrderByExprNode*)pNode;
    SExprNode*        pSortExpr = (SExprNode*)pSortKey->pExpr;
    SNode*            pTarget = NULL;
    bool              found = false;
    FOREACH(pTarget, pTargets) {
      if ((QUERY_NODE_COLUMN == nodeType(pSortExpr) && nodesEqualNode((SNode*)pSortExpr, pTarget)) || 
          (0 == strcmp(pSortExpr->aliasName, ((SColumnNode*)pTarget)->colName))) {
        SNode* pNew = NULL;
        code = stbSplCreateOrderByExpr(pSortKey, pTarget, &pNew);
        if (TSDB_CODE_SUCCESS == code) {
          code = nodesListMakeStrictAppend(&pMergeKeys, pNew);
        }
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
        found = true;
      }
    }
    if (TSDB_CODE_SUCCESS == code && !found) {
      SNode* pCol = NULL;
      code = stbSplCreateColumnNode(pSortExpr, &pCol);
      if (TSDB_CODE_SUCCESS == code) {
        SNode* pNew = NULL;
        code = stbSplCreateOrderByExpr(pSortKey, pCol, &pNew);
        if (TSDB_CODE_SUCCESS == code) {
          code = nodesListMakeStrictAppend(&pMergeKeys, pNew);
        }
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesListStrictAppend(pTargets, pCol);
      } else {
        nodesDestroyNode(pCol);
      }
    }
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pOutput = pMergeKeys;
  } else {
    nodesDestroyList(pMergeKeys);
  }
  return code;
}

int32_t splCreatePartSortNode(SSortLogicNode* pSort, SLogicNode** pOutputPartSort,
                                        SNodeList** pOutputMergeKeys) {
  SNodeList* pSortKeys = pSort->pSortKeys;
  pSort->pSortKeys = NULL;
  SNodeList* pChildren = pSort->node.pChildren;
  pSort->node.pChildren = NULL;

  int32_t         code = TSDB_CODE_SUCCESS;
  SSortLogicNode* pPartSort = NULL;
  code = nodesCloneNode((SNode*)pSort, (SNode**)&pPartSort);

  SNodeList* pMergeKeys = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    pPartSort->node.pChildren = pChildren;
    splSetParent((SLogicNode*)pPartSort);
    pPartSort->pSortKeys = pSortKeys;
    pPartSort->groupSort = pSort->groupSort;
    code = stbSplCreateMergeKeys(pPartSort->pSortKeys, pPartSort->node.pTargets, &pMergeKeys);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pOutputPartSort = (SLogicNode*)pPartSort;
    *pOutputMergeKeys = pMergeKeys;
  } else {
    nodesDestroyNode((SNode*)pPartSort);
    nodesDestroyList(pMergeKeys);
  }

  return code;
}

static void stbSplSetScanPartSort(SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    if (NULL != pScan->pGroupTags) {
      pScan->groupSort = true;
    }
  } else {
    if (1 == LIST_LENGTH(pNode->pChildren)) {
      stbSplSetScanPartSort((SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
    }
  }
}

static int32_t stbSplSplitSortNode(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SLogicNode* pPartSort = NULL;
  SNodeList*  pMergeKeys = NULL;
  bool        groupSort = ((SSortLogicNode*)pInfo->pSplitNode)->groupSort;
  int32_t     code = splCreatePartSortNode((SSortLogicNode*)pInfo->pSplitNode, &pPartSort, &pMergeKeys);
  if (TSDB_CODE_SUCCESS == code) {
    code = stbSplCreateMergeNode(pCxt, pInfo->pSubplan, pInfo->pSplitNode, pMergeKeys, pPartSort, groupSort, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    nodesDestroyNode((SNode*)pInfo->pSplitNode);
    pInfo->pSplitNode = NULL;
    if (groupSort) {
      stbSplSetScanPartSort(pPartSort);
    }
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pPartSort, SPLIT_FLAG_STABLE_SPLIT));
  }
  pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);
  return code;
}

static int32_t stbSplGetSplitNodeForScan(SStableSplitInfo* pInfo, SLogicNode** pSplitNode) {
  *pSplitNode = pInfo->pSplitNode;
  if (NULL != pInfo->pSplitNode->pParent && 
      QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pInfo->pSplitNode->pParent) &&
      NULL == pInfo->pSplitNode->pParent->pLimit && NULL == pInfo->pSplitNode->pParent->pSlimit && 
      !((SProjectLogicNode*)pInfo->pSplitNode->pParent)->inputIgnoreGroup) {
    *pSplitNode = pInfo->pSplitNode->pParent;
    if (NULL != pInfo->pSplitNode->pLimit) {
      (*pSplitNode)->pLimit = NULL;
      int32_t code = nodesCloneNode(pInfo->pSplitNode->pLimit, &(*pSplitNode)->pLimit);
      if (NULL == (*pSplitNode)->pLimit) {
        return code;
      }
      SLimitNode* pLimit = (SLimitNode*)pInfo->pSplitNode->pLimit;
      if (limitHasFiniteRows(pInfo->pSplitNode->pLimit) && pLimit->offset) {
        pLimit->limit->datum.i += pLimit->offset->datum.i;
        pLimit->offset->datum.i = 0;
      } else if (!limitHasFiniteRows(pInfo->pSplitNode->pLimit)) {
        nodesDestroyNode(pInfo->pSplitNode->pLimit);
        pInfo->pSplitNode->pLimit = NULL;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * A query whose whole plan is one native super-table scan needs no client-facing merge
 * exchange. Every vgroup scan produces one ordered stream of its own; the scheduler fetches
 * them all and their union is the answer. Keeping the exchange would funnel every row through
 * one task on one vnode, which is the bottleneck of a full-table scan.
 *
 * The scan then stays the root of its subplan and the split only binds its vgroups, exactly
 * what the exchange path's child scan subplan would have carried. Only the unambiguous shape
 * is taken here: the root query unit (a subquery result is consumed through a single task
 * endpoint), the scan at the root of its subplan with nothing above it, no limit (the exchange
 * is what would enforce one limit across all vgroups), and no partition tags (a group-ordered
 * merge needs the merge scan).
 */
static bool splSuperScanKeepsClientStreams(const SSplitContext* pCxt, const SStableSplitInfo* pInfo,
                                           const SLogicNode* pSplitNode) {
  if (NULL == pCxt || NULL == pCxt->pPlanCxt || NULL == pInfo || NULL == pInfo->pSubplan ||
      NULL == pSplitNode || pInfo->pSubplan->pNode != pSplitNode) {
    return false;
  }
  /*
   * Multi-root scan streams are a parallel-execution topology: the scheduler had to learn to
   * fetch several sources and the client to pipeline them. A serial query keeps the original
   * exchange path, where one vnode merges the vgroup streams before they reach the client.
   */
  if (!pCxt->pPlanCxt->paraExecution) {
    return false;
  }
  if (-1 != pCxt->pPlanCxt->subqueryIndex || inStreamCalcClause(pCxt->pPlanCxt) ||
      inStreamTriggerClause(pCxt->pPlanCxt)) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pSplitNode) || NULL != pSplitNode->pParent ||
      NULL != pSplitNode->pLimit || NULL != pSplitNode->pSlimit) {
    return false;
  }
  const SScanLogicNode* pScan = (const SScanLogicNode*)pSplitNode;
  /* A scan that was promoted to the query's sequencing operator (its sort was absorbed) owes
   * the client one globally ordered stream; separate per-vgroup streams would interleave. */
  if (pScan->sortPrimaryKey) {
    return false;
  }
  return SCAN_TYPE_TABLE == pScan->scanType && TSDB_SUPER_TABLE == pScan->tableType &&
         NULL == pScan->pGroupTags && !pScan->groupSort && NULL != pScan->pVgroupList &&
         pScan->pVgroupList->numOfVgroups > 1;
}

static int32_t stbSplSplitScanNodeWithoutPartTags(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SLogicNode* pSplitNode = NULL;
  int32_t     code = stbSplGetSplitNodeForScan(pInfo, &pSplitNode);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (splSuperScanKeepsClientStreams(pCxt, pInfo, pSplitNode)) {
    /* The scan itself is the unit root's node: it keeps the vgroups and the scheduler reads one
     * stream per vgroup. No child subplan is created, so no group id is consumed. */
    splSetSubplanVgroups(pInfo->pSubplan, pSplitNode);
    pInfo->pSubplan->subplanType = SUBPLAN_TYPE_SCAN;
    SPLIT_FLAG_SET_MASK(pInfo->pSubplan->splitFlag, SPLIT_FLAG_STABLE_SPLIT);
    planDebug("QID:0x%" PRIx64 ", super-table scan keeps one client stream per vgroup, groupId:%d, vgroups:%d",
              pCxt->queryId, pInfo->pSubplan->id.groupId,
              pInfo->pSubplan->pVgroupList == NULL ? 0 : pInfo->pSubplan->pVgroupList->numOfVgroups);
    return TSDB_CODE_SUCCESS;
  }
  code = splCreateExchangeNodeForSubplan(pCxt, pInfo->pSubplan, pSplitNode, pInfo->pSubplan->subplanType, false,
                                         false);
  if (TSDB_CODE_SUCCESS == code) {
    splSetSubplanType(pInfo->pSubplan);
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pSplitNode, SPLIT_FLAG_STABLE_SPLIT));
  }
  ++(pCxt->groupId);
  return code;
}

static int32_t stbSplSplitScanNodeWithPartTags(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SLogicNode* pSplitNode = NULL;
  int32_t     code = stbSplGetSplitNodeForScan(pInfo, &pSplitNode);
  if (TSDB_CODE_SUCCESS == code) {
    bool needSort = true;
    if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pSplitNode) && !pSplitNode->pLimit && !pSplitNode->pSlimit) {
      needSort = !((SProjectLogicNode*)pSplitNode)->ignoreGroupId;
    }
    code = stbSplCreateMergeNode(pCxt, pInfo->pSubplan, pSplitNode, NULL, pSplitNode, needSort, needSort);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pSplitNode, SPLIT_FLAG_STABLE_SPLIT));
  }
  pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);
  return code;
}

int32_t stbSplFindPrimaryKeyFromScan(SScanLogicNode* pScan, SNode** ppNode) {
  bool   find = false;
  SNode* pCol = NULL;
  FOREACH(pCol, pScan->pScanCols) {
    if (PRIMARYKEY_TIMESTAMP_COL_ID == ((SColumnNode*)pCol)->colId) {
      find = true;
      break;
    }
  }
  if (!find) {
    *ppNode = NULL;
    return TSDB_CODE_SUCCESS;
  }
  SNode* pTarget = NULL;
  FOREACH(pTarget, pScan->node.pTargets) {
    if (nodesEqualNode(pTarget, pCol)) {
      *ppNode = pCol;
      return TSDB_CODE_SUCCESS;
    }
  }
  SNode* pNew = NULL;
  int32_t code = nodesCloneNode(pCol, &pNew);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListStrictAppend(pScan->node.pTargets, pNew);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *ppNode = pCol;
  }
  return code;
}

int32_t stbSplFindPkFromScan(SScanLogicNode* pScan, SNode** ppNode) {
  int32_t code = 0;
  bool   find = false;
  SNode* pCol = NULL;
  FOREACH(pCol, pScan->pScanCols) {
    if (((SColumnNode*)pCol)->isPk && PRIMARYKEY_TIMESTAMP_COL_ID != ((SColumnNode*)pCol)->colId) {
      find = true;
      break;
    }
  }
  if (!find) {
    *ppNode = NULL;
    return code;
  }
  SNode* pTarget = NULL;
  FOREACH(pTarget, pScan->node.pTargets) {
    if (nodesEqualNode(pTarget, pCol)) {
      *ppNode = pCol;
      return code;
    }
  }
  SNode* pNew = NULL;
  code = nodesCloneNode(pCol, &pNew);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListStrictAppend(pScan->node.pTargets, pNew);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *ppNode = pCol;
  }
  return code;
}

static int32_t stbSplCreateMergeScanNode(SScanLogicNode* pScan, SLogicNode** pOutputMergeScan,
                                         SNodeList** pOutputMergeKeys) {
  SNodeList* pChildren = pScan->node.pChildren;
  pScan->node.pChildren = NULL;

  int32_t         code = TSDB_CODE_SUCCESS;
  SScanLogicNode* pMergeScan = NULL;
  code = nodesCloneNode((SNode*)pScan, (SNode**)&pMergeScan);

  SNodeList* pMergeKeys = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    planPromoteScanToTableMerge(pMergeScan, pMergeScan->node.requireDataOrder, pMergeScan->node.resultDataOrder);
    pMergeScan->node.pChildren = pChildren;
    splSetParent((SLogicNode*)pMergeScan);

    SNode* pTs = NULL;
    code = stbSplFindPrimaryKeyFromScan(pMergeScan, &pTs);
    if (TSDB_CODE_SUCCESS == code) {
      code = stbSplCreateMergeKeysByPrimaryKey(pTs, pMergeScan->scanSeq[0] > 0 ? ORDER_ASC : ORDER_DESC, &pMergeKeys);
    }
    SNode* pPk = NULL;
    if (TSDB_CODE_SUCCESS == code) {
      code = stbSplFindPkFromScan(pMergeScan, &pPk);
    }
    if (TSDB_CODE_SUCCESS == code && NULL != pPk) {
      code = stbSplCreateMergeKeysByExpr(pPk, pMergeScan->scanSeq[0] > 0 ? ORDER_ASC : ORDER_DESC, &pMergeKeys);
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pOutputMergeScan = (SLogicNode*)pMergeScan;
    *pOutputMergeKeys = pMergeKeys;
  } else {
    nodesDestroyNode((SNode*)pMergeScan);
    nodesDestroyList(pMergeKeys);
  }

  return code;
}

static int32_t stbSplSplitMergeScanNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SScanLogicNode* pScan,
                                        bool groupSort, SStableSplitInfo* pInfo) {
  SLogicNode* pMergeScan = NULL;
  SNodeList*  pMergeKeys = NULL;
  int32_t     code = stbSplCreateMergeScanNode(pScan, &pMergeScan, &pMergeKeys);
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != pMergeScan->pLimit) {
      if (limitHasFiniteRows(pMergeScan->pLimit) && ((SLimitNode*)pMergeScan->pLimit)->offset) {
        ((SLimitNode*)pMergeScan->pLimit)->limit->datum.i += ((SLimitNode*)pMergeScan->pLimit)->offset->datum.i;
        ((SLimitNode*)pMergeScan->pLimit)->offset->datum.i = 0;
      } else if (!limitHasFiniteRows(pMergeScan->pLimit)) {
        nodesDestroyNode(pMergeScan->pLimit);
        pMergeScan->pLimit = NULL;
      }
    }
    code = stbSplCreateMergeNode(pCxt, pSubplan, (SLogicNode*)pScan, pMergeKeys, pMergeScan, groupSort, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if ((void*)pInfo->pSplitNode == (void*)pScan) {
      pInfo->pSplitNode = NULL;
    }
    nodesDestroyNode((SNode*)pScan);
    // The split replaced the original scan in the parent subplan with a
    // merge/exchange structure. Re-evaluate the parent subplan type now so
    // scheduler binding follows the remaining real scan leaves.
    splSetSubplanType(pSubplan);
    code = nodesListMakeStrictAppend(&pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pMergeScan, SPLIT_FLAG_STABLE_SPLIT));
  }
  ++(pCxt->groupId);
  return code;
}

static int32_t stbSplSplitExternalScanNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SScanLogicNode* pScan,
                                           SStableSplitInfo* pInfo) {
  int32_t code = splCreateExchangeNodeForSubplan(pCxt, pSubplan, (SLogicNode*)pScan, pSubplan->subplanType, false,
                                                 false);
  if (TSDB_CODE_SUCCESS == code) {
    if ((void*)pInfo->pSplitNode == (void*)pScan) {
      pInfo->pSplitNode = NULL;
    }
    // Keep the external scan as an external-scan child subplan. Rewriting it
    // to TABLE_MERGE would switch it onto vnode execution semantics and lose
    // the federated scheduling path.
    splSetSubplanType(pSubplan);
    code = nodesListMakeStrictAppend(&pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, (SLogicNode*)pScan, SPLIT_FLAG_STABLE_SPLIT));
  }
  ++(pCxt->groupId);
  return code;
}

static int32_t stbSplSplitScanNode(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  SScanLogicNode* pScan = (SScanLogicNode*)pInfo->pSplitNode;
  if (SCAN_TYPE_TABLE_MERGE == pScan->scanType) {
    pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
    return stbSplSplitMergeScanNode(pCxt, pInfo->pSubplan, pScan, true, pInfo);
  }
  if (NULL != pScan->pGroupTags) {
    return stbSplSplitScanNodeWithPartTags(pCxt, pInfo);
  }
  return stbSplSplitScanNodeWithoutPartTags(pCxt, pInfo);
}

/**
 * Split TagRefSource node across multiple vgroups
 * TagRefSource scans tags from a source table that may be distributed across multiple vgroups
 * Similar to stbSplSplitScanNodeWithoutPartTags, but for TagRefSource nodes.
 *
 * NOTE: TagRefSource nodes under VirtualScan are NOT split here.
 * stbSplIsMultiVgroupTagRefSource() returns false for such nodes, so this function
 * is only called for TagRefSource nodes that are NOT children of VirtualScan.
 * TagRefSource nodes under VirtualScan are handled by VirtualtableSplit.
 */
static int32_t stbSplSplitTagRefSourceNode(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  STagRefSourceLogicNode* pTagRefSource = (STagRefSourceLogicNode*)pInfo->pSplitNode;
  int32_t code = TSDB_CODE_SUCCESS;

  // Create exchange node for the TagRefSource
  // This allows merging results from multiple vgroups
  code = splCreateExchangeNodeForSubplan(pCxt, pInfo->pSubplan, (SLogicNode*)pTagRefSource,
                                         pInfo->pSubplan->subplanType, false, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  // Set subplan type to MERGE since we now have an exchange node
  splSetSubplanType(pInfo->pSubplan);

  // Create scan subplan for the TagRefSource
  // Each vgroup will be handled independently during execution
  SLogicSubplan* pScanSubplan = splCreateScanSubplan(pCxt, (SLogicNode*)pTagRefSource, SPLIT_FLAG_STABLE_SPLIT);
  if (NULL == pScanSubplan) {
    return terrno;
  }

  // Add the new subplan as a child of the current subplan
  code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren, (SNode*)pScanSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pScanSubplan);
    return code;
  }

  // Increment groupId for the next split
  ++(pCxt->groupId);

  return code;
}

static int32_t stbSplSplitJoinNodeImpl(SSplitContext* pCxt, SLogicSubplan* pSubplan, SJoinLogicNode* pJoin, SStableSplitInfo* pInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pChild = NULL;
  FOREACH(pChild, pJoin->node.pChildren) {
    SLogicNode* pSplitChild = (SLogicNode*)pChild;
    if (QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType(pSplitChild) && 1 == LIST_LENGTH(pSplitChild->pChildren)) {
      pSplitChild = (SLogicNode*)nodesListGetNode(pSplitChild->pChildren, 0);
    }

    if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pSplitChild)) {
      if (((SScanLogicNode*)pSplitChild)->scanType == SCAN_TYPE_EXTERNAL) {
        code = stbSplSplitExternalScanNode(pCxt, pSubplan, (SScanLogicNode*)pSplitChild, pInfo);
      } else {
        code = stbSplSplitMergeScanNode(pCxt, pSubplan, (SScanLogicNode*)pSplitChild, pJoin->grpJoin ? true : false, pInfo);
      }
    } else if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pSplitChild)) {
      code = stbSplSplitJoinNodeImpl(pCxt, pSubplan, (SJoinLogicNode*)pSplitChild, pInfo);
    } else {
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  return code;
}

static int32_t stbSplSplitJoinNode(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  int32_t code = stbSplSplitJoinNodeImpl(pCxt, pInfo->pSubplan, (SJoinLogicNode*)pInfo->pSplitNode, pInfo);
  if (TSDB_CODE_SUCCESS == code) {
    //if (!pInfo->pSplitNode->dynamicOp) {
      pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
    //}
    //SPLIT_FLAG_SET_MASK(pInfo->pSubplan->splitFlag, SPLIT_FLAG_STABLE_SPLIT);
    pInfo->pSplitNode->splitDone = true;
  }
  return code;
}

static int32_t stbSplCreateMergeKeysForPartitionNode(SLogicNode* pPart, SNodeList** pMergeKeys) {
  SScanLogicNode* pScan = (SScanLogicNode*)nodesListGetNode(pPart->pChildren, 0);
  SNode*          pPK = NULL;
  SNode*          pPrimaryKey = NULL;
  int32_t code = stbSplFindPrimaryKeyFromScan(pScan, &pPK);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pPK, &pPrimaryKey);
  }
  if (NULL == pPrimaryKey) {
    return code;
  }
  code = nodesListStrictAppend(pPart->pTargets, pPrimaryKey);
  if (TSDB_CODE_SUCCESS == code) {
    code = stbSplCreateMergeKeysByPrimaryKey(pPrimaryKey, pScan->scanSeq[0] > 0 ? ORDER_ASC : ORDER_DESC, pMergeKeys);
  }
  return code;
}

static bool stbSplIsPhasedColumnPartition(SLogicNode* pNode) {
  if (NULL == pNode ||
      QUERY_NODE_LOGIC_PLAN_PARTITION != nodeType(pNode) ||
      NULL == pNode->pParent ||
      QUERY_NODE_LOGIC_PLAN_INTERP_FUNC != nodeType(pNode->pParent)) {
    return false;
  }

  SPartitionLogicNode* pPartition = (SPartitionLogicNode*)pNode;
  SInterpFuncLogicNode* pInterp =
      (SInterpFuncLogicNode*)pNode->pParent;
  return pPartition->phasedMode &&
         INTERP_MODE_MULTI_GROUP == pInterp->interpMode &&
         partitionKeysAreOrdinaryColumns(pPartition->pPartitionKeys);
}

static int32_t stbSplSplitPartitionNode(SSplitContext* pCxt, SStableSplitInfo* pInfo) {
  if (stbSplIsPhasedColumnPartition(pInfo->pSplitNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)nodesListGetNode(
        pInfo->pSplitNode->pChildren, 0);
    return stbSplSplitMergeScanNode(
        pCxt, pInfo->pSubplan, pScan, false, pInfo);
  }

  int32_t    code = TSDB_CODE_SUCCESS;
  SNodeList* pMergeKeys = NULL;
  if (pInfo->pSplitNode->requireDataOrder >= DATA_ORDER_LEVEL_IN_GROUP) {
    code = stbSplCreateMergeKeysForPartitionNode(pInfo->pSplitNode, &pMergeKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = stbSplCreateMergeNode(pCxt, pInfo->pSubplan, pInfo->pSplitNode, pMergeKeys, pInfo->pSplitNode, true, true);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pInfo->pSubplan->pChildren,
                                     (SNode*)splCreateScanSubplan(pCxt, pInfo->pSplitNode, SPLIT_FLAG_STABLE_SPLIT));
  }
  pInfo->pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);
  return code;
}

static int32_t stableSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  if (pCxt->pPlanCxt->rSmaQuery) {
    return TSDB_CODE_SUCCESS;
  }

  SStableSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, SPLIT_FLAG_STABLE_SPLIT, (FSplFindSplitNode)stbSplFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  switch (nodeType(info.pSplitNode)) {
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      code = stbSplSplitScanNode(pCxt, &info);
      break;
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE:
      code = stbSplSplitTagRefSourceNode(pCxt, &info);
      break;
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      code = stbSplSplitJoinNode(pCxt, &info);
      break;
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      code = stbSplSplitPartitionNode(pCxt, &info);
      break;
    case QUERY_NODE_LOGIC_PLAN_AGG:
      // A parallel aggregate is rewritten into its exchange topology by the
      // parallel stage before the split runs, and is marked splitDone there.
      // Anything reaching this point is an ordinary aggregate split.
      code = stbSplSplitAggNode(pCxt, &info);
      break;
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      code = stbSplSplitWindowNode(pCxt, &info);
      break;
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
      code = stbSplSplitTableFunc(pCxt, &info);
      break;
    case QUERY_NODE_LOGIC_PLAN_SORT:
      code = stbSplSplitSortNode(pCxt, &info);
      break;
    default:
      break;
  }

  if (info.pSplitNode && !inStreamTriggerClause(pCxt->pPlanCxt) && !inStreamCalcClause(pCxt->pPlanCxt)) {
    info.pSplitNode->splitDone = true;
  }
  pCxt->split = true;
  return code;
}

typedef struct SJoinParallelSplitInfo {
  SLogicSubplan* pSubplan;
  SJoinLogicNode* pJoin;
} SJoinParallelSplitInfo;

static bool joinParSplNodeDependent(const SLogicNode* pNode) {
  if (pNode->dynamicOp ||
      QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pNode)) return true;
  bool dependent = false;
  planWalkLogicExprFields((SLogicNode*)pNode, splCheckRuntimeDependency,
                            &dependent);
  return dependent;
}

static bool joinParSplTreeIndependent(const SLogicNode* pNode) {
  if (joinParSplNodeDependent(pNode)) return false;
  // An existing Exchange already supplies an independent task's output.
  if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType(pNode)) return true;
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (!joinParSplTreeIndependent((SLogicNode*)pChild)) return false;
  }
  return true;
}

static bool joinParSplInputHasJoin(const SLogicNode* pNode) {
  while (NULL != pNode) {
    if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pNode)) return true;
    if (1 != LIST_LENGTH(pNode->pChildren)) return false;
    switch (nodeType(pNode)) {
      case QUERY_NODE_LOGIC_PLAN_PROJECT:
      case QUERY_NODE_LOGIC_PLAN_SORT:
      case QUERY_NODE_LOGIC_PLAN_PARTITION:
        pNode = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
        break;
      default:
        return false;
    }
  }
  return false;
}

static bool joinParSplOtherConsumer(SLogicNode* pNode,
                                    const SLogicNode* pInput, int32_t groupId) {
  if (pNode == pInput) return false;
  if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType(pNode) ||
      QUERY_NODE_LOGIC_PLAN_MERGE == nodeType(pNode)) {
    return splIsChildSubplan(pNode, groupId);
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (joinParSplOtherConsumer((SLogicNode*)pChild, pInput, groupId)) {
      return true;
    }
  }
  return false;
}

static bool joinParSplCanMoveDependencies(SLogicSubplan* pSubplan,
                                         SLogicNode* pInput) {
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    int32_t groupId = ((SLogicSubplan*)pChild)->id.groupId;
    if (splIsChildSubplan(pInput, groupId) &&
        joinParSplOtherConsumer(pSubplan->pNode, pInput, groupId)) {
      // splMountSubplan moves ownership; shared producers need a DAG rewrite.
      return false;
    }
  }
  return true;
}

static bool joinParSplFindInTree(SLogicSubplan* pSubplan, SLogicNode* pNode,
                                 SJoinParallelSplitInfo* pInfo) {
  if (joinParSplNodeDependent(pNode) ||
      QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType(pNode)) return false;
  if (!pNode->splitDone && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pNode) &&
      2 == LIST_LENGTH(pNode->pChildren)) {
    SLogicNode* pLeft =
        (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    SLogicNode* pRight =
        (SLogicNode*)nodesListGetNode(pNode->pChildren, 1);
    if (joinParSplInputHasJoin(pLeft) && joinParSplInputHasJoin(pRight) &&
        joinParSplTreeIndependent(pNode) &&
        joinParSplCanMoveDependencies(pSubplan, pLeft) &&
        joinParSplCanMoveDependencies(pSubplan, pRight)) {
      pInfo->pJoin = (SJoinLogicNode*)pNode;
      pInfo->pSubplan = pSubplan;
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (joinParSplFindInTree(pSubplan, (SLogicNode*)pChild, pInfo)) return true;
  }
  return false;
}

static bool joinParSplFind(SLogicSubplan* pSubplan,
                           SJoinParallelSplitInfo* pInfo) {
  if (joinParSplFindInTree(pSubplan, pSubplan->pNode, pInfo)) return true;
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (joinParSplFind((SLogicSubplan*)pChild, pInfo)) return true;
  }
  return false;
}

static int32_t joinParSplExtractInput(SSplitContext* pCxt,
                                     SJoinParallelSplitInfo* pInfo,
                                     int32_t side) {
  SLogicNode* pInput =
      (SLogicNode*)nodesListGetNode(pInfo->pJoin->node.pChildren, side);
  PLAN_ERR_RET(splCreateExchangeNodeForSubplan(pCxt, pInfo->pSubplan, pInput,
                                              pInfo->pSubplan->subplanType,
                                              false, false));
  SLogicNode* pExchange =
      (SLogicNode*)nodesListGetNode(pInfo->pJoin->node.pChildren, side);
  pExchange->groupAction = pInput->groupAction;

  // Only detach after replacement: splCreateSubplan clears the input parent.
  SLogicSubplan* pProducer = NULL;
  int32_t code = splCreateSubplan(pCxt, pInput, &pProducer);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pInput);
    return code;
  }
  code = nodesListMakeAppend(&pInfo->pSubplan->pChildren, (SNode*)pProducer);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pProducer);
    return code;
  }
  // The parent now owns the producer, including partially moved dependencies
  // if mounting fails. The fresh group id cannot reference the producer itself.
  PLAN_ERR_RET(splMountSubplan(pProducer, pInfo->pSubplan->pChildren));
  splSetSubplanType(pInfo->pSubplan);
  ++pCxt->groupId;
  pCxt->split = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t joinParallelSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  const SPlanContext* pPlanCxt = pCxt->pPlanCxt;
  if (!planJoinParallelQuerySupported(pPlanCxt)) return TSDB_CODE_SUCCESS;
  SJoinParallelSplitInfo info = {0};
  // Later rules can mark nodes splitDone. Finish nested candidates now rather
  // than relying on the next outer split-rule round to find them.
  while (joinParSplFind(pSubplan, &info)) {
    PLAN_ERR_RET(joinParSplExtractInput(pCxt, &info, 0));
    PLAN_ERR_RET(joinParSplExtractInput(pCxt, &info, 1));
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct SSigTbJoinSplitInfo {
  SJoinLogicNode* pJoin;
  SLogicNode*     pSplitNode;
  SLogicSubplan*  pSubplan;
} SSigTbJoinSplitInfo;

static bool sigTbJoinSplNeedSplit(SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_JOIN != nodeType(pNode)) {
    return false;
  }

  SJoinLogicNode* pJoin = (SJoinLogicNode*)pNode;
  if (joinChildrenAreAllExternalScan(pJoin)) {
    return false;
  }
  if (!pJoin->isSingleTableJoin) {
    return false;
  }
  return QUERY_NODE_LOGIC_PLAN_EXCHANGE != nodeType(nodesListGetNode(pJoin->node.pChildren, 0)) &&
         QUERY_NODE_LOGIC_PLAN_EXCHANGE != nodeType(nodesListGetNode(pJoin->node.pChildren, 1));
}

static bool streamJoinLocalNodeHasRestrictions(const SLogicNode* pNode) {
  return pNode->dynamicOp || NULL != pNode->pLimit || NULL != pNode->pSlimit;
}

static bool streamJoinCanKeepRightLocal(const SPlanContext* pPlanCxt, const SJoinLogicNode* pJoin) {
  if (!pPlanCxt->streamCxt.isCalc || !pPlanCxt->streamCxt.enableMultiGroupCalc || !pJoin->multiGroupJoin ||
      !pJoin->isSingleTableJoin || JOIN_TYPE_INNER != pJoin->joinType || JOIN_STYPE_NONE != pJoin->subType ||
      (JOIN_ALGO_HASH != pJoin->joinAlgo && JOIN_ALGO_UNKNOWN != pJoin->joinAlgo) ||
      2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }

  const SLogicNode* pNode = (const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1);
  while (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pNode)) {
    if (streamJoinLocalNodeHasRestrictions(pNode) || 1 != LIST_LENGTH(pNode->pChildren) ||
        ((const SProjectLogicNode*)pNode)->isSetOpProj) {
      return false;
    }
    // Existing multi-group qualification preserves gid even when ordinary-query
    // projection flags request group clearing. Keep the project itself unchanged.
    pNode = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType(pNode) || streamJoinLocalNodeHasRestrictions(pNode) ||
      1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }

  const SWindowLogicNode* pWindow = (const SWindowLogicNode*)pNode;
  if (WINDOW_TYPE_EXTERNAL != pWindow->winType || !pWindow->isSingleTable || pWindow->extWinSplit ||
      pWindow->indefRowsFunc || pWindow->calcWithPartition || pWindow->needGroupSort ||
      (0 != pWindow->windowAlgo && EXTERNAL_ALGO_HASH != pWindow->windowAlgo) ||
      (EXT_WIN_INPUT_WINDOW_BOUND != pWindow->extWinInputMode && EXT_WIN_INPUT_BROADCAST != pWindow->extWinInputMode)) {
    return false;
  }
  SNode* pFuncNode = NULL;
  FOREACH(pFuncNode, pWindow->pFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
      return false;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
    // Distributed windows carry extWinSplit; partial/merge functions also retain
    // their original function identity. Neither represents complete local work.
    if (pFunc->hasOriginalFunc || pFunc->isDistinct || fmIsIndefiniteRowsFunc(pFunc->funcId)) {
      return false;
    }
  }

  pNode = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pNode) || streamJoinLocalNodeHasRestrictions(pNode) ||
      0 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
  if (SCAN_TYPE_EXTERNAL == pScan->scanType || SP_PARTITION_ROWS == pScan->placeholderType ||
      pScan->virtualStableScan) {
    return false;
  }
  // A tbname placeholder may route different trigger groups to different vnodes.
  // Its vgroup-list length does not make the per-window scan a multi-table scan.
  return TSDB_NORMAL_TABLE == pScan->tableType || TSDB_CHILD_TABLE == pScan->tableType ||
         (TSDB_SUPER_TABLE == pScan->tableType &&
          (SP_PARTITION_TBNAME == pScan->placeholderType || pScan->phTbnameScan));
}

static bool sigTbJoinSplFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                      SSigTbJoinSplitInfo* pInfo) {
  if (sigTbJoinSplNeedSplit(pNode)) {
    if (streamJoinCanKeepRightLocal(pCxt->pPlanCxt, (const SJoinLogicNode*)pNode)) {
      return false;
    }
    pInfo->pJoin = (SJoinLogicNode*)pNode;
    pInfo->pSplitNode = (SLogicNode*)nodesListGetNode(pNode->pChildren, 1);
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t singleTableJoinSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  SSigTbJoinSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)sigTbJoinSplFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }
  bool hasScan = checkScanLogicNode((SLogicNode*)nodesListGetNode(info.pJoin->node.pChildren, 0));
  int32_t code = splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, info.pSplitNode,
                                                 hasScan ? SUBPLAN_TYPE_SCAN : SUBPLAN_TYPE_MERGE, false, false);
  if (TSDB_CODE_SUCCESS == code) {
    SLogicSubplan* pChild = splCreateScanSubplan(pCxt, info.pSplitNode, 0);
    if (NULL == pChild) {
      code = terrno;
      nodesDestroyNode((SNode*)info.pSplitNode);
      return code;
    }
    // Earlier parallel cuts can leave the split input with only an Exchange (the scan moved
    // into its own parallel producer subplan below it), so it is no longer a scan subplan.
    if (joinParSplInputHasJoin(info.pSplitNode) || !splHasScan(info.pSplitNode)) {
      splSetSubplanType(pChild);
    }
    code = nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)pChild);
    if (TSDB_CODE_SUCCESS == code) {
      code = splMountSubplan(pChild, info.pSubplan->pChildren);
    }
  }
  ++(pCxt->groupId);
  pCxt->split = true;
  return code;
}

static bool splNodeHasLocalBlockExchange(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType((const SNode*)pNode) &&
      ((const SExchangeLogicNode*)pNode)->localBlockExchange) {
    return true;
  }
  if (QUERY_NODE_LOGIC_PLAN_MERGE == nodeType((const SNode*)pNode) &&
      ((const SMergeLogicNode*)pNode)->localBlockExchange) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (splNodeHasLocalBlockExchange((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static int32_t unionSplitSubplan(SSplitContext* pCxt, SLogicSubplan* pUnionSubplan, SLogicNode* pSplitNode) {
  SNodeList* pSubplanChildren = pUnionSubplan->pChildren;
  pUnionSubplan->pChildren = NULL;

  int32_t code = TSDB_CODE_SUCCESS;

  SNode* pChild = NULL;
  FOREACH(pChild, pSplitNode->pChildren) {
    bool branchHasLocalBlock = splNodeHasLocalBlockExchange((const SLogicNode*)pChild);
    SLogicSubplan* pNewSubplan = NULL;
    code = splCreateSubplan(pCxt, (SLogicNode*)pChild, &pNewSubplan);
    if (TSDB_CODE_SUCCESS == code) {
      /*
       * A branch may already own a local block exchange (a parallel aggregate producer was cut
       * into it while the whole set operation still lived in this subplan). The new subplan now
       * hosts that exchange and must inherit the same-node pin.
       */
      pNewSubplan->execOnChildNode = branchHasLocalBlock;
      code = nodesListMakeStrictAppend(&pUnionSubplan->pChildren, (SNode*)pNewSubplan);
    }
    if (TSDB_CODE_SUCCESS == code) {
      REPLACE_NODE(NULL);
      code = splMountSubplan(pNewSubplan, pSubplanChildren);
    }
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    ++(pCxt->groupId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != pSubplanChildren) {
      if (pSubplanChildren->length > 0) {
        code = nodesListMakeStrictAppendList(&pUnionSubplan->pChildren, pSubplanChildren);
      } else {
        nodesDestroyList(pSubplanChildren);
      }
    }
    NODES_DESTORY_LIST(pSplitNode->pChildren);
    if (TSDB_CODE_SUCCESS == code) {
      pUnionSubplan->execOnChildNode = splNodeHasLocalBlockExchange(pUnionSubplan->pNode);
    }
  }
  return code;
}

typedef struct SUnionAllSplitInfo {
  SProjectLogicNode* pProject;
  SLogicSubplan*     pSubplan;
} SUnionAllSplitInfo;

static bool unAllSplFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                  SUnionAllSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pNode) && LIST_LENGTH(pNode->pChildren) > 1) {
    pInfo->pProject = (SProjectLogicNode*)pNode;
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t unAllSplCreateExchangeNode(SSplitContext* pCxt, int32_t startGroupId, SLogicSubplan* pSubplan,
                                          SProjectLogicNode* pProject) {
  SExchangeLogicNode* pExchange = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_EXCHANGE, (SNode**)&pExchange);
  if (NULL == pExchange) {
    return code;
  }
  pExchange->srcStartGroupId = startGroupId;
  pExchange->srcEndGroupId = pCxt->groupId - 1;
  pExchange->node.precision = pProject->node.precision;
  pExchange->node.pTargets = NULL;
  code = nodesCloneList(pProject->node.pTargets, &pExchange->node.pTargets);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pExchange);
    return code;
  }
  pExchange->node.pConditions = NULL;
  code = nodesCloneNode(pProject->node.pConditions, &pExchange->node.pConditions);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pExchange);
    return code;
  }
  TSWAP(pExchange->node.pLimit, pProject->node.pLimit);

  pSubplan->subplanType = SUBPLAN_TYPE_MERGE;

  if (NULL == pProject->node.pParent) {
    pSubplan->pNode = (SLogicNode*)pExchange;
    nodesDestroyNode((SNode*)pProject);
    return TSDB_CODE_SUCCESS;
  }

  SNode* pNode;
  FOREACH(pNode, pProject->node.pParent->pChildren) {
    if (nodesEqualNode(pNode, (SNode*)pProject)) {
      REPLACE_NODE(pExchange);
      nodesDestroyNode(pNode);
      return TSDB_CODE_SUCCESS;
    }
  }
  nodesDestroyNode((SNode*)pExchange);
  return TSDB_CODE_PLAN_INTERNAL_ERROR;
}

static int32_t unionAllSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  SUnionAllSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)unAllSplFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t startGroupId = pCxt->groupId;
  int32_t code = unionSplitSubplan(pCxt, info.pSubplan, (SLogicNode*)info.pProject);
  if (TSDB_CODE_SUCCESS == code) {
    code = unAllSplCreateExchangeNode(pCxt, startGroupId, info.pSubplan, info.pProject);
    if (TSDB_CODE_SUCCESS == code && info.pSubplan->execOnChildNode &&
        !splNodeHasLocalBlockExchange(info.pSubplan->pNode)) {
      info.pSubplan->execOnChildNode = false;
    }
  }
  pCxt->split = true;
  return code;
}

typedef struct SUnionDistinctSplitInfo {
  SAggLogicNode* pAgg;
  SLogicSubplan* pSubplan;
} SUnionDistinctSplitInfo;

static int32_t unDistSplCreateExchangeNode(SSplitContext* pCxt, int32_t startGroupId, SLogicSubplan* pSubplan,
                                           SAggLogicNode* pAgg) {
  SExchangeLogicNode* pExchange = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_EXCHANGE, (SNode**)&pExchange);
  if (NULL == pExchange) {
    return code;
  }
  pExchange->srcStartGroupId = startGroupId;
  pExchange->srcEndGroupId = pCxt->groupId - 1;
  pExchange->node.precision = pAgg->node.precision;
  pExchange->node.pTargets = NULL;
  code = nodesCloneList(pAgg->pGroupKeys, &pExchange->node.pTargets);
  if (NULL == pExchange->node.pTargets) {
    nodesDestroyNode((SNode*)pExchange);
    return code;
  }

  pSubplan->subplanType = SUBPLAN_TYPE_MERGE;

  return nodesListMakeStrictAppend(&pAgg->node.pChildren, (SNode*)pExchange);
}

static bool unDistSplFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                   SUnionDistinctSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType(pNode) && LIST_LENGTH(pNode->pChildren) > 1) {
    pInfo->pAgg = (SAggLogicNode*)pNode;
    if (!pInfo->pAgg->pGroupKeys) return false;
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t unionDistinctSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  SUnionDistinctSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)unDistSplFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t startGroupId = pCxt->groupId;
  int32_t code = unionSplitSubplan(pCxt, info.pSubplan, (SLogicNode*)info.pAgg);
  if (TSDB_CODE_SUCCESS == code) {
    code = unDistSplCreateExchangeNode(pCxt, startGroupId, info.pSubplan, info.pAgg);
    if (TSDB_CODE_SUCCESS == code && info.pSubplan->execOnChildNode &&
        !splNodeHasLocalBlockExchange(info.pSubplan->pNode)) {
      info.pSubplan->execOnChildNode = false;
    }
  }
  pCxt->split = true;
  return code;
}

typedef struct SInsertSelectSplitInfo {
  SLogicNode*    pQueryRoot;
  SLogicSubplan* pSubplan;
} SInsertSelectSplitInfo;

static bool insSelSplFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                   SInsertSelectSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY == nodeType(pNode) && 1 == LIST_LENGTH(pNode->pChildren) &&
      MODIFY_TABLE_TYPE_INSERT == ((SVnodeModifyLogicNode*)pNode)->modifyType) {
    pInfo->pQueryRoot = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t insertSelectSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  SInsertSelectSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, SPLIT_FLAG_INSERT_SPLIT, (FSplFindSplitNode)insSelSplFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  SLogicSubplan* pNewSubplan = NULL;
  SNodeList*     pSubplanChildren = info.pSubplan->pChildren;
  int32_t        code = splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, info.pQueryRoot, SUBPLAN_TYPE_MODIFY,
                                                         false, false);
  if (TSDB_CODE_SUCCESS == code) {
    code = splCreateSubplan(pCxt, info.pQueryRoot, &pNewSubplan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)pNewSubplan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = splMountSubplan(pNewSubplan, pSubplanChildren);
  }

  SPLIT_FLAG_SET_MASK(info.pSubplan->splitFlag, SPLIT_FLAG_INSERT_SPLIT);
  ++(pCxt->groupId);
  pCxt->split = true;
  return code;
}

typedef struct SVirtualTableSplitInfo {
  SVirtualScanLogicNode *pVirtual;
  SLogicSubplan          *pSubplan;
} SVirtualTableSplitInfo;

static bool virtualTableFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                      SVirtualTableSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN != nodeType(pNode) || 0 == LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  // Match only when at least one child still needs splitting
  // (is neither an Exchange node nor an external scan).
  SNode* pChild;
  FOREACH(pChild, pNode->pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType(pChild)) continue;
    if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild) &&
        ((SScanLogicNode*)pChild)->scanType == SCAN_TYPE_EXTERNAL) continue;
    pInfo->pVirtual = (SVirtualScanLogicNode*)pNode;
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static bool needProcessOneBlockEachTime(SVirtualScanLogicNode* pVirtual) {
  if (pVirtual->node.pParent && QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pVirtual->node.pParent)) {
    return true;
  }
  return false;
}

static int32_t virtualTableSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  int32_t                code = TSDB_CODE_SUCCESS;
  SVirtualTableSplitInfo info = {0};
  if (!splMatchInDynamicFragment(pCxt, pSubplan, 0, (FSplFindSplitNode)virtualTableFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }
  bool    didSplit = false;
  SNode*  pChild = NULL;
  FOREACH(pChild, info.pVirtual->node.pChildren) {
    if (nodeType((SLogicNode*)pChild) == QUERY_NODE_LOGIC_PLAN_SCAN &&
        ((SScanLogicNode*)pChild)->scanType == SCAN_TYPE_EXTERNAL) {
      continue;
    }
    if (nodeType((SLogicNode*)pChild) == QUERY_NODE_LOGIC_PLAN_EXCHANGE) {
      continue;
    }
    SExchangeLogicNode* pExchange = NULL;
    PLAN_ERR_JRET(splCreateExchangeNode(pCxt, (SLogicNode*)pChild, &pExchange));

    // A dynamic exchange is reused by several original-table readers. Their
    // individual row caps must not become a cap on the shared exchange.
    if (info.pVirtual->node.dynamicOp) {
      nodesDestroyNode(pExchange->node.pLimit);
      pExchange->node.pLimit = NULL;
    }

    pExchange->dynTbname = nodeType((SLogicNode*)pChild) == QUERY_NODE_LOGIC_PLAN_SCAN ? ((SScanLogicNode*)pChild)->phTbnameScan : false;
    pExchange->seqRecvData = (info.pVirtual->tableType == TSDB_SUPER_TABLE);

    pExchange->node.stmtRoot = ((SLogicNode*)pChild)->stmtRoot;
    REPLACE_NODE(pExchange);
    pExchange->node.pParent = ((SLogicNode*)pChild)->pParent;

    SLogicSubplan *sub = splCreateScanSubplan(pCxt, (SLogicNode*)pChild, 0);
    sub->processOneBlock = needProcessOneBlockEachTime(info.pVirtual);
    if (splSubplanIsDynamicShards(info.pSubplan)) {
      splMarkDynamicShardSource(sub, info.pSubplan);
    }
    PLAN_ERR_JRET(nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)sub));
    ++(pCxt->groupId);
    didSplit = true;
  }
  if (didSplit) {
    info.pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  }
_return:
  if (didSplit) {
    pCxt->split = true;
  }
  return code;
}

typedef struct SMergeAggColsSplitInfo {
  SAggLogicNode   *pAgg;
  SLogicNode      *pSplitNode;
  SLogicSubplan   *pSubplan;
} SMergeAggColsSplitInfo;

typedef struct SMergeTableScanSplitInfo {
  SLogicNode    *pMerge;    // Dynamic merge node selected for split.
  SLogicSubplan *pSubplan;  // Subplan that owns pMerge.
} SMergeTableScanSplitInfo;

/*
 * Find dynamic merge node that contains table-merge scan children.
 *
 * @param pCxt Split context.
 * @param pSubplan Subplan currently visited.
 * @param pNode Candidate logic node.
 * @param pInfo Output split-node info.
 *
 * @return true when a split candidate is found, otherwise false.
 */
static bool mergeTableScanFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                        SMergeTableScanSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_MERGE != nodeType(pNode)) {
    return false;
  }
  if (!pNode->dynamicOp) {
    return false;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild) &&
        ((SScanLogicNode*)pChild)->scanType == SCAN_TYPE_TABLE_MERGE &&
        ((SLogicNode*)pChild)->dynamicOp) {
      pInfo->pSubplan = pSubplan;
      pInfo->pMerge = pNode;
      return true;
    }
  }
  return false;
}

/*
 * Split dynamic table-merge scan children into independent scan subplans.
 *
 * @param pCxt Split context.
 * @param pSubplan Subplan to split.
 *
 * @return TSDB_CODE_SUCCESS when completed or no split needed, otherwise error code.
 */
static int32_t mergeTableScanSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  int32_t                   code = TSDB_CODE_SUCCESS;
  SMergeTableScanSplitInfo  info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)mergeTableScanFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }
  SMergeLogicNode* pMerge = (SMergeLogicNode*)info.pMerge;
  // set group id range for merge node
  pMerge->srcGroupId = pCxt->groupId;

  SNode*  pChild = NULL;
  FOREACH(pChild, info.pMerge->pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild) &&
        ((SScanLogicNode*)pChild)->scanType == SCAN_TYPE_TABLE_MERGE &&
        ((SLogicNode*)pChild)->dynamicOp) {
      PLAN_ERR_RET(splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, (SLogicNode*)pChild, SUBPLAN_TYPE_SCAN,
                                                   false, false));
      PLAN_ERR_RET(nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)splCreateScanSubplan(pCxt, (SLogicNode*)pChild, 0)));
      ++(pCxt->groupId);
    }
  }

  pMerge->srcEndGroupId = pCxt->groupId - 1;

  pCxt->split = true;
  return code;
}

static bool mergeAggColsNeedSplit(SLogicNode* pNode) {
  if (!pNode->splitDone && QUERY_NODE_LOGIC_PLAN_AGG == nodeType(pNode) && 1 == LIST_LENGTH(pNode->pChildren) &&
      NULL != pNode->pParent &&
      QUERY_NODE_LOGIC_PLAN_MERGE == nodeType(pNode->pParent) &&
      ((SMergeLogicNode *)pNode->pParent)->colsMerge &&
      QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(nodesListGetNode(pNode->pChildren, 0))) {
    return true;
  }
  return false;
}

static bool mergeAggColsFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                      SMergeAggColsSplitInfo* pInfo) {
  if (mergeAggColsNeedSplit(pNode)) {
    pInfo->pAgg = (SAggLogicNode *)pNode;
    pInfo->pSplitNode = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t splSplitScanBranch(SSplitContext* pCxt, SLogicSubplan* pParent, SLogicNode* pRoot,
                                  ESubplanType parentType, int32_t flags) {
  PLAN_ERR_RET(splCreateExchangeNodeForSubplan(pCxt, pParent, pRoot, parentType, false, false));
  // The exchange replaced the branch in its parent. Transfer the detached tree to its subplan.
  SLogicSubplan* pChild = splCreateScanSubplan(pCxt, pRoot, flags);
  if (NULL == pChild) {
    int32_t code = terrno;
    nodesDestroyNode((SNode*)pRoot);
    return code;
  }
  PLAN_ERR_RET(nodesListMakeStrictAppend(&pParent->pChildren, (SNode*)pChild));
  ++pCxt->groupId;
  return TSDB_CODE_SUCCESS;
}

static int32_t mergeAggColsSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  int32_t                code = TSDB_CODE_SUCCESS;
  SMergeAggColsSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)mergeAggColsFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  // Cache splits also use a column merge, with a Last Row Scan alongside
  // a Table Scan. Keep the existing split for cache and federated branches.
  SNodeList* branches = info.pAgg->node.pParent->pChildren;
  SNode*     branch = NULL;
  bool       allTableScans = true;
  FOREACH(branch, branches) {
    if (!mergeAggColsNeedSplit((SLogicNode*)branch) ||
        SCAN_TYPE_TABLE != ((SScanLogicNode*)nodesListGetNode(((SLogicNode*)branch)->pChildren, 0))->scanType) {
      allTableScans = false;
      break;
    }
  }
  FOREACH(branch, branches) {
    if (!mergeAggColsNeedSplit((SLogicNode*)branch)) continue;
    SAggLogicNode*  agg = (SAggLogicNode*)branch;
    SScanLogicNode* scan = (SScanLogicNode*)nodesListGetNode(agg->node.pChildren, 0);
    SLogicNode*     root = &scan->node;
    int32_t         flags = 0;
    // A single-table branch produces one final row. Multiple child tables
    // still need a common aggregate above the exchange.
    if (allTableScans && !scan->virtualStableScan && SP_PARTITION_ROWS != scan->placeholderType &&
        (TSDB_NORMAL_TABLE == scan->tableType || TSDB_CHILD_TABLE == scan->tableType)) {
      root = &agg->node;
      root->dynamicOp |= scan->node.dynamicOp;
      if (inStreamCalcClause(pCxt->pPlanCxt)) {
        flags = SPLIT_FLAG_VTB_AGG_PUSHDOWN;
      }
    }
    PLAN_ERR_RET(splSplitScanBranch(pCxt, info.pSubplan, root, SUBPLAN_TYPE_MERGE, flags));
  }
  pCxt->split = true;
  return code;
}

typedef struct SMergeExtWinSplitInfo {
  SLogicNode      *pSplitNode;
  SLogicSubplan   *pSubplan;
} SMergeExtWinSplitInfo;

static bool mergeExtWinNeedSplit(SLogicNode* pNode) {
  if (!pNode->splitDone && QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode) &&
      pNode->pParent &&
      pNode->pParent->pParent &&
      QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType(pNode->pParent)) {
    // Federated scans execute on the qnode and must stay directly below the
    // local StateWindow/ExternalWindow. Only vnode scans need an Exchange.
    if (SCAN_TYPE_EXTERNAL == ((SScanLogicNode*)pNode)->scanType) {
      return false;
    }
    // right part, which calculate the final result depends on the time range from left part
    // virtual normal/child table
    if (((SWindowLogicNode*)(pNode->pParent))->winType == WINDOW_TYPE_EXTERNAL &&
        QUERY_NODE_LOGIC_PLAN_MERGE == nodeType(pNode->pParent->pParent)) {
      return true;
    }
    // virtual super table
    if (((SWindowLogicNode*)(pNode->pParent))->winType == WINDOW_TYPE_EXTERNAL &&
        QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pNode->pParent->pParent) &&
        ((SDynQueryCtrlLogicNode*)pNode->pParent->pParent)->qType == DYN_QTYPE_VTB_WINDOW) {
      return true;
    }
    // left part, which calculate the window range
    if (((SWindowLogicNode*)(pNode->pParent))->winType != WINDOW_TYPE_EXTERNAL &&
        QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pNode->pParent->pParent)) {
      return true;
    }
    return false;
  }
  return false;
}

static bool mergeExtWinFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                     SMergeExtWinSplitInfo* pInfo) {
  if (mergeExtWinNeedSplit(pNode)) {
    pInfo->pSplitNode = pNode;
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t mergeExtWinSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  int32_t                code = TSDB_CODE_SUCCESS;
  SMergeExtWinSplitInfo  info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)mergeExtWinFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* window = NULL;
  FOREACH(window, info.pSplitNode->pParent->pParent->pChildren) {
    if (nodeType(window) != QUERY_NODE_LOGIC_PLAN_WINDOW) continue;
    SNode* child = NULL;
    FOREACH(child, ((SLogicNode*)window)->pChildren) {
      SLogicNode* scan = (SLogicNode*)child;
      if (!mergeExtWinNeedSplit(scan)) continue;
      PLAN_ERR_RET(splSplitScanBranch(pCxt, info.pSubplan, scan, info.pSubplan->subplanType, 0));
    }
  }
  splSetSubplanType(info.pSubplan);
  pCxt->split = true;
  return code;
}

typedef struct SQnodeSplitInfo {
  SLogicNode*        pSplitNode;
  SLogicSubplan*     pSubplan;
  SScanLogicNode*    pScan;
} SQnodeSplitInfo;

static bool qndSplHasSplitScanHint(const SSplitContext* pCxt, const SLogicNode* pNode) {
  if (NULL != pNode) {
    SLogicNode* pRoot = getLogicNodeRootNode((SLogicNode*)pNode);
    if (NULL != pRoot && getOptHint(pRoot->pHint, HINT_SPLIT_SCAN)) {
      return true;
    }
  }

  if (NULL == pCxt || NULL == pCxt->pPlanCxt || NULL == pCxt->pPlanCxt->pAstRoot) {
    return false;
  }

  SNode* pAstRoot = pCxt->pPlanCxt->pAstRoot;
  if (QUERY_NODE_EXPLAIN_STMT == nodeType(pAstRoot)) {
    pAstRoot = ((SExplainStmt*)pAstRoot)->pQuery;
  }
  return QUERY_NODE_SELECT_STMT == nodeType(pAstRoot) &&
         getOptHint(((SSelectStmt*)pAstRoot)->pHint, HINT_SPLIT_SCAN);
}

static bool qndSplFindFastIntervalWindow(SLogicNode* pScan, SWindowLogicNode** ppWindow) {
  if (NULL == pScan || NULL == ppWindow) {
    return false;
  }

  for (SLogicNode* pParent = pScan->pParent; NULL != pParent; pParent = pParent->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType(pParent)) {
      continue;
    }

    SWindowLogicNode* pWindow = (SWindowLogicNode*)pParent;
    if (WINDOW_TYPE_INTERVAL != pWindow->winType || !stbSplFastIntervalEligible(pWindow) ||
        !stbSplFastIntervalPartialRowEligible((SLogicNode*)pWindow)) {
      continue;
    }

    *ppWindow = pWindow;
    return true;
  }

  return false;
}

static bool qndSplFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                SQnodeSplitInfo* pInfo) {
  bool forceSplit = pCxt->localBlockExchange || qndSplHasSplitScanHint(pCxt, pNode);
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode) && NULL != pNode->pParent &&
      QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC != nodeType(pNode->pParent) &&
      QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC != nodeType(pNode->pParent) &&
      !pNode->pParent->dynamicOp &&
      ((SScanLogicNode*)pNode)->scanType != SCAN_TYPE_EXTERNAL &&  // skip external (federated) scans
      (forceSplit || (((SScanLogicNode*)pNode)->scanSeq[0] <= 1 &&
                      ((SScanLogicNode*)pNode)->scanSeq[1] <= 1))) {
    SWindowLogicNode* pWindow = NULL;
    if (qndSplHasSplitScanHint(pCxt, pNode) && qndSplFindFastIntervalWindow(pNode, &pWindow)) {
      pWindow->windowAlgo = INTERVAL_ALGO_HASH;
      pWindow->fastInterval = true;
      ((SScanLogicNode*)pNode)->fastInterval = true;
      pInfo->pSplitNode = (SLogicNode*)pWindow;
      pInfo->pScan = (SScanLogicNode*)pNode;
    } else {
      pInfo->pSplitNode = pNode;
      pInfo->pScan = (SScanLogicNode*)pNode;
    }
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static void qndSplSetLocalBlockExchange(SLogicNode* pNode, int32_t groupId) {
  if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType(pNode)) {
    SExchangeLogicNode* pExchange = (SExchangeLogicNode*)pNode;
    if (groupId >= pExchange->srcStartGroupId && groupId <= pExchange->srcEndGroupId) {
      pExchange->localBlockExchange = true;
    }
  } else if (QUERY_NODE_LOGIC_PLAN_MERGE == nodeType(pNode)) {
    // A merge over the groups a split just created stands in for the exchange a split normally
    // creates. Its physical form synthesizes one exchange per channel, and those synthesized
    // exchanges are what build the downstream sources. Marking the merge here is what keeps them
    // agreeing with the mode the producers below were planned for; without it the sources are
    // stamped COPY while the producer transfers, and the consumer parses a handoff wrapper as if
    // it were an ordinary fetch response.
    SMergeLogicNode* pMerge = (SMergeLogicNode*)pNode;
    if (groupId >= pMerge->srcGroupId && groupId <= pMerge->srcEndGroupId) {
      pMerge->localBlockExchange = true;
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) { qndSplSetLocalBlockExchange((SLogicNode*)pChild, groupId); }
}

// SuperTableSplit may have already moved the scan into a child subplan before qnodeSplit runs.
// Mark those scan subplans so their dispatchers use the in-process block handoff.
static bool qndSplMarkExistingScanSubplans(SLogicSubplan* pSubplan) {
  bool   marked = false;
  SNode* pChild = NULL;

  FOREACH(pChild, pSubplan->pChildren) {
    if (QUERY_NODE_LOGIC_SUBPLAN != nodeType(pChild)) {
      continue;
    }

    SLogicSubplan* pChildSubplan = (SLogicSubplan*)pChild;
    if (SUBPLAN_TYPE_SCAN == pChildSubplan->subplanType) {
      SPLIT_FLAG_SET_MASK(pChildSubplan->splitFlag, SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE);
      pSubplan->execOnChildNode = true;
      qndSplSetLocalBlockExchange(pSubplan->pNode, pChildSubplan->id.groupId);
      marked = true;
    }
    if (qndSplMarkExistingScanSubplans(pChildSubplan)) {
      marked = true;
    }
  }

  return marked;
}

static int32_t qnodeSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  bool localBlockExchange = pCxt->localBlockExchange;
  bool hasSplitScanHint = qndSplHasSplitScanHint(pCxt, pSubplan->pNode);
  if (QUERY_POLICY_QNODE != tsQueryPolicy && !localBlockExchange && !hasSplitScanHint) {
    return TSDB_CODE_SUCCESS;
  }

  if (localBlockExchange && qndSplMarkExistingScanSubplans(pSubplan)) {
    return TSDB_CODE_SUCCESS;
  }

  SQnodeSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)qndSplFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }
  info.pScan->dataRequired = FUNC_DATA_REQUIRED_DATA_LOAD;
  int32_t code = splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, info.pSplitNode, info.pSubplan->subplanType,
                                                 false, localBlockExchange);
  info.pSubplan->execOnChildNode = localBlockExchange;
  if (TSDB_CODE_SUCCESS == code) {
    SLogicSubplan* pScanSubplan = splCreateScanSubplan(pCxt, info.pSplitNode, 0);
    if (NULL != pScanSubplan) {
      if (NULL != info.pSubplan->pVgroupList) {
        info.pSubplan->numOfComputeNodes = info.pSubplan->pVgroupList->numOfVgroups;
        TSWAP(pScanSubplan->pVgroupList, info.pSubplan->pVgroupList);
      } else {
        info.pSubplan->numOfComputeNodes = 1;
      }
      code = nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)pScanSubplan);
      if (localBlockExchange) {
        pScanSubplan->splitFlag |= SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
      }
    } else {
      code = terrno;
    }
  }
  info.pSubplan->subplanType = SUBPLAN_TYPE_COMPUTE;
  ++(pCxt->groupId);
  pCxt->split = true;
  return code;
}

typedef struct SDynVirtualScanSplitInfo {
  SScanLogicNode         *pDyn;
  SDynQueryCtrlLogicNode *pCtrl;
  SLogicSubplan          *pSubplan;
} SDynVirtualScanSplitInfo;

static bool dynVirtualScanFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                        SDynVirtualScanSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pNode) || NULL == pNode->pParent) {
    return false;
  }

  SLogicNode*   pParent = pNode->pParent;
  EScanType     scanType = ((SScanLogicNode*)pNode)->scanType;

  // 1. split for system table scan under dynamic query control node(virtual stable scan)
  if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pParent) &&
      (((SDynQueryCtrlLogicNode*)(pParent))->qType == DYN_QTYPE_VTB_SCAN ||
       ((SDynQueryCtrlLogicNode*)(pParent))->qType == DYN_QTYPE_VTB_WINDOW ||
       ((SDynQueryCtrlLogicNode*)(pParent))->qType == DYN_QTYPE_VTB_TS_SCAN) &&
      scanType == SCAN_TYPE_SYSTEM_TABLE) {
    pInfo->pDyn = (SScanLogicNode*)pNode;
    pInfo->pCtrl = (SDynQueryCtrlLogicNode*)pParent;
    pInfo->pSubplan = pSubplan;
    return true;
  }

  // 2. split for system table scan under dynamic query control node(virtual stable agg)
  if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pParent) &&
      (((SDynQueryCtrlLogicNode*)(pParent))->qType == DYN_QTYPE_VTB_AGG ||
       ((SDynQueryCtrlLogicNode*)(pParent))->qType == DYN_QTYPE_VTB_INTERVAL) &&
      scanType == SCAN_TYPE_SYSTEM_TABLE) {
    pInfo->pDyn = (SScanLogicNode*)pNode;
    pInfo->pCtrl = (SDynQueryCtrlLogicNode*)pParent;
    pInfo->pSubplan = pSubplan;
    return true;
  }

  // 3. split for tag scan under partition node under dynamic query control node(virtual stable agg)
  if (QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType(pParent) && NULL != pParent->pParent &&
      (((SDynQueryCtrlLogicNode*)(pParent->pParent))->qType == DYN_QTYPE_VTB_AGG ||
       ((SDynQueryCtrlLogicNode*)(pParent->pParent))->qType == DYN_QTYPE_VTB_INTERVAL) &&
      scanType == SCAN_TYPE_TAG) {
    pInfo->pDyn = (SScanLogicNode*)pNode;
    pInfo->pSubplan = pSubplan;
    return true;
  }

  // 4. split for tag scan under dynamic query control node(virtual stable agg)
  if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pParent) &&
      (((SDynQueryCtrlLogicNode*)(pParent))->qType == DYN_QTYPE_VTB_AGG ||
       ((SDynQueryCtrlLogicNode*)(pParent))->qType == DYN_QTYPE_VTB_INTERVAL) &&
      scanType == SCAN_TYPE_TAG) {
    pInfo->pDyn = (SScanLogicNode*)pNode;
    pInfo->pSubplan = pSubplan;
    return true;
  }

  return false;
}

static int32_t dynVirtualScanSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  SDynVirtualScanSplitInfo info = {0};
  SLogicSubplan*           pScanSubplan = NULL;
  if (!splMatchInDynamicFragment(pCxt, pSubplan, 0, (FSplFindSplitNode)dynVirtualScanFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  PLAN_ERR_JRET(splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, (SLogicNode*)info.pDyn,
                                                info.pSubplan->subplanType, false, false));
  pScanSubplan = splCreateScanSubplan(pCxt, (SLogicNode*)info.pDyn, 0);
  if (NULL == pScanSubplan) {
    PLAN_ERR_JRET(terrno);
  }
  if (splSubplanIsDynamicShards(info.pSubplan)) {
    splMarkDynamicShardSource(pScanSubplan, info.pSubplan);
  }

  // The system scan already carries the merged root and transitive-reference
  // vgroup scope prepared by the translator. Preserve it so layered virtual
  // references can be resolved across databases. Fall back to the controller
  // scope only when the system scan has no scope of its own.
  if (NULL == pScanSubplan->pVgroupList && NULL != info.pCtrl &&
      NULL != info.pCtrl->vtbScan.pVgroupList) {
    PLAN_ERR_JRET(cloneVgroups(&pScanSubplan->pVgroupList, info.pCtrl->vtbScan.pVgroupList));
  }

  SLogicSubplan* pOwnedScanSubplan = pScanSubplan;
  pScanSubplan = NULL;
  PLAN_ERR_JRET(nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)pOwnedScanSubplan));
  info.pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);

  pCxt->split = true;

_return:
  nodesDestroyNode((SNode*)pScanSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("%s failed since %s", __func__, tstrerror(code));
  }
  return code;
}

typedef struct SVstbAggSplitInfo {
  SLogicNode             *pAgg;
  SLogicNode             *pDyn;
  SLogicSubplan          *pSubplan;
  bool                    needPartAgg;
} SVstbAggSplitInfo;

static bool vstbAggFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                 SVstbAggSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType(pNode) && NULL != pNode->pParent && LIST_LENGTH(pNode->pChildren) == 1) {
    SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    if (QUERY_NODE_LOGIC_PLAN_MERGE == nodeType(pNode->pParent) &&
        pNode->dynamicOp && pNode->pParent->dynamicOp &&
        QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pChild) &&
        SCAN_TYPE_EXTERNAL != ((SScanLogicNode*)pChild)->scanType &&
        ((SScanLogicNode*)pChild)->virtualStableScan) {
      // Federated VStableAgg already owns a canonical partial aggregate per
      // execution unit. Move the complete local PartialAgg->Scan branch to a
      // vnode subplan and leave external PartialAgg->FederatedScan branches on
      // the qnode below the row merge.
      pInfo->pAgg = pNode;
      pInfo->pSubplan = pSubplan;
      pInfo->needPartAgg = false;
      return true;
    }
    if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pNode->pParent) &&
        (((SDynQueryCtrlLogicNode*)(pNode->pParent))->qType == DYN_QTYPE_VTB_AGG ||
         ((SDynQueryCtrlLogicNode*)(pNode->pParent))->qType == DYN_QTYPE_VTB_INTERVAL) &&
        QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(nodesListGetNode(pNode->pChildren, 0))) {
      if (((SDynQueryCtrlLogicNode*)(pNode->pParent))->vtbScan.batchProcessChild) {
        pInfo->pAgg = (SLogicNode *)pNode;
        pInfo->pSubplan = pSubplan;
        pInfo->needPartAgg = true;
      } else {
        pInfo->pAgg = (SLogicNode *)pNode;
        pInfo->pDyn = pNode->pParent;
        pInfo->pSubplan = pSubplan;
        pInfo->needPartAgg = false;
      }
      return true;
    }
  }
  return false;

}

static int32_t vstbAggSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  struct SVstbAggSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)vstbAggFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  SLogicNode* pPartAgg = NULL;
  // Both aggregate branches must stay with their source scan: stream exchange
  // parameters address the original-table vgroup, not a separate snode runner.
  int32_t scanSubplanFlag = inStreamCalcClause(pCxt->pPlanCxt) ? SPLIT_FLAG_VTB_AGG_PUSHDOWN : 0;

  if (info.needPartAgg) {
    PLAN_ERR_JRET(splCreatePartAggNode((SAggLogicNode*)info.pAgg, splParaExecution(pCxt), &pPartAgg));
    PLAN_ERR_JRET(stbSplCreateExchangeNode(pCxt, info.pAgg, pPartAgg));
    PLAN_ERR_JRET(nodesListMakeStrictAppend(&info.pSubplan->pChildren,
                                            (SNode*)splCreateScanSubplan(pCxt, pPartAgg, scanSubplanFlag)));
  } else {
    PLAN_ERR_JRET(splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, (SLogicNode*)info.pAgg,
                                                  info.pSubplan->subplanType, false, false));
    PLAN_ERR_JRET(nodesListMakeStrictAppend(&info.pSubplan->pChildren,
                                            (SNode*)splCreateScanSubplan(pCxt, info.pAgg, scanSubplanFlag)));
  }


  info.pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  ++(pCxt->groupId);

  pCxt->split = true;
  return code;
_return:
  planError("%s failed, code: %d, line: %d", __func__, code, lino);
  return code;
}

typedef struct SVstbIntervalSplitInfo {
  SLogicNode*    pWindow;   // Interval-window node selected for split.
  SLogicNode*    pScan;     // Local scan below an already-created partial window.
  SLogicSubplan* pSubplan;  // Subplan that owns pWindow.
  bool           splitScanOnly;
} SVstbIntervalSplitInfo;

static bool vstbIntervalIsLocalPartialScan(SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pNode) || SCAN_TYPE_EXTERNAL == ((SScanLogicNode*)pNode)->scanType ||
      NULL == pNode->pParent || QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType(pNode->pParent) ||
      WINDOW_TYPE_INTERVAL != ((SWindowLogicNode*)pNode->pParent)->winType) {
    return false;
  }

  SLogicNode* pMerge = pNode->pParent->pParent;
  SLogicNode* pFinalWindow = NULL != pMerge ? pMerge->pParent : NULL;
  SLogicNode* pDyn = NULL != pFinalWindow ? pFinalWindow->pParent : NULL;
  return NULL != pMerge && QUERY_NODE_LOGIC_PLAN_MERGE == nodeType(pMerge) && NULL != pFinalWindow &&
         QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType(pFinalWindow) &&
         WINDOW_TYPE_INTERVAL == ((SWindowLogicNode*)pFinalWindow)->winType && NULL != pDyn &&
         QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pDyn) &&
         DYN_QTYPE_VTB_INTERVAL == ((SDynQueryCtrlLogicNode*)pDyn)->qType &&
         ((SDynQueryCtrlLogicNode*)pDyn)->vtbScan.batchProcessChild;
}

/*
 * Find virtual-stable interval window that can be split for batch processing.
 *
 * @param pCxt Split context.
 * @param pSubplan Subplan currently visited.
 * @param pNode Candidate logic node.
 * @param pInfo Output split-node info.
 *
 * @return true when a split candidate is found, otherwise false.
 */
static bool vstbIntervalFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                      SVstbIntervalSplitInfo* pInfo) {
  (void)pCxt;
  if (vstbIntervalIsLocalPartialScan(pNode)) {
    pInfo->pWindow = pNode->pParent;
    pInfo->pScan = pNode;
    pInfo->pSubplan = pSubplan;
    pInfo->splitScanOnly = true;
    return true;
  }

  if (QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType(pNode) || LIST_LENGTH(pNode->pChildren) != 1 ||
      WINDOW_TYPE_INTERVAL != ((SWindowLogicNode*)pNode)->winType || NULL == pNode->pParent ||
      ((SWindowLogicNode*)pNode)->indefRowsFunc ||
      QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL != nodeType(pNode->pParent) ||
      DYN_QTYPE_VTB_INTERVAL != ((SDynQueryCtrlLogicNode*)pNode->pParent)->qType ||
      !((SDynQueryCtrlLogicNode*)pNode->pParent)->vtbScan.batchProcessChild ||
      QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(nodesListGetNode(pNode->pChildren, 0))) {
    return false;
  }

  pInfo->pWindow = pNode;
  pInfo->pSubplan = pSubplan;

  return true;
}

/*
 * Split a virtual-stable interval window subplan into per-group scan subplans.
 *
 * @param pCxt Split context.
 * @param pSubplan Subplan to split.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise error code.
 */
static int32_t vstbIntervalSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  SVstbIntervalSplitInfo info = {0};
  if (!splMatch(pCxt, pSubplan, 0, (FSplFindSplitNode)vstbIntervalFindSplitNode, &info)) {
    return TSDB_CODE_SUCCESS;
  }

  if (info.splitScanOnly) {
    int32_t code = splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, info.pScan, SUBPLAN_TYPE_MERGE, false, false);
    if (TSDB_CODE_SUCCESS == code) {
      SLogicSubplan* pScanSubplan = splCreateScanSubplan(pCxt, info.pScan, SPLIT_FLAG_STABLE_SPLIT);
      if (NULL == pScanSubplan) {
        code = terrno;
      } else {
        code = nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)pScanSubplan);
      }
    }
    if (TSDB_CODE_SUCCESS == code) {
      info.pScan->splitDone = true;
      ++(pCxt->groupId);
      pCxt->split = true;
    }
    return code;
  }

  SStableSplitInfo splitInfo = {
    .pSplitNode = info.pWindow,
    .pSubplan = info.pSubplan,
  };

  int32_t code = stbSplSplitIntervalForBatch(pCxt, &splitInfo);
  if (TSDB_CODE_SUCCESS == code) {
    info.pWindow->splitDone = true;
    pCxt->split = true;
  }
  return code;
}

typedef struct SStreamScanSplitInfo {
  SLogicNode             *pSplitNode;
  SLogicSubplan          *pSubplan;
} SStreamScanSplitInfo;

static bool streamScanFindSplitNode(SSplitContext* pCxt, SLogicSubplan* pSubplan, SLogicNode* pNode,
                                           SStreamScanSplitInfo* pInfo) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode) && NULL != pNode->pParent) {
    pInfo->pSplitNode = (SLogicNode *)pNode;
    pInfo->pSubplan = pSubplan;
    return true;
  }
  return false;
}

static int32_t streamScanSplit(SSplitContext* pCxt, SLogicSubplan* pSubplan) {
  int32_t                     code = TSDB_CODE_SUCCESS;
  SStreamScanSplitInfo info = {0};
  if (!inStreamCalcClause(pCxt->pPlanCxt) && !inStreamTriggerClause(pCxt->pPlanCxt)) {
    return TSDB_CODE_SUCCESS;
  }
  while (splMatch(pCxt, pSubplan, SPLIT_FLAG_VTB_AGG_PUSHDOWN, (FSplFindSplitNode)streamScanFindSplitNode, &info)) {
    PLAN_ERR_RET(splCreateExchangeNodeForSubplan(pCxt, info.pSubplan, info.pSplitNode, info.pSubplan->subplanType,
                                                 false, false));
    SLogicSubplan* pScanSubplan = splCreateScanSubplan(pCxt, info.pSplitNode, 0);
    if (NULL != pScanSubplan) {
      if (NULL != info.pSubplan->pVgroupList) {
        info.pSubplan->numOfComputeNodes = info.pSubplan->pVgroupList->numOfVgroups;
      } else {
        info.pSubplan->numOfComputeNodes = 1;
      }
      if (!pScanSubplan->pVgroupList) {
        PLAN_ERR_RET(cloneVgroups(&pScanSubplan->pVgroupList, info.pSubplan->pVgroupList));
      }
      pScanSubplan->dynTbname = ((SScanLogicNode*)info.pSplitNode)->phTbnameScan;
      PLAN_ERR_RET(nodesListMakeStrictAppend(&info.pSubplan->pChildren, (SNode*)pScanSubplan));
    } else {
      PLAN_ERR_RET(terrno);
    }
    info.pSubplan->subplanType = SUBPLAN_TYPE_COMPUTE;
    ++(pCxt->groupId);
    info.pSplitNode->splitDone = true;
    pCxt->split = true;
  }

  return code;
}

// clang-format off
static const SSplitRule splitRuleSet[] = {
  {.pName = "JoinParallelSplit",      .splitFunc = joinParallelSplit},
  {.pName = "SuperTableSplit",        .splitFunc = stableSplit},
  {.pName = "SingleTableJoinSplit",   .splitFunc = singleTableJoinSplit},
  {.pName = "UnionAllSplit",          .splitFunc = unionAllSplit},
  {.pName = "UnionDistinctSplit",     .splitFunc = unionDistinctSplit},
  {.pName = "InsertSelectSplit",      .splitFunc = insertSelectSplit},
  {.pName = "VirtualtableSplit",      .splitFunc = virtualTableSplit},
  {.pName = "MergeTableScanSplit",    .splitFunc = mergeTableScanSplit},
  {.pName = "MergeAggColsSplit",      .splitFunc = mergeAggColsSplit},
  {.pName = "DynVirtualScanSplit",    .splitFunc = dynVirtualScanSplit},
  {.pName = "VStbIntervalSplit",      .splitFunc = vstbIntervalSplit},
  {.pName = "MergeExtWinSplit",       .splitFunc = mergeExtWinSplit},
  {.pName = "VStbAggSplit",           .splitFunc = vstbAggSplit},
};
// clang-format on

static const int32_t splitRuleNum = (sizeof(splitRuleSet) / sizeof(SSplitRule));

static int32_t dumpLogicSubplan(const char* pRuleName, SLogicSubplan* pSubplan) {
  int32_t code = 0;
  if (!tsQueryPlannerTrace) {
    return code;
  }
  char* pStr = NULL;
  code = nodesNodeToString((SNode*)pSubplan, false, &pStr, NULL);
  if (TSDB_CODE_SUCCESS == code) {
    if (NULL == pRuleName) {
      qDebugL("before split, JsonPlan: %s", pStr);
    } else {
      qDebugL("apply split %s rule, JsonPlan: %s", pRuleName, pStr);
    }
    taosMemoryFree(pStr);
  }
  return code;
}

/*
 * Whether the split_scan path may use in-process block handoff.
 *
 * The handoff is automatic for eligible queries -- there is no client configuration gate:
 *
 *   1. The query is an in-process split (the SPLIT_SCAN() hint).
 *   2. The block can stay in one process: stream and topic queries never qualify. Their tasks are
 *      torn down and recreated by the stream scheduler, so a block owned by a consumer could
 *      outlive the producer task that has to take it back.
 *
 * Deciding here keeps the logic plan from ever growing a local block exchange in the first place,
 * so the physical plan cannot end up with a consumer that expects transferred blocks and a
 * producer that was forced back to copying.
 */
static bool splitAllowsLocalBlockExchange(const SPlanContext* pCxt) {
  return pCxt->splitScan && !pCxt->topicQuery && !inStreamCalcClause((SPlanContext*)pCxt) &&
         !inStreamTriggerClause((SPlanContext*)pCxt);
}

static bool logicNodeHasTimeAlign(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType(pNode);
  if (QUERY_NODE_LOGIC_PLAN_SCAN == type) {
    const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
    if (NULL != pScan->pAlignCols || pScan->alignSourceRange || 0 != pScan->alignSeedMode) {
      return true;
    }
  } else if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == type) {
    const SVirtualScanLogicNode* pScan = (const SVirtualScanLogicNode*)pNode;
    if (NULL != pScan->pAlignCols) {
      return true;
    }
  } else if (QUERY_NODE_LOGIC_PLAN_PROJECT == type) {
    const SProjectLogicNode* pProject = (const SProjectLogicNode*)pNode;
    if (pProject->timeAlignProject || pProject->timeAlignOutputOrder) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (logicNodeHasTimeAlign((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static int32_t applySplitRule(SPlanContext* pCxt, SLogicSubplan* pSubplan) {
  SSplitContext cxt = {
      .pPlanCxt = pCxt, .queryId = pSubplan->id.queryId, .groupId = pCxt->groupId + 1, .split = false};
  cxt.localBlockExchange = splitAllowsLocalBlockExchange(pCxt) && !logicNodeHasTimeAlign(pSubplan->pNode);
  bool    split = false;
  int32_t code =TSDB_CODE_SUCCESS;
  PLAN_ERR_RET(dumpLogicSubplan(NULL, pSubplan));
  do {
    split = false;
    for (int32_t i = 0; i < splitRuleNum; ++i) {
      cxt.split = false;
      PLAN_ERR_RET(splitRuleSet[i].splitFunc(&cxt, pSubplan));
      if (cxt.split) {
        split = true;
        PLAN_ERR_RET(dumpLogicSubplan(splitRuleSet[i].pName, pSubplan));
      }
    }
  } while (split);

  PLAN_ERR_RET(streamScanSplit(&cxt, pSubplan));
  PLAN_ERR_RET(qnodeSplit(&cxt, pSubplan));

  pCxt->groupId = cxt.groupId + 1;
  
  PLAN_RET(code);
}

static void setVgroupsInfo(SLogicNode* pNode, SLogicSubplan* pSubplan) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    TSWAP(((SScanLogicNode*)pNode)->pVgroupList, pSubplan->pVgroupList);
    return;
  } else if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType(pNode)) {
    // do nothing, since virtual table scan node is SUBPLAN_TYPE_MERGE
    return;
  } else if (QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE == nodeType(pNode)) {
    // TagRefSource has its own vgroup list from the source table
    TSWAP(((STagRefSourceLogicNode*)pNode)->pVgroupList, pSubplan->pVgroupList);
    return;
  }

  SNode* pChild;
  FOREACH(pChild, pNode->pChildren) { setVgroupsInfo((SLogicNode*)pChild, pSubplan); }
}

static bool needSplitSubplan(SLogicSubplan* pLogicSubplan) {
  if (QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY != nodeType(pLogicSubplan->pNode)) {
    return true;
  }
  SVnodeModifyLogicNode* pModify = (SVnodeModifyLogicNode*)pLogicSubplan->pNode;
  return (MODIFY_TABLE_TYPE_INSERT == pModify->modifyType && NULL != pModify->node.pChildren);
}

static bool contextAllowsGroupMerge(SPlanContext* pCxt) {
  return !pCxt->forceNoMergeDataBlock && !inStreamCalcClause(pCxt) &&
         !inStreamTriggerClause(pCxt);
}

static bool interpCanMergeDataBlock(SPlanContext* pCxt,
                                   const SInterpFuncLogicNode* pInterp) {
  if (!contextAllowsGroupMerge(pCxt)) {
    return false;
  }

  // requireDataOrder states the input order interp needs, not a group count,
  // so this is a conservative cut-off rather than an exact single-group test.
  // It is GLOBAL when there is no partition-by -- one group, nothing to merge
  // -- and also whenever a consumer raised the requirement to global order,
  // where relaxing resultDataOrder/outputTsOrder below would be wrong anyway.
  if (DATA_ORDER_LEVEL_GLOBAL == pInterp->node.requireDataOrder) {
    return false;
  }

  return planCanMergeOutputGroups(&pInterp->node);
}

static void setLastRowAggMergeDecision(SPlanContext* pCxt,
                                       SAggLogicNode* pAgg) {
  if (!pAgg->node.forceCreateNonBlockingOptr ||
      !isLastRowPartTableAgg(pAgg)) {
    return;
  }
  if (!contextAllowsGroupMerge(pCxt) ||
      !planCanMergeOutputGroups(&pAgg->node)) {
    pAgg->node.groupAction = GROUP_ACTION_KEEP;
  }
}

static void setGroupMergeDecision(SPlanContext* pCxt, SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_INTERP_FUNC == nodeType(pNode)) {
    if (interpCanMergeDataBlock(pCxt, (const SInterpFuncLogicNode*)pNode)) {
      pNode->resultDataOrder = DATA_ORDER_LEVEL_NONE;
      pNode->outputTsOrder = TSDB_ORDER_NONE;
    } else {
      pNode->groupAction = GROUP_ACTION_KEEP;
    }
  } else if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType(pNode)) {
    SAggLogicNode* pAgg = (SAggLogicNode*)pNode;
    // Both stages need to know the input already supplies a partition ID.
    // After splitting, the final stage only sees an Exchange.
    if (isPartitionedGroupAgg(pAgg)) {
      pAgg->hasGroupKeyOptimized = true;
    }
    setLastRowAggMergeDecision(pCxt, pAgg);
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    // Check the final keys before a gather plan can insert a Merge
    // between the scan and its aggregate.
    if (nodeType(pChild) == QUERY_NODE_LOGIC_PLAN_SCAN) {
      SScanLogicNode* scan = (SScanLogicNode*)pChild;
      if (scan->pEmptyGroupTags &&
          (scan->scanType == SCAN_TYPE_TAG ||
           nodeType(pNode) != QUERY_NODE_LOGIC_PLAN_AGG ||
           !isPartitionedGroupAgg((SAggLogicNode*)pNode))) {
        NODES_DESTORY_LIST(scan->pEmptyGroupTags);
      }
    }
    setGroupMergeDecision(pCxt, (SLogicNode*)pChild);
  }
}

int32_t splitLogicPlan(SPlanContext* pCxt, SLogicSubplan* pLogicSubplan) {
  PLAN_ERR_RET(planMaterializeVirtualSourcesInTree(pLogicSubplan->pNode));
  // Preserve consumer requirements before splitting severs parent links.
  // Only terminal output through projections or global sorts can lose groups
  // and their timestamp ordering guarantees.
  setGroupMergeDecision(pCxt, pLogicSubplan->pNode);

  if (splSubplanIsParaOwned(pLogicSubplan)) {
    planDebug("QID:0x%" PRIx64 ", split skips the whole parallel-owned fragment, groupId:%d", pCxt->queryId,
              pLogicSubplan->id.groupId);
    return TSDB_CODE_SUCCESS;
  }

  if (!needSplitSubplan(pLogicSubplan)) {
    setVgroupsInfo(pLogicSubplan->pNode, pLogicSubplan);
    return TSDB_CODE_SUCCESS;
  }
  return applySplitRule(pCxt, pLogicSubplan);
}
