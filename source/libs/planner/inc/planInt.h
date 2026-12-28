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

#ifndef _TD_PLANNER_IMPL_H_
#define _TD_PLANNER_IMPL_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "planner.h"
#include "tsimplehash.h"
#include "taoserror.h"


typedef struct SPhysiPlanContext {
  SPlanContext* pPlanCxt;
  int32_t       errCode;
  int64_t       nextDataBlockId;
  SArray*       pLocationHelper;
  SArray*       pProjIdxLocHelper;
  bool          hasFederatedScan;  // set when SCAN_TYPE_EXTERNAL subplan is built
  // Batch meta txn: txn-local super table schemas, fetched lazily by the first system table scan that needs them
  // (see SPlanContext.getTxnStbSchemas) and shared by every such scan of this plan. Owned by this context.
  char*         pTxnStbSchemas;
  int32_t       txnStbSchemasLen;
  bool          txnStbSchemasLoaded;
} SPhysiPlanContext;

// Stable-table join rewrites keep the two logical inputs below a single
// GROUP_CACHE node.  Physical plans use the same shape with a physical
// GROUP_CACHE node.  Keep the unwrapping and arity check in one place so
// callers cannot silently treat an invalid one-child join as a normal join.
static inline int32_t planGetJoinInputs(SNodeList* pChildren, int32_t groupCacheType,
                                        SNodeList** ppInputs) {
  if (NULL == pChildren || NULL == ppInputs) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  SNodeList* pInputs = pChildren;
  if (1 == LIST_LENGTH(pInputs) &&
      NULL != nodesListGetNode(pInputs, 0) &&
      groupCacheType == nodeType(nodesListGetNode(pInputs, 0))) {
    SNode* pGroupCache = nodesListGetNode(pInputs, 0);
    if (QUERY_NODE_LOGIC_PLAN_GROUP_CACHE == groupCacheType) {
      pInputs = ((SGroupCacheLogicNode*)pGroupCache)->node.pChildren;
    } else if (QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE == groupCacheType) {
      pInputs = ((SGroupCachePhysiNode*)pGroupCache)->node.pChildren;
    } else {
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
  }
  if (2 != LIST_LENGTH(pInputs)) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  *ppInputs = pInputs;
  return TSDB_CODE_SUCCESS;
}

typedef enum EJoinInputSide {
  JOIN_INPUT_SIDE_NONE = 0,
  JOIN_INPUT_SIDE_LEFT,
  JOIN_INPUT_SIDE_RIGHT,
} EJoinInputSide;

typedef struct SJoinColId {
  uint64_t relationId;
  uint64_t columnId;
} SJoinColId;

typedef struct SJoinOrderProp {
  SJoinColId id;
  EOrder     order;
  bool       global;
} SJoinOrderProp;

typedef struct SJoinOutputCol {
  SJoinColId     id;
  SNode*         pExpr;
  SDataType      type;
  int32_t        outputIndex;
  EJoinInputSide sourceSide;
  bool           nullable;
  bool           primaryTimestamp;
} SJoinOutputCol;

typedef struct SJoinInputProps {
  const SLogicNode* pNode;
  SArray*           pOutputCols;
  SArray*           pTimeCandidates;
  SArray*           pOrderProps;
  SSHashObj*        pColIds;
  SSHashObj*        pNames;
  SSHashObj*        pInputNames;
  SSHashObj*        pMaterialized;
} SJoinInputProps;

#define planFatal(...)  qFatal ("plan " __VA_ARGS__)
#define planError(...)  qError ("plan " __VA_ARGS__)
#define planWarn(...)   qWarn  ("plan " __VA_ARGS__)
#define planInfo(...)   qInfo  ("plan " __VA_ARGS__)
#define planDebug(...)  qDebug ("plan " __VA_ARGS__)
#define planDebugL(...) qDebugL("plan " __VA_ARGS__)
#define planTrace(...)  qTrace ("plan " __VA_ARGS__)

#define IMPLICIT_PARTITION_KEY_ALIAS "#implicit_partition"

/*
 * Output slot of a count-only join. The join publishes one BIGINT row holding the number of
 * rows it would otherwise have materialized; the aggregate above it reads this column. The
 * name only has to be unique inside the join's output descriptor (real join columns carry a
 * table alias, this one does not).
 */
#define PLAN_JOIN_COUNT_COL_NAME "__join_row_count"

/* Rewrite an eligible COUNT(*) aggregate over a join into SUM(__join_row_count) and mark the join
 * count-only. Used before the stable-join rewrite clones the join, where the later global pass
 * cannot see the original aggregate-over-join shape any more. */
int32_t planRewriteAggOverJoinCountOnly(SAggLogicNode* pAgg, SJoinLogicNode* pJoin, bool* pRewritten);

/*
 * Count-only same-stable primary-ts self-join: both inputs scan the same super table over the
 * same bounded time range and the only match condition is primary-timestamp equality. COUNT(*)
 * is then the sum over left rows of the number of right rows holding the same ts, which the
 * hash join computes by probing a per-ts row count; no join row pairs are formed and no input
 * order is needed, so the hash algorithm is the only one that can express this shape.
 */
bool planJoinTsCountSuperShape(const SJoinLogicNode* pJoin);

/* The join-side shape alone (same checks without the count-only marker). */
bool planJoinTsCountSuperCandidate(const SJoinLogicNode* pJoin);

/*
 * Self-match proof for LEFT/FULL/SEMI/ANTI self-joins: both inputs scan the same table or
 * stable, every ON condition is a same-column equality (so the pair (x, x) satisfies it), and
 * the build scan covers the probe's whole time range without filtering. Every probe row then
 * has the matching "self" row in the build stream, which makes the outer forms equivalent to
 * the inner one and lets SEMI count the probe input directly (ANTI nothing).
 */
bool planJoinHasSelfMatch(const SJoinLogicNode* pJoin);
bool planJoinCollectNullableSelfMatchKeys(const SJoinLogicNode* pJoin, SNodeList** ppNullableKeys);
int32_t planRewriteNullableSelfMatchOuterCountSubplan(SLogicSubplan* pSubplan, SPlanContext* pPlanCxt,
                                                         bool* pChanged);
int32_t planNormalizeSelfMatchInnerJoin(SJoinLogicNode* pJoin);
int32_t planReoptimizeJoinedCountScan(SPlanContext* pPlanCxt, SLogicNode* pAgg, SLogicNode* pScanNode);

/* The join sits directly under a global COUNT(*) aggregate the count-only rewrite accepts. */
bool planJoinParentAggCountsRows(const SJoinLogicNode* pJoin);

#define PLAN_ERR_RET(c)                \
  do {                                 \
    int32_t _code = c;                 \
    if (_code != TSDB_CODE_SUCCESS) {  \
      terrno = _code;                  \
      return _code;                    \
    }                                  \
  } while (0)
#define PLAN_RET(c)                    \
  do {                                 \
    int32_t _code = c;                 \
    if (_code != TSDB_CODE_SUCCESS) {  \
      terrno = _code;                  \
    }                                  \
    return _code;                      \
  } while (0)
#define PLAN_ERR_JRET(c)              \
  do {                                \
    code = c;                         \
    if (code != TSDB_CODE_SUCCESS) {  \
      terrno = code;                  \
      goto _return;                   \
    }                                 \
  } while (0)


int32_t generateUsageErrMsg(char* pBuf, int32_t len, int32_t errCode, ...);
int32_t createColumnByRewriteExprs(SNodeList* pExprs, SNodeList** pList);
int32_t createColumnByRewriteExpr(SNode* pExpr, SNodeList** pList);
int32_t            createRemoteOutputTargets(const SNodesRemoteSelectOutputs* pOutputs, SNodeList** pList);
int32_t replaceProjectLogicProjections(SLogicNode* pNode, const SNodeList* pExprs);
int32_t replaceLogicNode(SLogicSubplan* pSubplan, SLogicNode* pOld, SLogicNode* pNew);
int32_t adjustLogicNodeDataRequirement(SLogicNode* pNode, EDataOrderLevel requirement);
SLogicNode*    planGetSubqueryRenderLogic(const SPlanContext* pCxt, int32_t subQIdx, ENodeType remoteNodeType);
bool           planIsSubqueryPushedDown(const SPlanContext* pCxt, int32_t subQIdx);
bool           planIsSharedSubquery(const SPlanContext* pCxt, int32_t subQIdx);
bool           planSubqueryCanShare(const SNode* pLeft, const SNode* pRight);
static inline bool planSubqueryTypeEqual(SDataType a, SDataType b) {
  return a.type == b.type && a.bytes == b.bytes && a.precision == b.precision && a.scale == b.scale;
}
bool           planIsExternalWindowSubquery(const SPlanContext* pCxt, int32_t subQIdx);
int32_t        planMarkSubqueryPushedDown(SPlanContext* pCxt, int32_t subQIdx);

int32_t planPreprocessSubqueryLogic(SPlanContext* pCxt, SLogicSubplan* subplan, ESubQueryType type);
int32_t createLogicPlan(SPlanContext* pCxt, SLogicSubplan** pLogicSubplan);
int32_t planCollectTaskSubqueryDeps(SPlanContext* pCxt, SLogicNode* pRoot, SSubplan* pSubplan);
bool planCanDecorrelateSelect(SNode* pAst, bool inner);
int32_t planDecorrelateScalar(SPlanContext* ctx, SLogicSubplan* outer, SLogicSubplan* inner,
                              const SCorrelatedSubqueryNode* call, bool onlySubquery, bool rewriteFilters);
int32_t planFinalizeScalarRewrite(SPlanContext* ctx, SLogicNode* root);
void planWalkLogicExprFields(SLogicNode* pNode, FNodeWalker walker,
                             void* pContext);
int32_t planCreateJoinPropsStore(SPlanContext* pCxt);
void    planDestroyJoinPropsStore(SPlanContext* pCxt);
int32_t planRebuildJoinInputProps(SPlanContext* pCxt, SLogicNode* pRoot);
int32_t planRefreshJoinRewriteInputs(SPlanContext* pCxt, SLogicNode* pRoot);
int32_t planCheckJoinRewriteConditions(SPlanContext* pCxt, SLogicNode* pRoot,
                                       bool* pSupported);
void    planResetJoinRewriteFlags(SLogicNode* pNode);
int32_t planFinalizeTemporalJoins(SPlanContext* pCxt, SLogicNode* pRoot);
int32_t planBindTemporalJoinTimeKeys(SPlanContext* pCxt,
                                     SJoinLogicNode* pJoin);
int32_t planRewriteJoinParallel(SPlanContext* pCxt, SLogicSubplan* pSubplan,
                                bool* pChanged);
bool planJoinParallelQuerySupported(const SPlanContext* pCxt);
// Only common expression dependencies; callers own traversal boundaries.
bool planExprIsRuntimeDependent(const SNode* pNode);
bool planJoinColumnNamesEqual(const SColumnNode* pLeft,
                              const SColumnNode* pRight);
// True if StableJoin may still convert the JOIN.
bool    planJoinMayBeStableJoin(const SJoinLogicNode* pJoin);
// Valid until the next property rebuild or query-context cleanup.
const SJoinInputProps* planGetJoinInputProps(
    const SPlanContext* pCxt, const SLogicNode* pNode);
// Resolver bits identify NULL extensions that make the column NULL.
// Return zero when the column's ownership is unknown.
typedef uint64_t (*FPlanNullColumnResolver)(const SColumnNode* pColumn,
                                            const void* pContext);
// Returns bits proving the condition cannot be TRUE after that extension.
// Borrows the expression/context; unknown expressions contribute no proof.
uint64_t planCondRejectsNull(const SNode* pCondition, uint64_t inputs,
                             FPlanNullColumnResolver resolver,
                             const void* pContext);
// Call after classifying conditions and refreshing rewritten children.
void    planRefreshJoinRewriteOrder(SJoinLogicNode* pJoin);
int32_t planPrepareAsofJoinTimeCondition(SJoinLogicNode* pJoin);
SNode*  asofJoinInputTimeColumn(SNode* pExpr);
int32_t planRetainJoinTimeKeyTarget(SLogicNode* pChild, SNode* pKey);
int32_t optimizeLogicPlan(SPlanContext* pCxt, SLogicSubplan* pLogicSubplan);
int32_t planPushDownReferenceLimit(SLogicSubplan* pLogicSubplan, bool* pOptimized);
int32_t planEliminateTemporalInputSort(SLogicSubplan* pSubplan,
                                       bool* pOptimized);
int32_t planMaterializeVirtualScanSources(SVirtualScanLogicNode* pScan);
int32_t planMaterializeVirtualSourcesInTree(SLogicNode* pRoot);
int32_t splitLogicPlan(SPlanContext* pCxt, SLogicSubplan* pLogicSubplan);
int32_t postSplitOptimize(SPlanContext* pCxt, SLogicSubplan* pLogicSubplan);

/*
 * Boundary between the parallel stage and the generic split.
 *
 * The parallel stage decides every parallel property (dimension, output mode, counts, contract);
 * the split only executes the mechanical steps it asks for. These three helpers are that
 * mechanical half: they build the producer subplan and its exchange, and they derive an
 * exchange's pull contract from a descriptor that was already decided. None of them may choose
 * or override a dimension or an output mode.
 */
SLogicSubplan* splCreateParaProducerSubplan(SPlanContext* pCxt, SLogicNode* pNode, int32_t groupId);
int32_t        splCreateParaProducerExchange(SLogicNode* pParent, SLogicNode* pChild, int32_t groupId,
                                             SExchangeLogicNode** ppExchange);
int32_t        splReplaceWithParaProducerExchange(SLogicSubplan* pSubplan, SLogicNode* pChild, int32_t groupId,
                                                  SExchangeLogicNode** ppExchange);
void           planBuildExchangeParaContract(const SParaExecDesc* pProducer, SExchangeParaContract* pContract);
// Fragment ownership: the parallel stage generated the whole fragment, so Split skips it intact.
bool splSubplanIsParaOwned(const SLogicSubplan* pSubplan);
void splMarkParaOwnedFragment(SLogicSubplan* pSubplan, const char* pReason);
// Mechanically splits one aggregate into a partial input and a final input: the caller decides
// that a two-phase aggregate is wanted, this only applies the existing stable-split shape.
// partialAgg asks the executor for the bounded, batched partial-aggregate mode; it belongs to
// parallel execution only, the serial split uses the ordinary aggregate path.
int32_t splCreatePartAggNode(SAggLogicNode* pMergeAgg, bool partialAgg, SLogicNode** pOutput);
// Mechanically splits one sort into a local sort over the input and the merge keys for its final
// stage; the caller owns the returned key list and decides whether to merge or sort again.
int32_t splCreatePartSortNode(SSortLogicNode* pSort, SLogicNode** pOutputPartSort, SNodeList** pOutputMergeKeys);
// Mechanically splits one window into a partial window over its input plus the merge keys and the
// wstart/tspk rewiring the final merge window needs; the caller decides that a two-phase window is
// wanted and owns the returned key list.
int32_t splCreatePartWindowNode(SPlanContext* pPlanCxt, SWindowLogicNode* pMergeWindow, SLogicNode** pOutputPartWindow,
                                SNodeList** pOutputMergeKeys);
// Builds the order keys a window consumer needs to merge producer shards: group tags, the primary
// timestamp and, for state windows, the second primary key. The caller owns the returned list.
int32_t splCreateWindowOrderKeys(SWindowLogicNode* pWindow, const SNodeList* pGroupTags, SLogicNode* pChild,
                                 SNodeList** pOutputOrderKeys);
int32_t scaleOutLogicPlan(SPlanContext* pCxt, SLogicSubplan* pLogicSubplan, bool disableTemplateScaleOut,
                          SQueryLogicPlan** pLogicPlan);
int32_t createPhysiPlan(SPlanContext* pCxt, SQueryLogicPlan* pLogicPlan, SQueryPlan** pPlan, SArray* pExecNodeList);
int32_t validateQueryPlan(SPlanContext* pCxt, SQueryPlan* pPlan);
int32_t planCheckRequiredExtColumns(const SExtTableNode* pExtNode, const SNodeList* pScanCols);
bool    planFqOuterJoinNeedsNestedFallback(const SJoinLogicNode* pJoin);
bool    planFqExprIsPushable(SNode* pExpr, SScanLogicNode* pScan,
                             const SExtSourceCapability* pCap,
                             const SExtCapSessionOverlay* pOverlay,
                             const SPlanContext* pPlanCxt);
bool    planFqWindowIntervalIsPushable(const SWindowLogicNode* pWin, SScanLogicNode* pScan,
                                     const SExtSourceCapability* pCap,
                                     const SExtCapSessionOverlay* pOverlay,
                                     const SPlanContext* pPlanCxt);
bool    planFqInflux18ExprIsPushable(SNode* pExpr, SScanLogicNode* pScan,
                                    const SExtSourceCapability* pCap, const SExtCapSessionOverlay* pOverlay);

bool        getBatchScanOptionFromHint(SNodeList* pList);
bool        getSortForGroupOptHint(SNodeList* pList);
bool        getParaTablesSortOptHint(SNodeList* pList);
bool        getSmallDataTsSortOptHint(SNodeList* pList);
bool        getSmallDataScanSortOptHint(SNodeList* pList);
bool        getParaControlOptHint(SNodeList* pList);
EJoinAlgorithm getJoinAlgoHint(SNodeList* pList);
// PARA_CONTROL parameter counts the planner understands. A hint with any other count is not a
// usable parallel request and must not change the serial plan.
#define PLAN_PARA_CONTROL_PARAM_NUM_LEGACY 9
#define PLAN_PARA_CONTROL_PARAM_NUM        10
// The PARA_CONTROL hint of a SELECT's hint list, or NULL when the list has none.
const SParaControlHint* getParaControlHintFromHintList(SNodeList* pList);
// A specified hint owns the query: even when it is disabled or malformed it suppresses the
// auto-enable path. An effective hint is specified, enabled and carries a supported parameter
// count -- only such a hint actually enables parallel execution.
SNode* planGetTopLevelAstRoot(const SPlanContext* pCxt);
const SParaControlHint* planGetTopLevelParaControlHint(const SPlanContext* pCxt);
bool planParaControlHintSpecified(const SParaControlHint* pHint);
bool planParaControlHintEffective(const SParaControlHint* pHint);
bool        getOptHint(SNodeList* pList, EHintOption hint);
SLogicNode* getLogicNodeRootNode(SLogicNode* pCurr);
int32_t     collectTableAliasFromNodes(SNode* pNode, SSHashObj** ppRes);
// Collect only aliases that identify scan sources, excluding expression references.
int32_t     collectSourceTableAliasFromNodes(SNode* pNode, SSHashObj** ppRes);
bool        isPartTableAgg(SAggLogicNode* pAgg);
bool        isPartitionedGroupAgg(const SAggLogicNode* pAgg);
bool        isLastRowPartTableAgg(SAggLogicNode* pAgg);
bool        isPartTagAgg(SAggLogicNode* pAgg);
bool        isPartTableWinodw(SWindowLogicNode* pWindow);
bool        isPartTableInterp(SInterpFuncLogicNode* pInterp);
// Call before splitting, while pParent still spans the full consumer chain.
// Checks consumers of merged groups, including their ordering requirements;
// callers must separately check producer and query-context restrictions.
bool planCanMergeOutputGroups(const SLogicNode* pNode);
void        planPromoteScanToTableMerge(SScanLogicNode* pScan, EDataOrderLevel requireLevel,
                                        EDataOrderLevel resultLevel);
int32_t     planReplaceMergeWithSort(SScanLogicNode* pScan, bool* pReplaced);
bool        scanIsSmallDataScanSortHinted(const SScanLogicNode* pScan);
// The operator holding a temporal join's effective-time keys, or NULL.
SNode* planGetTemporalJoinTimeCond(const SJoinLogicNode* pJoin);
// Clones pExpr; the caller owns the returned condition on success.
int32_t planCreateIsNotNullCond(const SNode* pExpr, SNode** ppCond);
int32_t planCreateJoinInputSort(SLogicNode* pChild, SNode* pKey, EOrder order,
                                SLogicNode** ppSort);
SColumnNode* planSingleDataColumn(SNode* pExpr);
void planSetParentOrder(SLogicNode* pNode, EOrder order,
                        SLogicNode* pNodeForcePropagate);
// Defined in planSpliter.c; shared so planReplaceMergeWithSort builds the same
// scan sort keys as the table-merge-scan split path instead of duplicating them.
int32_t     stbSplFindPrimaryKeyFromScan(SScanLogicNode* pScan, SNode** ppNode);
int32_t     stbSplFindPkFromScan(SScanLogicNode* pScan, SNode** ppNode);
int32_t     stbSplCreateMergeKeysByExpr(SNode* pExpr, EOrder order, SNodeList** pMergeKeys);
bool        keysHasCol(SNodeList* pKeys);
bool        keysHasTagOrTbname(SNodeList* pKeys);
bool        partitionKeyHasOrdinaryColumn(SNode* pKey);
bool        partitionKeyHasTagOrTbname(SNode* pKey);
bool        partitionKeysAreOrdinaryColumns(SNodeList* pKeys);
bool        keysHasTbname(SNodeList* pKeys);
bool        planAggFuncsHasFirst(SNodeList* pFuncs);
bool        projectCouldMergeUnsortDataBlock(SProjectLogicNode* pProject);
SFunctionNode* createGroupKeyAggFunc(SExprNode* pGroupExpr);
int32_t getTimeRangeFromNode(SNode** pPrimaryKeyCond, STimeWindow* pTimeRange, bool* pIsStrict);
int32_t tagScanSetExecutionMode(SScanLogicNode* pScan);

#define CLONE_LIMIT 1
#define CLONE_SLIMIT 1 << 1
#define CLONE_LIMIT_SLIMIT (CLONE_LIMIT | CLONE_SLIMIT)
bool    limitHasFiniteRows(const SNode* pLimit);
int32_t cloneLimit(SLogicNode* pParent, SLogicNode* pChild, uint8_t cloneWhat, bool* pCloned);
int32_t sortPriKeyOptGetSequencingNodesImpl(SLogicNode* pNode, bool groupSort, SSortLogicNode* pSort,
                                                   bool* pNotOptimize, SNodeList** pSequencingNodes, bool* keepSort);
bool isColRefExpr(const SColumnNode* pCol, const SExprNode* pExpr);
void rewriteTargetsWithResId(SNodeList* pTargets);
bool checkScanLogicNode(SLogicNode* pNode);
bool inStreamCalcClause(SPlanContext* pCxt);
bool inStreamTriggerClause(SPlanContext* pCxt);
// streamVtableScanPrune decision for a stream vtable scan.
bool planStreamVtableScanPruneEnabled(bool isCalc, bool isTrigger, bool topicQuery, bool hasAlignCols,
                                      bool hasExternalRef);

#ifdef __cplusplus
}
#endif

#endif /*_TD_PLANNER_IMPL_H_*/
