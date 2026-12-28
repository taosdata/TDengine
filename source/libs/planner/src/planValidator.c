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

#include "planInt.h"

#include "catalog.h"
#include "functionMgt.h"
#include "systable.h"
#include "tglobal.h"

typedef struct SValidatePlanContext {
  SPlanContext* pPlanCxt;
  int32_t       errCode;
} SValidatePlanContext;

int32_t doValidatePhysiNode(SValidatePlanContext* pCxt, SNode* pNode);

int32_t validateMergePhysiNode(SValidatePlanContext* pCxt, SMergePhysiNode* pMerge) {
  if ((NULL != pMerge->node.pLimit || NULL != pMerge->node.pSlimit) && pMerge->type == MERGE_TYPE_NON_SORT) {
    planError("no limit&slimit supported for non sort merge, pLimit:%p", pMerge->node.pLimit);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t validateLocalMergePhysiNode(const SPhysiNode* pNode, int32_t* pCount) {
  if (NULL == pNode || NULL == pCount) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (LOCAL_MERGE_NONE == pNode->paraPlan.para.localMergeScope) {
    if (LOCAL_MERGE_ROLE_NONE != pNode->paraPlan.para.localMergeRole || 0 != pNode->paraPlan.para.localMergeFunctionId ||
        LOCAL_MERGE_REDUCER_NONE != pNode->paraPlan.para.localMergeReducerId) {
      planError("local-merge fields are set without a scope, nodeType:%d, role:%d, functionId:%d, reducerId:%d",
                nodeType((const SNode*)pNode), pNode->paraPlan.para.localMergeRole, pNode->paraPlan.para.localMergeFunctionId,
                pNode->paraPlan.para.localMergeReducerId);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
  } else {
    if (++(*pCount) > 1 ||
        (LOCAL_MERGE_ROLE_PRODUCER != pNode->paraPlan.para.localMergeRole &&
         LOCAL_MERGE_ROLE_CONSUMER != pNode->paraPlan.para.localMergeRole) ||
        pNode->paraPlan.para.localMergeFunctionId <= 0 || pNode->paraPlan.para.localMergeReducerId <= LOCAL_MERGE_REDUCER_NONE) {
      planError("invalid local-merge physical contract, nodeType:%d, scope:%d, role:%d, functionId:%d, reducerId:%d, count:%d",
                nodeType((const SNode*)pNode), pNode->paraPlan.para.localMergeScope, pNode->paraPlan.para.localMergeRole,
                pNode->paraPlan.para.localMergeFunctionId, pNode->paraPlan.para.localMergeReducerId, *pCount);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
    if (LOCAL_MERGE_REDUCER_EX_INTERVAL == pNode->paraPlan.para.localMergeReducerId) {
      bool producer = LOCAL_MERGE_ROLE_PRODUCER == pNode->paraPlan.para.localMergeRole &&
                      QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL == nodeType((const SNode*)pNode) &&
                      ((const SIntervalPhysiNode*)pNode)->exInterval;
      bool consumer = LOCAL_MERGE_ROLE_CONSUMER == pNode->paraPlan.para.localMergeRole &&
                      QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL == nodeType((const SNode*)pNode) &&
                      ((const SIntervalPhysiNode*)pNode)->exInterval;
      if (!producer && !consumer) {
        planError("EX_INTERVAL local-merge role does not match physical node, nodeType:%d, role:%d",
                  nodeType((const SNode*)pNode), pNode->paraPlan.para.localMergeRole);
        return TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = validateLocalMergePhysiNode((const SPhysiNode*)pChild, pCount);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t validateSubplanNode(SValidatePlanContext* pCxt, SSubplan* pSubPlan) {
  if (SUBPLAN_TYPE_MODIFY == pSubPlan->subplanType) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t localMergeCount = 0;
  int32_t code = validateLocalMergePhysiNode(pSubPlan->pNode, &localMergeCount);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return doValidatePhysiNode(pCxt, (SNode*)pSubPlan->pNode);
}

int32_t validateQueryPlanNode(SValidatePlanContext* pCxt, SQueryPlan* pPlan) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode* pNode = NULL;
  FOREACH(pNode, pPlan->pSubplans) {
    if (QUERY_NODE_NODE_LIST != nodeType(pNode)) {
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
      break;
    }

    SNode* pSubNode = NULL;
    SNodeListNode* pSubplans = (SNodeListNode*)pNode;
    FOREACH(pSubNode, pSubplans->pNodeList) {
      code = doValidatePhysiNode(pCxt, pSubNode);
      if (code) break;
    }
    if (code) break;
  }

  return code;
}

int32_t doValidatePhysiNode(SValidatePlanContext* pCxt, SNode* pNode) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      return validateMergePhysiNode(pCxt, (SMergePhysiNode*)pNode);
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
    case QUERY_NODE_PHYSICAL_PLAN_INSERT:
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      break;
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      return validateSubplanNode(pCxt, (SSubplan*)pNode);
    case QUERY_NODE_PHYSICAL_PLAN:
      return validateQueryPlanNode(pCxt, (SQueryPlan *)pNode);
    default:
      break;
  }

  return TSDB_CODE_SUCCESS;
}

static void destoryValidatePlanContext(SValidatePlanContext* pCxt) {

}

int32_t validateQueryPlan(SPlanContext* pCxt, SQueryPlan* pPlan) {
  SValidatePlanContext cxt = {.pPlanCxt = pCxt,
                              .errCode = TSDB_CODE_SUCCESS
                             };

  int32_t code = TSDB_CODE_SUCCESS;
  SNode* pNode = NULL;
  code = validateQueryPlanNode(&cxt, pPlan);

  destoryValidatePlanContext(&cxt);
  return code;
}
