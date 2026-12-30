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
#include "plannodes.h"

typedef struct SScaleOutContext {
  SPlanContext* pPlanCxt;
  int32_t       subplanId;
  bool          disableTemplateScaleOut;
} SScaleOutContext;

static int32_t setSubplanVgroup(SLogicSubplan* pSubplan, const SVgroupInfo* pVgroup) {
  pSubplan->pVgroupList = taosMemoryCalloc(1, sizeof(SVgroupsInfo) + sizeof(SVgroupInfo));
  if (NULL == pSubplan->pVgroupList) {
    return terrno;
  }
  memcpy(pSubplan->pVgroupList->vgroups, pVgroup, sizeof(SVgroupInfo));
  pSubplan->pVgroupList->numOfVgroups = 1;
  return TSDB_CODE_SUCCESS;
}

static SLogicSubplan* singleCloneSubLogicPlan(SScaleOutContext* pCxt, SLogicSubplan* pSrc, int32_t level) {
  // Log pRemoteLogicPlan on external scans before cloning.
  if (pSrc->pNode != NULL && nodeType(pSrc->pNode) == QUERY_NODE_LOGIC_PLAN_SCAN &&
      ((SScanLogicNode*)pSrc->pNode)->scanType == SCAN_TYPE_EXTERNAL) {
    SScanLogicNode* pS = (SScanLogicNode*)pSrc->pNode;
    planDebug("FQ-SCALEOUT: before clone scan=%p pRemoteLogicPlan=%p type=%d",
              pS, pS->pRemoteLogicPlan,
              pS->pRemoteLogicPlan ? (int)nodeType(pS->pRemoteLogicPlan) : -1);
  }
  SLogicSubplan* pDst = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, (SNode**)&pDst);
  if (NULL == pDst) {
    terrno = code;
    return NULL;
  }
  pDst->pNode = NULL;
  code = nodesCloneNode((SNode*)pSrc->pNode, (SNode**)&pDst->pNode);
  if (NULL == pDst->pNode) {
    terrno = code;
    nodesDestroyNode((SNode*)pDst);
    return NULL;
  }
  pDst->subplanType = pSrc->subplanType;
  pDst->level = level;
  pDst->id.queryId = pSrc->id.queryId;
  pDst->id.groupId = pSrc->id.groupId;
  pDst->id.subplanId = pCxt->subplanId++;
  pDst->splitFlag = pSrc->splitFlag;
  // The pin that keeps a consumer on its child's execution node travels with the subplan. Dropping
  // it here would leave a clone that hosts a local block exchange but is free to be scheduled
  // anywhere, and the plan-level validation rejects exactly that.
  pDst->execOnChildNode = pSrc->execOnChildNode;
  pDst->processOneBlock = pSrc->processOneBlock;
  pDst->keepResultOrder = pSrc->keepResultOrder;
  pDst->dynTbname = pSrc->dynTbname;
  // Log pRemoteLogicPlan on external scans after cloning.
  if (pDst->pNode != NULL && nodeType(pDst->pNode) == QUERY_NODE_LOGIC_PLAN_SCAN &&
      ((SScanLogicNode*)pDst->pNode)->scanType == SCAN_TYPE_EXTERNAL) {
    SScanLogicNode* pS = (SScanLogicNode*)pDst->pNode;
    planDebug("FQ-SCALEOUT: after  clone scan=%p pRemoteLogicPlan=%p type=%d",
              pS, pS->pRemoteLogicPlan,
              pS->pRemoteLogicPlan ? (int)nodeType(pS->pRemoteLogicPlan) : -1);
  }
  return pDst;
}

static int32_t doSetScanVgroup(SLogicNode* pNode, const SVgroupInfo* pVgroup, bool* pFound) {
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    if (!pScan->pVgroupList) {
      pScan->pVgroupList = taosMemoryCalloc(1, sizeof(SVgroupsInfo) + sizeof(SVgroupInfo));
      if (NULL == pScan->pVgroupList) {
        return terrno;
      }
    }
    memcpy(pScan->pVgroupList->vgroups, pVgroup, sizeof(SVgroupInfo));
    pScan->pVgroupList->numOfVgroups = 1;
    *pFound = true;
    return TSDB_CODE_SUCCESS;
  } else if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pNode)) {
    SDynQueryCtrlLogicNode* pCtrl = (SDynQueryCtrlLogicNode*)pNode;
    if (DYN_QTYPE_VTB_SCAN == pCtrl->qType) {
      pCtrl->vtbScan.pVgroupList = taosMemoryCalloc(1, sizeof(SVgroupsInfo) + sizeof(SVgroupInfo));
      if (NULL == pCtrl->vtbScan.pVgroupList) {
        return terrno;
      }
      memcpy(pCtrl->vtbScan.pVgroupList->vgroups, pVgroup, sizeof(SVgroupInfo));
      pCtrl->vtbScan.pVgroupList->numOfVgroups = 1;
      *pFound = true;
      return TSDB_CODE_SUCCESS;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = doSetScanVgroup((SLogicNode*)pChild, pVgroup, pFound);
    if (TSDB_CODE_SUCCESS != code || *pFound) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t setScanVgroup(SLogicNode* pNode, const SVgroupInfo* pVgroup) {
  bool found = false;
  return doSetScanVgroup(pNode, pVgroup, &found);
}

static int32_t scaleOutByVgroups(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level, SNodeList* pGroup) {
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < pSubplan->pVgroupList->numOfVgroups; ++i) {
    SLogicSubplan* pNewSubplan = singleCloneSubLogicPlan(pCxt, pSubplan, level);
    if (NULL == pNewSubplan) {
      return terrno;
    }
    code = setSubplanVgroup(pNewSubplan, pSubplan->pVgroupList->vgroups + i);
    if (TSDB_CODE_SUCCESS == code) {
      code = setScanVgroup(pNewSubplan->pNode, pSubplan->pVgroupList->vgroups + i);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(pGroup, (SNode*)pNewSubplan);
    }
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pNewSubplan);
      break;
    }
  }
  return code;
}

static int32_t scaleOutForMerge(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level, SNodeList* pGroup) {
  return nodesListStrictAppend(pGroup, (SNode*)singleCloneSubLogicPlan(pCxt, pSubplan, level));
}

static int32_t scaleOutForInsertValues(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level,
                                       SNodeList* pGroup) {
  SVnodeModifyLogicNode* pNode = (SVnodeModifyLogicNode*)pSubplan->pNode;
  size_t                 numOfVgroups = taosArrayGetSize(pNode->pDataBlocks);
  int32_t                code = 0;
  for (int32_t i = 0; i < numOfVgroups; ++i) {
    SLogicSubplan* pNewSubplan = singleCloneSubLogicPlan(pCxt, pSubplan, level);
    if (NULL == pNewSubplan) {
      return terrno;
    }
    ((SVnodeModifyLogicNode*)pNewSubplan->pNode)->pVgDataBlocks = (SVgDataBlocks*)taosArrayGetP(pNode->pDataBlocks, i);
    if (TSDB_CODE_SUCCESS != (code = nodesListStrictAppend(pGroup, (SNode*)pNewSubplan))) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t scaleOutForInsert(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level, SNodeList* pGroup) {
  SVnodeModifyLogicNode* pNode = (SVnodeModifyLogicNode*)pSubplan->pNode;
  if (NULL == pNode->node.pChildren) {
    return scaleOutForInsertValues(pCxt, pSubplan, level, pGroup);
  }
  return scaleOutForMerge(pCxt, pSubplan, level, pGroup);
}

static int32_t scaleOutForModify(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level, SNodeList* pGroup) {
  SVnodeModifyLogicNode* pNode = (SVnodeModifyLogicNode*)pSubplan->pNode;
  if (MODIFY_TABLE_TYPE_DELETE == pNode->modifyType) {
    return scaleOutByVgroups(pCxt, pSubplan, level, pGroup);
  }
  return scaleOutForInsert(pCxt, pSubplan, level, pGroup);
}

static int32_t scaleOutForScan(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level, SNodeList* pGroup) {
  if (pSubplan->pVgroupList) {
    return scaleOutByVgroups(pCxt, pSubplan, level, pGroup);
  } else {
    return scaleOutForMerge(pCxt, pSubplan, level, pGroup);
  }
}

static int32_t scaleOutForCompute(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level, SNodeList* pGroup) {
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < pSubplan->numOfComputeNodes; ++i) {
    SLogicSubplan* pNewSubplan = singleCloneSubLogicPlan(pCxt, pSubplan, level);
    if (NULL == pNewSubplan) {
      return terrno;
    }
    code = nodesListStrictAppend(pGroup, (SNode*)pNewSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  return code;
}

static int32_t pushHierarchicalPlanForCompute(SNodeList* pParentsGroup, SNodeList* pCurrentGroup) {
  SNode*  pChild = NULL;
  SNode*  pParent = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  if (pParentsGroup->length == pCurrentGroup->length) {
    FORBOTH(pChild, pCurrentGroup, pParent, pParentsGroup) {
      code = nodesListMakeAppend(&(((SLogicSubplan*)pParent)->pChildren), pChild);
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesListMakeAppend(&(((SLogicSubplan*)pChild)->pParents), pParent);
      }
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
    }
  } else {
    FOREACH(pChild, pCurrentGroup) {
      SNode* pParent = NULL;
      FOREACH(pParent, pParentsGroup) {
        code = nodesListMakeAppend(&(((SLogicSubplan*)pParent)->pChildren), pChild);
        if (TSDB_CODE_SUCCESS == code) {
          code = nodesListMakeAppend(&(((SLogicSubplan*)pChild)->pParents), pParent);
        }
      }
    }
  }

  return code;
}

static bool isComputeGroup(SNodeList* pGroup) {
  if (0 == LIST_LENGTH(pGroup)) {
    return false;
  }
  return SUBPLAN_TYPE_COMPUTE == ((SLogicSubplan*)nodesListGetNode(pGroup, 0))->subplanType;
}

static int32_t pushHierarchicalPlanForNormal(SNodeList* pParentsGroup, SNodeList* pCurrentGroup) {
  int32_t code = TSDB_CODE_SUCCESS;
  bool    topLevel = (0 == LIST_LENGTH(pParentsGroup));
  SNode*  pChild = NULL;
  FOREACH(pChild, pCurrentGroup) {
    if (topLevel) {
      code = nodesListAppend(pParentsGroup, pChild);
    } else {
      SNode* pParent = NULL;
      FOREACH(pParent, pParentsGroup) {
        code = nodesListMakeAppend(&(((SLogicSubplan*)pParent)->pChildren), pChild);
        if (TSDB_CODE_SUCCESS == code) {
          code = nodesListMakeAppend(&(((SLogicSubplan*)pChild)->pParents), pParent);
        }
      }
    }
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  return code;
}

static int32_t pushHierarchicalPlan(SNodeList* pParentsGroup, SNodeList* pCurrentGroup) {
  if (isComputeGroup(pParentsGroup)) {
    return pushHierarchicalPlanForCompute(pParentsGroup, pCurrentGroup);
  }
  return pushHierarchicalPlanForNormal(pParentsGroup, pCurrentGroup);
}

static bool hasTargetSpecificOperator(const SLogicNode* pNode) {
  if (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE ||
      (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL &&
       ((const SDynQueryCtrlLogicNode*)pNode)->qType == DYN_QTYPE_VTB_SCAN)) return true;
  if (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_SCAN) {
    const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
    if (pScan->tableType == TSDB_SYSTEM_TABLE &&
        (strcmp(pScan->tableName.tname, TSDB_INS_TABLE_DNODE_VARIABLES) == 0 ||
         strcmp(pScan->tableName.tname, TSDB_INS_TABLE_CPU_ALLOCATION) == 0)) return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (hasTargetSpecificOperator((SLogicNode*)pChild)) return true;
  }
  return false;
}

static bool canUseTemplateScaleOut(SScaleOutContext* pCxt, SLogicSubplan* pPlan, SNodeList* pParents) {
  if (!pPlan->pVgroupList || pPlan->pVgroupList->numOfVgroups <= 1 || LIST_LENGTH(pPlan->pChildren) ||
      isComputeGroup(pParents) || pCxt->disableTemplateScaleOut || pCxt->pPlanCxt->topicQuery ||
      inStreamCalcClause(pCxt->pPlanCxt) || inStreamTriggerClause(pCxt->pPlanCxt)) return false;
  bool eligible = pPlan->subplanType == SUBPLAN_TYPE_SCAN || pPlan->subplanType == SUBPLAN_TYPE_HSYSSCAN ||
                  (pPlan->subplanType == SUBPLAN_TYPE_MODIFY &&
                   ((SVnodeModifyLogicNode*)pPlan->pNode)->modifyType == MODIFY_TABLE_TYPE_DELETE);
  return eligible && !hasTargetSpecificOperator(pPlan->pNode);
}

static int32_t scaleOutTemplate(SScaleOutContext* pCxt, SLogicSubplan* pPlan, int32_t level, SNodeList* pGroup) {
  SLogicSubplan* pTemplate = singleCloneSubLogicPlan(pCxt, pPlan, level);
  if (!pTemplate) return terrno;
  int32_t code = setScanVgroup(pTemplate->pNode, pPlan->pVgroupList->vgroups);
  if (code != TSDB_CODE_SUCCESS) {
    nodesDestroyNode((SNode*)pTemplate);
    return code;
  }
  pTemplate->pVgroupList = pPlan->pVgroupList;
  pPlan->pVgroupList = NULL;
  pTemplate->isTemplate = true;
  pTemplate->baseSubplanId = pTemplate->id.subplanId;
  pCxt->subplanId += pTemplate->pVgroupList->numOfVgroups - 1;
  return nodesListStrictAppend(pGroup, (SNode*)pTemplate);
}

static int32_t doScaleOut(SScaleOutContext* pCxt, SLogicSubplan* pSubplan, int32_t level, SNodeList* pParentsGroup) {
  SNodeList* pCurrentGroup = NULL;
  int32_t    code = nodesMakeList(&pCurrentGroup);
  if (NULL == pCurrentGroup) {
    return code;
  }

  if (canUseTemplateScaleOut(pCxt, pSubplan, pParentsGroup)) {
    code = scaleOutTemplate(pCxt, pSubplan, level, pCurrentGroup);
  } else {
    switch (pSubplan->subplanType) {
      case SUBPLAN_TYPE_MERGE:
        code = scaleOutForMerge(pCxt, pSubplan, level, pCurrentGroup);
        break;
      case SUBPLAN_TYPE_SCAN:
      case SUBPLAN_TYPE_HSYSSCAN:
        code = scaleOutForScan(pCxt, pSubplan, level, pCurrentGroup);
        break;
      case SUBPLAN_TYPE_MODIFY:
        code = scaleOutForModify(pCxt, pSubplan, level, pCurrentGroup);
        break;
      case SUBPLAN_TYPE_COMPUTE:
        code = scaleOutForCompute(pCxt, pSubplan, level, pCurrentGroup);
        break;
      default:
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = pushHierarchicalPlan(pParentsGroup, pCurrentGroup);
  }

  if (TSDB_CODE_SUCCESS == code) {
    SNode* pChild;
    FOREACH(pChild, pSubplan->pChildren) {
      code = doScaleOut(pCxt, (SLogicSubplan*)pChild, level + 1, pCurrentGroup);
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
    }
  }

  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(pCurrentGroup);
  } else {
    nodesClearList(pCurrentGroup);
  }

  return code;
}

static SQueryLogicPlan* makeQueryLogicPlan() {
  SQueryLogicPlan* pLogicPlan = NULL;
  int32_t          code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN, (SNode**)&pLogicPlan);
  if (NULL == pLogicPlan) {
    terrno = code;
    return NULL;
  }
  pLogicPlan->pTopSubplans = NULL;
  code = nodesMakeList(&pLogicPlan->pTopSubplans);
  if (NULL == pLogicPlan->pTopSubplans) {
    nodesDestroyNode((SNode*)pLogicPlan);
    terrno = code;
    return NULL;
  }
  return pLogicPlan;
}

int32_t scaleOutLogicPlan(SPlanContext* pCxt, SLogicSubplan* pLogicSubplan, bool disableTemplateScaleOut,
                          SQueryLogicPlan** pLogicPlan) {
  SQueryLogicPlan* pPlan = makeQueryLogicPlan();
  if (NULL == pPlan) {
    return terrno;
  }

  SScaleOutContext cxt = {.pPlanCxt = pCxt, .subplanId = 1, .disableTemplateScaleOut = disableTemplateScaleOut};
  int32_t          code = doScaleOut(&cxt, pLogicSubplan, 0, pPlan->pTopSubplans);
  if (TSDB_CODE_SUCCESS == code) {
    *pLogicPlan = pPlan;
  } else {
    nodesDestroyNode((SNode*)pPlan);
  }

  return code;
}
