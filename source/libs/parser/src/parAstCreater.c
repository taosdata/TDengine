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

#ifndef TD_ASTRA
#include <uv.h>
#endif

#include <ctype.h>
#include <regex.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>

#include "nodes.h"
#include "parAst.h"
#include "parUtil.h"
#include "tglobal.h"
#include "ttime.h"
#include "tmysqltime.h"
#include "cmdnodes.h"
#include "osMemory.h"
#include "osString.h"
#include "parToken.h"
#include "tdef.h"
#include "tmsg.h"
#include "ttokendef.h"
#include "tcompare.h"
#include "tlog.h"

#define CHECK_MAKE_NODE(p) \
  do {                     \
    if (NULL == (p)) {     \
      goto _err;           \
    }                      \
  } while (0)

#define CHECK_OUT_OF_MEM(p)   \
  do {                        \
    if (NULL == (p)) {        \
      pCxt->errCode = terrno; \
      goto _err;              \
    }                         \
  } while (0)

#define CHECK_PARSER_STATUS(pCxt)             \
  do {                                        \
    if (TSDB_CODE_SUCCESS != pCxt->errCode) { \
      goto _err;                              \
    }                                         \
  } while (0)

#define CHECK_NAME(p) \
  do {                \
    if (!p) {         \
      goto _err;      \
    }                 \
  } while (0)

#define COPY_STRING_FORM_ID_TOKEN(buf, pToken) \
  tstrncpy(buf, (pToken)->z, ((pToken)->n) < sizeof(buf) ? ((pToken)->n) + 1 : sizeof(buf))
#define TRIM_STRING_FORM_ID_TOKEN(buf, pToken)                      \
  do {                                                              \
    if (pToken->z[0] == '`') {                                      \
      (void)trimString(pToken->z, pToken->n, buf, sizeof(buf));     \
    } else {                                                        \
      COPY_STRING_FORM_ID_TOKEN(buf, pToken);                       \
    }                                                               \
  } while (0)
#define COPY_STRING_FORM_STR_TOKEN(buf, pToken)                                   \
  do {                                                                            \
    if ((pToken)->n > 2) {                                                        \
      tstrncpy(buf, (pToken)->z + 1, TMIN((pToken)->n - 2, sizeof(buf) - 1) + 1); \
    }                                                                             \
  } while (0)

#define COPY_COW_STR_FROM_ID_TOKEN(cow, pToken)                  \
  do {                                                           \
    if (pToken->z[0] == '`') {                                   \
      (cow) = xCreateCowStr((pToken)->n - 2, (pToken)->z + 1, true); \
    } else {                                                     \
      (cow) = xCreateCowStr((pToken)->n, (pToken)->z, true); \
    }                                                            \
  } while (0)
SToken nil_token = {.type = TK_NK_NIL, .n = 0, .z = NULL};

static int32_t copyCowStrFromStrToken(CowStr* pCow, const SToken* pToken) {
  if (pCow == NULL || pToken == NULL || pToken->n <= 2) {
    return TSDB_CODE_SUCCESS;
  }

  char* value = taosMemoryCalloc(1, pToken->n - 1);
  if (value == NULL) {
    return terrno;
  }

  pCow->len = trimString(pToken->z, pToken->n, value, pToken->n - 1);
  pCow->ptr = value;
  pCow->shouldFree = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t copyCowStrFromIdToken(CowStr* pCow, const SToken* pToken) {
  if (pCow == NULL || pToken == NULL || pToken->n <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pToken->z[0] != '`') {
    *pCow = xCreateCowStr(pToken->n, pToken->z, true);
    return pCow->ptr == NULL ? terrno : TSDB_CODE_SUCCESS;
  }

  if (pToken->n <= 2) {
    return TSDB_CODE_SUCCESS;
  }

  char* value = taosMemoryCalloc(1, pToken->n - 1);
  if (value == NULL) {
    return terrno;
  }

  int32_t len = 0;
  for (uint32_t i = 1; i < pToken->n - 1; ++i) {
    value[len++] = pToken->z[i];
    if (pToken->z[i] == '`' && i + 1 < pToken->n - 1 && pToken->z[i + 1] == '`') {
      ++i;
    }
  }

  pCow->len = len;
  pCow->ptr = value;
  pCow->shouldFree = true;
  return TSDB_CODE_SUCCESS;
}

void initAstCreateContext(SParseContext* pParseCxt, SAstCreateContext* pCxt) {
  memset(pCxt, 0, sizeof(SAstCreateContext));
  pCxt->pQueryCxt = pParseCxt;
  pCxt->msgBuf.buf = pParseCxt->pMsg;
  pCxt->msgBuf.len = pParseCxt->msgLen;
  pCxt->notSupport = false;
  pCxt->pRootNode = NULL;
  pCxt->placeholderNo = 0;
  pCxt->pPlaceholderValues = NULL;
  pCxt->errCode = TSDB_CODE_SUCCESS;
  pCxt->lookaheadPos = -1;
  pCxt->trailingTriviaPos = -1;
  pCxt->pStreamTimeInfo = NULL;
  pCxt->hasXor = false;
}

static void trimEscape(SAstCreateContext* pCxt, SToken* pName, bool trimStar) {
  // todo need to deal with `ioo``ii` -> ioo`ii: done
  if (NULL != pName && pName->n > 1 && TS_ESCAPE_CHAR == pName->z[0]) {
    if (!pCxt->pQueryCxt->hasDupQuoteChar) {
      pName->z += 1;
      pName->n -= 2;
      // * is forbidden as an identifier name
      if (pName->z[0] == '*' && trimStar && pName->n == 1) {
        pName->z[0] = '\0';
        pName->n = 0;
      }
    } else {
      int32_t i = 1, j = 0;
      for (; i < pName->n - 1; ++i) {
        if ((pName->z[i] == TS_ESCAPE_CHAR) && (pName->z[i + 1] == TS_ESCAPE_CHAR)) {
          pName->z[j++] = TS_ESCAPE_CHAR;
          ++i;
        } else {
          pName->z[j++] = pName->z[i];
        }
      }
      pName->n = j;
    }
  }
}

static bool checkUserName(SAstCreateContext* pCxt, SToken* pUserName) {
  if (NULL == pUserName) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
  } else {
    if (pUserName->n >= TSDB_USER_LEN) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG);
    }
  }
  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    trimEscape(pCxt, pUserName, true);
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode;
}



static bool isValidPassword(SAstCreateContext* pCxt, const char* password, bool imported) {
  if (imported) {
    return strlen(password) == TSDB_PASSWORD_LEN;
  }
  // leave actual password validation to server side as client/server may have different
  // 'enableStrongPassword' and 'enableAdvancedSecurity' settings, and client-side
  // validation may cause confusions.
  return true;
}



static int32_t parsePort(SAstCreateContext* pCxt, const char* p, int32_t* pPort) {
  *pPort = taosStr2Int32(p, NULL, 10);
  if (*pPort >= UINT16_MAX || *pPort <= 0) {
    return generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_PORT);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t parseEndpoint(SAstCreateContext* pCxt, const SToken* pEp, char* pFqdn, int32_t* pPort) {
  if (pEp->n >= (NULL == pPort ? (TSDB_FQDN_LEN + 1 + 5) : TSDB_FQDN_LEN)) {  // format 'fqdn:port' or 'fqdn'
    return generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG);
  }

  char ep[TSDB_FQDN_LEN + 1 + 5] = {0};
  COPY_STRING_FORM_ID_TOKEN(ep, pEp);
  (void)strdequote(ep);
  (void)strtrim(ep);
  if (NULL == pPort) {
    tstrncpy(pFqdn, ep, TSDB_FQDN_LEN);
    return TSDB_CODE_SUCCESS;
  }
  char* pColon = strrchr(ep, ':');
  if (NULL == pColon) {
    *pPort = tsServerPort;
    tstrncpy(pFqdn, ep, TSDB_FQDN_LEN);
    return TSDB_CODE_SUCCESS;
  }
  TAOS_STRNCPY(pFqdn, ep, pColon - ep);
  return parsePort(pCxt, pColon + 1, pPort);
}

static bool checkAndSplitEndpoint(SAstCreateContext* pCxt, const SToken* pEp, const SToken* pPortToken, char* pFqdn,
                                  int32_t* pPort) {
  if (NULL == pEp) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return false;
  }

  if (NULL != pPortToken) {
    pCxt->errCode = parsePort(pCxt, pPortToken->z, pPort);
  }

  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    pCxt->errCode = parseEndpoint(pCxt, pEp, pFqdn, (NULL != pPortToken ? NULL : pPort));
  }

  return TSDB_CODE_SUCCESS == pCxt->errCode;
}

static bool checkObjName(SAstCreateContext* pCxt, SToken* pObjName, bool need) {
  if (NULL == pObjName || TK_NK_NIL == pObjName->type) {
    if (need) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME);
    }
  } else {
    trimEscape(pCxt, pObjName, true);
    if (pObjName->n >= TSDB_OBJ_NAME_LEN || pObjName->n == 0) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pObjName->z);
    }
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode;
}

static bool checkDbName(SAstCreateContext* pCxt, SToken* pDbName, bool demandDb) {
  if (NULL == pDbName) {
    if (demandDb && NULL == pCxt->pQueryCxt->db && pCxt->pQueryCxt->currentExtSource[0] == '\0') {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_DB_NOT_SPECIFIED);
    }
  } else {
    trimEscape(pCxt, pDbName, true);
    if (pDbName->n >= TSDB_DB_NAME_LEN || (demandDb && (pDbName->n == 0))) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pDbName->z);
    }
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode;
}

static bool checkTableDbName(SAstCreateContext* pCxt, SToken* pDbName, const SToken* pTableName) {
  SParseContext* context = pCxt->pQueryCxt;
  if (!pDbName && !context->db && !context->currentExtSource[0] && context->reloadUnboundTable) {
    if (!context->reloadUnboundTable[0]) {
      snprintf(context->reloadUnboundTable, TSDB_TABLE_NAME_LEN, "%.*s", (int)pTableName->n, pTableName->z);
    }
    return true;
  }
  return checkDbName(pCxt, pDbName, true);
}

static bool checkTableName(SAstCreateContext* pCxt, SToken* pTableName) {
  trimEscape(pCxt, pTableName, true);
  if (NULL != pTableName && pTableName->type != TK_NK_NIL &&
      (pTableName->n >= TSDB_TABLE_NAME_LEN || pTableName->n == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pTableName->z);
    return false;
  }
  return true;
}

static bool checkColumnName(SAstCreateContext* pCxt, SToken* pColumnName) {
  trimEscape(pCxt, pColumnName, true);
  if (NULL != pColumnName && pColumnName->type != TK_NK_NIL &&
      (pColumnName->n >= TSDB_COL_NAME_LEN || pColumnName->n == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pColumnName->z);
    return false;
  }
  return true;
}

static bool checkIndexName(SAstCreateContext* pCxt, SToken* pIndexName) {
  trimEscape(pCxt, pIndexName, true);
  if (NULL != pIndexName && (pIndexName->n >= TSDB_INDEX_NAME_LEN || pIndexName->n == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pIndexName->z);
    return false;
  }
  return true;
}

static bool checkTopicName(SAstCreateContext* pCxt, SToken* pTopicName) {
  trimEscape(pCxt, pTopicName, true);
  if (pTopicName->n >= TSDB_TOPIC_NAME_LEN || pTopicName->n == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pTopicName->z);
    return false;
  }
  return true;
}

static bool checkCGroupName(SAstCreateContext* pCxt, SToken* pCGroup) {
  trimEscape(pCxt, pCGroup, true);
  if (pCGroup->n >= TSDB_CGROUP_LEN || pCGroup->n == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pCGroup->z);
    return false;
  }
  return true;
}

static bool checkViewName(SAstCreateContext* pCxt, SToken* pViewName) {
  trimEscape(pCxt, pViewName, true);
  if (pViewName->n >= TSDB_VIEW_NAME_LEN || pViewName->n == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pViewName->z);
    return false;
  }
  return true;
}

static bool checkStreamName(SAstCreateContext* pCxt, SToken* pStreamName) {
  trimEscape(pCxt, pStreamName, true);
  if (pStreamName->n >= TSDB_STREAM_NAME_LEN || pStreamName->n == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pStreamName->z);
    return false;
  }
  return true;
}

static bool checkComment(SAstCreateContext* pCxt, const SToken* pCommentToken, bool demand) {
  if (NULL == pCommentToken) {
    pCxt->errCode = demand ? TSDB_CODE_PAR_SYNTAX_ERROR : TSDB_CODE_SUCCESS;
  } else if (pCommentToken->n >= (TSDB_TB_COMMENT_LEN + 2)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_COMMENT_TOO_LONG);
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode;
}

static bool checkRsmaName(SAstCreateContext* pCxt, SToken* pRsmaToken) {
  trimEscape(pCxt, pRsmaToken, true);
  if (NULL == pRsmaToken) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
  } else if (pRsmaToken->n >= TSDB_TABLE_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_TSMA_NAME_TOO_LONG);
  } else if (pRsmaToken->n == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pRsmaToken->z);
  }
  return pCxt->errCode == TSDB_CODE_SUCCESS;
}

static bool checkTsmaName(SAstCreateContext* pCxt, SToken* pTsmaToken) {
  trimEscape(pCxt, pTsmaToken, true);
  if (NULL == pTsmaToken) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
  } else if (pTsmaToken->n >= TSDB_TABLE_NAME_LEN - strlen(TSMA_RES_STB_POSTFIX)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_TSMA_NAME_TOO_LONG);
  } else if (pTsmaToken->n == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pTsmaToken->z);
  }
  return pCxt->errCode == TSDB_CODE_SUCCESS;
}

static bool checkMountPath(SAstCreateContext* pCxt, SToken* pMountPath) {
  trimEscape(pCxt, pMountPath, true);
  if (pMountPath->n >= TSDB_MOUNT_PATH_LEN || pMountPath->n == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pMountPath->z);
    return false;
  }
  return true;
}

SNode* createRawExprNode(SAstCreateContext* pCxt, const SToken* pToken, SNode* pNode) {
  CHECK_PARSER_STATUS(pCxt);
  SRawExprNode* target = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RAW_EXPR, (SNode**)&target);
  CHECK_MAKE_NODE(target);
  target->p = pToken->z;
  target->n = pToken->n;
  target->pNode = pNode;
  return (SNode*)target;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* createRawExprNodeExt(SAstCreateContext* pCxt, const SToken* pStart, const SToken* pEnd, SNode* pNode) {
  CHECK_PARSER_STATUS(pCxt);
  SRawExprNode* target = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RAW_EXPR, (SNode**)&target);
  CHECK_MAKE_NODE(target);
  target->p = pStart->z;
  target->n = (pEnd->z + pEnd->n) - pStart->z;
  target->pNode = pNode;
  return (SNode*)target;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* setRawExprNodeIsPseudoColumn(SAstCreateContext* pCxt, SNode* pNode, bool isPseudoColumn) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pNode || QUERY_NODE_RAW_EXPR != nodeType(pNode)) {
    return pNode;
  }
  ((SRawExprNode*)pNode)->isPseudoColumn = isPseudoColumn;
  return pNode;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

// A raw expression wrapper derived from expr_or_subquery acts as a MySQL-style
// truthy boolean operand (nonzero is TRUE) rather than a strict predicate.
// These helpers are lightweight accessors invoked directly from sql.y grammar
// actions on freshly created raw nodes; they never consume parser status and
// are safe to call with NULL, unlike setRawExprNodeIsPseudoColumn().
bool isRawExprNodeTruthyBool(const SNode* pNode) {
  return NULL != pNode && QUERY_NODE_RAW_EXPR == nodeType(pNode) &&
         ((const SRawExprNode*)pNode)->isTruthyBool;
}

SNode* setRawExprNodeIsTruthyBool(SNode* pNode, bool isTruthyBool) {
  if (NULL != pNode && QUERY_NODE_RAW_EXPR == nodeType(pNode)) {
    ((SRawExprNode*)pNode)->isTruthyBool = isTruthyBool;
  }
  return pNode;
}

SNode* releaseRawExprNode(SAstCreateContext* pCxt, SNode* pNode) {
  CHECK_PARSER_STATUS(pCxt);
  SRawExprNode* pRawExpr = (SRawExprNode*)pNode;
  SNode*        pRealizedExpr = pRawExpr->pNode;
  if (nodesIsExprNode(pRealizedExpr)) {
    SExprNode* pExpr = (SExprNode*)pRealizedExpr;
    if (QUERY_NODE_COLUMN == nodeType(pExpr)) {
      tstrncpy(pExpr->aliasName, ((SColumnNode*)pExpr)->colName, TSDB_COL_NAME_LEN);
      tstrncpy(pExpr->userAlias, ((SColumnNode*)pExpr)->colName, TSDB_COL_NAME_LEN);
    } else if (pRawExpr->isPseudoColumn) {
      // all pseudo column are translate to function with same name
      tstrncpy(pExpr->aliasName, ((SFunctionNode*)pExpr)->functionName, TSDB_COL_NAME_LEN);
      if (strcmp(((SFunctionNode*)pExpr)->functionName, "_placeholder_column") == 0) {
        SValueNode* pColId = (SValueNode*)nodesListGetNode(((SFunctionNode*)pExpr)->pParameterList, 0);
        snprintf(pExpr->userAlias, sizeof(pExpr->userAlias), "%%%%%s", pColId->literal);
      } else if (strcmp(((SFunctionNode*)pExpr)->functionName, "_placeholder_tbname") == 0) {
        tstrncpy(pExpr->userAlias, "%%tbname", TSDB_COL_NAME_LEN);
      } else if (strcmp(((SFunctionNode*)pExpr)->functionName, "_placeholder_rollup_tag") == 0) {
        tstrncpy(pExpr->userAlias, "%%rollup_tag", TSDB_COL_NAME_LEN);
      } else {
        tstrncpy(pExpr->userAlias, ((SFunctionNode*)pExpr)->functionName, TSDB_COL_NAME_LEN);
      }
    } else {
      int32_t len = TMIN(sizeof(pExpr->aliasName) - 1, pRawExpr->n);

      // See TS-3398.
      // Len of pRawExpr->p could be larger than len of aliasName[TSDB_COL_NAME_LEN].
      // If aliasName is truncated, hash value of aliasName could be the same.
      uint64_t hashVal = MurmurHash3_64(pRawExpr->p, pRawExpr->n);
      snprintf(pExpr->aliasName, TSDB_COL_NAME_LEN, "%" PRIu64, hashVal);
      tstrncpy(pExpr->userAlias, pRawExpr->p, len + 1);
      pExpr->userAlias[len] = 0;
    }
  }
  pRawExpr->pNode = NULL;
  nodesDestroyNode(pNode);
  return pRealizedExpr;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

SToken getTokenFromRawExprNode(SAstCreateContext* pCxt, SNode* pNode) {
  if (NULL == pNode || QUERY_NODE_RAW_EXPR != nodeType(pNode)) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return nil_token;
  }
  SRawExprNode* target = (SRawExprNode*)pNode;
  SToken        t = {.type = 0, .z = target->p, .n = target->n};
  return t;
}

SNodeList* createColsFuncParamNodeList(SAstCreateContext* pCxt, SNode* pNode,
                                       SNodeList* pNodeList, SToken* pAlias) {
  SNodeList* list = NULL;
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pNode || QUERY_NODE_RAW_EXPR != nodeType(pNode)) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
  }
  CHECK_PARSER_STATUS(pCxt);
  SRawExprNode* pRawExpr = (SRawExprNode*)pNode;
  SNode* pFuncNode = pRawExpr->pNode;
  if (NULL == pFuncNode || QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
  }
  CHECK_PARSER_STATUS(pCxt);
  pRawExpr->pNode = NULL;
  nodesDestroyNode(pNode);
  pNode = NULL;
  list = createNodeList(pCxt, pFuncNode);
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListAppendList(list, pNodeList);
  CHECK_PARSER_STATUS(pCxt);
  return list;

_err:
  nodesDestroyNode(pNode);
  nodesDestroyList(list);
  nodesDestroyList(pNodeList);
  return NULL;
}

SNodeList* createNodeList(SAstCreateContext* pCxt, SNode* pNode) {
  CHECK_PARSER_STATUS(pCxt);
  SNodeList* list = NULL;
  pCxt->errCode = nodesMakeList(&list);
  CHECK_MAKE_NODE(list);
  pCxt->errCode = nodesListAppend(list, pNode);
  if (TSDB_CODE_SUCCESS != pCxt->errCode) {
    nodesDestroyList(list);
    goto _err;
  }
  return list;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

SNodeList* addNodeToList(SAstCreateContext* pCxt, SNodeList* pList, SNode* pNode) {
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListAppend(pList, pNode);
  CHECK_PARSER_STATUS(pCxt);
  return pList;
_err:
  nodesDestroyNode(pNode);
  nodesDestroyList(pList);
  return NULL;
}

SPrivSetArgs privArgsAdd(SAstCreateContext* pCxt, SPrivSetArgs arg1, SPrivSetArgs arg2) {
  CHECK_PARSER_STATUS(pCxt);
  if (arg1.nPrivArgs == 0 || arg2.nPrivArgs == 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid privilege types: Unknown privilege type");
    CHECK_PARSER_STATUS(pCxt);
  }

  SPrivSetArgs merged = arg1;
  merged.nPrivArgs += arg2.nPrivArgs;
  if (merged.nPrivArgs > TSDB_PRIV_MAX_INPUT_ARGS) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                "Invalid privilege types: exceed max privilege number:%d", TSDB_PRIV_MAX_INPUT_ARGS);
    CHECK_PARSER_STATUS(pCxt);
  }
  for (int32_t i = 0; i < PRIV_GROUP_CNT; ++i) {
    if (arg2.privSet.set[i]) {
      merged.privSet.set[i] |= arg2.privSet.set[i];
    }
  }
  if (merged.selectCols) {
    if (arg2.selectCols) {
      pCxt->errCode = nodesListAppendList((SNodeList*)merged.selectCols, (SNodeList*)arg2.selectCols);
      CHECK_PARSER_STATUS(pCxt);
    }
  } else if (arg2.selectCols) {
    merged.selectCols = arg2.selectCols;
  }
  if (LIST_LENGTH((SNodeList*)merged.selectCols) > TSDB_MAX_COLUMNS) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                "Invalid privilege columns: SELECT exceed max columns number:%d", TSDB_MAX_COLUMNS);
    CHECK_PARSER_STATUS(pCxt);
  }
  if (merged.insertCols) {
    if (arg2.insertCols) {
      pCxt->errCode = nodesListAppendList((SNodeList*)merged.insertCols, (SNodeList*)arg2.insertCols);
      CHECK_PARSER_STATUS(pCxt);
    }
  } else if (arg2.insertCols) {
    merged.insertCols = arg2.insertCols;
  }
  if (LIST_LENGTH((SNodeList*)merged.insertCols) > TSDB_MAX_COLUMNS) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                "Invalid privilege columns: INSERT exceed max columns number:%d", TSDB_MAX_COLUMNS);
    CHECK_PARSER_STATUS(pCxt);
  }
  if (merged.updateCols) {
    if (arg2.updateCols) {
      pCxt->errCode = nodesListAppendList((SNodeList*)merged.updateCols, (SNodeList*)arg2.updateCols);
      CHECK_PARSER_STATUS(pCxt);
    }
  } else if (arg2.updateCols) {
    merged.updateCols = arg2.updateCols;
  }
  if (LIST_LENGTH((SNodeList*)merged.updateCols) > TSDB_MAX_COLUMNS) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                "Invalid privilege columns: UPDATE exceed max columns number:%d", TSDB_MAX_COLUMNS);
    CHECK_PARSER_STATUS(pCxt);
  }
_err:
  return merged;
}

SPrivSetArgs privArgsSetType(SAstCreateContext* pCxt, EPrivType type) {
  CHECK_PARSER_STATUS(pCxt);
  SPrivSetArgs args = {.nPrivArgs = 1};
  privAddType(&args.privSet, type);
_err:
  return args;
}

SPrivSetArgs privArgsSetCols(SAstCreateContext* pCxt, SNodeList* selectCols, SNodeList* insertCols,
                             SNodeList* updateCols) {
  CHECK_PARSER_STATUS(pCxt);
  SPrivSetArgs args = {.nPrivArgs = 1, .selectCols = selectCols, .insertCols = insertCols, .updateCols = updateCols};
_err:
  return args;
}

/**
 * @brief set privilege args from tokens as to decrease the definition of keywords
 *
 * @param pCxt
 * @param type 0 alter, 1 read, 2 show, 3 set user
 * @param t1
 * @param t2
 * @return SPrivSetArgs
 */
SPrivSetArgs privArgsSet(SAstCreateContext* pCxt, int32_t type, SToken* t1, SToken* t2) {
  CHECK_PARSER_STATUS(pCxt);
  SPrivSetArgs args = {0};
  if (!t1) goto _err;
  if (type == 0) { // alter
    if (t1->n == 4) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_SELF, 4) == 0) {
        if (t2 && t2->n == 4 && taosStrncasecmp(t2->z, TSDB_WORD_PASS, 4) == 0) {
          return PRIV_SET_TYPE(PRIV_PASS_ALTER_SELF);
        }
      }
    } else if (t1->n == 5) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_DEBUG, 5) == 0) {
        if (t2 && t2->n == 8 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLE, 8) == 0) {
          return PRIV_SET_TYPE(PRIV_VAR_DEBUG_ALTER);
        }
      } else if (taosStrncasecmp(t1->z, TSDB_WORD_AUDIT, 5) == 0) {
        if (t2 && t2->n == 8 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLE, 8) == 0) {
          return PRIV_SET_TYPE(PRIV_VAR_AUDIT_ALTER);
        }
      }
    } else if (t1->n == 6) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_SYSTEM, 6) == 0) {
        if (t2 && t2->n == 8 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLE, 8) == 0) {
          return PRIV_SET_TYPE(PRIV_VAR_SYSTEM_ALTER);
        }
      }
    } else if (t1->n == 8) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_SECURITY, 8) == 0) {
        if (t2 && t2->n == 8 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLE, 8) == 0)
          return PRIV_SET_TYPE(PRIV_VAR_SECURITY_ALTER);
        if (t2 && t2->n == 6 && taosStrncasecmp(t2->z, TSDB_WORD_POLICY, 6) == 0)
          return PRIV_SET_TYPE(PRIV_SECURITY_POLICY_ALTER);
      }
    }
  } else if (type == 1) { // read
    if (t1->n == 7) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_ADAPTER, 7) == 0 && t2 && t2->n == 7 &&
          taosStrncasecmp(t2->z, TSDB_WORD_METRICS, 7) == 0) {
        return PRIV_SET_TYPE(PRIV_ADAPTER_METRICS_READ);
      }
    } else if (t1->n == 18) {
      if (taosStrncasecmp(t1->z, TSDB_INFORMATION_SCHEMA_DB, 18) == 0) {
        if (!t2) goto _err;
        if (t2->n == 5) {
          if (taosStrncasecmp(t2->z, TSDB_WORD_BASIC, 5) == 0) {
            return PRIV_SET_TYPE(PRIV_INFO_SCHEMA_READ_BASIC);
          } else if (taosStrncasecmp(t2->z, TSDB_WORD_AUDIT, 5) == 0) {
            return PRIV_SET_TYPE(PRIV_INFO_SCHEMA_READ_AUDIT);
          }
        } else if ((t2->n == 8) && taosStrncasecmp(t2->z, TSDB_WORD_SECURITY, 8) == 0) {
          return PRIV_SET_TYPE(PRIV_INFO_SCHEMA_READ_SEC);
        } else if ((t2->n == 10) && taosStrncasecmp(t2->z, TSDB_WORD_PRIVILEGED, 10) == 0) {
          return PRIV_SET_TYPE(PRIV_INFO_SCHEMA_READ_PRIVILEGED);
        }
      } else if (taosStrncasecmp(t1->z, TSDB_PERFORMANCE_SCHEMA_DB, 18) == 0) {
        if (!t2) goto _err;
        if (t2->n == 5) {
          if (taosStrncasecmp(t2->z, TSDB_WORD_BASIC, 5) == 0) {
            return PRIV_SET_TYPE(PRIV_PERF_SCHEMA_READ_BASIC);
          }
        } else if ((t2->n == 10) && taosStrncasecmp(t2->z, TSDB_WORD_PRIVILEGED, 10) == 0) {
          return PRIV_SET_TYPE(PRIV_PERF_SCHEMA_READ_PRIVILEGED);
        }
      }
    }
  } else if (type == 2) { // show
    if (t1->n == 5) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_DEBUG, 5) == 0) {
        if (t2 && t2->n == 9 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLES, 9) == 0) {
          return PRIV_SET_TYPE(PRIV_VAR_DEBUG_SHOW);
        }
      } else if (taosStrncasecmp(t1->z, TSDB_WORD_AUDIT, 5) == 0) {
        if (t2 && t2->n == 9 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLES, 9) == 0) {
          return PRIV_SET_TYPE(PRIV_VAR_AUDIT_SHOW);
        }
      }
    } else if (t1->n == 6) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_SYSTEM, 6) == 0) {
        if (t2 && t2->n == 9 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLES, 9) == 0) {
          return PRIV_SET_TYPE(PRIV_VAR_SYSTEM_SHOW);
        }
      }
    } else if (t1->n == 8) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_SECURITY, 8) == 0) {
        if (t2 && t2->n == 9 && taosStrncasecmp(t2->z, TSDB_WORD_VARIABLES, 9) == 0)
          return PRIV_SET_TYPE(PRIV_VAR_SECURITY_SHOW);
        if (t2 && t2->n == 8 && taosStrncasecmp(t2->z, TSDB_WORD_POLICIES, 8) == 0)
          return PRIV_SET_TYPE(PRIV_SECURITY_POLICIES_SHOW);
      }
    }
  } else if (type == 3) { // set user
    if (t1->n == 5) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_BASIC, 5) == 0) {
        if (t2 && t2->n == 11 && taosStrncasecmp(t2->z, TSDB_WORD_INFORMATION, 11) == 0) {
          return PRIV_SET_TYPE(PRIV_USER_SET_BASIC);
        }
      } else if (taosStrncasecmp(t1->z, TSDB_WORD_AUDIT, 5) == 0) {
        if (t2 && t2->n == 11 && taosStrncasecmp(t2->z, TSDB_WORD_INFORMATION, 11) == 0) {
          return PRIV_SET_TYPE(PRIV_USER_SET_AUDIT);
        }
      }
    } else if ((t1->n == 8) && taosStrncasecmp(t1->z, TSDB_WORD_SECURITY, 8) == 0) {
      if (t2 && t2->n == 11 && taosStrncasecmp(t2->z, TSDB_WORD_INFORMATION, 11) == 0) {
        return PRIV_SET_TYPE(PRIV_USER_SET_SECURITY);
      }
    }
  } else if (type == 4) { // show users
    if (t1->n == 8) {
      if (taosStrncasecmp(t1->z, TSDB_WORD_SECURITY, 8) == 0) {
        if (t2 && t2->n == 11 && taosStrncasecmp(t2->z, TSDB_WORD_INFORMATION, 11) == 0) {
          return PRIV_SET_TYPE(PRIV_USER_SHOW_SECURITY);
        }
      }
    }
  }

_err:
  return args;
}

SNode* createColumnNode(SAstCreateContext* pCxt, SToken* pTableAlias, SToken* pColumnName) {
  CHECK_PARSER_STATUS(pCxt);
  if (!checkTableName(pCxt, pTableAlias) || !checkColumnName(pCxt, pColumnName)) {
    return NULL;
  }
  SColumnNode* col = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&col);
  CHECK_MAKE_NODE(col);
  if (NULL != pTableAlias) {
    COPY_STRING_FORM_ID_TOKEN(col->tableAlias, pTableAlias);
  }
  COPY_STRING_FORM_ID_TOKEN(col->colName, pColumnName);
  return (SNode*)col;
_err:
  return NULL;
}

SNode* createUnqualifiedColumnExpr(SAstCreateContext* pCxt, SToken* pColumnName) {
  CHECK_PARSER_STATUS(pCxt);
  ECqWindowParamKind kind = 0;
  if ((pCxt->cqQuery || NULL != pCxt->pQueryCxt->pCqContext) && TK_NK_ID == pColumnName->type) {
    if (pColumnName->n == sizeof("_cqstart") - 1 && 0 == strncasecmp(pColumnName->z, "_cqstart", pColumnName->n)) {
      kind = CQ_WINDOW_PARAM_START;
    } else if (pColumnName->n == sizeof("_cqend") - 1 && 0 == strncasecmp(pColumnName->z, "_cqend", pColumnName->n)) {
      kind = CQ_WINDOW_PARAM_END;
    }
  }
  if (0 == kind) {
    return createRawExprNode(pCxt, pColumnName, createColumnNode(pCxt, NULL, pColumnName));
  }

  SCqWindowParamNode* pParam = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CQ_WINDOW_PARAM, (SNode**)&pParam);
  CHECK_MAKE_NODE(pParam);
  pParam->kind = kind;
  parserDebug("parsed continuous query window parameter, kind:%d", kind);
  return createRawExprNode(pCxt, pColumnName, (SNode*)pParam);
_err:
  return NULL;
}

SNode* createCqLiteralNode(SAstCreateContext* pCxt, SToken* pToken) {
  SNode* pNode = releaseRawExprNode(pCxt, createUnqualifiedColumnExpr(pCxt, pToken));
  if (NULL != pNode && nodeType(pNode) != QUERY_NODE_CQ_WINDOW_PARAM) {
    nodesDestroyNode(pNode);
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    parserError("CQ literal requires an unqualified window marker");
    return NULL;
  }
  return pNode;
}

/**
 * @param type: 1 with mask; 0 without mask
 */
SNode* createColumnNodeExt(SAstCreateContext* pCxt, SToken* pTableAlias, SToken* pColumnName, int8_t type) {
  SNode* result = createColumnNode(pCxt, pTableAlias, pColumnName);
  if (result != NULL) {
    if (type == 1) ((SColumnNode*)result)->hasMask = 1;
  }
  return result;
}

SNode* createPlaceHolderColumnNode(SAstCreateContext* pCxt, SNode* pColId) {
  CHECK_PARSER_STATUS(pCxt);
  SFunctionNode* pFunc = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pFunc);
  CHECK_PARSER_STATUS(pCxt);
  tstrncpy(pFunc->functionName, "_placeholder_column", TSDB_FUNC_NAME_LEN);
  ((SValueNode*)pColId)->notReserved = true;
  pCxt->errCode = nodesListMakeAppend(&pFunc->pParameterList, pColId);
  CHECK_PARSER_STATUS(pCxt);
  pFunc->tz = pCxt->pQueryCxt->timezone;
  tstrncpy(pFunc->tzName, pCxt->pQueryCxt->timezoneName, TD_TIMEZONE_LEN);
  pFunc->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  pFunc->firstDayOfWeek = pCxt->pQueryCxt->firstDayOfWeek;
  return (SNode*)pFunc;
_err:
  return NULL;
}

static void copyValueTrimEscape(char* buf, int32_t bufLen, const SToken* pToken, bool trim) {
  int32_t len = TMIN(pToken->n, bufLen - 1);
  if (trim && (pToken->z[0] == TS_ESCAPE_CHAR)) {
    int32_t i = 1, j = 0;
    for (; i < len - 1; ++i) {
      buf[j++] = pToken->z[i];
      if (pToken->z[i] == TS_ESCAPE_CHAR) {
        if (pToken->z[i + 1] == TS_ESCAPE_CHAR) ++i;
      }
    }
    buf[j] = 0;
  } else {
    tstrncpy(buf, pToken->z, len + 1);
  }
}

SNode* createValueNode(SAstCreateContext* pCxt, int32_t dataType, const SToken* pLiteral) {
  CHECK_PARSER_STATUS(pCxt);
  SValueNode* val = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  CHECK_MAKE_NODE(val);
  if (!(val->literal = taosMemoryMalloc(pLiteral->n + 1))) {
    pCxt->errCode = terrno;
    nodesDestroyNode((SNode*)val);
    return NULL;
  }
  copyValueTrimEscape(val->literal, pLiteral->n + 1, pLiteral,
                      pCxt->pQueryCxt->hasDupQuoteChar && (TK_NK_ID == pLiteral->type));
  if (TK_NK_STRING == pLiteral->type) {
    (void)trimString(pLiteral->z, pLiteral->n, val->literal, pLiteral->n);
  }
  val->node.resType.type = dataType;
  val->node.resType.bytes = IS_VAR_DATA_TYPE(dataType) ? strlen(val->literal) : tDataTypes[dataType].bytes;
  if (TSDB_DATA_TYPE_TIMESTAMP == dataType) {
    val->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  }
  val->translate = false;
  val->tz = pCxt->pQueryCxt->timezone;
  val->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  return (SNode*)val;
_err:
  return NULL;
}

SNode* markBinaryLiteralValue(SNode* pNode, int32_t flags) {
  if (pNode != NULL) {
    ((SValueNode*)pNode)->flag |= VALUE_FLAG_BINARY_LITERAL | flags;
  }
  return pNode;
}

SNode* createBinaryLiteralValueNode(SAstCreateContext* pCxt, const SToken* pLiteral) {
  return markBinaryLiteralValue(createValueNode(pCxt, TSDB_DATA_TYPE_VARBINARY, pLiteral), 0);
}

SNode* markUnaryPlusBinaryLiteral(SNode* pNode) {
  if (pNode != NULL && QUERY_NODE_VALUE == nodeType(pNode) &&
      (((SValueNode*)pNode)->flag & VALUE_FLAG_BINARY_LITERAL)) {
    ((SValueNode*)pNode)->flag |= VALUE_FLAG_BINARY_LITERAL_NUMERIC;
  }
  return pNode;
}

SNode* createNullValueNode(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SValueNode* val = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  CHECK_MAKE_NODE(val);
  val->isNull = true;
  val->translate = true;
  val->node.resType.type = TSDB_DATA_TYPE_NULL;
  val->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_NULL].bytes;
  return (SNode*)val;
_err:
  return NULL;
}

SNode* createRawValueNode(SAstCreateContext* pCxt, int32_t dataType, const SToken* pLiteral, SNode* pNode) {
  CHECK_PARSER_STATUS(pCxt);
  SValueNode* val = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  if (TSDB_CODE_SUCCESS != pCxt->errCode) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, pCxt->errCode, "");
    goto _exit;
  }
  if (pLiteral) {
    val->literal = taosStrndup(pLiteral->z, pLiteral->n);
    if (!val->literal) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, terrno, "Out of memory");
      goto _exit;
    }
  } else if (pNode) {
    SRawExprNode* pRawExpr = (SRawExprNode*)pNode;
    if (!nodesIsExprNode(pRawExpr->pNode)) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pRawExpr->p);
      goto _exit;
    }
    val->literal = taosStrndup(pRawExpr->p, pRawExpr->n);
    if (!val->literal) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, terrno, "Out of memory");
      goto _exit;
    }
  } else {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INTERNAL_ERROR, "Invalid parameters");
    goto _exit;
  }
  if (!val->literal) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_OUT_OF_MEMORY, "Out of memory");
    goto _exit;
  }

  val->node.resType.type = dataType;
  val->node.resType.bytes = IS_VAR_DATA_TYPE(dataType) ? strlen(val->literal) : tDataTypes[dataType].bytes;
  if (TSDB_DATA_TYPE_TIMESTAMP == dataType) {
    val->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  }
_exit:
  nodesDestroyNode(pNode);
  if (pCxt->errCode != 0) {
    nodesDestroyNode((SNode*)val);
    return NULL;
  }
  return (SNode*)val;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* createRawValueNodeExt(SAstCreateContext* pCxt, int32_t dataType, const SToken* pLiteral, SNode* pLeft,
                             SNode* pRight) {
  SValueNode* val = NULL;
  CHECK_PARSER_STATUS(pCxt);

  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  if (TSDB_CODE_SUCCESS != pCxt->errCode) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, pCxt->errCode, "");
    goto _exit;
  }
  if (pLiteral) {
    if (!(val->literal = taosStrndup(pLiteral->z, pLiteral->n))) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, terrno, "Out of memory");
      goto _exit;
    }
  } else {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INTERNAL_ERROR, "Invalid parameters");
    goto _exit;
  }

  val->node.resType.type = dataType;
  val->node.resType.bytes = IS_VAR_DATA_TYPE(dataType) ? strlen(val->literal) : tDataTypes[dataType].bytes;
  if (TSDB_DATA_TYPE_TIMESTAMP == dataType) {
    val->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  }
_exit:
  nodesDestroyNode(pLeft);
  pLeft = NULL;
  nodesDestroyNode(pRight);
  pRight = NULL;
  CHECK_PARSER_STATUS(pCxt);
  return (SNode*)val;
_err:
  nodesDestroyNode((SNode*)val);
  nodesDestroyNode(pLeft);
  nodesDestroyNode(pRight);
  return NULL;
}

static bool hasHint(SNodeList* pHintList, EHintOption hint) {
  if (!pHintList) return false;
  SNode* pNode;
  FOREACH(pNode, pHintList) {
    SHintNode* pHint = (SHintNode*)pNode;
    if (pHint->option == hint) {
      return true;
    }
  }
  return false;
}

// These names are ordinary identifiers outside a SELECT hint comment.
static EHintOption getIdentifierHint(const SToken* token) {
  static const struct {
    const char* name;
    EHintOption option;
  } hints[] = {
      {"FAST_INTERVAL", HINT_FAST_INTERVAL},
      {"EX_INTERVAL", HINT_EX_INTERVAL},
      {"INTERVAL_LIMIT", HINT_INTERVAL_LIMIT},
      {"SPLIT_SCAN", HINT_SPLIT_SCAN},
      {"EXTWIN_PARTITION_BATCH", HINT_EXTWIN_PARTITION_BATCH},
      {"NO_EXTWIN_PARTITION_BATCH", HINT_NO_EXTWIN_PARTITION_BATCH},
      {"NO_CONCURRENT_LAST_SCAN", HINT_NO_CONCURRENT_LAST_SCAN},
      {"NO_GROUP_KEY_REUSE", HINT_NO_GROUP_KEY_REUSE},
      {"NO_DECORRELATE", HINT_NO_DECORRELATE},
  };
  for (size_t i = 0; i < sizeof(hints) / sizeof(hints[0]); ++i) {
    if (token->n == strlen(hints[i].name) && strncasecmp(token->z, hints[i].name, token->n) == 0) {
      return hints[i].option;
    }
  }
  return 0;
}

static EJoinAlgorithm getHintJoinAlgo(SNodeList* pHintList) {
  if (!pHintList) return JOIN_ALGO_UNKNOWN;

  SNode* pNode;
  FOREACH(pNode, pHintList) {
    SHintNode* pHint = (SHintNode*)pNode;
    if (pHint->option == HINT_JOIN_ALGO) {
      if (NULL == pHint->pParams || 1 != taosArrayGetSize(pHint->pParams)) return JOIN_ALGO_UNKNOWN;
      const SHintParam* pParam = taosArrayGet(pHint->pParams, 0);
      if (0 == taosStrcasecmp(pParam->value, "HASH")) return JOIN_ALGO_HASH;
      if (0 == taosStrcasecmp(pParam->value, "MERGE")) return JOIN_ALGO_MERGE;
      if (0 == taosStrcasecmp(pParam->value, "THETA")) return JOIN_ALGO_THETA;
      return JOIN_ALGO_UNKNOWN;
    }
    if (pHint->option == HINT_HASH_JOIN) {
      return JOIN_ALGO_HASH;
    }
    if (pHint->option == HINT_MERGE_JOIN) {
      return JOIN_ALGO_MERGE;
    }
  }

  return JOIN_ALGO_UNKNOWN;
}

static void destroyHintParam(void* pParam) { taosMemoryFree(((SHintParam*)pParam)->value); }

static bool appendHintParam(SAstCreateContext* pCxt, SArray** ppParams, const SToken* pToken) {
  if (NULL == *ppParams) {
    *ppParams = taosArrayInit(TARRAY_MIN_SIZE, sizeof(SHintParam));
    if (NULL == *ppParams) {
      pCxt->errCode = terrno;
      return false;
    }
  }

  SHintParam param = {.type = pToken->type, .value = taosStrndup(pToken->z, pToken->n)};
  if (NULL == param.value) {
    pCxt->errCode = terrno;
    return false;
  }
  if (NULL == taosArrayPush(*ppParams, &param)) {
    pCxt->errCode = terrno;
    taosMemoryFree(param.value);
    return false;
  }
  return true;
}

static bool appendHintToken(SAstCreateContext* pCxt, SArray** ppTokens, const SToken* pToken) {
  if (NULL == *ppTokens) {
    *ppTokens = taosArrayInit(TARRAY_MIN_SIZE, sizeof(SToken));
    if (NULL == *ppTokens) {
      pCxt->errCode = terrno;
      return false;
    }
  }

  if (NULL == taosArrayPush(*ppTokens, pToken)) {
    pCxt->errCode = terrno;
    return false;
  }
  return true;
}

static bool paraHintTokenEquals(const SToken* pToken, const char* pValue) {
  int32_t length = (int32_t)strlen(pValue);
  return pToken->n == length && 0 == taosStrncasecmp(pToken->z, pValue, length);
}

static bool parseParaHintBool(const SToken* pToken, bool* pValue) {
  if (paraHintTokenEquals(pToken, "true")) {
    *pValue = true;
    return true;
  }
  if (paraHintTokenEquals(pToken, "false")) {
    *pValue = false;
    return true;
  }
  return false;
}

static bool parseParaHintPositiveInt(const SToken* pToken, int32_t* pValue) {
  int64_t value = 0;
  for (int32_t i = 0; i < pToken->n; ++i) {
    if (pToken->z[i] < '0' || pToken->z[i] > '9' || value > (INT32_MAX - (pToken->z[i] - '0')) / 10) {
      return false;
    }
    value = value * 10 + pToken->z[i] - '0';
  }
  if (value <= 0) {
    return false;
  }
  *pValue = (int32_t)value;
  return true;
}


static bool parseParaHintMethod(const SToken* pToken, EParaExecMethod* pMethod) {
  if (paraHintTokenEquals(pToken, "range")) {
    *pMethod = PARA_METHOD_RANGE;
  } else if (paraHintTokenEquals(pToken, "hash")) {
    *pMethod = PARA_METHOD_HASH;
  } else if (paraHintTokenEquals(pToken, "metadata")) {
    *pMethod = PARA_METHOD_METADATA;
  } else {
    return false;
  }
  return true;
}

static bool parseParaHintOutputMode(const SToken* pToken, EOutputShardMode* pMode) {
  if (paraHintTokenEquals(pToken, "none")) {
    *pMode = OUTPUT_SHARD_NONE;
  } else if (paraHintTokenEquals(pToken, "keep")) {
    *pMode = OUTPUT_SHARD_KEEP_INPUT;
  } else if (paraHintTokenEquals(pToken, "static_route")) {
    *pMode = OUTPUT_SHARD_STATIC_ROUTE;
  } else if (paraHintTokenEquals(pToken, "group_hash")) {
    *pMode = OUTPUT_SHARD_HASH_GROUP;
  } else {
    return false;
  }
  return true;
}

static bool parseParaHintFetchMode(const SToken* pToken, EParaFetchMode* pMode) {
  if (paraHintTokenEquals(pToken, "single")) {
    *pMode = PARA_FETCH_SINGLE;
  } else if (paraHintTokenEquals(pToken, "concurrent")) {
    *pMode = PARA_FETCH_CONCURRENT;
  } else if (paraHintTokenEquals(pToken, "ordered")) {
    *pMode = PARA_FETCH_ORDERED;
  } else {
    return false;
  }
  return true;
}

typedef struct {
  const char* p;
  int32_t     len;
} SParaHintText;

static SParaHintText trimParaHintText(SParaHintText text) {
  while (text.len > 0 && isspace((unsigned char)text.p[0])) {
    ++text.p;
    --text.len;
  }
  while (text.len > 0 && isspace((unsigned char)text.p[text.len - 1])) {
    --text.len;
  }
  return text;
}

static bool paraHintTextEquals(SParaHintText text, const char* pValue) {
  int32_t length = (int32_t)strlen(pValue);
  return text.len == length && 0 == taosStrncasecmp(text.p, pValue, length);
}

static bool splitParaHintText(SParaHintText text, SParaHintText* pParts, int32_t maxParts, int32_t* pPartNum) {
  int32_t begin = 0;
  int32_t depth = 0;
  char    quote = 0;
  int32_t count = 0;
  for (int32_t i = 0; i <= text.len; ++i) {
    char ch = i == text.len ? ',' : text.p[i];
    if (quote != 0) {
      if (ch == quote && (i == 0 || text.p[i - 1] != '\\')) quote = 0;
      continue;
    }
    if (ch == '\'' || ch == '"') {
      quote = ch;
      continue;
    }
    if (ch == '(') {
      ++depth;
      continue;
    }
    if (ch == ')') {
      if (--depth < 0) return false;
      continue;
    }
    if (ch != ',' || depth != 0) continue;
    if (count >= maxParts) return false;
    pParts[count] = trimParaHintText((SParaHintText){.p = text.p + begin, .len = i - begin});
    if (pParts[count].len <= 0) return false;
    ++count;
    begin = i + 1;
  }
  if (quote != 0 || depth != 0) return false;
  *pPartNum = count;
  return true;
}

static bool parseParaHintTextPositiveInt(SParaHintText text, int32_t* pValue) {
  int64_t value = 0;
  if (text.len <= 0) return false;
  for (int32_t i = 0; i < text.len; ++i) {
    if (text.p[i] < '0' || text.p[i] > '9' || value > (INT32_MAX - (text.p[i] - '0')) / 10) return false;
    value = value * 10 + text.p[i] - '0';
  }
  if (value <= 0) return false;
  *pValue = (int32_t)value;
  return true;
}

static bool parseParaHintTextBool(SParaHintText text, bool* pValue) {
  if (paraHintTextEquals(text, "true")) {
    *pValue = true;
    return true;
  }
  if (paraHintTextEquals(text, "false")) {
    *pValue = false;
    return true;
  }
  return false;
}

static bool parseParaHintRuleOperator(SParaHintText text, EParaHintOperator* pOperator) {
  if (paraHintTextEquals(text, "scan")) {
    *pOperator = PARA_HINT_OPERATOR_SCAN;
  } else if (paraHintTextEquals(text, "interval")) {
    *pOperator = PARA_HINT_OPERATOR_INTERVAL;
  } else if (paraHintTextEquals(text, "window")) {
    *pOperator = PARA_HINT_OPERATOR_WINDOW;
  } else if (paraHintTextEquals(text, "aggregate")) {
    *pOperator = PARA_HINT_OPERATOR_AGGREGATE;
  } else if (paraHintTextEquals(text, "sort")) {
    *pOperator = PARA_HINT_OPERATOR_SORT;
  } else if (paraHintTextEquals(text, "distinct")) {
    *pOperator = PARA_HINT_OPERATOR_DISTINCT;
  } else if (paraHintTextEquals(text, "join")) {
    *pOperator = PARA_HINT_OPERATOR_JOIN;
  } else if (paraHintTextEquals(text, "exchange")) {
    *pOperator = PARA_HINT_OPERATOR_EXCHANGE;
  } else if (paraHintTextEquals(text, "local_merge")) {
    *pOperator = PARA_HINT_OPERATOR_LOCAL_MERGE;
  } else if (paraHintTextEquals(text, "partition")) {
    *pOperator = PARA_HINT_OPERATOR_PARTITION;
  } else {
    return false;
  }
  return true;
}

static bool parseParaHintRuleDimension(SParaHintText text, EParaInputDimension* pDimension) {
  if (paraHintTextEquals(text, "table")) {
    *pDimension = PARA_INPUT_TABLE;
  } else if (paraHintTextEquals(text, "group")) {
    *pDimension = PARA_INPUT_GROUP;
  } else if (paraHintTextEquals(text, "time")) {
    *pDimension = PARA_INPUT_TIME;
  } else if (paraHintTextEquals(text, "key_hash")) {
    *pDimension = PARA_INPUT_KEY_HASH;
  } else if (paraHintTextEquals(text, "key_range")) {
    *pDimension = PARA_INPUT_KEY_RANGE;
  } else if (paraHintTextEquals(text, "tag_value")) {
    *pDimension = PARA_INPUT_TAG_VALUE;
  } else if (paraHintTextEquals(text, "tag_index")) {
    *pDimension = PARA_INPUT_TAG_INDEX;
  } else if (paraHintTextEquals(text, "block_range")) {
    *pDimension = PARA_INPUT_BLOCK_RANGE;
  } else if (paraHintTextEquals(text, "storage") || paraHintTextEquals(text, "data_source") ||
             paraHintTextEquals(text, "datasource")) {
    *pDimension = PARA_INPUT_STORAGE;
  } else if (paraHintTextEquals(text, "partition_output")) {
    *pDimension = PARA_INPUT_PARTITION_OUTPUT;
  } else if (paraHintTextEquals(text, "file_set")) {
    *pDimension = PARA_INPUT_FILESET;
  } else if (paraHintTextEquals(text, "duration")) {
    *pDimension = PARA_INPUT_DURATION;
  } else if (paraHintTextEquals(text, "column")) {
    *pDimension = PARA_INPUT_COLUMN;
  } else if (paraHintTextEquals(text, "tag")) {
    *pDimension = PARA_INPUT_TAG;
  } else if (paraHintTextEquals(text, "uid")) {
    *pDimension = PARA_INPUT_UID;
  } else if (paraHintTextEquals(text, "tbname")) {
    *pDimension = PARA_INPUT_TBNAME;
  } else {
    return false;
  }
  return true;
}

static bool parseParaHintDimension(const SToken* pToken, EParaInputDimension* pDimension) {
  // Legacy spellings keep their historical meaning; every other name (the operator-rule spelling
  // "file_set", plus key_hash/key_range/tag_*/block_range/partition_output) is shared with the
  // operator rules so the top-level control accepts the same vocabulary.
  static const struct {
    const char*        name;
    EParaInputDimension dimension;
  } legacy[] = {
      {"auto", PARA_INPUT_AUTO},         {"table", PARA_INPUT_TABLE},   {"group", PARA_INPUT_GROUP},
      {"time", PARA_INPUT_TIME},         {"duration", PARA_INPUT_DURATION}, {"fileset", PARA_INPUT_FILESET},
      {"storage", PARA_INPUT_STORAGE},   {"data_source", PARA_INPUT_STORAGE},
      {"datasource", PARA_INPUT_STORAGE}, {"column", PARA_INPUT_COLUMN}, {"tag", PARA_INPUT_TAG},
      {"uid", PARA_INPUT_UID},           {"tbname", PARA_INPUT_TBNAME},
  };
  for (int32_t i = 0; i < (int32_t)(sizeof(legacy) / sizeof(legacy[0])); ++i) {
    if (paraHintTokenEquals(pToken, legacy[i].name)) {
      *pDimension = legacy[i].dimension;
      return true;
    }
  }
  return parseParaHintRuleDimension((SParaHintText){.p = pToken->z, .len = pToken->n}, pDimension);
}

static bool parseParaHintRuleMethod(SParaHintText text, EParaExecMethod* pMethod) {
  if (paraHintTextEquals(text, "range")) {
    *pMethod = PARA_METHOD_RANGE;
  } else if (paraHintTextEquals(text, "hash")) {
    *pMethod = PARA_METHOD_HASH;
  } else if (paraHintTextEquals(text, "metadata")) {
    *pMethod = PARA_METHOD_METADATA;
  } else {
    return false;
  }
  return true;
}

static bool parseParaHintRuleOutputMode(SParaHintText text, EOutputShardMode* pMode) {
  if (paraHintTextEquals(text, "none")) {
    *pMode = OUTPUT_SHARD_NONE;
  } else if (paraHintTextEquals(text, "keep")) {
    *pMode = OUTPUT_SHARD_KEEP_INPUT;
  } else if (paraHintTextEquals(text, "static_route")) {
    *pMode = OUTPUT_SHARD_STATIC_ROUTE;
  } else if (paraHintTextEquals(text, "group_hash")) {
    *pMode = OUTPUT_SHARD_HASH_GROUP;
  } else if (paraHintTextEquals(text, "key_range")) {
    /* A grouped aggregate asks for value-range routing of its raw rows. */
    *pMode = OUTPUT_SHARD_RANGE;
  } else {
    return false;
  }
  return true;
}

static bool parseParaHintRuleFetchMode(SParaHintText text, EParaFetchMode* pMode) {
  if (paraHintTextEquals(text, "single")) {
    *pMode = PARA_FETCH_SINGLE;
  } else if (paraHintTextEquals(text, "concurrent")) {
    *pMode = PARA_FETCH_CONCURRENT;
  } else if (paraHintTextEquals(text, "ordered")) {
    *pMode = PARA_FETCH_ORDERED;
  } else {
    return false;
  }
  return true;
}

static void destroyParaHintOperatorRule(SParaOperatorRuleHint* pRule) {
  if (NULL != pRule) {
    taosArrayDestroy(pRule->pOrdinals);
    pRule->pOrdinals = NULL;
  }
}

static int32_t parseParaHintRuleTargets(SParaHintText text, SParaOperatorRuleHint* pRule) {
  if (paraHintTextEquals(text, "all")) {
    pRule->allOperators = true;
    return TSDB_CODE_SUCCESS;
  }
  if (text.len >= 2 && text.p[0] == '(' && text.p[text.len - 1] == ')') {
    ++text.p;
    text.len -= 2;
  }
  SParaHintText parts[16] = {0};
  int32_t partNum = 0;
  if (!splitParaHintText(text, parts, 16, &partNum)) return TSDB_CODE_INVALID_PARA;
  pRule->pOrdinals = taosArrayInit(partNum, sizeof(int32_t));
  if (NULL == pRule->pOrdinals) return terrno;
  for (int32_t i = 0; i < partNum; ++i) {
    int32_t ordinal = 0;
    if (!parseParaHintTextPositiveInt(parts[i], &ordinal)) {
      return TSDB_CODE_INVALID_PARA;
    }
    bool duplicated = false;
    for (int32_t j = 0; j < taosArrayGetSize(pRule->pOrdinals); ++j) {
      if (*(int32_t*)taosArrayGet(pRule->pOrdinals, j) == ordinal) {
        duplicated = true;
        break;
      }
    }
    if (!duplicated && NULL == taosArrayPush(pRule->pOrdinals, &ordinal)) return terrno;
  }
  return taosArrayGetSize(pRule->pOrdinals) > 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;
}

static SParaHintText stripParaHintQuotes(SParaHintText text) {
  text = trimParaHintText(text);
  if (text.len >= 2 && (text.p[0] == '\'' || text.p[0] == '"') && text.p[text.len - 1] == text.p[0]) {
    ++text.p;
    text.len -= 2;
  }
  return trimParaHintText(text);
}

static bool paraHintTextLooksLikeOption(SParaHintText text) {
  SParaHintText opt = stripParaHintQuotes(text);
  for (int32_t i = 0; i < opt.len; ++i) {
    if (opt.p[i] == '=') return true;
  }
  return false;
}

static int32_t parseParaHintOperatorRule(SParaHintText text, SParaOperatorRuleHint* pRule) {
  text = trimParaHintText(text);
  int32_t leftParen = -1;
  for (int32_t i = 0; i < text.len; ++i) {
    if (text.p[i] == '(') {
      leftParen = i;
      break;
    }
  }
  if (leftParen <= 0 || text.p[text.len - 1] != ')') return TSDB_CODE_INVALID_PARA;
  if (!parseParaHintRuleOperator(trimParaHintText((SParaHintText){.p = text.p, .len = leftParen}),
                                 &pRule->operatorType)) {
    return TSDB_CODE_INVALID_PARA;
  }
  SParaHintText parts[10] = {0};
  int32_t partNum = 0;
  SParaHintText params = {.p = text.p + leftParen + 1, .len = text.len - leftParen - 2};
  if (!splitParaHintText(params, parts, 10, &partNum) || partNum < 1 || partNum > 9) return TSDB_CODE_INVALID_PARA;
  int32_t code = parseParaHintRuleTargets(parts[0], pRule);
  if (TSDB_CODE_SUCCESS != code) return code;
  if (partNum > 1) {
    pRule->control.hasMaxParaCount = parseParaHintTextPositiveInt(parts[1], &pRule->control.maxParaCount);
    if (!pRule->control.hasMaxParaCount) return TSDB_CODE_INVALID_PARA;
  }
  if (partNum > 2) {
    pRule->control.hasDimension = parseParaHintRuleDimension(parts[2], &pRule->control.dimension);
    if (!pRule->control.hasDimension) return TSDB_CODE_INVALID_PARA;
  }
  if (partNum > 3) {
    pRule->control.hasMethod = parseParaHintRuleMethod(parts[3], &pRule->control.method);
    if (!pRule->control.hasMethod) return TSDB_CODE_INVALID_PARA;
  }
  if (partNum > 4) {
    pRule->control.hasOutputMode = parseParaHintRuleOutputMode(parts[4], &pRule->control.outputMode);
    if (!pRule->control.hasOutputMode) return TSDB_CODE_INVALID_PARA;
  }
  /*
   * The trailing arguments accept the generic option string ("key=value;...", optionally
   * quoted so comma-separated value lists survive the split) in any position; the positional
   * fetch/allowAdjust/split arguments keep their order around it.
   */
  int32_t slot = 0;
  for (int32_t i = 5; i < partNum; ++i) {
    if (!pRule->control.hasOptionText && paraHintTextLooksLikeOption(parts[i])) {
      SParaHintText opt = stripParaHintQuotes(parts[i]);
      if (opt.len <= 0 || opt.len >= (int32_t)sizeof(pRule->control.optionText)) return TSDB_CODE_INVALID_PARA;
      memcpy(pRule->control.optionText, opt.p, (size_t)opt.len);
      pRule->control.optionText[opt.len] = '\0';
      pRule->control.hasOptionText = true;
      continue;
    }
    switch (slot) {
      case 0:
        pRule->control.hasFetchMode = parseParaHintRuleFetchMode(parts[i], &pRule->control.fetchMode);
        if (!pRule->control.hasFetchMode) return TSDB_CODE_INVALID_PARA;
        ++slot;
        break;
      case 1:
        pRule->control.hasAllowAdjust = parseParaHintTextBool(parts[i], &pRule->control.allowAdjust);
        if (!pRule->control.hasAllowAdjust) return TSDB_CODE_INVALID_PARA;
        ++slot;
        break;
      case 2:
        // The split flag is a property of the operator itself: split it from its input subtree.
        pRule->control.hasSplit = parseParaHintTextBool(parts[i], &pRule->control.split);
        if (!pRule->control.hasSplit) return TSDB_CODE_INVALID_PARA;
        ++slot;
        break;
      default:
        return TSDB_CODE_INVALID_PARA;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t parseParaHintOperatorRules(const char* pRules, SArray** ppRules) {
  if (NULL == pRules || NULL == ppRules) return TSDB_CODE_INVALID_PARA;
  SParaHintText parts[16] = {0};
  int32_t partNum = 0;
  SParaHintText text = trimParaHintText((SParaHintText){.p = pRules, .len = (int32_t)strlen(pRules)});
  if (0 == text.len) return TSDB_CODE_SUCCESS;
  if (!splitParaHintText(text, parts, 16, &partNum)) return TSDB_CODE_SUCCESS;
  SArray* rules = taosArrayInit(partNum, sizeof(SParaOperatorRuleHint));
  if (NULL == rules) return terrno;
  for (int32_t i = 0; i < partNum; ++i) {
    SParaOperatorRuleHint rule = {0};
    int32_t code = parseParaHintOperatorRule(parts[i], &rule);
    if (TSDB_CODE_SUCCESS != code) {
      destroyParaHintOperatorRule(&rule);
      if (TSDB_CODE_INVALID_PARA != code) {
        for (int32_t j = 0; j < taosArrayGetSize(rules); ++j) destroyParaHintOperatorRule(taosArrayGet(rules, j));
        taosArrayDestroy(rules);
        return code;
      }
      continue;
    }
    if (NULL == taosArrayPush(rules, &rule)) {
      destroyParaHintOperatorRule(&rule);
      for (int32_t j = 0; j < taosArrayGetSize(rules); ++j) destroyParaHintOperatorRule(taosArrayGet(rules, j));
      taosArrayDestroy(rules);
      return terrno;
    }
  }
  *ppRules = rules;
  return TSDB_CODE_SUCCESS;
}

bool addHintNodeToList(SAstCreateContext* pCxt, SNodeList** ppHintList, EHintOption opt, SToken* paramList,
                       int32_t paramNum) {
  void* value = NULL;
  switch (opt) {
    case HINT_SKIP_TSMA:
    case HINT_BATCH_SCAN:
    case HINT_NO_BATCH_SCAN:
    case HINT_FAST_INTERVAL:
    case HINT_EX_INTERVAL:
      break;
    case HINT_PARA_CONTROL: {
      SParaControlHint* paraHint = taosMemoryCalloc(1, sizeof(*paraHint));
      if (paraHint == NULL) {
        pCxt->errCode = terrno;
        return true;
      }
      paraHint->specified = true;
      if (paramNum != 9 && paramNum != 10) {
        paraHint->paramNum = 9;
        paraHint->enabled = false;
        value = paraHint;
        break;
      }
      paraHint->paramNum = paramNum;
      int32_t offset = 0;
      bool    parsed = true;
      if (paramNum == 10) {
        if (!parseParaHintBool(&paramList[0], &paraHint->forceDownstreamSameNode)) {
          parsed = false;
        } else {
          offset = 1;
        }
      }
      if (parsed && !parseParaHintBool(&paramList[offset], &paraHint->enabled)) {
        parsed = false;
      }
      if (parsed && !paraHint->enabled) {
        value = paraHint;
        break;
      }
      if (parsed &&
          (!parseParaHintPositiveInt(&paramList[offset + 1], &paraHint->requestedParaCount) ||
           !parseParaHintDimension(&paramList[offset + 2], &paraHint->dimension) ||
           !parseParaHintMethod(&paramList[offset + 3], &paraHint->method) ||
           !parseParaHintBool(&paramList[offset + 4], &paraHint->force) ||
           !parseParaHintOutputMode(&paramList[offset + 5], &paraHint->outputMode) ||
           !parseParaHintFetchMode(&paramList[offset + 6], &paraHint->fetchMode) ||
           !parseParaHintBool(&paramList[offset + 7], &paraHint->allowAdjust) || paramList[offset + 8].n < 2 ||
           (paramList[offset + 8].z[0] != '\'' && paramList[offset + 8].z[0] != '"') ||
           paramList[offset + 8].z[paramList[offset + 8].n - 1] != paramList[offset + 8].z[0])) {
        parsed = false;
      }
      if (!parsed) {
        paraHint->enabled = false;
        paraHint->paramNum = 9;
        value = paraHint;
        break;
      }
      paraHint->rawRules = taosStrndup(paramList[offset + 8].z + 1, paramList[offset + 8].n - 2);
      if (paraHint->rawRules == NULL) {
        pCxt->errCode = terrno;
        taosMemoryFree(paraHint);
        return true;
      }
      int32_t code = parseParaHintOperatorRules(paraHint->rawRules, &paraHint->pOperatorRules);
      if (TSDB_CODE_SUCCESS != code) {
        taosMemoryFree(paraHint->rawRules);
        taosMemoryFree(paraHint);
        pCxt->errCode = code;
        return true;
      }
      value = paraHint;
      break;
    }
    case HINT_EXTWIN_PARTITION_BATCH:
    case HINT_NO_EXTWIN_PARTITION_BATCH:
      if (paramNum != 0) return true;
      // Ignore duplicates. The planner gives NO priority in either order.
      if (hasHint(*ppHintList, opt)) return false;
      break;
    case HINT_INTERVAL_LIMIT:
      if (paramNum != 0 || hasHint(*ppHintList, HINT_INTERVAL_LIMIT)) return true;
      break;
    case HINT_NO_DECORRELATE:
      if (paramNum != 0) return true;
      if (hasHint(*ppHintList, opt)) return false;
      break;
    case HINT_NO_CONCURRENT_LAST_SCAN:
    case HINT_NO_GROUP_KEY_REUSE:
      if (paramNum != 0 || hasHint(*ppHintList, opt)) return true;
      break;
    case HINT_SPLIT_SCAN:
      if (paramNum > 0) return true;
      break;
    case HINT_SORT_FOR_GROUP:
      if (hasHint(*ppHintList, HINT_PARTITION_FIRST)) return true;
      break;
    case HINT_PARTITION_FIRST:
      if (hasHint(*ppHintList, HINT_SORT_FOR_GROUP)) return true;
      break;
    case HINT_PARA_TABLES_SORT:
      if (hasHint(*ppHintList, HINT_PARA_TABLES_SORT)) return true;
      break;
    case HINT_SMALLDATA_TS_SORT:
      if (hasHint(*ppHintList, HINT_SMALLDATA_TS_SORT)) return true;
      break;
    case HINT_SMALLDATA_SCAN_SORT:
      if (hasHint(*ppHintList, HINT_SMALLDATA_SCAN_SORT)) return true;
      break;
    case HINT_HASH_JOIN:
      if (paramNum > 0) {
        return true;
      }
      if (getHintJoinAlgo(*ppHintList) != JOIN_ALGO_UNKNOWN) {
        return true;
      }
      break;
    case HINT_MERGE_JOIN:
      if (paramNum > 0) {
        return true;
      }
      if (getHintJoinAlgo(*ppHintList) != JOIN_ALGO_UNKNOWN) {
        return true;
      }
      break;
    case HINT_JOIN_ALGO: {
      if (paramNum != 1) {
        return true;
      }
      if (!paraHintTokenEquals(&paramList[0], "HASH") && !paraHintTokenEquals(&paramList[0], "MERGE") &&
          !paraHintTokenEquals(&paramList[0], "THETA")) {
        return true;
      }
      if (getHintJoinAlgo(*ppHintList) != JOIN_ALGO_UNKNOWN) {
        return true;
      }
      break;
    }
    case HINT_WIN_OPTIMIZE_BATCH:
      if (hasHint(*ppHintList, HINT_WIN_OPTIMIZE_BATCH)) return true;
      break;
    case HINT_WIN_OPTIMIZE_SINGLE:
      if (hasHint(*ppHintList, HINT_WIN_OPTIMIZE_SINGLE)) return true;
      break;
    default:
      return true;
  }

  SArray* pParams = NULL;
  for (int32_t i = 0; i < paramNum; ++i) {
    if (!appendHintParam(pCxt, &pParams, &paramList[i])) {
      taosArrayDestroyEx(pParams, destroyHintParam);
      return true;
    }
  }

  SHintNode* hint = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_HINT, (SNode**)&hint);
  if (!hint) {
    taosArrayDestroyEx(pParams, destroyHintParam);
    return true;
  }
  hint->option = opt;
  hint->pParams = pParams;
  hint->value = value;

  if (NULL == *ppHintList) {
    pCxt->errCode = nodesMakeList(ppHintList);
    if (!*ppHintList) {
      nodesDestroyNode((SNode*)hint);
      return true;
    }
  }

  // Strict append consumes the node even when allocation fails.
  pCxt->errCode = nodesListStrictAppend(*ppHintList, (SNode*)hint);
  if (pCxt->errCode) {
    return true;
  }

  return false;
}

SNodeList* createHintNodeList(SAstCreateContext* pCxt, const SToken* pLiteral) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pLiteral || pLiteral->n <= 5) {
    return NULL;
  }
  SNodeList* pHintList = NULL;
  char*      hint = taosStrndup(pLiteral->z + 3, pLiteral->n - 5);
  if (!hint) return NULL;
  int32_t     i = 0;
  bool        quit = false;
  bool        inParamList = false;
  bool        lastComma = false;
  EHintOption opt = 0;
  SArray*     pParamList = NULL;
  int32_t     paramNum = 0;
  while (!quit) {
    SToken t0 = {0};
    if (hint[i] == 0) {
      break;
    }
    t0.n = tGetToken(&hint[i], &t0.type, NULL);
    t0.z = hint + i;
    i += t0.n;

    if (inParamList && TK_NK_LP != t0.type && TK_NK_RP != t0.type && TK_NK_COMMA != t0.type &&
        TK_NK_SPACE != t0.type) {
      lastComma = false;
      if (!appendHintToken(pCxt, &pParamList, &t0)) {
        quit = true;
        continue;
      }
      ++paramNum;
      continue;
    }

    switch (t0.type) {
      case TK_BATCH_SCAN:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_BATCH_SCAN;
        break;
      case TK_NO_BATCH_SCAN:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_NO_BATCH_SCAN;
        break;
      case TK_SORT_FOR_GROUP:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_SORT_FOR_GROUP;
        break;
      case TK_PARTITION_FIRST:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_PARTITION_FIRST;
        break;
      case TK_PARA_TABLES_SORT:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_PARA_TABLES_SORT;
        break;
      case TK_SMALLDATA_TS_SORT:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_SMALLDATA_TS_SORT;
        break;
      case TK_SMALLDATA_SCAN_SORT:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_SMALLDATA_SCAN_SORT;
        break;
      case TK_HASH_JOIN:
      case TK_MERGE_JOIN:
      case TK_JOIN_ALGO:
        if (0 != opt || inParamList) {
          if (inParamList || !lastComma ||
              addHintNodeToList(pCxt, &pHintList, opt,
                                NULL == pParamList ? NULL : taosArrayGet(pParamList, 0), paramNum)) {
            quit = true;
            break;
          }
          taosArrayDestroy(pParamList);
          pParamList = NULL;
          paramNum = 0;
          opt = 0;
        }
        lastComma = false;
        if (TK_HASH_JOIN == t0.type) {
          opt = HINT_HASH_JOIN;
        } else if (TK_MERGE_JOIN == t0.type) {
          opt = HINT_MERGE_JOIN;
        } else {
          opt = HINT_JOIN_ALGO;
        }
        break;
      case TK_PARA_CONTROL:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_PARA_CONTROL;
        break;
      case TK_SKIP_TSMA:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_SKIP_TSMA;
        break;
      case TK_WIN_OPTIMIZE_BATCH:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_WIN_OPTIMIZE_BATCH;
        break;
      case TK_WIN_OPTIMIZE_SINGLE:
        lastComma = false;
        if (0 != opt || inParamList) {
          quit = true;
          break;
        }
        opt = HINT_WIN_OPTIMIZE_SINGLE;
        break;
      case TK_NK_LP:
        lastComma = false;
        if (0 == opt || inParamList) {
          quit = true;
        }
        inParamList = true;
        break;
      case TK_NK_RP:
        lastComma = false;
        if (0 == opt || !inParamList) {
          quit = true;
        } else {
          quit = addHintNodeToList(pCxt, &pHintList, opt,
                                   NULL == pParamList ? NULL : taosArrayGet(pParamList, 0), paramNum);
          taosArrayDestroy(pParamList);
          pParamList = NULL;
          inParamList = false;
          opt = 0;
          paramNum = 0;
        }
        break;
      case TK_NK_ID:
        lastComma = false;
        // A bare join alias can precede an identifier hint such as NO_DECORRELATE().
        if (opt == HINT_HASH_JOIN || opt == HINT_MERGE_JOIN) {
          if (addHintNodeToList(pCxt, &pHintList, opt,
                                NULL == pParamList ? NULL : taosArrayGet(pParamList, 0), paramNum)) {
            quit = true;
            break;
          }
          taosArrayDestroy(pParamList);
          pParamList = NULL;
          paramNum = 0;
          opt = 0;
        }
        if (opt != 0 || inParamList) {
          quit = true;
        } else {
          opt = getIdentifierHint(&t0);
          quit = (opt == 0);
        }
        break;
      case TK_MERGE:
        lastComma = false;
        if (0 == opt || !inParamList) {
          quit = true;
        } else if (!appendHintToken(pCxt, &pParamList, &t0)) {
          quit = true;
        } else {
          ++paramNum;
        }
        break;
      case TK_NK_INTEGER:
      case TK_NK_FLOAT:
      case TK_NK_STRING:
      case TK_NK_BOOL:
        lastComma = false;
        if (0 == opt || !inParamList) {
          quit = true;
        } else if (!appendHintToken(pCxt, &pParamList, &t0)) {
          quit = true;
        } else {
          ++paramNum;
        }
        break;
      case TK_NK_COMMA:
        if (lastComma || (!pHintList && !opt) || opt == HINT_NO_DECORRELATE) {
          quit = true;
        }
        lastComma = true;
        break;
      case TK_NK_SPACE:
        break;
      default:
        if (HINT_PARA_CONTROL == opt && inParamList) {
          if (!appendHintToken(pCxt, &pParamList, &t0)) {
            quit = true;
          } else {
            ++paramNum;
            lastComma = false;
          }
          break;
        }
        lastComma = false;
        quit = true;
        break;
    }
  }

  if (!quit && !inParamList && (HINT_HASH_JOIN == opt || HINT_MERGE_JOIN == opt || HINT_JOIN_ALGO == opt)) {
    quit = addHintNodeToList(pCxt, &pHintList, opt,
                             NULL == pParamList ? NULL : taosArrayGet(pParamList, 0), paramNum);
  }
  taosArrayDestroy(pParamList);

  taosMemoryFree(hint);
  return pHintList;
_err:
  taosArrayDestroy(pParamList);
  return NULL;
}

SNode* createIdentifierValueNode(SAstCreateContext* pCxt, SToken* pLiteral) {
  trimEscape(pCxt, pLiteral, false);
  return createValueNode(pCxt, TSDB_DATA_TYPE_BINARY, pLiteral);
}

SNode* createDurationValueNode(SAstCreateContext* pCxt, const SToken* pLiteral) {
  CHECK_PARSER_STATUS(pCxt);
  SValueNode* val = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  CHECK_MAKE_NODE(val);
  if (pLiteral->type == TK_NK_STRING) {
    // like '100s' or "100d"
    // check format: ^[0-9]+[smqwbauhdny]$'
    if (pLiteral->n < 4) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pLiteral->z);
      nodesDestroyNode((SNode*)val);
      return NULL;
    }
    char unit = pLiteral->z[pLiteral->n - 2];
    switch (unit) {
      case 'a':
      case 'b':
      case 'd':
      case 'h':
      case 'm':
      case 'q':
      case 's':
      case 'u':
      case 'w':
      case 'y':
      case 'n':
        break;
      default:
        pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pLiteral->z);
        nodesDestroyNode((SNode*)val);
        return NULL;
    }
    for (uint32_t i = 1; i < pLiteral->n - 2; ++i) {
      if (!isdigit(pLiteral->z[i])) {
        pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pLiteral->z);
        nodesDestroyNode((SNode*)val);
        return NULL;
      }
    }
    val->literal = taosStrndup(pLiteral->z + 1, pLiteral->n - 2);
  } else {
    val->literal = taosStrndup(pLiteral->z, pLiteral->n);
  }
  if (!val->literal) {
    nodesDestroyNode((SNode*)val);
    pCxt->errCode = terrno;
    return NULL;
  }
  val->flag |= VALUE_FLAG_IS_DURATION;
  val->translate = false;
  val->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  val->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  val->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  return (SNode*)val;
_err:
  return NULL;
}

SNode* createTimeOffsetValueNode(SAstCreateContext* pCxt, const SToken* pLiteral) {
  CHECK_PARSER_STATUS(pCxt);
  SValueNode* val = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  CHECK_MAKE_NODE(val);
  if (pLiteral->type == TK_NK_STRING) {
    // like '100s' or "100d"
    // check format: ^[0-9]+[smwbauhdny]$'
    if (pLiteral->n < 4) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pLiteral->z);
      return NULL;
    }
    char unit = pLiteral->z[pLiteral->n - 2];
    switch (unit) {
      case 'a':
      case 'b':
      case 'd':
      case 'h':
      case 'm':
      case 's':
      case 'u':
      case 'w':
        break;
      default:
        pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pLiteral->z);
        return NULL;
    }
    for (uint32_t i = 1; i < pLiteral->n - 2; ++i) {
      if (!isdigit(pLiteral->z[i])) {
        pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pLiteral->z);
        return NULL;
      }
    }
    val->literal = taosStrndup(pLiteral->z + 1, pLiteral->n - 2);
  } else {
    val->literal = taosStrndup(pLiteral->z, pLiteral->n);
  }
  if (!val->literal) {
    nodesDestroyNode((SNode*)val);
    pCxt->errCode = terrno;
    return NULL;
  }
  val->flag |= VALUE_FLAG_IS_TIME_OFFSET;
  val->translate = false;
  val->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  val->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  val->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  return (SNode*)val;
_err:
  return NULL;
}

SNode* createDefaultDatabaseCondValue(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pCxt->pQueryCxt->db) {
    return NULL;
  }

  SValueNode* val = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  CHECK_MAKE_NODE(val);
  val->literal = taosStrdup(pCxt->pQueryCxt->db);
  if (!val->literal) {
    pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY;
    nodesDestroyNode((SNode*)val);
    return NULL;
  }
  val->translate = false;
  val->node.resType.type = TSDB_DATA_TYPE_BINARY;
  val->node.resType.bytes = strlen(val->literal);
  val->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  return (SNode*)val;
_err:
  return NULL;
}

SNode* createPlaceholderValueNode(SAstCreateContext* pCxt, const SToken* pLiteral) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pCxt->pQueryCxt->pStmtCb) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pLiteral->z);
    return NULL;
  }
  SValueNode* val = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&val);
  CHECK_MAKE_NODE(val);
  val->literal = taosStrndup(pLiteral->z, pLiteral->n);
  if (!val->literal) {
    pCxt->errCode = terrno;
    nodesDestroyNode((SNode*)val);
    return NULL;
  }
  val->placeholderNo = ++pCxt->placeholderNo;
  if (NULL == pCxt->pPlaceholderValues) {
    pCxt->pPlaceholderValues = taosArrayInit(TARRAY_MIN_SIZE, POINTER_BYTES);
    if (NULL == pCxt->pPlaceholderValues) {
      nodesDestroyNode((SNode*)val);
      return NULL;
    }
  }
  if (NULL == taosArrayPush(pCxt->pPlaceholderValues, &val)) {
    pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY;
    nodesDestroyNode((SNode*)val);
    taosArrayDestroy(pCxt->pPlaceholderValues);
    return NULL;
  }
  return (SNode*)val;
_err:
  return NULL;
}

SNode* createDurationPlaceholderValueNode(SAstCreateContext* pCxt, const SToken* pLiteral) {
  SNode* pNode = createPlaceholderValueNode(pCxt, pLiteral);
  if (pNode != NULL) {
    SValueNode* val = (SValueNode*)pNode;
    val->flag |= VALUE_FLAG_IS_DURATION;
    val->node.resType.type = TSDB_DATA_TYPE_BIGINT;
    val->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
    val->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  }
  return pNode;
}

static int32_t addParamToLogicConditionNode(SLogicConditionNode* pCond, SNode* pParam) {
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pParam) && pCond->condType == ((SLogicConditionNode*)pParam)->condType &&
      ((SLogicConditionNode*)pParam)->condType != LOGIC_COND_TYPE_NOT) {
    int32_t code = nodesListAppendList(pCond->pParameterList, ((SLogicConditionNode*)pParam)->pParameterList);
    ((SLogicConditionNode*)pParam)->pParameterList = NULL;
    nodesDestroyNode(pParam);
    return code;
  } else {
    return nodesListAppend(pCond->pParameterList, pParam);
  }
}

SNode* createLogicConditionNode(SAstCreateContext* pCxt, ELogicConditionType type, SNode* pParam1, SNode* pParam2) {
  CHECK_PARSER_STATUS(pCxt);
  SLogicConditionNode* cond = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&cond);
  CHECK_MAKE_NODE(cond);
  cond->condType = type;
  cond->pParameterList = NULL;
  pCxt->errCode = nodesMakeList(&cond->pParameterList);
  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    pCxt->errCode = addParamToLogicConditionNode(cond, pParam1);
  }
  if (TSDB_CODE_SUCCESS == pCxt->errCode && NULL != pParam2) {
    pCxt->errCode = addParamToLogicConditionNode(cond, pParam2);
  }
  if (TSDB_CODE_SUCCESS != pCxt->errCode) {
    nodesDestroyNode((SNode*)cond);
    return NULL;
  }
  return (SNode*)cond;
_err:
  nodesDestroyNode(pParam1);
  nodesDestroyNode(pParam2);
  return NULL;
}

static uint8_t getMinusDataType(uint8_t orgType) {
  switch (orgType) {
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return TSDB_DATA_TYPE_BIGINT;
    default:
      break;
  }
  return orgType;
}

SNode* setNodeQuantifyType(SAstCreateContext* pCxt, SNode* pNode, EQuantifyType type) {
  CHECK_PARSER_STATUS(pCxt);

  switch (nodeType(pNode)) {
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      pSelect->quantify = type;
      pSelect->subQType = E_SUB_QUERY_COLUMN;
      break;
    }  
    case QUERY_NODE_SET_OPERATOR:{
      SSetOperator* pSet = (SSetOperator*)pNode;
      pSet->quantify = type;
      pSet->subQType = E_SUB_QUERY_COLUMN;
      break;
    }
    default:
      pCxt->errCode = TSDB_CODE_PAR_INVALID_EXPR_SUBQ;
      CHECK_PARSER_STATUS(pCxt);
      break;
  }

  return pNode;

_err:
  return NULL;
}

// FQ: capture the inner subquery's ORIGINAL SQL text (without the outer
// parentheses) onto the inner query statement, so that when the subquery
// expression is later rewritten into a REMOTE_* node, the original SQL can be
// inlined for same-source pushdown rendering.
// pLp / pRp are the surrounding '(' and ')' tokens; the inner text is the span
// strictly between them.
SNode* setSubquerySql(SAstCreateContext* pCxt, SNode* pNode, const SToken* pLp, const SToken* pRp) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pNode || NULL == pLp || NULL == pRp) {
    return pNode;
  }
  const char* pInnerStart = pLp->z + pLp->n;          // first char after '('
  const char* pInnerEnd = pRp->z;                     // the ')' position
  if (pInnerEnd <= pInnerStart) {
    return pNode;
  }
  int32_t len = (int32_t)(pInnerEnd - pInnerStart);
  char**  ppSql = NULL;
  if (QUERY_NODE_SELECT_STMT == nodeType(pNode)) {
    ppSql = &((SSelectStmt*)pNode)->pOrigSubquerySql;
  } else if (QUERY_NODE_SET_OPERATOR == nodeType(pNode)) {
    ppSql = &((SSetOperator*)pNode)->pOrigSubquerySql;
  } else {
    return pNode;
  }
  // Capture only once (innermost subquery rule fires first); do not overwrite.
  if (NULL != *ppSql) {
    return pNode;
  }
  char* pCopy = taosMemoryMalloc((size_t)len + 1);
  if (NULL == pCopy) {
    pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY;
    CHECK_PARSER_STATUS(pCxt);
    return pNode;
  }
  memcpy(pCopy, pInnerStart, (size_t)len);
  pCopy[len] = '\0';
  *ppSql = pCopy;
  return pNode;

_err:
  return NULL;
}

SNode* createOperatorNode(SAstCreateContext* pCxt, EOperatorType type, SNode* pLeft, SNode* pRight) {
  CHECK_PARSER_STATUS(pCxt);
  // NULL-safe equal is a regular binary operator node. Its NULL semantics are
  // implemented by the scalar evaluator, not by this generic AST builder.
  if (OP_TYPE_MINUS == type && QUERY_NODE_VALUE == nodeType(pLeft) &&
      !(((SValueNode*)pLeft)->flag & VALUE_FLAG_BINARY_LITERAL)) {
    SValueNode* pVal = (SValueNode*)pLeft;
    char*       pNewLiteral = taosMemoryCalloc(1, strlen(pVal->literal) + 2);
    if (!pNewLiteral) {
      pCxt->errCode = terrno;
      goto _err;
    }
    if ('+' == pVal->literal[0]) {
      snprintf(pNewLiteral, strlen(pVal->literal) + 2, "-%s", pVal->literal + 1);
    } else if ('-' == pVal->literal[0]) {
      snprintf(pNewLiteral, strlen(pVal->literal) + 2, "%s", pVal->literal + 1);
    } else {
      snprintf(pNewLiteral, strlen(pVal->literal) + 2, "-%s", pVal->literal);
    }
    taosMemoryFree(pVal->literal);
    pVal->literal = pNewLiteral;
    pVal->node.resType.type = getMinusDataType(pVal->node.resType.type);
    return pLeft;
  }
  if ((OP_TYPE_IN == type || OP_TYPE_NOT_IN == type) && pRight) {
    if (QUERY_NODE_SELECT_STMT == nodeType(pRight)) {
      ((SSelectStmt*)pRight)->subQType= E_SUB_QUERY_COLUMN;
    } else if (QUERY_NODE_SET_OPERATOR == nodeType(pRight)) {
      ((SSetOperator*)pRight)->subQType= E_SUB_QUERY_COLUMN;
    }
  }
  if ((OP_TYPE_EXISTS == type || OP_TYPE_NOT_EXISTS == type) && pLeft) {
    if (QUERY_NODE_SELECT_STMT == nodeType(pLeft)) {
      ((SSelectStmt*)pLeft)->subQType= E_SUB_QUERY_ROWNUM;
    } else if (QUERY_NODE_SET_OPERATOR == nodeType(pLeft)) {
      ((SSetOperator*)pLeft)->subQType= E_SUB_QUERY_ROWNUM;
    }
  }
  if (pLeft && QUERY_NODE_VALUE == nodeType(pLeft)) {
    SValueNode* pVal = (SValueNode*)pLeft;
    pVal->tz = pCxt->pQueryCxt->timezone;
  }
  if (pRight && QUERY_NODE_VALUE == nodeType(pRight)) {
    SValueNode* pVal = (SValueNode*)pRight;
    pVal->tz = pCxt->pQueryCxt->timezone;
  }

  SOperatorNode* op = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&op);
  CHECK_MAKE_NODE(op);
  op->opType = type;
  op->pLeft = pLeft;
  op->pRight = pRight;
  op->tz = pCxt->pQueryCxt->timezone;
  tstrncpy(op->timezoneName, pCxt->pQueryCxt->timezoneName,
           sizeof(op->timezoneName));
  op->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  return (SNode*)op;
_err:
  nodesDestroyNode(pLeft);
  nodesDestroyNode(pRight);
  return NULL;
}

// Build the AST node for `expr IS [NOT] TRUE/FALSE/UNKNOWN`.
// TRUE/FALSE arrive as TK_NK_BOOL; UNKNOWN arrives as the dedicated TK_UNKNOWN token.
SNode* createIsBooleanTestNode(SAstCreateContext* pCxt, SNode* pExpr, const SToken* pTestToken, bool isNegated,
                               const SToken* pEndToken) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pExpr || NULL == pTestToken || NULL == pEndToken) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    nodesDestroyNode(pExpr);
    return NULL;
  }

  EOperatorType opType;
  if (TK_UNKNOWN == pTestToken->type) {
    opType = isNegated ? OP_TYPE_IS_NOT_UNKNOWN : OP_TYPE_IS_UNKNOWN;
  } else if (TK_NK_BOOL == pTestToken->type && IS_TRUE_STR(pTestToken->z, pTestToken->n)) {
    opType = isNegated ? OP_TYPE_IS_NOT_TRUE : OP_TYPE_IS_TRUE;
  } else if (TK_NK_BOOL == pTestToken->type && IS_FALSE_STR(pTestToken->z, pTestToken->n)) {
    opType = isNegated ? OP_TYPE_IS_NOT_FALSE : OP_TYPE_IS_FALSE;
  } else {
    // Defensive branch: the grammar only feeds the three accepted token shapes above.
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    uDebug("invalid boolean test token, type:%u, len:%u, text:%.*s", pTestToken->type, pTestToken->n,
           (int32_t)pTestToken->n, (NULL == pTestToken->z ? "" : pTestToken->z));
    nodesDestroyNode(pExpr);
    return NULL;
  }

  SToken s = getTokenFromRawExprNode(pCxt, pExpr);
  // releaseRawExprNode consumes pExpr; clear the local pointer so the shared
  // _err cleanup below can never double-free it if a later check is added.
  SNode* pRealizedExpr = releaseRawExprNode(pCxt, pExpr);
  pExpr = NULL;
  SNode* pOp = createOperatorNode(pCxt, opType, pRealizedExpr, NULL);
  if (NULL == pOp) {
    return NULL;
  }
  return createRawExprNodeExt(pCxt, &s, pEndToken, pOp);
_err:
  nodesDestroyNode(pExpr);
  return NULL;
}

SNode* createBangNeOperatorNode(SAstCreateContext* pCxt, SNode* pLeft, SNode* pRight) {
  SNode* pNode = createOperatorNode(pCxt, OP_TYPE_NOT_EQUAL, pLeft, pRight);
  if (pNode) ((SOperatorNode*)pNode)->flag |= OPERATOR_FLAG_BANG_NE;
  return pNode;
}

SNode* createBetweenAnd(SAstCreateContext* pCxt, SNode* pExpr, SNode* pLeft, SNode* pRight) {
  SNode *pNew = NULL, *pGE = NULL, *pLE = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesCloneNode(pExpr, &pNew);
  CHECK_PARSER_STATUS(pCxt);
  pGE = createOperatorNode(pCxt, OP_TYPE_GREATER_EQUAL, pExpr, pLeft);
  CHECK_PARSER_STATUS(pCxt);
  pLE = createOperatorNode(pCxt, OP_TYPE_LOWER_EQUAL, pNew, pRight);
  CHECK_PARSER_STATUS(pCxt);
  SNode* pRet = createLogicConditionNode(pCxt, LOGIC_COND_TYPE_AND, pGE, pLE);
  CHECK_PARSER_STATUS(pCxt);
  return pRet;
_err:
  nodesDestroyNode(pNew);
  nodesDestroyNode(pGE);
  nodesDestroyNode(pLE);
  nodesDestroyNode(pExpr);
  nodesDestroyNode(pLeft);
  nodesDestroyNode(pRight);
  return NULL;
}

SNode* createNotBetweenAnd(SAstCreateContext* pCxt, SNode* pExpr, SNode* pLeft, SNode* pRight) {
  SNode *pNew = NULL, *pLT = NULL, *pGT = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesCloneNode(pExpr, &pNew);
  CHECK_PARSER_STATUS(pCxt);
  pLT = createOperatorNode(pCxt, OP_TYPE_LOWER_THAN, pExpr, pLeft);
  CHECK_PARSER_STATUS(pCxt);
  pGT = createOperatorNode(pCxt, OP_TYPE_GREATER_THAN, pNew, pRight);
  CHECK_PARSER_STATUS(pCxt);
  SNode* pRet = createLogicConditionNode(pCxt, LOGIC_COND_TYPE_OR, pLT, pGT);
  CHECK_PARSER_STATUS(pCxt);
  return pRet;
_err:
  nodesDestroyNode(pNew);
  nodesDestroyNode(pGT);
  nodesDestroyNode(pLT);
  nodesDestroyNode(pExpr);
  nodesDestroyNode(pLeft);
  nodesDestroyNode(pRight);
  return NULL;
}

static SNode* createPrimaryKeyCol(SAstCreateContext* pCxt, const SToken* pFuncName) {
  CHECK_PARSER_STATUS(pCxt);
  SColumnNode* pCol = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  CHECK_MAKE_NODE(pCol);
  pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  if (NULL == pFuncName) {
    tstrncpy(pCol->colName, ROWTS_PSEUDO_COLUMN_NAME, TSDB_COL_NAME_LEN);
  } else {
    tstrncpy(pCol->colName, pFuncName->z, pFuncName->n + 1);
  }
  pCol->isPrimTs = true;
  return (SNode*)pCol;
_err:
  return NULL;
}

// TIMESTAMPDIFF / TIMESTAMPADD take an unquoted unit word in the first position. The grammar parses it as an
// ordinary expression, so an unqualified identifier arrives here as a column node. Turn it into an upper-case
// string constant (SQL_TSI_ prefix removed) before translation can resolve it as a column. Anything else in
// that position (quoted string, number, NULL, placeholder) is a parameter type error; expressions and qualified
// columns are left for the function translator to reject. Unit names are validated there.
static int32_t rewriteMysqlTimeUnitParam(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList) {
  static const char* const kNames[] = {"timestampdiff", "timestampadd"};
  bool                     match = false;
  for (int32_t i = 0; i < 2; ++i) {
    if (pFuncName->n == strlen(kNames[i]) && 0 == strncasecmp(kNames[i], pFuncName->z, pFuncName->n)) {
      match = true;
      break;
    }
  }
  if (!match || pParameterList == NULL) return TSDB_CODE_SUCCESS;
  // A wrong argument count still rewrites the unit word, so that the translator reports the count error instead of
  // resolving the word as a column ("Invalid column name: day"). Only the quoted-unit type error below needs 3 arguments.
  bool countOk = LIST_LENGTH(pParameterList) == 3;

  SListCell* pCell = nodesListGetCell(pParameterList, 0);
  if (pCell == NULL || pCell->pNode == NULL) return TSDB_CODE_SUCCESS;
  SNode* pFirst = pCell->pNode;
  if (nodeType(pFirst) == QUERY_NODE_VALUE) {
    if (!countOk) return TSDB_CODE_SUCCESS;
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_FUNC_FUNTION_PARA_TYPE,
                                   "Invalid function para type: the unit of %.*s must be an unquoted word",
                                   (int)pFuncName->n, pFuncName->z);
  }
  if (nodeType(pFirst) != QUERY_NODE_COLUMN) return TSDB_CODE_SUCCESS;
  SColumnNode* pCol = (SColumnNode*)pFirst;
  if (pCol->tableAlias[0] != '\0' || pCol->tableName[0] != '\0' || pCol->dbName[0] != '\0') return TSDB_CODE_SUCCESS;

  char    unit[TSDB_COL_NAME_LEN] = {0};
  int32_t n = (int32_t)strlen(pCol->colName);
  const char* z = pCol->colName;
  // MySQL 9.7.4 accepts only MICROSECOND for microseconds. Preserve the
  // prefix on SQL_TSI_MICROSECOND so the translator rejects it.
  int32_t skip = tMysqlTimeStampUnitPrefixLen(z, n);
  if (skip > n) skip = n;
  z += skip;
  n -= skip;
  // An over-long identifier cannot be a unit word (the longest is 11 bytes); keep its head so the translator reports a
  // unit value error. `unit` is zero-filled, so the copy below always yields a NUL terminated string.
  if (n >= (int32_t)sizeof(unit)) n = (int32_t)sizeof(unit) - 1;
  for (int32_t i = 0; i < n; ++i) unit[i] = (char)toupper((unsigned char)z[i]);

  SValueNode* pValue = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValue);
  if (code != TSDB_CODE_SUCCESS) return code;
  pValue->literal = taosStrdup(unit);
  if (pValue->literal == NULL) {
    nodesDestroyNode((SNode*)pValue);
    return generateSyntaxErrMsg(&pCxt->msgBuf, terrno, "Out of memory");
  }
  pValue->node.resType.type = TSDB_DATA_TYPE_BINARY;
  pValue->node.resType.bytes = (int32_t)strlen(unit);
  pValue->translate = false;
  pValue->tz = pCxt->pQueryCxt->timezone;
  pValue->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  nodesDestroyNode(pFirst);
  pCell->pNode = (SNode*)pValue;
  return TSDB_CODE_SUCCESS;
}

SNode* createFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList) {
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = rewriteMysqlTimeUnitParam(pCxt, pFuncName, pParameterList);
  CHECK_PARSER_STATUS(pCxt);
  // RECORD_RECV_TIME: _recv_time is a pseudo column keyword reading the hidden receive-time column (reserved column id).
  // The translator binds it to the table meta, or reports an error when the table does not record the receive time.
  if (pFuncName->n == strlen("_recv_time") && 0 == strncasecmp("_recv_time", pFuncName->z, pFuncName->n)) {
    SColumnNode* pRecvCol = NULL;
    pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pRecvCol);
    CHECK_MAKE_NODE(pRecvCol);
    pRecvCol->colId = TSDB_RECV_TIME_COL_ID;
    tstrncpy(pRecvCol->colName, "_recv_time", TSDB_COL_NAME_LEN);
    return (SNode*)pRecvCol;
  }
  if (0 == strncasecmp("_rowts", pFuncName->z, pFuncName->n) || 0 == strncasecmp("_c0", pFuncName->z, pFuncName->n)) {
    return createPrimaryKeyCol(pCxt, pFuncName);
  }
  SFunctionNode* func = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  COPY_STRING_FORM_ID_TOKEN(func->functionName, pFuncName);
  func->pParameterList = pParameterList;
  func->tz = pCxt->pQueryCxt->timezone;
  tstrncpy(func->tzName, pCxt->pQueryCxt->timezoneName, TD_TIMEZONE_LEN);
  func->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  func->firstDayOfWeek = pCxt->pQueryCxt->firstDayOfWeek;
  return (SNode*)func;
_err:
  nodesDestroyList(pParameterList);
  return NULL;
}

SNode* createDistinctFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList) {
  SNode* pNode = createFunctionNode(pCxt, pFuncName, pParameterList);
  if (pNode) {
    ((SFunctionNode*)pNode)->isDistinct = true;
  }
  return pNode;
}

SNode* createPHTbnameFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList) {
  CHECK_PARSER_STATUS(pCxt);
  SFunctionNode* func = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "_placeholder_tbname", TSDB_FUNC_NAME_LEN);
  func->pParameterList = pParameterList;
  func->tz = pCxt->pQueryCxt->timezone;
  tstrncpy(func->tzName, pCxt->pQueryCxt->timezoneName, TD_TIMEZONE_LEN);
  func->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  func->firstDayOfWeek = pCxt->pQueryCxt->firstDayOfWeek;
  return (SNode*)func;
_err:
  nodesDestroyList(pParameterList);
  return NULL;
}

SNode* createPHRollupTagFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList) {
  CHECK_PARSER_STATUS(pCxt);
  if (pFuncName->n != strlen("rollup_tag") || 0 != strncasecmp(pFuncName->z, "rollup_tag", pFuncName->n)) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid placeholder, only %%%%rollup_tag is supported");
    goto _err;
  }

  SFunctionNode* func = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "_placeholder_rollup_tag", TSDB_FUNC_NAME_LEN);
  func->pParameterList = pParameterList;
  func->tz = pCxt->pQueryCxt->timezone;
  func->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  func->firstDayOfWeek = pCxt->pQueryCxt->firstDayOfWeek;
  return (SNode*)func;
_err:
  nodesDestroyList(pParameterList);
  return NULL;
}

SNode* createCastFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, SDataType dt) {
  SFunctionNode* func = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "cast", TSDB_FUNC_NAME_LEN);
  func->node.resType = dt;
  if (TSDB_DATA_TYPE_VARCHAR == dt.type || TSDB_DATA_TYPE_GEOMETRY == dt.type || TSDB_DATA_TYPE_VARBINARY == dt.type) {
    func->node.resType.bytes = func->node.resType.bytes + VARSTR_HEADER_SIZE;
  } else if (TSDB_DATA_TYPE_NCHAR == dt.type) {
    func->node.resType.bytes = func->node.resType.bytes * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;
  }
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr);
  CHECK_PARSER_STATUS(pCxt);
  func->tz = pCxt->pQueryCxt->timezone;
  tstrncpy(func->tzName, pCxt->pQueryCxt->timezoneName, TD_TIMEZONE_LEN);
  func->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  func->firstDayOfWeek = pCxt->pQueryCxt->firstDayOfWeek;

  return (SNode*)func;
_err:
  nodesDestroyNode((SNode*)func);
  nodesDestroyNode(pExpr);
  return NULL;
}

SNode* createPositionFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2) {
  SFunctionNode* func = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "position", TSDB_FUNC_NAME_LEN);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr);
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr2);
  CHECK_PARSER_STATUS(pCxt);
  func->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  return (SNode*)func;
_err:
  nodesDestroyNode((SNode*)func);
  nodesDestroyNode(pExpr);
  nodesDestroyNode(pExpr2);
  return NULL;
}

SNode* createTrimFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, ETrimType type) {
  SFunctionNode* func = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "trim", TSDB_FUNC_NAME_LEN);
  func->trimType = type;
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr);
  CHECK_PARSER_STATUS(pCxt);
  func->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  return (SNode*)func;
_err:
  nodesDestroyNode((SNode*)func);
  nodesDestroyNode(pExpr);
  return NULL;
}

SNode* createTrimFunctionNodeExt(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2, ETrimType type) {
  SFunctionNode* func = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "trim", TSDB_FUNC_NAME_LEN);
  func->trimType = type;
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr);
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr2);
  CHECK_PARSER_STATUS(pCxt);
  func->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  return (SNode*)func;
_err:
  nodesDestroyNode((SNode*)func);
  nodesDestroyNode(pExpr);
  nodesDestroyNode(pExpr2);
  return NULL;
}

SNode* createSubstrFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2) {
  SFunctionNode* func = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "substr", TSDB_FUNC_NAME_LEN);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr);
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr2);
  CHECK_PARSER_STATUS(pCxt);
  return (SNode*)func;
_err:
  nodesDestroyNode((SNode*)func);
  nodesDestroyNode(pExpr);
  nodesDestroyNode(pExpr2);
  return NULL;
}

SNode* createSubstrFunctionNodeExt(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2, SNode* pExpr3) {
  SFunctionNode* func = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&func);
  CHECK_MAKE_NODE(func);
  tstrncpy(func->functionName, "substr", TSDB_FUNC_NAME_LEN);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr);
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr2);
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListMakeAppend(&func->pParameterList, pExpr3);
  CHECK_PARSER_STATUS(pCxt);
  return (SNode*)func;
_err:
  nodesDestroyNode((SNode*)func);
  nodesDestroyNode(pExpr);
  nodesDestroyNode(pExpr2);
  nodesDestroyNode(pExpr3);
  return NULL;
}

SNode* createNodeListNode(SAstCreateContext* pCxt, SNodeList* pList) {
  SNodeListNode* list = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_NODE_LIST, (SNode**)&list);
  CHECK_MAKE_NODE(list);
  list->pNodeList = pList;
  return (SNode*)list;
_err:
  nodesDestroyList(pList);
  return NULL;
}

SNode* createNodeListNodeEx(SAstCreateContext* pCxt, SNode* p1, SNode* p2) {
  SNodeListNode* list = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_NODE_LIST, (SNode**)&list);
  CHECK_MAKE_NODE(list);
  pCxt->errCode = nodesListMakeStrictAppend(&list->pNodeList, p1);
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesListStrictAppend(list->pNodeList, p2);
  CHECK_PARSER_STATUS(pCxt);
  return (SNode*)list;
_err:
  nodesDestroyNode((SNode*)list);
  nodesDestroyNode(p1);
  nodesDestroyNode(p2);
  return NULL;
}

SNode* createRealTableNode(SAstCreateContext* pCxt, SToken* pDbName, SToken* pTableName, SToken* pTableAlias) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTableDbName(pCxt, pDbName, pTableName));
  CHECK_NAME(checkTableName(pCxt, pTableName));
  CHECK_NAME(checkTableName(pCxt, pTableAlias));
  SRealTableNode* realTable = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REAL_TABLE, (SNode**)&realTable);
  CHECK_MAKE_NODE(realTable);
  if (NULL != pDbName) {
    COPY_STRING_FORM_ID_TOKEN(realTable->table.dbName, pDbName);
  } else if (pCxt->pQueryCxt->db) {
    snprintf(realTable->table.dbName, sizeof(realTable->table.dbName), "%s", pCxt->pQueryCxt->db);
  } else {
    realTable->table.dbName[0] = '\0';
  }
  if (NULL != pTableAlias && TK_NK_NIL != pTableAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(realTable->table.tableAlias, pTableAlias);
  } else {
    COPY_STRING_FORM_ID_TOKEN(realTable->table.tableAlias, pTableName);
  }
  COPY_STRING_FORM_ID_TOKEN(realTable->table.tableName, pTableName);
  realTable->numPathSegments = (NULL != pDbName) ? 2 : 1;
  return (SNode*)realTable;
_err:
  return NULL;
}

SNode* createPlaceHolderTableNode(SAstCreateContext* pCxt, EStreamPlaceholder type, SToken* pTableAlias) {
  CHECK_PARSER_STATUS(pCxt);

  SPlaceHolderTableNode* phTable = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_PLACE_HOLDER_TABLE, (SNode**)&phTable);
  CHECK_MAKE_NODE(phTable);

  if (NULL != pTableAlias && TK_NK_NIL != pTableAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(phTable->table.tableAlias, pTableAlias);
  }

  phTable->placeholderType = type;
  return (SNode*)phTable;
_err:
  return NULL;
}

SNode* createStreamNode(SAstCreateContext* pCxt, SToken* pDbName, SToken* pStreamName) {
  CHECK_PARSER_STATUS(pCxt);
  // demandDb=false: allow no-db for DROP STREAM IF EXISTS; CREATE STREAM will validate later
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  CHECK_NAME(checkStreamName(pCxt, pStreamName));
  SStreamNode* pStream = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM, (SNode**)&pStream);
  CHECK_MAKE_NODE(pStream);
  // An unqualified CREATE STREAM name proves which database was active when this legacy definition was saved.
  if (pDbName == NULL && pCxt->pQueryCxt->db == NULL && pCxt->pQueryCxt->reloadStreamDb != NULL) {
    pCxt->pQueryCxt->db = pCxt->pQueryCxt->reloadStreamDb;
  }
  if (NULL != pDbName) {
    COPY_STRING_FORM_ID_TOKEN(pStream->dbName, pDbName);
  } else if (NULL != pCxt->pQueryCxt->db) {
    snprintf(pStream->dbName, sizeof(pStream->dbName), "%s", pCxt->pQueryCxt->db);
  }
  // else: dbName stays empty; translateDropStream will handle gracefully with IF EXISTS
  COPY_STRING_FORM_ID_TOKEN(pStream->streamName, pStreamName);
  return (SNode*)pStream;
_err:
  return NULL;
}

SNode* createRecalcRange(SAstCreateContext* pCxt, SNode* pStart, SNode* pEnd) {
  SStreamCalcRangeNode* pRange = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_CALC_RANGE, (SNode**)&pRange);
  CHECK_MAKE_NODE(pRange);
  if (NULL == pStart && NULL == pEnd) {
    pRange->calcAll = true;
  } else {
    pRange->calcAll = false;
    pRange->pStart = pStart;
    pRange->pEnd = pEnd;
  }

  return (SNode*)pRange;
_err:
  nodesDestroyNode((SNode*)pRange);
  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  return NULL;
}

SNode* createTempTableNode(SAstCreateContext* pCxt, SNode* pSubquery, SToken* pTableAlias) {
  CHECK_PARSER_STATUS(pCxt);
  if (!checkTableName(pCxt, pTableAlias)) {
    return NULL;
  }
  STempTableNode* tempTable = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TEMP_TABLE, (SNode**)&tempTable);
  CHECK_MAKE_NODE(tempTable);
  tempTable->pSubquery = pSubquery;
  tempTable->hasExplicitAlias = (NULL != pTableAlias && TK_NK_NIL != pTableAlias->type);
  if (NULL != pTableAlias && TK_NK_NIL != pTableAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(tempTable->table.tableAlias, pTableAlias);
  } else {
    taosRandStr(tempTable->table.tableAlias, 32);
  }
  if (QUERY_NODE_SELECT_STMT == nodeType(pSubquery)) {
    tstrncpy(((SSelectStmt*)pSubquery)->stmtName, tempTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
    ((SSelectStmt*)pSubquery)->isSubquery = true;
  } else if (QUERY_NODE_SET_OPERATOR == nodeType(pSubquery)) {
    tstrncpy(((SSetOperator*)pSubquery)->stmtName, tempTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  }
  return (SNode*)tempTable;
_err:
  nodesDestroyNode(pSubquery);
  return NULL;
}

SNode* createTextTableNode(SAstCreateContext* pCxt, SNodeList* pColDefs, SNodeList* pRows, SToken* pTableAlias) {
  CHECK_PARSER_STATUS(pCxt);
  if (!checkTableName(pCxt, pTableAlias)) {
    return NULL;
  }
  if (NULL == pColDefs || LIST_LENGTH(pColDefs) == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "TEXT requires column definitions");
    goto _err;
  }
  if (NULL == pRows || LIST_LENGTH(pRows) == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "TEXT requires at least one row");
    goto _err;
  }
  STextTableNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TEXT_TABLE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  pNode->pColDefs = pColDefs;
  pNode->pRows    = pRows;
  pNode->colCount = LIST_LENGTH(pColDefs);
  pNode->rowCount = LIST_LENGTH(pRows);
  if (NULL != pTableAlias && TK_NK_NIL != pTableAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pTableAlias);
  } else {
    taosRandStr(pNode->table.tableAlias, 32);
  }
  return (SNode*)pNode;
_err:
  nodesDestroyList(pColDefs);
  nodesDestroyList(pRows);
  return NULL;
}

SNode* createJoinTableNode(SAstCreateContext* pCxt, EJoinType type, EJoinSubType stype, SNode* pLeft, SNode* pRight,
                           SNode* pJoinCond) {
  CHECK_PARSER_STATUS(pCxt);
  SJoinTableNode* joinTable = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_JOIN_TABLE, (SNode**)&joinTable);
  CHECK_MAKE_NODE(joinTable);
  joinTable->joinType = type;
  joinTable->subType = stype;
  joinTable->pLeft = pLeft;
  joinTable->pRight = pRight;
  joinTable->pOnCond = pJoinCond;
  return (SNode*)joinTable;
_err:
  nodesDestroyNode(pLeft);
  nodesDestroyNode(pRight);
  nodesDestroyNode(pJoinCond);
  return NULL;
}

SNode* createViewNode(SAstCreateContext* pCxt, SToken* pDbName, SToken* pViewName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, true));
  CHECK_NAME(checkViewName(pCxt, pViewName));
  SViewNode* pView = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VIEW, (SNode**)&pView);
  CHECK_MAKE_NODE(pView);
  if (NULL != pDbName) {
    COPY_STRING_FORM_ID_TOKEN(pView->table.dbName, pDbName);
  } else {
    snprintf(pView->table.dbName, sizeof(pView->table.dbName), "%s", pCxt->pQueryCxt->db);
  }
  COPY_STRING_FORM_ID_TOKEN(pView->table.tableName, pViewName);
  return (SNode*)pView;
_err:
  return NULL;
}

SNode* createLimitNode(SAstCreateContext* pCxt, SNode* pLimit, SNode* pOffset) {
  CHECK_PARSER_STATUS(pCxt);
  SLimitNode* limitNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_LIMIT, (SNode**)&limitNode);
  CHECK_MAKE_NODE(limitNode);
  limitNode->limit = (SValueNode*)pLimit;
  if (NULL != pOffset) {
    limitNode->offset = (SValueNode*)pOffset;
  }
  return (SNode*)limitNode;
_err:
  return NULL;
}

SNode* createOrderByExprNode(SAstCreateContext* pCxt, SNode* pExpr, EOrder order, ENullOrder nullOrder) {
  CHECK_PARSER_STATUS(pCxt);
  SOrderByExprNode* orderByExpr = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ORDER_BY_EXPR, (SNode**)&orderByExpr);
  CHECK_MAKE_NODE(orderByExpr);
  orderByExpr->pExpr = pExpr;
  orderByExpr->order = order;
  if (NULL_ORDER_DEFAULT == nullOrder) {
    nullOrder = (ORDER_ASC == order ? NULL_ORDER_FIRST : NULL_ORDER_LAST);
  }
  orderByExpr->nullOrder = nullOrder;
  return (SNode*)orderByExpr;
_err:
  nodesDestroyNode(pExpr);
  return NULL;
}

SNode* createSessionWindowNode(SAstCreateContext* pCxt, SNode* pCol, SNode* pGap) {
  CHECK_PARSER_STATUS(pCxt);
  SSessionWindowNode* session = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SESSION_WINDOW, (SNode**)&session);
  CHECK_MAKE_NODE(session);
  session->pCol = (SColumnNode*)pCol;
  session->pGap = (SValueNode*)pGap;
  return (SNode*)session;
_err:
  nodesDestroyNode(pCol);
  nodesDestroyNode(pGap);
  return NULL;
}

static SNode* createStateWindowNodeImpl(SAstCreateContext* pCxt, SNodeList* pExprList, SNode* pExtend,
                                        SNodeList* pZerothList, SNode* pTrueForLimit) {
  SStateWindowNode* state = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STATE_WINDOW, (SNode**)&state);
  CHECK_MAKE_NODE(state);

  state->pExprList = pExprList;
  state->pExtend = pExtend;
  state->pZerothList = pZerothList;
  state->pTrueForLimit = pTrueForLimit;
  pExprList = NULL;
  pExtend = NULL;
  pZerothList = NULL;
  pTrueForLimit = NULL;

  state->pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(state->pCol);
  return (SNode*)state;
_err:
  nodesDestroyNode((SNode*)state);
  nodesDestroyList(pExprList);
  nodesDestroyNode(pExtend);
  nodesDestroyList(pZerothList);
  nodesDestroyNode(pTrueForLimit);
  return NULL;
}

SNode* createStateWindowNode(SAstCreateContext* pCxt, SNodeList* pExprList, SNodeList* pOptions, SNode* pTrueForLimit) {
  SNode* pExtend = NULL;
  SNodeList* pZerothList = NULL;

  if (pOptions != NULL) {
    if (pOptions->length >= 1) {
      SNode* pOpt = nodesListGetNode(pOptions, 0);
      if (pOpt == NULL) {
        pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
        goto _err;
      }
      if (nodeType(pOpt) == QUERY_NODE_NODE_LIST) {
        pCxt->errCode = nodesCloneList(((SNodeListNode*)pOpt)->pNodeList, &pZerothList);
        CHECK_PARSER_STATUS(pCxt);
      } else {
        pCxt->errCode = nodesCloneNode(pOpt, &pExtend);
        CHECK_MAKE_NODE(pExtend);
      }
    }
    if (pOptions->length == 2) {
      SNode* pOpt2 = nodesListGetNode(pOptions, 1);
      if (pOpt2 == NULL || nodeType(pOpt2) != QUERY_NODE_NODE_LIST) {
        pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
        goto _err;
      }
      pCxt->errCode = nodesCloneList(((SNodeListNode*)pOpt2)->pNodeList, &pZerothList);
      CHECK_PARSER_STATUS(pCxt);
    }
    nodesDestroyList(pOptions);
  }

  return createStateWindowNodeImpl(pCxt, pExprList, pExtend, pZerothList, pTrueForLimit);
_err:
  nodesDestroyList(pExprList);
  nodesDestroyNode(pExtend);
  nodesDestroyList(pZerothList);
  nodesDestroyNode(pTrueForLimit);
  nodesDestroyList(pOptions);
  return NULL;
}

SNode* createEventWindowNode(SAstCreateContext* pCxt, SNode* pStartCond, SNode* pEndCond, SNode* pTrueForLimit) {
  SEventWindowNode* pEvent = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EVENT_WINDOW, (SNode**)&pEvent);
  CHECK_MAKE_NODE(pEvent);
  pEvent->pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(pEvent->pCol);
  pEvent->pStartCond = pStartCond;
  pEvent->pEndCond = pEndCond;
  pEvent->pTrueForLimit = pTrueForLimit;
  return (SNode*)pEvent;
_err:
  nodesDestroyNode((SNode*)pEvent);
  nodesDestroyNode(pStartCond);
  nodesDestroyNode(pEndCond);
  nodesDestroyNode(pTrueForLimit);
  return NULL;
}

SNode* createEventStartLeafNode(SAstCreateContext* pCxt, SNode* pCond, SNode* pTrueFor) {
  SEventStartLeafNode* pLeaf = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EVENT_START_LEAF, (SNode**)&pLeaf);
  CHECK_MAKE_NODE(pLeaf);
  pLeaf->pCond = pCond;
  pLeaf->pTrueFor = pTrueFor;
  return (SNode*)pLeaf;
_err:
  nodesDestroyNode((SNode*)pLeaf);
  nodesDestroyNode(pCond);
  nodesDestroyNode(pTrueFor);
  return NULL;
}

static bool parseTrueForCount(SAstCreateContext* pCxt, const SToken* pCount, int32_t* pValue) {
  int64_t count = taosStr2Int64(pCount->z, NULL, 10);
  if (count < 0 || count > INT32_MAX) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_TRUE_FOR_COUNT);
    return false;
  }
  *pValue = (int32_t)count;
  return true;
}

SNode* createTrueForCountNode(SAstCreateContext* pCxt, const SToken* pCount) {
  STrueForNode* pTrueFor = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRUE_FOR, (SNode**)&pTrueFor);
  CHECK_MAKE_NODE(pTrueFor);
  pTrueFor->trueForType = TRUE_FOR_COUNT_ONLY;
  pTrueFor->pDuration = NULL;
  pTrueFor->pCount = NULL;
  if (!parseTrueForCount(pCxt, pCount, &pTrueFor->count)) {
    goto _err;
  }
  return (SNode*)pTrueFor;
_err:
  nodesDestroyNode((SNode*)pTrueFor);
  return NULL;
}

SNode* createTrueForCountTagNode(SAstCreateContext* pCxt, SNode* pCountCol) {
  STrueForNode* pTrueFor = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRUE_FOR, (SNode**)&pTrueFor);
  CHECK_MAKE_NODE(pTrueFor);
  pTrueFor->trueForType = TRUE_FOR_COUNT_ONLY;
  pTrueFor->count = 0;
  pTrueFor->pDuration = NULL;
  pTrueFor->pCount = pCountCol;
  return (SNode*)pTrueFor;
_err:
  nodesDestroyNode(pCountCol);
  nodesDestroyNode((SNode*)pTrueFor);
  return NULL;
}

SNode* createTrueForAndNode(SAstCreateContext* pCxt, SNode* pDuration, const SToken* pCount, SNode* pCountCol) {
  STrueForNode* pTrueFor = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRUE_FOR, (SNode**)&pTrueFor);
  CHECK_MAKE_NODE(pTrueFor);
  pTrueFor->trueForType = TRUE_FOR_AND;
  pTrueFor->pDuration = pDuration;
  pDuration = NULL;
  pTrueFor->pCount = pCountCol;
  if (pCountCol == NULL) {
    if (!parseTrueForCount(pCxt, pCount, &pTrueFor->count)) {
      goto _err;
    }
  } else {
    pTrueFor->count = 0;
  }
  return (SNode*)pTrueFor;
_err:
  nodesDestroyNode((SNode*)pTrueFor);
  nodesDestroyNode(pDuration);
  nodesDestroyNode(pCountCol);
  return NULL;
}

SNode* createTrueForOrNode(SAstCreateContext* pCxt, SNode* pDuration, const SToken* pCount, SNode* pCountCol) {
  STrueForNode* pTrueFor = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRUE_FOR, (SNode**)&pTrueFor);
  CHECK_MAKE_NODE(pTrueFor);
  pTrueFor->trueForType = TRUE_FOR_OR;
  pTrueFor->pDuration = pDuration;
  pDuration = NULL;
  pTrueFor->pCount = pCountCol;
  if (pCountCol == NULL) {
    if (!parseTrueForCount(pCxt, pCount, &pTrueFor->count)) {
      goto _err;
    }
  } else {
    pTrueFor->count = 0;
  }
  return (SNode*)pTrueFor;
_err:
  nodesDestroyNode((SNode*)pTrueFor);
  nodesDestroyNode(pDuration);
  nodesDestroyNode(pCountCol);
  return NULL;
}

SNode* createTrueForDurationNode(SAstCreateContext* pCxt, SNode* pDuration) {
  STrueForNode* pTrueFor = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRUE_FOR, (SNode**)&pTrueFor);
  CHECK_MAKE_NODE(pTrueFor);
  pTrueFor->trueForType = TRUE_FOR_DURATION_ONLY;
  pTrueFor->count = 0;
  pTrueFor->pDuration = pDuration;
  pTrueFor->pCount = NULL;
  return (SNode*)pTrueFor;
_err:
  nodesDestroyNode(pDuration);
  nodesDestroyNode((SNode*)pTrueFor);
  return NULL;
}

SNode* createTrueForFullNode(SAstCreateContext* pCxt, SNode* pWindowLimit, SNode* pStartLimit, SNode* pEndLimit) {
  STrueForNode* pNode = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRUE_FOR, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);

  if (pWindowLimit != NULL) {
    STrueForNode* pW = (STrueForNode*)pWindowLimit;
    pNode->trueForType = pW->trueForType;
    pNode->count = pW->count;
    pNode->pDuration = pW->pDuration;
    pNode->pCount = pW->pCount;
    pW->pDuration = NULL;
    pW->pCount = NULL;
    nodesDestroyNode(pWindowLimit);
    pWindowLimit = NULL;
  }
  pNode->pStartLimit = pStartLimit;
  pNode->pEndLimit   = pEndLimit;
  return (SNode*)pNode;

_err:
  nodesDestroyNode(pWindowLimit);
  nodesDestroyNode(pStartLimit);
  nodesDestroyNode(pEndLimit);
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

SNode* createCountWindowNode(SAstCreateContext* pCxt, const SToken* pCountToken, const SToken* pSlidingToken,
                             SNodeList* pColList) {
  SCountWindowNode* pCount = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COUNT_WINDOW, (SNode**)&pCount);
  CHECK_MAKE_NODE(pCount);
  pCount->pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(pCount->pCol);
  pCount->windowCount = taosStr2Int64(pCountToken->z, NULL, 10);
  if (pSlidingToken && pSlidingToken->type == TK_NK_INTEGER) {
    pCount->windowSliding = taosStr2Int64(pSlidingToken->z, NULL, 10);
  } else {
    pCount->windowSliding = taosStr2Int64(pCountToken->z, NULL, 10);
  }
  pCount->pColList = pColList;
  return (SNode*)pCount;
_err:
  nodesDestroyNode((SNode*)pCount);
  return NULL;
}

SNode* createCountWindowNodeFromArgs(SAstCreateContext* pCxt, SNode* arg) {
  SCountWindowArgs* args = (SCountWindowArgs*)arg;
  SCountWindowNode* pCount = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COUNT_WINDOW, (SNode**)&pCount);
  CHECK_MAKE_NODE(pCount);
  pCount->pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(pCount->pCol);
  pCount->windowCount = args->count;
  pCount->windowSliding = args->sliding;
  pCount->pColList = args->pColList;
  args->pColList = NULL;
  nodesDestroyNode(arg);
  return (SNode*)pCount;
_err:
  nodesDestroyNode((SNode*)pCount);
  return NULL;
}

SNode* createCountWindowArgs(SAstCreateContext* pCxt, const SToken* countToken, const SToken* slidingToken,
                             SNodeList* colList) {
  CHECK_PARSER_STATUS(pCxt);

  SCountWindowArgs* args = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COUNT_WINDOW_ARGS, (SNode**)&args);
  CHECK_MAKE_NODE(args);
  args->count = taosStr2Int64(countToken->z, NULL, 10);
  if (slidingToken && slidingToken->type == TK_NK_INTEGER) {
    args->sliding = taosStr2Int64(slidingToken->z, NULL, 10);
  } else {
    args->sliding = taosStr2Int64(countToken->z, NULL, 10);
  }
  args->pColList = colList;
  return (SNode*)args;
_err:
  return NULL;
}

SNode* createAnomalyWindowNode(SAstCreateContext* pCxt, SNodeList* pExprList) {
  SAnomalyWindowNode* pAnomaly = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ANOMALY_WINDOW, (SNode**)&pAnomaly);
  CHECK_MAKE_NODE(pAnomaly);
  
  pAnomaly->pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(pAnomaly->pCol);

  pAnomaly->pExpr = pExprList;

  int32_t len = LIST_LENGTH(pExprList);
  if (len == 1) {
    tstrncpy(pAnomaly->anomalyOpt, "algo=iqr", TSDB_ANALYTIC_ALGO_OPTION_LEN);
  } else {
    SNode* pNode = nodesListGetNode(pExprList, len - 1);
    if (pNode != NULL && nodeType(pNode) == QUERY_NODE_VALUE) {
      tstrncpy(pAnomaly->anomalyOpt, ((SValueNode*)pNode)->literal, TSDB_ANALYTIC_ALGO_OPTION_LEN);

      SListCell* pCell = nodesListGetCell(pExprList, len - 1);
      (void)nodesListErase(pExprList, pCell);
    } else {
      tstrncpy(pAnomaly->anomalyOpt, "algo=iqr", TSDB_ANALYTIC_ALGO_OPTION_LEN);
    }
  }

  return (SNode*)pAnomaly;

_err:
  nodesDestroyNode((SNode*)pAnomaly);
  return NULL;
}

SNode* createIntervalWindowNodeExt(SAstCreateContext* pCxt, SNode* pInter, SNode* pSliding) {
  SIntervalWindowNode* pInterval = NULL;
  SSlidingWindowNode*  pSlidingWin = (SSlidingWindowNode*)pSliding;
  CHECK_PARSER_STATUS(pCxt);
  if (pInter) {
    pInterval = (SIntervalWindowNode*)pInter;
  } else {
    pCxt->errCode = nodesMakeNode(QUERY_NODE_INTERVAL_WINDOW, (SNode**)&pInterval);
    CHECK_MAKE_NODE(pInterval);
    pInterval->pCol = createPrimaryKeyCol(pCxt, NULL);
    CHECK_MAKE_NODE(pInterval->pCol);
    pInterval->pSourceCols = NULL;
  }
  if (pInter == NULL) {
    TSWAP(pInterval->pSourceCols, pSlidingWin->pSourceCols);
  } else if (pSlidingWin->pSourceCols != NULL || (pInterval->pSourceCols != NULL && pSlidingWin->pOffset != NULL)) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }
  pInterval->pSliding = pSlidingWin->pSlidingVal;
  pInterval->pSOffset = pSlidingWin->pOffset;
  pSlidingWin->pSlidingVal = NULL;
  pSlidingWin->pOffset = NULL;
  nodesDestroyNode(pSliding);
  return (SNode*)pInterval;
_err:
  if (pInter) {
    nodesDestroyNode(pInter);
  } else {
    nodesDestroyNode((SNode*)pInterval);
  }
  nodesDestroyNode((SNode*)pSliding);
  return NULL;
}

SNode* createIntervalWindowNode(SAstCreateContext* pCxt, SNode* pInterval, SNode* pOffset, SNode* pSliding,
                                SNode* pFill) {
  SIntervalWindowNode* interval = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_INTERVAL_WINDOW, (SNode**)&interval);
  CHECK_MAKE_NODE(interval);
  interval->pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(interval->pCol);
  interval->pInterval = pInterval;
  interval->pOffset = pOffset;
  interval->pSliding = pSliding;
  interval->pFill = pFill;
  TAOS_SET_OBJ_ALIGNED(&interval->timeRange, TSWINDOW_INITIALIZER);
  interval->timezone = pCxt->pQueryCxt->timezone;
  return (SNode*)interval;
_err:
  nodesDestroyNode((SNode*)interval);
  nodesDestroyNode(pInterval);
  nodesDestroyNode(pOffset);
  nodesDestroyNode(pSliding);
  nodesDestroyNode(pFill);
  return NULL;
}

SNode* createPeriodWindowNode(SAstCreateContext* pCxt, SNode* pPeriodTime, SNode* pOffset) {
  SPeriodWindowNode* pPeriod = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_PERIOD_WINDOW, (SNode**)&pPeriod);
  CHECK_MAKE_NODE(pPeriod);
  pPeriod->pOffset = pOffset;
  pPeriod->pPeroid = pPeriodTime;
  return (SNode*)pPeriod;
_err:
  nodesDestroyNode((SNode*)pOffset);
  nodesDestroyNode((SNode*)pPeriodTime);
  nodesDestroyNode((SNode*)pPeriod);
  return NULL;
}

SNode* createWindowOffsetNode(SAstCreateContext* pCxt, SNode* pStartOffset, SNode* pEndOffset) {
  SWindowOffsetNode* winOffset = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_WINDOW_OFFSET, (SNode**)&winOffset);
  CHECK_MAKE_NODE(winOffset);
  winOffset->pStartOffset = pStartOffset;
  winOffset->pEndOffset = pEndOffset;
  return (SNode*)winOffset;
_err:
  nodesDestroyNode((SNode*)winOffset);
  nodesDestroyNode(pStartOffset);
  nodesDestroyNode(pEndOffset);
  return NULL;
}

SNode* createSqlWindowSpecNode(SAstCreateContext* pCxt, SNodeList* pPartitionByList, SNodeList* pOrderByList,
                               SNode* pFrame) {
  CHECK_PARSER_STATUS(pCxt);
  SWindowSpecNode* pSpec = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SQL_WINDOW_SPEC, (SNode**)&pSpec);
  CHECK_MAKE_NODE(pSpec);
  pSpec->pPartitionByList = pPartitionByList;
  pSpec->pOrderByList = pOrderByList;
  pSpec->pFrame = pFrame;
  return (SNode*)pSpec;
_err:
  nodesDestroyList(pPartitionByList);
  nodesDestroyList(pOrderByList);
  nodesDestroyNode(pFrame);
  return NULL;
}

SNode* createSqlWindowSpecRefNode(SAstCreateContext* pCxt, const SToken* pWindowName) {
  CHECK_PARSER_STATUS(pCxt);
  SWindowSpecNode* pSpec = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SQL_WINDOW_SPEC, (SNode**)&pSpec);
  CHECK_MAKE_NODE(pSpec);
  COPY_STRING_FORM_ID_TOKEN(pSpec->refWindowName, pWindowName);
  return (SNode*)pSpec;
_err:
  return NULL;
}

SNode* createSqlWindowFrameNode(SAstCreateContext* pCxt, ESqlWindowFrameUnit unit, SSqlWindowBound start,
                                SSqlWindowBound end, bool explicitFrame) {
  CHECK_PARSER_STATUS(pCxt);
  SWindowFrameNode* pFrame = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SQL_WINDOW_FRAME, (SNode**)&pFrame);
  CHECK_MAKE_NODE(pFrame);
  pFrame->frameUnit = unit;
  pFrame->start = start;
  pFrame->end = end;
  pFrame->explicitFrame = explicitFrame;
  return (SNode*)pFrame;
_err:
  nodesDestroyNode(start.pOffset);
  nodesDestroyNode(end.pOffset);
  return NULL;
}

SSqlWindowBound createSqlWindowBound(ESqlWindowBoundType type, SNode* pOffset) {
  SSqlWindowBound bound = {.boundType = type, .pOffset = pOffset};
  return bound;
}

SNode* createSqlNamedWindowNode(SAstCreateContext* pCxt, const SToken* pWindowName, SNode* pSpec) {
  CHECK_PARSER_STATUS(pCxt);
  SNamedWindowNode* pNamed = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SQL_NAMED_WINDOW, (SNode**)&pNamed);
  CHECK_MAKE_NODE(pNamed);
  COPY_STRING_FORM_ID_TOKEN(pNamed->windowName, pWindowName);
  pNamed->pSpec = pSpec;
  return (SNode*)pNamed;
_err:
  nodesDestroyNode(pSpec);
  return NULL;
}

SNode* setFunctionOverClause(SAstCreateContext* pCxt, SNode* pFunc, SNode* pOver) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* pExpr = pFunc;
  if (NULL != pFunc && QUERY_NODE_RAW_EXPR == nodeType(pFunc)) {
    pExpr = ((SRawExprNode*)pFunc)->pNode;
  }
  if (NULL == pExpr || QUERY_NODE_FUNCTION != nodeType(pExpr)) {
    nodesDestroyNode(pOver);
    return pFunc;
  }
  ((SFunctionNode*)pExpr)->pOver = pOver;
  return pFunc;
_err:
  nodesDestroyNode(pFunc);
  nodesDestroyNode(pOver);
  return NULL;
}

SNode* createSurroundNode(SAstCreateContext* pCxt, SNode* pSurroundingTime,
                          SNode* pValues) {
  SSurroundNode* pSurround = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SURROUND, (SNode**)&pSurround);
  CHECK_MAKE_NODE(pSurround);
  pSurround->pSurroundingTime = pSurroundingTime;
  pSurround->pValues = pValues;
  return (SNode*)pSurround;
_err:
  nodesDestroyNode((SNode*)pSurround);
  nodesDestroyNode(pSurroundingTime);
  nodesDestroyNode(pValues);
  return NULL;
}

SNode* createFillNode(SAstCreateContext* pCxt, EFillMode mode, SNode* pValues) {
  return createFillNodeWithSurroundingTime(pCxt, mode, pValues, NULL);
}

SNode* createFillNodeWithSurroundNode(SAstCreateContext* pCxt, EFillMode mode,
                                      SNode* pSurroundNode) {
  if (pSurroundNode == NULL) {
    return createFillNode(pCxt, mode, NULL);
  }

  SSurroundNode* pSurround = (SSurroundNode*)pSurroundNode;
  SNode* pSurroundingTime = pSurround->pSurroundingTime;
  SNode* pValues = pSurround->pValues;

  /* set surround node to NULL to avoid freeing before using */
  pSurround->pSurroundingTime = NULL;
  pSurround->pValues = NULL;
  nodesDestroyNode((SNode*)pSurround);

  return createFillNodeWithSurroundingTime(pCxt, mode, pValues,
                                           pSurroundingTime);
}

SNode* createFillNodeWithSurroundingTime(SAstCreateContext* pCxt,
                                         EFillMode mode, SNode* pValues,
                                         SNode* pSurroundingTime) {
  SFillNode* fill = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FILL, (SNode**)&fill);
  CHECK_MAKE_NODE(fill);
  fill->mode = mode;
  fill->pValues = pValues;
  fill->pSurroundingTime = pSurroundingTime;
  fill->pWStartTs = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION,
                                (SNode**)&(fill->pWStartTs));
  CHECK_MAKE_NODE(fill->pWStartTs);
  tstrncpy(((SFunctionNode*)fill->pWStartTs)->functionName, "_wstart",
           TSDB_FUNC_NAME_LEN);
  return (SNode*)fill;
_err:
  nodesDestroyNode((SNode*)fill);
  nodesDestroyNode(pValues);
  nodesDestroyNode(pSurroundingTime);
  return NULL;
}

SNode* createGroupingSetNode(SAstCreateContext* pCxt, SNode* pNode) {
  SGroupingSetNode* groupingSet = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_GROUPING_SET, (SNode**)&groupingSet);
  CHECK_MAKE_NODE(groupingSet);
  groupingSet->groupingSetType = GP_TYPE_NORMAL;
  groupingSet->pParameterList = NULL;
  pCxt->errCode = nodesListMakeAppend(&groupingSet->pParameterList, pNode);
  CHECK_PARSER_STATUS(pCxt);
  return (SNode*)groupingSet;
_err:
  nodesDestroyNode((SNode*)groupingSet);
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* createInterpTimeRange(SAstCreateContext* pCxt, SNode* pStart, SNode* pEnd, SNode* pInterval) {
  CHECK_PARSER_STATUS(pCxt);
  if (isSubQueryNode(pStart) || isSubQueryNode(pEnd) || isSubQueryNode(pInterval)) {
    pCxt->errCode = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_USAGE;
    CHECK_PARSER_STATUS(pCxt);
  }

  if (NULL == pInterval) {
    if (pEnd && nodeType(pEnd) == QUERY_NODE_VALUE && ((SValueNode*)pEnd)->flag & VALUE_FLAG_IS_DURATION) {
      return createInterpTimeAround(pCxt, pStart, NULL, pEnd);
    }
    return createBetweenAnd(pCxt, createPrimaryKeyCol(pCxt, NULL), pStart, pEnd);
  }

  return createInterpTimeAround(pCxt, pStart, pEnd, pInterval);

_err:

  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  nodesDestroyNode(pInterval);
  return NULL;
}

SNode* createInterpTimePoint(SAstCreateContext* pCxt, SNode* pPoint) {
  CHECK_PARSER_STATUS(pCxt);
  if (isSubQueryNode(pPoint)) {
    pCxt->errCode = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_USAGE;
    CHECK_PARSER_STATUS(pCxt);
  }

  return createOperatorNode(pCxt, OP_TYPE_EQUAL, createPrimaryKeyCol(pCxt, NULL), pPoint);
_err:
  nodesDestroyNode(pPoint);
  return NULL;
}

SNode* createInterpTimeAround(SAstCreateContext* pCxt, SNode* pStart, SNode* pEnd, SNode* pInterval) {
  CHECK_PARSER_STATUS(pCxt);
  SRangeAroundNode* pAround = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RANGE_AROUND, (SNode**)&pAround);
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pEnd) {
    pAround->pRange = createInterpTimePoint(pCxt, pStart);
  } else {
    pAround->pRange = createBetweenAnd(pCxt, createPrimaryKeyCol(pCxt, NULL), pStart, pEnd);
  }
  pAround->pInterval = pInterval;
  CHECK_PARSER_STATUS(pCxt);
  return (SNode*)pAround;
_err:
  return NULL;
}

SNode* createWhenThenNode(SAstCreateContext* pCxt, SNode* pWhen, SNode* pThen) {
  CHECK_PARSER_STATUS(pCxt);
  SWhenThenNode* pWhenThen = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_WHEN_THEN, (SNode**)&pWhenThen);
  CHECK_MAKE_NODE(pWhenThen);
  pWhenThen->pWhen = pWhen;
  pWhenThen->pThen = pThen;
  return (SNode*)pWhenThen;
_err:
  nodesDestroyNode(pWhen);
  nodesDestroyNode(pThen);
  return NULL;
}

static int32_t debugPrintNode(SNode* pNode) {
  char*   pStr = NULL;
  int32_t code = nodesNodeToString(pNode, false, &pStr, NULL);
  if (TSDB_CODE_SUCCESS == code) {
    (void)printf("%s\n", pStr);
    taosMemoryFree(pStr);
  }
  return code;
}

SNode* createCaseWhenNode(SAstCreateContext* pCxt, SNode* pCase, SNodeList* pWhenThenList, SNode* pElse) {
  CHECK_PARSER_STATUS(pCxt);
  SCaseWhenNode* pCaseWhen = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CASE_WHEN, (SNode**)&pCaseWhen);
  CHECK_MAKE_NODE(pCaseWhen);
  pCaseWhen->pCase = pCase;
  pCaseWhen->pWhenThenList = pWhenThenList;
  pCaseWhen->pElse = pElse;
  pCaseWhen->tz = pCxt->pQueryCxt->timezone;
  pCaseWhen->charsetCxt = pCxt->pQueryCxt->charsetCxt;
  // debugPrintNode((SNode*)pCaseWhen);
  return (SNode*)pCaseWhen;
_err:
  nodesDestroyNode(pCase);
  nodesDestroyList(pWhenThenList);
  nodesDestroyNode(pElse);
  return NULL;
}

// Builds CASE WHEN pWhen THEN pThen ELSE pElse END. Takes ownership of all
// three operands whether it succeeds or fails.
static SNode* createSingleWhenCase(SAstCreateContext* pCxt, SNode* pWhen,
                                   SNode* pThen, SNode* pElse) {
  SNode*     pWhenThenNode = NULL;
  SNodeList* pWhenThenList = NULL;

  CHECK_PARSER_STATUS(pCxt);
  pWhenThenNode = createWhenThenNode(pCxt, pWhen, pThen);
  pWhen = pThen = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pWhenThenList = createNodeList(pCxt, pWhenThenNode);
  pWhenThenNode = NULL;
  CHECK_PARSER_STATUS(pCxt);
  return createCaseWhenNode(pCxt, NULL, pWhenThenList, pElse);
_err:
  nodesDestroyNode(pWhen);
  nodesDestroyNode(pThen);
  nodesDestroyNode(pElse);
  nodesDestroyNode(pWhenThenNode);
  nodesDestroyList(pWhenThenList);
  return NULL;
}

SNode* createNullIfNode(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2) {
  SNode *pEqual = NULL, *pThen = NULL, *pElse = NULL;

  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesCloneNode(pExpr1, &pElse);
  CHECK_PARSER_STATUS(pCxt);
  pEqual = createOperatorNode(pCxt, OP_TYPE_EQUAL, pExpr1, pExpr2);
  pExpr1 = pExpr2 = NULL;
  CHECK_PARSER_STATUS(pCxt);
  SToken nullToken = {.n = 4, .type = TK_NULL, .z = "null"};
  pThen = createValueNode(pCxt, TSDB_DATA_TYPE_NULL, &nullToken);
  CHECK_PARSER_STATUS(pCxt);
  return createSingleWhenCase(pCxt, pEqual, pThen, pElse);
_err:
  nodesDestroyNode(pExpr1);
  nodesDestroyNode(pExpr2);
  nodesDestroyNode(pEqual);
  nodesDestroyNode(pThen);
  nodesDestroyNode(pElse);
  return NULL;
}

SNode* createIfNode(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2,
                    SNode* pExpr3) {
  return createSingleWhenCase(pCxt, pExpr1, pExpr2, pExpr3);
}

SNode* createNvlNode(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2) {
  SNode *pThen = NULL, *pEqual = NULL;

  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesCloneNode(pExpr1, &pThen);
  CHECK_PARSER_STATUS(pCxt);
  pEqual = createOperatorNode(pCxt, OP_TYPE_IS_NOT_NULL, pExpr1, NULL);
  pExpr1 = NULL;
  CHECK_PARSER_STATUS(pCxt);
  return createSingleWhenCase(pCxt, pEqual, pThen, pExpr2);
_err:
  nodesDestroyNode(pExpr1);
  nodesDestroyNode(pExpr2);
  nodesDestroyNode(pEqual);
  nodesDestroyNode(pThen);
  return NULL;
}

SNode* createNvl2Node(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2,
                      SNode* pExpr3) {
  SNode* pEqual = NULL;

  CHECK_PARSER_STATUS(pCxt);
  pEqual = createOperatorNode(pCxt, OP_TYPE_IS_NOT_NULL, pExpr1, NULL);
  pExpr1 = NULL;
  CHECK_PARSER_STATUS(pCxt);
  return createSingleWhenCase(pCxt, pEqual, pExpr2, pExpr3);
_err:
  nodesDestroyNode(pExpr1);
  nodesDestroyNode(pExpr2);
  nodesDestroyNode(pExpr3);
  nodesDestroyNode(pEqual);
  return NULL;
}

SNode* createCoalesceNode(SAstCreateContext* pCxt, SNodeList* pParamList) {
  SNode *pNotNullCond = NULL, *pWhenThenNode = NULL;
  SNode* pThen = NULL;
  SNodeList* pWhenThenList = NULL;

  CHECK_PARSER_STATUS(pCxt);
  SNode* pNode = NULL;
  FOREACH(pNode, pParamList) {
    pCxt->errCode = nodesCloneNode(pNode, &pThen);
    CHECK_PARSER_STATUS(pCxt);
    // createOperatorNode consumes pNode on every path, so hand it over.
    cell->pNode = NULL;
    pNotNullCond = createOperatorNode(pCxt, OP_TYPE_IS_NOT_NULL, pNode, NULL);
    CHECK_PARSER_STATUS(pCxt);
    pWhenThenNode = createWhenThenNode(pCxt, pNotNullCond, pThen);
    pNotNullCond = pThen = NULL;
    CHECK_PARSER_STATUS(pCxt);
    if (NULL == pWhenThenList) {
      pWhenThenList = createNodeList(pCxt, pWhenThenNode);
    } else {
      pWhenThenList = addNodeToList(pCxt, pWhenThenList, pWhenThenNode);
    }
    pWhenThenNode = NULL;
    CHECK_PARSER_STATUS(pCxt);
  }

  nodesDestroyList(pParamList);
  return createCaseWhenNode(pCxt, NULL, pWhenThenList, NULL);
_err:
  nodesDestroyNode(pNotNullCond);
  nodesDestroyNode(pThen);
  nodesDestroyNode(pWhenThenNode);
  nodesDestroyList(pWhenThenList);
  nodesDestroyList(pParamList);
  return NULL;
}

SNode* setProjectionAlias(SAstCreateContext* pCxt, SNode* pNode, SToken* pAlias) {
  CHECK_PARSER_STATUS(pCxt);
  trimEscape(pCxt, pAlias, false);
  SExprNode* pExpr = (SExprNode*)pNode;
  int32_t    len = TMIN(sizeof(pExpr->aliasName) - 1, pAlias->n);
  tstrncpy(pExpr->aliasName, pAlias->z, len + 1);
  tstrncpy(pExpr->userAlias, pAlias->z, len + 1);
  pExpr->asAlias = true;
  return pNode;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* addWhereClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pWhere) {
  CHECK_PARSER_STATUS(pCxt);
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    SSelectStmt* pSelect = (SSelectStmt*)pStmt;
    pSelect->pWhere = pWhere;
    pSelect->hasWhereCond = NULL != pWhere;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pWhere);
  return NULL;
}

SNode* addPartitionByClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pPartitionByList) {
  CHECK_PARSER_STATUS(pCxt);
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pPartitionByList = pPartitionByList;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyList(pPartitionByList);
  return NULL;
}

SNode* addWindowClauseClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pWindow) {
  CHECK_PARSER_STATUS(pCxt);
  parserDebug("FQ-ADDWIN: pStmt=%p stmtType=%d pWindow=%p winType=%d",
              pStmt, pStmt ? (int)nodeType(pStmt) : -1,
              pWindow, pWindow ? (int)nodeType(pWindow) : -1);
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pWindow = pWindow;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pWindow);
  return NULL;
}

SNode* addSqlWindowClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pWindowList) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pWindowList) {
    return pStmt;
  }
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pWindowList = pWindowList;
  } else {
    nodesDestroyList(pWindowList);
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyList(pWindowList);
  return NULL;
}

SNode* addGroupByClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pGroupByList) {
  CHECK_PARSER_STATUS(pCxt);
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pGroupByList = pGroupByList;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyList(pGroupByList);
  return NULL;
}

SNode* addHavingClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pHaving) {
  CHECK_PARSER_STATUS(pCxt);
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pHaving = pHaving;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pHaving);
  return NULL;
}

SNode* addOrderByClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pOrderByList) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pOrderByList) {
    return pStmt;
  }
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pOrderByList = pOrderByList;
  } else {
    ((SSetOperator*)pStmt)->pOrderByList = pOrderByList;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyList(pOrderByList);
  return NULL;
}

SNode* addSlimitClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pSlimit) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pSlimit) {
    return pStmt;
  }
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pSlimit = (SLimitNode*)pSlimit;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pSlimit);
  return NULL;
}

SNode* addLimitClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pLimit) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pLimit) {
    return pStmt;
  }
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pLimit = (SLimitNode*)pLimit;
  } else {
    ((SSetOperator*)pStmt)->pLimit = pLimit;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pLimit);
  return NULL;
}

SNode* addRangeClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pRange) {
  CHECK_PARSER_STATUS(pCxt);
  SSelectStmt* pSelect = (SSelectStmt*)pStmt;
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    if (pRange && nodeType(pRange) == QUERY_NODE_RANGE_AROUND) {
      pSelect->pRangeAround = pRange;
      SRangeAroundNode* pAround = (SRangeAroundNode*)pRange;
      TSWAP(pSelect->pRange, pAround->pRange);
    } else {
      pSelect->pRange = pRange;
    }
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pRange);
  return NULL;
}

SNode* addEveryClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pEvery) {
  CHECK_PARSER_STATUS(pCxt);
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->pEvery = pEvery;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pEvery);
  return NULL;
}

SNode* addFillClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pFill) {
  CHECK_PARSER_STATUS(pCxt);
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt) && NULL != pFill) {
    SFillNode* pFillClause = (SFillNode*)pFill;
    nodesDestroyNode(pFillClause->pWStartTs);
    pFillClause->pWStartTs = createPrimaryKeyCol(pCxt, NULL);
    CHECK_MAKE_NODE(pFillClause->pWStartTs);
    ((SSelectStmt*)pStmt)->pFill = (SNode*)pFillClause;
  }
  return pStmt;
_err:
  nodesDestroyNode(pStmt);
  nodesDestroyNode(pFill);
  return NULL;
}

SNode* createExternalWindowClause(SAstCreateContext* pCxt, SNode* pSubquery, SToken* pAlias, SNode* pFill) {
  SExternalWindowNode* pExtWin = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXTERNAL_WINDOW, (SNode**)&pExtWin);
  CHECK_MAKE_NODE(pExtWin);

  if (QUERY_NODE_SELECT_STMT == nodeType(pSubquery)) {
    ((SSelectStmt*)pSubquery)->subQType= E_SUB_QUERY_TABLE;
  } else if (QUERY_NODE_SET_OPERATOR == nodeType(pSubquery)) {
    ((SSetOperator*)pSubquery)->subQType= E_SUB_QUERY_TABLE;
  }

  pExtWin->pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(pExtWin->pCol);

  if (NULL != pFill) {
    SFillNode* pFillClause = (SFillNode*)pFill;
    nodesDestroyNode(pFillClause->pWStartTs);
    pFillClause->pWStartTs = createPrimaryKeyCol(pCxt, NULL);
    CHECK_MAKE_NODE(pFillClause->pWStartTs);
  }

  // Attach subquery and optional fill node
  pExtWin->pSubquery = pSubquery;
  pExtWin->pFill = pFill;

  // Set alias if provided; enforce length constraint (report error if too long)
  pExtWin->aliasName[0] = '\0';
  if (pAlias && pAlias->type != TK_NK_NIL) {
    trimEscape(pCxt, pAlias, false);
    if (pAlias->n >= TSDB_COL_NAME_LEN || pAlias->n == 0) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME, pAlias->z);
      goto _err;
    }
    int32_t len = pAlias->n;
    strncpy(pExtWin->aliasName, pAlias->z, len);
    pExtWin->aliasName[len] = '\0';
  }

  return (SNode*)pExtWin;
_err:
  if (pExtWin) {
    pExtWin->pSubquery = NULL;
    pExtWin->pFill = NULL;
    nodesDestroyNode((SNode*)pExtWin);
  }
  nodesDestroyNode(pSubquery);
  nodesDestroyNode(pFill);
  return NULL;
}

SNode* createSimpleExternalWindowClause(SAstCreateContext* pCxt) {
  SExternalWindowNode* pExtWin = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXTERNAL_WINDOW, (SNode**)&pExtWin);
  CHECK_MAKE_NODE(pExtWin);
  pExtWin->pSubquery = NULL;
  pExtWin->pFill = NULL;
  pExtWin->aliasName[0] = '\0';
  return (SNode*)pExtWin;
_err:
  nodesDestroyNode((SNode*)pExtWin);
  return NULL;
}

SNode* addJLimitClause(SAstCreateContext* pCxt, SNode* pJoin, SNode* pJLimit) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pJLimit) {
    return pJoin;
  }
  SJoinTableNode* pJoinNode = (SJoinTableNode*)pJoin;
  pJoinNode->pJLimit = pJLimit;

  return pJoin;
_err:
  nodesDestroyNode(pJoin);
  nodesDestroyNode(pJLimit);
  return NULL;
}

SNode* addWindowOffsetClause(SAstCreateContext* pCxt, SNode* pJoin, SNode* pWinOffset) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pWinOffset) {
    return pJoin;
  }
  SJoinTableNode* pJoinNode = (SJoinTableNode*)pJoin;
  pJoinNode->pWindowOffset = pWinOffset;

  return pJoin;
_err:
  nodesDestroyNode(pJoin);
  nodesDestroyNode(pWinOffset);
  return NULL;
}

SNode* addWindowTimeClause(SAstCreateContext* pCxt, SNode* pJoin,
                           SNodeList* pWindowTime) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pWindowTime) {
    return pJoin;
  }
  ((SJoinTableNode*)pJoin)->pWindowTime = pWindowTime;
  return pJoin;
_err:
  nodesDestroyNode(pJoin);
  nodesDestroyList(pWindowTime);
  return NULL;
}

SNode* createSelectStmt(SAstCreateContext* pCxt, bool isDistinct, SNodeList* pProjectionList, SNode* pTable,
                        SNodeList* pHint) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* select = NULL;
  pCxt->errCode = createSelectStmtImpl(isDistinct, pProjectionList, pTable, pHint, &select);
  CHECK_MAKE_NODE(select);
  return select;
_err:
  nodesDestroyList(pProjectionList);
  nodesDestroyNode(pTable);
  nodesDestroyList(pHint);
  return NULL;
}

SNode* setSelectStmtTagMode(SAstCreateContext* pCxt, SNode* pStmt, bool bSelectTags) {
  if (pStmt && QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    if (pCxt->pQueryCxt->biMode) {
      ((SSelectStmt*)pStmt)->tagScan = true;
    } else {
      ((SSelectStmt*)pStmt)->tagScan = bSelectTags;
    }
  }
  return pStmt;
}

SNode* setSelectStmtWindowMode(SAstCreateContext* pCxt, SNode* pStmt, EWindowMode windowMode) {
  if (pStmt && QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->windowMode = windowMode;
  }
  return pStmt;
}

static void setSubquery(SNode* pStmt) {
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    ((SSelectStmt*)pStmt)->isSubquery = true;
  }
}

SNode* createSetOperator(SAstCreateContext* pCxt, ESetOperatorType type, SNode* pLeft, SNode* pRight) {
  CHECK_PARSER_STATUS(pCxt);
  SSetOperator* setOp = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SET_OPERATOR, (SNode**)&setOp);
  CHECK_MAKE_NODE(setOp);
  setOp->opType = type;
  bool flatten = QUERY_NODE_SET_OPERATOR == nodeType(pLeft) &&
                 NULL == ((SSetOperator*)pLeft)->pOrigSubquerySql &&
                 NULL == ((SSetOperator*)pLeft)->pOrderByList &&
                 NULL == ((SSetOperator*)pLeft)->pLimit &&
                 ((SSetOperator*)pLeft)->opType == type;
  bool preserveTree = QUERY_NODE_SET_OPERATOR == nodeType(pLeft) && !flatten;
  if (flatten) {
    SSetOperator* pPrev = (SSetOperator*)pLeft;
    setOp->pOperands = pPrev->pOperands;
    pPrev->pOperands = NULL;
    if (setOp->pOperands == NULL) {
      pCxt->errCode = nodesListMakeStrictAppend(&setOp->pOperands, pPrev->pLeft);
      if (TSDB_CODE_SUCCESS != pCxt->errCode) goto _err;
      pPrev->pLeft = NULL;
      pCxt->errCode = nodesListStrictAppend(setOp->pOperands, pPrev->pRight);
      if (TSDB_CODE_SUCCESS != pCxt->errCode) goto _err;
      pPrev->pRight = NULL;
    }
    setSubquery(pRight);
    pCxt->errCode = nodesListStrictAppend(setOp->pOperands, pRight);
    if (TSDB_CODE_SUCCESS != pCxt->errCode) {
      pRight = NULL;
      goto _err;
    }
    pRight = NULL;
    nodesDestroyNode(pLeft);
  } else if (preserveTree) {
    setOp->pLeft = pLeft;
    setSubquery(setOp->pLeft);
    setOp->pRight = pRight;
    setSubquery(setOp->pRight);
    pLeft = NULL;
    pRight = NULL;
  } else {
    pCxt->errCode = nodesListMakeStrictAppend(&setOp->pOperands, pLeft);
    if (TSDB_CODE_SUCCESS != pCxt->errCode) goto _err;
    pLeft = NULL;
    setSubquery(nodesListGetNode(setOp->pOperands, 0));
    setSubquery(pRight);
    pCxt->errCode = nodesListStrictAppend(setOp->pOperands, pRight);
    if (TSDB_CODE_SUCCESS != pCxt->errCode) goto _err;
    pRight = NULL;
  }
  snprintf(setOp->stmtName, TSDB_TABLE_NAME_LEN, "%p", setOp);
  return (SNode*)setOp;
_err:
  nodesDestroyNode((SNode*)setOp);
  nodesDestroyNode(pLeft);
  nodesDestroyNode(pRight);
  return NULL;
}

static void updateWalOptionsDefault(SDatabaseOptions* pOptions) {
  if (!pOptions->walRetentionPeriodIsSet) {
    pOptions->walRetentionPeriod =
        pOptions->replica > 1 ? TSDB_REPS_DEF_DB_WAL_RET_PERIOD : TSDB_REP_DEF_DB_WAL_RET_PERIOD;
  }
  if (!pOptions->walRetentionSizeIsSet) {
    pOptions->walRetentionSize = pOptions->replica > 1 ? TSDB_REPS_DEF_DB_WAL_RET_SIZE : TSDB_REP_DEF_DB_WAL_RET_SIZE;
  }
  if (!pOptions->walRollPeriodIsSet) {
    pOptions->walRollPeriod =
        pOptions->replica > 1 ? TSDB_REPS_DEF_DB_WAL_ROLL_PERIOD : TSDB_REP_DEF_DB_WAL_ROLL_PERIOD;
  }
}

SNode* createDefaultDatabaseOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SDatabaseOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DATABASE_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->buffer = TSDB_DEFAULT_BUFFER_PER_VNODE;
  pOptions->cacheModel = TSDB_DEFAULT_CACHE_MODEL;
  pOptions->cacheLastSize = TSDB_DEFAULT_CACHE_SIZE;
  pOptions->cacheLastShardBits = -1;  // -1 means auto-calculate
  pOptions->compressionLevel = TSDB_DEFAULT_COMP_LEVEL;
  pOptions->daysPerFile = TSDB_DEFAULT_DAYS_PER_FILE;
  pOptions->fsyncPeriod = TSDB_DEFAULT_FSYNC_PERIOD;
  pOptions->maxRowsPerBlock = TSDB_DEFAULT_MAXROWS_FBLOCK;
  pOptions->minRowsPerBlock = TSDB_DEFAULT_MINROWS_FBLOCK;
  pOptions->keep[0] = TSDB_DEFAULT_KEEP;
  pOptions->keep[1] = TSDB_DEFAULT_KEEP;
  pOptions->keep[2] = TSDB_DEFAULT_KEEP;
  pOptions->pages = TSDB_DEFAULT_PAGES_PER_VNODE;
  pOptions->pagesize = TSDB_DEFAULT_PAGESIZE_PER_VNODE;
  pOptions->tsdbPageSize = TSDB_DEFAULT_TSDB_PAGESIZE;
  pOptions->precision = TSDB_DEFAULT_PRECISION;
  pOptions->replica = TSDB_DEFAULT_DB_REPLICA;
  pOptions->strict = TSDB_DEFAULT_DB_STRICT;
  pOptions->walLevel = TSDB_DEFAULT_WAL_LEVEL;
  pOptions->numOfVgroups = TSDB_DEFAULT_VN_PER_DB;
  pOptions->singleStable = TSDB_DEFAULT_DB_SINGLE_STABLE;
  pOptions->schemaless = TSDB_DEFAULT_DB_SCHEMALESS;
  updateWalOptionsDefault(pOptions);
  pOptions->walSegmentSize = TSDB_DEFAULT_DB_WAL_SEGMENT_SIZE;
  pOptions->sstTrigger = TSDB_DEFAULT_SST_TRIGGER;
  pOptions->tablePrefix = TSDB_DEFAULT_HASH_PREFIX;
  pOptions->tableSuffix = TSDB_DEFAULT_HASH_SUFFIX;
  pOptions->ssChunkSize = TSDB_DEFAULT_SS_CHUNK_SIZE;
  pOptions->ssKeepLocal = TSDB_DEFAULT_SS_KEEP_LOCAL;
  pOptions->ssCompact = TSDB_DEFAULT_SS_COMPACT;
  pOptions->withArbitrator = TSDB_DEFAULT_DB_WITH_ARBITRATOR;
  pOptions->encryptAlgorithm = TSDB_DEFAULT_ENCRYPT_ALGO;
  pOptions->dnodeListStr[0] = 0;
  pOptions->compactInterval = TSDB_DEFAULT_COMPACT_INTERVAL;
  pOptions->compactStartTime = TSDB_DEFAULT_COMPACT_START_TIME;
  pOptions->compactEndTime = TSDB_DEFAULT_COMPACT_END_TIME;
  pOptions->compactTimeOffset = TSDB_DEFAULT_COMPACT_TIME_OFFSET;
  pOptions->encryptAlgorithmStr[0] = 0;
  pOptions->isAudit = 0;
  pOptions->secureDelete = 0;
  pOptions->allowDrop = INT8_MIN;  // -1 means not set
  pOptions->securityLevel = -1;  // -1 means "not specified"
  return (SNode*)pOptions;
_err:
  return NULL;
}

SNode* createAlterDatabaseOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SDatabaseOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DATABASE_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->buffer = -1;
  pOptions->cacheModel = -1;
  pOptions->cacheLastSize = -1;
  pOptions->cacheLastShardBits = -2;  // -2 means not set, -1 means auto-calculate
  pOptions->compressionLevel = -1;
  pOptions->daysPerFile = -1;
  pOptions->fsyncPeriod = -1;
  pOptions->maxRowsPerBlock = -1;
  pOptions->minRowsPerBlock = -1;
  pOptions->keep[0] = -1;
  pOptions->keep[1] = -1;
  pOptions->keep[2] = -1;
  pOptions->pages = -1;
  pOptions->pagesize = -1;
  pOptions->tsdbPageSize = -1;
  pOptions->precision = -1;
  pOptions->replica = -1;
  pOptions->strict = -1;
  pOptions->walLevel = -1;
  pOptions->numOfVgroups = -1;
  pOptions->singleStable = -1;
  pOptions->schemaless = -1;
  pOptions->walRetentionPeriod = -2;  // -1 is a valid value
  pOptions->walRetentionSize = -2;    // -1 is a valid value
  pOptions->walRollPeriod = -1;
  pOptions->walSegmentSize = -1;
  pOptions->sstTrigger = -1;
  pOptions->tablePrefix = -1;
  pOptions->tableSuffix = -1;
  pOptions->ssChunkSize = -1;
  pOptions->ssKeepLocal = -1;
  pOptions->ssCompact = -1;
  pOptions->withArbitrator = -1;
  pOptions->encryptAlgorithm = TSDB_DEFAULT_ENCRYPT_ALGO;
  pOptions->dnodeListStr[0] = 0;
  pOptions->compactInterval = -1;
  pOptions->compactStartTime = -1;
  pOptions->compactEndTime = -1;
  pOptions->compactTimeOffset = -1;
  pOptions->encryptAlgorithmStr[0] = 0;
  pOptions->isAudit = -1;
  pOptions->allowDrop = -1;
  pOptions->secureDelete = -1;
  pOptions->securityLevel = -1;
  pOptions->parallel = 0;
  return (SNode*)pOptions;
_err:
  return NULL;
}

static SNode* setDatabaseOptionImpl(SAstCreateContext* pCxt, SNode* pOptions, EDatabaseOptionType type, void* pVal,
                                    bool alter) {
  CHECK_PARSER_STATUS(pCxt);
  SDatabaseOptions* pDbOptions = (SDatabaseOptions*)pOptions;
  switch (type) {
    case DB_OPTION_BUFFER:
      pDbOptions->buffer = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_CACHEMODEL:
      COPY_STRING_FORM_STR_TOKEN(pDbOptions->cacheModelStr, (SToken*)pVal);
      break;
    case DB_OPTION_CACHESIZE:
      pDbOptions->cacheLastSize = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_CACHESHARDBITS:
      pDbOptions->cacheLastShardBits = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_COMP:
      pDbOptions->compressionLevel = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_DAYS: {
      SToken* pToken = pVal;
      if (TK_NK_INTEGER == pToken->type) {
        pDbOptions->daysPerFile = taosStr2Int32(pToken->z, NULL, 10) * 1440;
      } else {
        pDbOptions->pDaysPerFile = (SValueNode*)createDurationValueNode(pCxt, pToken);
      }
      break;
    }
    case DB_OPTION_FSYNC:
      pDbOptions->fsyncPeriod = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_MAXROWS:
      pDbOptions->maxRowsPerBlock = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_MINROWS:
      pDbOptions->minRowsPerBlock = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_KEEP:
      pDbOptions->pKeep = pVal;
      break;
    case DB_OPTION_PAGES:
      pDbOptions->pages = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_PAGESIZE:
      pDbOptions->pagesize = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_TSDB_PAGESIZE:
      pDbOptions->tsdbPageSize = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_PRECISION:
      COPY_STRING_FORM_STR_TOKEN(pDbOptions->precisionStr, (SToken*)pVal);
      break;
    case DB_OPTION_REPLICA:
      pDbOptions->replica = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      pDbOptions->withArbitrator = (pDbOptions->replica == 2);
      if (!alter) {
        updateWalOptionsDefault(pDbOptions);
      }
      break;
    case DB_OPTION_PARALLEL:
      pDbOptions->parallel = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_STRICT:
      COPY_STRING_FORM_STR_TOKEN(pDbOptions->strictStr, (SToken*)pVal);
      break;
    case DB_OPTION_WAL:
      pDbOptions->walLevel = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_VGROUPS:
      pDbOptions->numOfVgroups = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_SINGLE_STABLE:
      pDbOptions->singleStable = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_RETENTIONS:
      pDbOptions->pRetentions = pVal;
      break;
    case DB_OPTION_WAL_RETENTION_PERIOD:
      pDbOptions->walRetentionPeriod = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      pDbOptions->walRetentionPeriodIsSet = true;
      break;
    case DB_OPTION_WAL_RETENTION_SIZE:
      pDbOptions->walRetentionSize = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      pDbOptions->walRetentionSizeIsSet = true;
      break;
    case DB_OPTION_WAL_ROLL_PERIOD:
      pDbOptions->walRollPeriod = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      pDbOptions->walRollPeriodIsSet = true;
      break;
    case DB_OPTION_WAL_SEGMENT_SIZE:
      pDbOptions->walSegmentSize = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_STT_TRIGGER:
      pDbOptions->sstTrigger = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_TABLE_PREFIX: {
      SValueNode* pNode = (SValueNode*)pVal;
      if (TSDB_DATA_TYPE_BIGINT == pNode->node.resType.type || TSDB_DATA_TYPE_UBIGINT == pNode->node.resType.type) {
        pDbOptions->tablePrefix = taosStr2Int32(pNode->literal, NULL, 10);
      } else {
        snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "invalid table_prefix data type");
        pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
      }
      nodesDestroyNode((SNode*)pNode);
      break;
    }
    case DB_OPTION_TABLE_SUFFIX: {
      SValueNode* pNode = (SValueNode*)pVal;
      if (TSDB_DATA_TYPE_BIGINT == pNode->node.resType.type || TSDB_DATA_TYPE_UBIGINT == pNode->node.resType.type) {
        pDbOptions->tableSuffix = taosStr2Int32(pNode->literal, NULL, 10);
      } else {
        snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "invalid table_suffix data type");
        pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
      }
      nodesDestroyNode((SNode*)pNode);
      break;
    }
    case DB_OPTION_SS_CHUNKPAGES:
      pDbOptions->ssChunkSize = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_SS_KEEPLOCAL: {
      SToken* pToken = pVal;
      if (TK_NK_INTEGER == pToken->type) {
        pDbOptions->ssKeepLocal = taosStr2Int32(pToken->z, NULL, 10) * 1440;
      } else {
        pDbOptions->ssKeepLocalStr = (SValueNode*)createDurationValueNode(pCxt, pToken);
      }
      break;
    }
    case DB_OPTION_SS_COMPACT:
      pDbOptions->ssCompact = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_KEEP_TIME_OFFSET:
      if (TK_NK_INTEGER == ((SToken*)pVal)->type) {
        pDbOptions->keepTimeOffset = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      } else {
        pDbOptions->pKeepTimeOffsetNode = (SValueNode*)createDurationValueNode(pCxt, (SToken*)pVal);
      }
      break;
    case DB_OPTION_ENCRYPT_ALGORITHM:
      COPY_STRING_FORM_STR_TOKEN(pDbOptions->encryptAlgorithmStr, (SToken*)pVal);
      if (strlen(pDbOptions->encryptAlgorithmStr) == 0) pDbOptions->encryptAlgorithm = -1;
      break;
    case DB_OPTION_DNODES:
      if (((SToken*)pVal)->n >= TSDB_DNODE_LIST_LEN) {
        snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "the dnode list is too long (should less than %d)",
                 TSDB_DNODE_LIST_LEN);
        pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
      } else {
        COPY_STRING_FORM_STR_TOKEN(pDbOptions->dnodeListStr, (SToken*)pVal);
      }
      break;
    case DB_OPTION_COMPACT_INTERVAL:
      if (TK_NK_INTEGER == ((SToken*)pVal)->type) {
        pDbOptions->compactInterval = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      } else {
        pDbOptions->pCompactIntervalNode = (SValueNode*)createDurationValueNode(pCxt, (SToken*)pVal);
      }
      break;
    case DB_OPTION_COMPACT_TIME_RANGE:
      pDbOptions->pCompactTimeRangeList = pVal;
      break;
    case DB_OPTION_COMPACT_TIME_OFFSET:
      if (TK_NK_INTEGER == ((SToken*)pVal)->type) {
        pDbOptions->compactTimeOffset = taosStr2Int32(((SToken*)pVal)->z, NULL, 10);
      } else {
        pDbOptions->pCompactTimeOffsetNode = (SValueNode*)createDurationValueNode(pCxt, (SToken*)pVal);
      }
      break;
    case DB_OPTION_IS_AUDIT:
      pDbOptions->isAudit = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_ALLOW_DROP:
      pDbOptions->allowDrop = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      if(pDbOptions->allowDrop != 0 && pDbOptions->allowDrop != 1) {
        snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "Invalid value for allow_drop, should be 0 or 1");
        pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
      }
      break;
    case DB_OPTION_SECURITY_LEVEL:
      pDbOptions->securityLevel = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      break;
    case DB_OPTION_SECURE_DELETE:
      pDbOptions->secureDelete = taosStr2Int8(((SToken*)pVal)->z, NULL, 10);
      break;
    default:
      break;
  }
  return pOptions;
_err:
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* setDatabaseOption(SAstCreateContext* pCxt, SNode* pOptions, EDatabaseOptionType type, void* pVal) {
  return setDatabaseOptionImpl(pCxt, pOptions, type, pVal, false);
}

SNode* setAlterDatabaseOption(SAstCreateContext* pCxt, SNode* pOptions, SAlterOption* pAlterOption) {
  CHECK_PARSER_STATUS(pCxt);
  switch (pAlterOption->type) {
    case DB_OPTION_KEEP:
    case DB_OPTION_RETENTIONS:
    case DB_OPTION_COMPACT_TIME_RANGE:
      return setDatabaseOptionImpl(pCxt, pOptions, pAlterOption->type, pAlterOption->pList, true);
    default:
      break;
  }
  return setDatabaseOptionImpl(pCxt, pOptions, pAlterOption->type, &pAlterOption->val, true);
_err:
  nodesDestroyNode(pOptions);
  nodesDestroyList(pAlterOption->pList);
  return NULL;
}

SNode* createCreateDatabaseStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pDbName, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SCreateDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->ignoreExists = ignoreExists;
  pStmt->pOptions = (SDatabaseOptions*)pOptions;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createDropDatabaseStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pDbName, bool force) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SDropDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->ignoreNotExists = ignoreNotExists;
  pStmt->force = force;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createAlterDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SAlterDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->pOptions = (SDatabaseOptions*)pOptions;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createFlushDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SFlushDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FLUSH_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createTrimDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName, int32_t maxSpeed) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  STrimDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRIM_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->maxSpeed = maxSpeed;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createRebuildLastCacheStmt(SAstCreateContext* pCxt, SToken* pDbName, int8_t source) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SRebuildLastCacheStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REBUILD_LAST_CACHE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->source = source;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createTrimDbWalStmt(SAstCreateContext* pCxt, SToken* pDbName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  STrimDbWalStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TRIM_DATABASE_WAL_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createSsMigrateDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SSsMigrateDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SSMIGRATE_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCompactStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pStart, SNode* pEnd, bool metaOnly,
                         bool force) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SCompactDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COMPACT_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->pStart = pStart;
  pStmt->pEnd = pEnd;
  pStmt->metaOnly = metaOnly;
  pStmt->force = force;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  return NULL;
}

SNode* createCreateMountStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pMountName, SToken* pDnodeId,
                             SToken* pMountPath) {
#ifdef USE_MOUNT
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pMountName, false));
  CHECK_NAME(checkMountPath(pCxt, pMountPath));
  SCreateMountStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_MOUNT_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->mountName, pMountName);
  COPY_STRING_FORM_STR_TOKEN(pStmt->mountPath, pMountPath);
  pStmt->ignoreExists = ignoreExists;
  if (TK_NK_INTEGER == pDnodeId->type) {
    pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);
  } else {
    goto _err;
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
#else
  pCxt->errCode = TSDB_CODE_OPS_NOT_SUPPORT;
  return NULL;
#endif
}

SNode* createDropMountStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pMountName) {
#ifdef USE_MOUNT
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pMountName, false));
  SDropMountStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_MOUNT_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->mountName, pMountName);
  pStmt->ignoreNotExists = ignoreNotExists;
  return (SNode*)pStmt;
_err:
  return NULL;
#else
  pCxt->errCode = TSDB_CODE_OPS_NOT_SUPPORT;
  return NULL;
#endif
}

SNode* createCompactVgroupsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNodeList* vgidList, SNode* pStart,
                                SNode* pEnd, bool metaOnly, bool force) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pDbName) {
    snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "database not specified");
    pCxt->errCode = TSDB_CODE_PAR_DB_NOT_SPECIFIED;
    CHECK_PARSER_STATUS(pCxt);
  }
  SCompactVgroupsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COMPACT_VGROUPS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pDbName = pDbName;
  pStmt->vgidList = vgidList;
  pStmt->pStart = pStart;
  pStmt->pEnd = pEnd;
  pStmt->metaOnly = metaOnly;
  pStmt->force = force;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pDbName);
  nodesDestroyList(vgidList);
  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  return NULL;
}

SNode* createBackupStmt(SAstCreateContext* pCxt, bool isFull, SToken* pDnodeId, SToken* pBackupRoot,
                        SToken* pBackupChainId, SToken* pDbName, SToken* pPassword, int32_t parallel) {
  SCreateBackupStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  // parallel_opt defaults to 0; for backup, 0 means the statement default of
  // 1 (fully serial). Negative values are rejected.
  if (parallel < 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_SMALL);
    goto _err;
  }
  if (parallel == 0) {
    parallel = 1;
  }
  if (NULL != pDbName) {
    CHECK_NAME(checkDbName(pCxt, pDbName, false));
  }
  if (pPassword != NULL && pPassword->z != NULL && pPassword->n <= 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_PASSWD_TOO_SHORT_OR_EMPTY);
    goto _err;
  }
  if (pPassword != NULL && pPassword->z != NULL && pPassword->n >= sizeof(pStmt->password) + 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG);
    goto _err;
  }
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_BACKUP_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->isFull = isFull;
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);
  COPY_STRING_FORM_STR_TOKEN(pStmt->backupRoot, pBackupRoot);
  // Optional target backup chain id (only meaningful for incremental backup;
  // 0 means "use the latest chain"). Reserved until incremental is implemented.
  if (NULL != pBackupChainId) {
    pStmt->backupChainId = taosStr2Int64(pBackupChainId->z, NULL, 10);
  }
  if (NULL != pDbName) {
    COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  }
  if (pPassword != NULL && pPassword->z != NULL) {
    COPY_STRING_FORM_STR_TOKEN(pStmt->password, pPassword);
  }
  pStmt->parallel = parallel;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDefaultTableOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  STableOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TABLE_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->maxDelay1 = -1;
  pOptions->maxDelay2 = -1;
  pOptions->watermark1 = TSDB_DEFAULT_ROLLUP_WATERMARK;
  pOptions->watermark2 = TSDB_DEFAULT_ROLLUP_WATERMARK;
  pOptions->ttl = TSDB_DEFAULT_TABLE_TTL;
  pOptions->keep = -1;
  pOptions->virtualStb = false;
  pOptions->commentNull = true;  // mark null
  pOptions->secureDelete = 0;
  pOptions->securityLevel = -1;
  return (SNode*)pOptions;
_err:
  return NULL;
}

SNode* createAlterTableOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  STableOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TABLE_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->ttl = -1;
  pOptions->commentNull = true;  // mark null
  pOptions->keep = -1;
  pOptions->secureDelete = -1;
  pOptions->securityLevel = -1;
  pOptions->recordRecvTime = -1;  // not specified in this ALTER
  return (SNode*)pOptions;
_err:
  return NULL;
}

SNode* setTableOption(SAstCreateContext* pCxt, SNode* pOptions, ETableOptionType type, void* pVal) {
  CHECK_PARSER_STATUS(pCxt);
  switch (type) {
    case TABLE_OPTION_COMMENT:
      if (checkComment(pCxt, (SToken*)pVal, true)) {
        ((STableOptions*)pOptions)->commentNull = false;
        COPY_STRING_FORM_STR_TOKEN(((STableOptions*)pOptions)->comment, (SToken*)pVal);
      }
      break;
    case TABLE_OPTION_MAXDELAY:
      ((STableOptions*)pOptions)->pMaxDelay = pVal;
      break;
    case TABLE_OPTION_WATERMARK:
      ((STableOptions*)pOptions)->pWatermark = pVal;
      break;
    case TABLE_OPTION_ROLLUP:
      ((STableOptions*)pOptions)->pRollupFuncs = pVal;
      break;
    case TABLE_OPTION_TTL: {
      int64_t ttl = taosStr2Int64(((SToken*)pVal)->z, NULL, 10);
      if (ttl > INT32_MAX) {
        pCxt->errCode = TSDB_CODE_TSC_VALUE_OUT_OF_RANGE;
      } else {
        // ttl can not be smaller than 0, because there is a limitation in sql.y (TTL NK_INTEGER)
        ((STableOptions*)pOptions)->ttl = ttl;
      }
      break;
    }
    case TABLE_OPTION_SMA:
      ((STableOptions*)pOptions)->pSma = pVal;
      break;
    case TABLE_OPTION_DELETE_MARK:
      ((STableOptions*)pOptions)->pDeleteMark = pVal;
      break;
    case TABLE_OPTION_KEEP:
      if (TK_NK_INTEGER == ((SToken*)pVal)->type) {
        ((STableOptions*)pOptions)->keep = taosStr2Int32(((SToken*)pVal)->z, NULL, 10) * 1440;
      } else {
        ((STableOptions*)pOptions)->pKeepNode = (SValueNode*)createDurationValueNode(pCxt, (SToken*)pVal);
      }
      break;
    case TABLE_OPTION_VIRTUAL: {
      int64_t virtualStb = taosStr2Int64(((SToken*)pVal)->z, NULL, 10);
      if (virtualStb != 0 && virtualStb != 1) {
        pCxt->errCode = TSDB_CODE_TSC_VALUE_OUT_OF_RANGE;
      } else {
        ((STableOptions*)pOptions)->virtualStb = virtualStb;
      }
      break;
    }
    case TABLE_OPTION_SECURE_DELETE: {
      int64_t secureDelete = taosStr2Int64(((SToken*)pVal)->z, NULL, 10);
      if (secureDelete != 0 && secureDelete != 1) {
        pCxt->errCode = TSDB_CODE_TSC_VALUE_OUT_OF_RANGE;
      } else {
        ((STableOptions*)pOptions)->secureDelete = (int8_t)secureDelete;
      }
      break;
    }
    case TABLE_OPTION_RECORD_RECV_TIME: {
      // only 0 (off) and 1 (on) are accepted
      int64_t recordRecvTime = taosStr2Int64(((SToken*)pVal)->z, NULL, 10);
      if (recordRecvTime != RECV_TIME_OFF && recordRecvTime != RECV_TIME_ON) {
        pCxt->errCode = TSDB_CODE_PAR_INVALID_OPTION_VALUE;
      } else {
        ((STableOptions*)pOptions)->recordRecvTime = (int8_t)recordRecvTime;
      }
      break;
    }
    case TABLE_OPTION_SECURITY_LEVEL: {
      int64_t securityLevel = taosStr2Int64(((SToken*)pVal)->z, NULL, 10);
      if (securityLevel < TSDB_MIN_SECURITY_LEVEL || securityLevel > TSDB_MAX_SECURITY_LEVEL) {
        pCxt->errCode = TSDB_CODE_TSC_VALUE_OUT_OF_RANGE;
      } else {
        ((STableOptions*)pOptions)->securityLevel = securityLevel;
      }
      break;
    }
    default:
      break;
  }
  return pOptions;
_err:
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createDefaultColumnOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SColumnOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->commentNull = true;
  pOptions->bPrimaryKey = false;
  pOptions->hasRef = false;
  return (SNode*)pOptions;
_err:
  return NULL;
}

EColumnOptionType getColumnOptionType(const char* optionType) {
  if (0 == strcasecmp(optionType, "ENCODE")) {
    return COLUMN_OPTION_ENCODE;
  } else if (0 == strcasecmp(optionType, "COMPRESS")) {
    return COLUMN_OPTION_COMPRESS;
  } else if (0 == strcasecmp(optionType, "LEVEL")) {
    return COLUMN_OPTION_LEVEL;
  }
  return 0;
}

SNode* setColumnReference(SAstCreateContext* pCxt, SNode* pOptions, SNode* pRef) {
  CHECK_PARSER_STATUS(pCxt);

  SColumnOptions* pColOptions = (SColumnOptions*)pOptions;
  SColumnRefNode* pColRef = (SColumnRefNode*)pRef;
  pColOptions->hasRef = true;
  pColOptions->refType = pColRef->refType;
  pColOptions->refPathParts = pColRef->refPathParts;
  tstrncpy(pColOptions->refSourceName, pColRef->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
  tstrncpy(pColOptions->refSchema, pColRef->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
  tstrncpy(pColOptions->refDb, pColRef->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(pColOptions->refTable, pColRef->refTableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pColOptions->refColumn, pColRef->refColName, TSDB_COL_NAME_LEN);
  pColOptions->pFilterCond = pColRef->pFilterCond;
  pColRef->pFilterCond = NULL;
  nodesDestroyNode(pRef);
  return pOptions;
_err:
  nodesDestroyNode(pOptions);
  nodesDestroyNode(pRef);
  return NULL;
}

SNode* setColumnOptionsPK(SAstCreateContext* pCxt, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
  ((SColumnOptions*)pOptions)->bPrimaryKey = true;
  return pOptions;
_err:
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* setColumnOptions(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pVal1, void* pVal2) {
  CHECK_PARSER_STATUS(pCxt);
  char optionType[TSDB_CL_OPTION_LEN];

  memset(optionType, 0, TSDB_CL_OPTION_LEN);
  tstrncpy(optionType, pVal1->z, pVal1->n < TSDB_CL_OPTION_LEN ? pVal1->n + 1 : TSDB_CL_OPTION_LEN);

  if (0 == strlen(optionType)) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return pOptions;
  }
  EColumnOptionType type = getColumnOptionType(optionType);
  switch (type) {
    case COLUMN_OPTION_ENCODE:
      memset(((SColumnOptions*)pOptions)->encode, 0, TSDB_CL_COMPRESS_OPTION_LEN);
      COPY_STRING_FORM_STR_TOKEN(((SColumnOptions*)pOptions)->encode, (SToken*)pVal2);
      if (0 == strlen(((SColumnOptions*)pOptions)->encode)) {
        pCxt->errCode = TSDB_CODE_TSC_ENCODE_PARAM_ERROR;
      }
      break;
    case COLUMN_OPTION_COMPRESS:
      memset(((SColumnOptions*)pOptions)->compress, 0, TSDB_CL_COMPRESS_OPTION_LEN);
      COPY_STRING_FORM_STR_TOKEN(((SColumnOptions*)pOptions)->compress, (SToken*)pVal2);
      if (0 == strlen(((SColumnOptions*)pOptions)->compress)) {
        pCxt->errCode = TSDB_CODE_TSC_COMPRESS_PARAM_ERROR;
      }
      break;
    case COLUMN_OPTION_LEVEL:
      memset(((SColumnOptions*)pOptions)->compressLevel, 0, TSDB_CL_COMPRESS_OPTION_LEN);
      COPY_STRING_FORM_STR_TOKEN(((SColumnOptions*)pOptions)->compressLevel, (SToken*)pVal2);
      if (0 == strlen(((SColumnOptions*)pOptions)->compressLevel)) {
        pCxt->errCode = TSDB_CODE_TSC_COMPRESS_LEVEL_ERROR;
      }
      break;
    default:
      pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
      break;
  }
  return pOptions;
_err:
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createColumnRefNodeByNode(SAstCreateContext* pCxt, SToken* pColName, SNode* pRef) {
  SColumnRefNode* pCol = NULL;
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));

  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_REF, (SNode**)&pCol);
  CHECK_MAKE_NODE(pCol);
  if (pColName) {
    COPY_STRING_FORM_ID_TOKEN(pCol->colName, pColName);
  }
  pCol->refPathParts = ((SColumnRefNode*)pRef)->refPathParts;
  pCol->refType = ((SColumnRefNode*)pRef)->refType;
  tstrncpy(pCol->refDbName, ((SColumnRefNode*)pRef)->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(pCol->refTableName, ((SColumnRefNode*)pRef)->refTableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->refColName, ((SColumnRefNode*)pRef)->refColName, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->refSourceName, ((SColumnRefNode*)pRef)->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
  tstrncpy(pCol->refSchemaName, ((SColumnRefNode*)pRef)->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
  pCol->pFilterCond = ((SColumnRefNode*)pRef)->pFilterCond;
  ((SColumnRefNode*)pRef)->pFilterCond = NULL;
  nodesDestroyNode(pRef);
  return (SNode*)pCol;
_err:
  nodesDestroyNode(pRef);
  nodesDestroyNode((SNode*)pCol);
  return NULL;
}

// Own (extension) column of a virtual child table declared in a CREATE VTABLE ... USING list.
// `name TYPE [FROM db.tb.col]`: the grammar parses the typed form as a column_def (the binding
// rides in column_options), and the vchild statement converts it into the typed SColumnRefNode
// shape its translator works with. The binding is optional - a bare `name TYPE` declares an own
// column with no reference, the same state ALTER VTABLE ... SET NULL produces - so SHOW CREATE
// output stays replayable for unbound own columns.
static SNode* columnDefToTypedColumnRef(SAstCreateContext* pCxt, SColumnDefNode* pDef) {
  SColumnRefNode* pCol = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_REF, (SNode**)&pCol);
  CHECK_MAKE_NODE(pCol);
  tstrncpy(pCol->colName, pDef->colName, TSDB_COL_NAME_LEN);
  pCol->hasDataType = true;
  pCol->dataType = pDef->dataType;
  // pDef->pTagVal (inline `TAGS(name TYPE = value)` tag values, set by
  // createColumnDefNodeWithTagVal) is never populated here: the = value form only exists in
  // the vtag_def rules of the USING tag list, and vtag_def is not part of vtable_col, so a
  // column_def from a CREATE VTABLE column list always carries pTagVal == NULL.
  SColumnOptions* pOpts = (SColumnOptions*)pDef->pOptions;
  // PRIMARY KEY is a normal-table column option; an own column of a virtual child table has
  // no key semantics. The grammar can produce the combination, so reject it explicitly
  // instead of silently ignoring the flag.
  if (NULL != pOpts && pOpts->bPrimaryKey) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMN,
                                            "column %s cannot be a primary key in a virtual child table",
                                            pDef->colName);
    goto _err;
  }
  if (NULL != pOpts && pOpts->hasRef) {
    pCol->refPathParts = pOpts->refPathParts;
    pCol->refType = pOpts->refType;
    tstrncpy(pCol->refSourceName, pOpts->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
    tstrncpy(pCol->refSchemaName, pOpts->refSchema, TSDB_EXT_SOURCE_SCHEMA_LEN);
    tstrncpy(pCol->refDbName, pOpts->refDb, TSDB_DB_NAME_LEN);
    tstrncpy(pCol->refTableName, pOpts->refTable, TSDB_TABLE_NAME_LEN);
    tstrncpy(pCol->refColName, pOpts->refColumn, TSDB_COL_NAME_LEN);
    // ownership of both condition nodes moves to the ref node: the old def node is
    // destroyed by the caller right after, with the moved-out pointers already NULL
    pCol->pTagCond = pOpts->pTagCond;
    pOpts->pTagCond = NULL;
    pCol->pFilterCond = pOpts->pFilterCond;
    pOpts->pFilterCond = NULL;
  }
  return (SNode*)pCol;
_err:
  return NULL;
}

// A CREATE VTABLE ... USING column list carries typed column_defs (own columns, binding
// optional) next to untyped refs (cascaded columns). Replace the column_defs in place so the
// statement's pSpecificColRefs stays a homogeneous SColumnRefNode list; the original def node
// is released only after the cell points at its replacement.
static void convertColDefsToTypedRefs(SAstCreateContext* pCxt, SNodeList* pCols) {
  if (NULL == pCols) {
    return;
  }
  SListCell* pCell = pCols->pHead;
  while (NULL != pCell) {
    if (QUERY_NODE_COLUMN_DEF == nodeType(pCell->pNode)) {
      SNode* pOld = pCell->pNode;
      pCell->pNode = columnDefToTypedColumnRef(pCxt, (SColumnDefNode*)pOld);
      if (NULL == pCell->pNode) {
        // restore the cell and stop: the error code is set, and converting the remaining
        // entries would only churn allocations on a path that is about to fail anyway
        pCell->pNode = pOld;
        return;
      }
      nodesDestroyNode(pOld);
    }
    pCell = pCell->pNext;
  }
}

// Create a SColumnRefNode from db.table.col triplet tokens (for positional tag refs in vtags_literal)
SNode* createColumnRefNodeFromTriplet(SAstCreateContext* pCxt, SToken* pDb, SToken* pTable, SToken* pCol) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDb, true));
  CHECK_NAME(checkTableName(pCxt, pTable));
  CHECK_NAME(checkColumnName(pCxt, pCol));

  SColumnRefNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_REF, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  COPY_STRING_FORM_ID_TOKEN(pNode->refDbName, pDb);
  COPY_STRING_FORM_ID_TOKEN(pNode->refTableName, pTable);
  COPY_STRING_FORM_ID_TOKEN(pNode->refColName, pCol);
  return (SNode*)pNode;
_err:
  return NULL;
}

// Create a SColumnRefNode from table.col pair tokens (for positional tag refs in vtags_literal)
SNode* createColumnRefNodeFromPair(SAstCreateContext* pCxt, SToken* pTable, SToken* pCol) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTableName(pCxt, pTable));
  CHECK_NAME(checkColumnName(pCxt, pCol));

  SColumnRefNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_REF, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  if (pCxt->pQueryCxt->db) {
    snprintf(pNode->refDbName, TSDB_DB_NAME_LEN, "%s", pCxt->pQueryCxt->db);
  } else {
    pNode->refDbName[0] = '\0';
  }
  COPY_STRING_FORM_ID_TOKEN(pNode->refTableName, pTable);
  COPY_STRING_FORM_ID_TOKEN(pNode->refColName, pCol);
  return (SNode*)pNode;
_err:
  return NULL;
}

STokenTriplet* createTokenTriplet(SAstCreateContext* pCxt, SToken pName) {
  CHECK_PARSER_STATUS(pCxt);

  STokenTriplet* pTokenTri = taosMemoryMalloc(sizeof(STokenTriplet));
  CHECK_OUT_OF_MEM(pTokenTri);
  pTokenTri->name[0] = pName;
  pTokenTri->numOfName = 1;

  return pTokenTri;
_err:
  return NULL;
}

STokenTriplet* setColumnName(SAstCreateContext* pCxt, STokenTriplet* pTokenTri, SToken pName) {
  CHECK_PARSER_STATUS(pCxt);

  if (pTokenTri->numOfName >= 5) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }

  pTokenTri->name[pTokenTri->numOfName] = pName;
  pTokenTri->numOfName++;
  return pTokenTri;
_err:
  taosMemoryFree(pTokenTri);
  return NULL;
}

SNode* createColumnRefNodeByName(SAstCreateContext* pCxt, STokenTriplet* pTokenTri, SNode* pFilterCond) {
  SColumnRefNode* pCol = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_REF, (SNode**)&pCol);
  CHECK_MAKE_NODE(pCol);
  pCol->refPathParts = pTokenTri->numOfName;
  pCol->pFilterCond = pFilterCond;
  pFilterCond = NULL;

  switch (pTokenTri->numOfName) {
    case 2: {
      CHECK_NAME(checkTableName(pCxt, &pTokenTri->name[0]));
      CHECK_NAME(checkColumnName(pCxt, &pTokenTri->name[1]));
      if (pCxt->pQueryCxt->db) {
        snprintf(pCol->refDbName, TSDB_DB_NAME_LEN, "%s", pCxt->pQueryCxt->db);
      } else {
        pCol->refDbName[0] = '\0';
      }
      COPY_STRING_FORM_ID_TOKEN(pCol->refTableName, &pTokenTri->name[0]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refColName, &pTokenTri->name[1]);
      break;
    }
    case 3: {
      CHECK_NAME(checkDbName(pCxt, &pTokenTri->name[0], true));
      CHECK_NAME(checkTableName(pCxt, &pTokenTri->name[1]));
      CHECK_NAME(checkColumnName(pCxt, &pTokenTri->name[2]));
      COPY_STRING_FORM_ID_TOKEN(pCol->refDbName, &pTokenTri->name[0]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refTableName, &pTokenTri->name[1]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refColName, &pTokenTri->name[2]);
      break;
    }
    case 4: {
      // 4-part external source reference: source.<mid>.table.column
      // The middle segment is interpreted at translate time per source type:
      // database for MySQL/InfluxDB, schema for SQL Server (DS 5.3.3).
      pCol->refType = 1;
      trimEscape(pCxt, &pTokenTri->name[0], true);
      COPY_STRING_FORM_ID_TOKEN(pCol->refSourceName, &pTokenTri->name[0]);
      CHECK_NAME(checkDbName(pCxt, &pTokenTri->name[1], true));
      CHECK_NAME(checkTableName(pCxt, &pTokenTri->name[2]));
      CHECK_NAME(checkColumnName(pCxt, &pTokenTri->name[3]));
      COPY_STRING_FORM_ID_TOKEN(pCol->refDbName, &pTokenTri->name[1]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refTableName, &pTokenTri->name[2]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refColName, &pTokenTri->name[3]);
      break;
    }
    case 5: {
      // 5-part external source reference: source.database.schema.table.column
      pCol->refType = 1;
      trimEscape(pCxt, &pTokenTri->name[0], true);
      COPY_STRING_FORM_ID_TOKEN(pCol->refSourceName, &pTokenTri->name[0]);
      CHECK_NAME(checkDbName(pCxt, &pTokenTri->name[1], true));
      CHECK_NAME(checkDbName(pCxt, &pTokenTri->name[2], true));
      CHECK_NAME(checkTableName(pCxt, &pTokenTri->name[3]));
      CHECK_NAME(checkColumnName(pCxt, &pTokenTri->name[4]));
      COPY_STRING_FORM_ID_TOKEN(pCol->refDbName, &pTokenTri->name[1]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refSchemaName, &pTokenTri->name[2]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refTableName, &pTokenTri->name[3]);
      COPY_STRING_FORM_ID_TOKEN(pCol->refColName, &pTokenTri->name[4]);
      break;
    }
    default: {
      pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
      goto _err;
    }
  }

  taosMemFree(pTokenTri);
  return (SNode*)pCol;
_err:
  taosMemFree(pTokenTri);
  nodesDestroyNode((SNode*)pCol);
  nodesDestroyNode(pFilterCond);
  return NULL;
}

SNode* createSeriesTagOperatorNode(SAstCreateContext* pCxt, const SToken* pTagName, const SToken* pTagValue) {
  SValueNode* pVal = NULL;
  SColumnNode* pCol = NULL;
  CHECK_PARSER_STATUS(pCxt);

  // Build SColumnNode for left operand (tag name)
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  CHECK_MAKE_NODE(pCol);
  COPY_STRING_FORM_ID_TOKEN(pCol->colName, pTagName);

  // Build SValueNode for right operand (tag value)
  pCxt->errCode = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal);
  CHECK_MAKE_NODE(pVal);
  // Strip surrounding quotes from string literal
  if (pTagValue->n >= 2 && (pTagValue->z[0] == '\'' || pTagValue->z[0] == '"')) {
    int32_t len = pTagValue->n - 2;
    pVal->literal = taosStrndup(pTagValue->z + 1, len);
  } else {
    pVal->literal = taosStrndup(pTagValue->z, pTagValue->n);
  }
  pVal->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
  pVal->node.resType.bytes = strlen(pVal->literal);

  // Build SOperatorNode(OP_TYPE_EQUAL)
  SOperatorNode* pOp = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp);
  CHECK_MAKE_NODE(pOp);
  pOp->opType = OP_TYPE_EQUAL;
  pOp->pLeft = (SNode*)pCol;
  pOp->pRight = (SNode*)pVal;
  return (SNode*)pOp;
_err:
  nodesDestroyNode((SNode*)pCol);
  nodesDestroyNode((SNode*)pCol);
  return NULL;
}

// Build or extend a SLogicConditionNode(AND) from series tag operator nodes.
// pList==NULL: create new LogicConditionNode with pOperator as first child.
// pList!=NULL: append pOperator to existing LogicConditionNode.
SNode* createSeriesTagListNode(SAstCreateContext* pCxt, SNode* pList, SNode* pOperator) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pList) {
    SLogicConditionNode* pLogic = NULL;
    pCxt->errCode = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogic);
    CHECK_MAKE_NODE(pLogic);
    pLogic->condType = LOGIC_COND_TYPE_AND;
    pCxt->errCode = nodesListMakeAppend(&pLogic->pParameterList, pOperator);
    if (TSDB_CODE_SUCCESS != pCxt->errCode) {
      nodesDestroyNode((SNode*)pLogic);
      goto _err;
    }
    return (SNode*)pLogic;
  } else {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pList;
    pCxt->errCode = nodesListAppend(pLogic->pParameterList, pOperator);
    if (TSDB_CODE_SUCCESS != pCxt->errCode) goto _err;
    return pList;
  }
_err:
  nodesDestroyNode(pOperator);
  return pList;
}

SNode* createReferenceDeclNode(SAstCreateContext* pCxt, const SToken* pAlias,
                               STokenTriplet* pTarget, const SToken* pTimeColumn) {
  SReferenceDeclNode* pDecl = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REFERENCE_DECL, (SNode**)&pDecl);
  CHECK_MAKE_NODE(pDecl);
  if (pTarget->numOfName < 2 || pTarget->numOfName > 4) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }
  SToken alias = *pAlias;
  SToken timeColumn = *pTimeColumn;
  CHECK_NAME(checkColumnName(pCxt, &alias));
  CHECK_NAME(checkColumnName(pCxt, &timeColumn));
  trimEscape(pCxt, &pTarget->name[0], true);
  if (pTarget->name[0].n == 0 || pTarget->name[0].n >= sizeof(pDecl->entry.sourceName)) {
    pCxt->errCode = TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME;
    goto _err;
  }
  CHECK_NAME(checkTableName(pCxt, &pTarget->name[pTarget->numOfName - 1]));
  if (pTarget->numOfName >= 3) CHECK_NAME(checkDbName(pCxt, &pTarget->name[1], true));
  if (pTarget->numOfName == 4) CHECK_NAME(checkDbName(pCxt, &pTarget->name[2], true));
  COPY_STRING_FORM_ID_TOKEN(pDecl->entry.alias, &alias);
  COPY_STRING_FORM_ID_TOKEN(pDecl->entry.sourceName, &pTarget->name[0]);
  COPY_STRING_FORM_ID_TOKEN(pDecl->entry.objectName, &pTarget->name[pTarget->numOfName - 1]);
  if (pTarget->numOfName >= 3) {
    COPY_STRING_FORM_ID_TOKEN(pDecl->entry.dbName, &pTarget->name[1]);
  }
  if (pTarget->numOfName == 4) {
    COPY_STRING_FORM_ID_TOKEN(pDecl->entry.schemaName, &pTarget->name[2]);
  }
  COPY_STRING_FORM_ID_TOKEN(pDecl->entry.timeColumn, &timeColumn);
  taosMemFree(pTarget);
  return (SNode*)pDecl;
_err:
  taosMemFree(pTarget);
  nodesDestroyNode((SNode*)pDecl);
  return NULL;
}

SNode* createSeriesDeclNode(SAstCreateContext* pCxt, const SToken* pAlias,
                            STokenTriplet* pTarget, SNode* pTagCond) {
  SSeriesDeclNode* pDecl = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SERIES_DECL, (SNode**)&pDecl);
  CHECK_MAKE_NODE(pDecl);
  if (pTarget->numOfName != 3) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "SERIES target must be source.db.measurement (3 segments)");
    goto _err;
  }
  SToken alias = *pAlias;
  CHECK_NAME(checkColumnName(pCxt, &alias));
  CHECK_NAME(checkDbName(pCxt, &pTarget->name[0], true));
  CHECK_NAME(checkDbName(pCxt, &pTarget->name[1], true));
  CHECK_NAME(checkTableName(pCxt, &pTarget->name[2]));
  COPY_STRING_FORM_ID_TOKEN(pDecl->alias, &alias);
  COPY_STRING_FORM_ID_TOKEN(pDecl->sourceName, &pTarget->name[0]);
  COPY_STRING_FORM_ID_TOKEN(pDecl->dbName, &pTarget->name[1]);
  COPY_STRING_FORM_ID_TOKEN(pDecl->measurementName, &pTarget->name[2]);
  pDecl->pTagCond = pTagCond;

  taosMemFree(pTarget);
  return (SNode*)pDecl;
_err:
  nodesDestroyNode(pTagCond);
  taosMemFree(pTarget);
  nodesDestroyNode((SNode*)pDecl);
  return NULL;
}

SNode* createColumnDefNode(SAstCreateContext* pCxt, SToken* pColName, SDataType dataType, SNode* pNode) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  if (IS_VAR_DATA_TYPE(dataType.type) && dataType.bytes == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_VAR_COLUMN_LEN);
    CHECK_PARSER_STATUS(pCxt);
  }
  SColumnDefNode* pCol = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_DEF, (SNode**)&pCol);
  CHECK_MAKE_NODE(pCol);
  COPY_STRING_FORM_ID_TOKEN(pCol->colName, pColName);
  pCol->dataType = dataType;
  pCol->pOptions = pNode;
  pCol->sma = true;
  return (SNode*)pCol;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

// Like createColumnDefNode, but carries an inline tag value for `TAGS(name TYPE = value)`.
SNode* createColumnDefNodeWithTagVal(SAstCreateContext* pCxt, SToken* pColName, SDataType dataType, SNode* pNode,
                                     SNode* pTagVal) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  if (IS_VAR_DATA_TYPE(dataType.type) && dataType.bytes == 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_VAR_COLUMN_LEN);
    CHECK_PARSER_STATUS(pCxt);
  }
  SColumnDefNode* pCol = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN_DEF, (SNode**)&pCol);
  CHECK_MAKE_NODE(pCol);
  COPY_STRING_FORM_ID_TOKEN(pCol->colName, pColName);
  pCol->dataType = dataType;
  pCol->pOptions = pNode;
  pCol->sma = true;
  pCol->pTagVal = pTagVal;
  return (SNode*)pCol;
_err:
  nodesDestroyNode(pNode);
  nodesDestroyNode(pTagVal);
  return NULL;
}

SDataType createDataType(uint8_t type) {
  SDataType dt = {.type = type, .precision = 0, .scale = 0, .bytes = tDataTypes[type].bytes};
  return dt;
}

SDataType createVarLenDataType(uint8_t type, const SToken* pLen) {
  int32_t len = TSDB_MAX_BINARY_LEN - VARSTR_HEADER_SIZE;
  if (type == TSDB_DATA_TYPE_NCHAR) len /= TSDB_NCHAR_SIZE;
  if (pLen) len = taosStr2Int32(pLen->z, NULL, 10);
  SDataType dt = {.type = type, .precision = 0, .scale = 0, .bytes = len};
  return dt;
}

SDataType createDecimalDataType(uint8_t type, const SToken* pPrecisionToken, const SToken* pScaleToken) {
  SDataType dt = {0};
  dt.precision = taosStr2UInt8(pPrecisionToken->z, NULL, 10);
  dt.scale = pScaleToken ? taosStr2Int32(pScaleToken->z, NULL, 10) : 0;
  dt.type = decimalTypeFromPrecision(dt.precision);
  dt.bytes = tDataTypes[dt.type].bytes;
  return dt;
}

SNode* createCreateVTableStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                              SNodeList* pCols, SNodeList* pSeriesList, SNodeList* pTags) {
  SCreateVTableStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  // The vntb column list shares its entry nonterminal with the vchild form (see vtable_col in
  // sql.y). A cascaded-style untyped `name FROM ...` entry is only meaningful with USING;
  // reject it here so a virtual NORMAL table keeps requiring a declared type per column.
  // Reachability: this creator is only called from the `CREATE VTABLE name ( vtable_col_list )
  // [series] [vtags]` rule (no USING); the vchild path goes through create_vsubtable_clause
  // and folds its column_defs inside createCreateVSubTableStmt, so it never passes through
  // here. column_def entries (QUERY_NODE_COLUMN_DEF) are what a valid vntb list holds.
  if (NULL != pCols) {
    SNode* pNode = NULL;
    FOREACH(pNode, pCols) {
      if (QUERY_NODE_COLUMN_REF == nodeType(pNode)) {
        pCxt->errCode = generateSyntaxErrMsgExt(
            &pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMN, "column %s in a virtual normal table requires a type declaration",
            ((SColumnRefNode*)pNode)->colName);
        goto _err;
      }
    }
  }
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, sizeof(pStmt->dbName));
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, sizeof(pStmt->tableName));
  pStmt->ignoreExists = ignoreExists;
  pStmt->pCols = pCols;
  pStmt->pSeriesList = pSeriesList;
  pStmt->pTags = pTags;
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyList(pCols);
  nodesDestroyList(pSeriesList);
  nodesDestroyList(pTags);
  return NULL;
}

SNode* createCreateVSubTableStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                                 SNodeList* pSpecificColRefs, SNodeList* pColRefs, SNode* pUseRealTable,
                                 SNodeList* pSpecificTags, SNodeList* pValsOfTags,
                                 SNodeList* pSpecificTagRefs, SNodeList* pTagRefs,
                                 SNodeList* pSeriesList) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateVSubTableStmt* pStmt = NULL;
  // The USING column list carries typed column_defs (own columns, binding optional) next to
  // untyped cascaded refs: fold the defs into the typed SColumnRefNode form here so the
  // translator sees one homogeneous list.
  convertColDefsToTypedRefs(pCxt, pSpecificColRefs);
  // on failure the list still holds COLUMN_DEF nodes that every consumer below blindly casts
  // to SColumnRefNode; bail out before nodesMakeNode overwrites errCode and the statement
  // would continue with a SUCCESS status
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  if (pTagRefs != NULL) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, sizeof(pStmt->dbName));
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, sizeof(pStmt->tableName));
  tstrncpy(pStmt->useDbName, ((SRealTableNode*)pUseRealTable)->table.dbName, sizeof(pStmt->useDbName));
  tstrncpy(pStmt->useTableName, ((SRealTableNode*)pUseRealTable)->table.tableName, sizeof(pStmt->useTableName));
  pStmt->ignoreExists = ignoreExists;
  pStmt->pSpecificTags = pSpecificTags;
  pStmt->pValsOfTags = pValsOfTags;
  pStmt->pSpecificColRefs = pSpecificColRefs;
  pStmt->pColRefs = pColRefs;
  pStmt->pSpecificTagRefs = pSpecificTagRefs;
  pStmt->pTagRefs = pTagRefs;
  pStmt->pSeriesList = pSeriesList;
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pUseRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pUseRealTable);
  nodesDestroyList(pSpecificTags);
  nodesDestroyList(pValsOfTags);
  nodesDestroyList(pSpecificColRefs);
  nodesDestroyList(pColRefs);
  nodesDestroyList(pSpecificTagRefs);
  nodesDestroyList(pTagRefs);
  nodesDestroyList(pSeriesList);
  return NULL;
}

// Create CREATE VTABLE ... (col_def_list) USING stb TAGS(...) from a column_def_list.
// Used when columns carry explicit types and FROM external-source references.
SNode* createCreateVSubTableStmtFromColDefs(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                                            SNodeList* pColDefs, SNode* pUseRealTable,
                                            SNodeList* pSpecificTags, SNodeList* pValsOfTags) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateVSubTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, sizeof(pStmt->dbName));
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, sizeof(pStmt->tableName));
  tstrncpy(pStmt->useDbName, ((SRealTableNode*)pUseRealTable)->table.dbName, sizeof(pStmt->useDbName));
  tstrncpy(pStmt->useTableName, ((SRealTableNode*)pUseRealTable)->table.tableName, sizeof(pStmt->useTableName));
  pStmt->ignoreExists = ignoreExists;
  pStmt->pSpecificTags = pSpecificTags;
  pStmt->pValsOfTags = pValsOfTags;
  pStmt->pColDefs = pColDefs;
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pUseRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pUseRealTable);
  nodesDestroyList(pSpecificTags);
  nodesDestroyList(pValsOfTags);
  nodesDestroyList(pColDefs);
  return NULL;
}

SNode* createCreateTableStmt(SAstCreateContext* pCxt, bool ignoreExists, bool stableKeyword, SNode* pRealTable,
                             SNodeList* pCols, SNodeList* pTags, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
#ifdef TD_ENTERPRISE
  if (((SRealTableNode*)pRealTable)->numPathSegments >= 3) {
    pCxt->errCode = TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED;
    nodesDestroyNode(pRealTable);
    nodesDestroyList(pCols);
    nodesDestroyList(pTags);
    nodesDestroyNode(pOptions);
    return NULL;
  }
#endif
  SCreateTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->ignoreExists = ignoreExists;
  pStmt->stableKeyword = stableKeyword;
  pStmt->pCols = pCols;
  pStmt->pTags = pTags;
  pStmt->pOptions = (STableOptions*)pOptions;
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyList(pCols);
  nodesDestroyList(pTags);
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createCreateInheritedStableStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                                       SNodeList* pCols, SNodeList* pTags, SNodeList* pBaseOnList,
                                       SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->ignoreExists = ignoreExists;
  pStmt->stableKeyword = true;  // CREATE STABLE ... BASE ON
  pStmt->pCols = pCols;
  pStmt->pTags = pTags;
  pStmt->pOptions = (STableOptions*)pOptions;
  pStmt->pBaseOnList = pBaseOnList;
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyList(pCols);
  nodesDestroyList(pTags);
  nodesDestroyList(pBaseOnList);
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createCreateSubTableClause(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable, SNode* pUseRealTable,
                                  SNodeList* pSpecificTags, SNodeList* pValsOfTags, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
#ifdef TD_ENTERPRISE
  if (((SRealTableNode*)pRealTable)->numPathSegments >= 3 ||
      ((SRealTableNode*)pUseRealTable)->numPathSegments >= 3) {
    pCxt->errCode = TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED;
    nodesDestroyNode(pRealTable);
    nodesDestroyNode(pUseRealTable);
    nodesDestroyList(pSpecificTags);
    nodesDestroyList(pValsOfTags);
    nodesDestroyNode(pOptions);
    return NULL;
  }
#endif
  SCreateSubTableClause* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_SUBTABLE_CLAUSE, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pStmt->useDbName, ((SRealTableNode*)pUseRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->useTableName, ((SRealTableNode*)pUseRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->ignoreExists = ignoreExists;
  pStmt->pSpecificTags = pSpecificTags;
  pStmt->pValsOfTags = pValsOfTags;
  pStmt->pOptions = (STableOptions*)pOptions;
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pUseRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pOptions);
  nodesDestroyNode(pUseRealTable);
  nodesDestroyList(pSpecificTags);
  nodesDestroyList(pValsOfTags);
  return NULL;
}

SNode* createCreateSubTableFromFileClause(SAstCreateContext* pCxt, bool ignoreExists, SNode* pUseRealTable,
                                          SNodeList* pSpecificTags, const SToken* pFilePath) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateSubTableFromFileClause* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_SUBTABLE_FROM_FILE_CLAUSE, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->useDbName, ((SRealTableNode*)pUseRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->useTableName, ((SRealTableNode*)pUseRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->ignoreExists = ignoreExists;
  pStmt->pSpecificTags = pSpecificTags;
  if (TK_NK_STRING == pFilePath->type) {
    (void)trimString(pFilePath->z, pFilePath->n, pStmt->filePath, PATH_MAX);
  } else {
    tstrncpy(pStmt->filePath, pFilePath->z,
             pFilePath->n < sizeof(pStmt->filePath) ? pFilePath->n + 1 : sizeof(pStmt->filePath));
  }

  nodesDestroyNode(pUseRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pUseRealTable);
  nodesDestroyList(pSpecificTags);
  return NULL;
}

SNode* createCreateMultiTableStmt(SAstCreateContext* pCxt, SNodeList* pSubTables) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateMultiTablesStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_MULTI_TABLES_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pSubTables = pSubTables;
  return (SNode*)pStmt;
_err:
  nodesDestroyList(pSubTables);
  return NULL;
}

SNode* createDropTableClause(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
#ifdef TD_ENTERPRISE
  if (((SRealTableNode*)pRealTable)->numPathSegments >= 3) {
    pCxt->errCode = TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED;
    nodesDestroyNode(pRealTable);
    return NULL;
  }
#endif
  SDropTableClause* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_TABLE_CLAUSE, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->ignoreNotExists = ignoreNotExists;
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createDropTableStmt(SAstCreateContext* pCxt, bool withOpt, SNodeList* pTables) {
  CHECK_PARSER_STATUS(pCxt);
  SDropTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pTables = pTables;
  pStmt->withOpt = withOpt;
  return (SNode*)pStmt;
_err:
  nodesDestroyList(pTables);
  return NULL;
}

SNode* createDropSuperTableStmt(SAstCreateContext* pCxt, bool withOpt, bool ignoreNotExists, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
#ifdef TD_ENTERPRISE
  if (((SRealTableNode*)pRealTable)->numPathSegments >= 3) {
    pCxt->errCode = TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED;
    nodesDestroyNode(pRealTable);
    return NULL;
  }
#endif
  SDropSuperTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_SUPER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->ignoreNotExists = ignoreNotExists;
  pStmt->withOpt = withOpt;
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createDropVirtualTableStmt(SAstCreateContext* pCxt, bool withOpt, SNodeList* pTables) {
  CHECK_PARSER_STATUS(pCxt);
  SDropVirtualTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_VIRTUAL_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pTables = pTables;
  pStmt->withOpt = withOpt;
  return (SNode*)pStmt;
_err:
  nodesDestroyList(pTables);
  return NULL;
}

static SNode* createAlterTableStmtFinalize(SAstCreateContext* pCxt, SNode* pRealTable, SAlterTableStmt* pStmt) {
#ifdef TD_ENTERPRISE
  if (((SRealTableNode*)pRealTable)->numPathSegments >= 3) {
    pCxt->errCode = TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED;
    nodesDestroyNode(pRealTable);
    nodesDestroyNode((SNode*)pStmt);
    return NULL;
  }
#endif
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
}

SNode* createAlterTableModifyOptions(SAstCreateContext* pCxt, SNode* pRealTable, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = TSDB_ALTER_TABLE_UPDATE_OPTIONS;
  pStmt->pOptions = (STableOptions*)pOptions;
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createAlterTableAddModifyCol(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                    SDataType dataType) {
  SAlterTableStmt* pStmt = NULL;  // declared before the CHECK macros so the _err path is always NULL-safe
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pColName);
  pStmt->dataType = dataType;
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode(pRealTable);
  return NULL;
}

// ADD TAG name TYPE FROM db.tb.tag  -  add a tag reference to a virtual normal table.
SNode* createAlterTableAddTagRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                 SDataType dataType, SNode* pRef) {
  SAlterTableStmt* pStmt = NULL;  // declared before the CHECK macros so the _err path is always NULL-safe
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pColName);
  pStmt->dataType = dataType;
  SColumnRefNode* pColRef = (SColumnRefNode*)pRef;
  pStmt->refType = pColRef->refType;  // external source refs (refType==1) must carry their source name
  tstrncpy(pStmt->refSourceName, pColRef->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
  tstrncpy(pStmt->refSchemaName, pColRef->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
  tstrncpy(pStmt->refDbName, pColRef->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->refTableName, pColRef->refTableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pStmt->refColName, pColRef->refColName, TSDB_COL_NAME_LEN);
  pStmt->pFilterCond = pColRef->pFilterCond;
  pColRef->pFilterCond = NULL;
  nodesDestroyNode(pRef);
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pRef);
  return NULL;
}

SNode* createAlterTableAddModifyColOptions2(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType,
                                            SToken* pColName, SDataType dataType, SNode* pOptions) {
  SAlterTableStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pColName);
  pStmt->dataType = dataType;
  pStmt->pColOptions = (SColumnOptions*)pOptions;

  if (pOptions != NULL) {
    SColumnOptions* pOption = (SColumnOptions*)pOptions;
    if (pOption->hasRef) {
      if (!pOption->commentNull || pOption->bPrimaryKey || 0 != strcmp(pOption->compress, "") ||
          0 != strcmp(pOption->encode, "") || 0 != strcmp(pOption->compressLevel, "")) {
        pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_ALTER_TABLE);
      }
      pStmt->alterType = TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF;
      pStmt->refPathParts = pOption->refPathParts;
      pStmt->refType = pOption->refType;
      tstrncpy(pStmt->refSourceName, pOption->refSourceName, TSDB_TABLE_NAME_LEN);
      tstrncpy(pStmt->refSchemaName, pOption->refSchema, TSDB_EXT_SOURCE_SCHEMA_LEN);
      tstrncpy(pStmt->refDbName, pOption->refDb, TSDB_DB_NAME_LEN);
      tstrncpy(pStmt->refTableName, pOption->refTable, TSDB_TABLE_NAME_LEN);
      tstrncpy(pStmt->refColName, pOption->refColumn, TSDB_COL_NAME_LEN);
      CHECK_PARSER_STATUS(pCxt);
    } else if (pOption->bPrimaryKey == false && pOption->commentNull == true) {
      if (strlen(pOption->compress) != 0 || strlen(pOption->compressLevel) || strlen(pOption->encode) != 0) {
        pStmt->alterType = TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION;
      } else {
        // pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
        //                                         "alter column with options other than compress is not supported");
        // return NULL;
      }
    } else {
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "alter column with options other than compress is not supported");
      CHECK_PARSER_STATUS(pCxt);
    }
  }
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  if (NULL == pStmt) {
    nodesDestroyNode(pOptions);
  } else {
    nodesDestroyNode((SNode*)pStmt);
  }
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createAlterTableAddModifyColOptions(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType,
                                           SToken* pColName, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = TSDB_ALTER_TABLE_UPDATE_COLUMN_COMPRESS;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pColName);
  pStmt->pColOptions = (SColumnOptions*)pOptions;
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pOptions);
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createAlterTableDropCol(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pColName);
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createAlterTableRenameCol(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pOldColName,
                                 SToken* pNewColName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pOldColName));
  CHECK_NAME(checkColumnName(pCxt, pNewColName));
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pOldColName);
  COPY_STRING_FORM_ID_TOKEN(pStmt->newColName, pNewColName);
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createAlterTableAlterColRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                   SNode* pRef) {
  SAlterTableStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pColName);
  pStmt->refPathParts = ((SColumnRefNode*)pRef)->refPathParts;
  pStmt->refType = ((SColumnRefNode*)pRef)->refType;
  tstrncpy(pStmt->refSourceName, ((SColumnRefNode*)pRef)->refSourceName, TSDB_EXT_SOURCE_NAME_LEN);
  tstrncpy(pStmt->refSchemaName, ((SColumnRefNode*)pRef)->refSchemaName, TSDB_EXT_SOURCE_SCHEMA_LEN);
  tstrncpy(pStmt->refDbName, ((SColumnRefNode*)pRef)->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->refTableName, ((SColumnRefNode*)pRef)->refTableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pStmt->refColName, ((SColumnRefNode*)pRef)->refColName, TSDB_COL_NAME_LEN);
  pStmt->pFilterCond = ((SColumnRefNode*)pRef)->pFilterCond;
  ((SColumnRefNode*)pRef)->pFilterCond = NULL;
  nodesDestroyNode(pRef);
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pRef);
  return NULL;
}

SNode* createAlterTableRemoveColRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                    const SToken* pLiteral) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pColName));
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pColName);
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createAlterTableAlterTagRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pTagName,
                                   SNode* pRef) {
  SAlterTableStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pTagName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->colName, pTagName);
  tstrncpy(pStmt->refDbName, ((SColumnRefNode*)pRef)->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->refTableName, ((SColumnRefNode*)pRef)->refTableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pStmt->refColName, ((SColumnRefNode*)pRef)->refColName, TSDB_COL_NAME_LEN);
  pStmt->pFilterCond = ((SColumnRefNode*)pRef)->pFilterCond;
  ((SColumnRefNode*)pRef)->pFilterCond = NULL;
  nodesDestroyNode(pRef);
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pRef);
  return NULL;
}

SNode* createAlterTableReference(SAstCreateContext* pCxt, SNode* pRealTable,
                                 int8_t alterType, SNode* pDecl, const SToken* pAlias) {
  SAlterTableStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  pStmt->pSeriesDecl = pDecl;
  if (pAlias != NULL) {
    SToken alias = *pAlias;
    CHECK_NAME(checkColumnName(pCxt, &alias));
    COPY_STRING_FORM_ID_TOKEN(pStmt->seriesAlias, &alias);
  }
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pDecl);
  return NULL;
}

SNode* createAlterTableAddSeries(SAstCreateContext* pCxt, SNode* pRealTable, SNode* pSeriesDecl) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = TSDB_ALTER_TABLE_ADD_SERIES;
  pStmt->pSeriesDecl = pSeriesDecl;
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pSeriesDecl);
  return NULL;
}

SNode* createAlterTableRemoveSeries(SAstCreateContext* pCxt, SNode* pRealTable, const SToken* pAlias) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = TSDB_ALTER_TABLE_REMOVE_SERIES;
  COPY_STRING_FORM_ID_TOKEN(pStmt->seriesAlias, pAlias);
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createAlterTableBaseOn(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SNodeList* pBaseOnList) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = alterType;
  pStmt->pList = pBaseOnList;
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyList(pBaseOnList);
  return NULL;
}



SNode* createAlterTagValueNode(SAstCreateContext* pCxt, SToken* pTagName, SNode* pVal) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pTagName));
  SUpdateTagValueNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_UPDATE_TAG_VALUE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  COPY_STRING_FORM_ID_TOKEN(pNode->tagName, pTagName);
  pNode->pVal = (SValueNode*)pVal;
  return (SNode*)pNode;

_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

// NOTE: this function only supports REGEXP_REPLACE for now, it should be extended
// for full expression support in the future, and the prototype needs to be changed
// accordingly.
SNode* createAlterTagValueNodeWithExpression(SAstCreateContext* pCxt, SToken* pTagName, const SToken* pattern, const SToken* replacement) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkColumnName(pCxt, pTagName));
  SUpdateTagValueNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_UPDATE_TAG_VALUE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  COPY_STRING_FORM_ID_TOKEN(pNode->tagName, pTagName);

  pNode->regexp = taosMemoryMalloc(pattern->n + 1);
  if (pNode->regexp == NULL) {
    pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY;
    goto _err;
  }
  (void)trimString(pattern->z, pattern->n, pNode->regexp, pattern->n);

  int32_t code = checkRegexPattern(pNode->regexp, pCxt->pQueryCxt->charsetCxt);
  if (code != 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, code,
                                            "'%s' is not a valid regular expression", pNode->regexp);
    goto _err;
  }

  pNode->replacement = taosMemoryMalloc(replacement->n + 1);
  if (pNode->replacement == NULL) {
    pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY;
    goto _err;
  }
  (void)trimString(replacement->z, replacement->n, pNode->replacement, replacement->n);

  return (SNode*)pNode;

_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}



SNode* createAlterTableUpdateTagValClause(SAstCreateContext* pCxt, SNode* pRealTable, SNodeList* pTagList) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterTableUpdateTagValClause* pClause = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE, (SNode**)&pClause);

  CHECK_MAKE_NODE(pClause);
  pClause->pTagList = pTagList;

  tstrncpy(pClause->dbName, ((SRealTableNode*)pRealTable)->table.dbName, sizeof(pClause->dbName));
  tstrncpy(pClause->tableName, ((SRealTableNode*)pRealTable)->table.tableName, sizeof(pClause->tableName));
  nodesDestroyNode(pRealTable);

  return (SNode*)pClause;

_err:
  nodesDestroyNode((SNode*)pClause);
  return NULL;
}



SNode* createAlterMultiTableUpdateTagValStmt(SAstCreateContext* pCxt, SNodeList* pTableList) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);

  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL;
  pStmt->pList = pTableList;
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}



SNode* createAlterChildTableUpdateTagValStmt(SAstCreateContext* pCxt, SNode* pRealTable, SNodeList* pTagList, SNode* pWhere) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TABLE_STMT, (SNode**)&pStmt);

  CHECK_MAKE_NODE(pStmt);
  pStmt->alterType = TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL;
  pStmt->pList = pTagList;
  pStmt->pWhere = pWhere;
  return createAlterTableStmtFinalize(pCxt, pRealTable, pStmt);

_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}



SNode* setAlterSuperTableType(SNode* pStmt) {
  if (!pStmt) return NULL;
  setNodeType(pStmt, QUERY_NODE_ALTER_SUPER_TABLE_STMT);
  return pStmt;
}

SNode* setAlterVirtualTableType(SNode* pStmt) {
  if (!pStmt) return NULL;
  setNodeType(pStmt, QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT);
  return pStmt;
}

SNode* createUseDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SUseDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_USE_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  return (SNode*)pStmt;
_err:
  return NULL;
}

// CREATE USE-EXT-SOURCE stmt for: USE src | USE src.ns1 | USE src.ns1.ns2
// pNs1 and pNs2 may be NULL (pass NULL for absent components).
SNode* createUseExtSourceStmt(SAstCreateContext* pCxt, SToken* pSrc, SToken* pNs1, SToken* pNs2) {
  CHECK_PARSER_STATUS(pCxt);
  SUseExtSourceStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_USE_EXT_SOURCE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  // Every component is a TDengine identifier: an unquoted token was already
  // lower-cased by the client, a backticked one keeps its spelling and the
  // backticks themselves are syntax.  trimEscape() removes them (and decodes a
  // doubled backtick) before the namespace is stored in the connection state,
  // otherwise "USE src.`SCHEMA`" would look up a schema named `SCHEMA`.
  trimEscape(pCxt, pSrc, true);
  COPY_STRING_FORM_ID_TOKEN(pStmt->sourceName, pSrc);
  trimEscape(pCxt, pNs1, true);
  trimEscape(pCxt, pNs2, true);
  if (pNs1 && pNs1->n > 0) {
    COPY_STRING_FORM_ID_TOKEN(pStmt->ns1, pNs1);
  }
  if (pNs2 && pNs2->n > 0) {
    COPY_STRING_FORM_ID_TOKEN(pStmt->ns2, pNs2);
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

static bool needDbShowStmt(ENodeType type) {
  return QUERY_NODE_SHOW_TABLES_STMT == type || QUERY_NODE_SHOW_STABLES_STMT == type ||
         QUERY_NODE_SHOW_VGROUPS_STMT == type || QUERY_NODE_SHOW_INDEXES_STMT == type ||
         QUERY_NODE_SHOW_TAGS_STMT == type || QUERY_NODE_SHOW_TABLE_TAGS_STMT == type ||
         QUERY_NODE_SHOW_VIEWS_STMT == type || QUERY_NODE_SHOW_TSMAS_STMT == type ||
         QUERY_NODE_SHOW_USAGE_STMT == type || QUERY_NODE_SHOW_VTABLES_STMT == type ||
         QUERY_NODE_SHOW_STREAMS_STMT == type || QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT;
}

SNode* createShowStmtWithLike(SAstCreateContext* pCxt, ENodeType type, SNode* pLikePattern) {
  CHECK_PARSER_STATUS(pCxt);
  SShowStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->withFull = false;
  pStmt->pTbName = pLikePattern;
  if (pLikePattern) {
    pStmt->tableCondType = OP_TYPE_LIKE;
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pLikePattern);
  return NULL;
}

SNode* createShowStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->withFull = false;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowXnodeStmtWithCond(SAstCreateContext* pCxt, ENodeType type, int8_t mode, SNode* pWhere) {
  CHECK_PARSER_STATUS(pCxt);
  SShowStmt* pStmt = NULL;
  if ((type == QUERY_NODE_SHOW_XNODES_STMT && (mode & XNODE_DSN_OUTPUT_ENCRYPTED)) ||
      (type == QUERY_NODE_SHOW_XNODE_AGENTS_STMT && mode != XNODE_DSN_OUTPUT_DEFAULT)) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                           "Unsupported xnode show option");
    goto _err;
  }
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pWhere = pWhere;
  pStmt->xnodeDsnOutputMode = mode;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pWhere);
  return NULL;
}

SNode* createShowXNodeResourcesWhereStmt(SAstCreateContext* pCxt, EXnodeResourceType resourceType,
                                         int8_t xnodeDsnOutputMode, SNode* pWhere) {
  CHECK_PARSER_STATUS(pCxt);
  ENodeType  type;
  switch (resourceType) {
    case XNODE_TASK:
      type = QUERY_NODE_SHOW_XNODE_TASKS_STMT;
      break;
    case XNODE_JOB:
      type = QUERY_NODE_SHOW_XNODE_JOBS_STMT;
      break;
    case XNODE_AGENT:
      type = QUERY_NODE_SHOW_XNODE_AGENTS_STMT;
      break;
    default:
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "Xnode not support show xnode resource type");
      goto _err;
  }

  return createShowXnodeStmtWithCond(pCxt, type, xnodeDsnOutputMode, pWhere);
_err:
  nodesDestroyNode(pWhere);
  return NULL;
}

int8_t parseXnodeShowMode(SAstCreateContext* pCxt, const SToken* first, const SToken* second) {
  CHECK_PARSER_STATUS(pCxt);
  int8_t mode = XNODE_DSN_OUTPUT_DEFAULT;
  const SToken* options[] = {first, second};
  for (int32_t idx = 0; idx < tListLen(options) && options[idx] != NULL; ++idx) {
    const SToken* opt = options[idx];
    if (!(mode & XNODE_DSN_OUTPUT_ENCRYPTED) && opt->n == sizeof("encrypted") - 1 &&
        strncasecmp(opt->z, "encrypted", opt->n) == 0) {
      mode |= XNODE_DSN_OUTPUT_ENCRYPTED;
    } else if (!(mode & XNODE_SHOW_CONTROL_VIEW) && opt->n == sizeof("control_view") - 1 &&
               strncasecmp(opt->z, "control_view", opt->n) == 0) {
      mode |= XNODE_SHOW_CONTROL_VIEW;
    } else {
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                             "Invalid xnode show output mode");
      goto _err;
    }
  }
  return mode;
_err:
  return XNODE_DSN_OUTPUT_DEFAULT;
}

SNode* createShowStmtWithFull(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->withFull = true;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowRebuildsStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCompactsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowRebuildDetailsStmt(SAstCreateContext* pCxt, SNode* pJobIdNode) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCompactDetailsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_REBUILD_DETAILS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pId = pJobIdNode;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pJobIdNode);
  return NULL;
}

SNode* createShowCompactsStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCompactsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowBackupsStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowBackupsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowSsMigratesStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowSsMigratesStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowTokensStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowTokensStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* setShowKind(SAstCreateContext* pCxt, SNode* pStmt, EShowKind showKind) {
  if (pStmt == NULL) {
    return NULL;
  }
  SShowStmt* pShow = (SShowStmt*)pStmt;
  pShow->showKind = showKind;
  return pStmt;
}

SNode* createShowStmtWithCond(SAstCreateContext* pCxt, ENodeType type, SNode* pDbName, SNode* pTbName,
                              EOperatorType tableCondType) {
  CHECK_PARSER_STATUS(pCxt);
  if (needDbShowStmt(type) && NULL == pDbName) {
    snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "database not specified");
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    CHECK_PARSER_STATUS(pCxt);
  }
  SShowStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pDbName = pDbName;
  pStmt->pTbName = pTbName;
  pStmt->tableCondType = tableCondType;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pDbName);
  nodesDestroyNode(pTbName);
  return NULL;
}

SNode* createShowTablesStmt(SAstCreateContext* pCxt, SShowTablesOption option, SNode* pTbName,
                            EOperatorType tableCondType) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* pDbName = NULL;
  if (option.dbName.type == TK_NK_NIL) {
    pDbName = createDefaultDatabaseCondValue(pCxt);
  } else {
    pDbName = createIdentifierValueNode(pCxt, &option.dbName);
  }

  if (option.kind != SHOW_KIND_TABLES_NORMAL && option.kind != SHOW_KIND_TABLES_CHILD && option.kind != SHOW_KIND_ALL) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return NULL;
  }

  SNode* pStmt = createShowStmtWithCond(pCxt, QUERY_NODE_SHOW_TABLES_STMT, pDbName, pTbName, tableCondType);
  CHECK_PARSER_STATUS(pCxt);
  (void)setShowKind(pCxt, pStmt, option.kind);
  return pStmt;
_err:
  nodesDestroyNode(pTbName);
  return NULL;
}

SNode* createShowVTablesStmt(SAstCreateContext* pCxt, SShowTablesOption option, SNode* pTbName,
                             EOperatorType tableCondType) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* pDbName = NULL;
  if (option.dbName.type == TK_NK_NIL) {
    pDbName = createDefaultDatabaseCondValue(pCxt);
  } else {
    pDbName = createIdentifierValueNode(pCxt, &option.dbName);
  }

  if (option.kind != SHOW_KIND_TABLES_NORMAL && option.kind != SHOW_KIND_TABLES_CHILD && option.kind != SHOW_KIND_ALL) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return NULL;
  }

  SNode* pStmt = createShowStmtWithCond(pCxt, QUERY_NODE_SHOW_VTABLES_STMT, pDbName, pTbName, tableCondType);
  CHECK_PARSER_STATUS(pCxt);
  (void)setShowKind(pCxt, pStmt, option.kind);
  return pStmt;
_err:
  nodesDestroyNode(pTbName);
  return NULL;
}

SNode* createShowSTablesStmt(SAstCreateContext* pCxt, SShowTablesOption option, SNode* pTbName,
                             EOperatorType tableCondType) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* pDbName = NULL;
  if (option.dbName.type == TK_NK_NIL) {
    pDbName = createDefaultDatabaseCondValue(pCxt);
  } else {
    pDbName = createIdentifierValueNode(pCxt, &option.dbName);
  }

  if (option.kind != SHOW_KIND_TABLES_NORMAL && option.kind != SHOW_KIND_TABLES_VIRTUAL &&
      option.kind != SHOW_KIND_ALL) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return NULL;
  }

  SNode* pStmt = createShowStmtWithCond(pCxt, QUERY_NODE_SHOW_STABLES_STMT, pDbName, pTbName, tableCondType);
  CHECK_PARSER_STATUS(pCxt);
  (void)setShowKind(pCxt, pStmt, option.kind);
  return pStmt;
_err:
  nodesDestroyNode(pTbName);
  return NULL;
}

SNode* createShowCreateDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, true));
  SShowCreateDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_CREATE_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowAliveStmt(SAstCreateContext* pCxt, SNode* pNode, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SToken  dbToken = {0};
  SToken* pDbToken = NULL;

  if (pNode) {
    SValueNode* pDbName = (SValueNode*)pNode;
    if (pDbName->literal) {
      dbToken.z = pDbName->literal;
      dbToken.n = strlen(pDbName->literal);
      pDbToken = &dbToken;
    }
  }

  if (pDbToken) {
    CHECK_NAME(checkDbName(pCxt, pDbToken, true));
  }

  SShowAliveStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_PARSER_STATUS(pCxt);

  if (pDbToken) {
    COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbToken);
  }
  if (pNode) {
    nodesDestroyNode(pNode);
  }

  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* createShowCreateTableStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCreateTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}


// FULL-suffix twin of the SHOW CREATE family: identical except fullResult, which
// selects the BLOB result column downstream (see SShowCreateTableStmt::fullResult).
SNode* createShowCreateTableStmtFull(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable) {
  SNode* pNode = createShowCreateTableStmt(pCxt, type, pRealTable);
  if (pNode) ((SShowCreateTableStmt*)pNode)->fullResult = true;
  return pNode;
}

SNode* createShowCreateVTableStmtFull(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable) {
  SNode* pNode = createShowCreateVTableStmt(pCxt, type, pRealTable);
  if (pNode) ((SShowCreateTableStmt*)pNode)->fullResult = true;
  return pNode;
}

SNode* createShowCreateVTableStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCreateTableStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createShowCreateViewStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCreateViewStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->viewName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createShowTableDistributedStmt(SAstCreateContext* pCxt, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SShowTableDistributedStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_TABLE_DISTRIBUTED_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createShowDnodeVariablesStmt(SAstCreateContext* pCxt, SNode* pDnodeId, SNode* pLikePattern) {
  CHECK_PARSER_STATUS(pCxt);
  SShowDnodeVariablesStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_DNODE_VARIABLES_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pDnodeId = pDnodeId;
  pStmt->pLikePattern = pLikePattern;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pDnodeId);
  nodesDestroyNode(pLikePattern);
  return NULL;
}

SNode* createShowVnodesStmt(SAstCreateContext* pCxt, SNode* pDnodeId, SNode* pDnodeEndpoint) {
  CHECK_PARSER_STATUS(pCxt);
  SShowVnodesStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_VNODES_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pDnodeId = pDnodeId;
  pStmt->pDnodeEndpoint = pDnodeEndpoint;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pDnodeId);
  nodesDestroyNode(pDnodeEndpoint);
  return NULL;
}

SNode* createShowTableTagsStmt(SAstCreateContext* pCxt, SNode* pTbName, SNode* pDbName, SNodeList* pTags) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pDbName) {
    snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "database not specified");
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    CHECK_PARSER_STATUS(pCxt);
  }
  SShowTableTagsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_TABLE_TAGS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pDbName = pDbName;
  pStmt->pTbName = pTbName;
  pStmt->pTags = pTags;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pTbName);
  nodesDestroyNode(pDbName);
  nodesDestroyList(pTags);
  return NULL;
}

SNode* createShowCompactDetailsStmt(SAstCreateContext* pCxt, SNode* pCompactId) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCompactDetailsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_COMPACT_DETAILS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pId = pCompactId;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pCompactId);
  return NULL;
}

SNode* createShowRetentionDetailsStmt(SAstCreateContext* pCxt, SNode* pId) {
  CHECK_PARSER_STATUS(pCxt);
  SShowRetentionDetailsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_RETENTION_DETAILS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pId = pId;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pId);
  return NULL;
}

SNode* createTransStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  STransStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->transId = 0;
  pStmt->flags = 0;
  return (SNode*)pStmt;
_err:
  return NULL;
}

// BEGIN|START TRANSACTION ALLOW_NONTRANSACTIONAL: the option is lexed as its own keyword token, so the
// grammar itself guarantees the option text and no string matching is needed here.
SNode* createBeginTransStmtAllowNonTxn(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* pNode = createTransStmt(pCxt, QUERY_NODE_BEGIN_TRANS_STMT);
  if (pNode != NULL) {
    ((STransStmt*)pNode)->flags |= TRANS_STMT_FLAG_ALLOW_NONTXN;
  }
  return pNode;
_err:
  return NULL;
}

SNode* createShowTransactionDetailsStmt(SAstCreateContext* pCxt, SNode* pTransactionIdNode) {
  CHECK_PARSER_STATUS(pCxt);
  SShowTransactionDetailsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_TRANSACTION_DETAILS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pTransactionId = pTransactionIdNode;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pTransactionIdNode);
  return NULL;
}

SNode* createShowValidateVirtualTableStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pVTable,
                                          SNode* pLikePattern) {
  CHECK_PARSER_STATUS(pCxt);
  SShowValidateVirtualTable* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  tstrncpy(pStmt->dbName, ((SRealTableNode*)pVTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, ((SRealTableNode*)pVTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->pLikePattern = pLikePattern;
  nodesDestroyNode(pVTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pVTable);
  nodesDestroyNode(pLikePattern);
  return NULL;
}

static bool parseIp(const char* strIp, SIpRange* pIpRange) {
  if (strchr(strIp, ':') == NULL) {
    struct in_addr ip4;
    if (inet_pton(AF_INET, strIp, &ip4) == 1) {
      pIpRange->type = 0;
      memcpy(&pIpRange->ipV4.ip, &ip4.s_addr, sizeof(ip4.s_addr));
      return true;
    }
  } else {
    struct in6_addr ip6;
    if (inet_pton(AF_INET6, strIp, &ip6) == 1) {
      pIpRange->type = 1;
      memcpy(&pIpRange->ipV6.addr[0], ip6.s6_addr, 8);
      memcpy(&pIpRange->ipV6.addr[1], ip6.s6_addr + 8, 8);
      return true;
    }
  }

  return false;
}



SIpRangeNode* parseIpRange(SAstCreateContext* pCxt, const SToken* token) {
  CHECK_PARSER_STATUS(pCxt);

#ifdef TD_ASTRA
  return NULL;
#else

  SIpRangeNode* node = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_IP_RANGE, (SNode**)&node);
  if (node == NULL) {
    goto _err;
  }

  char buf[64];
  if (token->n >= sizeof(buf)) {
    code = TSDB_CODE_PAR_INVALID_IP_RANGE;
    goto _err;
  }
  memcpy(buf, token->z, token->n);
  buf[token->n] = '\0';
  (void)strdequote(buf);

  char* slash = strchr(buf, '/');
  if (slash) {
    *slash = '\0';
  }

  if (!parseIp(buf, &node->range)) {
    code = TSDB_CODE_PAR_INVALID_IP_RANGE;
    goto _err;
  }

  int32_t mask = 0;
  if (!slash) {
    mask = node->range.type == 0 ? 32 : 128;
  } else if (taosStr2int32(slash + 1, &mask) != TSDB_CODE_SUCCESS) {
    code = TSDB_CODE_PAR_INVALID_IP_RANGE;
    goto _err;
  }

  code = tIpRangeSetMask(&node->range, mask);
  if (code != TSDB_CODE_SUCCESS) {
    goto _err;
  }

  return node;

_err:
  pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, code);
  nodesDestroyNode((SNode*)node);
  return NULL;

#endif
}



SDateTimeRangeNode* parseDateTimeRange(SAstCreateContext* pCxt, const SToken* token) {
  CHECK_PARSER_STATUS(pCxt);

  SDateTimeRangeNode* node = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_DATE_TIME_RANGE, (SNode**)&node);
  if (code != TSDB_CODE_SUCCESS) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, code);
    goto _err;
  }

  char buf[128];
  if (token->n >= sizeof(buf)) {
    code = TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG;
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, code, "Date time range string is too long");
    goto _err;
  }
  memcpy(buf, token->z, token->n);
  buf[token->n] = '\0';
  (void)strdequote(buf);

  code = TSDB_CODE_PAR_INVALID_OPTION_VALUE;
  int32_t year = 0, month = 0, day = 0, hour = 0, minute = 0, duration = 0;
  if (buf[0] >= '1' && buf[0] <= '9') {
    // format: YYYY-MM-DD HH:MM duration
    int ret = sscanf(buf, "%d-%d-%d %d:%d %d", &year, &month, &day, &hour, &minute, &duration);
    if (ret != 6) {
      goto _err;
    }
    if (month < 1 || month > 12) {
      goto _err;
    }
  } else {
    // format: WEEKDAY HH:MM duration
    char weekday[4];
    int ret = sscanf(buf, "%3s %d:%d %d", weekday, &hour, &minute, &duration);
    if (ret != 4) {
      goto _err;
    }
    day = taosParseShortWeekday(weekday);
    if (day < 0 || day > 6) {
      goto _err;
    }
    month = -1;
  }

  node->range.year = (int16_t)year;
  node->range.month = (int8_t)month;
  node->range.day = (int8_t)day;
  node->range.hour = (int8_t)hour;
  node->range.minute = (int8_t)minute;
  node->range.duration = duration;
  if (!isValidDateTimeRange(&node->range)) {
    goto _err;
  }

  return node;

_err:
  if (code == TSDB_CODE_PAR_INVALID_OPTION_VALUE) { // other error types have been set above
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, code, "Invalid date time range");
  }
  nodesDestroyNode((SNode*)node);
  return NULL;
}


SUserOptions* createDefaultUserOptions(SAstCreateContext* pCxt) {
  SUserOptions* pOptions = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_USER_OPTIONS, (SNode**)&pOptions);
  if (pOptions == NULL) {
    pCxt->errCode = code;
    return NULL;
  }

  pOptions->enable = 1;
  pOptions->sysinfo = 1;
  pOptions->createdb = 0;
  pOptions->isImport = 0;
  pOptions->changepass = 2;

  pOptions->sessionPerUser = TSDB_USER_SESSION_PER_USER_DEFAULT;
  pOptions->connectTime = TSDB_USER_CONNECT_TIME_DEFAULT;
  pOptions->connectIdleTime = TSDB_USER_CONNECT_IDLE_TIME_DEFAULT;
  pOptions->callPerSession = TSDB_USER_CALL_PER_SESSION_DEFAULT;
  pOptions->vnodePerCall = TSDB_USER_VNODE_PER_CALL_DEFAULT;
  pOptions->failedLoginAttempts = TSDB_USER_FAILED_LOGIN_ATTEMPTS_DEFAULT;
  pOptions->passwordLifeTime = TSDB_USER_PASSWORD_LIFE_TIME_DEFAULT;
  pOptions->passwordReuseTime = TSDB_USER_PASSWORD_REUSE_TIME_DEFAULT;
  pOptions->passwordReuseMax = TSDB_USER_PASSWORD_REUSE_MAX_DEFAULT;
  pOptions->passwordLockTime = TSDB_USER_PASSWORD_LOCK_TIME_DEFAULT;
  pOptions->passwordGraceTime = TSDB_USER_PASSWORD_GRACE_TIME_DEFAULT;
  pOptions->inactiveAccountTime = TSDB_USER_INACTIVE_ACCOUNT_TIME_DEFAULT;
  pOptions->allowTokenNum = TSDB_USER_ALLOW_TOKEN_NUM_DEFAULT;

  return pOptions;
}



SUserOptions* mergeUserOptions(SAstCreateContext* pCxt, SUserOptions* a, SUserOptions* b) {
  if (a == NULL && b == NULL) {
      return createDefaultUserOptions(pCxt);
  }
  if (b == NULL) {
    return a;
  }
  if (a == NULL) {
    return b;
  }

  if (b->hasPassword) {
    if (a->hasPassword) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "PASS");
    } else {
      a->hasPassword = true;
      tstrncpy(a->password, b->password, sizeof(a->password));
    }
  }

  if (b->hasTotpseed) {
    if (a->hasTotpseed) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "TOTPSEED");
    } else {
      a->hasTotpseed = true;
      tstrncpy(a->totpseed, b->totpseed, sizeof(a->totpseed));
    }
  }

  if (b->hasEnable) {
    if (a->hasEnable) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "ENABLE/ACCOUNT LOCK/ACCOUNT UNLOCK");
    } else {
      a->hasEnable = true;
      a->enable = b->enable;
    }
  }

  if (b->hasSysinfo) {
    if (a->hasSysinfo) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "SYSINFO");
    } else {
      a->hasSysinfo = true;
      a->sysinfo = b->sysinfo;
    }
  }

  if (b->hasCreatedb) {
    if (a->hasCreatedb) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "CREATEDB");
    } else {
      a->hasCreatedb = true;
      a->createdb = b->createdb;
    }
  }

  if (b->hasChangepass) {
    if (a->hasChangepass) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "CHANGEPASS");
    } else {
      a->hasChangepass = true;
      a->changepass = b->changepass;
    }
  }

  if (b->hasSessionPerUser) {
    if (a->hasSessionPerUser) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "SESSION_PER_USER");
    } else {
      a->hasSessionPerUser = true;
      a->sessionPerUser = b->sessionPerUser;
    }
  }

  if (b->hasConnectTime) {
    if (a->hasConnectTime) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "CONNECT_TIME");
    } else {
      a->hasConnectTime = true;
      a->connectTime = b->connectTime;
    }
  }

  if (b->hasConnectIdleTime) {
    if (a->hasConnectIdleTime) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "CONNECT_IDLE_TIME");
    } else {
      a->hasConnectIdleTime = true;
      a->connectIdleTime = b->connectIdleTime;
    }
  }

  if (b->hasCallPerSession) {
    if (a->hasCallPerSession) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "CALLS_PER_SESSION");
    } else {
      a->hasCallPerSession = true;
      a->callPerSession = b->callPerSession;
    }
  }

  if (b->hasVnodePerCall) {
    if (a->hasVnodePerCall) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "VNODES_PER_CALL");
    } else {
      a->hasVnodePerCall = true;
      a->vnodePerCall = b->vnodePerCall;
    }
  }

  if (b->hasFailedLoginAttempts) {
    if (a->hasFailedLoginAttempts) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "FAILED_LOGIN_ATTEMPTS");
    } else {
      a->hasFailedLoginAttempts = true;
      a->failedLoginAttempts = b->failedLoginAttempts;
    }
  }

  if (b->hasPasswordLifeTime) {
    if (a->hasPasswordLifeTime) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "PASSWORD_LIFE_TIME");
    } else {
      a->hasPasswordLifeTime = true;
      a->passwordLifeTime = b->passwordLifeTime;
    }
  }

  if (b->hasPasswordReuseTime) {
    if (a->hasPasswordReuseTime) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "PASSWORD_REUSE_TIME");
    } else {
      a->hasPasswordReuseTime = true;
      a->passwordReuseTime = b->passwordReuseTime;
    }
  }

  if (b->hasPasswordReuseMax) {
    if (a->hasPasswordReuseMax) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "PASSWORD_REUSE_MAX");
    } else {
      a->hasPasswordReuseMax = true;
      a->passwordReuseMax = b->passwordReuseMax;
    }
  }

  if (b->hasPasswordLockTime) {
    if (a->hasPasswordLockTime) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "PASSWORD_LOCK_TIME");
    } else {
      a->hasPasswordLockTime = true;
      a->passwordLockTime = b->passwordLockTime;
    }
  }

  if (b->hasPasswordGraceTime) {
    if (a->hasPasswordGraceTime) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "PASSWORD_GRACE_TIME");
    } else {
      a->hasPasswordGraceTime = true;
      a->passwordGraceTime = b->passwordGraceTime;
    }
  }

  if (b->hasInactiveAccountTime) {
    if (a->hasInactiveAccountTime) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "INACTIVE_ACCOUNT_TIME");
    } else {
      a->hasInactiveAccountTime = true;
      a->inactiveAccountTime = b->inactiveAccountTime;
    }
  }

  if (b->hasAllowTokenNum) {
    if (a->hasAllowTokenNum) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "ALLOW_TOKEN_NUM");
    } else {
      a->hasAllowTokenNum = true;
      a->allowTokenNum = b->allowTokenNum;
    }
  }

  if (b->pIpRanges != NULL) {
    if (a->pIpRanges == NULL) {
      a->pIpRanges = b->pIpRanges;
    } else {
      int32_t code = nodesListAppendList(a->pIpRanges, b->pIpRanges);
      if (code != TSDB_CODE_SUCCESS) {
        pCxt->errCode = code;
      }
    }
    b->pIpRanges = NULL;
  }

  if (b->pDropIpRanges != NULL) {
    if (a->pDropIpRanges == NULL) {
      a->pDropIpRanges = b->pDropIpRanges;
    } else {
      int32_t code = nodesListAppendList(a->pDropIpRanges, b->pDropIpRanges);
      if (code != TSDB_CODE_SUCCESS) {
        pCxt->errCode = code;
      }
    }
    b->pDropIpRanges = NULL;
  }

  if (b->pTimeRanges != NULL) {
    if (a->pTimeRanges == NULL) {
      a->pTimeRanges = b->pTimeRanges;
    } else {
      int32_t code = nodesListAppendList(a->pTimeRanges, b->pTimeRanges);
      if (code != TSDB_CODE_SUCCESS) {
        pCxt->errCode = code;
      }
    }
    b->pTimeRanges = NULL;
  }

  if (b->pDropTimeRanges != NULL) {
    if (a->pDropTimeRanges == NULL) {
      a->pDropTimeRanges = b->pDropTimeRanges;
    } else {
      int32_t code = nodesListAppendList(a->pDropTimeRanges, b->pDropTimeRanges);
      if (code != TSDB_CODE_SUCCESS) {
        pCxt->errCode = code;
      }
    }
    b->pDropTimeRanges = NULL;
  }

  if (b->pSecurityLevels != NULL) {
    if (a->pSecurityLevels == NULL) {
      a->pSecurityLevels = b->pSecurityLevels;
      b->pSecurityLevels = NULL;
    } else {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "SECURITY_LEVELS");
    }
  }

  nodesDestroyNode((SNode*)b);
  return a;
}



void setUserOptionsTotpseed(SAstCreateContext* pCxt, SUserOptions* pUserOptions, const SToken* pTotpseed) {
  pUserOptions->hasTotpseed = true;

  if (pTotpseed == NULL) { // clear TOTP secret
    memset(pUserOptions->totpseed, 0, sizeof(pUserOptions->totpseed));
    return;
  }

  if (pTotpseed->n >= sizeof(pUserOptions->totpseed) * 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG, "TOTPSEED", sizeof(pUserOptions->totpseed));
    return;
  }

  char buf[sizeof(pUserOptions->totpseed) * 2 + 1];
  memcpy(buf, pTotpseed->z, pTotpseed->n);
  buf[pTotpseed->n] = 0;
  (void)strdequote(buf);
  size_t len = strtrim(buf);

  if (len >= sizeof(pUserOptions->totpseed)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG, "TOTPSEED", sizeof(pUserOptions->totpseed));
  } else if (len < TSDB_USER_TOTPSEED_MIN_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_SHORT, "TOTPSEED", TSDB_USER_TOTPSEED_MIN_LEN);
  } else {
    tstrncpy(pUserOptions->totpseed, buf, sizeof(pUserOptions->totpseed));
  }
}



void setUserOptionsPassword(SAstCreateContext* pCxt, SUserOptions* pUserOptions, const SToken* pPassword) {
  pUserOptions->hasPassword = true;

  if (pPassword->n >= sizeof(pUserOptions->password) * 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG);
    return;
  }

  char buf[sizeof(pUserOptions->password) * 2 + 1];
  memcpy(buf, pPassword->z, pPassword->n);
  buf[pPassword->n] = 0;
  (void)strdequote(buf);
  size_t len = strtrim(buf);

  if (len >= sizeof(pUserOptions->password)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG);
  } else if (len < TSDB_PASSWORD_MIN_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_PASSWD_TOO_SHORT_OR_EMPTY);
  } else {
    tstrncpy(pUserOptions->password, buf, sizeof(pUserOptions->password));
  }
}



static bool isValidUserOptions(SAstCreateContext* pCxt, const SUserOptions* opts) {
  if (opts->hasEnable && (opts->enable < 0 || opts->enable > 1)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "ENABLE");
    return false;
  }

  if (opts->hasSysinfo && (opts->sysinfo < 0 || opts->sysinfo > 1)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "SYSINFO");
    return false;
  }

  if (opts->hasIsImport && (opts->isImport < 0 || opts->isImport > 1)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "IS_IMPORT");
    return false;
  }

  if (opts->hasCreatedb && (opts->createdb < 0 || opts->createdb > 1)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "CREATEDB");
    return false;
  }

  if (opts->hasTotpseed && opts->totpseed[0] != 0 && !taosIsComplexString(opts->totpseed)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "TOTPSEED");
    return false;
  }

  if (opts->hasPassword && !isValidPassword(pCxt, opts->password, opts->hasIsImport && opts->isImport)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_PASSWD);
    return false;
  }

  if (opts->hasChangepass && (opts->changepass < 0 || opts->changepass > 2)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "CHANGEPASS");
    return false;
  }

  if (opts->hasSessionPerUser && (opts->sessionPerUser < -1 || opts->sessionPerUser == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "SESSION_PER_USER");
    return false;
  }

  if (opts->hasConnectTime && (opts->connectTime < -1 || opts->connectTime == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "CONNECT_TIME");
    return false;
  }

  if (opts->hasConnectIdleTime && (opts->connectIdleTime < -1 || opts->connectIdleTime == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "CONNECT_IDLE_TIME");
    return false;
  }

  if (opts->hasCallPerSession && (opts->callPerSession < -1 || opts->callPerSession == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "CALLS_PER_SESSION");
    return false;
  }

  if (opts->hasVnodePerCall && (opts->vnodePerCall < -1 || opts->vnodePerCall == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "VNODES_PER_CALL");
    return false;
  }

  if (opts->hasFailedLoginAttempts && (opts->failedLoginAttempts < -1 || opts->failedLoginAttempts == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "FAILED_LOGIN_ATTEMPTS");
    return false;
  }

  if (opts->hasPasswordLockTime && (opts->passwordLockTime < -1 || opts->passwordLockTime == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "PASSWORD_LOCK_TIME");
    return false;
  }

  if (opts->hasPasswordLifeTime && opts->passwordLifeTime != -1 && opts->passwordLifeTime < TSDB_USER_PASSWORD_LIFE_TIME_MIN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "PASSWORD_LIFE_TIME");
    return false;
  }

  if (opts->hasPasswordGraceTime && (opts->passwordGraceTime < -1)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "PASSWORD_GRACE_TIME");
    return false;
  }

  if (opts->hasPasswordReuseTime && (opts->passwordReuseTime < 0 || opts->passwordReuseTime > TSDB_USER_PASSWORD_REUSE_TIME_MAX)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "PASSWORD_REUSE_TIME");
    return false;
  }

  if (opts->hasPasswordReuseMax && (opts->passwordReuseMax < 0 || opts->passwordReuseMax > TSDB_USER_PASSWORD_REUSE_MAX_MAX)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "PASSWORD_REUSE_MAX");
    return false;
  }

  if (opts->hasInactiveAccountTime && (opts->inactiveAccountTime < -1 || opts->inactiveAccountTime == 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "INACTIVE_ACCOUNT_TIME");
    return false;
  }

  if (opts->hasAllowTokenNum && opts->allowTokenNum < -1) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "ALLOW_TOKEN_NUM");
    return false;
  }

  // ip ranges and date time ranges has been validated during parsing

  return true;
}



SNode* createCreateUserStmt(SAstCreateContext* pCxt, SToken* pUserName, SUserOptions* opts, bool ignoreExists) {
  SCreateUserStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkUserName(pCxt, pUserName));

  if (!isValidUserOptions(pCxt, opts)) {
    goto _err;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_USER_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->hasSessionPerUser = opts->hasSessionPerUser;
  pStmt->hasConnectTime = opts->hasConnectTime;
  pStmt->hasConnectIdleTime = opts->hasConnectIdleTime;
  pStmt->hasCallPerSession = opts->hasCallPerSession;
  pStmt->hasVnodePerCall = opts->hasVnodePerCall;
  pStmt->hasFailedLoginAttempts = opts->hasFailedLoginAttempts;
  pStmt->hasPasswordLifeTime = opts->hasPasswordLifeTime;
  pStmt->hasPasswordReuseTime = opts->hasPasswordReuseTime;
  pStmt->hasPasswordReuseMax = opts->hasPasswordReuseMax;
  pStmt->hasPasswordLockTime = opts->hasPasswordLockTime;
  pStmt->hasPasswordGraceTime = opts->hasPasswordGraceTime;
  pStmt->hasInactiveAccountTime = opts->hasInactiveAccountTime;
  pStmt->hasAllowTokenNum = opts->hasAllowTokenNum;

  COPY_STRING_FORM_ID_TOKEN(pStmt->userName, pUserName);
  tstrncpy(pStmt->password, opts->password, sizeof(pStmt->password));
  tstrncpy(pStmt->totpseed, opts->totpseed, sizeof(pStmt->totpseed));

  pStmt->ignoreExists = ignoreExists;
  pStmt->sysinfo = opts->sysinfo;
  pStmt->createDb = opts->createdb;
  pStmt->isImport = opts->isImport;
  pStmt->changepass = opts->changepass;
  pStmt->enable = opts->enable;

  pStmt->sessionPerUser = opts->sessionPerUser;
  pStmt->connectTime = opts->connectTime;
  pStmt->connectIdleTime = opts->connectIdleTime;
  pStmt->callPerSession = opts->callPerSession;
  pStmt->vnodePerCall = opts->vnodePerCall;
  pStmt->failedLoginAttempts = opts->failedLoginAttempts;
  pStmt->passwordLifeTime = opts->passwordLifeTime;
  pStmt->passwordReuseTime = opts->passwordReuseTime;
  pStmt->passwordReuseMax = opts->passwordReuseMax;
  pStmt->passwordLockTime = opts->passwordLockTime;
  pStmt->passwordGraceTime = opts->passwordGraceTime;
  pStmt->inactiveAccountTime = opts->inactiveAccountTime;
  pStmt->allowTokenNum = opts->allowTokenNum;

  pStmt->numIpRanges = LIST_LENGTH(opts->pIpRanges);
  pStmt->pIpRanges = taosMemoryMalloc(pStmt->numIpRanges * sizeof(SIpRange));
  CHECK_OUT_OF_MEM(pStmt->pIpRanges);
  int i = 0;
  SNode* pNode = NULL;
  FOREACH(pNode, opts->pIpRanges) {
    SIpRangeNode* node = (SIpRangeNode*)(pNode);
    pStmt->pIpRanges[i++] = node->range;
  }

  pStmt->numTimeRanges = LIST_LENGTH(opts->pTimeRanges);
  pStmt->pTimeRanges = taosMemoryMalloc(pStmt->numTimeRanges * sizeof(SDateTimeRange));
  CHECK_OUT_OF_MEM(pStmt->pTimeRanges);
  i = 0;
  pNode = NULL;
  FOREACH(pNode, opts->pTimeRanges) {
    SDateTimeRangeNode* node = (SDateTimeRangeNode*)(pNode);
    pStmt->pTimeRanges[i++] = node->range;
  }
  pStmt->userOps = *opts;  // only for privilege checking
  TSWAP(pStmt->pSecurityLevels, opts->pSecurityLevels);

  nodesDestroyNode((SNode*)opts);
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode((SNode*)opts);
  return NULL;
}



SNode* createAlterUserStmt(SAstCreateContext* pCxt, SToken* pUserName, SUserOptions* pUserOptions) {
  SAlterUserStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkUserName(pCxt, pUserName));
  if (!isValidUserOptions(pCxt, pUserOptions)) {
    goto _err;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_USER_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->userName, pUserName);
  pStmt->pUserOptions = pUserOptions;
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode((SNode*)pUserOptions);
  return NULL;
}



SNode* createDropUserStmt(SAstCreateContext* pCxt, SToken* pUserName, bool ignoreNotExists) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkUserName(pCxt, pUserName));
  SDropUserStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_USER_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->userName, pUserName);
  pStmt->ignoreNotExists = ignoreNotExists;
  return (SNode*)pStmt;
_err:
  return NULL;
}

static bool checkRoleName(SAstCreateContext* pCxt, SToken* pName, bool checkSysName) {
  if (NULL == pName) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
  } else {
    if (pName->n >= TSDB_ROLE_LEN) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG);
    }
  }
  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    trimEscape(pCxt, pName, true);
  }
  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    if (checkSysName && taosStrncasecmp(pName->z, "sys", 3) == 0) {  // system reserved role name prefix
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "Cannot create/drop/alter roles with reserved prefix 'sys'");
    }
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode;
}


STokenOptions* createDefaultTokenOptions(SAstCreateContext* pCxt) {
  STokenOptions* pOptions = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_TOKEN_OPTIONS, (SNode**)&pOptions);
  if (pOptions == NULL) {
    pCxt->errCode = code;
    return NULL;
  }

  pOptions->enable = 1;
  pOptions->ttl = 0;
  return pOptions;
}



STokenOptions* mergeTokenOptions(SAstCreateContext* pCxt, STokenOptions* a, STokenOptions* b) {
  if (a == NULL && b == NULL) {
      return createDefaultTokenOptions(pCxt);
  }
  if (b == NULL) {
    return a;
  }
  if (a == NULL) {
    return b;
  }

  if (b->hasEnable) {
    if (a->hasEnable) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "ENABLE");
    } else {
      a->hasEnable = true;
      a->enable = b->enable;
    }
  }

  if (b->hasTtl) {
    if (a->hasTtl) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "TTL");
    } else {
      a->hasTtl = true;
      a->ttl = b->ttl;
    }
  }

  if (b->hasProvider) {
    if (a->hasProvider) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "PROVIDER");
    } else {
      a->hasProvider = true;
      tstrncpy(a->provider, b->provider, sizeof(a->provider));
    }
  }

  if (b->hasExtraInfo) {
    if (a->hasExtraInfo) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_DUPLICATED, "EXTRA_INFO");
    } else {
      a->hasExtraInfo = true;
      tstrncpy(a->extraInfo, b->extraInfo, sizeof(a->extraInfo));
    }
  }
  nodesDestroyNode((SNode*)b);
  return a;
}



void setTokenOptionsProvider(SAstCreateContext* pCxt, STokenOptions* pTokenOptions, const SToken* pProvider) {
  pTokenOptions->hasProvider = true;

  if (pProvider->n >= sizeof(pTokenOptions->provider) * 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG, "PROVIDER", sizeof(pTokenOptions->provider));
    return;
  }

  char buf[sizeof(pTokenOptions->provider) * 2 + 1];
  memcpy(buf, pProvider->z, pProvider->n);
  buf[pProvider->n] = 0;
  (void)strdequote(buf);
  size_t len = strtrim(buf);

  if (len >= sizeof(pTokenOptions->provider)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG, "PROVIDER", sizeof(pTokenOptions->provider));
  } else {
    tstrncpy(pTokenOptions->provider, buf, sizeof(pTokenOptions->provider));
  }
}



void setTokenOptionsExtraInfo(SAstCreateContext* pCxt, STokenOptions* pTokenOptions, const SToken* pExtraInfo) {
  pTokenOptions->hasExtraInfo = true;

  if (pExtraInfo->n >= sizeof(pTokenOptions->extraInfo) * 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG, "EXTRA_INFO", sizeof(pTokenOptions->extraInfo));
    return;
  }

  char buf[sizeof(pTokenOptions->extraInfo) * 2 + 1];
  memcpy(buf, pExtraInfo->z, pExtraInfo->n);
  buf[pExtraInfo->n] = 0;
  (void)strdequote(buf);
  size_t len = strtrim(buf);

  if (len >= sizeof(pTokenOptions->extraInfo)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG, "EXTRA_INFO", sizeof(pTokenOptions->extraInfo));
  } else {
    tstrncpy(pTokenOptions->extraInfo, buf, sizeof(pTokenOptions->extraInfo));
  }
}



static bool isValidTokenOptions(SAstCreateContext* pCxt, const STokenOptions* opts) {
  if (opts->hasEnable && (opts->enable < 0 || opts->enable > 1)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "ENABLE");
    return false;
  }

  if (opts->hasTtl && (opts->ttl < 0)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_OPTION_VALUE, "TTL");
    return false;
  }

  return true;
}



static bool checkTokenName(SAstCreateContext* pCxt, SToken* pTokenName) {
  if (NULL == pTokenName) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
  } else {
    if (pTokenName->n >= TSDB_TOKEN_NAME_LEN) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_OPTION_VALUE_TOO_LONG, "TOKEN_NAME", TSDB_TOKEN_NAME_LEN);
    }
  }
  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    trimEscape(pCxt, pTokenName, true);
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode;
}

SNode* createCreateRoleStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkRoleName(pCxt, pName, true));
  SCreateRoleStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_ROLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->name, pName);
  pStmt->ignoreExists = ignoreExists;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDropRoleStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pName) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkRoleName(pCxt, pName, true));
  SDropRoleStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_ROLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->name, pName);
  pStmt->ignoreNotExists = ignoreNotExists;
  return (SNode*)pStmt;
_err:
  return NULL;
}

/**
 * used by user and role
 */
SNode* createAlterRoleStmt(SAstCreateContext* pCxt, SToken* pName, int8_t alterType, void* pAlterInfo) {
  SAlterRoleStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkUserName(pCxt, pName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_ROLE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->name, pName);
  pStmt->alterType = alterType;
  switch (alterType) {
    case TSDB_ALTER_ROLE_LOCK: {
      SToken* pVal = pAlterInfo;
      pStmt->lock = taosStr2Int8(pVal->z, NULL, 10);
      break;
    }
    default:
      break;
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}


SNode* createCreateTokenStmt(SAstCreateContext* pCxt, SToken* pTokenName, SToken* pUserName, STokenOptions* opts, bool ignoreExists) {
  SCreateTokenStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTokenName(pCxt, pTokenName));
  CHECK_NAME(checkUserName(pCxt, pUserName));

  if (opts == NULL) {
    opts = createDefaultTokenOptions(pCxt);
  } else if (!isValidTokenOptions(pCxt, opts)) {
    goto _err;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TOKEN_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  COPY_STRING_FORM_ID_TOKEN(pStmt->name, pTokenName);
  COPY_STRING_FORM_ID_TOKEN(pStmt->user, pUserName);
  pStmt->enable = opts->enable;
  pStmt->ignoreExists = ignoreExists;
  pStmt->ttl = opts->ttl;
  tstrncpy(pStmt->provider, opts->provider, sizeof(pStmt->provider));
  tstrncpy(pStmt->extraInfo, opts->extraInfo, sizeof(pStmt->extraInfo));
  nodesDestroyNode((SNode*)opts);
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode((SNode*)opts);
  return NULL;
}



SNode* createAlterTokenStmt(SAstCreateContext* pCxt, SToken* pTokenName, STokenOptions* opts) {
  SAlterTokenStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTokenName(pCxt, pTokenName));
  if (!isValidTokenOptions(pCxt, opts)) {
    goto _err;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_TOKEN_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  COPY_STRING_FORM_ID_TOKEN(pStmt->name, pTokenName);
  pStmt->pTokenOptions = opts;
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode((SNode*)opts);
  return NULL;
}



SNode* createDropTokenStmt(SAstCreateContext* pCxt, SToken* pTokenName, bool ignoreNotExists) {
  SDropTokenStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTokenName(pCxt, pTokenName));

  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_TOKEN_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  COPY_STRING_FORM_ID_TOKEN(pStmt->name, pTokenName);
  pStmt->ignoreNotExists = ignoreNotExists;
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createCreateTotpSecretStmt(SAstCreateContext* pCxt, SToken* pUserName) {
  SCreateTotpSecretStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkUserName(pCxt, pUserName));

  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TOTP_SECRET_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  COPY_STRING_FORM_ID_TOKEN(pStmt->user, pUserName);
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}


SNode* createDropTotpSecretStmt(SAstCreateContext* pCxt, SToken* pUserName) {
  SDropTotpSecretStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkUserName(pCxt, pUserName));

  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_TOTP_SECRET_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  COPY_STRING_FORM_ID_TOKEN(pStmt->user, pUserName);
  return (SNode*)pStmt;

_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}


SNode* createDropEncryptAlgrStmt(SAstCreateContext* pCxt, SToken* algorithmId) {
  CHECK_PARSER_STATUS(pCxt);
  if (algorithmId->n >= TSDB_ENCRYPT_ALGR_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_ALGR_ID_TOO_LONG);
    goto _err;
  }
  SDropEncryptAlgrStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_ENCRYPT_ALGR_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  (void)trimString(algorithmId->z, algorithmId->n, pStmt->algorithmId, sizeof(pStmt->algorithmId));
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCreateDnodeStmt(SAstCreateContext* pCxt, const SToken* pFqdn, const SToken* pPort) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateDnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_DNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (!checkAndSplitEndpoint(pCxt, pFqdn, pPort, pStmt->fqdn, &pStmt->port)) {
    nodesDestroyNode((SNode*)pStmt);
    return NULL;
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDropDnodeStmt(SAstCreateContext* pCxt, const SToken* pDnode, bool force, bool unsafe) {
  CHECK_PARSER_STATUS(pCxt);
  SDropDnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_DNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (TK_NK_INTEGER == pDnode->type) {
    pStmt->dnodeId = taosStr2Int32(pDnode->z, NULL, 10);
  } else {
    if (!checkAndSplitEndpoint(pCxt, pDnode, NULL, pStmt->fqdn, &pStmt->port)) {
      nodesDestroyNode((SNode*)pStmt);
      return NULL;
    }
  }
  pStmt->force = force;
  pStmt->unsafe = unsafe;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createAlterDnodeStmt(SAstCreateContext* pCxt, const SToken* pDnode, const SToken* pConfig,
                            const SToken* pValue) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterDnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_DNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (NULL != pDnode) {
    pStmt->dnodeId = taosStr2Int32(pDnode->z, NULL, 10);
  } else {
    pStmt->dnodeId = -1;
  }
  (void)trimString(pConfig->z, pConfig->n, pStmt->config, sizeof(pStmt->config));
  if (NULL != pValue) {
    (void)trimString(pValue->z, pValue->n, pStmt->value, sizeof(pStmt->value));
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCreateAlgrStmt(SAstCreateContext* pCxt, SToken* algorithmId, const SToken* name, const SToken* desc,
                            const SToken* type, const SToken* osslAlgrName) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateEncryptAlgrStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_ENCRYPT_ALGORITHMS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (algorithmId->n >= TSDB_ENCRYPT_ALGR_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_ALGR_ID_TOO_LONG);
    goto _err;
  }
  if (name->n >= TSDB_ENCRYPT_ALGR_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_ALGR_NAME_TOO_LONG);
    goto _err;
  }
  if (desc->n >= TSDB_ENCRYPT_ALGR_DESC_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_ALGR_DESC_TOO_LONG);
    goto _err;
  }
  if (type->n >= TSDB_ENCRYPT_ALGR_TYPE_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_ALGR_TYPE_TOO_LONG);
    goto _err;
  }
  if (osslAlgrName->n >= TSDB_ENCRYPT_ALGR_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_ALGR_OSSL_NAME_TOO_LONG);
    goto _err;
  }
  (void)trimString(algorithmId->z, algorithmId->n, pStmt->algorithmId, sizeof(pStmt->algorithmId));
  (void)trimString(name->z, name->n, pStmt->name, sizeof(pStmt->name));
  (void)trimString(desc->z, desc->n, pStmt->desc, sizeof(pStmt->desc));
  (void)trimString(type->z, type->n, pStmt->algrType, sizeof(pStmt->algrType));
  (void)trimString(osslAlgrName->z, osslAlgrName->n, pStmt->osslAlgrName, sizeof(pStmt->osslAlgrName));
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCreateAnodeStmt(SAstCreateContext* pCxt, const SToken* pUrl) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateAnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_ANODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  (void)trimString(pUrl->z, pUrl->n, pStmt->url, sizeof(pStmt->url));
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDropAnodeStmt(SAstCreateContext* pCxt, const SToken* pAnode) {
  CHECK_PARSER_STATUS(pCxt);
  SUpdateAnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_ANODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (NULL != pAnode) {
    pStmt->anodeId = taosStr2Int32(pAnode->z, NULL, 10);
  } else {
    pStmt->anodeId = -1;
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createUpdateAnodeStmt(SAstCreateContext* pCxt, const SToken* pAnode, bool updateAll) {
  CHECK_PARSER_STATUS(pCxt);
  SUpdateAnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_UPDATE_ANODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (NULL != pAnode) {
    pStmt->anodeId = taosStr2Int32(pAnode->z, NULL, 10);
  } else {
    pStmt->anodeId = -1;
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCreateBnodeStmt(SAstCreateContext* pCxt, const SToken* pDnodeId, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateBnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_BNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);

  pStmt->pOptions = (SBnodeOptions*)pOptions;

  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDropBnodeStmt(SAstCreateContext* pCxt, const SToken* pDnodeId) {
  CHECK_PARSER_STATUS(pCxt);
  SUpdateBnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_BNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);

  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDefaultBnodeOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SBnodeOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_BNODE_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);

  tstrncpy(pOptions->protoStr, TSDB_BNODE_OPT_PROTO_DFT_STR, TSDB_BNODE_OPT_PROTO_STR_LEN);
  pOptions->proto = TSDB_BNODE_OPT_PROTO_DEFAULT;

  return (SNode*)pOptions;
_err:
  return NULL;
}

static SNode* setBnodeOptionImpl(SAstCreateContext* pCxt, SNode* pBodeOptions, EBnodeOptionType type, void* pVal,
                                 bool alter) {
  CHECK_PARSER_STATUS(pCxt);
  SBnodeOptions* pOptions = (SBnodeOptions*)pBodeOptions;
  switch (type) {
    case BNODE_OPTION_PROTOCOL:
      COPY_STRING_FORM_STR_TOKEN(pOptions->protoStr, (SToken*)pVal);
      break;
    default:
      break;
  }

  return pBodeOptions;
_err:
  nodesDestroyNode(pBodeOptions);
  return NULL;
}

SNode* setBnodeOption(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pOption, void* pVal) {
  if (0 == strncasecmp(pOption->z, "protocol", 8)) {
    return setBnodeOptionImpl(pCxt, pOptions, BNODE_OPTION_PROTOCOL, pVal, false);
  } else {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return pOptions;
  }
}

SNode* createCreateXnodeWithTokenStmt(SAstCreateContext* pCxt, const SToken* pUrl, SToken* pToken) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateXnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_XNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  (void)trimString(pUrl->z, pUrl->n, pStmt->url, sizeof(pStmt->url));

  if (pToken != NULL) {
    if (pToken->n <= 2) {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode token should not be empty");
      goto _err;
    }
    if (pToken->n > TSDB_TOKEN_LEN + 2) {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode token length is illegal");
      goto _err;
    }
    tstrncpy(pStmt->token, pToken->z + 1, TMIN(pToken->n - 2 + 1, sizeof(pStmt->token)));
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCreateXnodeWithUserPassStmt(SAstCreateContext* pCxt, const SToken* pUrl, SToken* pUser,
                                         const SToken* pPass) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateXnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_XNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  (void)trimString(pUrl->z, pUrl->n, pStmt->url, sizeof(pStmt->url));

  if (pUser != NULL) {
    CHECK_NAME(checkUserName(pCxt, pUser));
    COPY_STRING_FORM_ID_TOKEN(pStmt->user, pUser);
  }
  if (pPass != NULL) {
    if (pPass->n <= 2) {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode password should not be empty");
      goto _err;
    }
    tstrncpy(pStmt->pass, pPass->z + 1,
             (pPass->n - 2) < sizeof(pStmt->pass) ? (pPass->n - 2) + 1 : sizeof(pStmt->pass));
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}
SNode* createCreateXnodeStmt(SAstCreateContext* pCxt, const SToken* pUrl) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateXnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_XNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  (void)trimString(pUrl->z, pUrl->n, pStmt->url, sizeof(pStmt->url));
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDropXnodeStmt(SAstCreateContext* pCxt, const SToken* pXnode, bool force) {
  if (NULL == pXnode) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "xnode id should not be NULL or empty");
    goto _err;
  }
  CHECK_PARSER_STATUS(pCxt);
  SDropXnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_XNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->force = force;
  if (pXnode->type == TK_NK_STRING) {
    if (pXnode->n <= 2) {
      pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "xnode url should not be all be NULL");
        goto _err;
    }
    COPY_STRING_FORM_STR_TOKEN(pStmt->url, pXnode);
  } else if(pXnode->type == TK_NK_INTEGER) {
    pStmt->xnodeId = taosStr2Int32(pXnode->z, NULL, 10);
  } else {
    pCxt->errCode =
      generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "xnode id or url should not be all be NULL");
  }

  return (SNode*)pStmt;
_err:
  return NULL;
}

static SNode* createXnodeIdStmt(SAstCreateContext* pCxt, const SToken* pXnode, ENodeType nodeType) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pXnode) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "xnode id should not be NULL or empty");
    goto _err;
  }
  if (pXnode->type != TK_NK_INTEGER) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "xnode id should be an integer");
    goto _err;
  }

  SDrainXnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(nodeType, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->xnodeId = taosStr2Int32(pXnode->z, NULL, 10);
  if (pStmt->xnodeId <= 0) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "xnode id should be greater than 0");
    goto _err;
  }

  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDrainXnodeStmt(SAstCreateContext* pCxt, const SToken* pXnode) {
  return createXnodeIdStmt(pCxt, pXnode, QUERY_NODE_DRAIN_XNODE_STMT);
}

SNode* createUndrainXnodeStmt(SAstCreateContext* pCxt, const SToken* pXnode) {
  return createXnodeIdStmt(pCxt, pXnode, QUERY_NODE_UNDRAIN_XNODE_STMT);
}

SNode* createRestartXnodeStmt(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SRestartXnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RESTART_XNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createAlterXnodeStmt(SAstCreateContext* pCxt, const SToken* pToken, const SToken* pUser, const SToken* pPass) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterXnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_XNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (pToken != NULL) {
    pStmt->token = xCreateCowStr(pToken->n - 2, pToken->z + 1, true);
  }
  if (pUser != NULL && pPass != NULL) {
    if (pUser->n <= 2) {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "xnode user should not be NULL or empty");
      goto _err;
    }
    if (pPass->n <= 2) {
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "xnode password should not be NULL or empty");
      goto _err;
    }
    char buf[TSDB_XNODE_RESOURCE_NAME_LEN + 1] = {0};
    COPY_COW_STR_FROM_ID_TOKEN(pStmt->user, pUser);
    pStmt->pass = xCreateCowStr(pPass->n - 2, pPass->z + 1, true);
  }

  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

EXnodeResourceType setXnodeResourceType(SAstCreateContext* pCxt, const SToken* pResourceId) {
  CHECK_PARSER_STATUS(pCxt);
  const size_t TASK_LEN = 4;
  const size_t TASKS_LEN = 5;
  const size_t AGENT_LEN = 5;
  const size_t AGENTS_LEN = 6;
  const size_t JOB_LEN = 3;
  const size_t JOBS_LEN = 4;

  if (pResourceId->z[0] == '`') {
    if (strncmp(pResourceId->z + 1, "task", TASK_LEN) == 0 || strncmp(pResourceId->z + 1, "tasks", TASKS_LEN) == 0) {
      return XNODE_TASK;
    }
    if (strncmp(pResourceId->z + 1, "agent", AGENT_LEN) == 0 ||
        strncmp(pResourceId->z + 1, "agents", AGENTS_LEN) == 0) {
      return XNODE_AGENT;
    }
    if (strncmp(pResourceId->z + 1, "job", JOB_LEN) == 0 || strncmp(pResourceId->z + 1, "jobs", JOBS_LEN) == 0) {
      return XNODE_JOB;
    }

    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode resource type (task/agent) at: %s", pResourceId->z);
    goto _err;
  }
  if (strncmp(pResourceId->z, "task", TASK_LEN) == 0 || strncmp(pResourceId->z, "tasks", TASKS_LEN) == 0) {
    return XNODE_TASK;
  }
  if (strncmp(pResourceId->z, "agent", AGENT_LEN) == 0 || strncmp(pResourceId->z, "agents", AGENTS_LEN) == 0) {
    return XNODE_AGENT;
  }
  if (strncmp(pResourceId->z, "job", JOB_LEN) == 0 || strncmp(pResourceId->z, "jobs", JOBS_LEN) == 0) {
    return XNODE_JOB;
  }
  pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "Invalid xnode resource type (task/agent/job) at: %s", pResourceId->z);
  goto _err;

_err:
  return XNODE_UNKNOWN;
}
SNode* createXnodeSourceAsDsn(SAstCreateContext* pCxt, const SToken* pToken) {
  SXTaskSource* pSource = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_XNODE_TASK_SOURCE_OPT, (SNode**)&pSource);
  CHECK_MAKE_NODE(pSource);
  if (pToken == NULL || pToken->n <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode source dsn should not be NULL or empty");
    goto _err;
  }
  if (pToken->n > TSDB_XNODE_TASK_SOURCE_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode source dsn length: %d, max length: %d", pToken->n,
                                            TSDB_XNODE_TASK_SOURCE_LEN);
    goto _err;
  }
  pSource->source.type = XNODE_TASK_SOURCE_DSN;
  pCxt->errCode = copyCowStrFromStrToken(&pSource->source.cstr, pToken);
  CHECK_PARSER_STATUS(pCxt);
  if (pSource->source.cstr.ptr == NULL || pSource->source.cstr.len <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode source dsn should not be NULL or empty");
    goto _err;
  }
  return (SNode*)pSource;
_err:
  nodesDestroyNode((SNode*)pSource);
  return NULL;
}
SNode* createXnodeSourceAsDatabase(SAstCreateContext* pCxt, const SToken* pToken) {
  SXTaskSource* pSource = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_XNODE_TASK_SOURCE_OPT, (SNode**)&pSource);
  CHECK_MAKE_NODE(pSource);
  if (pToken == NULL || pToken->n <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode source database should not be NULL or empty");
    goto _err;
  }
  if (pToken->n > TSDB_XNODE_TASK_SOURCE_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode source database length: %d, max length: %d", pToken->n,
                                            TSDB_XNODE_TASK_SOURCE_LEN);
    goto _err;
  }
  pSource->source.type = XNODE_TASK_SOURCE_DATABASE;
  pCxt->errCode = copyCowStrFromIdToken(&pSource->source.cstr, pToken);
  CHECK_PARSER_STATUS(pCxt);
  if (pSource->source.cstr.ptr == NULL || pSource->source.cstr.len <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode source database should not be NULL or empty");
    goto _err;
  }
  return (SNode*)pSource;
_err:
  nodesDestroyNode((SNode*)pSource);
  return NULL;
}
SNode* createXnodeSourceAsTopic(SAstCreateContext* pCxt, const SToken* pToken) {
  SXTaskSource* pSource = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_XNODE_TASK_SOURCE_OPT, (SNode**)&pSource);
  CHECK_MAKE_NODE(pSource);
  if (pToken == NULL || pToken->n <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode source topic should not be NULL or empty");
    goto _err;
  }
  if (pToken->n > TSDB_TOPIC_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode source topic length: %d, max length: %d", pToken->n,
                                            TSDB_TOPIC_NAME_LEN);
    goto _err;
  }
  pSource->source.type = XNODE_TASK_SOURCE_TOPIC;
  pCxt->errCode = copyCowStrFromIdToken(&pSource->source.cstr, pToken);
  CHECK_PARSER_STATUS(pCxt);
  if (pSource->source.cstr.ptr == NULL || pSource->source.cstr.len <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode source topic should not be NULL or empty");
    goto _err;
  }
  return (SNode*)pSource;
_err:
  nodesDestroyNode((SNode*)pSource);
  return NULL;
}
SNode* createXnodeSinkAsDsn(SAstCreateContext* pCxt, const SToken* pToken) {
  SXTaskSink* pSink = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_XNODE_TASK_SINK_OPT, (SNode**)&pSink);
  CHECK_MAKE_NODE(pSink);
  if (pToken == NULL || pToken->n <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode sink dsn should not be NULL or empty");
    goto _err;
  }
  if (pToken->n > TSDB_XNODE_TASK_SINK_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode sink dsn length: %d, max length: %d", pToken->n,
                                            TSDB_XNODE_TASK_SINK_LEN);
    goto _err;
  }
  pSink->sink.type = XNODE_TASK_SINK_DSN;
  pCxt->errCode = copyCowStrFromStrToken(&pSink->sink.cstr, pToken);
  CHECK_PARSER_STATUS(pCxt);
  if (pSink->sink.cstr.ptr == NULL || pSink->sink.cstr.len <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "xnode sink dsn should not be NULL or empty");
    goto _err;
  }
  return (SNode*)pSink;
_err:
  nodesDestroyNode((SNode*)pSink);
  return NULL;
}
SNode* createXnodeSinkAsDatabase(SAstCreateContext* pCxt, const SToken* pToken) {
  SXTaskSink* pSink = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_XNODE_TASK_SINK_OPT, (SNode**)&pSink);
  CHECK_MAKE_NODE(pSink);
  if (pToken == NULL || pToken->n <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode sink database should not be NULL or empty");
    goto _err;
  }
  if (pToken->n > TSDB_XNODE_TASK_SINK_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode sink database length: %d, max length: %d", pToken->n,
                                            TSDB_XNODE_TASK_SINK_LEN);
    goto _err;
  }
  pSink->sink.type = XNODE_TASK_SINK_DATABASE;
  if (pToken->type == TK_NK_STRING) {
    pCxt->errCode = copyCowStrFromStrToken(&pSink->sink.cstr, pToken);
    CHECK_PARSER_STATUS(pCxt);
  } else if (pToken->type == TK_NK_ID) {
    pCxt->errCode = copyCowStrFromIdToken(&pSink->sink.cstr, pToken);
    CHECK_PARSER_STATUS(pCxt);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode sink database type: %d", pToken->type);
    goto _err;
  }

  if (pSink->sink.cstr.ptr == NULL || pSink->sink.cstr.len <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode sink database should not be NULL or empty");
    goto _err;
  }
  return (SNode*)pSink;
_err:
  nodesDestroyNode((SNode*)pSink);
  return NULL;
}

static int32_t parseXnodeResourceName(SAstCreateContext* pCxt, const SToken* pToken, EXnodeResourceType resourceType,
                                      char* name, int32_t capacity) {
  const char* resource = resourceType == XNODE_AGENT ? "agent" : "task";
  int32_t     maxLen = resourceType == XNODE_AGENT ? TSDB_XNODE_AGENT_NAME_LEN : TSDB_XNODE_TASK_NAME_LEN;
  // Reserve space for one byte beyond the limit and the terminator so truncation cannot hide overflow.
  if (capacity < maxLen + 2) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INTERNAL_ERROR,
                                   "Xnode %s name buffer capacity should be at least %d bytes", resource, maxLen + 2);
  }
  int32_t len = trimString(pToken->z, pToken->n, name, capacity);
  if (len <= 0 || len > maxLen) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                   "Xnode %s name length should be between 1 and %d bytes", resource, maxLen);
  }
  return TSDB_CODE_SUCCESS;
}

SNode* createXnodeTaskWithOptionsDirectly(SAstCreateContext* pCxt, const SToken* pResourceName, SNode* pSource,
                                          SNode* pSink, SNode* pNode) {
  SNode* pStmt = NULL;
  if (pResourceName == NULL) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode task name should not be NULL");
    goto _err;
  }
  if (pSource == NULL || pSink == NULL) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode task source and sink should not be NULL");
    goto _err;
  }
  if (nodeType(pSource) != QUERY_NODE_XNODE_TASK_SOURCE_OPT || nodeType(pSink) != QUERY_NODE_XNODE_TASK_SINK_OPT) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode task source and sink should be valid nodes");
    goto _err;
  }
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_XNODE_TASK_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  SCreateXnodeTaskStmt* pTaskStmt = (SCreateXnodeTaskStmt*)pStmt;
  if (pResourceName->type == TK_NK_STRING) {
    pCxt->errCode = parseXnodeResourceName(pCxt, pResourceName, XNODE_TASK, pTaskStmt->name, sizeof(pTaskStmt->name));
    CHECK_PARSER_STATUS(pCxt);
  } else if (pResourceName->type == TK_NK_ID) {
    COPY_STRING_FORM_STR_TOKEN(pTaskStmt->name, pResourceName);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Invalid xnode name type: %d",
                                            pResourceName->type);
    goto _err;
  }

  if (pSource != NULL) {
    SXTaskSource* source = (SXTaskSource*)(pSource);
    pTaskStmt->source = source;
  }
  if (pSink != NULL) {
    SXTaskSink* sink = (SXTaskSink*)(pSink);
    pTaskStmt->sink = sink;
  }
  if (pNode != NULL) {
    if (nodeType(pNode) == QUERY_NODE_XNODE_TASK_OPTIONS) {
      SXnodeTaskOptions* options = (SXnodeTaskOptions*)(pNode);
      pTaskStmt->options = options;
    }
  }
  return (SNode*)pTaskStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* createXnodeAgentWithOptionsDirectly(SAstCreateContext* pCxt, const SToken* pResourceName, SNode* pOptions) {
  SNode* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_XNODE_AGENT_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  SCreateXnodeAgentStmt* pAgentStmt = (SCreateXnodeAgentStmt*)pStmt;

  if (pResourceName->type == TK_NK_STRING) {
    pCxt->errCode = parseXnodeResourceName(pCxt, pResourceName, XNODE_AGENT, pAgentStmt->name, sizeof(pAgentStmt->name));
    CHECK_PARSER_STATUS(pCxt);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode agent name type: %d", pResourceName->type);
    goto _err;
  }

  if (pOptions != NULL && nodeType(pOptions) == QUERY_NODE_XNODE_TASK_OPTIONS) {
    pAgentStmt->options = (SXnodeTaskOptions*)pOptions;
  }
  return (SNode*)pAgentStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* createXnodeTaskWithOptions(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* pResourceName,
                                  SNode* pSource, SNode* pSink, SNode* pOptions) {
  SNode* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  if (resourceType != XNODE_TASK && (pSource != NULL || pSink != NULL)) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "FROM/TO is only valid for XNODE TASK");
    goto _err;
  }

  switch (resourceType) {
    case XNODE_TASK: {
      pStmt = createXnodeTaskWithOptionsDirectly(pCxt, pResourceName, pSource, pSink, pOptions);
      break;
    }
    case XNODE_AGENT: {
      pStmt = createXnodeAgentWithOptionsDirectly(pCxt, pResourceName, pOptions);
      break;
    }
    default:
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "Invalid xnode resource type: %d", resourceType);
      goto _err;
  }
  if (pStmt == NULL) {
    goto _err;
  }
  return pStmt;
_err:
  nodesDestroyNode(pSource);
  nodesDestroyNode(pSink);
  nodesDestroyNode(pOptions);
  return NULL;
}

SNode* createStartXnodeTaskStmt(SAstCreateContext* pCxt, const EXnodeResourceType resourceType, SToken* pIdOrName) {
  SNode* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  if (resourceType != XNODE_TASK) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode resource type: %d", resourceType);
    goto _err;
  }
  if (pIdOrName == NULL || (pIdOrName != NULL && pIdOrName->type != TK_NK_INTEGER && pIdOrName->type != TK_NK_STRING)) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode task id or name should be an integer or string");
    goto _err;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_START_XNODE_TASK_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  SStartXnodeTaskStmt* pTaskStmt = (SStartXnodeTaskStmt*)pStmt;
  if (pIdOrName->type == TK_NK_INTEGER) {
    pTaskStmt->tid = taosStr2Int32(pIdOrName->z, NULL, 10);
    if (pTaskStmt->tid <= 0) {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Task id should be greater than 0");
      goto _err;
    }
  } else {
    char buf[TSDB_XNODE_TASK_NAME_LEN + 2] = {0};
    pCxt->errCode = parseXnodeResourceName(pCxt, pIdOrName, XNODE_TASK, buf, sizeof(buf));
    CHECK_PARSER_STATUS(pCxt);
    pTaskStmt->name = xCreateCowStr(strlen(buf), buf, true);
    CHECK_OUT_OF_MEM(pTaskStmt->name.ptr);
  }

  return (SNode*)pTaskStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* createStopXnodeTaskStmt(SAstCreateContext* pCxt, const EXnodeResourceType resourceType, SToken* pIdOrName) {
  SNode* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  if (resourceType != XNODE_TASK) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "only stop task is supported, invalid resource type: %d", resourceType);
    goto _err;
  }
  if (pIdOrName != NULL && pIdOrName->type != TK_NK_INTEGER && pIdOrName->type != TK_NK_STRING) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode task id or name should be an integer or string");
    goto _err;
  }
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STOP_XNODE_TASK_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  SStopXnodeTaskStmt* pTaskStmt = (SStopXnodeTaskStmt*)pStmt;
  if (pIdOrName->type == TK_NK_INTEGER) {
    pTaskStmt->tid = taosStr2Int32(pIdOrName->z, NULL, 10);
    if (pTaskStmt->tid <= 0) {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Task id should be greater than 0");
      goto _err;
    }
  } else {
    char buf[TSDB_XNODE_TASK_NAME_LEN + 2] = {0};
    pCxt->errCode = parseXnodeResourceName(pCxt, pIdOrName, XNODE_TASK, buf, sizeof(buf));
    CHECK_PARSER_STATUS(pCxt);
    pTaskStmt->name = xCreateCowStr(strlen(buf), buf, true);
    CHECK_OUT_OF_MEM(pTaskStmt->name.ptr);
  }

  return (SNode*)pTaskStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* rebalanceXnodeJobWithOptionsDirectly(SAstCreateContext* pCxt, const SToken* pResourceId, SNode* pNode) {
  SNode* pStmt = NULL;
  if (pResourceId == NULL) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode job id should not be NULL");
    goto _err;
  }
  if (pNode == NULL) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode job options should not be NULL");
    goto _err;
  }
  if (pResourceId->type != TK_NK_INTEGER) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode job id should be an integer");
    goto _err;
  }
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REBALANCE_XNODE_JOB_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  SRebalanceXnodeJobStmt* pJobStmt = (SRebalanceXnodeJobStmt*)pStmt;
  char                    buf[TSDB_XNODE_RESOURCE_ID_LEN] = {0};
  COPY_STRING_FORM_ID_TOKEN(buf, pResourceId);
  pJobStmt->jid = taosStr2Int32(buf, NULL, 10);

  if (nodeType(pNode) == QUERY_NODE_XNODE_TASK_OPTIONS) {
    SXnodeTaskOptions* options = (SXnodeTaskOptions*)(pNode);
    // printXnodeTaskOptions(&options->opts);
    pJobStmt->options = options;
  }
  return (SNode*)pJobStmt;
_err:
  return NULL;
}

SNode* createRebalanceXnodeJobStmt(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* resourceId,
                                   SNode* pNodeOptions) {
  CHECK_PARSER_STATUS(pCxt);

  switch (resourceType) {
    case XNODE_JOB: {
      return rebalanceXnodeJobWithOptionsDirectly(pCxt, resourceId, pNodeOptions);
    }
    default:
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                  "Invalid xnode resource type: %d, rebalance only support job", resourceType);
      goto _err;
  }
_err:
  return NULL;
}

SNode* rebalanceXnodeJobWhereDirectly(SAstCreateContext* pCxt, SNode* pWhere) {
  int32_t code = 0;
  SNode*  pStmt = NULL;

  pCxt->errCode = nodesMakeNode(QUERY_NODE_REBALANCE_XNODE_JOB_WHERE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  SRebalanceXnodeJobWhereStmt* pJobStmt = (SRebalanceXnodeJobWhereStmt*)pStmt;
  pJobStmt->pWhere = pWhere;

  return (SNode*)pJobStmt;
_err:
  return NULL;
}

SNode* createRebalanceXnodeJobWhereStmt(SAstCreateContext* pCxt, EXnodeResourceType resourceType, SNode* pWhere) {
  CHECK_PARSER_STATUS(pCxt);

  switch (resourceType) {
    case XNODE_JOB: {
      return rebalanceXnodeJobWhereDirectly(pCxt, pWhere);
    }
    default:
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                  "Invalid xnode resource type: %d, rebalance only support job", resourceType);
      goto _err;
  }
_err:
  return NULL;
}

SNode* updateXnodeTaskWithOptionsDirectly(SAstCreateContext* pCxt, const SToken* pResIdOrName, SNode* pSource,
                                          SNode* pSink, SNode* pNode) {
  SNode* pStmt = NULL;

  if ((pSource != NULL && nodeType(pSource) != QUERY_NODE_XNODE_TASK_SOURCE_OPT) ||
      (pSink != NULL && nodeType(pSink) != QUERY_NODE_XNODE_TASK_SINK_OPT)) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode task source and sink should be valid nodes");
    goto _err;
  }
  if (pSource == NULL && pSink == NULL && pNode == NULL) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode task source, sink, and with options can't all be NULL");
    goto _err;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_UPDATE_XNODE_TASK_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  SUpdateXnodeTaskStmt* pTaskStmt = (SUpdateXnodeTaskStmt*)pStmt;
  if (pResIdOrName->type == TK_NK_INTEGER) {
    pTaskStmt->tid = taosStr2Int32(pResIdOrName->z, NULL, 10);
  } else {
    char buf[TSDB_XNODE_TASK_NAME_LEN + 2] = {0};
    pCxt->errCode = parseXnodeResourceName(pCxt, pResIdOrName, XNODE_TASK, buf, sizeof(buf));
    CHECK_PARSER_STATUS(pCxt);
    pTaskStmt->name = xCreateCowStr(strlen(buf), buf, true);
    CHECK_OUT_OF_MEM(pTaskStmt->name.ptr);
  }

  if (pSource != NULL) {
    SXTaskSource* source = (SXTaskSource*)(pSource);
    pTaskStmt->source = source;
  }
  if (pSink != NULL) {
    SXTaskSink* sink = (SXTaskSink*)(pSink);
    pTaskStmt->sink = sink;
  }
  if (pNode != NULL) {
    if (nodeType(pNode) == QUERY_NODE_XNODE_TASK_OPTIONS) {
      SXnodeTaskOptions* options = (SXnodeTaskOptions*)(pNode);
      pTaskStmt->options = options;
    }
  }
  return (SNode*)pTaskStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* alterXnodeJobWithOptionsDirectly(SAstCreateContext* pCxt, const SToken* pResourceName, SNode* pNode) {
  SNode* pStmt = NULL;
  if (pResourceName == NULL) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode job id should not be NULL");
    goto _err;
  }
  if (pNode == NULL) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode job options should not be NULL");
    goto _err;
  }
  if (pResourceName->type != TK_NK_INTEGER) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode job id should be integer");
    goto _err;
  }
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_XNODE_JOB_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  SAlterXnodeJobStmt* pJobStmt = (SAlterXnodeJobStmt*)pStmt;
  char                buf[TSDB_XNODE_RESOURCE_ID_LEN] = {0};
  COPY_STRING_FORM_ID_TOKEN(buf, pResourceName);
  pJobStmt->jid = taosStr2Int32(buf, NULL, 10);

  if (nodeType(pNode) == QUERY_NODE_XNODE_TASK_OPTIONS) {
    SXnodeTaskOptions* options = (SXnodeTaskOptions*)(pNode);
    pJobStmt->options = options;
  }
  return (SNode*)pJobStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* alterXnodeAgentWithOptionsDirectly(SAstCreateContext* pCxt, const SToken* pResIdOrName, SNode* pNode) {
  SNode* pStmt = NULL;
  if (NULL == pNode) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode alter agent options can't be null");
    goto _err;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_XNODE_AGENT_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  SAlterXnodeAgentStmt* pAgentStmt = (SAlterXnodeAgentStmt*)pStmt;
  if (pResIdOrName->type == TK_NK_INTEGER) {
    pAgentStmt->id = taosStr2Int32(pResIdOrName->z, NULL, 10);
  } else {
    char buf[TSDB_XNODE_AGENT_NAME_LEN + 2] = {0};
    pCxt->errCode = parseXnodeResourceName(pCxt, pResIdOrName, XNODE_AGENT, buf, sizeof(buf));
    CHECK_PARSER_STATUS(pCxt);
    pAgentStmt->name = xCreateCowStr(strlen(buf), buf, true);
    CHECK_OUT_OF_MEM(pAgentStmt->name.ptr);
  }

  if (nodeType(pNode) == QUERY_NODE_XNODE_TASK_OPTIONS) {
    SXnodeTaskOptions* options = (SXnodeTaskOptions*)(pNode);
    pAgentStmt->options = options;
  }

  return (SNode*)pAgentStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* alterXnodeTaskWithOptions(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* pResIdOrName,
                                 SNode* pSource, SNode* pSink, SNode* pNode) {
  SNode* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  if (resourceType != XNODE_TASK && (pSource != NULL || pSink != NULL)) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "FROM/TO is only valid for XNODE TASK");
    goto _err;
  }

  switch (resourceType) {
    case XNODE_TASK: {
      pStmt = updateXnodeTaskWithOptionsDirectly(pCxt, pResIdOrName, pSource, pSink, pNode);
      break;
    }
    case XNODE_AGENT: {
      pStmt = alterXnodeAgentWithOptionsDirectly(pCxt, pResIdOrName, pNode);
      break;
    }
    case XNODE_JOB: {
      pStmt = alterXnodeJobWithOptionsDirectly(pCxt, pResIdOrName, pNode);
      break;
    }
    default:
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "Invalid xnode resource type: %d", resourceType);
      goto _err;
  }

  if (pStmt == NULL) {
    goto _err;
  }
  return pStmt;
_err:
  nodesDestroyNode(pSource);
  nodesDestroyNode(pSink);
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* dropXnodeResource(SAstCreateContext* pCxt, EXnodeResourceType resourceType, SToken* pResourceName) {
  SNode* pStmt = NULL;
  char   buf[TSDB_XNODE_RESOURCE_NAME_LEN + 2] = {0};

  CHECK_PARSER_STATUS(pCxt);
  if (pResourceName == NULL || pResourceName->n <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Xnode resource name should not be NULL or empty");
    goto _err;
  }
  if (pResourceName->n > TSDB_XNODE_RESOURCE_NAME_LEN &&
      !(pResourceName->type == TK_NK_STRING && (resourceType == XNODE_TASK || resourceType == XNODE_AGENT))) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Invalid xnode resource name length: %d, max length: %d", pResourceName->n,
                                            TSDB_XNODE_RESOURCE_NAME_LEN);
    goto _err;
  }
  switch (resourceType) {
    case XNODE_TASK:
      pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_XNODE_TASK_STMT, (SNode**)&pStmt);
      CHECK_MAKE_NODE(pStmt);
      SDropXnodeTaskStmt* pTaskStmt = (SDropXnodeTaskStmt*)pStmt;

      if (pResourceName->type == TK_NK_STRING) {
        pCxt->errCode = parseXnodeResourceName(pCxt, pResourceName, XNODE_TASK, buf, sizeof(buf));
        CHECK_PARSER_STATUS(pCxt);
        pTaskStmt->name = taosStrndupi(buf, sizeof(buf));
        CHECK_OUT_OF_MEM(pTaskStmt->name);
      } else if (pResourceName->type == TK_NK_ID) {
        COPY_STRING_FORM_ID_TOKEN(buf, pResourceName);
        pTaskStmt->name = taosStrndupi(buf, sizeof(buf));
      } else if (pResourceName->type == TK_NK_INTEGER) {
        pTaskStmt->id = taosStr2Int32(pResourceName->z, NULL, 10);
      } else {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "Invalid xnode job id type: %d", pResourceName->type);
        goto _err;
      }
      break;
    case XNODE_AGENT:
      pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_XNODE_AGENT_STMT, (SNode**)&pStmt);
      CHECK_MAKE_NODE(pStmt);
      SDropXnodeAgentStmt* pDropAgent = (SDropXnodeAgentStmt*)pStmt;

      if (pResourceName->type == TK_NK_STRING) {
        pCxt->errCode = parseXnodeResourceName(pCxt, pResourceName, XNODE_AGENT, buf, sizeof(buf));
        CHECK_PARSER_STATUS(pCxt);
        pDropAgent->name = taosStrndupi(buf, sizeof(buf));
        CHECK_OUT_OF_MEM(pDropAgent->name);
      } else if (pResourceName->type == TK_NK_ID) {
        COPY_STRING_FORM_ID_TOKEN(buf, pResourceName);
        pDropAgent->name = taosStrndupi(buf, sizeof(buf));
      } else if (pResourceName->type == TK_NK_INTEGER) {
        pDropAgent->id = taosStr2Int32(pResourceName->z, NULL, 10);
      } else {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "Invalid xnode agent id type: %d", pResourceName->type);
        goto _err;
      }
      break;
    case XNODE_JOB:
      pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_XNODE_JOB_STMT, (SNode**)&pStmt);
      CHECK_MAKE_NODE(pStmt);
      SDropXnodeJobStmt* pJobStmt = (SDropXnodeJobStmt*)pStmt;

      if (pResourceName->type == TK_NK_STRING) {
        pJobStmt->jid = taosStr2Int32(pResourceName->z, NULL, 10);
      } else if (pResourceName->type == TK_NK_INTEGER) {
        pJobStmt->jid = taosStr2Int32(pResourceName->z, NULL, 10);
      } else {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "Invalid xnode job id type: %d", pResourceName->type);
        goto _err;
      }
      break;
    default:
      break;
  }
  return (SNode*)pStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

SNode* dropXnodeResourceWhere(SAstCreateContext* pCxt, EXnodeResourceType resourceType, SNode* pWhere) {
  CHECK_PARSER_STATUS(pCxt);
  SDropXnodeJobStmt* pStmt = NULL;
  switch (resourceType) {
    case XNODE_TASK:
    case XNODE_AGENT:
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "Xnode only drop xnode job where ... support");
      goto _err;
    case XNODE_JOB:
      pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_XNODE_JOB_STMT, (SNode**)&pStmt);
      CHECK_MAKE_NODE(pStmt);
      pStmt->pWhere = pWhere;
      break;
    default:
      break;
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pWhere);
  return NULL;
}

SNode* createDefaultXnodeTaskOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SXnodeTaskOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_XNODE_TASK_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  return (SNode*)pOptions;
_err:
  return NULL;
}

static char   TRIGGER[8] = "trigger";
static SToken TRIGGER_TOKEN = {
    .n = 7,
    .type = TK_NK_ID,
    .z = TRIGGER,
};
SToken* createTriggerToken() { return &TRIGGER_TOKEN; }

SNode*  setXnodeTaskOption(SAstCreateContext* pCxt, SNode* pTaskOptions, SToken* pKey, SToken* pVal) {
  CHECK_PARSER_STATUS(pCxt);
  if (pTaskOptions == NULL) {
    pTaskOptions = createDefaultXnodeTaskOptions(pCxt);
    if (pTaskOptions == NULL) {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Xnode task options should not be NULL");
      goto _err;
    }
  }
  SXnodeTaskOptions* pOptions = (SXnodeTaskOptions*)pTaskOptions;
  char               key[TSDB_COL_NAME_LEN] = {0};
  if (pKey == NULL) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Option name for xnode should not be empty");
    goto _err;
  }
  TRIM_STRING_FORM_ID_TOKEN(key, pKey);

  if (strlen(key) == 0) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Option name for xnode should not be empty");
    goto _err;
  }
  char via[TSDB_COL_NAME_LEN] = {0};
  char buf[TSDB_XNODE_TASK_OPTIONS_MAX_NUM] = {0};
  if (strcmp(key, "trigger") == 0) {
    if (pVal->type == TK_NK_STRING) {
      (void)trimString(pVal->z, pVal->n, pOptions->trigger, sizeof(pOptions->trigger));
      pOptions->triggerLen = pVal->n == 2 ? 1 : pVal->n - 2;
    } else {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Option trigger must be string");
      goto _err;
    }
  } else if (strcmp(key, "parser") == 0 || strcmp(key, "transform") == 0) {
    if (pVal->type == TK_NK_STRING) {
      if (pOptions->parser) {
        taosMemFreeClear(pOptions->parser);
      }
      int32_t parserCapacity = pVal->n - 2;
      pOptions->parser = taosMemoryCalloc(1, parserCapacity + 1);
      CHECK_OUT_OF_MEM(pOptions->parser);
      pOptions->parserLen = trimString(pVal->z, pVal->n, pOptions->parser, parserCapacity + 1);
      if (pOptions->parserLen > TSDB_XNODE_TASK_PARSER_MAX_LEN) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_MND_XNODE_TASK_PARSER_TOO_LONG,
                                                "Option parser must be string with length <= %d",
                                                TSDB_XNODE_TASK_PARSER_MAX_LEN);
        goto _err;
      }
    } else {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Option parser must be string");
      goto _err;
    }
  } else if (strcmp(key, "health") == 0) {
    if (pVal->type == TK_NK_STRING) {
      (void)trimString(pVal->z, pVal->n, pOptions->health, sizeof(pOptions->health));
      pOptions->healthLen = pVal->n == 2 ? 1 : pVal->n - 2;
    } else {
      pCxt->errCode =
          generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Option health must be string");
      goto _err;
    }
  } else if (strcmp(key, "via") == 0) {
    switch (pVal->type) {
      case TK_NK_STRING:
        (void)trimString(pVal->z, pVal->n, via, sizeof(via));
        pOptions->via = taosStr2Int32(via, NULL, 10);
        if (pOptions->via <= 0) {
          pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                   "Invalid xnode task option via: %s", pVal->z);
          goto _err;
        }
        break;
      case TK_NK_INTEGER:
        pOptions->via = taosStr2Int32(pVal->z, NULL, 10);
        break;
      default:
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Invalid xnode task option: %s", key);
    }
  } else {
    if (pOptions->optionsNum < TSDB_XNODE_TASK_OPTIONS_MAX_NUM) {
      char* pKeyVal = NULL;
      if (pVal != NULL) {
        parserDebug("key value length expected: %d, actual: %d\n", pKey->n + pVal->n + 2, pKey->n + pVal->n);
        pKeyVal = taosMemoryMalloc(pKey->n + pVal->n + 2);
        memset(pKeyVal, 0, pKey->n + pVal->n + 2);

        CHECK_OUT_OF_MEM(pKeyVal);
        size_t pos = strlen(key);
        memcpy(pKeyVal, key, pos);
        pKeyVal[pos] = '=';  // Add '=' after the key
        pos++;

        if (pVal->type == TK_NK_STRING) {
          (void)trimString(pVal->z, pVal->n, pKeyVal + pos, pVal->n + 1);
        } else {
          TAOS_STRNCPY(pKeyVal + pos, pVal->z, TMIN(pVal->n, pKey->n + pVal->n + 2 - pos - 1));
          pKeyVal[pos + pVal->n] = '\0';
        }
      } else {
        size_t keyLen = strlen(key);
        pKeyVal = taosMemoryMalloc(keyLen + 1);
        memset(pKeyVal, 0, keyLen + 1);
        CHECK_OUT_OF_MEM(pKeyVal);
        memcpy(pKeyVal, key, keyLen);
      }
      pOptions->options[pOptions->optionsNum] = pKeyVal;
      pOptions->optionsNum++;
    } else {
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                               "reaches max options number(%d) %s", pOptions->optionsNum, key);
      goto _err;
    }
  }
  return pTaskOptions;
_err:
  nodesDestroyNode(pTaskOptions);
  return NULL;
}

SNode* createXnodeTaskJobWithOptions(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* pTidToken,
                                     SNode* pNodeOptions) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* pStmt = NULL;

  switch (resourceType) {
    case XNODE_JOB: {
      if (pTidToken == NULL || pTidToken->n <= 0) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "Xnode job task id should not be NULL or empty");
        goto _err;
      }
      if (pNodeOptions == NULL || nodeType(pNodeOptions) != QUERY_NODE_XNODE_TASK_OPTIONS) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "Xnode job options should not be NULL or empty");
        goto _err;
      }
      pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_XNODE_JOB_STMT, &pStmt);
      CHECK_MAKE_NODE(pStmt);
      SCreateXnodeJobStmt* pJobStmt = (SCreateXnodeJobStmt*)pStmt;
      pJobStmt->options = (SXnodeTaskOptions*)pNodeOptions;
      pJobStmt->tid = taosStr2Int32(pTidToken->z, NULL, 10);
      break;
    }
    default:
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "Invalid xnode resource type: %d with ON clause", resourceType);
      goto _err;
  }
  return pStmt;
_err:
  if (pStmt != NULL) {
    nodesDestroyNode(pStmt);
  }
  return NULL;
}

EPrivType xnodeResourceToPrivType(SAstCreateContext* pCxt, SToken* pResourceId, EPrivType privType) {
  CHECK_PARSER_STATUS(pCxt);
  const size_t TASK_LEN = 4;
  const size_t TASKS_LEN = 5;

  if (pResourceId->z[0] == '`') {
    if ((pResourceId->n == (2 + TASK_LEN) && strncmp(pResourceId->z + 1, "task", TASK_LEN) == 0) ||
        (pResourceId->n == (2 + TASKS_LEN) && strncmp(pResourceId->z + 1, "tasks", TASKS_LEN) == 0)) {
      return privType;
    }
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "Syntax error: Invalid grant xnode resource type at: %s", pResourceId->z);
    goto _err;
  }
  if ((pResourceId->n == TASK_LEN && strncmp(pResourceId->z, "task", TASK_LEN) == 0) ||
      (pResourceId->n == TASKS_LEN && strncmp(pResourceId->z, "tasks", TASKS_LEN) == 0)) {
    return privType;
  }
  pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "Syntax error: Invalid grant xnode resource type at: %s", pResourceId->z);

_err:
  return PRIV_TYPE_UNKNOWN;
}

SPrivLevelArgs xnodeTaskObjPrivLevelSet(SAstCreateContext* pCxt, SToken* resId, SPrivLevelArgs privLevelArgs) {
  (void)xnodeResourceToPrivType(pCxt, resId, PRIV_TYPE_UNKNOWN);
  CHECK_PARSER_STATUS(pCxt);

_err:
  return privLevelArgs;
}

SNode* createEncryptKeyStmt(SAstCreateContext* pCxt, const SToken* pValue) {
  SToken config;
  config.type = TK_NK_STRING;
  config.z = "\"encrypt_key\"";
  config.n = strlen(config.z);
  return createAlterDnodeStmt(pCxt, NULL, &config, pValue);
}

SNode* createAlterEncryptKeyStmt(SAstCreateContext* pCxt, int8_t keyType, const SToken* pValue) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterEncryptKeyStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_ENCRYPT_KEY_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->keyType = keyType;
  if (NULL != pValue) {
    (void)trimString(pValue->z, pValue->n, pStmt->newKey, sizeof(pStmt->newKey));
  }

  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createAlterKeyExpirationStmt(SAstCreateContext* pCxt, const SToken* pDays, const SToken* pStrategy) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterKeyExpirationStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_KEY_EXPIRATION_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  if (NULL != pDays) {
    pStmt->days = taosStr2Int32(pDays->z, NULL, 10);
  }
  if (NULL != pStrategy) {
    (void)trimString(pStrategy->z, pStrategy->n, pStmt->strategy, sizeof(pStmt->strategy));
  }

  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createRealTableNodeForIndexName(SAstCreateContext* pCxt, SToken* pDbName, SToken* pIndexName) {
  if (!checkIndexName(pCxt, pIndexName)) {
    return NULL;
  }
  return createRealTableNode(pCxt, pDbName, pIndexName, NULL);
}

SNode* createCreateIndexStmt(SAstCreateContext* pCxt, EIndexType type, bool ignoreExists, SNode* pIndexName,
                             SNode* pRealTable, SNodeList* pCols, SNode* pOptions) {
  CHECK_PARSER_STATUS(pCxt);
#ifdef TD_ENTERPRISE
  if (((SRealTableNode*)pRealTable)->numPathSegments >= 3) {
    pCxt->errCode = TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED;
    nodesDestroyNode(pIndexName);
    nodesDestroyNode(pRealTable);
    nodesDestroyList(pCols);
    nodesDestroyNode(pOptions);
    return NULL;
  }
#endif
  SCreateIndexStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_INDEX_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->indexType = type;
  pStmt->ignoreExists = ignoreExists;

  SRealTableNode* pFullTable = (SRealTableNode*)pRealTable;
  if (strlen(pFullTable->table.dbName) == 0) {
    // no db specified,
    if (pCxt->pQueryCxt->db == NULL) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_DB_NOT_SPECIFIED);
      CHECK_PARSER_STATUS(pCxt);
    } else {
      snprintf(pStmt->indexDbName, sizeof(pStmt->indexDbName), "%s", pCxt->pQueryCxt->db);
    }
  } else {
    snprintf(pStmt->indexDbName, sizeof(pStmt->indexDbName), "%s", pFullTable->table.dbName);
  }
  snprintf(pStmt->indexName, sizeof(pStmt->indexName), "%s", ((SColumnNode*)pIndexName)->colName);
  snprintf(pStmt->dbName, sizeof(pStmt->dbName), "%s", ((SRealTableNode*)pRealTable)->table.dbName);
  snprintf(pStmt->tableName, sizeof(pStmt->tableName), "%s", ((SRealTableNode*)pRealTable)->table.tableName);
  nodesDestroyNode(pIndexName);
  nodesDestroyNode(pRealTable);
  pStmt->pCols = pCols;
  pStmt->pOptions = (SIndexOptions*)pOptions;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pIndexName);
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pOptions);
  nodesDestroyList(pCols);
  return NULL;
}

SNode* createIndexOption(SAstCreateContext* pCxt, SNodeList* pFuncs, SNode* pInterval, SNode* pOffset, SNode* pSliding,
                         SNode* pStreamOptions) {
  CHECK_PARSER_STATUS(pCxt);
  SIndexOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_INDEX_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->pFuncs = pFuncs;
  pOptions->pInterval = pInterval;
  pOptions->pOffset = pOffset;
  pOptions->pSliding = pSliding;
  pOptions->pStreamOptions = pStreamOptions;
  return (SNode*)pOptions;
_err:
  nodesDestroyNode(pInterval);
  nodesDestroyNode(pOffset);
  nodesDestroyNode(pSliding);
  nodesDestroyNode(pStreamOptions);
  return NULL;
}

SNode* createDropIndexStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pIndexName) {
  CHECK_PARSER_STATUS(pCxt);
  SDropIndexStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_INDEX_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->ignoreNotExists = ignoreNotExists;
  snprintf(pStmt->indexDbName, sizeof(pStmt->indexDbName), "%s", ((SRealTableNode*)pIndexName)->table.dbName);
  snprintf(pStmt->indexName, sizeof(pStmt->indexName), "%s", ((SRealTableNode*)pIndexName)->table.tableName);
  nodesDestroyNode(pIndexName);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pIndexName);
  return NULL;
}

SNode* createCreateComponentNodeStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateComponentNodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDropComponentNodeStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId) {
  CHECK_PARSER_STATUS(pCxt);
  SDropComponentNodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createRestoreComponentNodeStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId,
                                      int32_t parallel) {
  CHECK_PARSER_STATUS(pCxt);
  SRestoreComponentNodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);
  pStmt->vgId = 0;
  // parallel: upper limit on the number of vnodes restored in parallel, 0 means no limit (backward compatible)
  pStmt->parallel = parallel;
  parserDebug("createRestoreComponentNodeStmt: type:%d dnodeId:%d vgId:%d parallel:%d", type, pStmt->dnodeId,
              pStmt->vgId, pStmt->parallel);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createRestoreComponentNodeStmtWithVgId(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId, const SToken* pVgId) {
  // The ON VGROUP variant does not support the parallel argument; pass 0 to keep backward compatibility
  SRestoreComponentNodeStmt* pStmt = (SRestoreComponentNodeStmt*)createRestoreComponentNodeStmt(pCxt, type, pDnodeId, 0);
  if (pStmt == NULL) {
    return NULL;
  }

  pStmt->vgId = taosStr2Int32(pVgId->z, NULL, 10);
  return (SNode*)pStmt;
}

SNode* createCreateTopicStmtUseQuery(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName, SNode* pQuery, bool reload) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTopicName(pCxt, pTopicName));
  SCreateTopicStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TOPIC_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->topicName, pTopicName);
  pStmt->ignoreExists = ignoreExists;
  pStmt->pQuery = pQuery;
  pStmt->reload = reload;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pQuery);
  return NULL;
}

SNode* createCqTopicStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName) {
  SCreateTopicStmt* pStmt = (SCreateTopicStmt*)createCreateTopicStmtUseQuery(pCxt, ignoreExists, pTopicName, NULL, false);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pCqOptions = taosMemoryCalloc(1, sizeof(*pStmt->pCqOptions));
  CHECK_OUT_OF_MEM(pStmt->pCqOptions);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* setCqTopicOption(SAstCreateContext* pCxt, SNode* pNode, SCqTopicOption option) {
  CHECK_PARSER_STATUS(pCxt);
  SCqTopicOptions* pOptions = ((SCreateTopicStmt*)pNode)->pCqOptions;
  SNode** ppValue = NULL;
  switch (option.kind) {
    case CQ_TOPIC_OPTION_TYPE:
      ppValue = &pOptions->pType;
      if (0 != strcasecmp(((SValueNode*)option.pValue)->literal, "cq")) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "Continuous query topic type must be cq");
        goto _err;
      }
      break;
    case CQ_TOPIC_OPTION_START:
      ppValue = &pOptions->pStart;
      break;
    case CQ_TOPIC_OPTION_END:
      ppValue = &pOptions->pEnd;
      break;
    case CQ_TOPIC_OPTION_INTERVAL:
      ppValue = &pOptions->pInterval;
      break;
    case CQ_TOPIC_OPTION_DELAY:
      ppValue = &pOptions->pDelay;
      break;
  }

  if (NULL != *ppValue) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "Duplicate continuous query topic option");
    goto _err;
  }
  *ppValue = option.pValue;
  return pNode;
_err:
  parserError("failed to parse continuous query topic option, kind:%d, code:%s", option.kind, tstrerror(pCxt->errCode));
  nodesDestroyNode(option.pValue);
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* beginCqTopicQuery(SAstCreateContext* pCxt, SNode* pNode, const SToken* pAs) {
  CHECK_PARSER_STATUS(pCxt);
  SCreateTopicStmt* pStmt = (SCreateTopicStmt*)pNode;
  const SCqTopicOptions* pOptions = pStmt->pCqOptions;
  if (NULL == pOptions->pType || NULL == pOptions->pStart || NULL == pOptions->pInterval || NULL == pOptions->pDelay) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "Continuous query topic requires type, start, interval and delay");
    goto _err;
  }
  const char* pStart = pAs->z + pAs->n;
  while (isspace((unsigned char)*pStart)) {
    ++pStart;
  }
  if (NULL == pCxt->pQueryCxt->pOriginalSql) {
    pStmt->pQuerySql = taosStrdup(pStart);
    CHECK_OUT_OF_MEM(pStmt->pQuerySql);
  }
  pCxt->cqQueryBodyPos = pStart - pCxt->pQueryCxt->pSql;
  pCxt->cqQuery = true;
  return pNode;
_err:
  parserError("failed to validate continuous query topic options, code:%s", tstrerror(pCxt->errCode));
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* finishCqTopicStmt(SAstCreateContext* pCxt, SNode* pNode, SNode* pQuery) {
  SCreateTopicStmt* pStmt = (SCreateTopicStmt*)pNode;
  pCxt->cqQuery = false;
  CHECK_PARSER_STATUS(pCxt);
  const char* pOriginalSql = pCxt->pQueryCxt->pOriginalSql;
  if (pCxt->statementEnd < pCxt->cqQueryBodyPos ||
      (NULL != pOriginalSql && pCxt->statementEnd > pCxt->pQueryCxt->sqlLen)) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "Invalid continuous query statement boundary");
    goto _err;
  }
  size_t queryLen = pCxt->statementEnd - pCxt->cqQueryBodyPos;
  if (NULL != pOriginalSql) {
    pStmt->pQuerySql = taosStrndup(pOriginalSql + pCxt->cqQueryBodyPos, queryLen);
    CHECK_OUT_OF_MEM(pStmt->pQuerySql);
  } else {
    pStmt->pQuerySql[queryLen] = '\0';
  }
  pStmt->pQuery = pQuery;
  parserDebug("parsed continuous query topic, hasEnd:%d, queryLen:%" PRIzu, NULL != pStmt->pCqOptions->pEnd,
              queryLen);
  return pNode;
_err:
  parserError("failed to construct continuous query topic, code:%s", tstrerror(pCxt->errCode));
  nodesDestroyNode(pQuery);
  nodesDestroyNode(pNode);
  return NULL;
}

SNode* createCreateTopicStmtUseDb(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName, SToken* pSubDbName,
                                  int8_t withMeta) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTopicName(pCxt, pTopicName));
  CHECK_NAME(checkDbName(pCxt, pSubDbName, true));
  SCreateTopicStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TOPIC_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->topicName, pTopicName);
  pStmt->ignoreExists = ignoreExists;
  COPY_STRING_FORM_ID_TOKEN(pStmt->subDbName, pSubDbName);
  pStmt->withMeta = withMeta;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCreateTopicStmtUseTable(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName, SNode* pRealTable,
                                     int8_t withMeta, SNode* pWhere) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTopicName(pCxt, pTopicName));
  SCreateTopicStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TOPIC_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->topicName, pTopicName);
  pStmt->ignoreExists = ignoreExists;
  pStmt->withMeta = withMeta;
  pStmt->pWhere = pWhere;

  tstrncpy(pStmt->subDbName, ((SRealTableNode*)pRealTable)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->subSTbName, ((SRealTableNode*)pRealTable)->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pWhere);
  return NULL;
}

SNode* createDropTopicStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pTopicName, bool force) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTopicName(pCxt, pTopicName));
  SDropTopicStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_TOPIC_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->topicName, pTopicName);
  pStmt->ignoreNotExists = ignoreNotExists;
  pStmt->force = force;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createSeekTopicStmt(SAstCreateContext* pCxt, SToken* pTopicName, SNode* pTime) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTopicName(pCxt, pTopicName));
  SSeekTopicStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SEEK_TOPIC_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->topicName, pTopicName);
  pStmt->pTime = pTime;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pTime);
  return NULL;
}

SNode* createDropCGroupStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pCGroupId, SToken* pTopicName,
                            bool force) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTopicName(pCxt, pTopicName));
  CHECK_NAME(checkCGroupName(pCxt, pCGroupId));
  SDropCGroupStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_CGROUP_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->ignoreNotExists = ignoreNotExists;
  pStmt->force = force;
  COPY_STRING_FORM_ID_TOKEN(pStmt->topicName, pTopicName);
  COPY_STRING_FORM_ID_TOKEN(pStmt->cgroup, pCGroupId);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createAlterClusterStmt(SAstCreateContext* pCxt, const SToken* pConfig, const SToken* pValue) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterClusterStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_CLUSTER_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  (void)trimString(pConfig->z, pConfig->n, pStmt->config, sizeof(pStmt->config));
  if (NULL != pValue) {
    (void)trimString(pValue->z, pValue->n, pStmt->value, sizeof(pStmt->value));
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createAlterLocalStmt(SAstCreateContext* pCxt, const SToken* pConfig, const SToken* pValue) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterLocalStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_LOCAL_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  (void)trimString(pConfig->z, pConfig->n, pStmt->config, sizeof(pStmt->config));
  if (NULL != pValue) {
    (void)trimString(pValue->z, pValue->n, pStmt->value, sizeof(pStmt->value));
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createSetTimezoneStmt(SAstCreateContext* pCxt, const SToken* pTimezone) {
  CHECK_PARSER_STATUS(pCxt);
  SSetTimezoneStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SET_TIMEZONE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  (void)trimString(pTimezone->z, pTimezone->n, pStmt->timezone, sizeof(pStmt->timezone));
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createSetFirstDayOfWeekStmt(SAstCreateContext* pCxt, const SToken* pVal) {
  CHECK_PARSER_STATUS(pCxt);
  SSetFirstDayOfWeekStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  int64_t val = taosStr2Int64(pVal->z, NULL, 10);
  if (val < 0 || val > 6) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_FIRST_DAY_OF_WEEK,
                                "Invalid firstDayOfWeek: %.*s, must be 0-6", pVal->n, pVal->z);
    goto _err;
  }
  pStmt->firstDayOfWeek = (int8_t)val;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createDefaultExplainOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SExplainOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXPLAIN_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->verbose = TSDB_DEFAULT_EXPLAIN_VERBOSE;
  pOptions->ratio = TSDB_DEFAULT_EXPLAIN_RATIO;
  return (SNode*)pOptions;
_err:
  return NULL;
}

SNode* setExplainVerbose(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pVal) {
  CHECK_PARSER_STATUS(pCxt);
  ((SExplainOptions*)pOptions)->verbose = (0 == strncasecmp(pVal->z, "true", pVal->n));
  return pOptions;
_err:
  return NULL;
}

SNode* setExplainRatio(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pVal) {
  CHECK_PARSER_STATUS(pCxt);
  ((SExplainOptions*)pOptions)->ratio = taosStr2Double(pVal->z, NULL);
  return pOptions;
_err:
  return NULL;
}

SNode* createExplainStmt(SAstCreateContext* pCxt, bool analyze, SNode* pOptions, SNode* pQuery) {
  CHECK_PARSER_STATUS(pCxt);
  SExplainStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXPLAIN_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->analyze = analyze;
  pStmt->pOptions = (SExplainOptions*)pOptions;
  pStmt->pQuery = pQuery;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pOptions);
  nodesDestroyNode(pQuery);
  return NULL;
}

SNode* createDescribeStreamStmt(SAstCreateContext* pCxt, SNode* pCreate) {
  CHECK_PARSER_STATUS(pCxt);
  SDescribeStreamStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DESCRIBE_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pCreate = pCreate;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pCreate);
  return NULL;
}

SNode* createDescribeStmt(SAstCreateContext* pCxt, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SDescribeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DESCRIBE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  SRealTableNode* pReal = (SRealTableNode*)pRealTable;
  tstrncpy(pStmt->dbName, pReal->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->tableName, pReal->table.tableName, TSDB_TABLE_NAME_LEN);
  pStmt->numPathSegments = pReal->numPathSegments;
  (void)memcpy(pStmt->extSeg, pReal->extSeg, sizeof(pStmt->extSeg));
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createResetQueryCacheStmt(SAstCreateContext* pCxt, const SToken* pExtSourceName) {
  CHECK_PARSER_STATUS(pCxt);
  SResetQueryCacheStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RESET_QUERY_CACHE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->forExtSource = false;
  pStmt->sourceName[0] = '\0';
  if (NULL != pExtSourceName && pExtSourceName->n > 0) {
    pStmt->forExtSource = true;
    COPY_STRING_FORM_ID_TOKEN(pStmt->sourceName, pExtSourceName);
  }

  return (SNode*)pStmt;
_err:
  return NULL;
}

static int32_t convertUdfLanguageType(SAstCreateContext* pCxt, const SToken* pLanguageToken, int8_t* pLanguage) {
  if (TK_NK_NIL == pLanguageToken->type || 0 == strncasecmp(pLanguageToken->z + 1, "c", pLanguageToken->n - 2)) {
    *pLanguage = TSDB_FUNC_SCRIPT_BIN_LIB;
  } else if (0 == strncasecmp(pLanguageToken->z + 1, "python", pLanguageToken->n - 2)) {
    *pLanguage = TSDB_FUNC_SCRIPT_PYTHON;
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "udf programming language supports c and python");
  }
  return pCxt->errCode;
}

SNode* createCreateFunctionStmt(SAstCreateContext* pCxt, bool ignoreExists, bool aggFunc, const SToken* pFuncName,
                                const SToken* pLibPath, SDataType dataType, int32_t bufSize, const SToken* pLanguage,
                                bool orReplace) {
  CHECK_PARSER_STATUS(pCxt);
  if (pLibPath->n <= 2) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    CHECK_PARSER_STATUS(pCxt);
  }
  int8_t language = 0;
  pCxt->errCode = convertUdfLanguageType(pCxt, pLanguage, &language);
  CHECK_PARSER_STATUS(pCxt);
  SCreateFunctionStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_FUNCTION_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->orReplace = orReplace;
  pStmt->ignoreExists = ignoreExists;
  COPY_STRING_FORM_ID_TOKEN(pStmt->funcName, pFuncName);
  pStmt->isAgg = aggFunc;
  COPY_STRING_FORM_STR_TOKEN(pStmt->libraryPath, pLibPath);
  pStmt->outputDt = dataType;
  pStmt->bufSize = bufSize;
  pStmt->language = language;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createDropFunctionStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pFuncName) {
  CHECK_PARSER_STATUS(pCxt);
  SDropFunctionStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_FUNCTION_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->ignoreNotExists = ignoreNotExists;
  COPY_STRING_FORM_ID_TOKEN(pStmt->funcName, pFuncName);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCreateViewStmt(SAstCreateContext* pCxt, bool orReplace, SNode* pView, const SToken* pAs, SNode* pQuery) {
  SCreateViewStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_VIEW_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  int32_t i = pAs->n;
  while (isspace(*(pAs->z + i))) {
    ++i;
  }
  pStmt->pQuerySql = tstrdup(pAs->z + i);
  CHECK_OUT_OF_MEM(pStmt->pQuerySql);
  tstrncpy(pStmt->dbName, ((SViewNode*)pView)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->viewName, ((SViewNode*)pView)->table.tableName, TSDB_VIEW_NAME_LEN);
  nodesDestroyNode(pView);
  pStmt->orReplace = orReplace;
  pStmt->pQuery = pQuery;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pView);
  nodesDestroyNode(pQuery);
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createDropViewStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pView) {
  CHECK_PARSER_STATUS(pCxt);
  SDropViewStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_VIEW_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->ignoreNotExists = ignoreNotExists;
  tstrncpy(pStmt->dbName, ((SViewNode*)pView)->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pStmt->viewName, ((SViewNode*)pView)->table.tableName, TSDB_VIEW_NAME_LEN);
  nodesDestroyNode(pView);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pView);
  return NULL;
}

SNode* createStreamOutTableNode(SAstCreateContext* pCxt, SNode* pIntoTable, SNode* pOutputSubTable, SNodeList* pColList,
                                SNodeList* pTagList, int32_t nodelayCreateSubtable) {
  SStreamOutTableNode* pOutTable = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_OUT_TABLE, (SNode**)&pOutTable);
  CHECK_MAKE_NODE(pOutTable);
  pOutTable->pOutTable = pIntoTable;
  pOutTable->pSubtable = pOutputSubTable;
  pOutTable->pCols = pColList;
  pOutTable->pTags = pTagList;
  pOutTable->nodelayCreateSubtable = (nodelayCreateSubtable != 0) ? 1 : 0;
  return (SNode*)pOutTable;

_err:
  nodesDestroyNode((SNode*)pOutTable);
  nodesDestroyNode(pIntoTable);
  nodesDestroyNode(pOutputSubTable);
  nodesDestroyList(pColList);
  nodesDestroyList(pTagList);
  return NULL;
}

SNode* createStreamTriggerNode(SAstCreateContext* pCxt, SNode* pTriggerWindow, SNode* pTriggerTable,
                               SNodeList* pPartitionList, SNodeList* pRollupTagList, SNode* pOptions,
                               SNode* pNotification) {
  SStreamTriggerNode* pTrigger = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_TRIGGER, (SNode**)&pTrigger);
  CHECK_MAKE_NODE(pTrigger);

  pTrigger->pOptions = pOptions;
  pTrigger->pNotify = pNotification;
  pTrigger->pTrigerTable = pTriggerTable;
  pTrigger->pPartitionList = pPartitionList;
  pTrigger->pRollupTagList = pRollupTagList;
  pTrigger->pTriggerWindow = pTriggerWindow;
  return (SNode*)pTrigger;

_err:
  nodesDestroyNode((SNode*)pTrigger);
  nodesDestroyNode(pTriggerWindow);
  nodesDestroyNode(pTriggerTable);
  nodesDestroyNode(pOptions);
  nodesDestroyNode(pNotification);
  nodesDestroyList(pPartitionList);
  nodesDestroyList(pRollupTagList);
  return NULL;
}

SNode* createSlidingWindowNode(SAstCreateContext* pCxt, SNode* pSlidingVal, SNode* pOffset) {
  SSlidingWindowNode* pSliding = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SLIDING_WINDOW, (SNode**)&pSliding);
  CHECK_MAKE_NODE(pSliding);
  pSliding->pSlidingVal = pSlidingVal;
  pSliding->pOffset = pOffset;
  pSliding->pSourceCols = NULL;
  return (SNode*)pSliding;
_err:
  nodesDestroyNode(pSlidingVal);
  nodesDestroyNode(pOffset);
  nodesDestroyNode((SNode*)pSliding);
  return NULL;
}

SNode* setIntervalWindowSourceCols(SAstCreateContext* pCxt, SNode* pWindow, SNodeList* pSourceCols) {
  if (pCxt->errCode != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(pWindow);
    nodesDestroyList(pSourceCols);
    return NULL;
  }
  if (pWindow == NULL || nodeType(pWindow) != QUERY_NODE_INTERVAL_WINDOW) {
    nodesDestroyNode(pWindow);
    nodesDestroyList(pSourceCols);
    pCxt->errCode = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  ((SIntervalWindowNode*)pWindow)->pSourceCols = pSourceCols;
  return pWindow;
}

SNode* setSlidingWindowSourceCols(SAstCreateContext* pCxt, SNode* pWindow, SNodeList* pSourceCols) {
  if (pCxt->errCode != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(pWindow);
    nodesDestroyList(pSourceCols);
    return NULL;
  }
  if (pWindow == NULL || nodeType(pWindow) != QUERY_NODE_SLIDING_WINDOW) {
    nodesDestroyNode(pWindow);
    nodesDestroyList(pSourceCols);
    pCxt->errCode = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  ((SSlidingWindowNode*)pWindow)->pSourceCols = pSourceCols;
  return pWindow;
}

SNode* createStreamWindowLayerNode(SAstCreateContext* pCxt, SNode* pWindow, SToken* pName) {
  SStreamWindowLayerNode* pLayer = NULL;
  CHECK_PARSER_STATUS(pCxt);
  if (pWindow != NULL && nodeType(pWindow) == QUERY_NODE_INTERVAL_WINDOW &&
      ((SIntervalWindowNode*)pWindow)->pSourceCols != NULL) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_STREAM_INVALID_TRIGGER,
                                           "Trigger source columns are not supported in nested windows");
    parserDebug("rejected trigger source columns in nested window");
    goto _err;
  }
  if (NULL != pName) {
    CHECK_NAME(checkTableName(pCxt, pName));
  }
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_WINDOW_LAYER, (SNode**)&pLayer);
  CHECK_MAKE_NODE(pLayer);
  if (NULL != pName) {
    COPY_STRING_FORM_ID_TOKEN(pLayer->name, pName);
  }
  pLayer->pWindow = pWindow;
  return (SNode*)pLayer;

_err:
  nodesDestroyNode(pWindow);
  nodesDestroyNode((SNode*)pLayer);
  return NULL;
}

SNode* createStreamWindowPlanNode(SAstCreateContext* pCxt, SNodeList* pLayers) {
  SStreamWindowPlanNode* pPlan = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_WINDOW_PLAN, (SNode**)&pPlan);
  CHECK_MAKE_NODE(pPlan);
  pPlan->pLayers = pLayers;
  return (SNode*)pPlan;

_err:
  nodesDestroyList(pLayers);
  nodesDestroyNode((SNode*)pPlan);
  return NULL;
}

SNode* createStreamTriggerOptions(SAstCreateContext* pCxt) {
  SStreamTriggerOptions* pOptions = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_TRIGGER_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->pPreFilter = NULL;
  pOptions->pWaterMark = NULL;
  pOptions->pMaxDelay = NULL;
  pOptions->pExpiredTime = NULL;
  pOptions->pFillHisStartTime = NULL;
  pOptions->pIdleTimeout = NULL;
  pOptions->pEventType = EVENT_NONE;
  pOptions->calcNotifyOnly = false;
  pOptions->deleteOutputTable = false;
  pOptions->deleteRecalc = false;
  pOptions->fillHistory = false;
  pOptions->fillHistoryFirst = false;
  pOptions->lowLatencyCalc = false;
  pOptions->forceOutput = false;
  pOptions->ignoreDisorder = false;
  pOptions->ignoreNoDataTrigger = false;
  pOptions->flushOnOuterClose = false;
  return (SNode*)pOptions;
_err:
  nodesDestroyNode((SNode*)pOptions);
  return NULL;
}

static SStreamCreateTimeInfo* getStreamCreateTimeInfo(SAstCreateContext* pCxt) {
  if (pCxt->pStreamTimeInfo != NULL) {
    return pCxt->pStreamTimeInfo;
  }

  pCxt->pStreamTimeInfo = taosMemoryCalloc(1, sizeof(SStreamCreateTimeInfo));
  if (pCxt->pStreamTimeInfo == NULL) {
    pCxt->errCode = terrno;
    return NULL;
  }
  pCxt->pStreamTimeInfo->timezoneValue = (SStreamSqlSpan){-1, -1};
  pCxt->pStreamTimeInfo->firstDayOfWeekValue = (SStreamSqlSpan){-1, -1};
  pCxt->pStreamTimeInfo->streamOptions = (SStreamSqlSpan){-1, -1};
  pCxt->pStreamTimeInfo->streamOptionsInsertPos = -1;
  return pCxt->pStreamTimeInfo;
}

static SStreamSqlSpan streamSqlSpan(const SAstCreateContext* pCxt, const SToken* pFirst, const SToken* pLast) {
  return (SStreamSqlSpan){.begin = (int32_t)(pFirst->z - pCxt->pQueryCxt->pSql),
                          .end = (int32_t)(pLast->z + pLast->n - pCxt->pQueryCxt->pSql)};
}

static bool streamTokenEquals(const SToken* pToken, const char* pText) {
  size_t len = strlen(pText);
  return pToken->n == len && taosStrncasecmp(pToken->z, pText, len) == 0;
}

void setStreamConfigKeyword(SAstCreateContext* pCxt, const SToken* pKeyword) {
  if (TSDB_CODE_SUCCESS != pCxt->errCode || streamTokenEquals(pKeyword, "config")) {
    return;
  }
  pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "unknown STREAM_OPTIONS option: %.*s", pKeyword->n, pKeyword->z);
}

void setStreamConfigItem(SAstCreateContext* pCxt, const SToken* pKey, const SToken* pValue, bool timezoneKey,
                         bool stringValue) {
  if (TSDB_CODE_SUCCESS != pCxt->errCode) {
    return;
  }

  SStreamCreateTimeInfo* pInfo = getStreamCreateTimeInfo(pCxt);
  if (pInfo == NULL) {
    return;
  }

  if (timezoneKey) {
    pInfo->hasTimezone = true;
    pInfo->timezoneValue = streamSqlSpan(pCxt, pValue, pValue);
    return;
  }
  if (!streamTokenEquals(pKey, "firstDayOfWeek")) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "unknown STREAM_OPTIONS CONFIG key: %.*s", pKey->n, pKey->z);
    return;
  }
  if (stringValue) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                            "STREAM_OPTIONS CONFIG firstDayOfWeek requires an integer");
    return;
  }
  pInfo->hasFirstDayOfWeek = true;
  pInfo->firstDayOfWeekValue = streamSqlSpan(pCxt, pValue, pValue);
}

void setStreamOptionsSpan(SAstCreateContext* pCxt, const SToken* pFirst, const SToken* pLast) {
  SStreamCreateTimeInfo* pInfo = getStreamCreateTimeInfo(pCxt);
  if (pInfo != NULL) {
    pInfo->streamOptions = streamSqlSpan(pCxt, pFirst, pLast);
    pInfo->streamOptionsInsertPos = -1;
  }
}

void setStreamOptionsInsertPos(SAstCreateContext* pCxt) {
  SStreamCreateTimeInfo* pInfo = getStreamCreateTimeInfo(pCxt);
  if (pInfo != NULL) {
    pInfo->streamOptionsInsertPos = pCxt->lookaheadPos;
  }
}

SNode* createStreamTagDefNode(SAstCreateContext* pCxt, SToken* pTagName, SDataType dataType, SNode* tagExpression) {
  SStreamTagDefNode* pTagDef = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_TAG_DEF, (SNode**)&pTagDef);
  CHECK_MAKE_NODE(pTagDef);
  COPY_STRING_FORM_ID_TOKEN(pTagDef->tagName, pTagName);
  int32_t nameLen = strdequote(pTagDef->tagName);
  pTagDef->tagName[nameLen] = '\0';
  pTagDef->dataType = dataType;
  pTagDef->pTagExpr = tagExpression;
  return (SNode*)pTagDef;
_err:
  nodesDestroyNode(tagExpression);
  nodesDestroyNode((SNode*)pTagDef);
  return NULL;
}

SNode* setStreamTriggerOptions(SAstCreateContext* pCxt, SNode* pOptions, SStreamTriggerOption* pOptionUnit) {
  CHECK_PARSER_STATUS(pCxt);
  SStreamTriggerOptions* pStreamOptions = (SStreamTriggerOptions*)pOptions;
  if (pOptionUnit->type != STREAM_TRIGGER_OPTION_CONFIG) {
    SStreamCreateTimeInfo* pInfo = getStreamCreateTimeInfo(pCxt);
    CHECK_OUT_OF_MEM(pInfo);
    if (pInfo->pNonConfigOptionSpans == NULL) {
      pInfo->pNonConfigOptionSpans = taosArrayInit(1, sizeof(SStreamSqlSpan));
      CHECK_OUT_OF_MEM(pInfo->pNonConfigOptionSpans);
    }
    SStreamSqlSpan span = streamSqlSpan(pCxt, &pOptionUnit->first, &pOptionUnit->last);
    CHECK_OUT_OF_MEM(taosArrayPush(pInfo->pNonConfigOptionSpans, &span));
  }
  switch (pOptionUnit->type) {
    case STREAM_TRIGGER_OPTION_CONFIG:
      break;
    case STREAM_TRIGGER_OPTION_CALC_NOTIFY_ONLY:
      if (pStreamOptions->calcNotifyOnly) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "CALC_NOTIFY_ONLY specified multiple times");
        goto _err;
      }
      pStreamOptions->calcNotifyOnly = true;
      break;
    case STREAM_TRIGGER_OPTION_DELETE_OUTPUT_TABLE:
      if (pStreamOptions->deleteOutputTable) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "DELETE_OUTPUT_TABLE specified multiple times");
        goto _err;
      }
      pStreamOptions->deleteOutputTable = true;
      break;
    case STREAM_TRIGGER_OPTION_DELETE_RECALC:
      if (pStreamOptions->deleteRecalc) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "DELETE_RECALC specified multiple times");
        goto _err;
      }
      pStreamOptions->deleteRecalc = true;
      break;
    case STREAM_TRIGGER_OPTION_EXPIRED_TIME:
      if (pStreamOptions->pExpiredTime != NULL) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "EXPIRED_TIME specified multiple times");
        goto _err;
      }
      pStreamOptions->pExpiredTime = pOptionUnit->pNode;
      break;
    case STREAM_TRIGGER_OPTION_FORCE_OUTPUT:
      if (pStreamOptions->forceOutput) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "FORCE_OUTPUT specified multiple times");
        goto _err;
      }
      pStreamOptions->forceOutput = true;
      break;
    case STREAM_TRIGGER_OPTION_FILL_HISTORY:
      if (pStreamOptions->fillHistoryFirst) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "FILL_HISTORY_FIRST and FILL_HISTORY cannot be used at the same time");
        goto _err;
      }
      if (pStreamOptions->pFillHisStartTime != NULL) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "FILL_HISTORY specified multiple times");
        goto _err;
      }
      pStreamOptions->fillHistory = true;
      if (pOptionUnit->pNode == NULL) {
        pCxt->errCode = nodesMakeValueNodeFromInt64(INT64_MIN, &pStreamOptions->pFillHisStartTime);
        CHECK_MAKE_NODE(pStreamOptions->pFillHisStartTime);
      } else {
        pStreamOptions->pFillHisStartTime = pOptionUnit->pNode;
      }
      break;
    case STREAM_TRIGGER_OPTION_FILL_HISTORY_FIRST:
      if (pStreamOptions->fillHistory) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "FILL_HISTORY_FIRST and FILL_HISTORY cannot be used at the same time");
        goto _err;
      }
      if (pStreamOptions->pFillHisStartTime != NULL) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "FILL_HISTORY_FIRST specified multiple times");
        goto _err;
      }
      pStreamOptions->fillHistoryFirst = true;
      if (pOptionUnit->pNode == NULL) {
        pCxt->errCode = nodesMakeValueNodeFromInt64(INT64_MIN, &pStreamOptions->pFillHisStartTime);
        CHECK_MAKE_NODE(pStreamOptions->pFillHisStartTime);
      } else {
        pStreamOptions->pFillHisStartTime = pOptionUnit->pNode;
      }
      break;
    case STREAM_TRIGGER_OPTION_IGNORE_DISORDER:
      if (pStreamOptions->ignoreDisorder) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "IGNORE_DISORDER specified multiple times");
        goto _err;
      }
      pStreamOptions->ignoreDisorder = true;
      break;
    case STREAM_TRIGGER_OPTION_LOW_LATENCY_CALC:
      if (pStreamOptions->lowLatencyCalc) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "LOW_LATENCY_CALC specified multiple times");
        goto _err;
      }
      pStreamOptions->lowLatencyCalc = true;
      break;
    case STREAM_TRIGGER_OPTION_MAX_DELAY:
      if (pStreamOptions->pMaxDelay != NULL) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "MAX_DELAY specified multiple times");
        goto _err;
      }
      pStreamOptions->pMaxDelay = pOptionUnit->pNode;
      break;
    case STREAM_TRIGGER_OPTION_WATERMARK:
      if (pStreamOptions->pWaterMark != NULL) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "WATERMARK specified multiple times");
        goto _err;
      }
      pStreamOptions->pWaterMark = pOptionUnit->pNode;
      break;
    case STREAM_TRIGGER_OPTION_PRE_FILTER:
      if (pStreamOptions->pPreFilter != NULL) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "PRE_FILTER specified multiple times");
        goto _err;
      }
      pStreamOptions->pPreFilter = pOptionUnit->pNode;
      break;
    case STREAM_TRIGGER_OPTION_EVENT_TYPE:
      if (pStreamOptions->pEventType != EVENT_NONE) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "EVENT_TYPE specified multiple times");
        goto _err;
      }
      pStreamOptions->pEventType = pOptionUnit->flag;
      break;
    case STREAM_TRIGGER_OPTION_IGNORE_NODATA_TRIGGER:
      if (pStreamOptions->ignoreNoDataTrigger) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "IGNORE_NODATA_TRIGGER specified multiple times");
        goto _err;
      }
      pStreamOptions->ignoreNoDataTrigger = true;
      break;
    case STREAM_TRIGGER_OPTION_IDLE_TIMEOUT:
      if (pStreamOptions->pIdleTimeout != NULL) {
        pCxt->errCode =
            generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "IDLE_TIMEOUT specified multiple times");
        goto _err;
      }
      pStreamOptions->pIdleTimeout = pOptionUnit->pNode;
      break;
    case STREAM_TRIGGER_OPTION_FLUSH_ON_OUTER_CLOSE:
      if (pStreamOptions->flushOnOuterClose) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                                "FLUSH_ON_OUTER_CLOSE specified multiple times");
        goto _err;
      }
      pStreamOptions->flushOnOuterClose = true;
      break;
    default:
      break;
  }
  return pOptions;
_err:
  nodesDestroyNode(pOptionUnit->pNode);
  nodesDestroyNode(pOptions);
  return NULL;
}

static bool validateNotifyUrl(const char* url) {
  const char* prefix[] = {"ws://", "wss://"};
  const char* host = NULL;

  if (!url || *url == '\0') return false;

  for (int32_t i = 0; i < ARRAY_SIZE(prefix); ++i) {
    if (taosStrncasecmp(url, prefix[i], strlen(prefix[i])) == 0) {
      host = url + strlen(prefix[i]);
      break;
    }
  }

  return (host != NULL) && (*host != '\0') && (*host != '/');
}

SNode* createStreamNotifyOptions(SAstCreateContext* pCxt, SNodeList* pAddrUrls, int64_t eventType, SNode* pWhere,
                                 int64_t notifyType, SStreamNotifyPersistClause* pPersist) {
  SNode* pNode = NULL;
  CHECK_PARSER_STATUS(pCxt);

  bool hasPersist = (pPersist != NULL) && pPersist->declared;
  bool hasPersistDb = hasPersist && pPersist->hasDb;

  char notifyDb[TSDB_DB_NAME_LEN] = {0};
  if (hasPersistDb) {
    char    raw[TSDB_DB_NAME_LEN + 2] = {0};
    int32_t n = pPersist->dbName.n < 2 ? 0 : trimString(pPersist->dbName.z, pPersist->dbName.n, raw, sizeof(raw));
    if (n <= 0 || n >= TSDB_DB_NAME_LEN || strchr(raw, TS_PATH_DELIMITER[0]) != NULL ||
        strspn(raw, " \t\r\n\f\v") == (size_t)n) {
      qDebug("invalid NOTIFY_PERSIST database name, decoded length:%d", n);
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_STREAM_NOTIFY_DB_INVALID,
                                              "invalid NOTIFY_PERSIST database name");
      goto _err;
    }
    memcpy(notifyDb, raw, n);
  }

  if (LIST_LENGTH(pAddrUrls) == 0 && !hasPersist) {
    pCxt->errCode =
        generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "notification address cannot be empty");
    goto _err;
  }

  FOREACH(pNode, pAddrUrls) {
    char* url = ((SValueNode*)pNode)->literal;
    if (strlen(url) >= TSDB_STREAM_NOTIFY_URL_LEN) {
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "notification address \"%s\" exceed maximum length %d", url,
                                              TSDB_STREAM_NOTIFY_URL_LEN);
      goto _err;
    }
    if (!validateNotifyUrl(url)) {
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                              "invalid notification address \"%s\"", url);
      goto _err;
    }
  }

  SStreamNotifyOptions* pNotifyOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_STREAM_NOTIFY_OPTIONS, (SNode**)&pNotifyOptions);
  CHECK_MAKE_NODE(pNotifyOptions);
  pNotifyOptions->pAddrUrls = pAddrUrls;
  pNotifyOptions->pWhere = pWhere;
  pNotifyOptions->eventType = eventType;
  pNotifyOptions->notifyType = notifyType;
  pNotifyOptions->hasNotifyPersist = hasPersist;
  pNotifyOptions->hasNotifyDb = hasPersistDb;
  if (hasPersistDb) {
    tstrncpy(pNotifyOptions->notifyDb, notifyDb, TSDB_DB_NAME_LEN);
  }
  return (SNode*)pNotifyOptions;
_err:
  nodesDestroyList(pAddrUrls);
  return NULL;
}

SNode* createCreateStreamStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pStream, SNode* pTrigger,
                              SNode* pOutTable, SNode* pQuery) {
  SCreateStreamStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pTimeInfo = pCxt->pStreamTimeInfo;
  pCxt->pStreamTimeInfo = NULL;

  if (pOutTable && ((SStreamOutTableNode*)pOutTable)->pOutTable) {
    tstrncpy(pStmt->targetDbName, ((SRealTableNode*)((SStreamOutTableNode*)pOutTable)->pOutTable)->table.dbName,
             TSDB_DB_NAME_LEN);
    tstrncpy(pStmt->targetTabName, ((SRealTableNode*)((SStreamOutTableNode*)pOutTable)->pOutTable)->table.tableName,
             TSDB_TABLE_NAME_LEN);
  }

  if (pStream) {
    // CREATE STREAM requires a valid db context (unlike DROP STREAM IF EXISTS)
    if ('\0' == ((SStreamNode*)pStream)->dbName[0]) {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_DB_NOT_SPECIFIED);
      goto _err;
    }
    tstrncpy(pStmt->streamDbName, ((SStreamNode*)pStream)->dbName, TSDB_DB_NAME_LEN);
    tstrncpy(pStmt->streamName, ((SStreamNode*)pStream)->streamName, TSDB_STREAM_NAME_LEN);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "stream name cannot be empty");
    goto _err;
  }
  nodesDestroyNode(pStream);
  pStream = NULL;

  pStmt->ignoreExists = ignoreExists;
  pStmt->pTrigger = pTrigger;
  pStmt->pQuery = pQuery;
  if (pOutTable) {
    SStreamOutTableNode* pOut = (SStreamOutTableNode*)pOutTable;
    pStmt->pTags = pOut->pTags;
    pStmt->pSubtable = pOut->pSubtable;
    pStmt->pCols = pOut->pCols;
    pStmt->nodelayCreateSubtable = pOut->nodelayCreateSubtable;
    pOut->pTags = NULL;
    pOut->pSubtable = NULL;
    pOut->pCols = NULL;
    nodesDestroyNode(pOutTable);
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pStream);
  nodesDestroyNode(pOutTable);
  nodesDestroyNode(pTrigger);
  nodesDestroyNode(pQuery);
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createDropStreamStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNodeList* pStreamList) {
  CHECK_PARSER_STATUS(pCxt);
  SDropStreamStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  if (pStreamList) {
    pStmt->pStreamList = pStreamList;
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "stream name cannot be empty");
    goto _err;
  }

  pStmt->ignoreNotExists = ignoreNotExists;
  return (SNode*)pStmt;
_err:
  nodesDestroyList(pStreamList);
  return NULL;
}

SNode* createReloadStreamStmt(SAstCreateContext* pCxt, SToken* pDb, SToken* pStream) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDb, true));
  if (pStream != NULL) {
    CHECK_NAME(checkStreamName(pCxt, pStream));
  }
  SReloadStreamStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RELOAD_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDb);
  if (pStream != NULL) {
    COPY_STRING_FORM_ID_TOKEN(pStmt->streamName, pStream);
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createPauseStreamStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pStream) {
  CHECK_PARSER_STATUS(pCxt);
  SPauseStreamStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_PAUSE_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (pStream) {
    tstrncpy(pStmt->streamDbName, ((SStreamNode*)pStream)->dbName, TSDB_DB_NAME_LEN);
    tstrncpy(pStmt->streamName, ((SStreamNode*)pStream)->streamName, TSDB_STREAM_NAME_LEN);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "stream name cannot be empty");
    goto _err;
  }
  nodesDestroyNode(pStream);
  pStmt->ignoreNotExists = ignoreNotExists;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createResumeStreamStmt(SAstCreateContext* pCxt, bool ignoreNotExists, bool ignoreUntreated, SNode* pStream) {
  CHECK_PARSER_STATUS(pCxt);
  SResumeStreamStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RESUME_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (pStream) {
    tstrncpy(pStmt->streamDbName, ((SStreamNode*)pStream)->dbName, TSDB_DB_NAME_LEN);
    tstrncpy(pStmt->streamName, ((SStreamNode*)pStream)->streamName, TSDB_STREAM_NAME_LEN);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "stream name cannot be empty");
    goto _err;
  }
  nodesDestroyNode(pStream);
  pStmt->ignoreNotExists = ignoreNotExists;
  pStmt->ignoreUntreated = ignoreUntreated;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createRecalcStreamStmt(SAstCreateContext* pCxt, SNode* pStream, SNode* pRange, bool notifyHistory) {
  CHECK_PARSER_STATUS(pCxt);
  SRecalcStreamStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_RECALCULATE_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (pStream) {
    tstrncpy(pStmt->streamDbName, ((SStreamNode*)pStream)->dbName, TSDB_DB_NAME_LEN);
    tstrncpy(pStmt->streamName, ((SStreamNode*)pStream)->streamName, TSDB_STREAM_NAME_LEN);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "stream name cannot be empty");
    goto _err;
  }
  pStmt->pRange = pRange;
  pStmt->notifyHistory = notifyHistory;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createKillStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pId) {
  CHECK_PARSER_STATUS(pCxt);
  SKillStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->targetId = taosStr2Int32(pId->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createKillTransStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pId) {
  CHECK_PARSER_STATUS(pCxt);
  SKillTransStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->targetId = taosStr2Int64(pId->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createKillCompactStmt(SAstCreateContext* pCxt, const SToken* pId, bool force) {
  CHECK_PARSER_STATUS(pCxt);
  SKillStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_KILL_COMPACT_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->targetId = taosStr2Int32(pId->z, NULL, 10);
  pStmt->force = force;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createKillBackupStmt(SAstCreateContext* pCxt, const SToken* pId) {
  CHECK_PARSER_STATUS(pCxt);
  SKillBackupStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_KILL_BACKUP_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->targetId = taosStr2Int64(pId->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createKillQueryStmt(SAstCreateContext* pCxt, const SToken* pQueryId) {
  CHECK_PARSER_STATUS(pCxt);
  SKillQueryStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_KILL_QUERY_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  (void)trimString(pQueryId->z, pQueryId->n, pStmt->queryId, sizeof(pStmt->queryId) - 1);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createBalanceVgroupStmt(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SBalanceVgroupStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_BALANCE_VGROUP_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createFlushMnodeStmt(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SFlushMnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FLUSH_MNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createAssignLeaderStmt(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  SAssignLeaderStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ASSIGN_LEADER_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createBalanceVgroupLeaderStmt(SAstCreateContext* pCxt, const SToken* pVgId, bool force) {
  CHECK_PARSER_STATUS(pCxt);
  SBalanceVgroupLeaderStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_BALANCE_VGROUP_LEADER_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (NULL != pVgId && NULL != pVgId->z) {
    pStmt->vgId = taosStr2Int32(pVgId->z, NULL, 10);
  }
  // Carry the FORCE flag parsed from the grammar (force_opt) into the AST node so that later
  // translation stages can decide whether to bias the elect baseline (forced) or not (non-forced).
  pStmt->force = force;
  parserDebug("create balance vgroup leader stmt, vgId:%d, force:%d", pStmt->vgId, force);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createBalanceVgroupLeaderDBNameStmt(SAstCreateContext* pCxt, SToken* pDbName, bool force) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SBalanceVgroupLeaderStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_BALANCE_VGROUP_LEADER_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (NULL != pDbName) {
    COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  }
  // Carry the FORCE flag parsed from the grammar (force_opt) into the AST node (per-database variant).
  pStmt->force = force;
  parserDebug("create balance vgroup leader (database) stmt, db:%s, force:%d", pStmt->dbName, force);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createSetVgroupKeepVersionStmt(SAstCreateContext* pCxt, const SToken* pVgId, const SToken* pKeepVersion) {
  CHECK_PARSER_STATUS(pCxt);
  SSetVgroupKeepVersionStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SET_VGROUP_KEEP_VERSION_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (NULL != pVgId && NULL != pVgId->z) {
    pStmt->vgId = taosStr2Int32(pVgId->z, NULL, 10);
  }
  if (NULL != pKeepVersion && NULL != pKeepVersion->z) {
    pStmt->keepVersion = taosStr2Int64(pKeepVersion->z, NULL, 10);
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createMergeVgroupStmt(SAstCreateContext* pCxt, const SToken* pVgId1, const SToken* pVgId2) {
  CHECK_PARSER_STATUS(pCxt);
  SMergeVgroupStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_MERGE_VGROUP_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->vgId1 = taosStr2Int32(pVgId1->z, NULL, 10);
  pStmt->vgId2 = taosStr2Int32(pVgId2->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createRedistributeVgroupStmt(SAstCreateContext* pCxt, const SToken* pVgId, SNodeList* pDnodes) {
  CHECK_PARSER_STATUS(pCxt);
  SRedistributeVgroupStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REDISTRIBUTE_VGROUP_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->vgId = taosStr2Int32(pVgId->z, NULL, 10);
  pStmt->pDnodes = pDnodes;
  return (SNode*)pStmt;
_err:
  nodesDestroyList(pDnodes);
  return NULL;
}

SNode* createSplitVgroupStmt(SAstCreateContext* pCxt, const SToken* pVgId, bool force) {
  CHECK_PARSER_STATUS(pCxt);
  SSplitVgroupStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SPLIT_VGROUP_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->vgId = taosStr2Int32(pVgId->z, NULL, 10);
  pStmt->force = force;
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createCloseVnodeStmt(SAstCreateContext* pCxt, const SToken* pVgId, const SToken* pDnodeId) {
  CHECK_PARSER_STATUS(pCxt);
  SCloseVnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CLOSE_VNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->vgId = taosStr2Int32(pVgId->z, NULL, 10);
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createOpenVnodeStmt(SAstCreateContext* pCxt, const SToken* pVgId, const SToken* pDnodeId) {
  CHECK_PARSER_STATUS(pCxt);
  SOpenVnodeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_OPEN_VNODE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->vgId = taosStr2Int32(pVgId->z, NULL, 10);
  pStmt->dnodeId = taosStr2Int32(pDnodeId->z, NULL, 10);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createSyncdbStmt(SAstCreateContext* pCxt, const SToken* pDbName) {
  CHECK_PARSER_STATUS(pCxt);
  SNode* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SYNCDB_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return pStmt;
_err:
  return NULL;
}

SNode* createGrantStmt(SAstCreateContext* pCxt, void* resouces, SPrivLevelArgs* pPrivLevel, SToken* pPrincipal,
                       SNode* pCond, int8_t optrType) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkRoleName(pCxt, pPrincipal, false));
  SGrantStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_GRANT_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->optrType = optrType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->principal, pPrincipal);
  switch (optrType) {
    case TSDB_ALTER_ROLE_LOCK:
      break;
    case TSDB_ALTER_ROLE_PRIVILEGES: {
      CHECK_NAME(checkObjName(pCxt, &pPrivLevel->first, false));
      CHECK_NAME(checkTableName(pCxt, &pPrivLevel->second));
      pStmt->privileges = *(SPrivSetArgs*)resouces;
      if(pStmt->privileges.nPrivArgs <= 0) {
        pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Unknown privilege type");
        goto _err;
      }
      if (TK_NK_NIL != pPrivLevel->first.type) {
        COPY_STRING_FORM_ID_TOKEN(pStmt->objName, &pPrivLevel->first);
      }
      if (TK_NK_NIL != pPrivLevel->second.type) {
        COPY_STRING_FORM_ID_TOKEN(pStmt->tabName, &pPrivLevel->second);
      }
      pStmt->privileges.objType = pPrivLevel->objType;
      pStmt->pCond = pCond;
      break;
    }
    case TSDB_ALTER_ROLE_ROLE: {
      SToken* pRole = (SToken*)resouces;
      CHECK_NAME(checkRoleName(pCxt, pRole, false));
      COPY_STRING_FORM_ID_TOKEN(pStmt->roleName, pRole);
      break;
    }
    default:
      pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "unsupported grant type");
      goto _err;
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pCond);
  return NULL;
}

SNode* createRevokeStmt(SAstCreateContext* pCxt, void* resouces, SPrivLevelArgs* pPrivLevel, SToken* pPrincipal,
                        SNode* pCond, int8_t optrType) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkUserName(pCxt, pPrincipal));
  SRevokeStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REVOKE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->optrType = optrType;
  COPY_STRING_FORM_ID_TOKEN(pStmt->principal, pPrincipal);
  if (optrType == TSDB_ALTER_ROLE_PRIVILEGES) {
    CHECK_NAME(checkDbName(pCxt, &pPrivLevel->first, false));
    CHECK_NAME(checkTableName(pCxt, &pPrivLevel->second));
    pStmt->privileges = *(SPrivSetArgs*)resouces;
    if (TK_NK_NIL != pPrivLevel->first.type) {
      COPY_STRING_FORM_ID_TOKEN(pStmt->objName, &pPrivLevel->first);
    }
    if (TK_NK_NIL != pPrivLevel->second.type) {
      COPY_STRING_FORM_ID_TOKEN(pStmt->tabName, &pPrivLevel->second);
    }
    pStmt->privileges.objType = pPrivLevel->objType;
    pStmt->pCond = pCond;
  } else if (optrType == TSDB_ALTER_ROLE_ROLE) {
    SToken* pRole = (SToken*)resouces;
    CHECK_NAME(checkRoleName(pCxt, pRole, false));
    COPY_STRING_FORM_ID_TOKEN(pStmt->roleName, pRole);
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "unsupported revoke type");
    goto _err;
  }

  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pCond);
  return NULL;
}

SNode* createFuncForDelete(SAstCreateContext* pCxt, const char* pFuncName) {
  SFunctionNode* pFunc = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pFunc);
  CHECK_MAKE_NODE(pFunc);
  snprintf(pFunc->functionName, sizeof(pFunc->functionName), "%s", pFuncName);
  SNode* pCol = createPrimaryKeyCol(pCxt, NULL);
  CHECK_MAKE_NODE(pCol);
  pCxt->errCode = nodesListMakeStrictAppend(&pFunc->pParameterList, pCol);
  CHECK_PARSER_STATUS(pCxt);
  return (SNode*)pFunc;
_err:
  nodesDestroyNode((SNode*)pFunc);
  return NULL;
}

SNode* createDeleteStmt(SAstCreateContext* pCxt, SNode* pTable, SNode* pWhere) {
  SDeleteStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DELETE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pFromTable = pTable;
  pStmt->pWhere = pWhere;
  pStmt->pCountFunc = createFuncForDelete(pCxt, "count");
  pStmt->pFirstFunc = createFuncForDelete(pCxt, "first");
  pStmt->pLastFunc = createFuncForDelete(pCxt, "last");
  CHECK_MAKE_NODE(pStmt->pCountFunc);
  CHECK_MAKE_NODE(pStmt->pFirstFunc);
  CHECK_MAKE_NODE(pStmt->pLastFunc);
  pStmt->secureDelete = 0;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode(pTable);
  nodesDestroyNode(pWhere);
  return NULL;
}

SNode* createSecureDeleteStmt(SAstCreateContext* pCxt, SNode* pTable, SNode* pWhere) {
  SNode* pNode = createDeleteStmt(pCxt, pTable, pWhere);
  if (pNode) {
    ((SDeleteStmt*)pNode)->secureDelete = 1;
  }
  return pNode;
}

static SNode* doCreateInsertStmt(SAstCreateContext* pCxt, SNode* pTable, SNodeList* pCols, SNode* pQuery,
                                 bool archive) {
  CHECK_PARSER_STATUS(pCxt);
  SInsertStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_INSERT_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pTable = pTable;
  pStmt->pCols = pCols;
  pStmt->pQuery = pQuery;
  pStmt->archive = archive;
  if (QUERY_NODE_SELECT_STMT == nodeType(pQuery)) {
    tstrncpy(((SSelectStmt*)pQuery)->stmtName, ((STableNode*)pTable)->tableAlias, TSDB_TABLE_NAME_LEN);
  } else if (QUERY_NODE_SET_OPERATOR == nodeType(pQuery)) {
    tstrncpy(((SSetOperator*)pQuery)->stmtName, ((STableNode*)pTable)->tableAlias, TSDB_TABLE_NAME_LEN);
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pTable);
  nodesDestroyNode(pQuery);
  nodesDestroyList(pCols);
  return NULL;
}

SNode* createInsertStmt(SAstCreateContext* pCxt, SNode* pTable, SNodeList* pCols, SNode* pQuery) {
  return doCreateInsertStmt(pCxt, pTable, pCols, pQuery, false);
}

SNode* createArchiveInsertStmt(SAstCreateContext* pCxt, SNode* pTable, SNodeList* pCols, const SToken* pArchive,
                               SNode* pQuery) {
  if (TSDB_CODE_SUCCESS == pCxt->errCode && !isArchiveToken(pArchive)) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, pArchive->z);
  }
  return doCreateInsertStmt(pCxt, pTable, pCols, pQuery, true);
}

SNode* createCreateRsmaStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* rsmaName, SNode* pRealTable,
                            SNodeList* pFuncs, SNodeList* pIntervals) {
  SCreateRsmaStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkRsmaName(pCxt, rsmaName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_RSMA_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->ignoreExists = ignoreExists;
  pStmt->pFuncs = pFuncs;
  pStmt->pIntervals = pIntervals;
  COPY_STRING_FORM_ID_TOKEN(pStmt->rsmaName, rsmaName);

  SRealTableNode* pTable = (SRealTableNode*)pRealTable;
  memcpy(pStmt->dbName, pTable->table.dbName, TSDB_DB_NAME_LEN);
  memcpy(pStmt->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);

  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyList(pFuncs);
  nodesDestroyNode(pRealTable);
  nodesDestroyList(pIntervals);
  return NULL;
}

SNode* createDropRsmaStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SDropRsmaStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_RSMA_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->ignoreNotExists = ignoreNotExists;
  SRealTableNode* pTableNode = (SRealTableNode*)pRealTable;

  memcpy(pStmt->rsmaName, pTableNode->table.tableName, TSDB_TABLE_NAME_LEN);
  memcpy(pStmt->dbName, pTableNode->table.dbName, TSDB_DB_NAME_LEN);

  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createAlterRsmaStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRsma, int8_t alterType,
                           void* alterInfo) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterRsmaStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_RSMA_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->ignoreNotExists = ignoreNotExists;
  SRealTableNode* pTableNode = (SRealTableNode*)pRsma;

  memcpy(pStmt->rsmaName, pTableNode->table.tableName, TSDB_TABLE_NAME_LEN);
  memcpy(pStmt->dbName, pTableNode->table.dbName, TSDB_DB_NAME_LEN);
  nodesDestroyNode(pRsma);

  pStmt->alterType = alterType;
  switch (alterType) {
    case TSDB_ALTER_RSMA_FUNCTION: {
      pStmt->pFuncs = (SNodeList*)alterInfo;
      break;
    }
    default:
      break;
  }
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowCreateRsmaStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCreateRsmaStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  tstrncpy(pStmt->dbName, ((SRealTableNode*)pRealTable)->table.dbName, sizeof(pStmt->dbName));
  tstrncpy(pStmt->rsmaName, ((SRealTableNode*)pRealTable)->table.tableName, sizeof(pStmt->rsmaName));
  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}


SNode* createShowCreateRsmaStmtFull(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable) {
  SNode* pNode = createShowCreateRsmaStmt(pCxt, type, pRealTable);
  if (pNode) ((SShowCreateRsmaStmt*)pNode)->fullResult = true;
  return pNode;
}

SNode* createShowCreateStreamStmt(SAstCreateContext* pCxt, SNode* pStream) {
  CHECK_PARSER_STATUS(pCxt);
  SShowCreateStreamStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_CREATE_STREAM_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (pStream != NULL) {
    tstrncpy(pStmt->dbName, ((SStreamNode*)pStream)->dbName, sizeof(pStmt->dbName));
    tstrncpy(pStmt->streamName, ((SStreamNode*)pStream)->streamName, sizeof(pStmt->streamName));
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "stream name cannot be empty");
    goto _err;
  }
  nodesDestroyNode(pStream);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pStream);
  return NULL;
}

SNode* createRollupStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pStart, SNode* pEnd) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SRollupDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ROLLUP_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->pStart = pStart;
  pStmt->pEnd = pEnd;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  return NULL;
}

SNode* createRollupVgroupsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNodeList* vgidList, SNode* pStart,
                                SNode* pEnd) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pDbName) {
    snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "database not specified");
    pCxt->errCode = TSDB_CODE_PAR_DB_NOT_SPECIFIED;
    CHECK_PARSER_STATUS(pCxt);
  }
  SRollupVgroupsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ROLLUP_VGROUPS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pDbName = pDbName;
  pStmt->vgidList = vgidList;
  pStmt->pStart = pStart;
  pStmt->pEnd = pEnd;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pDbName);
  nodesDestroyList(vgidList);
  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  return NULL;
}

SNode* createCreateTSMAStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* tsmaName, SNode* pOptions,
                            SNode* pRealTable, SNode* pInterval) {
  SCreateTSMAStmt* pStmt = NULL;

  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkTsmaName(pCxt, tsmaName));
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_TSMA_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->ignoreExists = ignoreExists;
  if (!pOptions) {
    // recursive tsma
    pStmt->pOptions = NULL;
    pCxt->errCode = nodesMakeNode(QUERY_NODE_TSMA_OPTIONS, (SNode**)&pStmt->pOptions);
    CHECK_MAKE_NODE(pStmt->pOptions);
    pStmt->pOptions->recursiveTsma = true;
  } else {
    pStmt->pOptions = (STSMAOptions*)pOptions;
  }
  pStmt->pOptions->pInterval = pInterval;
  COPY_STRING_FORM_ID_TOKEN(pStmt->tsmaName, tsmaName);

  SRealTableNode* pTable = (SRealTableNode*)pRealTable;
  memcpy(pStmt->dbName, pTable->table.dbName, TSDB_DB_NAME_LEN);
  memcpy(pStmt->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  memcpy(pStmt->originalTbName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  nodesDestroyNode(pRealTable);

  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  nodesDestroyNode(pOptions);
  nodesDestroyNode(pRealTable);
  nodesDestroyNode(pInterval);
  return NULL;
}

SNode* createTSMAOptions(SAstCreateContext* pCxt, SNodeList* pFuncs) {
  CHECK_PARSER_STATUS(pCxt);
  STSMAOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TSMA_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  pOptions->pFuncs = pFuncs;
  return (SNode*)pOptions;
_err:
  nodesDestroyList(pFuncs);
  return NULL;
}

SNode* createDefaultTSMAOptions(SAstCreateContext* pCxt) {
  CHECK_PARSER_STATUS(pCxt);
  STSMAOptions* pOptions = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TSMA_OPTIONS, (SNode**)&pOptions);
  CHECK_MAKE_NODE(pOptions);
  return (SNode*)pOptions;
_err:
  return NULL;
}

SNode* createDropTSMAStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRealTable) {
  CHECK_PARSER_STATUS(pCxt);
  SDropTSMAStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_TSMA_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->ignoreNotExists = ignoreNotExists;
  SRealTableNode* pTableNode = (SRealTableNode*)pRealTable;

  memcpy(pStmt->tsmaName, pTableNode->table.tableName, TSDB_TABLE_NAME_LEN);
  memcpy(pStmt->dbName, pTableNode->table.dbName, TSDB_DB_NAME_LEN);

  nodesDestroyNode(pRealTable);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pRealTable);
  return NULL;
}

SNode* createShowTSMASStmt(SAstCreateContext* pCxt, SNode* dbName) {
  CHECK_PARSER_STATUS(pCxt);

  SShowStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_TSMAS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->pDbName = dbName;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(dbName);
  return NULL;
}
SNode* createShowDiskUsageStmt(SAstCreateContext* pCxt, SNode* dbName, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == dbName) {
    snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "database not specified");
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    CHECK_PARSER_STATUS(pCxt);
  }

  SShowStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);

  pStmt->pDbName = dbName;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(dbName);
  return NULL;
}

SNode* createShowStreamsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNode* pLike, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);

  SShowStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->withFull = false;
  pStmt->pDbName = pDbName;
  pStmt->pTbName = pLike;
  pStmt->tableCondType = OP_TYPE_LIKE;

  return (SNode*)pStmt;

_err:
  nodesDestroyNode(pDbName);
  nodesDestroyNode(pLike);
  return NULL;
}

SNode* createScanStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pStart, SNode* pEnd) {
  CHECK_PARSER_STATUS(pCxt);
  CHECK_NAME(checkDbName(pCxt, pDbName, false));
  SScanDatabaseStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SCAN_DATABASE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  COPY_STRING_FORM_ID_TOKEN(pStmt->dbName, pDbName);
  pStmt->pStart = pStart;
  pStmt->pEnd = pEnd;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  return NULL;
}

SNode* createScanVgroupsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNodeList* vgidList, SNode* pStart, SNode* pEnd) {
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pDbName) {
    snprintf(pCxt->pQueryCxt->pMsg, pCxt->pQueryCxt->msgLen, "database not specified");
    pCxt->errCode = TSDB_CODE_PAR_DB_NOT_SPECIFIED;
    CHECK_PARSER_STATUS(pCxt);
  }
  SScanVgroupsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SCAN_VGROUPS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pDbName = pDbName;
  pStmt->vgidList = vgidList;
  pStmt->pStart = pStart;
  pStmt->pEnd = pEnd;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pDbName);
  nodesDestroyList(vgidList);
  nodesDestroyNode(pStart);
  nodesDestroyNode(pEnd);
  return NULL;
}

SNode* createShowScansStmt(SAstCreateContext* pCxt, ENodeType type) {
  CHECK_PARSER_STATUS(pCxt);
  SShowScansStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(type, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  return NULL;
}

SNode* createShowScanDetailsStmt(SAstCreateContext* pCxt, SNode* pScanIdNode) {
  CHECK_PARSER_STATUS(pCxt);
  SShowScanDetailsStmt* pStmt = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_SCAN_DETAILS_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->pScanId = pScanIdNode;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode(pScanIdNode);
  return NULL;
}

SNode* createAlterAllDnodeTLSStmt(SAstCreateContext* pCxt, SToken* alterName) {
  CHECK_PARSER_STATUS(pCxt);
  SAlterDnodeStmt* pStmt = NULL;
  static char*     tls = "TLS";
  if (NULL == alterName || alterName->n <= 0) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "alter name is empty");
    goto _err;
  }

  if (alterName->n == strlen(tls) && taosStrncasecmp(alterName->z, tls, alterName->n) == 0) {
    pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_DNODES_RELOAD_TLS_STMT, (SNode**)&pStmt);

    memcpy(pStmt->config, "reload", strlen("reload"));
    memcpy(pStmt->value, "tls", strlen("tls"));
    pStmt->dnodeId = -1;
  } else {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "alter is not supported");
    goto _err;
  }

  CHECK_MAKE_NODE(pStmt);

  return (SNode*)pStmt;
_err:
  return NULL;
}

// ===================== Federated query: External Source DDL =====================

// Helper: parse TYPE string -> EExtSourceType (case-insensitive)
static int8_t parseExtSourceType(const SToken* pToken) {
  // pToken is a NK_STRING, e.g. 'mysql'; strip surrounding quotes
  if (pToken == NULL || pToken->n < 2) return -1;
  char buf[32] = {0};
  size_t len = (size_t)(pToken->n - 2);
  if (len == 0 || len >= sizeof(buf)) return -1;
  memcpy(buf, pToken->z + 1, len);
  for (size_t i = 0; i < len; i++) buf[i] = (char)tolower((unsigned char)buf[i]);
  if (strcmp(buf, "mysql") == 0)      return EXT_SOURCE_MYSQL;
  if (strcmp(buf, "postgresql") == 0) return EXT_SOURCE_POSTGRESQL;
  if (strcmp(buf, "influxdb") == 0)   return EXT_SOURCE_INFLUXDB;
  if (strcmp(buf, "tdengine") == 0)   return EXT_SOURCE_TDENGINE;
  if (strcmp(buf, "sqlserver") == 0)  return EXT_SOURCE_SQLSERVER;
  if (strcmp(buf, "oracle") == 0)     return EXT_SOURCE_ORACLE;
  return -1;
}

static uint32_t getExtSourceIdLen(const SToken* pToken) {
  if (pToken == NULL || pToken->z == NULL || pToken->n == 0) {
    return 0;
  }

  if (pToken->z[0] == '`') {
    uint32_t logicalLen = 0;
    uint32_t i = 1;
    while (pToken->z[i] != '\0') {
      if (pToken->z[i] == '`') {
        if (pToken->z[i + 1] == '`') {
          ++logicalLen;
          i += 2;
          continue;
        }
        break;
      }
      ++logicalLen;
      ++i;
    }
    if (logicalLen > 0) {
      return logicalLen;
    }
    return (pToken->n >= 2 ? pToken->n - 2 : 0);
  }

  uint32_t scannedLen = 0;
  while (pToken->z[scannedLen] != '\0') {
    char c = pToken->z[scannedLen];
    if (!((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_')) {
      break;
    }
    ++scannedLen;
  }
  return (scannedLen > pToken->n ? scannedLen : pToken->n);
}

static uint32_t getExtSourceTokenLogicalLen(const SToken* pToken) {
  if (pToken == NULL || pToken->z == NULL || pToken->n == 0) {
    return 0;
  }

  char quote = pToken->z[0];
  if (pToken->n >= 2 && (quote == '\'' || quote == '"' || quote == '`')) {
    uint32_t logicalLen = 0;
    for (uint32_t i = 1; i < pToken->n; ++i) {
      char c = pToken->z[i];
      if (c == quote) {
        if (i + 1 < pToken->n && pToken->z[i + 1] == quote) {
          ++logicalLen;
          ++i;
          continue;
        }
        break;
      }
      ++logicalLen;
    }
    return logicalLen;
  }

  return pToken->n;
}

static bool validateExtSourceNameToken(SAstCreateContext* pCxt, const SToken* pName) {
  if (getExtSourceIdLen(pName) >= TSDB_EXT_SOURCE_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_EXT_IDENTIFIER_TOO_LONG,
                                            "External source name is too long");
    return false;
  }
  return true;
}

SNode* createCreateExtSourceStmt(SAstCreateContext* pCxt, bool ignoreExists,
    const SToken* pName, const SToken* pType, const SToken* pHost,
    const SToken* pPort, const SToken* pUser, const SToken* pPassword,
    const SToken* pDb, const SToken* pSchema, SNodeList* pOptions) {
  SCreateExtSourceStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_CREATE_EXT_SOURCE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  pStmt->ignoreExists = ignoreExists;
  uint32_t sourceNameLen = getExtSourceIdLen(pName);
  if (sourceNameLen == 0) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }
  if (sourceNameLen >= TSDB_EXT_SOURCE_NAME_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_EXT_IDENTIFIER_TOO_LONG,
                                            "External source name is too long");
    goto _err;
  }
  if (getExtSourceTokenLogicalLen(pHost) >= TSDB_EXT_SOURCE_HOST_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG,
                                            "HOST is too long");
    goto _err;
  }
  if (pUser != NULL && pUser->n > 0 && pUser->z != NULL &&
      getExtSourceTokenLogicalLen(pUser) >= TSDB_EXT_SOURCE_USER_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG,
                                            "USER is too long");
    goto _err;
  }
  if (pPassword != NULL && pPassword->n > 0 && pPassword->z != NULL &&
      getExtSourceTokenLogicalLen(pPassword) >= TSDB_EXT_SOURCE_PASSWORD_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG,
                                            "PASSWORD is too long");
    goto _err;
  }
  if (pDb != NULL && pDb->n > 0 && pDb->z != NULL &&
      getExtSourceTokenLogicalLen(pDb) >= TSDB_EXT_SOURCE_DATABASE_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_EXT_IDENTIFIER_TOO_LONG,
                                            "DATABASE is too long");
    goto _err;
  }
  if (pSchema != NULL && pSchema->n > 0 && pSchema->z != NULL &&
      getExtSourceTokenLogicalLen(pSchema) >= TSDB_EXT_SOURCE_SCHEMA_LEN) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_EXT_IDENTIFIER_TOO_LONG,
                                            "SCHEMA is too long");
    goto _err;
  }
  TRIM_STRING_FORM_ID_TOKEN(pStmt->sourceName, pName);
  if (strlen(pStmt->sourceName) < sourceNameLen) {
    pCxt->errCode = generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_EXT_IDENTIFIER_TOO_LONG,
                                            "External source name is too long");
    goto _err;
  }
  pStmt->sourceType = parseExtSourceType(pType);
  (void)trimString(pHost->z, pHost->n, pStmt->host, sizeof(pStmt->host));
  pStmt->port = taosStr2Int32(pPort->z, NULL, 10);
  if (pUser != NULL && pUser->n > 0 && pUser->z != NULL) {
    (void)trimString(pUser->z, pUser->n, pStmt->user, sizeof(pStmt->user));
  }
  if (pPassword != NULL && pPassword->n > 0 && pPassword->z != NULL) {
    (void)trimString(pPassword->z, pPassword->n, pStmt->password, sizeof(pStmt->password));
  }
  if (pDb != NULL && pDb->n > 0 && pDb->z != NULL) {
    if (pDb->n > 2 && (pDb->z[0] == '\'' || pDb->z[0] == '"')) {
      (void)trimString(pDb->z, pDb->n, pStmt->database, sizeof(pStmt->database));
    } else {
      COPY_STRING_FORM_ID_TOKEN(pStmt->database, pDb);
    }
  }
  if (pSchema != NULL && pSchema->n > 0 && pSchema->z != NULL) {
    if (pSchema->n > 2 && (pSchema->z[0] == '\'' || pSchema->z[0] == '"')) {
      (void)trimString(pSchema->z, pSchema->n, pStmt->schemaName, sizeof(pStmt->schemaName));
    } else {
      COPY_STRING_FORM_ID_TOKEN(pStmt->schemaName, pSchema);
    }
  }
  pStmt->pOptions = pOptions;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

/* InfluxDB-style CREATE where api_token replaces user+password.
 * The api_token is injected into the options list as a key-value pair. */
SNode* createCreateExtSourceStmtInflux(SAstCreateContext* pCxt, bool ignoreExists,
    const SToken* pName, const SToken* pType, const SToken* pHost,
    const SToken* pPort, const SToken* pApiToken,
    const SToken* pDb, const SToken* pSchema, SNodeList* pOptions) {
  /* Convert api_token value into an options node and prepend to pOptions */
  SExtOptionNode* pOptNode = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXT_OPTION, (SNode**)&pOptNode);
  CHECK_MAKE_NODE(pOptNode);
  tstrncpy(pOptNode->key, "api_token", TSDB_EXT_SOURCE_OPTION_KEY_LEN);
  /* pApiToken is a NK_STRING - strip surrounding quotes for the value */
  if (pApiToken->n > 2 && (pApiToken->z[0] == '\'' || pApiToken->z[0] == '"')) {
    uint32_t vlen = pApiToken->n - 2;
    if (vlen >= TSDB_EXT_SOURCE_OPTION_VALUE_LEN) vlen = TSDB_EXT_SOURCE_OPTION_VALUE_LEN - 1;
    (void)memcpy(pOptNode->value, pApiToken->z + 1, vlen);
    pOptNode->value[vlen] = '\0';
  } else {
    COPY_STRING_FORM_ID_TOKEN(pOptNode->value, pApiToken);
  }
  /* Prepend the api_token option to the existing options list */
  SNodeList* pAllOpts = pOptions;
  if (pAllOpts == NULL) {
    pCxt->errCode = nodesMakeList(&pAllOpts);
    if (pCxt->errCode != TSDB_CODE_SUCCESS || pAllOpts == NULL) {
      nodesDestroyNode((SNode*)pOptNode);
      goto _err;
    }
  }
  pCxt->errCode = nodesListPushFront(pAllOpts, (SNode*)pOptNode);
  if (pCxt->errCode != TSDB_CODE_SUCCESS) {
    nodesDestroyNode((SNode*)pOptNode);
    nodesDestroyList(pAllOpts);
    goto _err;
  }
  /* Empty user and password tokens for InfluxDB (password check is skipped for influxdb) */
  SToken emptyUser = {.type = TK_NK_STRING, .z = "", .n = 2};
  SToken emptyPwd  = {.type = TK_NK_STRING, .z = "''", .n = 2};
  SNode* pResult = createCreateExtSourceStmt(pCxt, ignoreExists, pName, pType, pHost, pPort,
                                              &emptyUser, &emptyPwd, pDb, pSchema, pAllOpts);
  return pResult;
_err:
  return NULL;
}

SNode* createAlterExtSourceStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pName, SNodeList* pAlterClauses) {
  SAlterExtSourceStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_EXT_SOURCE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (!validateExtSourceNameToken(pCxt, pName)) {
    goto _err;
  }
  pStmt->ignoreNotExists = ignoreNotExists;
  TRIM_STRING_FORM_ID_TOKEN(pStmt->sourceName, pName);
  pStmt->pAlterItems = pAlterClauses;
  pStmt->capAction = EXT_CAP_ACTION_NONE;
  pStmt->capKind = EXT_DEMOTE_KIND_NONE;
  pStmt->capValue[0] = '\0';
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

static bool extTokenEqualNoCase(const SToken* pToken, const char* pLit) {
  if (NULL == pToken || NULL == pLit || NULL == pToken->z || pToken->n <= 0) {
    return false;
  }

  int32_t litLen = (int32_t)strlen(pLit);
  if (litLen != pToken->n) {
    return false;
  }

  return taosStrncasecmp(pToken->z, pLit, litLen) == 0;
}

SNode* createAlterExtSourceCapStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pName,
                                   const SToken* pAction, const SToken* pKind, const SToken* pValue) {
  SAlterExtSourceStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_ALTER_EXT_SOURCE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (!validateExtSourceNameToken(pCxt, pName)) {
    goto _err;
  }

  pStmt->ignoreNotExists = ignoreNotExists;
  TRIM_STRING_FORM_ID_TOKEN(pStmt->sourceName, pName);
  pStmt->pAlterItems = NULL;

  if (extTokenEqualNoCase(pAction, "enable")) {
    pStmt->capAction = EXT_CAP_ACTION_ENABLE;
  } else if (extTokenEqualNoCase(pAction, "disable")) {
    pStmt->capAction = EXT_CAP_ACTION_DISABLE;
  } else {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }

  if (extTokenEqualNoCase(pKind, "function")) {
    pStmt->capKind = EXT_DEMOTE_KIND_FUNC;
  } else if (extTokenEqualNoCase(pKind, "clause")) {
    pStmt->capKind = EXT_DEMOTE_KIND_CLAUSE;
  } else if (extTokenEqualNoCase(pKind, "type")) {
    pStmt->capKind = EXT_DEMOTE_KIND_TYPE;
  } else if (extTokenEqualNoCase(pKind, "operator")) {
    pStmt->capKind = EXT_DEMOTE_KIND_OP;
  } else {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }

  if (NULL == pValue || pValue->n <= 0 || NULL == pValue->z) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }

  if (pValue->z[0] == '\'' || pValue->z[0] == '"') {
    (void)trimString(pValue->z, pValue->n, pStmt->capValue, sizeof(pStmt->capValue));
  } else {
    COPY_STRING_FORM_ID_TOKEN(pStmt->capValue, pValue);
  }

  if (pStmt->capValue[0] == '\0') {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    goto _err;
  }
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createDropExtSourceStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pName) {
  SDropExtSourceStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DROP_EXT_SOURCE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (!validateExtSourceNameToken(pCxt, pName)) {
    goto _err;
  }
  pStmt->ignoreNotExists = ignoreNotExists;
  TRIM_STRING_FORM_ID_TOKEN(pStmt->sourceName, pName);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createShowExtSourcesStmt(SAstCreateContext* pCxt) {
  SShowExtSourcesStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_EXT_SOURCES_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createDescribeExtSourceStmt(SAstCreateContext* pCxt, const SToken* pName) {
  SDescribeExtSourceStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_DESCRIBE_EXT_SOURCE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (!validateExtSourceNameToken(pCxt, pName)) {
    goto _err;
  }
  TRIM_STRING_FORM_ID_TOKEN(pStmt->sourceName, pName);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createShowExtSourceCapabilityStmt(SAstCreateContext* pCxt, const SToken* pName, const SToken* pKeyword) {
  SShowExtSourceCapabilityStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  if (NULL == pKeyword || NULL == pKeyword->z || pKeyword->n <= 0 ||
      taosStrncasecmp(pKeyword->z, "capability", pKeyword->n) != 0 || pKeyword->n != (int32_t)strlen("capability")) {
    pCxt->errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
    return NULL;
  }

  pCxt->errCode = nodesMakeNode(QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (!validateExtSourceNameToken(pCxt, pName)) {
    goto _err;
  }
  TRIM_STRING_FORM_ID_TOKEN(pStmt->sourceName, pName);
  pStmt->pExtCapability = NULL;
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}
SNode* createRefreshExtSourceStmt(SAstCreateContext* pCxt, const SToken* pName) {
  SRefreshExtSourceStmt* pStmt = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REFRESH_EXT_SOURCE_STMT, (SNode**)&pStmt);
  CHECK_MAKE_NODE(pStmt);
  if (!validateExtSourceNameToken(pCxt, pName)) {
    goto _err;
  }
  TRIM_STRING_FORM_ID_TOKEN(pStmt->sourceName, pName);
  return (SNode*)pStmt;
_err:
  nodesDestroyNode((SNode*)pStmt);
  return NULL;
}

SNode* createExtOptionNode(SAstCreateContext* pCxt, const SToken* pKey, const SToken* pValue) {
  SExtOptionNode* pNode = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXT_OPTION, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  if (getExtSourceTokenLogicalLen(pKey) >= TSDB_EXT_SOURCE_OPTION_KEY_LEN ||
      getExtSourceTokenLogicalLen(pValue) >= TSDB_EXT_SOURCE_OPTION_VALUE_LEN) {
    pCxt->errCode = TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG;
    goto _err;
  }
  // key is NK_STRING - strip quotes
  COPY_STRING_FORM_STR_TOKEN(pNode->key, pKey);
  COPY_STRING_FORM_STR_TOKEN(pNode->value, pValue);
  if (0 == strcmp(pNode->value, "''") || 0 == strcmp(pNode->value, "\"\"")) {
    pNode->value[0] = '\0';
  }
  return (SNode*)pNode;
_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

// Same as createExtOptionNode but the key is an unquoted NK_ID token.
SNode* createExtOptionNodeFromId(SAstCreateContext* pCxt, const SToken* pKey, const SToken* pValue) {
  SExtOptionNode* pNode = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXT_OPTION, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  if (getExtSourceTokenLogicalLen(pKey) >= TSDB_EXT_SOURCE_OPTION_KEY_LEN ||
      getExtSourceTokenLogicalLen(pValue) >= TSDB_EXT_SOURCE_OPTION_VALUE_LEN) {
    pCxt->errCode = TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG;
    goto _err;
  }
  // key is NK_ID - copy as raw identifier (no quote stripping)
  COPY_STRING_FORM_ID_TOKEN(pNode->key, pKey);
  COPY_STRING_FORM_STR_TOKEN(pNode->value, pValue);
  if (0 == strcmp(pNode->value, "''") || 0 == strcmp(pNode->value, "\"\"")) {
    pNode->value[0] = '\0';
  }
  return (SNode*)pNode;
_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

SNode* createAlterExtClause(SAstCreateContext* pCxt, EExtAlterType alterType,
                             SNodeList* pOpts, const SToken* pVal) {
  SExtAlterClauseNode* pNode = NULL;
  CHECK_PARSER_STATUS(pCxt);
  pCxt->errCode = nodesMakeNode(QUERY_NODE_EXT_ALTER_CLAUSE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  pNode->alterType = alterType;
  if (alterType == EXT_ALTER_OPTIONS) {
    pNode->pOptions = pOpts;
  } else if (pVal != NULL) {
    if ((alterType == EXT_ALTER_DATABASE &&
         getExtSourceTokenLogicalLen(pVal) >= TSDB_EXT_SOURCE_DATABASE_LEN) ||
        (alterType == EXT_ALTER_SCHEMA &&
         getExtSourceTokenLogicalLen(pVal) >= TSDB_EXT_SOURCE_SCHEMA_LEN)) {
      pCxt->errCode = TSDB_CODE_EXT_IDENTIFIER_TOO_LONG;
      goto _err;
    }
    // NK_STRING token - strip quotes/unescape; NK_INTEGER token - copy as-is.
    if (pVal->z[0] == '\'' || pVal->z[0] == '"') {
      (void)trimString(pVal->z, pVal->n, pNode->value, sizeof(pNode->value));
    } else {
      COPY_STRING_FORM_ID_TOKEN(pNode->value, pVal);
    }

    if ((alterType == EXT_ALTER_DATABASE || alterType == EXT_ALTER_SCHEMA) &&
        (0 == strcmp(pNode->value, "''") || 0 == strcmp(pNode->value, "\"\""))) {
      pNode->value[0] = '\0';
    }
  }
  return (SNode*)pNode;
_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

/* ---- FILE table source ---- */

SFileOptions parseFileOption(SAstCreateContext* pCxt, const SToken* pName, const SToken* pVal) {
  SFileOptions opt = {.header = -1, .delimiter = '\0'};
  if (!pName || pName->n == 0) return opt;

  if (pName->n == 6 && taosStrncasecmp(pName->z, "header", 6) == 0) {
    // header = 1/0/true/false
    if (pVal->type == TK_NK_INTEGER) {
      opt.header = (int8_t)(pVal->z[0] != '0');
    } else if (pVal->type == TK_TRUE) {
      opt.header = 1;
    } else if (pVal->type == TK_FALSE) {
      opt.header = 0;
    } else if (pVal->type == TK_NK_BOOL) {
      // lowercase true/false tokenized as TK_NK_BOOL
      opt.header = (int8_t)(taosStrncasecmp(pVal->z, "true", 4) == 0);
    } else if (pVal->n >= 1) {
      // string "true" / "false"
      char buf[8] = {0};
      uint32_t len = TMIN(pVal->n, 7u);
      tstrncpy(buf, pVal->z, len + 1);
      opt.header = (int8_t)(taosStrncasecmp(buf, "true", 4) == 0 || buf[0] == '1');
    }
  } else if (pName->n == 9 && taosStrncasecmp(pName->z, "delimiter", 9) == 0) {
    // delimiter = ','  -  must be exactly one char inside quotes
    if (pVal->n == 3 && (pVal->z[0] == '\'' || pVal->z[0] == '"')) {
      opt.delimiter = pVal->z[1];
    } else {
      pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                           "FILE: delimiter must be a single character");
    }
  }
  return opt;
}

SNode* createFileTableNode(SAstCreateContext* pCxt, const SToken* pPath, const SToken* pSchemaDecl,
                           bool header, char delimiter, SToken* pTableAlias) {
  CHECK_PARSER_STATUS(pCxt);
  if (!checkTableName(pCxt, pTableAlias)) {
    return NULL;
  }
  if (!pPath || pPath->n < 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "FILE requires a path string");
    return NULL;
  }
  // Reject empty path literal ''
  if (pPath->n == 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "FILE: path must not be empty");
    return NULL;
  }
  if (!pSchemaDecl || pSchemaDecl->n < 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "FILE requires a column_list string");
    return NULL;
  }
  if (pSchemaDecl->n == 2) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "FILE: column_list must not be empty");
    return NULL;
  }

  SFileTableNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_FILE_TABLE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);

  // Strip surrounding quotes from path and schemaDecl
  uint32_t pathLen   = pPath->n >= 2 ? pPath->n - 2 : 0;
  uint32_t schemaLen = pSchemaDecl->n >= 2 ? pSchemaDecl->n - 2 : 0;

  pNode->path = taosMemoryMalloc(pathLen + 1);
  if (!pNode->path) { pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY; goto _err; }
  if (pathLen > 0) tstrncpy(pNode->path, pPath->z + 1, pathLen + 1);
  else pNode->path[0] = '\0';

  pNode->schemaDecl = taosMemoryMalloc(schemaLen + 1);
  if (!pNode->schemaDecl) { pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY; goto _err; }
  if (schemaLen > 0) tstrncpy(pNode->schemaDecl, pSchemaDecl->z + 1, schemaLen + 1);
  else pNode->schemaDecl[0] = '\0';

  pNode->header    = header;
  pNode->delimiter = (delimiter != '\0') ? delimiter : ',';

  if (NULL != pTableAlias && TK_NK_NIL != pTableAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pTableAlias);
  } else {
    taosRandStr(pNode->table.tableAlias, 32);
  }
  return (SNode*)pNode;
_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

int8_t timeAlignOutputRaw(const SToken* pBool) {
  if (pBool == NULL || pBool->z == NULL) return -1;
  return IS_TRUE_STR(pBool->z, pBool->n) ? 1 : 0;
}

SNode* createTimeAlignTableNode(SAstCreateContext* pCxt, SToken* pFuncName, SToken* pDbName,
                                SToken* pTableName, const STimeAlignArgs* pArgs, SToken* pTableAlias) {
  CHECK_PARSER_STATUS(pCxt);
  if (pFuncName == NULL || pFuncName->n != 10 || strncasecmp(pFuncName->z, "time_align", 10) != 0) {
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                         "unsupported table function in TABLE(...)");
    return NULL;
  }
  // An explicit database qualifier must go through checkDbName() like every
  // other table reference: it strips the backtick escapes.  Copying the raw
  // token makes a quoted qualifier such as `db`.`tbl` reach the catalog with
  // its backticks still attached, and the metadata lookup then fails with
  // "Database does not exist".
  CHECK_NAME(checkTableDbName(pCxt, pDbName, pTableName));
  CHECK_NAME(checkTableName(pCxt, pTableName));
  CHECK_NAME(checkTableName(pCxt, pTableAlias));

  STimeAlignTableNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TIME_ALIGN_TABLE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);

  if (pDbName != NULL && TK_NK_NIL != pDbName->type) {
    COPY_STRING_FORM_ID_TOKEN(pNode->dbName, pDbName);
  } else if (pCxt->pQueryCxt->db) {
    snprintf(pNode->dbName, sizeof(pNode->dbName), "%s", pCxt->pQueryCxt->db);
  }
  COPY_STRING_FORM_ID_TOKEN(pNode->tbName, pTableName);

  pNode->outputRaw = (pArgs != NULL && pArgs->outputRaw == 1);
  if (pArgs != NULL && TK_NK_NIL != pArgs->columnList.type && pArgs->columnList.n >= 2) {
    uint32_t len = pArgs->columnList.n - 2;
    pNode->columnList = taosMemoryMalloc(len + 1);
    if (pNode->columnList == NULL) {
      pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY;
      goto _err;
    }
    if (len > 0) {
      tstrncpy(pNode->columnList, pArgs->columnList.z + 1, len + 1);
    } else {
      pNode->columnList[0] = '\0';
    }
  }

  if (pTableAlias != NULL && TK_NK_NIL != pTableAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pTableAlias);
  } else {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pTableName);
  }
  return (SNode*)pNode;
_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

SNode* createTimeAlignTableNodeWithTable(SAstCreateContext* pCxt, SToken* pFuncName, SNode* pTable,
                                         const STimeAlignArgs* pArgs, SToken* pTableAlias) {
  if (pTable == NULL || TSDB_CODE_SUCCESS != pCxt->errCode) {
    nodesDestroyNode(pTable);
    return NULL;
  }
  if (pFuncName == NULL || pFuncName->n != 10 || strncasecmp(pFuncName->z, "time_align", 10) != 0) {
    nodesDestroyNode(pTable);
    pCxt->errCode = generateSyntaxErrMsg(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                         "unsupported table function in TABLE(...)");
    return NULL;
  }
  if (!checkTableName(pCxt, pTableAlias)) {
    nodesDestroyNode(pTable);
    return NULL;
  }

  STimeAlignTableNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_TIME_ALIGN_TABLE, (SNode**)&pNode);
  if (pNode == NULL) {
    nodesDestroyNode(pTable);
    return NULL;
  }
  pNode->pRealTableNode = pTable;
  tstrncpy(pNode->dbName, ((STableNode*)pTable)->dbName, sizeof(pNode->dbName));
  tstrncpy(pNode->tbName, ((STableNode*)pTable)->tableName, sizeof(pNode->tbName));

  pNode->outputRaw = (pArgs != NULL && pArgs->outputRaw == 1);
  if (pArgs != NULL && TK_NK_NIL != pArgs->columnList.type && pArgs->columnList.n >= 2) {
    uint32_t len = pArgs->columnList.n - 2;
    pNode->columnList = taosMemoryMalloc(len + 1);
    if (pNode->columnList == NULL) {
      pCxt->errCode = TSDB_CODE_OUT_OF_MEMORY;
      nodesDestroyNode((SNode*)pNode);
      return NULL;
    }
    if (len > 0) {
      tstrncpy(pNode->columnList, pArgs->columnList.z + 1, len + 1);
    } else {
      pNode->columnList[0] = '\0';
    }
  }

  if (pTableAlias != NULL && TK_NK_NIL != pTableAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pTableAlias);
  } else {
    tstrncpy(pNode->table.tableAlias, ((STableNode*)pTable)->tableAlias, sizeof(pNode->table.tableAlias));
  }
  return (SNode*)pNode;
}

SNode* createRealTableNodeExt3(SAstCreateContext* pCxt,
    SToken* pSeg1, SToken* pSeg2, SToken* pTableName, SToken* pAlias) {
  CHECK_PARSER_STATUS(pCxt);
  // Strip backtick/quote escapes from all path segments (matching createRealTableNode behavior)
  trimEscape(pCxt, pSeg1, true);
  trimEscape(pCxt, pSeg2, true);
  trimEscape(pCxt, pTableName, true);
  if (NULL != pAlias && TK_NK_NIL != pAlias->type) trimEscape(pCxt, pAlias, true);
  SRealTableNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REAL_TABLE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  pNode->numPathSegments = 3;
  COPY_STRING_FORM_ID_TOKEN(pNode->extSeg[0], pSeg1);
  COPY_STRING_FORM_ID_TOKEN(pNode->extSeg[1], pSeg2);
  COPY_STRING_FORM_ID_TOKEN(pNode->table.tableName, pTableName);
  pNode->table.dbName[0] = '\0';  // 3-seg cannot be local, leave dbName empty
  if (NULL != pAlias && TK_NK_NIL != pAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pAlias);
  } else {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pTableName);
  }
  return (SNode*)pNode;
_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}

// Four-segment external path: src.mid0.mid1.table.
// The source name and both intermediate segments are carried in extSeg[0..2];
// table.dbName stays empty because a 4-segment path can never be a local table.
SNode* createRealTableNodeExt4(SAstCreateContext* pCxt, SToken* pSeg1, SToken* pSeg2, SToken* pSeg3,
                               SToken* pTableName, SToken* pAlias) {
  CHECK_PARSER_STATUS(pCxt);
  // Strip backtick/quote escapes from all path segments (matching createRealTableNode behavior)
  trimEscape(pCxt, pSeg1, true);
  trimEscape(pCxt, pSeg2, true);
  trimEscape(pCxt, pSeg3, true);
  trimEscape(pCxt, pTableName, true);
  if (NULL != pAlias && TK_NK_NIL != pAlias->type) trimEscape(pCxt, pAlias, true);
  SRealTableNode* pNode = NULL;
  pCxt->errCode = nodesMakeNode(QUERY_NODE_REAL_TABLE, (SNode**)&pNode);
  CHECK_MAKE_NODE(pNode);
  pNode->numPathSegments = 4;
  COPY_STRING_FORM_ID_TOKEN(pNode->extSeg[0], pSeg1);
  COPY_STRING_FORM_ID_TOKEN(pNode->extSeg[1], pSeg2);
  COPY_STRING_FORM_ID_TOKEN(pNode->extSeg[2], pSeg3);
  COPY_STRING_FORM_ID_TOKEN(pNode->table.tableName, pTableName);
  pNode->table.dbName[0] = '\0';  // 4-seg cannot be local, leave dbName empty
  if (NULL != pAlias && TK_NK_NIL != pAlias->type) {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pAlias);
  } else {
    COPY_STRING_FORM_ID_TOKEN(pNode->table.tableAlias, pTableName);
  }
  return (SNode*)pNode;
_err:
  nodesDestroyNode((SNode*)pNode);
  return NULL;
}
