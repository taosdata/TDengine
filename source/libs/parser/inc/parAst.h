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

#ifndef _TD_AST_CREATE_FUNCS_H_
#define _TD_AST_CREATE_FUNCS_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "cmdnodes.h"
#include "parToken.h"
#include "parUtil.h"
#include "parser.h"
#include "querynodes.h"
#include "tmsg.h"

typedef struct SAstCreateContext {
  SParseContext*         pQueryCxt;
  SMsgBuf                msgBuf;
  bool                   notSupport;
  SNode*                 pRootNode;
  int16_t                placeholderNo;
  SArray*                pPlaceholderValues;
  int32_t                errCode;
  int32_t                lookaheadPos;
  int32_t                trailingTriviaPos;
  SStreamCreateTimeInfo* pStreamTimeInfo;
  // Set when the SQL contains a TK_XOR token. It only gates whether MySQL-style
  // truthy boolean operands (SRawExprNode.isTruthyBool, see querynodes.h) are
  // accepted by the grammar; non-XOR SQL retains the original strict predicate
  // grammar and its legacy syntax errors. It does not alter the truthy marker
  // semantics themselves.
  bool                   hasXor;
  size_t                 statementEnd;
  size_t                 cqQueryBodyPos;
  bool                   cqQuery;
} SAstCreateContext;

// Truthy boolean operand marker helpers used by SQL grammar actions (sql.y)
// to tag wrappers derived from expr_or_subquery; see SRawExprNode.isTruthyBool
// in querynodes.h for the underlying field.
bool   isRawExprNodeTruthyBool(const SNode* pNode);
SNode* setRawExprNodeIsTruthyBool(SNode* pNode, bool isTruthyBool);

typedef enum ECqTopicOptionKind {
  CQ_TOPIC_OPTION_TYPE,
  CQ_TOPIC_OPTION_START,
  CQ_TOPIC_OPTION_END,
  CQ_TOPIC_OPTION_INTERVAL,
  CQ_TOPIC_OPTION_DELAY,
} ECqTopicOptionKind;

typedef struct SCqTopicOption {
  ECqTopicOptionKind kind;
  SNode*             pValue;
} SCqTopicOption;

typedef enum EStreamOptionType {
  STREAM_TRIGGER_OPTION_WATERMARK = 1,
  STREAM_TRIGGER_OPTION_EXPIRED_TIME,
  STREAM_TRIGGER_OPTION_IGNORE_DISORDER,
  STREAM_TRIGGER_OPTION_DELETE_RECALC,
  STREAM_TRIGGER_OPTION_DELETE_OUTPUT_TABLE,
  STREAM_TRIGGER_OPTION_FILL_HISTORY,
  STREAM_TRIGGER_OPTION_FILL_HISTORY_FIRST,
  STREAM_TRIGGER_OPTION_CALC_NOTIFY_ONLY,
  STREAM_TRIGGER_OPTION_LOW_LATENCY_CALC,
  STREAM_TRIGGER_OPTION_PRE_FILTER,
  STREAM_TRIGGER_OPTION_FORCE_OUTPUT,
  STREAM_TRIGGER_OPTION_MAX_DELAY,
  STREAM_TRIGGER_OPTION_EVENT_TYPE,
  STREAM_TRIGGER_OPTION_IGNORE_NODATA_TRIGGER,
  STREAM_TRIGGER_OPTION_IDLE_TIMEOUT,
  STREAM_TRIGGER_OPTION_FLUSH_ON_OUTER_CLOSE,
  STREAM_TRIGGER_OPTION_CONFIG,
} EStreamOptionType;

typedef enum EDatabaseOptionType {
  DB_OPTION_BUFFER = 1,
  DB_OPTION_CACHEMODEL,
  DB_OPTION_CACHESIZE,
  DB_OPTION_COMP,
  DB_OPTION_DAYS,
  DB_OPTION_FSYNC,
  DB_OPTION_MAXROWS,
  DB_OPTION_MINROWS,
  DB_OPTION_KEEP,
  DB_OPTION_PAGES,
  DB_OPTION_PAGESIZE,
  DB_OPTION_TSDB_PAGESIZE,
  DB_OPTION_PRECISION,
  DB_OPTION_REPLICA,
  DB_OPTION_STRICT,
  DB_OPTION_WAL,
  DB_OPTION_VGROUPS,
  DB_OPTION_SINGLE_STABLE,
  DB_OPTION_RETENTIONS,
  DB_OPTION_SCHEMALESS,
  DB_OPTION_WAL_RETENTION_PERIOD,
  DB_OPTION_WAL_RETENTION_SIZE,
  DB_OPTION_WAL_ROLL_PERIOD,
  DB_OPTION_WAL_SEGMENT_SIZE,
  DB_OPTION_STT_TRIGGER,
  DB_OPTION_TABLE_PREFIX,
  DB_OPTION_TABLE_SUFFIX,
  DB_OPTION_SS_CHUNKPAGES,
  DB_OPTION_SS_KEEPLOCAL,
  DB_OPTION_SS_COMPACT,
  DB_OPTION_KEEP_TIME_OFFSET,
  DB_OPTION_ENCRYPT_ALGORITHM,
  DB_OPTION_DNODES,
  DB_OPTION_COMPACT_INTERVAL,
  DB_OPTION_COMPACT_TIME_RANGE,
  DB_OPTION_COMPACT_TIME_OFFSET,
  DB_OPTION_IS_AUDIT,
  DB_OPTION_ALLOW_DROP,
  DB_OPTION_SECURE_DELETE,
  DB_OPTION_CACHESHARDBITS,
  DB_OPTION_SECURITY_LEVEL,
  DB_OPTION_PARALLEL,
} EDatabaseOptionType;

typedef enum ETableOptionType {
  TABLE_OPTION_COMMENT = 1,
  TABLE_OPTION_MAXDELAY,
  TABLE_OPTION_WATERMARK,
  TABLE_OPTION_ROLLUP,
  TABLE_OPTION_TTL,
  TABLE_OPTION_SMA,
  TABLE_OPTION_DELETE_MARK,
  TABLE_OPTION_KEEP,
  TABLE_OPTION_VIRTUAL,
  TABLE_OPTION_SECURE_DELETE,
  TABLE_OPTION_SECURITY_LEVEL,
  TABLE_OPTION_RECORD_RECV_TIME,
} ETableOptionType;

typedef enum EColumnOptionType {
  COLUMN_OPTION_COMMENT = 1,
  COLUMN_OPTION_ENCODE,
  COLUMN_OPTION_COMPRESS,
  COLUMN_OPTION_LEVEL,
  COLUMN_OPTION_PRIMARYKEY,
} EColumnOptionType;

typedef enum EBnodeOptionType {
  BNODE_OPTION_PROTOCOL = 1,
} EBnodeOptionType;

typedef struct SAlterOption {
  int32_t    type;
  SToken     val;
  SNodeList* pList;
} SAlterOption;

typedef struct SStreamTriggerOption {
  int32_t type;
  int64_t flag;
  SToken  val;
  SNode*  pNode;
  SToken  first;
  SToken  last;
} SStreamTriggerOption;

typedef struct STokenPair {
  SToken first;
  SToken second;
} STokenPair;

typedef struct STokenTriplet {
  ENodeType type;
  int32_t   numOfName;
  SToken    name[5];  // up to 5 parts: [source.]db[.schema].table.col
} STokenTriplet;

typedef struct SSqlWindowFrameExtent {
  SSqlWindowBound start;
  SSqlWindowBound end;
} SSqlWindowFrameExtent;

typedef struct {
  SToken     first;
  SToken     second;
  int16_t    objType;
  SNodeList* cols;
} SPrivLevelArgs;

typedef struct SShowTablesOption {
  EShowKind kind;
  SToken    dbName;
} SShowTablesOption;

typedef enum EXnodeResourceType {
  XNODE_UNKNOWN = 0,
  XNODE_TASK = 1,
  XNODE_AGENT = 2,
  XNODE_JOB = 3,
} EXnodeResourceType;

extern SToken nil_token;

void initAstCreateContext(SParseContext* pParseCxt, SAstCreateContext* pCxt);

SNode* createRawExprNode(SAstCreateContext* pCxt, const SToken* pToken, SNode* pNode);
SNode* createRawExprNodeExt(SAstCreateContext* pCxt, const SToken* pStart, const SToken* pEnd, SNode* pNode);
SNode* setRawExprNodeIsPseudoColumn(SAstCreateContext* pCxt, SNode* pNode, bool isPseudoColumn);
SNode* releaseRawExprNode(SAstCreateContext* pCxt, SNode* pNode);
SToken getTokenFromRawExprNode(SAstCreateContext* pCxt, SNode* pNode);

SNodeList* createNodeList(SAstCreateContext* pCxt, SNode* pNode);
SNodeList* addNodeToList(SAstCreateContext* pCxt, SNodeList* pList, SNode* pNode);

SPrivSetArgs privArgsAdd(SAstCreateContext* pCxt, SPrivSetArgs prev, SPrivSetArgs curr);
SPrivSetArgs privArgsSetType(SAstCreateContext* pCxt, EPrivType type);
SPrivSetArgs privArgsSetCols(SAstCreateContext* pCxt, SNodeList* selectCols, SNodeList* insertCols,
                             SNodeList* updateCols);
SPrivSetArgs privArgsSet(SAstCreateContext* pCxt, int32_t type, SToken* t1, SToken* t2);

SNode*     createPlaceHolderColumnNode(SAstCreateContext* pCxt, SNode* pColId);
SNode*     createColumnNode(SAstCreateContext* pCxt, SToken* pTableAlias, SToken* pColumnName);
SNode*     createCqLiteralNode(SAstCreateContext* pCxt, SToken* pToken);
SNode*     createColumnNodeExt(SAstCreateContext* pCxt, SToken* pTableAlias, SToken* pColumnName, int8_t type);
SNode*     createValueNode(SAstCreateContext* pCxt, int32_t dataType, const SToken* pLiteral);
SNode*     createBinaryLiteralValueNode(SAstCreateContext* pCxt, const SToken* pLiteral);
SNode*     markBinaryLiteralValue(SNode* pNode, int32_t flags);
SNode*     markUnaryPlusBinaryLiteral(SNode* pNode);
SNode*     createNullValueNode(SAstCreateContext* pCxt);
SNode*     createRawValueNode(SAstCreateContext* pCxt, int32_t dataType, const SToken* pLiteral, SNode* pNode);
SNode*     createRawValueNodeExt(SAstCreateContext* pCxt, int32_t dataType, const SToken* pLiteral, SNode* pLeft,
                                 SNode* pRight);
SNodeList* createHintNodeList(SAstCreateContext* pCxt, const SToken* pLiteral);
SNode*     createIdentifierValueNode(SAstCreateContext* pCxt, SToken* pLiteral);
SNode*     createDurationValueNode(SAstCreateContext* pCxt, const SToken* pLiteral);
SNode*     createTimeOffsetValueNode(SAstCreateContext* pCxt, const SToken* pLiteral);
SNode*     createDefaultDatabaseCondValue(SAstCreateContext* pCxt);
SNode*     createPlaceholderValueNode(SAstCreateContext* pCxt, const SToken* pLiteral);
SNode*     createDurationPlaceholderValueNode(SAstCreateContext* pCxt, const SToken* pLiteral);
SNode*     setProjectionAlias(SAstCreateContext* pCxt, SNode* pNode, SToken* pAlias);
SNode*     createLogicConditionNode(SAstCreateContext* pCxt, ELogicConditionType type, SNode* pParam1, SNode* pParam2);
SNode*     createOperatorNode(SAstCreateContext* pCxt, EOperatorType type, SNode* pLeft, SNode* pRight);
SNode*     createIsBooleanTestNode(SAstCreateContext* pCxt, SNode* pExpr, const SToken* pTestToken, bool isNegated,
                                   const SToken* pEndToken);
SNode*     createBangNeOperatorNode(SAstCreateContext* pCxt, SNode* pLeft, SNode* pRight);
SNode*     createBetweenAnd(SAstCreateContext* pCxt, SNode* pExpr, SNode* pLeft, SNode* pRight);
SNode*     createNotBetweenAnd(SAstCreateContext* pCxt, SNode* pExpr, SNode* pLeft, SNode* pRight);
SNode*     createFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList);
SNode*     createDistinctFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList);
SNode*     createPHTbnameFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList);
SNode*     createPHRollupTagFunctionNode(SAstCreateContext* pCxt, const SToken* pFuncName, SNodeList* pParameterList);
SNode*     createCastFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, SDataType dt);
SNode*     createPositionFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2);
SNode*     createTrimFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, ETrimType type);
SNode*     createTrimFunctionNodeExt(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2, ETrimType type);
SNode*     createSubstrFunctionNode(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2);
SNode*     createSubstrFunctionNodeExt(SAstCreateContext* pCxt, SNode* pExpr, SNode* pExpr2, SNode* pExpr3);
SNode*     createNodeListNode(SAstCreateContext* pCxt, SNodeList* pList);
SNode*     createNodeListNodeEx(SAstCreateContext* pCxt, SNode* p1, SNode* p2);
SNode*     createRealTableNode(SAstCreateContext* pCxt, SToken* pDbName, SToken* pTableName, SToken* pTableAlias);
SNode*     createPlaceHolderTableNode(SAstCreateContext* pCxt, EStreamPlaceholder type, SToken* pTableAlias);
SNode*     createStreamNode(SAstCreateContext* pCxt, SToken* pDbName, SToken* pStreamName);
SNode*     createTextTableNode(SAstCreateContext* pCxt, SNodeList* pColDefs, SNodeList* pRows, SToken* pTableAlias);

typedef struct SFileOptions {
  int8_t header;     // -1 = unset; 0 = false; 1 = true
  char   delimiter;  // '\0' = unset; otherwise the delimiter char
} SFileOptions;

SFileOptions parseFileOption(SAstCreateContext* pCxt, const SToken* pName, const SToken* pVal);
int8_t       timeAlignOutputRaw(const SToken* pBool);
SNode*       createFileTableNode(SAstCreateContext* pCxt, const SToken* pPath, const SToken* pSchemaDecl,
                                 bool header, char delimiter, SToken* pTableAlias);

typedef struct STimeAlignArgs {
  int8_t outputRaw;       // -1 = unset (default false); 0 = false; 1 = true
  SToken columnList;      // string literal token; TK_NK_NIL when unset
} STimeAlignArgs;

SNode* createTimeAlignTableNode(SAstCreateContext* pCxt, SToken* pFuncName, SToken* pDbName,
                                SToken* pTableName, const STimeAlignArgs* pArgs, SToken* pTableAlias);
SNode* createTimeAlignTableNodeWithTable(SAstCreateContext* pCxt, SToken* pFuncName, SNode* pTable,
                                         const STimeAlignArgs* pArgs, SToken* pTableAlias);
SNode*     createTempTableNode(SAstCreateContext* pCxt, SNode* pSubquery, SToken* pTableAlias);
SNode*     createJoinTableNode(SAstCreateContext* pCxt, EJoinType type, EJoinSubType stype, SNode* pLeft, SNode* pRight,
                               SNode* pJoinCond);
SNode*     createViewNode(SAstCreateContext* pCxt, SToken* pDbName, SToken* pViewName);
SNode*     createLimitNode(SAstCreateContext* pCxt, SNode* pLimit, SNode* pOffset);
SNode*     createOrderByExprNode(SAstCreateContext* pCxt, SNode* pExpr, EOrder order, ENullOrder nullOrder);
SNode*     createSessionWindowNode(SAstCreateContext* pCxt, SNode* pCol, SNode* pGap);
SNode* createStateWindowNode(SAstCreateContext* pCxt, SNodeList* pExprList, SNodeList* pOptions, SNode* pTrueForLimit);
SNode* createEventWindowNode(SAstCreateContext* pCxt, SNode* pStartCond, SNode* pEndCond, SNode* pTrueForLimit);
SNode* createEventStartLeafNode(SAstCreateContext* pCxt, SNode* pCond, SNode* pTrueFor);
SNode* createTrueForCountNode(SAstCreateContext* pCxt, const SToken* pCount);
SNode* createTrueForCountTagNode(SAstCreateContext* pCxt, SNode* pCountCol);
SNode* createTrueForAndNode(SAstCreateContext* pCxt, SNode* pDuration, const SToken* pCount, SNode* pCountCol);
SNode* createTrueForOrNode(SAstCreateContext* pCxt, SNode* pDuration, const SToken* pCount, SNode* pCountCol);
SNode*     createTrueForDurationNode(SAstCreateContext* pCxt, SNode* pDuration);
SNode*     createTrueForFullNode(SAstCreateContext* pCxt, SNode* pWindowLimit, SNode* pStartLimit, SNode* pEndLimit);
SNode*     createCountWindowNode(SAstCreateContext* pCxt, const SToken* pCountToken, const SToken* pSlidingToken,
                                 SNodeList* pColList);
SNode*     createCountWindowNodeFromArgs(SAstCreateContext* pCxt, SNode* args);
SNode*     createAnomalyWindowNode(SAstCreateContext* pCxt, SNodeList* pExprList);
SNode*     createIntervalWindowNodeExt(SAstCreateContext* pCxt, SNode* pInter, SNode* pSliding);
SNode*     createIntervalWindowNode(SAstCreateContext* pCxt, SNode* pInterval, SNode* pOffset, SNode* pSliding,
                                    SNode* pFill);
SNode*     createSlidingWindowNode(SAstCreateContext* pCxt, SNode* pSlidingVal, SNode* pOffset);
SNode*     setIntervalWindowSourceCols(SAstCreateContext* pCxt, SNode* pWindow, SNodeList* pSourceCols);
SNode*     setSlidingWindowSourceCols(SAstCreateContext* pCxt, SNode* pWindow, SNodeList* pSourceCols);
SNode*     createPeriodWindowNode(SAstCreateContext* pCxt, SNode* pPeriodTime, SNode* pOffset);
SNode*     createWindowOffsetNode(SAstCreateContext* pCxt, SNode* pStartOffset, SNode* pEndOffset);
SNode*          createSqlWindowSpecNode(SAstCreateContext* pCxt, SNodeList* pPartitionByList, SNodeList* pOrderByList,
                                        SNode* pFrame);
SNode*          createSqlWindowSpecRefNode(SAstCreateContext* pCxt, const SToken* pWindowName);
SNode*          createSqlWindowFrameNode(SAstCreateContext* pCxt, ESqlWindowFrameUnit unit, SSqlWindowBound start,
                                         SSqlWindowBound end, bool explicitFrame);
SSqlWindowBound createSqlWindowBound(ESqlWindowBoundType type, SNode* pOffset);
SNode*          createSqlNamedWindowNode(SAstCreateContext* pCxt, const SToken* pWindowName, SNode* pSpec);
SNode*          setFunctionOverClause(SAstCreateContext* pCxt, SNode* pFunc, SNode* pOver);
SNode*     createSurroundNode(SAstCreateContext* pCxt, SNode* pSurroundingTime, SNode* pValues);
SNode*     createFillNode(SAstCreateContext* pCxt, EFillMode mode, SNode* pValues);
SNode*     createFillNodeWithSurroundNode(SAstCreateContext* pCxt, EFillMode mode, SNode* pSurroundNode);
SNode*     createFillNodeWithSurroundingTime(SAstCreateContext* pCxt, EFillMode mode, SNode* pValues, SNode* pSurroundingTime);
SNode*     createGroupingSetNode(SAstCreateContext* pCxt, SNode* pNode);
SNode*     createInterpTimeRange(SAstCreateContext* pCxt, SNode* pStart, SNode* pEnd, SNode* pInterval);
SNode*     createInterpTimePoint(SAstCreateContext* pCxt, SNode* pPoint);
SNode*     createInterpTimeAround(SAstCreateContext* pCxt, SNode* pStart, SNode* pEnd, SNode* pInterval);
SNode*     createWhenThenNode(SAstCreateContext* pCxt, SNode* pWhen, SNode* pThen);
SNode*     createCaseWhenNode(SAstCreateContext* pCxt, SNode* pCase, SNodeList* pWhenThenList, SNode* pElse);
SNode*     createIfNode(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2, SNode* pExpr3);
SNode*     createNullIfNode(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2);
SNode*     createNvlNode(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2);
SNode*     createNvl2Node(SAstCreateContext* pCxt, SNode* pExpr1, SNode* pExpr2, SNode* pExpr3);
SNode*     createCoalesceNode(SAstCreateContext* pCxt, SNodeList* pParamList);
SNode*     createAlterTagValueNode(SAstCreateContext* pCxt, SToken* pTagName, SNode* pVal);
SNode*     createAlterTagValueNodeWithExpression(SAstCreateContext* pCxt, SToken* pTagName, const SToken* pattern, const SToken* replacement);
SNode*     createCountWindowArgs(SAstCreateContext* pCtx, const SToken* countToken, const SToken* slidingToken, SNodeList* colList);

SNode* addWhereClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pWhere);
SNode* addPartitionByClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pPartitionByList);
SNode* addWindowClauseClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pWindow);
SNode* addSqlWindowClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pWindowList);
SNode* addGroupByClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pGroupByList);
SNode* addHavingClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pHaving);
SNode* addOrderByClause(SAstCreateContext* pCxt, SNode* pStmt, SNodeList* pOrderByList);
SNode* addSlimitClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pSlimit);
SNode* addLimitClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pLimit);
SNode* addRangeClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pRange);
SNode* addEveryClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pEvery);
SNode* addFillClause(SAstCreateContext* pCxt, SNode* pStmt, SNode* pFill);
SNode* addJLimitClause(SAstCreateContext* pCxt, SNode* pJoin, SNode* pJLimit);
SNode* addWindowOffsetClause(SAstCreateContext* pCxt, SNode* pJoin, SNode* pWinOffset);
SNode* addWindowTimeClause(SAstCreateContext* pCxt, SNode* pJoin,
                           SNodeList* pWindowTime);
SNode* createSelectStmt(SAstCreateContext* pCxt, bool isDistinct, SNodeList* pProjectionList, SNode* pTable,
                        SNodeList* pHint);
SNode* setSelectStmtTagMode(SAstCreateContext* pCxt, SNode* pStmt, bool bSelectTags);
SNode* setSelectStmtWindowMode(SAstCreateContext* pCxt, SNode* pStmt, EWindowMode windowMode);
SNode* createSetOperator(SAstCreateContext* pCxt, ESetOperatorType type, SNode* pLeft, SNode* pRight);

SNode* createExternalWindowClause(SAstCreateContext* pCxt, SNode* pSubquery, SToken* pAlias, SNode* pFill);
SNode* createSimpleExternalWindowClause(SAstCreateContext* pCxt);

SDataType createDataType(uint8_t type);
SDataType createVarLenDataType(uint8_t type, const SToken* pLen);
SDataType createDecimalDataType(uint8_t type, const SToken* pPrecisionToken, const SToken* pScaleToken);

SNode* createDefaultDatabaseOptions(SAstCreateContext* pCxt);
SNode* createAlterDatabaseOptions(SAstCreateContext* pCxt);
SNode* setDatabaseOption(SAstCreateContext* pCxt, SNode* pOptions, EDatabaseOptionType type, void* pVal);
SNode* setAlterDatabaseOption(SAstCreateContext* pCxt, SNode* pOptions, SAlterOption* pAlterOption);
SNode* createCreateDatabaseStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pDbName, SNode* pOptions);
SNode* createDropDatabaseStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pDbName, bool force);
SNode* createAlterDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pOptions);
SNode* createFlushDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName);
SNode* createTrimDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName, int32_t maxSpeed);
SNode* createRebuildLastCacheStmt(SAstCreateContext* pCxt, SToken* pDbName, int8_t source);
SNode* createSsMigrateDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName);
SNode* createTrimDbWalStmt(SAstCreateContext* pCxt, SToken* pDbName);
SNode* createCompactStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pStart, SNode* pEnd, bool metaOnly,
                         bool force);
SNode* createCompactVgroupsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNodeList* vgidList, SNode* pStart,
                                SNode* pEnd, bool metaOnly, bool force);
SNode* createBackupStmt(SAstCreateContext* pCxt, bool isFull, SToken* pDnodeId, SToken* pBackupRoot,
                        SToken* pBackupChainId, SToken* pDbName, SToken* pPassword, int32_t parallel);
SNode* createDefaultTableOptions(SAstCreateContext* pCxt);
SNode* createAlterTableOptions(SAstCreateContext* pCxt);
SNode* setTableOption(SAstCreateContext* pCxt, SNode* pOptions, ETableOptionType type, void* pVal);

SNode* createCreateMountStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pMountName, SToken* pDnodeId,
                             SToken* pMountPath);
SNode* createDropMountStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pDbName);

STokenTriplet* createTokenTriplet(SAstCreateContext* pCxt, SToken pName);
STokenTriplet* setColumnName(SAstCreateContext* pCxt, STokenTriplet* pTokenTri, SToken pName);
SNode*         createColumnRefNodeByName(SAstCreateContext* pCxt, STokenTriplet* pTokenTri, SNode* pFilterCond);
SNode*         createColumnRefNodeByNode(SAstCreateContext* pCxt, SToken* pColName, SNode* pRef);
SNode*         createColumnRefNodeFromTriplet(SAstCreateContext* pCxt, SToken* pDb, SToken* pTable, SToken* pCol);
SNode*         createColumnRefNodeFromPair(SAstCreateContext* pCxt, SToken* pTable, SToken* pCol);
SNode*         createSeriesTagOperatorNode(SAstCreateContext* pCxt, const SToken* pTagName, const SToken* pTagValue);
SNode*         createSeriesTagListNode(SAstCreateContext* pCxt, SNode* pList, SNode* pOperator);
SNode* createReferenceDeclNode(SAstCreateContext* pCxt, const SToken* pAlias,
                               STokenTriplet* pTarget, const SToken* pTimeColumn);
SNode* createAlterTableReference(SAstCreateContext* pCxt, SNode* pRealTable,
                                 int8_t alterType, SNode* pDecl, const SToken* pAlias);
SNode*         createSeriesDeclNode(SAstCreateContext* pCxt, const SToken* pAlias, STokenTriplet* pTarget, SNode* pTagCond);
SNode*         createColumnDefNode(SAstCreateContext* pCxt, SToken* pColName, SDataType dataType, SNode* pOptions);
SNode*         createColumnDefNodeWithTagVal(SAstCreateContext* pCxt, SToken* pColName, SDataType dataType,
                                            SNode* pOptions, SNode* pTagVal);
SNode*         setColumnOptions(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pVal1, void* pVal2);
SNode*         setColumnOptionsPK(SAstCreateContext* pCxt, SNode* pOptions);
SNode*         setColumnReference(SAstCreateContext* pCxt, SNode* pOptions, SNode* pRef);
SNode*         createDefaultColumnOptions(SAstCreateContext* pCxt);
SNode*         createCreateTableStmt(SAstCreateContext* pCxt, bool ignoreExists, bool stableKeyword, SNode* pRealTable,
                                     SNodeList* pCols, SNodeList* pTags, SNode* pOptions);
SNode*         createCreateInheritedStableStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                                               SNodeList* pCols, SNodeList* pTags, SNodeList* pBaseOnList,
                                               SNode* pOptions);
SNode* createCreateSubTableClause(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable, SNode* pUseRealTable,
                                  SNodeList* pSpecificTags, SNodeList* pValsOfTags, SNode* pOptions);
SNode* createCreateVTableStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                              SNodeList* pCols, SNodeList* pSeriesList, SNodeList* pTags);
SNode* createCreateVSubTableStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                                 SNodeList* pSpecificColRefs, SNodeList* pColRefs, SNode* pUseRealTable,
                                 SNodeList* pSpecificTags, SNodeList* pValsOfTags,
                                 SNodeList* pSpecificTagRefs, SNodeList* pTagRefs,
                                 SNodeList* pSeriesList);
SNode* createCreateVSubTableStmtFromColDefs(SAstCreateContext* pCxt, bool ignoreExists, SNode* pRealTable,
                                            SNodeList* pColDefs, SNode* pUseRealTable,
                                            SNodeList* pSpecificTags, SNodeList* pValsOfTags);
SNode* createCreateSubTableFromFileClause(SAstCreateContext* pCxt, bool ignoreExists, SNode* pUseRealTable,
                                          SNodeList* pSpecificTags, const SToken* pFilePath);
SNode* createCreateMultiTableStmt(SAstCreateContext* pCxt, SNodeList* pSubTables);
SNode* createDropTableClause(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRealTable);
SNode* createDropTableStmt(SAstCreateContext* pCxt, bool withOpt, SNodeList* pTables);
SNode* createDropSuperTableStmt(SAstCreateContext* pCxt, bool withOpt, bool ignoreNotExists, SNode* pRealTable);
SNode* createDropVirtualTableStmt(SAstCreateContext* pCxt, bool withOpt, SNodeList* pTables);
SNode* createAlterTableModifyOptions(SAstCreateContext* pCxt, SNode* pRealTable, SNode* pOptions);
SNode* createAlterTableAddModifyCol(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                    SDataType dataType);
SNode* createAlterTableAddTagRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                 SDataType dataType, SNode* pRef);

SNode* createAlterTableAddModifyColOptions2(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType,
                                            SToken* pColName, SDataType dataType, SNode* pOptions);

SNode* createAlterTableAddModifyColOptions(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType,
                                           SToken* pColName, SNode* pOptions);
SNode* createAlterTableDropCol(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName);
SNode* createAlterTableRenameCol(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pOldColName,
                                 SToken* pNewColName);
SNode* createAlterTableAlterColRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                   SNode* pRef);
SNode* createAlterTableRemoveColRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pColName,
                                    const SToken* pLiteral);
SNode* createAlterTableAlterTagRef(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SToken* pTagName,
                                   SNode* pRef);
SNode* createAlterTableBaseOn(SAstCreateContext* pCxt, SNode* pRealTable, int8_t alterType, SNodeList* pBaseOnList);
SNode* createAlterTableAddSeries(SAstCreateContext* pCxt, SNode* pRealTable, SNode* pSeriesDecl);
SNode* createAlterTableRemoveSeries(SAstCreateContext* pCxt, SNode* pRealTable, const SToken* pAlias);
SNode* createAlterTableUpdateTagValClause(SAstCreateContext* pCxt, SNode* pRealTable, SNodeList* pTagList);
SNode* createAlterMultiTableUpdateTagValStmt(SAstCreateContext* pCxt, SNodeList* pTableList);
SNode* createAlterChildTableUpdateTagValStmt(SAstCreateContext* pCxt, SNode* pRealTable, SNodeList* pTagList, SNode* pWhere);
SNode* setAlterSuperTableType(SNode* pStmt);
SNode* setAlterVirtualTableType(SNode* pStmt);
SNode* createUseDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName);
SNode* createUseExtSourceStmt(SAstCreateContext* pCxt, SToken* pSrc, SToken* pNs1, SToken* pNs2);
SNode* setShowKind(SAstCreateContext* pCxt, SNode* pStmt, EShowKind showKind);
SNode* createShowStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowStmtWithFull(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowStmtWithLike(SAstCreateContext* pCxt, ENodeType type, SNode* pLikePattern);
SNode* createShowStmtWithCond(SAstCreateContext* pCxt, ENodeType type, SNode* pDbName, SNode* pTbName,
                              EOperatorType tableCondType);
SNode* createShowXNodeResourcesWhereStmt(SAstCreateContext* pCxt, EXnodeResourceType resourceType,
                                         int8_t xnodeDsnOutputMode, SNode* pWhere);
SNode* createShowXnodeStmtWithCond(SAstCreateContext* pCxt, ENodeType type, int8_t mode, SNode* pWhere);
SNode* createShowTablesStmt(SAstCreateContext* pCxt, SShowTablesOption option, SNode* pTbName,
                            EOperatorType tableCondType);
SNode* createShowVTablesStmt(SAstCreateContext* pCxt, SShowTablesOption option, SNode* pTbName,
                             EOperatorType tableCondType);
SNode* createShowSTablesStmt(SAstCreateContext* pCxt, SShowTablesOption option, SNode* pTbName,
                             EOperatorType tableCondType);
SNode* createShowCreateDatabaseStmt(SAstCreateContext* pCxt, SToken* pDbName);
SNode* createShowAliveStmt(SAstCreateContext* pCxt, SNode* pDbName, ENodeType type);
SNode* createShowCreateTableStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable);
SNode* createShowCreateTableStmtFull(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable);
SNode* createShowCreateVTableStmtFull(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable);
SNode* createShowCreateVTableStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable);
SNode* createShowCreateViewStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable);
SNode* createShowTableDistributedStmt(SAstCreateContext* pCxt, SNode* pRealTable);
SNode* createShowDnodeVariablesStmt(SAstCreateContext* pCxt, SNode* pDnodeId, SNode* pLikePattern);
SNode* createShowVnodesStmt(SAstCreateContext* pCxt, SNode* pDnodeId, SNode* pDnodeEndpoint);
SNode* createShowTableTagsStmt(SAstCreateContext* pCxt, SNode* pTbName, SNode* pDbName, SNodeList* pTags);

SDateTimeRangeNode* parseDateTimeRange(SAstCreateContext* pCxt, const SToken* token);
SIpRangeNode* parseIpRange(SAstCreateContext* pCxt, const SToken* token);
SUserOptions* mergeUserOptions(SAstCreateContext* pCxt, SUserOptions* a, SUserOptions* b);
void setUserOptionsTotpseed(SAstCreateContext* pCxt, SUserOptions* pUserOptions, const SToken* pTotpseed);
void setUserOptionsPassword(SAstCreateContext* pCxt, SUserOptions* pUserOptions, const SToken* pPassword);
SNode* createCreateUserStmt(SAstCreateContext* pCxt, SToken* pUserName, SUserOptions* pUserOptions, bool ignoreExists);
SNode* createAlterUserStmt(SAstCreateContext* pCxt, SToken* pUserName, SUserOptions* pUserOptions);
SNode* createDropUserStmt(SAstCreateContext* pCxt, SToken* pUserName, bool ignoreNotExists);
SNode* createCreateRoleStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pName);
SNode* createDropRoleStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pName);
SNode* createAlterRoleStmt(SAstCreateContext* pCxt, SToken* pName, int8_t alterType, void* alterInfo);
STokenOptions* mergeTokenOptions(SAstCreateContext* pCxt, STokenOptions* a, STokenOptions* b);
void setTokenOptionsProvider(SAstCreateContext* pCxt, STokenOptions* pTokenOptions, const SToken* pProvider);
void setTokenOptionsExtraInfo(SAstCreateContext* pCxt, STokenOptions* pTokenOptions, const SToken* pExtraInfo);
SNode* createCreateTokenStmt(SAstCreateContext* pCxt, SToken* pTokenName, SToken* pUserName, STokenOptions* pTokenOptions, bool ignoreExists);
SNode* createAlterTokenStmt(SAstCreateContext* pCxt, SToken* pTokenName, STokenOptions* pTokenOptions);
SNode* createDropTokenStmt(SAstCreateContext* pCxt, SToken* pTokenName, bool ignoreNotExists);
SNode* createCreateTotpSecretStmt(SAstCreateContext* pCxt, SToken* pUserName);
SNode* createDropTotpSecretStmt(SAstCreateContext* pCxt, SToken* pUserName);

SNode* createDropEncryptAlgrStmt(SAstCreateContext* pCxt, SToken* algorithmId);
SNode* createCreateDnodeStmt(SAstCreateContext* pCxt, const SToken* pFqdn, const SToken* pPort);
SNode* createDropDnodeStmt(SAstCreateContext* pCxt, const SToken* pDnode, bool force, bool unsafe);
SNode* createAlterDnodeStmt(SAstCreateContext* pCxt, const SToken* pDnode, const SToken* pConfig, const SToken* pValue);
SNode* createCreateAlgrStmt(SAstCreateContext* pCxt, SToken* algorithmId, const SToken* name, const SToken* desc, const SToken* type, const SToken* osslAlgrName);
SNode* createCreateAnodeStmt(SAstCreateContext* pCxt, const SToken* pUrl);
SNode* createDropAnodeStmt(SAstCreateContext* pCxt, const SToken* pAnode);
SNode* createUpdateAnodeStmt(SAstCreateContext* pCxt, const SToken* pAnode, bool updateAll);
SNode* createCreateBnodeStmt(SAstCreateContext* pCxt, const SToken* pDnodeId, SNode* pOptions);
SNode* createDropBnodeStmt(SAstCreateContext* pCxt, const SToken* pDnodeID);
SNode* createDefaultBnodeOptions(SAstCreateContext* pCxt);
SNode* setBnodeOption(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pOption, void* pVal);

/** @section xnode XNode Statements */
EXnodeResourceType setXnodeResourceType(SAstCreateContext* pCxt, const SToken* pResourceId);
int8_t parseXnodeShowMode(SAstCreateContext* pCxt, const SToken* first, const SToken* second);

SNode* createXnodeSourceAsDsn(SAstCreateContext* pCxt, const SToken* pToken);
SNode* createXnodeSourceAsDatabase(SAstCreateContext* pCxt, const SToken* pToken);
SNode* createXnodeSourceAsTopic(SAstCreateContext* pCxt, const SToken* pToken);
SNode* createXnodeSinkAsDsn(SAstCreateContext* pCxt, const SToken* pToken);
SNode* createXnodeSinkAsDatabase(SAstCreateContext* pCxt, const SToken* pToken);
SNode* createCreateXnodeWithUserPassStmt(SAstCreateContext* pCxt, const SToken* pUrl, SToken* pUser,
                                         const SToken* pPass);

SNode* createCreateXnodeWithTokenStmt(SAstCreateContext* pCxt, const SToken* pUrl, SToken* pToken);
SNode* createCreateXnodeStmt(SAstCreateContext* pCxt, const SToken* pUrl);
SNode* createStartXnodeTaskStmt(SAstCreateContext* pCxt, const EXnodeResourceType resourceType, SToken* pResourceId);
SNode* createStopXnodeTaskStmt(SAstCreateContext* pCxt, const EXnodeResourceType resourceType, SToken* pResourceId);
SNode* createAlterXnodeStmt(SAstCreateContext* pCxt, const SToken* pToken, const SToken* pUser, const SToken* pPass);
SNode* createDropXnodeStmt(SAstCreateContext* pCxt, const SToken* pXnode, bool force);
SNode* createDrainXnodeStmt(SAstCreateContext* pCxt, const SToken* pXnode);
SNode* createUndrainXnodeStmt(SAstCreateContext* pCxt, const SToken* pXnode);
SNode* createRestartXnodeStmt(SAstCreateContext* pCxt);

SNode* createXnodeTaskWithOptions(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* pResourceName,
                                  SNode* pB, SNode* pC, SNode* pNode);
SNode* createDefaultXnodeTaskOptions(SAstCreateContext* pCxt);
SToken* createTriggerToken();
SNode*  setXnodeTaskOption(SAstCreateContext* pCxt, SNode* pOptions, SToken* pKey, SToken* pVal);
SNode*  dropXnodeResource(SAstCreateContext* pCxt, EXnodeResourceType resourceType, SToken* pResourceName);
SNode*  dropXnodeResourceWhere(SAstCreateContext* pCxt, EXnodeResourceType resourceType, SNode* pWhere);
SNode*  createXnodeTaskJobWithOptions(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* pTidToken,
                                      SNode* pNodeOptions);
SNode*  createRebalanceXnodeJobStmt(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* resourceId,
                                    SNode* pNodeOptions);
SNode*  createRebalanceXnodeJobWhereStmt(SAstCreateContext* pCxt, EXnodeResourceType resourceType, SNode* pWhere);
SNode*  alterXnodeTaskWithOptions(SAstCreateContext* pCxt, EXnodeResourceType resourceType, const SToken* pResIdOrName,
                                  SNode* pSource, SNode* pSink, SNode* pNode);
EPrivType xnodeResourceToPrivType(SAstCreateContext* pCxt, SToken* pResourceId, EPrivType privType);
SPrivLevelArgs xnodeTaskObjPrivLevelSet(SAstCreateContext* pCxt, SToken* resId, SPrivLevelArgs privLevelArgs);
/** end @section xnode */

SNode* createEncryptKeyStmt(SAstCreateContext* pCxt, const SToken* pValue);
SNode* createAlterEncryptKeyStmt(SAstCreateContext* pCxt, int8_t keyType, const SToken* pValue);
SNode* createAlterKeyExpirationStmt(SAstCreateContext* pCxt, const SToken* pDays, const SToken* pStrategy);
SNode* createRealTableNodeForIndexName(SAstCreateContext* pCxt, SToken* pDbName, SToken* pIndexName);
SNode* createCreateIndexStmt(SAstCreateContext* pCxt, EIndexType type, bool ignoreExists, SNode* pIndexName,
                             SNode* pRealTable, SNodeList* pCols, SNode* pOptions);
SNode* createIndexOption(SAstCreateContext* pCxt, SNodeList* pFuncs, SNode* pInterval, SNode* pOffset, SNode* pSliding,
                         SNode* pStreamOptions);
SNode* createDropIndexStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pIndexName);
SNode* createCreateComponentNodeStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId);
SNode* createDropComponentNodeStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId);
// parallel: upper limit on the number of vnodes restored in parallel, 0 means no limit. Only restore dnode/vnode commands pass a non-zero value.
SNode* createRestoreComponentNodeStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId,
                                      int32_t parallel);
SNode* createRestoreComponentNodeStmtWithVgId(SAstCreateContext* pCxt, ENodeType type, const SToken* pDnodeId,
                                              const SToken* pVgId);
SNode* createCreateTopicStmtUseQuery(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName, SNode* pQuery, bool reload);
SNode* createCqTopicStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName);
SNode* setCqTopicOption(SAstCreateContext* pCxt, SNode* pNode, SCqTopicOption option);
SNode* beginCqTopicQuery(SAstCreateContext* pCxt, SNode* pNode, const SToken* pAs);
SNode* finishCqTopicStmt(SAstCreateContext* pCxt, SNode* pNode, SNode* pQuery);
SNode* createUnqualifiedColumnExpr(SAstCreateContext* pCxt, SToken* pColumnName);
SNode* createCreateTopicStmtUseDb(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName, SToken* pSubDbName,
                                  int8_t withMeta);
SNode* createCreateTopicStmtUseTable(SAstCreateContext* pCxt, bool ignoreExists, SToken* pTopicName, SNode* pRealTable,
                                     int8_t withMeta, SNode* pWhere);
SNode* createDropTopicStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pTopicName, bool force);
SNode* createSeekTopicStmt(SAstCreateContext* pCxt, SToken* pTopicName, SNode* pTime);
SNode* createDropCGroupStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SToken* pCGroupId, SToken* pTopicName,
                            bool force);
SNode* createAlterClusterStmt(SAstCreateContext* pCxt, const SToken* pConfig, const SToken* pValue);
SNode* createAlterLocalStmt(SAstCreateContext* pCxt, const SToken* pConfig, const SToken* pValue);
SNode* createSetTimezoneStmt(SAstCreateContext* pCxt, const SToken* pTimezone);
SNode* createSetFirstDayOfWeekStmt(SAstCreateContext* pCxt, const SToken* pVal);
SNode* createDefaultExplainOptions(SAstCreateContext* pCxt);
SNode* setExplainVerbose(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pVal);
SNode* setExplainRatio(SAstCreateContext* pCxt, SNode* pOptions, const SToken* pVal);
SNode* createExplainStmt(SAstCreateContext* pCxt, bool analyze, SNode* pOptions, SNode* pQuery);
SNode* createDescribeStreamStmt(SAstCreateContext* pCxt, SNode* pCreate);
SNode* createDescribeStmt(SAstCreateContext* pCxt, SNode* pRealTable);
SNode* createResetQueryCacheStmt(SAstCreateContext* pCxt, const SToken* pExtSourceName);
SNode* createCreateFunctionStmt(SAstCreateContext* pCxt, bool ignoreExists, bool aggFunc, const SToken* pFuncName,
                                const SToken* pLibPath, SDataType dataType, int32_t bufSize, const SToken* pLanguage,
                                bool orReplace);
SNode* createDropFunctionStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pFuncName);
SNode* createStreamTagDefNode(SAstCreateContext* pCxt, SToken* pTagName, SDataType dataType, SNode* tagExpression);
SNode* createStreamTriggerOptions(SAstCreateContext* pCxt);
SNode* setStreamTriggerOptions(SAstCreateContext* pCxt, SNode* pOptions, SStreamTriggerOption* pStreamOptionUnit);
void   setStreamConfigKeyword(SAstCreateContext* pCxt, const SToken* pKeyword);
void   setStreamConfigItem(SAstCreateContext* pCxt, const SToken* pKey, const SToken* pValue, bool timezoneKey,
                           bool stringValue);
void   setStreamOptionsSpan(SAstCreateContext* pCxt, const SToken* pFirst, const SToken* pLast);
void   setStreamOptionsInsertPos(SAstCreateContext* pCxt);
// Semantic value of the optional trailing NOTIFY_PERSIST clause. It is produced by the parser and
// consumed by createStreamNotifyOptions; it never reaches the AST as a node of its own.
typedef struct SStreamNotifyPersistClause {
  bool   declared;  // clause present
  bool   hasDb;     // clause present with a database name
  SToken dbName;
} SStreamNotifyPersistClause;

SNode* createStreamNotifyOptions(SAstCreateContext* pCxt, SNodeList* pAddrUrls, int64_t eventType, SNode* pWhere,
                                 int64_t notifyType, SStreamNotifyPersistClause* pPersist);
SNode* createCreateStreamStmt(SAstCreateContext* pCxt, bool ignoreExists, SNode* pStream, SNode* pTrigger,
                              SNode* pOutTable, SNode* pQuery);
SNode* createRecalcRange(SAstCreateContext* pCxt, SNode* pStart, SNode* pEnd);
SNode* createStreamOutTableNode(SAstCreateContext* pCxt, SNode* pIntoTable, SNode* pOutputSubTable, SNodeList* pColList,
                                SNodeList* pTagList, int32_t nodelayCreateSubtable);
SNode* createStreamTriggerNode(SAstCreateContext* pCxt, SNode* pTriggerWindow, SNode* pTriggerTable,
                               SNodeList* pPartitionList, SNodeList* pRollupTagList, SNode* pOptions,
                               SNode* pNotification);
SNode* createStreamWindowLayerNode(SAstCreateContext* pCxt, SNode* pWindow, SToken* pName);
SNode* createStreamWindowPlanNode(SAstCreateContext* pCxt, SNodeList* pLayers);
SNode* createDropStreamStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNodeList* pStreamList);
SNode* createReloadStreamStmt(SAstCreateContext* pCxt, SToken* pDb, SToken* pStream);
SNode* createPauseStreamStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pStream);
SNode* createResumeStreamStmt(SAstCreateContext* pCxt, bool ignoreNotExists, bool ignoreUntreated, SNode* pStream);
SNode* createRecalcStreamStmt(SAstCreateContext* pCxt, SNode* pStream, SNode* pRange, bool notifyHistory);
SNode* createKillStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pId);
SNode* createKillTransStmt(SAstCreateContext* pCxt, ENodeType type, const SToken* pId);
SNode* createKillCompactStmt(SAstCreateContext* pCxt, const SToken* pId, bool force);
SNode* createKillBackupStmt(SAstCreateContext* pCxt, const SToken* pId);
SNode* createKillQueryStmt(SAstCreateContext* pCxt, const SToken* pQueryId);
SNode* createBalanceVgroupStmt(SAstCreateContext* pCxt);
SNode* createFlushMnodeStmt(SAstCreateContext* pCxt);
SNode* createAssignLeaderStmt(SAstCreateContext* pCxt);
SNode* createBalanceVgroupLeaderStmt(SAstCreateContext* pCxt, const SToken* pVgId, bool force);
SNode* createBalanceVgroupLeaderDBNameStmt(SAstCreateContext* pCxt, SToken* pDbName, bool force);
SNode* createSetVgroupKeepVersionStmt(SAstCreateContext* pCxt, const SToken* pVgId, const SToken* pKeepVersion);
SNode* createMergeVgroupStmt(SAstCreateContext* pCxt, const SToken* pVgId1, const SToken* pVgId2);
SNode* createRedistributeVgroupStmt(SAstCreateContext* pCxt, const SToken* pVgId, SNodeList* pDnodes);
SNode* createSplitVgroupStmt(SAstCreateContext* pCxt, const SToken* pVgId, bool force);
SNode* createCloseVnodeStmt(SAstCreateContext* pCxt, const SToken* pVgId, const SToken* pDnodeId);
SNode* createOpenVnodeStmt(SAstCreateContext* pCxt, const SToken* pVgId, const SToken* pDnodeId);
SNode* createSyncdbStmt(SAstCreateContext* pCxt, const SToken* pDbName);
SNode* createGrantStmt(SAstCreateContext* pCxt, void* resources, SPrivLevelArgs* pPrivLevel, SToken* pPrincipal,
                       SNode* pCond, int8_t optrType);
SNode* createRevokeStmt(SAstCreateContext* pCxt, void* resources, SPrivLevelArgs* pPrivLevel, SToken* pPrincipal,
                        SNode* pCond, int8_t optrType);
SNode* createDeleteStmt(SAstCreateContext* pCxt, SNode* pTable, SNode* pWhere);
SNode* createSecureDeleteStmt(SAstCreateContext* pCxt, SNode* pTable, SNode* pWhere);
SNode* createInsertStmt(SAstCreateContext* pCxt, SNode* pTable, SNodeList* pCols, SNode* pQuery);
SNode* createArchiveInsertStmt(SAstCreateContext* pCxt, SNode* pTable, SNodeList* pCols, const SToken* pArchive,
                               SNode* pQuery);
SNode* createCreateViewStmt(SAstCreateContext* pCxt, bool orReplace, SNode* pView, const SToken* pAs, SNode* pQuery);
SNode* createDropViewStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pView);
SNode* createShowCompactDetailsStmt(SAstCreateContext* pCxt, SNode* pCompactIdNode);
SNode* createShowCompactsStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowRebuildsStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowRebuildDetailsStmt(SAstCreateContext* pCxt, SNode* pJobIdNode);
SNode* createShowBackupsStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowSsMigratesStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowTokensStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowTransactionDetailsStmt(SAstCreateContext* pCxt, SNode* pTransactionIdNode);
SNode* createShowValidateVirtualTableStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pTable,
                                          SNode* pLikePattern);

SNode* createCreateRsmaStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* rsmaName, SNode* pRealTable,
                            SNodeList* pFuncs, SNodeList* pIntervals);
SNode* createDropRsmaStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRealTable);
SNode* createShowCreateRsmaStmt(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable);
SNode* createShowCreateRsmaStmtFull(SAstCreateContext* pCxt, ENodeType type, SNode* pRealTable);
SNode* createShowCreateStreamStmt(SAstCreateContext* pCxt, SNode* pStream);
SNode* createAlterRsmaStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRsma, int8_t alterType, void* pAlterInfo);
SNode* createKillRsmaTasksStmt(SAstCreateContext* pCxt, SNodeList* pTaskIds, STokenPair* pLevel);
SNode* createRollupStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pStart, SNode* pEnd);
SNode* createRollupVgroupsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNodeList* vgidList, SNode* pStart,
                                SNode* pEnd);
SNode* createShowRetentionDetailsStmt(SAstCreateContext* pCxt, SNode* pId);

SNode*     createCreateTSMAStmt(SAstCreateContext* pCxt, bool ignoreExists, SToken* tsmaName, SNode* pOptions,
                                SNode* pRealTable, SNode* pInterval);
SNode*     createTSMAOptions(SAstCreateContext* pCxt, SNodeList* pFuncs);
SNode*     createDefaultTSMAOptions(SAstCreateContext* pCxt);
SNode*     createDropTSMAStmt(SAstCreateContext* pCxt, bool ignoreNotExists, SNode* pRealTable);
SNode*     createShowCreateTSMAStmt(SAstCreateContext* pCxt, SNode* pRealTable);
SNode*     createShowTSMASStmt(SAstCreateContext* pCxt, SNode* dbName);
SNode*     createShowDiskUsageStmt(SAstCreateContext* pCxt, SNode* dbName, ENodeType type);
SNodeList* createColsFuncParamNodeList(SAstCreateContext* pCxt, SNode* pFuncNode, SNodeList* pNodeList, SToken* pAlias);

SNode* createShowStreamsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNode* pLike, ENodeType type);
SNode* createScanStmt(SAstCreateContext* pCxt, SToken* pDbName, SNode* pStart, SNode* pEnd);
SNode* createScanVgroupsStmt(SAstCreateContext* pCxt, SNode* pDbName, SNodeList* vgidList, SNode* pStart, SNode* pEnd);
SNode* createShowScansStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createShowScanDetailsStmt(SAstCreateContext* pCxt, SNode* pScanIdNode);

SNode* createAlterAllDnodeTLSStmt(SAstCreateContext* pCxt, SToken* alterName);

SNode* setNodeQuantifyType(SAstCreateContext* pCxt, SNode* pNode, EQuantifyType type);
SNode* createTransStmt(SAstCreateContext* pCxt, ENodeType type);
SNode* createBeginTransStmtAllowNonTxn(SAstCreateContext* pCxt);
SNode* setSubquerySql(SAstCreateContext* pCxt, SNode* pNode, const SToken* pLp, const SToken* pRp);
// =================== Federated query: external source DDL ===================
SNode* createCreateExtSourceStmt(SAstCreateContext* pCxt, bool ignoreExists,
    const SToken* pName, const SToken* pType, const SToken* pHost,
    const SToken* pPort, const SToken* pUser, const SToken* pPassword,
    const SToken* pDb, const SToken* pSchema, SNodeList* pOptions);
SNode* createCreateExtSourceStmtInflux(SAstCreateContext* pCxt, bool ignoreExists,
    const SToken* pName, const SToken* pType, const SToken* pHost,
    const SToken* pPort, const SToken* pApiToken,
    const SToken* pDb, const SToken* pSchema, SNodeList* pOptions);
SNode* createAlterExtSourceStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pName, SNodeList* pAlterClauses);
SNode* createAlterExtSourceCapStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pName,
                   const SToken* pAction, const SToken* pKind, const SToken* pValue);
SNode* createDropExtSourceStmt(SAstCreateContext* pCxt, bool ignoreNotExists, const SToken* pName);
SNode* createShowExtSourcesStmt(SAstCreateContext* pCxt);
SNode* createDescribeExtSourceStmt(SAstCreateContext* pCxt, const SToken* pName);
SNode* createRefreshExtSourceStmt(SAstCreateContext* pCxt, const SToken* pName);
SNode* createExtOptionNode(SAstCreateContext* pCxt, const SToken* pKey, const SToken* pValue);
SNode* createExtOptionNodeFromId(SAstCreateContext* pCxt, const SToken* pKey, const SToken* pValue);
SNode* createAlterExtClause(SAstCreateContext* pCxt, EExtAlterType alterType, SNodeList* pOpts, const SToken* pVal);
SNode* createShowExtSourceCapabilityStmt(SAstCreateContext* pCxt, const SToken* pName, const SToken* pKeyword);
SNode* createRealTableNodeExt3(SAstCreateContext* pCxt, SToken* pSeg1, SToken* pSeg2, SToken* pTableName, SToken* pAlias);
SNode* createRealTableNodeExt4(SAstCreateContext* pCxt, SToken* pSeg1, SToken* pSeg2, SToken* pSeg3, SToken* pTableName,
                               SToken* pAlias);

#ifdef __cplusplus
}
#endif

#endif /*_TD_AST_CREATE_FUNCS_H_*/
