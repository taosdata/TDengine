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

#ifndef TDENGINE_EXECUTIL_H
#define TDENGINE_EXECUTIL_H

#ifdef __cplusplus
extern "C" {
#endif

#include "executor.h"
#include "function.h"
#include "nodes.h"
#include "plannodes.h"
#include "query.h"
#include "storageapi.h"
#include "subqcache.h"
#include "tcommon.h"
#include "tpagedbuf.h"
#include "tsimplehash.h"
#include "tjson.h"

typedef struct SStreamTagLookupPlan SStreamTagLookupPlan;

typedef struct {
  const char*   pTagCondKey;
  int32_t       tagCondKeyLen;
  const SArray* pTagColIds;
  uint8_t       digest[16];
} SStreamTagLookupKey;

/** SUCCESS with a NULL plan means the condition structure is unsupported. */
int32_t streamTagLookupPrepare(const SNode* pTagCond, SStreamTagLookupPlan** ppPlan);
/** Key views are borrowed until the next bind or destroy; unsupported values are not errors. */
int32_t streamTagLookupBind(SStreamTagLookupPlan* pPlan, SStreamRuntimeFuncInfo* pRuntime, SStreamTagLookupKey* pKey,
                            bool* pSupported);
void    streamTagLookupDestroy(SStreamTagLookupPlan* pPlan);

struct SOperatorInfo;

typedef struct SBitDurationInterpCache {
  int32_t*           pPrevRows;       // latest selected non-NULL row in this block, or -1
  char*              pSavedData;      // last valid input value saved from an earlier block
  // Borrowed only while the prepared block is being processed. Callers must
  // prepare every new block before reading or saving its mapping.
  const SSDataBlock* pPreparedBlock;

  int32_t  capacity;           // allocated row capacity of pPrevRows
  int32_t  preparedRows;       // valid leading mappings for the current block
  int32_t  preparedLatestRow;  // newest valid input row in the prepared block
  int32_t  savedDataCapacity;  // allocated bytes in pSavedData
  int32_t  savedValueBytes;    // bytes occupied by the valid saved value
  int32_t  inputSlotId;        // input column slot
  int8_t   inputType;          // prepared integer/BOOL input column type
  int8_t   savedScanPhase;     // phase that supplied pSavedData
  STypeMod inputTypeMod;       // validated type modifier for that input column

  bool hasInputMetadata;  // slot/type metadata was validated, including for an empty block
  bool hasSavedValue;     // pSavedData is valid for the recorded slot/type metadata
  bool hasPrevTs;         // prevTs is valid for cross-block primary-key deduplication
  bool hasPrimaryKey;
  bool savedPkGroupComplete;

  TSKEY savedTs;  // timestamp of the value stored in pSavedData
  TSKEY prevTs;   // final physical timestamp of the last block saved as history
} SBitDurationInterpCache;

typedef struct STaskSubJobCtx {
  bool               isExchange;
  bool               isStream;
  bool               cacheStreamScalars;
  int64_t            subJobRefId;
  uint64_t           queryId;
  uint64_t           taskId;
  char*              idStr;
  void*              pTaskInfo;
  void*              rpcHandle;
  int32_t            code;
  int32_t            rspLen;
  tsem_t             ready;
  uint64_t           blockIdx;
  SArray*            subEndPoints;  // SArray<SDownstreamSourceNode*>
  SArray*            subResNodes;  // Borrowed response-handler nodes; never owned by this context.
  SArray*            subResCache;  // Owned snapshots for an ordinary query or a single-table stream scan.
  uint64_t           streamGen;    // incremented per runner invocation for cache invalidation
  SSubQResultCache* pSubQCache;  // Borrowed from the dnode.
  SSubQQueryScope*  pSubQScope;  // Borrowed from the qworker task.
  SArray*           subCacheEntries;  // One owned reference per occupied slot.
  SArray*           extraCacheEntries;  // Additional target types for occupied slots.
} STaskSubJobCtx;

typedef struct SScalarFetchParam {
  int32_t           subQIdx;
  SNode*            pRes;
  int64_t           subJobRefId;
  // Transport handle of this very fetch request. The transport writes it before the request can
  // be dispatched and the completion callback releases exactly this handle, so concurrent
  // fetches of the same sub-job never release each other's in-flight requests.
  int64_t           transId;
  // Transport instance that owns transId. Kept here as a numeric handle so the completion
  // callback can still release the request handle after the sub-job context was destroyed.
  void*             pTransporter;
} SScalarFetchParam;



#define T_LONG_JMP(_obj, _c)                                                              \
  do {                                                                                    \
    qError("error happens at %s, line:%d, code:%s", __func__, __LINE__, tstrerror((_c))); \
    longjmp((_obj), (_c));                                                                \
  } while (0)

#define SET_RES_WINDOW_KEY(_k, _ori, _len, _uid)           \
  do {                                                     \
    *(uint64_t*)(_k) = (_uid);                             \
    (void)memcpy((_k) + sizeof(uint64_t), (_ori), (_len)); \
  } while (0)

#define GET_RES_WINDOW_KEY_LEN(_l) ((_l) + sizeof(uint64_t))

struct SGroupResInfo {
  int32_t index;       // rows consumed in func:doCopyToSDataBlockXX
  int32_t iter;        // relate to index-1, last consumed data's slot id in hash table
  void*   dataPos;     // relate to index-1, last consumed data's position, in the nodelist of cur slot
  int32_t delIndex;    // rows consumed in func:doBuildDeleteDataBlock
  int32_t pageIndex;   // page-order cursor: current result-buffer page index
  int32_t pageOffset;  // page-order cursor: next row offset inside pageIndex
  bool    pageIterUsed;  // page-order iteration was used for the current output pass
  SArray* pRows;       // SArray<SResKeyPos>
  char*   pBuf;
  bool    freeItem;
};

struct SResultRow {
  int32_t                    version;
  int32_t                    pageId;  // pageId & rowId is the position of current result in disk-based output buffer
  int32_t                    offset : 29;  // row index in buffer page
  bool                       startInterp;  // the time window start timestamp has done the interpolation already.
  bool                       endInterp;    // the time window end timestamp has done the interpolation already.
  bool                       closed;       // this result status: closed or opened
  uint32_t                   numOfRows;    // number of rows of current time window
  uint32_t                   nOrigRows;    // number of original rows before aggregation
  STimeWindow                win;
  int32_t                    winIdx;
  struct SResultRowEntryInfo pEntryInfo[];  // For each result column, there is a resultInfo
};

static inline bool resultRowFitsPage(int32_t offset, uint32_t size,
                                     int32_t pageSize) {
  // SResultRow stores its byte offset in a signed 29-bit field.
  return offset >= (int32_t)sizeof(SFilePage) && offset < (1 << 28) &&
         offset <= pageSize && size <= (uint32_t)(pageSize - offset);
}

typedef struct SResultRowPosition {
  int32_t pageId;
  int32_t offset;
} SResultRowPosition;

typedef struct SResKeyPos {
  SResultRowPosition pos;
  uint64_t           groupId;
  char               key[];
} SResKeyPos;

struct SResultRowInfo {
  int32_t            size;  // number of result set
  SResultRowPosition cur;
  SList*             openWindow;
};

typedef struct SColMatchItem {
  int32_t   colId;
  int32_t   srcSlotId;
  int32_t   dstSlotId;
  bool      needOutput;
  SDataType dataType;
  int32_t   funcType;
  bool      isPk;
} SColMatchItem;

typedef struct SColMatchInfo {
  SArray* pList;      // SArray<SColMatchItem>
  int32_t matchType;  // determinate the source according to col id or slot id
  bool    colIdOrdered;
} SColMatchInfo;

typedef struct STableListIdInfo {
  uint64_t suid;
  uint64_t uid;
  int32_t  tableType;
} STableListIdInfo;

// If the numOfOutputGroups is 1, the data blocks that belongs to different groups will be provided randomly
// The numOfOutputGroups is specified by physical plan. and will not be affect by numOfGroups
typedef struct STableListInfo {
  bool             oneTableForEachGroup;
  int32_t          numOfOuputGroups;  // the data block will be generated one by one
  int32_t*         groupOffset;       // keep the offset value for each group in the tableList
  SArray*          pTableList;
  SHashObj*        map;           // speedup acquire the tableQueryInfo by table uid
  bool             sharedMap;     // map is the snapshot's immutable pTableMap; don't destroy it
  SHashObj*        partitionInputs;  // borrowed from the TIME_ALIGN reader during registration
  SHashObj*        pTbnameMap;    // key: uid, value: an owned name resolved from a tbname condition
  SHashObj*        remainGroups;  // remaining group has not yet processed the empty group
  // Slots follow table order. A NULL slot array with a bitmap means
  // each table is its own inner group (GROUP BY tbname).
  uint32_t*        pEmptyGroupSlot;
  uint8_t*         pEmptyGroupBitmap;
  uint32_t         numEmptyGroups;
  // Optional reusable scalar group results. pGroupDataSlots is derived from the
  // plan by initGroupDataSlotMap(); pGroupDataRows (table uid -> row) and
  // pGroupData are installed together by getColInfoResultForGroupby() and must
  // never be paired across builds. A failed build drops the row map and the
  // group data but keeps the slot map, which stays valid for the next build.
  // setScalarGroupColumnData() is the only consumer and falls back to the table
  // tags when a slot has no row or data entry. Free all three together on
  // teardown (tableListClear/tableListDestroy).
  SArray*          pGroupData;    // optional scalar group results, indexed by pGroupDataSlots
  SHashObj*        pGroupDataRows;  // key: table uid, value: row in pGroupData
  SHashObj*        pGroupDataSlots; // key: output slot, value: index of the column in pGroupData
  STableListIdInfo idInfo;        // this maybe the super table or ordinary table
  // 128-bit fingerprint of the qualified child-table set (the de-duplicated map
  // uids), computed after the table list is built. Scans over the same virtual stable
  // under different tag conditions produce different sets and therefore must not
  // share a vc_cols cache entry.
  uint64_t         mapFingerprint[2];
} STableListInfo;

/* Immutable table-list snapshot used by query execution parallelism. The
 * legacy STableListInfo remains the builder/runtime representation. */
typedef struct SQueryTableList {
  int32_t          refCount;
  uint64_t         version;
  uint64_t         catalogEpoch;
  STableListIdInfo idInfo;
  bool             oneTableForEachGroup;
  SArray*          pTableList;   // SArray<STableKeyInfo>
  SHashObj*        pTableMap;    // uid -> table-list slot
  SHashObj*        pGroupIdMap;  // optional group index map
  int32_t*         pGroupOffset;
  int32_t          numOfGroups;
} SQueryTableList;

typedef struct {
  SQueryTableList* pList;
  int32_t          tableBegin;
  int32_t          tableEnd;   // exclusive
  int32_t          groupBegin;
  int32_t          groupEnd;   // exclusive
} SQueryTableListSlice;

typedef struct {
  int64_t              scanNodeId;
  SQueryTableListSlice slice;
} SScanTableListSlice;

/* Per-executor state for a scan that consumes an immutable para slice.
 * pLegacy is a compatibility view for scan operators that have not yet
 * switched their cursor implementation to SQueryTableListSlice directly. */
typedef struct {
  SQueryTableListSlice slice;
  STableListInfo*      pLegacy;
} SScanTableRuntime;

int32_t qCreateQueryTableListFromLegacy(const STableListInfo* pLegacy, SQueryTableList** ppList);
int32_t qCreateQueryTableListSlice(const SQueryTableList* pList, int32_t tableBegin, int32_t tableEnd,
                                   int32_t groupBegin, int32_t groupEnd, SQueryTableListSlice* pSlice);
int32_t qCreateScanTableListSliceMap(SQueryTableList* pList, int64_t scanNodeId, const SParaRange* pRange,
                                     SHashObj** ppSlices);
int32_t qGetQueryTableListSnapshotInfo(const SQueryTableList* pList, uint64_t* pCatalogEpoch,
                                       uint64_t* pTableListVersion);
void    qDestroyScanTableListSliceMap(SHashObj* pSlices);
int32_t qCreateTableListInfoFromQuerySlice(const SQueryTableListSlice* pSlice, STableListInfo** ppTableList);
int32_t qCreateScanTableRuntime(const SQueryTableListSlice* pSlice, SScanTableRuntime** ppRuntime);
int32_t qResetScanTableRuntime(SScanTableRuntime* pRuntime);
void    qDestroyScanTableRuntime(SScanTableRuntime* pRuntime);
int32_t qValidateParaRange(const SParaRange* pRange, int32_t tableCount, int32_t groupCount);
void    qAcquireQueryTableList(SQueryTableList* pList);
void    qReleaseQueryTableList(SQueryTableList* pList);
typedef struct SDBVgInfoReq {
  tsem_t     ready;
  SUseDbRsp* pRsp;
  int32_t    rspCode;  // written by the callback before it posts `ready`
} SDBVgInfoReq;

typedef struct SDBVgInfoMgr {
  SHashObj* dbVgInfoMap;
  SRWLatch  lock;
} SDBVgInfoMgr;

struct SqlFunctionCtx;
struct SStreamInsertSchema;
typedef struct SInsertTableInfo {
  int64_t                    uid;
  int64_t                    vgid;
  int32_t                    version;
  STSchema*                  pSchema;
  struct SStreamInsertSchema* pSharedSchema;
  char*                      tbname;
} SInsertTableInfo;

int32_t createScanTableListInfo(SScanPhysiNode* pScanNode, SNodeList* pGroupTags, bool groupSort, SReadHandle* pHandle,
                                STableListInfo* pTableListInfo, SNode* pTagCond, SNode* pTagIndexCond,
                                SExecTaskInfo* pTaskInfo, SHashObj* groupIdMap);

STableListInfo* tableListCreate();
void            tableListDestroy(STableListInfo* pTableListInfo);
int32_t getTableList(void* pVnode, SScanPhysiNode* pScanNode, SNode* pTagCond, SNode* pTagIndexCond,
                     STableListInfo* pListInfo, uint8_t* digest, const char* idstr, SStorageAPI* pStorageAPI,
                     void* pStreamInfo, int64_t txnId);
void            tableListClear(STableListInfo* pTableListInfo);
int32_t         createPreparedScanTableListInfo(SScanPhysiNode* pScanNode, SNodeList* pGroupTags, bool groupSort,
                                                SReadHandle* pHandle, STableListInfo* pTableListInfo, SNode* pTagCond,
                                                SNode* pTagIndexCond, SExecTaskInfo* pTaskInfo, SHashObj* groupIdMap,
                                                SStreamTagLookupPlan* pTagLookupPlan);
int32_t         tableListGetOutputGroups(const STableListInfo* pTableList);
bool            oneTableForEachGroup(const STableListInfo* pTableList);
int32_t         tableListGetTableGroupId(const STableListInfo* pTableList, uint64_t tableUid, uint64_t* gid,
                                         uint64_t* baseGid);
int32_t         tableListAddTableInfo(STableListInfo* pTableList, uint64_t uid, uint64_t gid);
int32_t         sortTableGroup(STableListInfo* pTableListInfo);
int32_t         tableListGetGroupList(const STableListInfo* pTableList, int32_t ordinalIndex, STableKeyInfo** pKeyInfo,
                                      int32_t* num);
int32_t         tableListGetSize(const STableListInfo* pTableList, int32_t* pRes);
uint64_t        tableListGetSuid(const STableListInfo* pTableList);
STableKeyInfo*  tableListGetInfo(const STableListInfo* pTableList, int32_t index);
int32_t         tableListFind(const STableListInfo* pTableList, uint64_t uid, int32_t startIndex);
// Stores an owned table name for a UID until pTableList is cleared or destroyed.
// Repeating the same UID/name pair is idempotent.
int32_t         tableListPutTbname(STableListInfo* pTableList, uint64_t uid, const char* pTbname);
// Returns a table name resolved while building pTableList, or NULL when the UID was not name-filtered.
const char*     tableListGetTbname(const STableListInfo* pTableList, uint64_t uid);
void tableListGetSourceTableInfo(const STableListInfo* pTableList, uint64_t* psuid, uint64_t* uid, int32_t* type);
int32_t buildGroupIdMapForAllTables(STableListInfo* pTableListInfo, SReadHandle* pHandle, SScanPhysiNode* pScanNode,
  SNodeList* group, bool groupSort, uint8_t* digest, SStorageAPI* pAPI, SHashObj* groupIdMap, bool gIdFromBaseId);
int32_t doFilterByTagCond(int64_t suid, SArray* pUidList, int64_t version, SNode* pTagCond, void* pVnode,
                          SIdxFltStatus status, SStorageAPI* pAPI, void* pStreamInfo, int64_t txnId,
                          STableListInfo* pTableListInfo);
int32_t getResultRowLayout(const struct SqlFunctionCtx* ctx, int32_t count,
                           int32_t* offsets, int32_t* rowSize);
void   initResultRowInfo(SResultRowInfo* pResultRowInfo);
void   closeResultRow(SResultRow* pResultRow);
void   resetResultRow(SResultRow* pResultRow, size_t entrySize);

struct SResultRowEntryInfo* getResultEntryInfo(const SResultRow* pRow, int32_t index, const int32_t* offset);

static FORCE_INLINE SResultRow* getResultRowByPos(SDiskbasedBuf* pBuf, SResultRowPosition* pos, bool forUpdate) {
  SFilePage* bufPage = (SFilePage*)getBufPage(pBuf, pos->pageId);
  if (!bufPage) {
    uFatal("failed to get the buffer page:%d since %s", pos->pageId, terrstr());
    return NULL;
  }
  if (forUpdate) {
    setBufPageDirty(bufPage, true);
  }

  SResultRow* pRow = (SResultRow*)((char*)bufPage + pos->offset);
  return pRow;
}

int32_t getResultRowFromBuf(struct SExprSupp *pSup, const char* inBuf, size_t inBufSize, char **outBuf, size_t *outBufSize);
int32_t putResultRowToBuf(struct SExprSupp *pSup, const char* inBuf, size_t inBufSize, char **outBuf, size_t *outBufSize);

int32_t initGroupedResultInfo(SGroupResInfo* pGroupResInfo, SSHashObj* pHashmap, int32_t order);
void    cleanupGroupResInfo(SGroupResInfo* pGroupResInfo);

void initMultiResInfoFromArrayList(SGroupResInfo* pGroupResInfo, SArray* pArrayList);
bool hasRemainResults(SGroupResInfo* pGroupResInfo);

int32_t getNumOfTotalRes(SGroupResInfo* pGroupResInfo);

int32_t      prepareDataBlockBuf(SSDataBlock* pDataBlock, SColMatchInfo* pMatchInfo);

EDealRes doTranslateTagExpr(SNode** pNode, void* pContext);
int32_t  getGroupIdFromTagsVal(void* pVnode, uint64_t uid, SNodeList* pGroupNode, char* keyBuf, uint64_t* pGroupId,
                               SStorageAPI* pAPI);
size_t   getTableTagsBufLen(const SNodeList* pGroups);

SArray* createSortInfo(SNodeList* pNodeList, bool forceDescending);
SArray* makeColumnArrayFromList(SNodeList* pNodeList);
int32_t extractColMatchInfo(SNodeList* pNodeList, SDataBlockDescNode* pOutputNodeList, int32_t* numOfOutputCols,
                            int32_t type, SColMatchInfo* pMatchInfo);

int32_t createExprFromOneNode(SExprInfo* pExp, SNode* pNode, int16_t slotId);
int32_t createExprFromTargetNode(SExprInfo* pExp, STargetNode* pTargetNode);

void destroySqlFunctionCtx(SqlFunctionCtx* pCtx, SExprInfo* pExpr, int32_t numOfOutput);
SqlFunctionCtx* createSqlFunctionCtx(SExprInfo* pExprInfo, int32_t numOfOutput, int32_t** rowEntryInfoOffset,
                                     SFunctionStateStore* pStore);
int32_t relocateColumnData(SSDataBlock* pBlock, const SArray* pColMatchInfo, SArray* pCols, bool outputEveryColumn);
int32_t initExecTimeWindowInfo(SColumnInfoData* pColData, STimeWindow* pQueryWindow);

SInterval extractIntervalInfo(const STableScanPhysiNode* pTableScanNode);
SColumn   extractColumnFromColumnNode(SColumnNode* pColNode);

int32_t initQueryTableDataCond(SQueryTableDataCond* pCond, STableScanPhysiNode* pTableScanNode,
                               const SReadHandle* readHandle, bool applyExtWin);
int32_t resetQueryTableDataCond(SQueryTableDataCond* pCond, STableScanPhysiNode* pTableScanNode,
                                const SReadHandle* readHandle, bool applyExtWin);
// Build the MAIN, PREV, and NEXT windows and apply mode-aware side pruning.
int32_t initInterpPhaseWindows(SQueryTableDataCond* pCond,
                               const STimeWindow* pRange,
                               int8_t interpMode,
                               int8_t interpFillMode);
bool    interpMainFirstNotifyMatchesPhase(int8_t phase,
                                          const STimeWindow* pWindow,
                                          uint64_t currentEpoch,
                                          uint64_t notifyEpoch,
                                          TSKEY notifyTs);
bool    interpMainFirstNotifyMatchesSource(
            int8_t currentPhase, uint64_t currentScanGroupId,
            const STimeWindow* pWindow, uint64_t currentEpoch,
            const STableScanOperatorParam* pNotify);
void    interpPruneExtWindows(int8_t interpFillMode, STimeWindow* extTwindows);
const char* interpNotifyTargetOpName(int32_t operatorType);
int32_t initQueryTableDataCondWithColArray(SQueryTableDataCond* pCond, SQueryTableDataCond* pOrgCond,
                                     const SReadHandle* readHandle, SArray* colArray);

#if defined(BUILD_TEST)
void execTestComputeTableListFingerprint(STableListInfo* pTableListInfo);
#endif

int32_t convertFillType(int32_t mode);
int32_t resultrowComparAsc(const void* p1, const void* p2);
int32_t isQualifiedTable(int64_t uid, SNode* pTagCond, void* vnode, bool* pQualified, SStorageAPI* pAPI);
char*   getStreamOpName(uint16_t opType);

void    printSpecDataBlock(SSDataBlock* pBlock, const char* flag, const char* opStr, const char* taskIdStr, void *charsetCxt);

TSKEY getStartTsKey(STimeWindow* win, const TSKEY* tsCols);
void  updateTimeWindowInfo(SColumnInfoData* pColData, const STimeWindow* pWin, int64_t delta);

SSDataBlock* createTagValBlockForFilter(SArray* pColList, int32_t numOfTables, SArray* pUidTagList, void* pVnode,
                                        SStorageAPI* pStorageAPI, int64_t txnId);

// Copy one variable-length cell (varstr/blob/json) into a buffer whose capacity is cap;
// refuses a value wider than cap instead of overrunning it (see executil.c).
int32_t copyVarLenCellChecked(char* dst, int32_t type, const char* src, int32_t cap, int32_t* pLen);

/**
 * @brief build a tuple into keyBuf
 * @param [out] keyBuf the output buf
 * @param [in] pSortGroupCols the cols to build
 * @param [in] pBlock block the tuple in
 */
int32_t buildKeys(char* keyBuf, const SArray* pSortGroupCols, const SSDataBlock* pBlock, int32_t rowIndex);

int32_t compKeys(const SArray* pSortGroupCols, const char* oldkeyBuf, int32_t oldKeysLen, const SSDataBlock* pDataBlock,
                 int32_t rowIndex);

uint64_t calcGroupId(char* pData, int32_t len);

SNodeList* makeColsNodeArrFromSortKeys(SNodeList* pSortKeys);

int32_t extractKeysLen(const SArray* keys, int32_t* pLen);

int32_t getDbVgInfoForExec(void* clientRpc, const char* dbFName, const char* tbName, SVgroupInfo* pVgInfo);
void    rmDbVgInfoFromCache(const char* dbFName);

int32_t doDropStreamTable(SMsgCb* pMsgCb, void* pOutput, SSTriggerDropRequest* pReq);
int32_t doDropStreamTableByTbName(SMsgCb* pMsgCb, void* pOutput, SSTriggerDropRequest* pReq, char* tbName);

int32_t parseErrorMsgFromAnalyticServer(SJson* pJson, const char* typeStr, const char* pId);
/** Cache one group's keys in an owned, output-shaped block; callers destroy *ppKeys. */
int32_t cacheAnalysisGroupKeys(SExprInfo* pExprs, int32_t numOfExprs, SSDataBlock* pInput, SSDataBlock* pOutput,
                               SSDataBlock** ppKeys);
/** Copy cached keys to every analysis result row after the output capacity is ensured. */
int32_t fillAnalysisGroupKeys(SExprInfo* pExprs, int32_t numOfExprs, SSDataBlock* pKeys, SSDataBlock* pOutput);
/* Structural provenance only; the common builder performs fallible validation. */
bool    streamCanForwardRunnerContext(const SStreamRuntimeInfo* pRuntime, const SStreamRuntimeFuncInfo* pInfo,
                                      int32_t msgType, bool reset);
int32_t buildStreamRunnerFetchRtInfo(const SStreamRuntimeFuncInfo* pSrc, SStreamRuntimeFuncInfo* pDst);
void    cleanupStreamRunnerFetchRtInfo(SStreamRuntimeFuncInfo* pInfo);
int32_t qApplyRemoteValueListRspBlock(char* idStr, SRemoteValueListNode* pRemote, SRetrieveTableRsp* pRsp,
                                      int32_t rspLen, bool* pFetchDone);
int32_t qApplyRemoteTableRspBlock(char* idStr, SRemoteTableNode* pRemote, SRetrieveTableRsp* pRsp,
                                  int32_t rspLen, bool* pFetchDone);
int32_t remoteNodeCopy(SNode* pSrc, SNode* pDst);
const SNode* qPeekRemoteResult(void* pCtx, int32_t subQIdx);
int32_t qFetchRemoteNode(void* pCtx, int32_t subQIdx, SNode* pRes);
bool    isStaticMultiGroupJoinQualified(const struct SOperatorInfo* pOperator);
/** Request after each execution reset, before the first fetch. Mode resolves before its first return. */
int32_t qExchangeRequestReaderGroupOutput(struct SOperatorInfo* pOperator);
int32_t qExchangeRequestDimensionReaderOutput(struct SOperatorInfo* pOperator);
/** 0 unknown, 1 legacy, 2 grouped. */
int32_t qExchangeReaderGroupOutputMode(const struct SOperatorInfo* pOperator);

int32_t          findDataBlockColIndexBySlotId(const SSDataBlock* pBlock, int32_t slotId);
SColumnInfoData* getDataBlockColBySlotId(const SSDataBlock* pBlock, int32_t slotId, int32_t* pIndex);
SColumnInfoData* getBitDurationInputColumn(const SqlFunctionCtx* pCtx, const SSDataBlock* pBlock);
/**
 * tsCols must be monotonic in scan order, with equal primary timestamps contiguous.
 * Every attempt invalidates the prior prepared-row mapping before validation. A zero
 * mask, invalid block shape, or incompatible integer/BOOL column is an internal error.
 */
int32_t          prepareBitDurationInterpCache(SBitDurationInterpCache* pCache, const SqlFunctionCtx* pCtx,
                                               SColumnInfoData* pCol, const TSKEY* tsCols, int32_t rows,
                                               const SSDataBlock* pBlock);
/**
 * prevRowIndex is the row immediately before the current interpolation row.
 * A false result with pMappingMismatch=false means no predecessor is available.
 * A true pMappingMismatch reports stale or inconsistent prepared metadata and callers
 * must treat it as an executor error.
 */
bool             getBitDurationInterpState(const SBitDurationInterpCache* pCache, const SqlFunctionCtx* pCtx,
                                           SColumnInfoData* pCol, int32_t prevRowIndex, const SSDataBlock* pBlock,
                                           bool* pNonZero, bool* pMappingMismatch);
void             saveBitDurationInterpCacheHistory(SBitDurationInterpCache* pCache, const SColumnInfoData* pCol,
                                                   const TSKEY* tsCols, int32_t rows, const SSDataBlock* pBlock);
void             resetBitDurationInterpCache(SBitDurationInterpCache* pCache);
/** taosArrayDestroyEx callback. Clears an SBitDurationInterpCache and its owned buffers. */
void             destroyBitDurationInterpCache(void* param);

#if defined(BUILD_TEST)
void    execUtilTestResetHandleRemoteRowResState(void);
void    execUtilTestSetExtractSingleRspBlockFailOnce(int32_t code);
int32_t execUtilTestGetHandleRemoteRowResDestroyCount(void);
void    execUtilTestFailStreamGroupSortHashPutAfter(int32_t successfulPuts);
int32_t execUtilTestSortStreamTableGroups(STableListInfo* pTableListInfo);
int32_t execUtilTestPutTbGroupToCache(STableListInfo* pTableListInfo, SHashObj* groupIdMap, SStorageAPI* pAPI,
                                      void* pVnode, const uint8_t* digest, const uint8_t* cacheKey, int32_t keyLen);
int32_t execUtilTestInitGroupDataSlotMap(STableListInfo* pTableListInfo, SScanPhysiNode* pScanNode, SNodeList* group);
void    execUtilTestRetainReferencedGroupData(STableListInfo* pTableListInfo, SArray* groupData, SNodeList* group);
#endif

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_EXECUTIL_H
