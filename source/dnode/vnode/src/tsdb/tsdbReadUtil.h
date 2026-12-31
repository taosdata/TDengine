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

#ifndef TDENGINE_TSDBREADUTIL_H
#define TDENGINE_TSDBREADUTIL_H

#ifdef __cplusplus
extern "C" {
#endif

#include "storageapi.h"
#include "tsdbDataFileRW.h"
#include "tsdbUtil2.h"

#define ASCENDING_TRAVERSE(o) (o == TSDB_ORDER_ASC)
#define IS_SCALAR_PRIMARY_KEY_TYPE(t) (IS_NUMERIC_TYPE(t) || (t) == TSDB_DATA_TYPE_TIMESTAMP)

#define INIT_TIMEWINDOW(_w) \
  do {                      \
    (_w)->skey = INT64_MAX; \
    (_w)->ekey = INT64_MIN; \
  } while (0)

#define INIT_KEYRANGE(_k)      \
  do {                         \
    (_k)->skey.ts = INT64_MAX; \
    (_k)->ekey.ts = INT64_MIN; \
  } while (0)

#define tRowGetKeyEx(_pRow, _pKey)                                       \
  {                                                                      \
    if ((_pRow)->type == TSDBROW_ROW_FMT) {                              \
      (_pKey)->ts = (_pRow)->pTSRow->ts;                                 \
      if ((_pRow)->pTSRow->numOfPKs > 0) {                               \
        tRowGetPrimaryKey((_pRow)->pTSRow, (_pKey));                     \
      }                                                                  \
    } else {                                                             \
      (_pKey)->ts = (_pRow)->pBlockData->aTSKEY[(_pRow)->iRow];          \
      tColRowGetPrimaryKey((_pRow)->pBlockData, (_pRow)->iRow, (_pKey)); \
    }                                                                    \
  }

typedef enum {
  READER_STATUS_SUSPEND = 0x1,
  READER_STATUS_NORMAL = 0x2,
} EReaderStatus;

typedef enum {
  EXTERNAL_ROWS_INIT = 0x0,
  EXTERNAL_ROWS_PREV = 0x1,
  EXTERNAL_ROWS_MAIN = 0x2,
  EXTERNAL_ROWS_NEXT = 0x3,
  EXTERNAL_ROWS_DONE = 0x4,
} EContentData;

// Return the next phase in the selected external-reader order.
EContentData tsdbReaderNextExternalStep(bool mainFirst,
                                        EContentData currentStep);
// Map an external-reader step to the block phase visible to consumers.
int8_t tsdbReaderExternalStepPhase(bool mainFirst,
                                   EContentData currentStep);
// Materialize the two side-reader conditions without changing the main one.
void tsdbReaderInitExternalConds(const SQueryTableDataCond* pMainCond,
                                 SQueryTableDataCond* pFirstCond,
                                 SQueryTableDataCond* pLastCond);
// Clip and persist the version shared by all optimized scan phases.
void tsdbReaderPinEndVersion(SQueryTableDataCond* pCond,
                             int64_t appliedVersion);

typedef struct STsdbReaderInfo {
  uint64_t      suid;
  STSchema*     pSchema;
  EExecMode     execMode;
  STimeWindow   window;
  SVersionRange verRange;
  int16_t       order;
  bool          cacheSttStatis;
  bool          cacheLogicalScan;
  ELastScanType lastScanType;
  bool          allowLastScanTail;
  // Reader-owned copies, replaced on policy reset and destroyed on close.
  SArray*       pFilterInputColIds;
  SArray*       pLastInputColIds;
  int32_t       blockRowLimit;
} STsdbReaderInfo;

typedef struct SBlockInfoBuf {
  SArray* pData;
  int32_t numPerBucket;
  int32_t numOfTables;
} SBlockInfoBuf;

typedef struct {
  STbDataIter* iter;
  int32_t      index;
  bool         hasVal;
  STimeWindow  window;  // effective range captured when the iterator is opened
} SIterInfo;

typedef struct STableDataBlockIdx {
  int32_t globalIndex;
} STableDataBlockIdx;

typedef enum ESttKeyStatus {
  STT_FILE_READER_UNINIT = 0x0,
  STT_FILE_NO_DATA = 0x1,
  STT_FILE_HAS_DATA = 0x2,
} ESttKeyStatus;

typedef struct SSttKeyInfo {
  ESttKeyStatus status;  // this value should be updated when switch to the next fileset
  SRowKey       nextProcKey;
} SSttKeyInfo;

typedef struct SSttKeyRange {
  SRowKey skey;
  SRowKey ekey;
} SSttKeyRange;

// clean stt file blocks:
// 1. not overlap with stt blocks in other stt files of the same fileset
// 2. not overlap with delete skyline
// 3. not overlap with in-memory data (mem/imem)
// 4. not overlap with data file blocks
typedef struct STableBlockScanInfo {
  uint64_t     uid;
  bool         hasTableRange;
  STimeWindow  window;  // current group range, owned by this table
  SRowKey      lastProcKey;
  SSttKeyInfo  sttKeyInfo;
  SArray*      pBlockList;        // block data index list, SArray<SBrinRecord>
  SArray*      pBlockIdxList;     // SArray<STableDataBlockIndx>
  SArray*      pMemDelData;       // SArray<SDelData>
  SArray*      pFileDelData;      // SArray<SDelData> from each file set
  SIterInfo    iter;              // mem buffer skip list iterator
  SIterInfo    iiter;             // imem buffer skip list iterator
  SArray*      delSkyline;        // delete info for this table
  int32_t      fileDelIndex;      // file block delete index
  int32_t      sttBlockDelIndex;  // delete index for last block
  bool         iterInit;          // whether to initialize the in-memory skip list iterator or not
  bool         cleanSttBlocks;    // stt block is clean in current fileset
  bool         sttBlockReturned;  // result block returned already
  bool         filesetDirty;      // listed in the reader's per-fileset dirty set
  int64_t      numOfRowsInStt;
  SSttKeyRange sttRange;
  STimeWindow  filesetWindow;  // timestamp window for current file set
} STableBlockScanInfo;

typedef struct SResultBlockInfo {
  SSDataBlock* pResBlock;
  bool         freeBlock;
  // True only when reader open proved that the result block is newly initialized.
  bool         skipInitialCleanup;
  int64_t      capacity;
} SResultBlockInfo;

typedef struct SReadCostSummary {
  int64_t               numOfBlocks;
  double                blockLoadTime;
  // Successful full-block, key or new-column load phases, excluding no-ops.
  // A phase can issue multiple file reads.
  int64_t               fileLoadCalls;
  double                fileLoadElapsed;
  int64_t               nextCalls;
  double                nextElapsed;
  int64_t               retrieveCalls;
  double                retrieveElapsed;
  int64_t               copyCalls;
  double                copyElapsed;
  int64_t               cleanupCalls;
  double                cleanupElapsed;
  int64_t               memBlocks;
  double                buildmemBlock;
  int64_t               headFileLoad;
  double                headFileLoadTime;
  int64_t               smaDataLoad;
  double                smaLoadTime;
  SSttBlockLoadCostInfo sttCost;
  int64_t               composedBlocks;
  double                buildComposedBlockTime;
  double                createScanInfoList;
  int64_t               sttWalkSkipped;
  double                createSkylineIterTime;
  double                initSttBlockReader;
  /* Per-fileset reader setup accounting (logged under TSDB debug trace). */
  int64_t               cleanupAllCalls;
  int64_t               cleanupAllTables;
  double                cleanupAllElapsed;
  int64_t               skylineCalls;
  int64_t               sttInitCalls;
  int64_t               sttInitFull;
  int64_t               sttInitSkipped;
  int64_t               sttUidMiss;
} SReadCostSummary;

typedef struct STableUidList {
  uint64_t* tableUidList;  // access table uid list in uid ascending order list
  /*
   * Scan-info pointers aligned with tableUidList. A block-driven scan resolves each block's
   * table by advancing one cursor over the sorted uid list instead of hashing every uid.
   */
  STableBlockScanInfo** tableScanInfoList;
  int32_t   currentIndex;  // index in table uid list
  int32_t   numOfTables;   // total entries in tableUidList (independent of lazy map size)
} STableUidList;

typedef struct {
  int32_t numOfBlocks;
  int32_t numOfSttFiles;
} SBlockNumber;

typedef struct SBlockOrderWrapper {
  int64_t              uid;
  int64_t              offset;
  STableBlockScanInfo* pInfo;
} SBlockOrderWrapper;

typedef struct SBlockOrderSupporter {
  SBlockOrderWrapper** pDataBlockInfo;
  int32_t*             indexPerTable;
  int32_t*             numOfBlocksPerTable;
  int32_t              numOfTables;
} SBlockOrderSupporter;

typedef struct SBlockLoadSuppInfo {
  TColumnDataAggArray colAggArray;
  SColumnDataAgg      tsColAgg;
  int16_t*            colId;
  int16_t*            slotId;
  bool*               colHasSma;  // block SMA enabled per requested column, parallel to colId
  char**              buildBuf;   // build string tmp buffer, todo remove it later after all string format being updated.
  int32_t             numOfCols;
  int32_t             numOfPks;
  SColumnInfo         pk;
  int32_t             pkSrcSlot;
  int32_t             pkDstSlot;
  bool                smaValid;      // the sma on all queried columns are activated
  bool                smaOnAnyCol;   // block SMA is activated on at least one queried column
  ETsdReaderBlockSmaMode blockSmaMode;

  void* args;
} SBlockLoadSuppInfo;

// each blocks in stt file not overlaps with in-memory/data-file/tomb-files, and not overlap with any other blocks in
// stt-file
typedef struct SSttBlockReader {
  STimeWindow   window;
  SVersionRange verRange;
  int32_t       order;
  uint64_t      uid;
  SMergeTree    mergeTree;
  SRowKey       currentKey;
  int32_t       numOfPks;
  int32_t       pkBytes;  // schema bytes of the pk column, capacity of the pk buffers in currentKey
  /* STT key ranges of the table being merged. Owned here so the per-table open reuses one
   * array instead of allocating and freeing it for every table and fileset. */
  SArray*       pKeyRangeList;
  /* Uids with STT data in the fileset identified by uidSetFid, built once per fileset from
   * the STT files' table directories. A table absent from this set has no STT block to merge,
   * so the per-table merge-tree open can be skipped entirely. NULL when the set cannot be
   * trusted (an STT file lacks complete statistics). */
  SSHashObj*    pUidSet;
  /* The same uids as pUidSet, ascending and unique: lets the rows-only walk jump the table
   * cursor from one STT table to the next instead of visiting every table of the fileset. */
  uint64_t*     uidArr;
  int32_t       uidArrSize;
  int32_t       uidSetFid;
} SSttBlockReader;

typedef struct SFilesetIter {
  int32_t          numOfFiles;    // number of total files
  int32_t          index;         // current accessed index in the list
  TFileSetArray*   pFilesetList;  // data file set list
  int32_t          order;
  SSttBlockReader* pSttBlockReader;  // last file block reader
} SFilesetIter;

typedef struct SFileDataBlockInfo {
  // index position in STableBlockScanInfo in order to check whether neighbor block overlaps with it
  int64_t uid;
  int64_t firstKey;
  union {
    int64_t  val;
    uint8_t* pData;
  } firstPk;

  int64_t lastKey;
  union {
    int64_t  val;
    uint8_t* pData;
  } lastPk;

  int64_t minVer;
  int64_t maxVer;
  int64_t blockOffset;
  int64_t smaOffset;
  int32_t blockSize;
  int32_t blockKeySize;
  int32_t smaSize;
  int32_t numRow;
  int32_t count;
  int32_t tbBlockIdx;
} SFileDataBlockInfo;

typedef struct SDataBlockIter {
  int32_t numOfBlocks;
  int32_t index;
  SArray* blockList;  // SArray<SFileDataBlockInfo>
  int32_t order;
} SDataBlockIter;

typedef struct SFileBlockDumpInfo {
  int32_t totalRows;
  int32_t rowIndex;
  bool    allDumped;
} SFileBlockDumpInfo;

typedef struct SReaderStatus {
  bool                  suspendInvoked;
  bool                  loadFromFile;       // check file stage
  bool                  composedDataBlock;  // the returned data block is a composed block or not
  SSHashObj*            pTableMap;          // SHash<STableBlockScanInfo>
  STableBlockScanInfo** pTableIter;         // table iterator used in building in-memory buffer data blocks.
  SArray*               pFilesetDirty;      // SArray<STableBlockScanInfo*>: tables holding per-fileset state
  bool                  hasDelData;         // any file or in-memory delete data seen by this reader
  STableUidList         uidList;            // check tables in uid order, to avoid the repeatly load of blocks in STT.
  int32_t               uidCursor;          // next uid-list position the block-driven path expects
  int32_t               uidCursorFid;       // fileset the cursor belongs to; a new fileset rewinds it
  bool                  uidCursorValid;
  SFileBlockDumpInfo    fBlockDumpInfo;
  STFileSet*            pCurrentFileset;  // current opened file set
  SBlockData            fileBlockData;
  SFilesetIter          fileIter;
  SDataBlockIter        blockIter;
  SArray*               pLDataIterArray;
  SRowMerger            merger;
  SColumnInfoData*      pPrimaryTsCol;  // primary time stamp output col info data
  // the following for preceeds fileset memory processing
  // TODO: refactor into seperate struct
  bool                  bProcMemPreFileset;
  int64_t               memTableMaxKey;
  int64_t               memTableMinKey;
  int64_t               prevFilesetStartKey;
  int64_t               prevFilesetEndKey;
  bool                  bProcMemFirstFileset;
  bool                  processingMemPreFileSet;
  STableUidList         procMemUidList;
  STableBlockScanInfo** pProcMemTableIter;
} SReaderStatus;

typedef struct SBrinTimeSummaryEntry {
  int64_t     offset;
  STimeWindow window;  // skey > ekey denotes an unknown complete-block range
} SBrinTimeSummaryEntry;

typedef struct SBrinTimeSummary {
  STsdbReadSnap*         pSnapshot;
  STFileSet*             pFileset;
  STFileObj*             pHead;
  SBrinTimeSummaryEntry* pEntries;
  int32_t                numEntries;
} SBrinTimeSummary;

// Valid only for the current reader/file/block; clear invalidates all views.
typedef struct SLastScanBlock {
  bool             active;
  bool             columnsLoaded;
  SDataFileReader*  pFileReader;
  SBrinRecord      record;
  SDiskDataHdr     header;
  int32_t          lo;
  int32_t          hi;
  SSDataBlock*     pFilterBlock;
  int32_t*         pRowMap;
} SLastScanBlock;

struct STsdbReader {
  STsdb*              pTsdb;
  STsdbReaderInfo     info;
  SLastScanBlock      lastScan;
  TdThreadMutex       readerMutex;
  EReaderStatus       flag;
  int32_t             code;
  SResultBlockInfo    resBlockInfo;
  SReaderStatus       status;
  char*               idStr;  // query info handle, for debug purpose
  int32_t             type;   // query type: 1. retrieve all data blocks, 2. retrieve direct prev|next rows
  SBlockLoadSuppInfo  suppInfo;
  STsdbReadSnap*      pReadSnap;
  tsem_t              resumeAfterSuspend;
  SReadCostSummary    cost;
  SHashObj**          pIgnoreTables;
  SSHashObj*          pSchemaMap;   // keep the retrieved schema info, to avoid the overhead by repeatly load schema
  SDataFileReader*    pFileReader;  // the file reader
  void**              ppHistoryBlock;
  struct LRUHandle*   pSharedFileBlock;
  struct SLogicalScanCache* pLogicalScan;
  struct LRUHandle*   pLogicalScanReplay;
  int32_t             logicalScanReplayIndex;
  bool                logicalScanStarted;
  bool                logicalScanFinished;
  bool                logicalScanFilePending;
  SBlockInfoBuf       blockInfoBuf;
  EContentData        step;
  bool                currentStepDone;
  SBrinTimeSummary    brinTimeSummary;  // owned across ordinary group file-reader reopen
  bool                groupReader;
  int16_t             groupOrder;  // initial direction, restored on group activation
  STsdbReader*        innerReader[2];
  bool                bFilesetDelimited;  // duration by duration output
  /* per-fileset STT iterator cache (fid -> SArray*) */
  SHashObj*           pFilesetSttCache;
  STFileSet*          pGroupSttFileset;  // non-owning identity for status.pLDataIterArray in ordinary groups
  /* #fileset retains skipped because the query memory pool was exhausted */
  int64_t             sttCacheSkipCnt;
  TsdReaderNotifyCbFn notifyFn;
  void*               notifyParam;
  bool                mainFirst;  // MAIN/NEXT/PREV external-reader order
  STsdbReader*        pLastActiveReader;  // owns live external scan state
  bool                lazyScanInfo;      // scan-info entries are allocated on first use
  bool                lazyResetValid;    // lazyReset* holds the latest reset seed
  int64_t             lazyResetTs;
  int32_t             lazyResetStep;
};

// External readers share table progress but retain their own phase windows.
static FORCE_INLINE const STimeWindow* tableScanWindow(const STsdbReader* reader, const STableBlockScanInfo* table) {
  return table->hasTableRange ? &table->window : &reader->info.window;
}

// Return the reader whose live resources suspend must release.
STsdbReader* tsdbReaderGetExternalSuspendReader(STsdbReader* pReader);

typedef struct SBrinRecordIter {
  SArray*          pBrinBlockList;
  SBrinBlk*        pCurrentBlk;
  int32_t          blockIndex;
  int32_t          recordIndex;
  SDataFileReader* pReader;
  STsdbReader*     pOwner;  // borrows the Reader-owned summary
  SBrinBlock       block;
  SBrinRecord      record;
} SBrinRecordIter;

typedef struct STableFirstLastTsIter {
  STsdbReader* pReader;
  SHashObj*    pIgnoreTables;
  SSDataBlock* pBlock;
  bool         hasNext;
} STableFirstLastTsIter;

int32_t uidComparFunc(const void* p1, const void* p2);
int32_t getTableBlockScanInfo(SSHashObj* pTableMap, uint64_t uid, STableBlockScanInfo** pInfo, const char* id);

int32_t createDataBlockScanInfo(STsdbReader* pTsdbReader, SBlockInfoBuf* pBuf, const STableKeyInfo* idList,
                                STableUidList* pUidList, int32_t numOfTables, SSHashObj** pHashObj,
                                const STableScanRange* ranges, bool allowLazy);
int32_t initTableBlockScanInfo(STableBlockScanInfo* pScanInfo, uint64_t uid, SSHashObj* pTableMap, STsdbReader* pReader,
                               const STableScanRange* range);
void    clearBlockScanInfo(STableBlockScanInfo* p);
void    clearBlockScanInfoLoadInfo(STableBlockScanInfo* p);
void    destroyAllBlockScanInfo(SSHashObj** pTableMap);
int32_t resetAllDataBlockScanInfo(SSHashObj* pTableMap, int64_t ts,
                                  int32_t step,
                                  const SBlockLoadSuppInfo* pSupp);
void    cleanupInfoForNextFileset(SSHashObj* pTableMap);
/* Per-fileset dirty tracking: a table that starts carrying per-fileset state is recorded
 * once, and the next fileset transition cleans exactly those tables instead of the whole
 * table map. */
int32_t markTableDirtyForNextFileset(STsdbReader* pReader, STableBlockScanInfo* pScanInfo);
void    cleanupDirtyTablesForNextFileset(STsdbReader* pReader);
int32_t ensureBlockScanInfoBuf(SBlockInfoBuf* pBuf, int32_t numOfTables);
void    clearBlockScanInfoBuf(SBlockInfoBuf* pBuf);
int32_t getPosInBlockInfoBuf(SBlockInfoBuf* pBuf, int32_t index, STableBlockScanInfo** pRes);

// brin records iterator
void    prepareBrinTimeSummary(STsdbReader* pReader, const TBrinBlkArray* pDirectory);
void    clearBrinTimeSummary(STsdbReader* pReader);
void    initBrinRecordIter(SBrinRecordIter* pIter, SDataFileReader* pReader, SArray* pList, STsdbReader* pOwner);
int32_t getNextBrinRecord(SBrinRecordIter* pIter, SBrinRecord** pRecord);
void    clearBrinBlockIter(SBrinRecordIter* pIter);

// initialize block iterator API
int32_t initBlockIterator(STsdbReader* pReader, SDataBlockIter* pBlockIter, int32_t numOfBlocks, SArray* pTableList);
bool    blockIteratorNext(SDataBlockIter* pBlockIter);

// load tomb data API (stt/mem only for one table each, tomb data from data files are load for all tables at one time)
int32_t loadMemTombData(SArray** ppMemDelData, STbData* pMemTbData, STbData* piMemTbData, int64_t ver);
int32_t loadDataFileTombDataForAll(STsdbReader* pReader);
int32_t loadSttTombDataForAll(STsdbReader* pReader, SSttFileReader* pSttFileReader, SSttBlockLoadInfo* pLoadInfo);
int32_t getNumOfRowsInSttBlock(SSttFileReader* pSttFileReader, SSttBlockLoadInfo* pBlockLoadInfo,
                               TStatisBlkArray* pStatisBlkArray, uint64_t suid, const uint64_t* pUidList,
                               int32_t numOfTables, int32_t* pNumOfRows);
int32_t recordToBlockInfo(SFileDataBlockInfo* pBlockInfo, SBrinRecord* record);

void    destroyLDataIter(SLDataIter* pIter);
int32_t adjustSttDataIters(SArray* pSttFileBlockIterArray, STFileSet* pFileSet, SSttBlockLoadCostInfo* pLoadCost);
int32_t tsdbGetRowsInSttFiles(STFileSet* pFileSet, SArray* pSttFileBlockIterArray, STsdb* pTsdb, SMergeTreeConf* pConf,
                              const char* pstr);
bool    isCleanSttBlock(SArray* pTimewindowList, const STimeWindow* pQueryWindow, STableBlockScanInfo* pScanInfo,
                        int32_t order);
bool overlapWithDelSkyline(STableBlockScanInfo* pBlockScanInfo, const SBrinRecord* pRecord, int32_t order);
int32_t pkCompEx(SRowKey* p1, SRowKey* p2);
int32_t initRowKey(SRowKey* pKey, int64_t ts, int32_t numOfPks, int32_t type, int32_t len, bool asc);

// validators / helpers exposed for security hardening and unit tests
int32_t tsdbCheckPkDataLen(int32_t nData, int32_t pkBytes);
int32_t tsdbCacheCalcCopyBytes(int8_t type, int32_t dstBytes, int32_t nData, int32_t* pCopyBytes);
int32_t tsdbGetBucketIndex(int32_t startRow, int32_t bucketRange, int32_t numOfRows, int32_t numOfBucket);
int32_t tsdbCopyNumericCols(const SColData* pData, SFileBlockDumpInfo* pDumpInfo, SColumnInfoData* pColData,
                            int32_t dumpedRows, bool asc);
int32_t tsdbRowGetPrimaryKeyDeepCopy(SRow* pRow, SRowKey* pKey, int32_t pkBytes);
int32_t tsdbBlockDataGetPrimaryKeyDeepCopy(SBlockData* pBlock, int32_t irow, int32_t slotId, SRowKey* pKey,
                                           int32_t pkBytes);
void    clearRowKey(SRowKey* pKey);

bool    shouldFreePkBuf(SBlockLoadSuppInfo* pSupp);
int32_t resetDataBlockIterator(SDataBlockIter* pIter, int32_t order, bool hasPk, const char* id);
void    clearDataBlockIterator(SDataBlockIter* pIter, bool needFree);
void    cleanupDataBlockIterator(SDataBlockIter* pIter, bool hasPk);

typedef struct {
  SArray* pTombData;
} STableLoadInfo;

struct SDataFileReader;

typedef struct SCacheRowsReader {
  STsdb*                  pTsdb;
  STsdbReaderInfo         info;
  TdThreadMutex           readerMutex;
  SVnode*                 pVnode;
  STSchema*               pSchema;
  STSchema*               pCurrSchema;
  uint64_t                uid;
  char**                  transferBuf;  // todo remove it soon
  int32_t                 numOfCols;
  SArray*                 pCidList;
  bool                    memMayHaveData;
  int32_t*                pSlotIds;
  int32_t                 type;
  int32_t                 tableIndex;  // currently returned result tables
  STableKeyInfo*          pTableList;  // table id list
  int32_t                 numOfTables;
  uint64_t*               uidList;
  SSHashObj*              pTableMap;
  SArray*                 pLDataIterArray;
  STFileSet*              pSttIterFileSet;
  uint64_t                sttIterSuid;
  struct SDataFileReader* pFileReader;
  STFileSet*              pCurFileSet;
  const TBrinBlkArray*    pBlkArray;
  STsdbReadSnap*          pReadSnap;
  char*                   idstr;
  int64_t                 lastTs;
  SArray*                 pFuncTypeList;
  SRowKey                 rowKey;
  SColumnInfo             pkColumn;
} SCacheRowsReader;

int32_t tsdbCacheGetBatch(STsdb* pTsdb, tb_uid_t uid, SArray* pLastArray, SCacheRowsReader* pr, int8_t ltype);
void    tsdbCacheFreeSLastColItem(void* pItem);

int32_t doGetValueFromBseBySeq(void* arg, uint8_t* pKey, int32_t keyLen, uint8_t** pValue, int32_t* len);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_TSDBREADUTIL_H
