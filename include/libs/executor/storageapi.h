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

#ifndef TDENGINE_STORAGEAPI_H
#define TDENGINE_STORAGEAPI_H

#include "function.h"
#include "index.h"
#include "osMemory.h"
#include "taosdef.h"
#include "tcommon.h"
#include "tmsg.h"
#include "tscalablebf.h"
#include "tsimplehash.h"

#ifdef __cplusplus
extern "C" {
#endif

#define TIMEWINDOW_RANGE_CONTAINED 1
#define TIMEWINDOW_RANGE_EXTERNAL  2

#define CACHESCAN_RETRIEVE_TYPE_ALL    0x1
#define CACHESCAN_RETRIEVE_TYPE_SINGLE 0x2
#define CACHESCAN_RETRIEVE_LAST_ROW    0x4
#define CACHESCAN_RETRIEVE_LAST        0x8
#define CACHESCAN_RETRIEVE_BATCH_ALL   0x10

#define META_READER_LOCK   0x0
#define META_READER_NOLOCK 0x1

#define STREAM_STATE_BUFF_HASH        1
#define STREAM_STATE_BUFF_SORT        2
#define STREAM_STATE_BUFF_HASH_SORT   3
#define STREAM_STATE_BUFF_HASH_SEARCH 4

typedef struct SMeta SMeta;
typedef TSKEY (*GetTsFun)(void*);

// Own (extension) schema of a virtual child table: columns/tags added directly on a vchild
// via ALTER VTABLE <vchild> ADD COLUMN/TAG, independent of the vstb schema. Only non-empty
// when SMetaEntry.type == TSDB_VIRTUAL_CHILD_TABLE. Own colIds are allocated from
// TSDB_VCHILD_OWN_COL_ID_BASE upwards (see tdef.h) so they never collide with vstb colIds.
typedef struct SVChildOwnSchema {
  int32_t    nOwnCols;         // own data columns; may carry an origin reference or be unbound
  SSchema   *pOwnColSchemas;   // nOwnCols entries, appended after the vstb row schema
  SColRef   *pOwnColRefs;      // 1:1 position-aligned with pOwnColSchemas; hasRef = false marks an
                               // unbound own column (bare `name TYPE` at CREATE, or after SET NULL)
  SExtSchema *pOwnColExtSchemas;  // nOwnCols entries, 1:1 with pOwnColSchemas; carries typeMod
                                  // (decimal precision/scale). NULL when no own column has
                                  // COL_HAS_TYPE_MOD (incl. older persisted entries).
  int32_t    nOwnTags;         // own tags: schema only; refs live in colRef.pTagRef (sparse,
                               // by colId), literal values live in the shared ctbEntry.pTags blob
  SSchema   *pOwnTagSchemas;   // nOwnTags entries, appended after the vstb tag schema
} SVChildOwnSchema;

typedef struct SMetaEntry {
  int64_t   version;
  int8_t    type;
  int8_t    flags;
  uint8_t   txnStatus;   // EMetaTxnStatus
  txn_id_t  txnId;       // for meta transaction, 0 if not in transaction
  int64_t   txnOrigVer;  // for PRE_ALTER: the ORIGINAL committed version before the FIRST alter
                         // in this txn (for rollback & pre-alter read redirect). Preserved across
                         // repeated alters of the same uid within one txn  -  never overwritten with
                         // an intermediate in-txn version.
  tb_uid_t  uid;
  char*     name;
  union {
    struct {
      SSchemaWrapper schemaRow;
      SSchemaWrapper schemaTag;
      SRSmaParam     rsmaParam;
      int64_t        keep;
      int64_t        ownerId;
      int8_t         securityLevel;
      // VST inheritance (BASE ON): persisted so the TMQ snapshot path can rebuild a
      // replayable BASE ON clause. The WAL/incremental path carries these in the
      // CREATE_STB message, but a snapshot is reconstructed from this entry alone, so
      // without them snapshot consumers silently lose the child's inheritance.
      // Names are the resolved parent full names (acctId.db.table); suids are omitted
      // because they are source-local and re-resolved by name on replay.
      int8_t  numParents;
      int16_t ownColStart;
      int16_t ownTagStart;
      char    parentStbFNames[TSDB_MAX_VST_PARENTS][TSDB_TABLE_FNAME_LEN];
    } stbEntry;
    struct {
      int64_t  btime;
      int32_t  ttlDays;
      int32_t  commentLen;  // not include '\0'
      char*    comment;
      tb_uid_t suid;
      uint8_t* pTags;
    } ctbEntry;
    struct {
      int64_t        btime;
      int32_t        ttlDays;
      int32_t        commentLen;
      char*          comment;
      int32_t        ncid;  // next column id
      int64_t        ownerId;
      SSchemaWrapper schemaRow;
      SSchemaWrapper schemaTag;  // owned tag schema (normal/virtual-normal table with tags); nCols==0 when no tags
      uint8_t*       pTags;      // owned tag values, STag container (NULL when no tags)
    } ntbEntry;
    struct {
      STSma* tsma;
    } smaEntry;
  };

  uint8_t* pBuf;

  SColCmprWrapper  colCmpr;  // col compress alg
  SExtSchema*      pExtSchemas;
  SColRefWrapper   colRef;   // col reference for virtual table
  SSeriesWrapper   series;   // series declarations for virtual table
  SVtableReferenceExt referenceExt;
  // Write-side precondition, checked under the metadata write lock and never persisted.
  bool hasExpectedRversion;
  int32_t expectedRversion;
  SVChildOwnSchema own;      // vchild own (extension) columns/tags, TSDB_VIRTUAL_CHILD_TABLE only
} SMetaEntry;

typedef struct SMetaReader {
  int32_t            flags;
  void*              pMeta;
  SDecoder           coder;
  SMetaEntry         me;
  void*              pBuf;
  int32_t            szBuf;
  struct SStoreMeta* pAPI;
  int64_t            txnId;  // batch meta txn: same-txn visibility for PRE_CREATE entries
} SMetaReader;

// Batched table lookup result. code describes this entry; the batch call itself
// only fails when it cannot continue processing the request.
typedef struct {
  uint64_t   uid;
  uint64_t   suid;
  ETableType type;
  int32_t    code;
} SMetaTableBatchInfo;

typedef struct SMTbCursor {
  void*       pMeta;
  void*       pDbc;
  void*       pKey;
  void*       pVal;
  int32_t     kLen;
  int32_t     vLen;
  SMetaReader mr;
  int8_t      paused;
  int64_t     txnId;  // batch meta txn: same-txn visibility bypass
  int32_t     typeMask;  // 0 = no pre-filter; bit(ETableType) keeps wanted types, others are
                         // skipped via a cheap header-only decode in metaTbCursorNext
  bool        hasSuidFilter;  // 1 = return only child tables of suidFilter; classified from
                              // uid.idx before reading table.db
  tb_uid_t    suidFilter;
  // Optional caller veto for child entries, evaluated from uid.idx (uid + parent
  // suid) BEFORE the child's table.db record is read. Return true to skip the
  // child without any metadata lookup. arg is owned by the caller.
  bool (*entryFilter)(void* arg, tb_uid_t uid, tb_uid_t suid);
  void* entryFilterArg;
} SMTbCursor;

// SMetaEntry.flags bit marking a virtual table entry (the same bit as
// TABLE_VIRTUAL in the vnode layer, duplicated here so executor-side consumers
// do not depend on vnode headers).
#define META_ENTRY_FLAG_VIRTUAL ((int8_t)0x4)

typedef struct SMCtbCursor {
  struct SMeta* pMeta;
  void*         pCur;
  tb_uid_t      suid;
  void*         pKey;
  void*         pVal;
  int           kLen;
  int           vLen;
  int8_t        paused;
  int           lock;
  int64_t       txnId;          // batch meta txn: same-txn visibility bypass
  int8_t        stbTxnDropped;  // 1 if STB is in committed PRE_DROP; set once in metaResumeCtbCursor
} SMCtbCursor;

typedef struct SRowBuffPos {
  void* pRowBuff;
  void* pKey;
  bool  beFlushed;
  bool  beUsed;
  bool  needFree;
  bool  beUpdated;
  bool  invalid;
} SRowBuffPos;

// tq
typedef struct SMetaTableInfo {
  int64_t         suid;
  int64_t         uid;
  SSchemaWrapper* schema;
  SExtSchema*     pExtSchemas;
  char            tbName[TSDB_TABLE_NAME_LEN];
} SMetaTableInfo;

static FORCE_INLINE void destroyMetaTableInfo(SMetaTableInfo* mtInfo){
  if (mtInfo == NULL) return;
  tDeleteSchemaWrapper(mtInfo->schema);
  mtInfo->schema = NULL;
  taosMemoryFreeClear(mtInfo->pExtSchemas);
}

typedef struct SSnapContext {
  struct SMeta* pMeta;
  int64_t       snapVersion;
  void*         pCur;
  int64_t       suid;
  int8_t        subType;
  SHashObj*     idVersion;
  SHashObj*     suidInfo;
  SArray*       idList;
  int32_t       index;
  int8_t        withMeta;
  int8_t        queryMeta;  // true-get meta, false-get data
  bool          hasPrimaryKey;
} SSnapContext;

typedef struct {
  int64_t uid;
  int64_t ctbNum;
  int32_t colNum;
  int8_t  flags;
  int64_t keep;
} SMetaStbStats;

// clang-format off
/*-------------------------------------------------new api format---------------------------------------------------*/
typedef enum {
  TSD_READER_NOTIFY_DURATION_START,
  TSD_READER_NOTIFY_NEXT_DURATION_BLOCK,
  TSD_READER_CHECK_FILE_BLOCK,
  TSD_READER_CHECK_FILESET,
} ETsdReaderNotifyType;

typedef union {
  struct {
    int32_t filesetId;
  } duration;
  struct {
    STimeWindow window;
    bool        skip;
  } fileRange;
} STsdReaderNotifyInfo;

typedef void (*TsdReaderNotifyCbFn)(ETsdReaderNotifyType type, STsdReaderNotifyInfo* info, void* param);

typedef enum {
  TSD_READER_BLOCK_SMA_MODE_NORMAL = 0,
  TSD_READER_BLOCK_SMA_MODE_NUM_OF_NULL_ONLY = 1,
  TSD_READER_BLOCK_SMA_MODE_LAST_NULL_ONLY = 2,
  TSD_READER_BLOCK_SMA_MODE_MAX_ONLY = 3,
  TSD_READER_BLOCK_SMA_MODE_REMOTE_FILTER = 4,  // Return available statistics and leave missing columns unknown.
} ETsdReaderBlockSmaMode;

struct SFileSetReader;

/* One physical file's key range for a single table: the unit of the FILE dimension.
 * type: 0 = data file, 1 = STT file.
 * blockCount: number of blocks of this table in the file that intersect the requested
 * time range (data brin records / STT blocks containing the uid).  It is the work
 * measure used to size DURATION shards; the FILE dimension does not use it. */
typedef struct SFileRangeUnit {
  int32_t fid;
  int8_t  type;
  int8_t  reserved[3];
  int64_t firstKey;
  int64_t lastKey;
  int32_t blockCount;
} SFileRangeUnit;

typedef struct TsdReader {
  int32_t (*tsdReaderOpenGroup)(void* vnode, SQueryTableDataCond* cond, const STableScanRange* ranges,
                              int32_t numTables, SSDataBlock* output, void** reader, const char* id,
                              SHashObj** ignoreTables);
  int32_t (*tsdReaderActivateGroup)(void* reader, const STableScanRange* ranges, int32_t numTables);
  int32_t      (*tsdReaderOpen)(void* pVnode, SQueryTableDataCond* pCond, void* pTableList, int32_t numOfTables,
                           SSDataBlock* pResBlock, void** ppReader, const char* idstr, SHashObj** pIgnoreTables);
  void         (*tsdReaderClose)(void* pReader);
  void         (*tsdReaderAttachHistoryBlock)(void* pReader, void** ppBlock);
  void         (*tsdReaderDestroyHistoryBlock)(void** ppBlock);
  int32_t      (*tsdSetReaderTaskId)(void* pReader, const char* pId);
  int32_t      (*tsdSetQueryTableList)(void* p, const void* pTableList, int32_t num);
  int32_t      (*tsdNextDataBlock)(void* pReader, bool* hasNext);
  bool (*tsdReaderFilesetEnd)(void* reader, int64_t* endTs);
  int32_t      (*tsdNextDataBlockWithCutoff)(void* pReader, int64_t cutoffTs, bool* hasNext);

  int32_t (*tsdReaderRetrieveBlockSMAInfo)(void* reader, SSDataBlock* block,
                                          bool* allHave, bool* hasNullSma,
                                          int64_t* sourceRows);
  int32_t (*tsdReaderGetFilterBlock)(void* reader, SSDataBlock** view,
                                     const int32_t** rowMap);
  int32_t (*tsdReaderSetLastScanCandidate)(void* reader, int32_t row);
  int32_t (*tsdReaderRetrieveSelectedDataBlock)(void* reader,
                                               const int32_t* rows,
                                               int32_t count,
                                               SSDataBlock** block);
  int32_t      (*tsdReaderRetrieveDataBlock)(void* p, SSDataBlock** pBlock);
  int32_t      (*tsdReaderSetBlockSmaMode)(void* pReader, ETsdReaderBlockSmaMode mode);

  void         (*tsdReaderReleaseDataBlock)(void* pReader);

  int32_t      (*tsdReaderResetStatus)(void* p, SQueryTableDataCond* pCond);
  int32_t      (*tsdReaderGetDataBlockDistInfo)();
  void         (*tsdReaderGetDatablock)();
  int32_t      (*tsdReaderSetDatablock)();
  int32_t      (*tsdReaderSetCapacity)(void* pReader, int32_t capacity);
  int64_t      (*tsdReaderGetNumOfInMemRows)();
  void         (*tsdReaderNotifyClosing)(void* pReader);

  void         (*tsdSetFilesetDelimited)(void* pReader);
  void         (*tsdSetSetNotifyCb)(void* pReader, TsdReaderNotifyCbFn notifyFn, void* param);

  // for fileset query
  int32_t (*fileSetReaderOpen)(void *pVnode, struct SFileSetReader **ppReader);
  int32_t (*fileSetReadNext)(struct SFileSetReader *);
  int32_t (*fileSetGetEntryField)(struct SFileSetReader *, const char *, void *);
  void (*fileSetReaderClose)(struct SFileSetReader **);
  // Physical file ranges (data files and STT files) of one table in the given range.
  int32_t (*collectTableFileRanges)(void *pVnode, uint64_t uid, int64_t begin, int64_t endExclusive,
                                    SArray **ppRanges);
  // Data blocks whose key range intersects [begin, endExclusive) on this vnode.
  int32_t (*countBlocksInRange)(void *pVnode, int64_t begin, int64_t endExclusive, int64_t *pBlocks);

  // retrieve first/last ts for each table
  int32_t  (*tsdCreateFirstLastTsIter)(void *pVnode, STimeWindow *pWindow, SVersionRange *pVerRange, uint64_t suid, void *pTableList,
                                   int32_t numOfTables, int32_t order, void **pIter, const char *idstr);
  int32_t  (*tsdNextFirstLastTsBlock)(void *pIter, SSDataBlock *pRes, bool* hasNext);
  void     (*tsdDestroyFirstLastTsIter)(void *pIter);

  int32_t (*tsdReaderStepDone)(void *pReader, int64_t notifyTs);
  void (*tsdReaderSetExecInfo)(const void *pReader, STableScanAnalyzeInfo* pExecInfo);
} TsdReader;

typedef struct SStoreCacheReader {
  int32_t  (*openReader)(void *pVnode, int32_t type, void *pTableIdList, int32_t numOfTables, int32_t numOfCols,
                         SArray *pCidList, int32_t *pSlotIds, uint64_t suid, void **pReader, const char *idstr,
                         SArray *pFuncTypeList, SColumnInfo* pPkCol, int32_t numOfPks);
  void     (*closeReader)(void *pReader);
  int32_t  (*retrieveRows)(void *pReader, SSDataBlock *pResBlock, const int32_t *slotIds, const int32_t *dstSlotIds,
                           SArray *pTableUidList, bool* pGotAllRows);
  int32_t  (*reuseReader)(void *pReader, void *pTableIdList, int32_t numOfTables);
} SStoreCacheReader;

// clang-format on

/*------------------------------------------------------------------------------------------------------------------*/
// todo rename
typedef struct SStoreTqReader {
  struct STqReader* (*tqReaderOpen)();
  void (*tqReaderClose)();

  int32_t (*tqReaderSeek)();
  int32_t (*tqReaderNextBlockInWal)(struct STqReader *, SSDataBlock *, SHashObj *, SExprInfo *, int32_t,  int,  int32_t,  int64_t,  int8_t);
  int64_t (*tqGetResultBlockTime)();

  int32_t (*tqReaderSetQueryTableList)();

  void (*tqReaderAddTables)();
  void (*tqReaderRemoveTables)();

  void (*tqSetTablePrimaryKey)();
  bool (*tqGetTablePrimaryKey)();
  bool (*tqReaderIsQueriedTable)();
  bool (*tqReaderCurrentBlockConsumed)();

  struct SWalReader* (*tqReaderGetWalReader)();  // todo remove it
                                                 //  int32_t (*tqReaderRetrieveTaosXBlock)();       // todo remove it

  int32_t (*tqReaderSetSubmitMsg)();  // todo remove it
  void (*tqUpdateTableTagCache)(struct STqReader *, SExprInfo *, int32_t,  int64_t,  col_id_t);

} SStoreTqReader;

typedef struct SStoreSnapshotFn {
  bool (*taosXGetTablePrimaryKey)(SSnapContext* ctx);
  void (*taosXSetTablePrimaryKey)(SSnapContext* ctx, int64_t uid);
  int32_t (*setForSnapShot)(SSnapContext* ctx, int64_t uid);
  void (*destroySnapshot)(SSnapContext* ctx);
  int32_t (*getMetaTableInfoFromSnapshot)(SSnapContext* ctx, SMetaTableInfo* info);
  int32_t (*getTableInfoFromSnapshot)(SSnapContext* ctx, void** pBuf, int32_t* contLen, int16_t* type, int64_t* uid);
} SStoreSnapshotFn;

// Per-type table counters maintained by vnode meta (vndStats).
typedef struct SVnodeTableNums {
  int64_t ntb;   // TSDB_NORMAL_TABLE
  int64_t ctb;   // TSDB_CHILD_TABLE
  int64_t vtb;   // TSDB_VIRTUAL_NORMAL_TABLE
  int64_t vctb;  // TSDB_VIRTUAL_CHILD_TABLE
} SVnodeTableNums;

// Total number of table rows visible in information_schema.ins_tables.
static inline int64_t vnodeTbNumsTotal(const SVnodeTableNums* pNums) {
  if (pNums == NULL) return 0;
  return pNums->ntb + pNums->ctb + pNums->vtb + pNums->vctb;
}

// Number of tables without a super table (normal + virtual normal).
static inline int64_t vnodeTbNumsStandalone(const SVnodeTableNums* pNums) {
  if (pNums == NULL) return 0;
  return pNums->ntb + pNums->vtb;
}

// Number of ins_tables rows for the given TSDB_* table entry type.
// Returns 0 for types that never appear as ins_tables rows (e.g. TSDB_SUPER_TABLE).
static inline int64_t vnodeTbNumsByType(const SVnodeTableNums* pNums, int8_t type) {
  if (pNums == NULL) return 0;
  switch (type) {
    case TSDB_NORMAL_TABLE:
      return pNums->ntb;
    case TSDB_CHILD_TABLE:
      return pNums->ctb;
    case TSDB_VIRTUAL_NORMAL_TABLE:
      return pNums->vtb;
    case TSDB_VIRTUAL_CHILD_TABLE:
      return pNums->vctb;
    default:
      return 0;
  }
}

typedef struct SStoreMeta {
  SMTbCursor* (*openTableMetaCursor)(void* pVnode);                                 // metaOpenTbCursor
  void (*closeTableMetaCursor)(SMTbCursor* pTbCur);                                 // metaCloseTbCursor
  void (*pauseTableMetaCursor)(SMTbCursor* pTbCur);                                 // metaPauseTbCursor
  int32_t (*resumeTableMetaCursor)(SMTbCursor* pTbCur, int8_t first, int8_t move);  // metaResumeTbCursor
  int32_t (*cursorNext)(SMTbCursor* pTbCur, ETableType jumpTableType);              // metaTbCursorNext
  int32_t (*cursorPrev)(SMTbCursor* pTbCur, ETableType jumpTableType);              // metaTbCursorPrev

  int32_t (*getTableTags)(void* pVnode, uint64_t suid, SArray* uidList, int64_t txnId);
  int32_t (*getTableTagsByUidVersion)(void* pVnode, int64_t suid, SArray* uidList, int64_t version, int64_t txnId);
  // For triggers whose source is a virtual super table, child tags may be col-refs that
  // chain across one or more vtables. This API walks that chain (single or multi-hop,
  // possibly cross-vnode) and rebuilds STUidTagInfo.pTagVal as a fresh STag carrying
  // the resolved literal tag values. No-op when suid is not a virtual stable.
  // pTagCids lists the TAG column IDs the caller is going to read (SArray of col_id_t).
  // NULL means "resolve every TAG of the stable"; an empty array means the caller reads
  // no TAG, so no ref chain has to be walked. Narrowing the set keeps callers from
  // blocking on cross-vnode ref resolution for TAGs that do not take part in the
  // current evaluation.
  // Resolution and rebuild failures are returned; filtering callers must not evaluate
  // partially resolved tags after an error. txnId carries the reader's batch metadata
  // transaction so children created in the same transaction stay visible.
  int32_t (*resolveVTableTagChain)(void* pVnode, int64_t suid, SArray* pUidTagList, const SArray* pTagCids,
                                   int64_t txnId);
  int32_t (*resolveStreamVTableFilterTags)(void* pVnode, int64_t suid, SArray* pUidTagList, const SArray* pTagCids,
                                          const int64_t allChildrenGeneration[2]);
  bool (*getStreamLiteralTagGeneration)(void* pVnode, int64_t suid, col_id_t cid, int64_t generation[2]);
  // true when suid is a virtual super table. Its children TAG values can come from ref
  // chains resolved outside this vg, and a source TAG update only invalidates the caches
  // of the source stable, so tag conditions on such a stable must not be served from the
  // tag filter caches.
  bool (*isVirtualSuperTable)(void* pVnode, tb_uid_t suid, int64_t txnId);
  const void* (*extractTagVal)(const void* tag, int16_t type, STagVal* tagVal);  // todo remove it

  int32_t (*getTableUidByName)(void* pVnode, char* tbName, uint64_t* uid, int64_t txnId);
  int32_t (*getTableUidsByNames)(void* pVnode, const SArray* pTbNames, SArray* pUids, int64_t txnId);
  int32_t (*getTableInfosByNames)(void* pVnode, const SArray* pTbNames, SArray* pInfos, int64_t txnId);
  int32_t (*getTableTypeSuidByName)(void* pVnode, char* tbName, ETableType* tbType, uint64_t* suid, int64_t txnId);
  int32_t (*getTableNameByUid)(void* pVnode, uint64_t uid, char* tbName, int64_t txnId);
  bool (*isTableExisted)(void* pVnode, tb_uid_t uid);

  int32_t (*metaGetCachedTbGroup)(void* pVnode, tb_uid_t suid, const uint8_t* pKey, int32_t keyLen, SArray** pList);
  int32_t (*metaPutTbGroupToCache)(void* pVnode, uint64_t suid, const void* pKey, int32_t keyLen, void* pPayload,
                                   int32_t payloadLen);

  int32_t (*getCachedTableList)(void* pVnode, tb_uid_t suid, const uint8_t* pKey, int32_t keyLen, SArray* pList1,
                                bool* acquireRes);
  int32_t (*putCachedTableList)(void* pVnode, uint64_t suid, const void* pKey, int32_t keyLen, void* pPayload,
                                int32_t payloadLen, double selectivityRatio);
  int32_t (*getStableCachedTableList)(void* pVnode, tb_uid_t suid, const uint8_t* pTagCondKey, int32_t tagCondKeyLen,
                                      const uint8_t* pKey, int32_t keyLen, SArray* pList1, bool* acquireRes,
                                      bool* needWarmup, int64_t* pMissGeneration);
  int32_t (*warmupStableCachedTableList)(void* pVnode, uint64_t suid, const void* pTagCondKey, int32_t tagCondKeyLen,
                                         const uint8_t* pKey, int32_t keyLen, const SArray* pTagColIds, SArray* pList,
                                         bool* acquireRes);
  int32_t (*putStableCachedTableList)(void* pVnode, uint64_t suid, const void* pTagCondKey, int32_t tagCondKeyLen,
                                      const void* pKey, int32_t keyLen, SArray* pUidList, SArray** pTagColIds,
                                      int64_t missGeneration, bool* pCacheable);

  int32_t (*metaGetCachedRefDbs)(void* pVnode, tb_uid_t suid, SArray* pList);
  int32_t (*metaPutRefDbsToCache)(void* pVnode, tb_uid_t suid, SArray* pList);
  int32_t (*metaGetCachedExtSources)(void* pVnode, tb_uid_t suid, SArray* pList);
  int32_t (*metaPutExtSourcesToCache)(void* pVnode, tb_uid_t suid, SArray* pList);

  void* (*storeGetIndexInfo)(void* pVnode);
  void* (*getInvertIndex)(void* pVnode);
  // support filter and non-filter cases. [vnodeGetCtbIdList & vnodeGetCtbIdListByFilter]
  int32_t (*getChildTableList)(void* pVnode, int64_t suid, SArray* list);
  int32_t (*storeGetTableList)(void* pVnode, int8_t type, SArray* pList);
  int32_t (*getTableSchema)(void* pVnode, int64_t uid, STSchema** pSchema, int64_t* suid, SSchemaWrapper** pTagSchema);
  int32_t (*getNumOfChildTables)(void* pVnode, int64_t uid, int64_t* numOfTables, int32_t* numOfCols, int8_t* flags);
  // vnode-wide virtual-table metadata generation counter, bumped on every virtual
  // table entry create/update/drop. Used by the vc_cols scan cache to detect staleness.
  int64_t (*getVtableGen)(void* pVnode);
  // Per virtual super table generation. Preferred over getVtableGen: a change to
  // one super table no longer invalidates the cached scans of the others in the
  // same vnode. Falls back to the vnode-wide counter when the change cannot be
  // attributed to a single super table. Zero means the table cannot be cached.
  int64_t (*getVtableSuidGen)(void* pVnode, int64_t suid);
  // Lookup only, safe under the vc_cols registry lock. Zero means unregistered.
  int64_t (*getRegisteredVtableSuidGen)(void* pVnode, int64_t suid);
  int64_t (*getVtableGenForAll)(void* pVnode);
  void (*getBasicInfo)(void* pVnode, const char** dbname, int32_t* vgId, SVnodeTableNums* pNums);
  // true when this vnode's [hashBegin, hashEnd] can own tbName under the
  // table-placement hash; false means the meta name lookup can be skipped
  bool (*tbNameInHashRange)(void* pVnode, const char* tbName);
  int8_t (*getSecurityLevel)(void* pVnode);
  int32_t (*getDBSize)(void* pVnode, SDbSizeStatisInfo* pInfo);
  int32_t (*getLastCacheStats)(void* pVnode, SLastCacheStats* pStats);
  // Lightweight probe used when only the identity columns (dnode_id, vgroup_id,
  // db_name) are projected: reports whether this vnode has a last cache and, if
  // so, the owning dnode id. Skips the RocksDB property reads of
  // getLastCacheStats. Returns TSDB_CODE_INVALID_PARA when there is no cache.
  int32_t (*getLastCacheStatsBasic)(void* pVnode, int32_t* pDnodeId);

  SMCtbCursor* (*openCtbCursor)(void* pVnode, tb_uid_t uid, int lock, int64_t txnId);
  int32_t (*resumeCtbCursor)(SMCtbCursor* pCtbCur, int8_t first);
  void (*pauseCtbCursor)(SMCtbCursor* pCtbCur);
  void (*closeCtbCursor)(SMCtbCursor* pCtbCur);
  tb_uid_t (*ctbCursorNext)(SMCtbCursor* pCur);

  bool (*hasPendingTxnEntries)(void* pVnode);  // batch meta txn: any active/finalized-un-vacuumed txns
  int8_t (*getVnodePrecision)(void* pVnode);
} SStoreMeta;

typedef struct SStoreMetaReader {
  void (*initReader)(SMetaReader* pReader, void* pVnode, int32_t flags, SStoreMeta* pAPI, int64_t txnId);
  void (*clearReader)(SMetaReader* pReader);
  void (*readerReleaseLock)(SMetaReader* pReader);
  int32_t (*getTableEntryByUid)(SMetaReader* pReader, tb_uid_t uid);
  int     (*getTableEntryByVersionUid)(SMetaReader *pReader, int64_t version, tb_uid_t uid);
  int32_t (*getTableEntryByName)(SMetaReader* pReader, const char* name);
  int32_t (*getTableEntryByVersionName)(SMetaReader* pReader, int64_t version, const char* name);
  int32_t (*getEntryGetUidCache)(SMetaReader* pReader, tb_uid_t uid);
} SStoreMetaReader;

typedef struct SUpdateInfo {
  SArray*      pTsBuckets;
  uint64_t     numBuckets;
  SArray*      pTsSBFs;
  uint64_t     numSBFs;
  int64_t      interval;
  int64_t      watermark;
  TSKEY        minTS;
  SScalableBf* pCloseWinSBF;
  SHashObj*    pMap;
  int64_t      maxDataVersion;
  int8_t       pkColType;
  int32_t      pkColLen;
  char*        pKeyBuff;
  char*        pValueBuff;

  int (*comparePkRowFn)(void* pValue1, void* pTs, void* pPkVal, __compar_fn_t cmpPkFn);
  __compar_fn_t comparePkCol;
} SUpdateInfo;

typedef struct SScanRange {
  STimeWindow win;
  STimeWindow calWin;
  SSHashObj*  pGroupIds;
  SSHashObj*  pUIds;
} SScanRange;

typedef struct SResultWindowInfo {
  SRowBuffPos* pStatePos;
  SSessionKey  sessionWin;
  bool         isOutput;
} SResultWindowInfo;

typedef struct {
  void*   iter;      //  rocksdb_iterator_t*    iter;
  void*   snapshot;  //  rocksdb_snapshot_t*    snapshot;
  void*   readOpt;   //  rocksdb_readoptions_t* readOpt;
  void*   db;        //  rocksdb_t*             db;
  void*   pCur;
  int64_t number;
  void*   pStreamFileState;
  int32_t buffIndex;
  int32_t hashIter;
  void*   pHashData;
  int64_t minGpId;
} SStreamStateCur;

typedef struct STableTsDataState {
  SSHashObj*       pTableTsDataMap;
  __compar_fn_t    comparePkColFn;
  void*            pPkValBuff;
  int32_t          pkValLen;
  SStreamState*    pState;
  int32_t          curRecId;
  void*            pStreamTaskState;
  SArray*          pScanRanges;
  int32_t          recValueLen;
  SStreamStateCur* pRecCur;
  int32_t          cfgIndex;
  void*            pBatch;
  int32_t          batchBufflen;
  void*            pBatchBuff;
} STableTsDataState;

typedef struct SStorageAPI {
  SStoreMeta          metaFn;  // todo: refactor
  TsdReader           tsdReader;
  SStoreMetaReader    metaReaderFn;
  SStoreCacheReader   cacheFn;
  SStoreSnapshotFn    snapshotFn;
  SStoreTqReader      tqReaderFn;
  SMetaDataFilterAPI  metaFilter;
  SFunctionStateStore functionStore;
} SStorageAPI;

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_STORAGEAPI_H
