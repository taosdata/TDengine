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

#include "executorInt.h"
#include "extConnector.h"
#include "extError.h"
#include "extTypeMap.h"
#include "filter.h"
#include "functionMgt.h"
#include "geosWrapper.h"
#include "nodes.h"
#include "osMemPool.h"
#include "querynodes.h"
#include "streamReader.h"
#include "systable.h"
#include "syscond.h"
#include "tcommon.h"
#include "tdef.h"
#include "tname.h"

#include "tdatablock.h"
#include "tmsg.h"

#include "index.h"
#include "operator.h"
#include "query.h"
#include "querytask.h"
#include "storageapi.h"
#include "tref.h"
#include "tcompare.h"
#include "thash.h"
#include "tref.h"
#include "trpc.h"
#include "ttime.h"
#include "ttypes.h"

typedef int (*__optSysFilter)(void* a, void* b, int16_t dtype);
typedef int32_t (*__sys_filte)(void* pMeta, SNode* cond, SArray* result);
typedef int32_t (*__sys_check)(SNode* cond);

typedef struct SSTabFltArg {
  void*        pMeta;
  void*        pVnode;
  SStorageAPI* pAPI;
  int64_t      txnId;
} SSTabFltArg;

typedef struct SSysTableIndex {
  int8_t  init;
  SArray* uids;
  int32_t lastIdx;
} SSysTableIndex;

typedef struct {
  char vDbName[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE];
  char vStbName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE];
  char vTableName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE];

  char vColName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE];

  char    refDbName[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE];
  char    refStbName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE];
  char    refTableName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE];
  char    refColName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE];
  const SVtableReferenceExt *pReferenceExt;
  const SVChildOwnSchema *pOwn;
  int8_t  type;
  int8_t  isValid;
  int32_t errCode;
  char    errMsg[64 + VARSTR_HEADER_SIZE];

} SVirtualTableRefInfo;

typedef struct SSysTableScanInfo {
  SRetrieveMetaTableRsp* pRsp;
  int32_t                rspLen;
  SRetrieveTableReq      req;
  SEpSet                 epSet;
  tsem_t                 ready;
  int64_t                self;     // ref ID in sysTableScanRefPool (for callback safety)
  int32_t                rspCode;  // error code set by the RPC callback
  SReadHandle            readHandle;
  const char*            pUser;
  int32_t                accountId;
  // Borrowed query charset (SConvInfo*) restored from the physical node's
  // charsetName; NULL means "use the server default" (tsCharsetCxt). Never freed.
  void*                  charsetCxt;
  // Batch meta txn: suid -> STxnStbSchema decoded from the plan (NULL outside a txn). Overrides the super table
  // schema this vnode holds (it learns of the txn's ALTER STB only at COMMIT) for ins_tags / ins_columns rows.
  SHashObj*              pTxnStb;
  // Scratch for a virtual child's column bindings re-aligned to a txn-overridden super table schema.
  SColRefWrapper         txnColRef;
  SColRef*               pTxnColRefBuf;
  int32_t                txnColRefCap;
  bool                   sysInfo;
  bool                   showRewrite;
  bool                   restore;
  bool                   skipFilterTable;
  union {
    uint16_t privInfo;
    struct {
      uint16_t minSecLevel : 3;  // user min security level
      uint16_t privInfoBasic : 1;
      uint16_t privInfoPrivileged : 1;
      uint16_t privInfoAudit : 1;
      uint16_t privInfoSec : 1;
      uint16_t privPerfBasic : 1;
      uint16_t privPerfPrivileged : 1;
      uint16_t maxSecLevel : 3;  // user max security level
      uint16_t macMode : 1;      // 1 = MAC mandatory
      uint16_t reserved1 : 3;
    };
  };
  SNode*              pCondition;  // db_name filter condition, to discard data that are not in current database
  SSysTableCond       cond;        // extracted top-level AND units (see syscond.h)
  SSysCondColMap      condCols;    // schema colId per system table column, -1 when absent
  bool                condDisabled;  // filter is in scalarMode, metadata unknown, or the filter is skipped
  bool                colPruningDisabled;  // a condition column is missing from matchInfo: keep all columns
  int64_t             nEntriesSeen;  // scan statistics (debug log, test assertions)
  int64_t             nStbFetch;
  int64_t             nRowsBuilt;
  bool                filterUsesTbname;  // block filter references the tbname pseudo column
  SSDataBlock*        pScratchBlock;      // reusable metadata block for local scans
  char                scratchTable[TSDB_TABLE_NAME_LEN];
  SHashObj*           pStbBrief;   // suid -> SSysStbBrief* (super table summary cache)
  SMTbCursor*         pCur;        // cursor for iterate the local table meta store.
  SSysTableIndex*     pIdx;        // idx for local table meta
  SColMatchInfo       matchInfo;
  SName               name;
  SSDataBlock*        pRes;
  int64_t             numOfBlocks;  // extract basic running information.
  SLoadRemoteDataInfo loadInfo;
  SLimitInfo          limitInfo;
  int32_t             tbnameSlotId;
  STableListInfo*     pTableListInfo;
  SReadHandle*        pHandle;
  SStorageAPI*        pAPI;

  // table_name EQ/IN point lookup over a name list (ins_columns / ins_tags):
  // next name index for the multi-call continuation when a block fills up.
  int32_t             nameListIdx;

  // Next qualified virtual child UID for stream metadata pushdown.
  int32_t             streamVcColsUidIdx;

  // Pre-lookup schema skip (cursor entryFilter): 0 off, 1 columns, 2 tags. When
  // set, children of a physical super table whose schema cannot satisfy the
  // extracted col_*/tag_* units are skipped before their table.db read.
  int8_t              schemaSkipMode;
  // 1-entry memo for sysSchemaSkipEntryFilter: children of the same super table
  // are usually adjacent in uid order, so only the first one pays the lookup.
  tb_uid_t            schemaSkipLastSuid;
  int8_t              schemaSkipLastVerdict;  // -1 unknown, 0 keep, 1 veto

  // file set iterate
  struct SFileSetReader* pFileSetReader;

  // for virtual supertable scan
  STableListInfo* pSubTableListInfo;
  SArray*         pVtbRefReqs;   // SArray<SSysTableScanVtbRefReq> used by layered vc-cols lookup
  int32_t         vtbRefReqIdx;  // next request index in pVtbRefReqs
  bool            lazyVcColsBuffers;

  // vc_cols full-scan result cache (stream virtual-table readers): the produced
  // blocks are deep-copied into pVcColsAccum and committed to the shared reader
  // cache at scan completion; on cache hits, vcColsServeIdx walks the cached
  // blocks. vcColsScanGen snapshots the cache generation when a scan round
  // begins so a Clear() mid-scan rejects the final commit. vcColsAccumFailed
  // persists any deep-copy failure across the multi-call scan so a partial
  // round is never committed; it is also set when the cache was unavailable at
  // scan start (no captured generation), so the round stays uncacheable even if
  // the cache is re-enabled before commit. vcColsAccumBytes tracks the cache
  // budget reserved for the accumulated blocks. All are reset by
  // resetSysTableScanOperState.
  SArray    *pVcColsAccum;       // SArray<SSDataBlock*>, owned deep copies
  int32_t    vcColsServeIdx;     // next cached block to serve
  uint64_t   vcColsServeGen;     // cache generation pinned for the current serve round
  uint64_t   vcColsScanGen;      // cache generation captured at the start of the scan round
  bool       vcColsAccumFailed;  // a block copy failed, or the cache was unavailable at scan start
  int64_t    vcColsAccumBytes;   // cache budget reserved for pVcColsAccum
  SStreamVcColsCache *pVcColsServeCache;  // cache object pinned across the serve round

  // task-level caches for ins_tags ref-tag resolution (sysTagsFetchRemoteCfg):
  // without them every ref tag of every child table costs one GET_DB_INFO plus
  // one TABLE_CFG RPC, which turns a scan over hundreds of thousands of
  // tag-ref children into tens of millions of sequential blocking RPCs
  SHashObj* pRefDbVgInfoCache;   // refDbName -> SDBVgInfo* (hash-owned)
  SHashObj* pRefTableCfgCache;   // "refDbName.refTableName" -> SRefTableCfgCacheEntry
  SHashObj* pRefTagValueCache;   // qualified source tag -> terminal value (including NULL)

  // scan-level cache for ins_virtual_tables_referencing column-ref validation:
  // "srcDbName.srcTableName" -> SVtbRefTableCacheEntry (schema, or a terminal
  // "table is gone" verdict). Without it every child virtual table of a virtual
  // super table re-fetches the same source tables, turning one SHOW VTABLE
  // VALIDATE over N children into N x (refs per child) blocking RPCs. Shares
  // pRefDbVgInfoCache with the ins_tags path, so a db's vgroup info is asked
  // from the mnode once per scan for both.
  SHashObj* pVtbRefTableCache;

} SSysTableScanInfo;

// Lightweight wrapper passed as RPC callback param; stores only the ref ID so
// the callback can safely acquire the SSysTableScanInfo from the ref pool.
typedef struct SSysTableScanCbParam {
  int64_t sysTableScanId;
} SSysTableScanCbParam;

// Per-file ref pool used to decouple the callback lifetime from the operator
// lifetime, following the same pattern as fetchObjRefPool in exchangeoperator.c.
static int32_t      sysTableScanRefPool = -1;
static TdThreadOnce sysTableScanRefPoolOnce = PTHREAD_ONCE_INIT;

static void doDestroySysTableScanInfo(void* param);

static void cleanupSysTableScanRefPool(void) {
  int32_t ref = atomic_val_compare_exchange_32(&sysTableScanRefPool, sysTableScanRefPool, 0);
  taosCloseRef(ref);
}

static void initSysTableScanRefPool(void) {
  sysTableScanRefPool = taosOpenRef(64, doDestroySysTableScanInfo);
  (void)atexit(cleanupSysTableScanRefPool);
}

typedef struct {
  const char* name;
  __sys_check chkFunc;
  __sys_filte fltFunc;
} SSTabFltFuncDef;

typedef struct MergeIndex {
  int idx;
  int len;
} MergeIndex;

typedef struct SBlockDistInfo {
  SSDataBlock*    pResBlock;
  STsdbReader*    pHandle;
  SReadHandle     readHandle;
  STableListInfo* pTableListInfo;
  uint64_t        uid;  // table uid
} SBlockDistInfo;

typedef struct {
  int8_t   type;
  tb_uid_t uid;
} STableId;

static int32_t sysChkFilter__Comm(SNode* pNode);
static int32_t sysChkFilter__DBName(SNode* pNode);
static int32_t sysChkFilter__VgroupId(SNode* pNode);
static int32_t sysChkFilter__TableName(SNode* pNode);
static int32_t sysChkFilter__CreateTime(SNode* pNode);
static int32_t sysChkFilter__Ncolumn(SNode* pNode);
static int32_t sysChkFilter__Ttl(SNode* pNode);
static int32_t sysChkFilter__STableName(SNode* pNode);
static int32_t sysChkFilter__Uid(SNode* pNode);
static int32_t sysChkFilter__Type(SNode* pNode);

static FORCE_INLINE bool sysTableMacVisible(const SSysTableScanInfo* pInfo, int32_t tableType, int32_t secLevel,
                                            int32_t dbSecLevel) {
  if (pInfo == NULL || !pInfo->macMode || pInfo->maxSecLevel >= TSDB_MAX_SECURITY_LEVEL) return true;
  int32_t level = (tableType == TSDB_NORMAL_TABLE || tableType == TSDB_VIRTUAL_NORMAL_TABLE) ? dbSecLevel : secLevel;
  return level <= 0 || pInfo->maxSecLevel >= level;
}

static int32_t sysFilte__DbName(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__VgroupId(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__TableName(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__CreateTime(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__Ncolumn(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__Ttl(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__STableName(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__Uid(void* arg, SNode* pNode, SArray* result);
static int32_t sysFilte__Type(void* arg, SNode* pNode, SArray* result);

const SSTabFltFuncDef filterDict[] = {
    {.name = "table_name", .chkFunc = sysChkFilter__TableName, .fltFunc = sysFilte__TableName},
    {.name = "db_name", .chkFunc = sysChkFilter__DBName, .fltFunc = sysFilte__DbName},
    {.name = "create_time", .chkFunc = sysChkFilter__CreateTime, .fltFunc = sysFilte__CreateTime},
    {.name = "columns", .chkFunc = sysChkFilter__Ncolumn, .fltFunc = sysFilte__Ncolumn},
    {.name = "ttl", .chkFunc = sysChkFilter__Ttl, .fltFunc = sysFilte__Ttl},
    {.name = "stable_name", .chkFunc = sysChkFilter__STableName, .fltFunc = sysFilte__STableName},
    {.name = "vgroup_id", .chkFunc = sysChkFilter__VgroupId, .fltFunc = sysFilte__VgroupId},
    {.name = "uid", .chkFunc = sysChkFilter__Uid, .fltFunc = sysFilte__Uid},
    {.name = "type", .chkFunc = sysChkFilter__Type, .fltFunc = sysFilte__Type}};

#define SYSTAB_FILTER_DICT_SIZE (sizeof(filterDict) / sizeof(filterDict[0]))

static int32_t buildDbTableInfoBlock(const SSysTableScanInfo* pInfo, const SSDataBlock* p,
                                     const SSysTableMeta* pSysDbTableMeta, size_t size, const char* dbName,
                                     int64_t* pRows);

static char* SYSTABLE_SPECIAL_COL[] = {"db_name", "vgroup_id"};

static int32_t        buildSysDbTableInfo(const SSysTableScanInfo* pInfo, int32_t capacity);
static SSDataBlock*   buildInfoSchemaTableMetaBlock(char* tableName);
static SSDataBlock*   sysGetScratchBlock(SSysTableScanInfo* pInfo, const char* tableName);
static void           sysReleaseAccumBlock(SSysTableScanInfo* pInfo, SSDataBlock* pBlock);
static void           sysScanLogStats(const SSysTableScanInfo* pInfo, const char* tableName,
                                      SExecTaskInfo* pTaskInfo);
static bool           sysColsMayKeepEntry(const SSysTableScanInfo* pInfo, const SSchemaWrapper* pSchema,
                                          const SExtSchema* pExtSchema);
static bool           sysOwnColsMayKeepEntry(const SSysTableScanInfo* pInfo, const SVChildOwnSchema* pOwn);
static bool           sysTagsMayKeepEntry(const SSysTableScanInfo* pInfo, const SSchemaWrapper* pTagSchema);
static bool           sysOwnTagsMayKeepEntry(const SSysTableScanInfo* pInfo, const SVChildOwnSchema* pOwn);
static bool           sysSchemaSkipEntryFilter(void* arg, tb_uid_t uid, tb_uid_t suid);
static void           destroySysScanOperator(void* param);

// schemaSkipMode values
#define SYS_SCHEMA_SKIP_OFF  0
#define SYS_SCHEMA_SKIP_COLS 1
#define SYS_SCHEMA_SKIP_TAGS 2
static int32_t        loadSysTableCallback(void* param, SDataBuf* pMsg, int32_t code);
static __optSysFilter optSysGetFilterFunc(int32_t ctype, bool* reverse, bool* equal);
static int            tableUidCompare(const void* a, const void* b);

// A child table whose super table cannot be read: true when that is explained by a batch meta txn rather than a real
// inconsistency. The super table is invisible to this reader (its own txn dropped it) or already gone while its
// children wait for the vacuum (the dropping txn committed, any reader). The child goes with it, so a scan skips the
// child instead of failing; with no txn involved a missing super table stays an error.
static bool sysParentGoneByTxn(const SSysTableScanInfo* pInfo, SStorageAPI* pAPI, int32_t code) {
  if (code != TSDB_CODE_PAR_TABLE_NOT_EXIST && code != TSDB_CODE_TDB_TABLE_NOT_EXIST) return false;
  return pInfo->readHandle.txnId != 0 ||
         (pAPI->metaFn.hasPendingTxnEntries && pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode));
}

// Batch meta txn: replace a super table's column schema / typeMods by the txn's version when the plan carries one.
static void sysTxnOverrideStbCols(const SSysTableScanInfo* pInfo, int64_t suid, SSchemaWrapper** ppRow,
                                  SExtSchema** ppExt) {
  if (pInfo->pTxnStb == NULL) return;
  STxnStbSchema* pStb = taosHashGet(pInfo->pTxnStb, &suid, sizeof(int64_t));
  if (pStb == NULL) return;
  *ppRow = &pStb->schemaRow;
  *ppExt = pStb->pExtSchemas;
}

// Same for the tag schema. Tag values are still read by colId from the child's own entry, which ALTER keeps.
static const SSchemaWrapper* sysTxnStbTagSchema(const SSysTableScanInfo* pInfo, const SMetaEntry* pStbEntry) {
  if (pInfo->pTxnStb != NULL) {
    STxnStbSchema* pStb = taosHashGet(pInfo->pTxnStb, &pStbEntry->uid, sizeof(int64_t));
    if (pStb != NULL) return &pStb->schemaTag;
  }
  return &pStbEntry->stbEntry.schemaTag;
}

// A virtual child's column bindings are positional: pColRef[i] belongs to column i of the super table schema the
// vnode holds. When the plan overrides that schema (txn ALTER STB changed the column list) the positions shift, so
// re-align the bindings by colId onto the overridden schema: a surviving column keeps its binding, a column added
// in the txn is unbound, a dropped one disappears. Result lives in pInfo's scratch until the next call.
static int32_t sysTxnAlignColRef(SSysTableScanInfo* pInfo, int64_t suid, const SSchemaWrapper* pRow,
                                 SColRefWrapper** ppRef) {
  if (pInfo->pTxnStb == NULL || *ppRef == NULL || taosHashGet(pInfo->pTxnStb, &suid, sizeof(int64_t)) == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  const SColRefWrapper* pSrc = *ppRef;
  int32_t               n = pRow->nCols;
  if (n > pInfo->txnColRefCap) {
    SColRef* pBuf = taosMemoryRealloc(pInfo->pTxnColRefBuf, (size_t)n * sizeof(SColRef));
    if (pBuf == NULL) return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    pInfo->pTxnColRefBuf = pBuf;
    pInfo->txnColRefCap = n;
  }
  memset(pInfo->pTxnColRefBuf, 0, (size_t)n * sizeof(SColRef));
  for (int32_t i = 0; i < n; ++i) {
    pInfo->pTxnColRefBuf[i].id = pRow->pSchema[i].colId;
    for (int32_t j = 0; pSrc->pColRef != NULL && j < pSrc->nCols; ++j) {
      if (pSrc->pColRef[j].id == pRow->pSchema[i].colId) {
        pInfo->pTxnColRefBuf[i] = pSrc->pColRef[j];  // shallow: the strings it points to are owned by pSrc
        break;
      }
    }
  }
  pInfo->txnColRef = *pSrc;
  pInfo->txnColRef.nCols = n;
  pInfo->txnColRef.pColRef = pInfo->pTxnColRefBuf;
  *ppRef = &pInfo->txnColRef;
  return TSDB_CODE_SUCCESS;
}

// Batch meta txn: column count of a super table as the txn sees it (ins_tables.columns of its child tables).
static int32_t sysTxnStbNumOfCols(const SSysTableScanInfo* pInfo, const SMetaEntry* pStb) {
  const SSchemaWrapper* pRow = &pStb->stbEntry.schemaRow;
  if (pInfo->pTxnStb != NULL) {
    STxnStbSchema* pTxn = taosHashGet(pInfo->pTxnStb, &pStb->uid, sizeof(int64_t));
    if (pTxn != NULL) pRow = &pTxn->schemaRow;
  }
  // the hidden RECORD_RECV_TIME column is internal and always last: report the user column count only
  int32_t n = pRow->nCols;
  if (pRow->pSchema != NULL && HAS_RECV_TIME_COL(pRow->pSchema, n)) n--;
  return n;
}

#define SYS_BRIEF_BASE       0x1
#define SYS_BRIEF_ROW_SCHEMA 0x2
#define SYS_BRIEF_TAG_SCHEMA 0x4
#define SYS_BRIEF_MAX        8192

// Max table_name EQ/IN literals resolved under one meta read lock. Longer
// lists are served by repeated batches (the scan never falls back to a full
// cursor scan just because the list is long).
#define SYS_TABLE_NAME_POINT_LOOKUP_MAX 64

typedef struct SSysStbBrief {
  tb_uid_t        suid;
  char            name[TSDB_TABLE_NAME_LEN];
  int8_t          flags;
  int8_t          securityLevel;
  int64_t         ownerId;
  int32_t         nCols;
  SSchemaWrapper* pRowSchema;
  SExtSchema*     pExtSchemas;
  SSchemaWrapper* pTagSchema;
} SSysStbBrief;

static void sysStbBriefFreeHash(void* p) {
  if (p == NULL || *(SSysStbBrief**)p == NULL) return;
  SSysStbBrief* b = *(SSysStbBrief**)p;
  if (b->pRowSchema != NULL) tDeleteSchemaWrapper(b->pRowSchema);
  taosMemoryFreeClear(b->pExtSchemas);
  if (b->pTagSchema != NULL) tDeleteSchemaWrapper(b->pTagSchema);
  taosMemoryFree(b);
}

static int32_t sysStbBriefFill(SSysTableScanInfo* pInfo, uint32_t need, const SMetaEntry* pStb,
                               SSysStbBrief** ppBrief) {
  SSysStbBrief* b = taosMemoryCalloc(1, sizeof(SSysStbBrief));
  if (b == NULL) return terrno;
  b->suid = pStb->uid;
  tstrncpy(b->name, pStb->name, sizeof(b->name));
  b->flags = pStb->flags;
  b->securityLevel = pStb->stbEntry.securityLevel;
  b->ownerId = pStb->stbEntry.ownerId;
  b->nCols = sysTxnStbNumOfCols(pInfo, pStb);

  if ((need & SYS_BRIEF_ROW_SCHEMA) != 0) {
    SSchemaWrapper* pRow = (SSchemaWrapper*)&pStb->stbEntry.schemaRow;
    SExtSchema*     pExt = pStb->pExtSchemas;
    sysTxnOverrideStbCols(pInfo, pStb->uid, &pRow, &pExt);
    b->pRowSchema = tCloneSSchemaWrapper(pRow);
    if (pRow->pSchema != NULL && b->pRowSchema == NULL) {
      taosMemoryFree(b);
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    if (pExt != NULL && pRow->nCols > 0) {
      b->pExtSchemas = taosMemoryMalloc((size_t)pRow->nCols * sizeof(SExtSchema));
      if (b->pExtSchemas == NULL) {
        if (b->pRowSchema != NULL) tDeleteSchemaWrapper(b->pRowSchema);
        taosMemoryFree(b);
        return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      }
      memcpy(b->pExtSchemas, pExt, (size_t)pRow->nCols * sizeof(SExtSchema));
    }
  }

  if ((need & SYS_BRIEF_TAG_SCHEMA) != 0) {
    const SSchemaWrapper* pTag = sysTxnStbTagSchema(pInfo, pStb);
    if (pTag->pSchema == NULL) {
      // A tag-less schema (possible for an in-txn ALTER STABLE) must still
      // yield a non-NULL wrapper: callers dereference nCols directly.
      b->pTagSchema = taosMemoryCalloc(1, sizeof(SSchemaWrapper));
      if (b->pTagSchema == NULL) {
        if (b->pRowSchema != NULL) tDeleteSchemaWrapper(b->pRowSchema);
        taosMemoryFreeClear(b->pExtSchemas);
        taosMemoryFree(b);
        return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      }
    } else {
      b->pTagSchema = tCloneSSchemaWrapper(pTag);
    }
    if (pTag->pSchema != NULL && b->pTagSchema == NULL) {
      if (b->pRowSchema != NULL) tDeleteSchemaWrapper(b->pRowSchema);
      taosMemoryFreeClear(b->pExtSchemas);
      taosMemoryFree(b);
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
  }

  *ppBrief = b;
  return TSDB_CODE_SUCCESS;
}

static int32_t sysStbBriefEnsureHash(SSysTableScanInfo* pInfo) {
  if (pInfo->pStbBrief != NULL) return TSDB_CODE_SUCCESS;
  pInfo->pStbBrief = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (pInfo->pStbBrief == NULL) return terrno;
  taosHashSetFreeFp(pInfo->pStbBrief, sysStbBriefFreeHash);
  return TSDB_CODE_SUCCESS;
}

// Insert an already-filled brief into the per-scan summary cache. Takes ownership
// of b on every path: on success the cache owns it, on failure it is freed.
static int32_t sysStbBriefInsert(SSysTableScanInfo* pInfo, SSysStbBrief* b) {
  int32_t code = sysStbBriefEnsureHash(pInfo);
  if (code != TSDB_CODE_SUCCESS) {
    sysStbBriefFreeHash(&b);
    return code;
  }

  if (taosHashGetSize(pInfo->pStbBrief) >= SYS_BRIEF_MAX) {
    taosHashCleanup(pInfo->pStbBrief);
    pInfo->pStbBrief = NULL;
    code = sysStbBriefEnsureHash(pInfo);
    if (code != TSDB_CODE_SUCCESS) {
      sysStbBriefFreeHash(&b);
      return code;
    }
  }

  code = taosHashPut(pInfo->pStbBrief, &b->suid, sizeof(tb_uid_t), &b, POINTER_BYTES);
  if (code == TSDB_CODE_DUP_KEY) {
    // A concurrent or earlier fill already installed the entry: keep that one.
    sysStbBriefFreeHash(&b);
    return TSDB_CODE_SUCCESS;
  }
  if (code != TSDB_CODE_SUCCESS) {
    sysStbBriefFreeHash(&b);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

// Cache a super table summary from an entry the caller has already decoded and
// holds, avoiding the re-read a sysStbBriefGet miss would pay.
static int32_t sysStbBriefSeed(SSysTableScanInfo* pInfo, uint32_t need, const SMetaEntry* pStb) {
  SSysStbBrief* b = NULL;
  int32_t       code = sysStbBriefFill(pInfo, need, pStb, &b);
  if (code != TSDB_CODE_SUCCESS) return code;
  return sysStbBriefInsert(pInfo, b);
}

static int32_t sysStbBriefGet(SSysTableScanInfo* pInfo, SStorageAPI* pAPI, tb_uid_t suid, uint32_t need,
                              int32_t lockMode, const SSysStbBrief** ppBrief) {
  int32_t code = sysStbBriefEnsureHash(pInfo);
  if (code != TSDB_CODE_SUCCESS) return code;

  void* p = taosHashGet(pInfo->pStbBrief, &suid, sizeof(tb_uid_t));
  if (p != NULL) {
    *ppBrief = *(SSysStbBrief**)p;
    return TSDB_CODE_SUCCESS;
  }

  ++pInfo->nStbFetch;
  SMetaReader mr = {0};
  pAPI->metaReaderFn.initReader(&mr, pInfo->readHandle.vnode, lockMode, &pAPI->metaFn, pInfo->readHandle.txnId);
  mr.txnId = pInfo->readHandle.txnId;
  code = pAPI->metaReaderFn.getTableEntryByUid(&mr, suid);
  if (code != TSDB_CODE_SUCCESS) {
    pAPI->metaReaderFn.clearReader(&mr);
    return code;
  }
  SSysStbBrief* b = NULL;
  code = sysStbBriefFill(pInfo, need, &mr.me, &b);
  pAPI->metaReaderFn.clearReader(&mr);
  if (code != TSDB_CODE_SUCCESS) return code;

  code = sysStbBriefInsert(pInfo, b);
  if (code != TSDB_CODE_SUCCESS) return code;

  p = taosHashGet(pInfo->pStbBrief, &suid, sizeof(tb_uid_t));
  *ppBrief = p != NULL ? *(SSysStbBrief**)p : NULL;
  return *ppBrief != NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_INTERNAL_ERROR;
}

static void sysStbBriefClear(SSysTableScanInfo* pInfo) {
  if (pInfo->pStbBrief != NULL) {
    taosHashCleanup(pInfo->pStbBrief);
    pInfo->pStbBrief = NULL;
  }
}

static int32_t sysTableUserTagsFillOneTableTags(const SSysTableScanInfo* pInfo, const SSysStbBrief* pBrief,
                                                SMetaReader* smrChildTable, const char* dbname, const char* tableName,
                                                int32_t* pNumOfRows, const SSDataBlock* dataBlock,
                                                uint64_t reqId, SExecTaskInfo* pTaskInfo);

static int32_t sysTableUserColsFillOneTableCols(const SSysTableScanInfo* pInfo, const char* dbname, int32_t* pNumOfRows,
                                                const SSDataBlock* dataBlock, char* tName, SSchemaWrapper* schemaRow,
                                                SExtSchema* extSchemaRow, char* tableType, SColRefWrapper* colRef,
                                                const SVChildOwnSchema* pOwn, const SVtableReferenceExt* pReferenceExt);

static int32_t sysTableUserColsFillOneVirtualTableCols(const SSysTableScanInfo* pInfo, const char* dbname,
                                                       int32_t* pNumOfRows, const SSDataBlock* dataBlock, char* tName,
                                                       char* stName, SSchemaWrapper* schemaRow, char* tableType,
                                                       SColRefWrapper* colRef, const SVChildOwnSchema* pOwn,
                                                       tb_uid_t uid, int32_t vgId);

static int32_t sysTableUserColsFillOneVirtualTableCol(const char* dbname, int32_t* pNumOfRows,
                                                      const SSDataBlock* dataBlock, char* tName, char* stName,
                                                      SSchemaWrapper* schemaRow, SColRefWrapper* colRef, tb_uid_t uid,
                                                      int32_t vgId, int32_t colIdx);
static int32_t sysTableScanApplyVtbRefReqParam(SOperatorInfo* pOperator);
static SSDataBlock* sysTableScanUserVcColsByReqs(SOperatorInfo* pOperator);

// ---------------------------------------------------------------------------
// ins_virtual_tables_referencing err_msg enrichment: failure context carried
// through the whole ref-resolution chain so the row can name the failing
// db/table/column and the full hop chain instead of a bare strerror text.
// ---------------------------------------------------------------------------
typedef struct SVtbRefFailure {
  int32_t errCode;      // same value as the err_code column; never changed by this enhancement
  char    failDb[TSDB_DB_NAME_LEN];
  char    failTb[TSDB_TABLE_NAME_LEN];
  char    failCol[TSDB_COL_NAME_LEN];
  char    chain[TSDB_SHOW_VALIDATE_VIRTUAL_TABLE_ERROR];  // hop chain; valid string is chain+chainOff
  int32_t chainLen;     // bytes in use starting at chainOff
  int32_t chainOff;     // 0 until tail-preserving truncation shifts the window
  bool    useGenericMsg;  // keep the stock strerror text (e.g. no-RPC-channel path)
  char    extDetail[TSDB_EXT_ERR_MSG_LEN];  // remote-side detail of the external source error
} SVtbRefFailure;

static void vtbRefFailSet(SVtbRefFailure* pFail, int32_t errCode, const char* db, const char* tb, const char* col) {
  if (pFail == NULL) {
    return;
  }
  pFail->errCode = errCode;
  if (db != NULL) {
    tstrncpy(pFail->failDb, db, sizeof(pFail->failDb));
  }
  if (tb != NULL) {
    tstrncpy(pFail->failTb, tb, sizeof(pFail->failTb));
  }
  if (col != NULL) {
    tstrncpy(pFail->failCol, col, sizeof(pFail->failCol));
  }
}

// Append one hop ("db.tb.col", prefixed with " -> " unless it is the seed) to
// the chain. On overflow the OLDEST hops are dropped and "..." is prefixed so
// the hops closest to the failure survive; the failure sentence itself is
// formatted separately and is therefore never truncated.
static void vtbRefChainAppendHop(SVtbRefFailure* pFail, const char* db, const char* tb, const char* col) {
  if (pFail == NULL || db == NULL || tb == NULL || col == NULL) {
    return;
  }
  char    hop[TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 8] = {0};
  int32_t n = snprintf(hop, sizeof(hop), "%s%s.%s.%s", (pFail->chainLen == 0) ? "" : " -> ", db, tb, col);
  if (n <= 0) {
    return;
  }
  if (n >= (int32_t)sizeof(hop)) {
    n = (int32_t)sizeof(hop) - 1;  // name lengths are bounded, defensive only
  }

  // reserve the last byte for the terminating NUL written after each append;
  // the truncation branch's avail = cap - 3 - n inherits the same reservation
  int32_t cap = (int32_t)sizeof(pFail->chain) - 1;
  if (pFail->chainOff + pFail->chainLen + n <= cap) {
    memcpy(pFail->chain + pFail->chainOff + pFail->chainLen, hop, n);
    pFail->chainLen += n;
    // keep the logical tail NUL-terminated: later consumers treat chain as a C string
    pFail->chain[pFail->chainOff + pFail->chainLen] = '\0';
    return;
  }

  int32_t avail = cap - 3 - n;  // bytes we may keep after reserving "..." + the new hop
  if (avail < 0) {
    return;  // cannot happen with bounded names; guard anyway
  }
  int32_t keep = (pFail->chainLen < avail) ? pFail->chainLen : avail;
  const char* src = pFail->chain + pFail->chainOff + pFail->chainLen - keep;
  if (keep > 0) {
    // align the kept window forward to a " -> " boundary so it opens at a whole hop;
    // a plain byte-count cut can start mid-name and leave unreadable fragments
    for (const char* q = src; q + 4 < src + keep; ++q) {
      if (memcmp(q, " -> ", 4) == 0 && q + 4 < src + keep) {
        keep -= (int32_t)(q + 4 - src);
        src = q + 4;
        break;
      }
    }
    memmove(pFail->chain + 3, src, keep);
  }
  pFail->chain[0] = '.';
  pFail->chain[1] = '.';
  pFail->chain[2] = '.';
  pFail->chainOff = 3;
  pFail->chainLen = keep;
  memcpy(pFail->chain + pFail->chainOff + pFail->chainLen, hop, n);
  pFail->chainLen += n;
  pFail->chain[pFail->chainOff + pFail->chainLen] = '\0';
}

static SVtbRefFailure* vtbRefFailClone(const SVtbRefFailure* pFail) {
  SVtbRefFailure* pClone = taosMemoryMalloc(sizeof(SVtbRefFailure));
  if (pClone != NULL) {
    memcpy(pClone, pFail, sizeof(SVtbRefFailure));
  }
  return pClone;
}

// Destroy the parallel failure array (NULL entries for successful refs).
static void vtbRefFailuresDestroy(SArray* pFailures) {
  if (pFailures == NULL) {
    return;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pFailures); ++i) {
    SVtbRefFailure** pp = taosArrayGet(pFailures, i);
    if (pp != NULL && *pp != NULL) {
      taosMemoryFree(*pp);
    }
  }
  taosArrayDestroy(pFailures);
}

// Push one (errCode, failure) pair; pFail points at the caller's stack slot and
// is heap-cloned only when the ref actually failed. On OOM after the errCode
// push the arrays go out of alignment, but that is a fatal error which aborts
// the whole fill (both arrays are then destroyed without being read).
static int32_t vtbRefPushValidateResult(SArray* pResult, SArray* pFailures, int32_t errCode, SVtbRefFailure* pFail) {
  if (NULL == taosArrayPush(pResult, &errCode)) {
    return terrno;
  }
  SVtbRefFailure* pClone = NULL;
  if (pFail != NULL && pFail->errCode != TSDB_CODE_SUCCESS) {
    pClone = vtbRefFailClone(pFail);
    if (pClone == NULL) {
      return terrno;
    }
  }
  if (NULL == taosArrayPush(pFailures, &pClone)) {
    taosMemoryFree(pClone);
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

// Format the enriched err_msg. buf receives the plain text, errMsg receives the
// VARSTR-encoded value ready for colDataSetVal.
static int32_t buildVtbRefErrMsg(const SVtbRefFailure* pFail, char* errMsg, int32_t cap) {
  if (errMsg == NULL || cap <= VARSTR_HEADER_SIZE) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pFail == NULL || pFail->errCode == TSDB_CODE_SUCCESS) {
    STR_TO_VARSTR(errMsg, "");
    return TSDB_CODE_SUCCESS;
  }

  char    buf[TSDB_SHOW_VALIDATE_VIRTUAL_TABLE_ERROR] = {0};
  int32_t n = 0;
  if (pFail->useGenericMsg) {
    n = snprintf(buf, sizeof(buf), "%s", tstrerror(pFail->errCode));
  } else {
    switch (pFail->errCode) {
      case TSDB_CODE_MND_DB_NOT_EXIST:
        if (pFail->failTb[0] == 0) {
          n = snprintf(buf, sizeof(buf), "source database \"%s\" does not exist", pFail->failDb);
        }
        break;
      case TSDB_CODE_PAR_TABLE_NOT_EXIST:
        if (pFail->failTb[0] != 0) {
          n = snprintf(buf, sizeof(buf), "source table \"%s.%s\" does not exist", pFail->failDb, pFail->failTb);
        }
        break;
      case TSDB_CODE_PAR_INVALID_REF_COLUMN:
        if (pFail->failCol[0] != 0) {
          n = snprintf(buf, sizeof(buf), "source column \"%s.%s.%s\" not found", pFail->failDb, pFail->failTb,
                       pFail->failCol);
        }
        break;
      case TSDB_CODE_VTABLE_INVALID_REF_COLUMN:
        // only the cycle sites map to this code inside the resolve chain
        n = snprintf(buf, sizeof(buf), "circular reference detected");
        break;
      case TSDB_CODE_VTABLE_REF_DEPTH_EXCEEDED:
        n = snprintf(buf, sizeof(buf), "reference depth exceeds limit %d", TSDB_MAX_VTABLE_REF_DEPTH);
        break;
      default:
        break;
    }
  }
  if (n <= 0) {
    // fallback: stock strerror text plus the failure point when known
    if (pFail->failCol[0] != 0) {
      n = snprintf(buf, sizeof(buf), "%s on \"%s.%s.%s\"", tstrerror(pFail->errCode), pFail->failDb, pFail->failTb,
                   pFail->failCol);
    } else if (pFail->failTb[0] != 0) {
      n = snprintf(buf, sizeof(buf), "%s on \"%s.%s\"", tstrerror(pFail->errCode), pFail->failDb, pFail->failTb);
    } else if (pFail->failDb[0] != 0) {
      n = snprintf(buf, sizeof(buf), "%s on \"%s\"", tstrerror(pFail->errCode), pFail->failDb);
    } else {
      n = snprintf(buf, sizeof(buf), "%s", tstrerror(pFail->errCode));
    }
  }
  if (pFail->chainLen > 0 && n < (int32_t)sizeof(buf)) {
    // The "..." marker and the hop window are contiguous at chain[0] once
    // append-time truncation has kicked in, so print from chain[0].
    int32_t len = pFail->chainOff + pFail->chainLen;
    int32_t room = (int32_t)sizeof(buf) - n - (int32_t)strlen(" (chain: ") - 2;  // ')' + '\0'
    if (len <= room) {
      n += snprintf(buf + n, sizeof(buf) - n, " (chain: %.*s)", len, pFail->chain);
    } else if (room > 3) {
      // The failure sentence leaves less room than the chain: drop whole OLDEST
      // hops (a bare snprintf cut would eat the newest hops, i.e. the ones
      // closest to the failure) and mark the cut with "...".
      const char* end = pFail->chain + len;
      const char* p = pFail->chain + pFail->chainOff;
      while (p < end && 3 + (int32_t)(end - p) > room) {
        const char* sep = strstr(p, " -> ");
        if (sep == NULL || sep + 4 >= end) {
          p = end;  // a single hop does not fit; fall back to a bounded cut
          break;
        }
        p = sep + 4;
      }
      if (p < end) {
        n += snprintf(buf + n, sizeof(buf) - n, " (chain: ...%.*s)", (int32_t)(end - p), p);
      } else {
        // not even a single hop fits: keep the TAIL (the hops closest to the
        // failure), not the head, and mark the cut with "...". The 3 bytes of
        // "..." must come out of the same room budget, otherwise snprintf
        // re-truncates the tail and eats the newest hop characters and the
        // closing ')'.
        int32_t tailLen = room - 3;
        const char* tail = pFail->chain + len - tailLen;
        n += snprintf(buf + n, sizeof(buf) - n, " (chain: ...%.*s)", tailLen, tail);
      }
    }
  }
  if (pFail->extDetail[0] != '\0' && n < (int32_t)sizeof(buf) - 1) {
    // Remote-side detail of the external source error, captured while the
    // connector opened the source / fetched the schema.
    n += snprintf(buf + n, sizeof(buf) - n, " %s", pFail->extDetail);
  }
  if (n >= (int32_t)sizeof(buf)) {
    buf[sizeof(buf) - 1] = 0;  // snprintf already bounded; keep paranoia local
  }
  STR_TO_VARSTR(errMsg, buf);
  return TSDB_CODE_SUCCESS;
}

// Copy a VARSTR field (pRef->vDbName etc.) into a plain NUL-terminated buffer.
static void vtbRefVarStrToPlain(char* dst, int32_t dstCap, const char* varStr) {
  if (dst == NULL || dstCap <= 0 || varStr == NULL) {
    return;
  }
  int32_t len = varDataLen(varStr);
  if (len > dstCap - 1) {
    len = dstCap - 1;
  }
  if (len > 0) {
    memcpy(dst, varDataVal(varStr), len);
  }
  dst[len] = 0;
}


// static int32_t sysTableFillOneVirtualTableRef(const SSysTableScanInfo* pInfo, const char* dbname, int32_t*
// pNumOfRows,
//                                               const SSDataBlock* dataBlock, char* tName, char* stName,
//                                               SSchemaWrapper* schemaRow, char* tableType, SColRefWrapper* colRef,
//                                               tb_uid_t uid, int32_t vgId);

static int32_t sysTableFillOneVirtualTableRefImpl(const SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo,
                                                  const char* dbname, int32_t* pNumOfRows, const SSDataBlock* dataBlock,
                                                  SSchemaWrapper* schemaRow, SSchemaWrapper* schemaTag,
                                                  SColRefWrapper* pRefCol, SVirtualTableRefInfo* pRef);

static int32_t sysTableFillVirtualRefWithOwned(const SSysTableScanInfo *pInfo, SExecTaskInfo *pTaskInfo,
    const char *dbname, int32_t *pNumOfRows, const SSDataBlock *dataBlock, SSchemaWrapper *schemaRow,
    SSchemaWrapper *schemaTag, SColRefWrapper *pColRef, SVirtualTableRefInfo *pRef);

static int32_t vtbRefCopyColRefs(const SColRef *pSrc, int32_t numOfRefs, SColRef **ppDst);

// Non-jumping variant for callers that hold a stack-local meta reader: the
// caller must release the reader before propagating a failure.
static int32_t relocateAndFilterSysTagsScanResultRet(SSysTableScanInfo* pInfo, int32_t numOfRows,
                                                     SSDataBlock* dataBlock, SFilterInfo* pFilterInfo);
static void relocateAndFilterSysTagsScanResult(SSysTableScanInfo* pInfo, int32_t numOfRows, SSDataBlock* dataBlock,
                                               SFilterInfo* pFilterInfo, SExecTaskInfo* pTaskInfo);

static int32_t vtbRefCopyColRefWrapper(const SColRefWrapper* pSrc, SColRefWrapper* pDst);
static void    vtbRefFreeColRefWrapper(SColRefWrapper* pColRef);

static int32_t vnodeEstimateRawDataSize(SOperatorInfo* pOperator, SDbSizeStatisInfo* pStatisInfo);

static int32_t vtbRefResolveSrcColumnChain(const SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo, const char* refDbName,
                                           const char* refTableName, const char* refColName, SHashObj* pDbVgInfoCache,
                                           SHashObj* pTableCache, int32_t localVgId, SHashObj* pSeenRefs,
                                           int32_t depth, SVtbRefFailure* pFail);

// Returns 0 for a matching vnode, -1 when this filter cannot be used, -2 for
// a non-matching vnode, or a TSDB error code for a real failure.
int32_t sysFilte__DbName(void* arg, SNode* pNode, SArray* result) {
  SSTabFltArg* pArg = arg;
  void*        pVnode = pArg->pVnode;

  const char* db = NULL;
  pArg->pAPI->metaFn.getBasicInfo(pVnode, &db, NULL, NULL);
  if (db == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  SName   sn = {0};
  char    dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  int32_t code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    return code;
  }

  code = tNameGetDbName(&sn, varDataVal(dbname));
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    return code;
  }
  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;

  bool           reverse = false;
  bool           equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;

  int ret = func(dbname, pVal->datum.p, TSDB_DATA_TYPE_VARCHAR);
  if (ret == 0) return 0;

  return -2;
}

int32_t sysFilte__VgroupId(void* arg, SNode* pNode, SArray* result) {
  SSTabFltArg* pArg = arg;
  void*        pVnode = ((SSTabFltArg*)arg)->pVnode;

  int64_t vgId = 0;
  pArg->pAPI->metaFn.getBasicInfo(pVnode, NULL, (int32_t*)&vgId, NULL);

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;

  bool           reverse = false;
  bool           equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;

  int ret = func(&vgId, &pVal->datum.i, TSDB_DATA_TYPE_BIGINT);
  if (ret == 0) return 0;

  return -1;
}

// Resolve one table-name literal to the table's uid via the meta name index and
// push it onto result. A name absent from this vnode contributes nothing (other
// vgroups may hold it); a super table contributes nothing either, since
// ins_tables never lists stables (the full scan skips TSDB_SUPER_TABLE entries,
// see metaTbCursorNext). Returns 0 when the uid list stays authoritative, -1
// when the lookup failed and the caller must fall back to the full scan.
static int32_t sysFiltePushUidByTableName(SSTabFltArg* pArg, SValueNode* pVal, SArray* result) {
  // only VARCHAR literals carry the plain table name; anything else (e.g. NCHAR
  // in UCS4) falls back to the full scan
  if (TSDB_DATA_TYPE_VARCHAR != pVal->node.resType.type || pVal->isNull) {
    return -1;
  }
  char* pValue = nodesGetValueFromNode(pVal);
  if (NULL == pValue) {
    return -1;
  }

  char tbName[TSDB_TABLE_NAME_LEN] = {0};
  tstrncpy(tbName, varDataVal(pValue), TSDB_TABLE_NAME_LEN);

  // table placement is by name hash: a name outside this vnode's
  // [hashBegin, hashEnd] range cannot live here, so skip the meta name-index
  // lookup entirely (another vgroup may own it)
  if (pArg->pAPI->metaFn.tbNameInHashRange != NULL &&
      !pArg->pAPI->metaFn.tbNameInHashRange(pArg->pVnode, tbName)) {
    return 0;
  }

  SMetaReader mr = {0};
  pArg->pAPI->metaReaderFn.initReader(&mr, pArg->pVnode, META_READER_LOCK, &pArg->pAPI->metaFn, pArg->txnId);
  int32_t code = pArg->pAPI->metaReaderFn.getTableEntryByName(&mr, tbName);
  if (code != TSDB_CODE_SUCCESS) {
    pArg->pAPI->metaReaderFn.clearReader(&mr);
    return (TSDB_CODE_PAR_TABLE_NOT_EXIST == code || TSDB_CODE_TDB_TABLE_NOT_EXIST == code) ? 0 : -1;
  }
  uint64_t uid  = mr.me.uid;
  int8_t   type = mr.me.type;
  pArg->pAPI->metaReaderFn.clearReader(&mr);

  if (TSDB_SUPER_TABLE == type) {
    return 0;
  }
  if (NULL == taosArrayPush(result, &uid)) {
    return -1;
  }
  return 0;
}

int32_t sysFilte__TableName(void* arg, SNode* pNode, SArray* result) {
  SSTabFltArg*   pArg = arg;
  SOperatorNode* pOper = (SOperatorNode*)pNode;

  if (OP_TYPE_EQUAL == pOper->opType) {
    return sysFiltePushUidByTableName(pArg, (SValueNode*)pOper->pRight, result);
  }

  if (OP_TYPE_IN == pOper->opType) {
    SNode* pItem = NULL;
    FOREACH(pItem, ((SNodeListNode*)pOper->pRight)->pNodeList) {
      int32_t ret = sysFiltePushUidByTableName(pArg, (SValueNode*)pItem, result);
      if (ret != 0) {
        return ret;
      }
    }
    // duplicate literals resolve to the same uid; drop the duplicates so the uid
    // path emits one row per table, same as the full scan
    if (taosArrayGetSize(result) > 1) {
      taosArraySort(result, tableUidCompare);
      taosArrayRemoveDuplicate(result, tableUidCompare, NULL);
    }
    return 0;
  }

  return -1;
}

int32_t sysFilte__CreateTime(void* arg, SNode* pNode, SArray* result) {
  SSTabFltArg* pArg = arg;
  SStorageAPI* pAPI = pArg->pAPI;

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;

  bool           reverse = false, equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;

  SMetaFltParam param = {.suid = 0,
                         .cid = 0,
                         .type = TSDB_DATA_TYPE_BIGINT,
                         .val = &pVal->datum.i,
                         .reverse = reverse,
                         .equal = equal,
                         .filterFunc = func};

  int32_t ret = pAPI->metaFilter.metaFilterCreateTime(pArg->pVnode, &param, result);
  return ret;
}

int32_t sysFilte__Ncolumn(void* arg, SNode* pNode, SArray* result) {
  void* pMeta = ((SSTabFltArg*)arg)->pMeta;

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  bool           reverse = false;
  bool           equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;
  return -1;
}

int32_t sysFilte__Ttl(void* arg, SNode* pNode, SArray* result) {
  void* pMeta = ((SSTabFltArg*)arg)->pMeta;

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  bool           reverse = false;
  bool           equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;
  return -1;
}

int32_t sysFilte__STableName(void* arg, SNode* pNode, SArray* result) {
  void* pMeta = ((SSTabFltArg*)arg)->pMeta;

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  bool           reverse = false;
  bool           equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;
  return -1;
}

int32_t sysFilte__Uid(void* arg, SNode* pNode, SArray* result) {
  void* pMeta = ((SSTabFltArg*)arg)->pMeta;

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  bool           reverse = false;
  bool           equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;
  return -1;
}

int32_t sysFilte__Type(void* arg, SNode* pNode, SArray* result) {
  void* pMeta = ((SSTabFltArg*)arg)->pMeta;

  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  bool           reverse = false;
  bool           equal = false;
  __optSysFilter func = optSysGetFilterFunc(pOper->opType, &reverse, &equal);
  if (func == NULL) return -1;
  return -1;
}

int optSysDoCompare(__compar_fn_t func, int8_t comparType, void* a, void* b) {
  int32_t cmp = func(a, b);
  switch (comparType) {
    case OP_TYPE_LOWER_THAN:
      if (cmp < 0) return 0;
      break;
    case OP_TYPE_LOWER_EQUAL: {
      if (cmp <= 0) return 0;
      break;
    }
    case OP_TYPE_GREATER_THAN: {
      if (cmp > 0) return 0;
      break;
    }
    case OP_TYPE_GREATER_EQUAL: {
      if (cmp >= 0) return 0;
      break;
    }
    case OP_TYPE_EQUAL: {
      if (cmp == 0) return 0;
      break;
    }
    default:
      return -1;
  }
  return cmp;
}

static int optSysFilterFuncImpl__LowerThan(void* a, void* b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return optSysDoCompare(func, OP_TYPE_LOWER_THAN, a, b);
}
static int optSysFilterFuncImpl__LowerEqual(void* a, void* b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return optSysDoCompare(func, OP_TYPE_LOWER_EQUAL, a, b);
}
static int optSysFilterFuncImpl__GreaterThan(void* a, void* b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return optSysDoCompare(func, OP_TYPE_GREATER_THAN, a, b);
}
static int optSysFilterFuncImpl__GreaterEqual(void* a, void* b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return optSysDoCompare(func, OP_TYPE_GREATER_EQUAL, a, b);
}
static int optSysFilterFuncImpl__Equal(void* a, void* b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return optSysDoCompare(func, OP_TYPE_EQUAL, a, b);
}

static int optSysFilterFuncImpl__NoEqual(void* a, void* b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return optSysDoCompare(func, OP_TYPE_NOT_EQUAL, a, b);
}

static int32_t optSysTabFilte(void* arg, SNode* cond, SArray* result);
static int32_t optSysTabFilteImpl(void* arg, SNode* cond, SArray* result);
static int32_t optSysCheckOper(SNode* pOpear);
static int32_t optSysMergeRslt(SArray* mRslt, SArray* rslt);

static SSDataBlock* sysTableScanFromMNode(SOperatorInfo* pOperator, SSysTableScanInfo* pInfo, const char* name,
                                          SExecTaskInfo* pTaskInfo);
void                extractTbnameSlotId(SSysTableScanInfo* pInfo, const SScanPhysiNode* pScanNode);

static void sysTableScanFillTbName(SOperatorInfo* pOperator, const SSysTableScanInfo* pInfo, const char* name,
                                   SSDataBlock* pBlock);

__optSysFilter optSysGetFilterFunc(int32_t ctype, bool* reverse, bool* equal) {
  if (ctype == OP_TYPE_LOWER_EQUAL || ctype == OP_TYPE_LOWER_THAN) {
    *reverse = true;
  }
  if (ctype == OP_TYPE_EQUAL) {
    *equal = true;
  }
  if (ctype == OP_TYPE_LOWER_THAN)
    return optSysFilterFuncImpl__LowerThan;
  else if (ctype == OP_TYPE_LOWER_EQUAL)
    return optSysFilterFuncImpl__LowerEqual;
  else if (ctype == OP_TYPE_GREATER_THAN)
    return optSysFilterFuncImpl__GreaterThan;
  else if (ctype == OP_TYPE_GREATER_EQUAL)
    return optSysFilterFuncImpl__GreaterEqual;
  else if (ctype == OP_TYPE_EQUAL)
    return optSysFilterFuncImpl__Equal;
  else if (ctype == OP_TYPE_NOT_EQUAL)
    return optSysFilterFuncImpl__NoEqual;
  return NULL;
}

typedef struct SSysTbnameSlotCtx {
  int32_t slot;
  bool    found;
} SSysTbnameSlotCtx;

static EDealRes sysCondUsesTbnameSlot(SNode* pNode, void* pContext) {
  SSysTbnameSlotCtx* pCtx = (SSysTbnameSlotCtx*)pContext;
  if (nodeType(pNode) == QUERY_NODE_COLUMN) {
    SColumnNode* pCol = (SColumnNode*)pNode;
    if (pCol->slotId == pCtx->slot) {
      pCtx->found = true;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

static const SSysTableMeta* findSysTableMeta(const char* tableName) {
  size_t               size = 0;
  const SSysTableMeta* pMeta = NULL;
  getInfosDbMeta(&pMeta, &size);
  for (int32_t i = 0; i < (int32_t)size; ++i) {
    if (strcmp(pMeta[i].name, tableName) == 0) return &pMeta[i];
  }
  getPerfDbMeta(&pMeta, &size);
  for (int32_t i = 0; i < (int32_t)size; ++i) {
    if (strcmp(pMeta[i].name, tableName) == 0) return &pMeta[i];
  }
  return NULL;
}

static const char* sysTableTypeName(int32_t tableType) {
  switch (tableType) {
    case TSDB_CHILD_TABLE:
      return "CHILD_TABLE";
    case TSDB_NORMAL_TABLE:
      return "NORMAL_TABLE";
    case TSDB_VIRTUAL_CHILD_TABLE:
      return "VIRTUAL_CHILD_TABLE";
    case TSDB_VIRTUAL_NORMAL_TABLE:
      return "VIRTUAL_NORMAL_TABLE";
    case TSDB_SUPER_TABLE:
      return "SUPER_TABLE";
    default:
      return "";
  }
}

static void sysApplySuidFilter(SSysTableScanInfo* pInfo, const SArray* pSuids) {
  if (pInfo->pCur == NULL || pSuids == NULL || taosArrayGetSize(pSuids) != 1) return;
  pInfo->pCur->hasSuidFilter = true;
  pInfo->pCur->suidFilter = *(uint64_t*)taosArrayGet(pSuids, 0);
}

static bool sysUidInList(const SArray* pSuids, uint64_t uid) {
  if (pSuids == NULL) return true;
  for (int32_t i = 0; i < taosArrayGetSize(pSuids); ++i) {
    if (*(uint64_t*)taosArrayGet(pSuids, i) == uid) return true;
  }
  return false;
}

static bool sysScanNeedCol(const SSysTableScanInfo* pInfo, int32_t colId) {
  if (pInfo->colPruningDisabled || colId <= 0) return true;
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->matchInfo.pList); ++i) {
    SColMatchItem* pItem = taosArrayGet(pInfo->matchInfo.pList, i);
    if (pItem->colId == colId) return true;
  }
  return false;
}

static bool sysScanNeedAnyCol(const SSysTableScanInfo* pInfo, int32_t colLo, int32_t colHi) {
  if (pInfo->colPruningDisabled) return true;
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->matchInfo.pList); ++i) {
    SColMatchItem* pItem = taosArrayGet(pInfo->matchInfo.pList, i);
    if (pItem->colId >= colLo && pItem->colId <= colHi) return true;
  }
  return false;
}

static bool sysEntryKeepTables(const SSysTableScanInfo* pInfo, const SMetaEntry* pMe) {
  if (pInfo->condDisabled || pInfo->cond.nUnits == 0) return true;
  const SSysCondColMap* c = &pInfo->condCols;
  char                  name[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(name, pMe->name);
  if (c->table_name > 0 && !sysCondKeep(&pInfo->cond, c->table_name, name)) return false;
  if (c->type > 0) {
    char type[64 + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(type, sysTableTypeName(pMe->type));
    if (!sysCondKeep(&pInfo->cond, c->type, type)) return false;
  }
  if (c->uid > 0 && !sysCondKeep(&pInfo->cond, c->uid, &pMe->uid)) return false;

  // Match row construction exactly: a column the row writes as NULL is discarded by
  // the block filter for every extracted operator.
  int32_t ttl = 0;
  int64_t ctime = 0;
  bool    ttlNull = true;
  bool    ctimeNull = true;
  if (pMe->type == TSDB_CHILD_TABLE) {
    ttl = pMe->ctbEntry.ttlDays;
    ttlNull = false;
    ctime = pMe->ctbEntry.btime;
    ctimeNull = false;
  } else if (pMe->type == TSDB_NORMAL_TABLE) {
    ttl = pMe->ntbEntry.ttlDays;
    ttlNull = false;
    ctime = pMe->ntbEntry.btime;
    ctimeNull = false;
  } else if (pMe->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    ctime = pMe->ntbEntry.btime;
    ctimeNull = false;  // virtual normal ttl is written as NULL
  } else if (pMe->type == TSDB_VIRTUAL_CHILD_TABLE) {
    ctime = pMe->ctbEntry.btime;
    ctimeNull = false;  // virtual child ttl is written as NULL
  }
  // The colIds above exist for every schema; only a column that actually has an
  // extracted unit may discard a row. A virtual table writes ttl as NULL, so
  // testing "c->ttl > 0" alone would drop every virtual row whenever the query
  // has any other filter.
  if (c->ttl > 0 && sysCondHasCol(&pInfo->cond, c->ttl) &&
      (ttlNull || !sysCondKeep(&pInfo->cond, c->ttl, &ttl))) {
    return false;
  }
  if (c->create_time > 0 && sysCondHasCol(&pInfo->cond, c->create_time) &&
      (ctimeNull || !sysCondKeep(&pInfo->cond, c->create_time, &ctime))) {
    return false;
  }
  return true;
}

static bool sysEntryKeepTags(const SSysTableScanInfo* pInfo, const SMetaEntry* pMe) {
  if (pInfo->condDisabled || pInfo->cond.nUnits == 0) return true;
  const SSysCondColMap* c = &pInfo->condCols;
  if (c->table_name > 0) {
    char name[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(name, pMe->name);
    if (!sysCondKeep(&pInfo->cond, c->table_name, name)) return false;
  }
  return true;
}

static bool sysEntryKeepCols(const SSysTableScanInfo* pInfo, const SMetaEntry* pMe) {
  if (pInfo->condDisabled || pInfo->cond.nUnits == 0) return true;
  if (pMe->type == TSDB_SUPER_TABLE) return true;  // prewarm-only entry, no row is built
  const SSysCondColMap* c = &pInfo->condCols;
  if (c->table_name > 0) {
    char name[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(name, pMe->name);
    if (!sysCondKeep(&pInfo->cond, c->table_name, name)) return false;
  }
  if (c->table_type > 0) {
    char type[64 + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(type, sysTableTypeName(pMe->type));
    if (!sysCondKeep(&pInfo->cond, c->table_type, type)) return false;
  }
  return true;
}

// Drop duplicate literals from a table_name EQ/IN name list in place. The meta
// point-lookup path emits one row set per name, so a repeated literal would
// otherwise produce duplicate rows that the block-level filter cannot remove.
// Small lists keep the allocation-free quadratic scan; long lists (served in
// lock batches) use a hash set so the cost stays linear.
static void sysCondNameListDedupe(SArray* names) {
  int32_t n = (int32_t)taosArrayGetSize(names);
  if (n <= 1) return;

  if (n > 256) {
    SHashObj* seen =
        taosHashInit((size_t)n * 2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (seen != NULL) {
      int32_t w = 0;
      for (int32_t i = 0; i < n; ++i) {
        char*   a = *(char**)taosArrayGet(names, i);
        int32_t code = taosHashPut(seen, a, strlen(a), NULL, 0);
        if (code == TSDB_CODE_DUP_KEY) {
          taosMemoryFree(a);
          continue;
        }
        *(char**)taosArrayGet(names, w) = a;
        ++w;
      }
      taosHashCleanup(seen);
      if (w < n) {
        taosArrayRemoveBatch(names, w, n - w, NULL);
      }
      return;
    }
    // Hash allocation failed: fall through to the quadratic form.
  }

  for (int32_t i = 0; i < n; ++i) {
    char* a = *(char**)taosArrayGet(names, i);
    for (int32_t j = i + 1; j < n; ++j) {
      char* b = *(char**)taosArrayGet(names, j);
      if (strcmp(a, b) == 0) {
        taosArrayRemoveP(names, j, sysCondNameFreeDirect);
        --n;
        --j;
      }
    }
  }
}

// Outcome of resolving one table_name point-lookup candidate in ins_columns.
typedef enum {
  SYS_POINT_NAME_FILLED = 0,  // entry resolved; rows were appended to the block
  SYS_POINT_NAME_MISSING,     // no table with this name (a no-row, non-error case)
  SYS_POINT_NAME_SKIPPED,     // entry exists but yields no ins_columns row
} ESysPointNameResult;

// Append the ins_columns rows of ONE table name to dataBlock at *pNumOfRows.
// smrTable is caller-owned and already initialized; reusing it for the
// child -> parent (super table) lookup lets a whole name list be served under a
// single meta read lock. When the block is about to overflow, the accumulated
// rows are relocated+filtered first and *pNeedReturn is set so the caller can
// hand the block back before refilling this name on the next call.
static int32_t sysTableUserColsFillRowsForName(SOperatorInfo* pOperator, SSysTableScanInfo* pInfo, SStorageAPI* pAPI,
                                               SMetaReader* smrTable, const char* dbname, const char* rawName,
                                               SSDataBlock* dataBlock, int32_t* pNumOfRows,
                                               ESysPointNameResult* pResult, bool* pNeedReturn) {
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  char           tableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(tableName, rawName);
  *pResult = SYS_POINT_NAME_SKIPPED;

  int32_t code = pAPI->metaReaderFn.getTableEntryByName(smrTable, rawName);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      *pResult = SYS_POINT_NAME_MISSING;
      return TSDB_CODE_SUCCESS;
    }
    return code;
  }

  if (smrTable->me.type == TSDB_SUPER_TABLE) {
    // A super table yields no ins_columns rows; leave the reader reusable.
    return TSDB_CODE_SUCCESS;
  }

  // A child entry only carries its parent suid: resolve the parent through the
  // per-scan summary cache instead of re-reading it for every name.
  const SSysStbBrief* pBrief = NULL;
  if (smrTable->me.type == TSDB_CHILD_TABLE || smrTable->me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    code = sysStbBriefGet(pInfo, pAPI, smrTable->me.ctbEntry.suid, SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA,
                          META_READER_NOLOCK, &pBrief);
    if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
      bool pending = pAPI->metaFn.hasPendingTxnEntries != NULL &&
                     pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode);
      if (pBrief == NULL && (pending || code == TSDB_CODE_PAR_TABLE_NOT_EXIST ||
                             code == TSDB_CODE_TDB_TABLE_NOT_EXIST)) {
        code = TSDB_CODE_SUCCESS;
        *pResult = SYS_POINT_NAME_MISSING;
        return TSDB_CODE_SUCCESS;  // parent vanished: no rows for this name
      }
      if (code == TSDB_CODE_SUCCESS) {
        code = TSDB_CODE_INTERNAL_ERROR;
      }
      return code;
    }
  }

  char                    typeName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  SSchemaWrapper*         schemaRow = NULL;
  SExtSchema*             extSchemaRow = smrTable->me.pExtSchemas;
  SColRefWrapper*         colRef = NULL;
  const SVChildOwnSchema* pOwn = NULL;

  if (smrTable->me.type == TSDB_CHILD_TABLE) {
    schemaRow = pBrief->pRowSchema;
    extSchemaRow = pBrief->pExtSchemas;
    STR_TO_VARSTR(typeName, "CHILD_TABLE");
  } else if (smrTable->me.type == TSDB_NORMAL_TABLE) {
    schemaRow = &smrTable->me.ntbEntry.schemaRow;
    STR_TO_VARSTR(typeName, "NORMAL_TABLE");
  } else if (smrTable->me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    schemaRow = &smrTable->me.ntbEntry.schemaRow;
    colRef = &smrTable->me.colRef;
    STR_TO_VARSTR(typeName, "VIRTUAL_NORMAL_TABLE");
  } else if (smrTable->me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    schemaRow = pBrief->pRowSchema;
    extSchemaRow = pBrief->pExtSchemas;
    colRef = &smrTable->me.colRef;
    code = sysTxnAlignColRef(pInfo, smrTable->me.ctbEntry.suid, schemaRow, &colRef);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pOwn = &smrTable->me.own;
    STR_TO_VARSTR(typeName, "VIRTUAL_CHILD_TABLE");
  }

  if (schemaRow == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t nOwnCols = (pOwn != NULL) ? pOwn->nOwnCols : 0;
  if (*pNumOfRows > 0 && *pNumOfRows + schemaRow->nCols + nOwnCols > pOperator->resultInfo.capacity) {
    // Do not longjmp out of this call: the caller still holds a stack-local
    // LOCK reader, which would leak the meta read lock forever on failure.
    code = relocateAndFilterSysTagsScanResultRet(pInfo, *pNumOfRows, dataBlock, pOperator->exprSupp.pFilterInfo);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    *pNumOfRows = 0;
    if (pInfo->pRes->info.rows > 0) {
      // Fill this name on the next call; hand the built block back now.
      *pNeedReturn = true;
      return TSDB_CODE_SUCCESS;
    }
  }

  code = blockDataEnsureCapacity(dataBlock, *pNumOfRows + schemaRow->nCols + nOwnCols);
  if (code == TSDB_CODE_SUCCESS) {
    code = sysTableUserColsFillOneTableCols(pInfo, dbname, pNumOfRows, dataBlock, tableName, schemaRow, extSchemaRow,
                                            typeName, colRef, pOwn, &smrTable->me.referenceExt);
  }
  if (code == TSDB_CODE_SUCCESS) {
    *pResult = SYS_POINT_NAME_FILLED;
  }
  return code;
}

// Serve a bounded table_name EQ/IN name list with per-name point lookups under
// one meta read lock. Block-full continuation resumes from pInfo->nameListIdx.
static SSDataBlock* sysTableScanUserColsByNameList(SOperatorInfo* pOperator, SSDataBlock* dataBlock,
                                                   const char* dbname, SArray* names) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            numOfRows = 0;
  int32_t            nNames = (int32_t)taosArrayGetSize(names);
  bool               needReturn = false;
  bool               readerInited = false;
  SMetaReader        smrTable = {0};

  // Serve the list in bounded batches: one meta read lock per
  // SYS_TABLE_NAME_POINT_LOOKUP_MAX names, so a long IN list neither holds the
  // lock for its whole length nor falls back to a full cursor scan.
  for (int32_t i = pInfo->nameListIdx; i < nNames && !needReturn;) {
    int32_t batchEnd = TMIN(i + SYS_TABLE_NAME_POINT_LOOKUP_MAX, nNames);
    pAPI->metaReaderFn.initReader(&smrTable, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                  pInfo->readHandle.txnId);
    smrTable.txnId = pInfo->readHandle.txnId;
    readerInited = true;

    for (; i < batchEnd; ++i) {
      if (isTaskKilled(pTaskInfo)) {
        code = TSDB_CODE_TSC_QUERY_KILLED;
        goto _end;
      }
      ESysPointNameResult result = SYS_POINT_NAME_SKIPPED;
      code = sysTableUserColsFillRowsForName(pOperator, pInfo, pAPI, &smrTable, dbname,
                                             *(char**)taosArrayGet(names, i), dataBlock, &numOfRows, &result,
                                             &needReturn);
      if (code != TSDB_CODE_SUCCESS) {
        goto _end;
      }
      if (needReturn) {
        pInfo->nameListIdx = i;  // this name was not filled yet
        break;
      }
      pInfo->nameListIdx = i + 1;
    }
    pAPI->metaReaderFn.clearReader(&smrTable);
    readerInited = false;
    sysStbBriefClear(pInfo);
  }

  // names is no longer needed; free it before relocateAndFilterSysTagsScanResult
  // which can longjmp on error.
  if (names != NULL) {
    taosArrayDestroyEx(names, sysCondNameValueFree);
    names = NULL;
  }
  if (needReturn) {
    pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
    return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
  }

  if (numOfRows > 0) {
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  setOperatorCompleted(pOperator);
  qDebug("get cols by name list success, total rows:%" PRIu64 ", current:%" PRId64 " %s",
         pInfo->loadInfo.totalRows, pInfo->pRes->info.rows, GET_TASKID(pTaskInfo));
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;

_end:
  if (readerInited) {
    pAPI->metaReaderFn.clearReader(&smrTable);
  }
  if (names != NULL) {
    taosArrayDestroyEx(names, sysCondNameValueFree);
    names = NULL;
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    sysReleaseAccumBlock(pInfo, dataBlock);
    pInfo->loadInfo.totalRows = 0;
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return NULL;
}

static SSDataBlock* doOptimizeTableNameFilter(SOperatorInfo* pOperator, SSDataBlock* dataBlock, char* dbname) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            numOfRows = 0;
  bool               needReturn = false;
  ESysPointNameResult result = SYS_POINT_NAME_SKIPPED;

  SMetaReader smrTable = {0};
  pAPI->metaReaderFn.initReader(&smrTable, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                pInfo->readHandle.txnId);
  smrTable.txnId = pInfo->readHandle.txnId;
  int32_t code = sysTableUserColsFillRowsForName(pOperator, pInfo, pAPI, &smrTable, dbname, pInfo->req.filterTb,
                                                 dataBlock, &numOfRows, &result, &needReturn);
  pAPI->metaReaderFn.clearReader(&smrTable);
  (void)needReturn;  // the block starts empty on the single-name path

  if (code != TSDB_CODE_SUCCESS) {
    sysReleaseAccumBlock(pInfo, dataBlock);
    pInfo->loadInfo.totalRows = 0;
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }

  if (result == SYS_POINT_NAME_MISSING) {
    pInfo->loadInfo.totalRows = 0;
    setOperatorCompleted(pOperator);
    return NULL;
  }
  if (result == SYS_POINT_NAME_SKIPPED) {
    // super table (or a virtual child whose parent vanished): no rows, and the
    // operator is deliberately not marked completed, matching the prior path.
    pInfo->loadInfo.totalRows = 0;
    return NULL;
  }

  if (numOfRows > 0) {
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
    numOfRows = 0;
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  setOperatorCompleted(pOperator);

  qDebug("get cols success, total rows:%" PRIu64 ", current:%" PRId64 " %s", pInfo->loadInfo.totalRows,
         pInfo->pRes->info.rows, GET_TASKID(pTaskInfo));
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static SSDataBlock* doOptimizeVTableNameFilter(SOperatorInfo* pOperator, SSDataBlock* dataBlock, char* dbname) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  int32_t            numOfRows = 0;

  char vtableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(vtableName, pInfo->req.filterTb);

  SVirtualTableRefInfo* pVtableRefInfo = taosMemoryCalloc(1, sizeof(SVirtualTableRefInfo));
  if (pVtableRefInfo == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, terrstr());
    pTaskInfo->code = terrno;
    T_LONG_JMP(pTaskInfo->env, terrno);
  }

  memcpy(pVtableRefInfo->vDbName, dbname, TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE);

  SMetaReader smrTable = {0};
  SMetaReader smrSuperTable = {0};
  bool        smrTableInited = false;
  bool        smrSuperTableInited = false;

  pAPI->metaReaderFn.initReader(&smrTable, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
  smrTableInited = true;
  code = pAPI->metaReaderFn.getTableEntryByName(&smrTable, pInfo->req.filterTb);
  if (TSDB_CODE_PAR_TABLE_NOT_EXIST == code) {
    pAPI->metaReaderFn.clearReader(&smrTable);
    smrTableInited = false;
    code = TSDB_CODE_SUCCESS;
    goto _end;
  }
  QUERY_CHECK_CODE(code, lino, _end);

  if (smrTable.me.type != TSDB_VIRTUAL_NORMAL_TABLE && smrTable.me.type != TSDB_VIRTUAL_CHILD_TABLE) {
    pAPI->metaReaderFn.clearReader(&smrTable);
    smrTableInited = false;
    code = TSDB_CODE_SUCCESS;
    goto _end;
  }

  SSchemaWrapper* schemaRow = NULL;
  SSchemaWrapper* schemaTag = NULL;
  SColRefWrapper* colRef = NULL;

  if (smrTable.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    schemaRow = &smrTable.me.ntbEntry.schemaRow;
    colRef = &smrTable.me.colRef;
    STR_TO_VARSTR(pVtableRefInfo->vStbName, smrTable.me.name);
    STR_TO_VARSTR(pVtableRefInfo->vTableName, smrTable.me.name);
    // Release the META_READER_LOCK before calling validateSrcTableColRef,
    // which may send RPCs that could deadlock if the lock is held.
    // The data (schemaRow, colRef) remains valid until clearReader is called.
    pAPI->metaReaderFn.readerReleaseLock(&smrTable);
  } else if (smrTable.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    colRef = &smrTable.me.colRef;
    STR_TO_VARSTR(pVtableRefInfo->vTableName, smrTable.me.name);

    int64_t suid = smrTable.me.ctbEntry.suid;
    // Release lock but keep data valid (colRef still points to smrTable internal data)
    pAPI->metaReaderFn.readerReleaseLock(&smrTable);

    // Get super table info for virtual child table
    pAPI->metaReaderFn.initReader(&smrSuperTable, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
    smrSuperTableInited = true;
    code = pAPI->metaReaderFn.getTableEntryByUid(&smrSuperTable, suid);
    if (sysParentGoneByTxn(pInfo, pAPI, code)) {
      // "no reference rows" is what the reader sees before and after the vacuum (see sysParentGoneByTxn).
      qWarn("doOptimizeVTableNameFilter: super table suid:%" PRId64 " of %s not visible in txn:%" PRId64
            ", return empty", suid, pInfo->req.filterTb, pInfo->readHandle.txnId);
      code = TSDB_CODE_SUCCESS;
      goto _end;
    }
    QUERY_CHECK_CODE(code, lino, _end);

    STR_TO_VARSTR(pVtableRefInfo->vStbName, smrSuperTable.me.name);
    schemaRow = &smrSuperTable.me.stbEntry.schemaRow;
    schemaTag = (SSchemaWrapper*)sysTxnStbTagSchema(pInfo, &smrSuperTable.me);
    {
      SExtSchema* pUnusedExt = NULL;
      sysTxnOverrideStbCols(pInfo, smrSuperTable.me.uid, &schemaRow, &pUnusedExt);
    }
    // bindings are positional against the super table schema: re-align them to the txn's schema by colId
    code = sysTxnAlignColRef(pInfo, smrSuperTable.me.uid, schemaRow, &colRef);
    QUERY_CHECK_CODE(code, lino, _end);

    // Release lock but keep data valid for sysTableFillOneVirtualTableRefImpl
    pAPI->metaReaderFn.readerReleaseLock(&smrSuperTable);
  }

  if (schemaRow != NULL && schemaRow->pSchema == NULL) {
    qWarn("doOptimizeVTableNameFilter: vstb schema pSchema is NULL for table %s, returning empty", pInfo->req.filterTb);
    schemaRow = NULL;
  }

  if (schemaRow == NULL) {
    goto _end;
  }

  pVtableRefInfo->pReferenceExt = &smrTable.me.referenceExt;
  pVtableRefInfo->pOwn = &smrTable.me.own;
  code = sysTableFillVirtualRefWithOwned(pInfo, pTaskInfo, dbname, &numOfRows, dataBlock, schemaRow, schemaTag,
                                         colRef, pVtableRefInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  if (numOfRows > 0) {
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
    numOfRows = 0;
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  setOperatorCompleted(pOperator);

  qDebug("get virtual table ref success, total rows:%" PRIu64 ", current:%" PRId64 " %s", pInfo->loadInfo.totalRows,
         pInfo->pRes->info.rows, GET_TASKID(pTaskInfo));

_end:
  if (smrTableInited) {
    pAPI->metaReaderFn.clearReader(&smrTable);
  }
  if (smrSuperTableInited) {
    pAPI->metaReaderFn.clearReader(&smrSuperTable);
  }
  // The filtered rows have been relocated to pInfo->pRes; this block is scratch storage.
  sysReleaseAccumBlock(pInfo, dataBlock);
  taosMemoryFreeClear(pVtableRefInfo);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

int32_t doExtractDbName(char* dbname, SSysTableScanInfo* pInfo, SStorageAPI* pAPI) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SName       sn = {0};
  const char* db = NULL;
  int32_t     vgId = 0;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);

  varDataSetLen(dbname, strlen(varDataVal(dbname)));

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static SSDataBlock* sysTableScanUserCols(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            numOfRows = 0;
  int32_t            ret = 0;
  char               dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  SSDataBlock*       pDataBlock = NULL;

  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  blockDataCleanup(pInfo->pRes);

  pDataBlock = sysGetScratchBlock(pInfo, TSDB_INS_TABLE_COLS);
  QUERY_CHECK_NULL(pDataBlock, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(pDataBlock, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pInfo->pVtbRefReqs != NULL) {
    sysReleaseAccumBlock(pInfo, pDataBlock);
    return sysTableScanUserVcColsByReqs(pOperator);
  }

  code = doExtractDbName(dbname, pInfo, pAPI);
  QUERY_CHECK_CODE(code, lino, _end);

  if (!pInfo->condDisabled && pInfo->condCols.db_name > 0 &&
      !sysCondKeep(&pInfo->cond, pInfo->condCols.db_name, dbname)) {
    sysReleaseAccumBlock(pInfo, pDataBlock);
    pInfo->loadInfo.totalRows = 0;
    setOperatorCompleted(pOperator);
    return NULL;
  }

  // optimize when sql like where table_name='tablename' and xxx.
  if (pInfo->req.filterTb[0]) {
    SSDataBlock* p = doOptimizeTableNameFilter(pOperator, pDataBlock, dbname);
    sysReleaseAccumBlock(pInfo, pDataBlock);
    return p;
  }

  // table_name IN (...): point lookups for the whole (bounded) literal list under
  // a single meta read lock, instead of walking the local meta cursor.
  if (!pInfo->condDisabled && pInfo->condCols.table_name > 0) {
    SArray* names = sysCondGetNameList(&pInfo->cond, pInfo->condCols.table_name);
    if (names != NULL) {
      sysCondNameListDedupe(names);
      int32_t nNames = (int32_t)taosArrayGetSize(names);
      if (nNames > 0) {  // long lists are served in bounded lock batches
        // ByNameList takes ownership of names and frees it on every exit path.
        SSDataBlock* p = sysTableScanUserColsByNameList(pOperator, pDataBlock, dbname, names);
        sysReleaseAccumBlock(pInfo, pDataBlock);
        return p;
      }
      taosArrayDestroyEx(names, sysCondNameValueFree);
    }
  }

  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    if (pInfo->pCur) {
      pInfo->pCur->txnId = pInfo->readHandle.txnId;
      pInfo->pCur->typeMask = (1 << TSDB_CHILD_TABLE) | (1 << TSDB_VIRTUAL_CHILD_TABLE) |
                              (1 << TSDB_NORMAL_TABLE) | (1 << TSDB_VIRTUAL_NORMAL_TABLE) |
                              (1 << TSDB_SUPER_TABLE);
      if (!pInfo->condDisabled && (pInfo->condCols.col_name > 0 || pInfo->condCols.col_id > 0 ||
                                   pInfo->condCols.col_type > 0)) {
        pInfo->schemaSkipMode = SYS_SCHEMA_SKIP_COLS;
        pInfo->pCur->entryFilter = sysSchemaSkipEntryFilter;
        pInfo->pCur->entryFilterArg = pInfo;
      }
    }
  } else {
    code = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 0);
    if (code != 0) {
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  if (!pInfo->pCur) {
    qError("sysTableScanUserCols failed since %s", terrstr());
    sysReleaseAccumBlock(pInfo, pDataBlock);
    pInfo->loadInfo.totalRows = 0;
    return NULL;
  }

  while (((ret = pAPI->metaFn.cursorNext(pInfo->pCur, TSDB_TABLE_MAX)) == 0)) {
    if (isTaskKilled(pTaskInfo)) {
      code = TSDB_CODE_TSC_QUERY_KILLED;
      goto _end;
    }
    ++pInfo->nEntriesSeen;
    if (!sysEntryKeepCols(pInfo, &pInfo->pCur->mr.me)) continue;
    char typeName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
    char tableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};

    SSchemaWrapper* schemaRow = NULL;
    SExtSchema*     extSchemaRow = NULL;
    SColRefWrapper* colRef = NULL;
    const SVChildOwnSchema* pOwn = NULL;

    if (pInfo->pCur->mr.me.type == TSDB_SUPER_TABLE) {
      qDebug("sysTableScanUserCols cursor get super table, %s", GET_TASKID(pTaskInfo));
      // The cursor has already decoded the entry, so seed the summary cache
      // directly instead of paying a second getTableEntryByUid for it.
      code = sysStbBriefSeed(pInfo, SYS_BRIEF_ROW_SCHEMA, &pInfo->pCur->mr.me);
      QUERY_CHECK_CODE(code, lino, _end);
      continue;
    } else if (pInfo->pCur->mr.me.type == TSDB_CHILD_TABLE) {
      qDebug("sysTableScanUserCols cursor get child table, %s", GET_TASKID(pTaskInfo));

      STR_TO_VARSTR(typeName, "CHILD_TABLE");
      STR_TO_VARSTR(tableName, pInfo->pCur->mr.me.name);
      int64_t suid = pInfo->pCur->mr.me.ctbEntry.suid;
      const SSysStbBrief* pBrief = NULL;
      code = sysStbBriefGet(pInfo, pAPI, suid, SYS_BRIEF_ROW_SCHEMA, META_READER_NOLOCK, &pBrief);
      if (code != TSDB_CODE_SUCCESS) {
        if (sysParentGoneByTxn(pInfo, pAPI, code)) {
          qWarn("skip orphan child table in columns scan, cname:%s, suid:0x%" PRIx64 ", code:%s, %s",
                pInfo->pCur->mr.me.name, suid, tstrerror(code), GET_TASKID(pTaskInfo));
          code = TSDB_CODE_SUCCESS;
          continue;
        }
        // terrno has been set by the meta reader; propagate the error instead
        // of silently truncating the scan (cursor/scratch cleaned in _end).
        qError("sysTableScanUserCols get meta by suid:%" PRId64 " error, code:%d, %s", suid, code,
               GET_TASKID(pTaskInfo));
        lino = __LINE__;
        goto _end;
      }
      schemaRow = pBrief->pRowSchema;
      extSchemaRow = pBrief->pExtSchemas;
    } else if (pInfo->pCur->mr.me.type == TSDB_NORMAL_TABLE) {
      qDebug("sysTableScanUserCols cursor get normal table, %s", GET_TASKID(pTaskInfo));
      schemaRow = &pInfo->pCur->mr.me.ntbEntry.schemaRow;
      extSchemaRow = pInfo->pCur->mr.me.pExtSchemas;
      STR_TO_VARSTR(typeName, "NORMAL_TABLE");
      STR_TO_VARSTR(tableName, pInfo->pCur->mr.me.name);
    } else if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
      qDebug("sysTableScanUserCols cursor get virtual normal table, %s", GET_TASKID(pTaskInfo));
      schemaRow = &pInfo->pCur->mr.me.ntbEntry.schemaRow;
      extSchemaRow = pInfo->pCur->mr.me.pExtSchemas;
      STR_TO_VARSTR(typeName, "VIRTUAL_NORMAL_TABLE");
      STR_TO_VARSTR(tableName, pInfo->pCur->mr.me.name);
      colRef = &pInfo->pCur->mr.me.colRef;
    } else if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      qDebug("sysTableScanUserCols cursor get virtual child table, %s", GET_TASKID(pTaskInfo));

      STR_TO_VARSTR(typeName, "VIRTUAL_CHILD_TABLE");
      STR_TO_VARSTR(tableName, pInfo->pCur->mr.me.name);

      colRef = &pInfo->pCur->mr.me.colRef;
      pOwn = &pInfo->pCur->mr.me.own;
      int64_t suid = pInfo->pCur->mr.me.ctbEntry.suid;
      const SSysStbBrief* pBrief = NULL;
      code = sysStbBriefGet(pInfo, pAPI, suid, SYS_BRIEF_ROW_SCHEMA, META_READER_NOLOCK, &pBrief);
      if (code != TSDB_CODE_SUCCESS) {
        if (sysParentGoneByTxn(pInfo, pAPI, code)) {
          qWarn("skip orphan child table in columns scan, cname:%s, suid:0x%" PRIx64 ", code:%s, %s",
                pInfo->pCur->mr.me.name, suid, tstrerror(code), GET_TASKID(pTaskInfo));
          code = TSDB_CODE_SUCCESS;
          continue;
        }
        // terrno has been set by the meta reader; propagate the error instead
        // of silently truncating the scan (cursor/scratch cleaned in _end).
        qError("sysTableScanUserCols get meta by suid:%" PRId64 " error, code:%d, %s", suid, code,
               GET_TASKID(pTaskInfo));
        lino = __LINE__;
        goto _end;
      }
      schemaRow = pBrief->pRowSchema;
      extSchemaRow = pBrief->pExtSchemas;
    } else {
      qDebug("sysTableScanUserCols cursor get invalid table, %s", GET_TASKID(pTaskInfo));
      continue;
    }

    // Whole-entry skip: when no column of this table (or of a virtual child's
    // own columns) can satisfy the extracted col_name / col_id / col_type
    // units, every row it would produce fails the block filter.
    if (!sysColsMayKeepEntry(pInfo, schemaRow, extSchemaRow) &&
        !(pOwn != NULL && pOwn->nOwnCols > 0 && sysOwnColsMayKeepEntry(pInfo, pOwn))) {
      continue;
    }

    if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      code = sysTxnAlignColRef(pInfo, pInfo->pCur->mr.me.ctbEntry.suid, schemaRow, &colRef);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    int32_t nOwnCols = (pOwn != NULL) ? pOwn->nOwnCols : 0;
    if ((numOfRows + schemaRow->nCols + nOwnCols) > pOperator->resultInfo.capacity) {
      code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, pDataBlock, pOperator->exprSupp.pFilterInfo);
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto _end;
      }
      numOfRows = 0;

      if (pInfo->pRes->info.rows > 0) {
        pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
        break;
      }

      // All relocated rows were filtered out; this table's column rows alone may exceed the
      // block capacity (colDataSetVal does no bounds check on rowIndex), so grow the buffer
      // before the fill below.
      code = blockDataEnsureCapacity(pDataBlock, schemaRow->nCols + nOwnCols);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    // if pInfo->pRes->info.rows == 0, also need to add the meta to pDataBlock
    code = sysTableUserColsFillOneTableCols(pInfo, dbname, &numOfRows, pDataBlock, tableName, schemaRow, extSchemaRow,
                                            typeName, colRef, pOwn, &pInfo->pCur->mr.me.referenceExt);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (numOfRows > 0) {
    pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, pDataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
    numOfRows = 0;
  }

  sysReleaseAccumBlock(pInfo, pDataBlock);
  pDataBlock = NULL;
  if (ret != 0) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
    setOperatorCompleted(pOperator);
    if (ret != TSDB_CODE_FAILED) {
      // EOF is TSDB_CODE_FAILED; any other non-zero code is a real read error.
      code = ret;
      goto _end;
    }
    sysScanLogStats(pInfo, TSDB_INS_TABLE_COLS, pTaskInfo);
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  qDebug("get cols success, rows:%" PRIu64 " %s", pInfo->loadInfo.totalRows, GET_TASKID(pTaskInfo));

_end:
  if (code != TSDB_CODE_SUCCESS) {
    if (pInfo->pCur != NULL) {
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
    }
    sysReleaseAccumBlock(pInfo, pDataBlock);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static bool virtualChildTableNeedCollect(STableListInfo* pTableListInfo, tb_uid_t tableUid) {
  return pTableListInfo != NULL &&
         taosHashGet(pTableListInfo->map, &tableUid, sizeof(tableUid)) != NULL;
}

// Discard an in-progress vc_cols accumulator (deep copies + reserved budget).
// The scan itself continues and returns its rows; only the shared-cache build
// is abandoned.
static void sysTableScanDiscardVcColsAccum(SSysTableScanInfo* pInfo) {
  if (pInfo == NULL || pInfo->pVcColsAccum == NULL) {
    return;
  }
  int32_t nAccum = taosArrayGetSize(pInfo->pVcColsAccum);
  for (int32_t i = 0; i < nAccum; ++i) {
    blockDataDestroy(*(SSDataBlock **)taosArrayGet(pInfo->pVcColsAccum, i));
  }
  taosArrayDestroy(pInfo->pVcColsAccum);
  pInfo->pVcColsAccum = NULL;
  stStreamVcColsCacheRelease(pInfo->vcColsAccumBytes);
  pInfo->vcColsAccumBytes = 0;
}

static void sysTableScanAbortVcCols(SSysTableScanInfo* pInfo) {
  // A stream Reader can retain the failed executor task. Release the meta lock before returning.
  if (pInfo->pCur != NULL) {
    pInfo->pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
  }
  pInfo->vcColsAccumFailed = true;
  sysTableScanDiscardVcColsAccum(pInfo);
}

// Generation used to validate a cached vc_cols scan. Prefer the per virtual
// super table generation: a change to another super table living in the same
// vnode must not invalidate this super table's cached blocks. Storage layers
// that only expose the vnode-wide counter keep the previous behaviour.
static int64_t sysTableScanVtableSuidGen(SSysTableScanInfo* pInfo, SStorageAPI* pAPI, int64_t suid) {
  if (!tsStreamVcColsCache || tsStreamVcColsCacheSize <= 0) {
    return 0;
  }
  if (pAPI->metaFn.getVtableSuidGen != NULL) {
    return pAPI->metaFn.getVtableSuidGen(pInfo->readHandle.vnode, suid);
  }
  return pAPI->metaFn.getVtableGen(pInfo->readHandle.vnode);
}

#ifndef BUILD_TEST_SEAM
static
#endif
SStreamVcColsCache* sysTableScanAcquireVcColsCache(const SStoreMeta* pMeta, void* pVnode, int32_t vgId, int64_t suid,
                                                 const uint64_t fingerprint[2], int64_t vtableGen) {
  int64_t generationFloor = vtableGen;
  if (pMeta->getVtableSuidGen != NULL) {
    generationFloor = pMeta->getVtableGenForAll != NULL ? pMeta->getVtableGenForAll(pVnode) : 0;
  }
  return stStreamVcColsCacheAcquireChecked(vgId, suid, fingerprint, vtableGen, generationFloor, pVnode,
                                          pMeta->getRegisteredVtableSuidGen);
}

// Try to serve one cached vc_cols block for a stream reader, instead of
// re-walking the vnode meta B-tree on every fetch. Only the full-scan path is
// cached; the layered ByReqs lookup keeps its own targeted path. The cache is
// shared per (vgId, virtual super table suid, tag-filter fingerprint) and only
// consulted for stream fetches (streamRtInfo != NULL).
//
// The read source is pinned for the whole round: a scan is only entered when no
// scan is in progress (pCur == NULL && pVcColsAccum == NULL), and once serving
// starts (vcColsServeIdx > 0) the round keeps serving the pinned generation. A
// mid-serve invalidation would re-emit already-returned blocks on a re-scan, so
// it signals TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY to re-run the calc fetch
// from scratch instead.
//
// Returns the served block on a hit, NULL on a miss/ineligible case (caller
// falls through to a full scan), or NULL with *pFinished=true when the cache is
// exhausted. A hard error is reported through *pCode/*pLino (caller unwinds via
// its _end label).
static SSDataBlock* sysTableScanUserVcColsTryServeFromCache(SOperatorInfo* pOperator, SSysTableScanInfo* pInfo,
                                                            SExecTaskInfo* pTaskInfo, SStorageAPI* pAPI,
                                                            bool* pFinished, int32_t* pCode, int32_t* pLino) {
  *pFinished = false;

  int64_t vcColsSuid = pInfo->pSubTableListInfo != NULL ? (int64_t)pInfo->pSubTableListInfo->idInfo.suid : 0;
  if (!(pInfo->pVtbRefReqs == NULL && pInfo->pCur == NULL && pInfo->pVcColsAccum == NULL &&
        pInfo->req.filterTb[0] == 0 && pInfo->readHandle.streamRtInfo != NULL && pInfo->readHandle.vnode != NULL &&
        pInfo->readHandle.txnId == 0 && pAPI->metaFn.getVtableGen != NULL && vcColsSuid != 0)) {
    return NULL;  // ineligible (table-name filter, layered ByReqs, or mid-scan)
  }

  bool midServe = pInfo->vcColsServeIdx > 0;
  int64_t vtableGen = sysTableScanVtableSuidGen(pInfo, pAPI, vcColsSuid);

  SStreamVcColsCache *pVcColsCache = NULL;
  bool keepPinned = false;  // pVcColsCache is the round pin already held in pInfo
  if (midServe && pInfo->pVcColsServeCache != NULL) {
    // A serve round is already pinned: reuse the pinned object instead of
    // re-Acquiring so an idle eviction (refCount == 1) can never drop the cache
    // between two blocks of the same round.
    pVcColsCache = pInfo->pVcColsServeCache;
    keepPinned = true;
  } else {
    pVcColsCache = sysTableScanAcquireVcColsCache(&pAPI->metaFn, pInfo->readHandle.vnode, pTaskInfo->id.vgId, vcColsSuid,
                                                  pInfo->pSubTableListInfo->mapFingerprint, vtableGen);
    if (pVcColsCache == NULL) {
      if (midServe) {
        // The shared cache vanished mid-serve (dynamic disable or reader drop):
        // earlier blocks were already emitted, so re-scanning would re-emit them.
        *pCode = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
        *pLino = __LINE__;
        qError("%s vc_cols cache became unavailable during serving, suid:%" PRId64
               ", block:%d, generation:%" PRIu64, GET_TASKID(pTaskInfo), vcColsSuid, pInfo->vcColsServeIdx,
               pInfo->vcColsServeGen);
      } else {
        // The cache was unavailable when the scan round started (dynamic disable
        // or size 0), so no scan-start generation is captured. If the cache is
        // re-enabled before CommitCache, a fresh entry (generation 0) would be
        // created and the default vcColsScanGen 0 would let the just-scanned
        // (possibly stale) blocks be installed as valid. Mark the round as not
        // cacheable so no partial/stale result is ever committed.
        pInfo->vcColsAccumFailed = true;
        qDebug("%s vc_cols cache unavailable at scan start, suid:%" PRId64 ", scanning uncached",
               GET_TASKID(pTaskInfo), vcColsSuid);
      }
      return NULL;
    }
  }

  bool finished = false;
  int32_t code = stStreamVcColsCacheReadBlock(pVcColsCache, vtableGen, pInfo->vcColsServeIdx, pInfo->pRes,
                                              &pInfo->vcColsServeGen, &finished);
  if (code == TSDB_CODE_NOT_FOUND && !midServe) {
    // No rows have been emitted: a fresh scan is safe on a cache miss. This
    // path never holds a pin (midServe is false), so release the temporary
    // Acquire reference before scanning.
    pInfo->vcColsScanGen = stStreamVcColsCacheGetGeneration(pVcColsCache);
    stStreamVcColsCacheUnref(pVcColsCache);
    // Create the accumulator before the scan even when it produces no rows, so
    // an empty result can be committed as a valid EOF cache entry.
    pInfo->pVcColsAccum = taosArrayInit(16, POINTER_BYTES);
    if (pInfo->pVcColsAccum == NULL) {
      pInfo->vcColsAccumFailed = true;
    }
    qDebug("%s vc_cols cache miss, scanning suid:%" PRId64 ", generation:%" PRIu64 ", cacheBytes:%" PRId64 "/%" PRId64,
           GET_TASKID(pTaskInfo), (int64_t)pInfo->pSubTableListInfo->idInfo.suid, pInfo->vcColsScanGen,
           stStreamVcColsCacheGetTotalBytes(), tsStreamVcColsCacheSize);
    return NULL;
  }

  if (code != TSDB_CODE_SUCCESS) {
    // Release the pin (or the temporary reference) before signalling.
    if (keepPinned) {
      pInfo->pVcColsServeCache = NULL;
    }
    stStreamVcColsCacheUnref(pVcColsCache);
    // A generation mismatch mid-serve means the cache was invalidated while this
    // round was serving (vtable set changed): signal a redeploy instead of
    // failing the stream task.
    if (midServe && code == TSDB_CODE_STREAM_INTERNAL_ERROR) {
      code = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
    }
    *pCode = code;
    *pLino = __LINE__;
    qError("%s vc_cols cache read failed, suid:%" PRId64 ", block:%d, generation:%" PRIu64
           ", code:%d (%s)", GET_TASKID(pTaskInfo), (int64_t)pInfo->pSubTableListInfo->idInfo.suid,
           pInfo->vcColsServeIdx, pInfo->vcColsServeGen, code, tstrerror(code));
    return NULL;
  }
  if (finished) {
    // EOF: release the pin and complete the round.
    if (keepPinned) {
      pInfo->pVcColsServeCache = NULL;
    }
    stStreamVcColsCacheUnref(pVcColsCache);
    setOperatorCompleted(pOperator);
    *pFinished = true;
    return NULL;
  }
  if (!keepPinned) {
    // A block was served: keep the Acquire reference pinned for the rest of the
    // round so idle eviction (refCount == 1) never drops the cache between
    // blocks.
    pInfo->pVcColsServeCache = pVcColsCache;
  }
  if (!midServe) {
    qDebug("%s vc_cols cache serving started, suid:%" PRId64 ", generation:%" PRIu64
           ", cacheBytes:%" PRId64 "/%" PRId64,
           GET_TASKID(pTaskInfo), (int64_t)pInfo->pSubTableListInfo->idInfo.suid, pInfo->vcColsServeGen,
           stStreamVcColsCacheGetTotalBytes(), tsStreamVcColsCacheSize);
  }
  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  pInfo->vcColsServeIdx++;
  return pInfo->pRes;
}

// Resolve the super-table schema and name for one virtual child table. Served
// from the per-scan super-table summary cache, which also caches the name so a
// hit costs no meta read at all.
// Returns SUCCESS with *pSkip=false and *ppSchemaRow set on success, SUCCESS
// with *pSkip=true when the super table is concurrently gone (caller skips the
// child), or an error code (caller unwinds via its _end label).
static int32_t sysTableScanUserVcColsResolveVChildSchema(SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo,
                                                         SStorageAPI* pAPI, int64_t suid, char* stableName,
                                                         SSchemaWrapper** ppSchemaRow, bool* pSkip) {
  *pSkip = false;

  const SSysStbBrief* pBrief = NULL;
  int32_t code = sysStbBriefGet(pInfo, pAPI, suid, SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA, META_READER_NOLOCK, &pBrief);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      qDebug("sysTableScanUserVcCols skip child whose super table suid:%" PRId64 " disappeared, %s", suid,
             GET_TASKID(pTaskInfo));
      *pSkip = true;
      return TSDB_CODE_SUCCESS;
    }
    qError("sysTableScanUserVcCols get meta by suid:%" PRId64 " error, code:%d, %s", suid, code,
           GET_TASKID(pTaskInfo));
    return code;
  }

  STR_TO_VARSTR(stableName, pBrief->name);
  *ppSchemaRow = pBrief->pRowSchema;
  return TSDB_CODE_SUCCESS;
}

// Populate the shared reader cache with the produced blocks (deep-copied into
// the operator-local accumulator) at scan completion. A failed copy, a
// concurrent install, or a generation mismatch discards the round instead of
// installing a partial/stale result. The scan itself keeps returning rows.
static void sysTableScanUserVcColsCommitCache(SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo,
                                              SStorageAPI* pAPI, int32_t ret) {
  if (!(pInfo->pVtbRefReqs == NULL && pInfo->req.filterTb[0] == 0 && pInfo->readHandle.streamRtInfo != NULL &&
        pInfo->readHandle.vnode != NULL && pInfo->readHandle.txnId == 0 && pAPI->metaFn.getVtableGen != NULL &&
        pInfo->pSubTableListInfo != NULL && pInfo->pSubTableListInfo->idInfo.suid != 0)) {
    return;
  }

  int64_t suid = (int64_t)pInfo->pSubTableListInfo->idInfo.suid;
  int64_t vtableGen = sysTableScanVtableSuidGen(pInfo, pAPI, suid);
  SStreamVcColsCache *pVcColsCache = sysTableScanAcquireVcColsCache(
      &pAPI->metaFn, pInfo->readHandle.vnode, pTaskInfo->id.vgId, suid, pInfo->pSubTableListInfo->mapFingerprint, vtableGen);
  if (pVcColsCache == NULL) {
    // The shared cache became unavailable during this scan round (dynamic
    // disable or reader drop): a partially accumulated result would install a
    // cache with a hole, so abandon the round and never commit it.
    pInfo->vcColsAccumFailed = true;
    sysTableScanDiscardVcColsAccum(pInfo);
    return;
  }
  if (stStreamVcColsCacheIsValid(pVcColsCache)) {
    // Another reader installed a result while this round was scanning: the
    // accumulator is useless, so drop it (and its budget) right away instead of
    // holding it until the operator is reset.
    sysTableScanDiscardVcColsAccum(pInfo);
    pInfo->vcColsAccumFailed = false;
    stStreamVcColsCacheUnref(pVcColsCache);
    return;
  }

  if (!pInfo->vcColsAccumFailed && pInfo->pRes->info.rows > 0) {
    // Reserve the source block footprint as a conservative upper bound, then
    // charge the actual deep-copy size and refund the difference so small
    // tables do not permanently hold the full scan-buffer budget.
    int64_t reserveBytes = (int64_t)blockDataGetMemorySize(pInfo->pRes);
    if (stStreamVcColsCacheTryReserve(reserveBytes)) {
      SSDataBlock *pCopy = NULL;
      if (createOneDataBlock(pInfo->pRes, true, &pCopy) == TSDB_CODE_SUCCESS && pCopy != NULL) {
        int64_t copyBytes = (int64_t)blockDataGetMemorySize(pCopy);
        if (copyBytes > reserveBytes) {
          // Defensive: a deep copy must never exceed the source footprint.
          blockDataDestroy(pCopy);
          stStreamVcColsCacheRelease(reserveBytes);
          pInfo->vcColsAccumFailed = true;
        } else {
          if (copyBytes < reserveBytes) {
            stStreamVcColsCacheRelease(reserveBytes - copyBytes);
          }
          if (pInfo->pVcColsAccum == NULL) {
            pInfo->pVcColsAccum = taosArrayInit(16, POINTER_BYTES);
          }
          if (pInfo->pVcColsAccum == NULL || taosArrayPush(pInfo->pVcColsAccum, &pCopy) == NULL) {
            blockDataDestroy(pCopy);
            stStreamVcColsCacheRelease(copyBytes);
            pInfo->vcColsAccumFailed = true;
          } else {
            pInfo->vcColsAccumBytes += copyBytes;
          }
        }
      } else {
        stStreamVcColsCacheRelease(reserveBytes);
        pInfo->vcColsAccumFailed = true;
      }
    } else {
      // Budget exhausted: stop caching this round.
      pInfo->vcColsAccumFailed = true;
    }
  }
  // A failed/aborted round must not keep partial copies or their reservation
  // around; the scan itself continues and returns rows.
  if (pInfo->vcColsAccumFailed) {
    sysTableScanDiscardVcColsAccum(pInfo);
  }
  if (ret != 0 && pInfo->pVcColsAccum != NULL && !pInfo->vcColsAccumFailed) {
    stStreamVcColsCacheCommit(pVcColsCache, pInfo->pVcColsAccum, pInfo->vcColsScanGen, pInfo->vcColsAccumBytes);
    pInfo->pVcColsAccum = NULL;
    pInfo->vcColsAccumBytes = 0;
  }
  stStreamVcColsCacheUnref(pVcColsCache);
}

static int32_t ensureVcColsInputCapacity(SOperatorInfo* pOperator, SSDataBlock* pBlock, uint32_t usedRows,
                                       uint32_t additionalRows) {
  const SSysTableScanInfo* pInfo = pOperator->info;
  uint32_t rows = usedRows + additionalRows;
  if (pInfo->lazyVcColsBuffers && rows > pBlock->info.capacity) {
    // The fill helpers count rows separately. Preserve their payload and offsets on growth.
    pBlock->info.rows = usedRows;
    uint32_t grown = TMIN(pOperator->resultInfo.capacity, TMAX(16, 2 * (int64_t)pBlock->info.capacity));
    rows = TMAX(rows, grown);
  }
  return blockDataEnsureCapacity(pBlock, rows);
}

bool sysTableScanHasStreamRootUid(const SReadHandle* pHandle, const SScanPhysiNode* pScan) {
  return pHandle->streamRtInfo != NULL && pHandle->vnode != NULL && pHandle->uid != 0 &&
         pScan->virtualStableScan && pScan->suid != 0 && pScan->tableName.type == TSDB_TABLE_NAME_T &&
         strncasecmp(tNameGetTableName(&pScan->tableName), TSDB_INS_TABLE_VC_COLS, TSDB_TABLE_FNAME_LEN) == 0;
}

void setSysTableScanStreamUid(SOperatorInfo* pOperator, int64_t uid) {
  SSysTableScanInfo* pInfo = pOperator->info;
  if (pInfo->readHandle.streamRtInfo != NULL) pInfo->readHandle.uid = uid;
}

static int32_t sysTableScanStreamVcColsByUid(SOperatorInfo* pOperator, const char* dbname, SSDataBlock* pBlock,
                                            tb_uid_t uid, int32_t* pRows) {
  SExecTaskInfo* pTask = pOperator->pTaskInfo;
  SStorageAPI* pAPI = &pTask->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  const SSystemTableScanPhysiNode* pScan = pOperator->pPhyNode;
  SMetaReader reader = {0};
  pAPI->metaReaderFn.initReader(&reader, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                pInfo->readHandle.txnId);
  int32_t code = pAPI->metaReaderFn.getTableEntryByUid(&reader, uid);
  if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
    code = TSDB_CODE_SUCCESS;
    goto done;
  }
  if (code != TSDB_CODE_SUCCESS || reader.me.type != TSDB_VIRTUAL_CHILD_TABLE ||
      reader.me.ctbEntry.suid != pScan->scan.suid ||
      (pInfo->pSubTableListInfo != NULL && !virtualChildTableNeedCollect(pInfo->pSubTableListInfo, uid))) {
    goto done;
  }

  char tableName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char stableName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char typeName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(tableName, reader.me.name);
  STR_TO_VARSTR(typeName, "VIRTUAL_CHILD_TABLE");
  int64_t suid = reader.me.ctbEntry.suid;
  SSchemaWrapper* pSchema = NULL;
  SColRefWrapper* pRefs = &reader.me.colRef;
  bool skip = false;
  code = sysTableScanUserVcColsResolveVChildSchema(pInfo, pTask, pAPI, suid, stableName, &pSchema, &skip);
  if (code != TSDB_CODE_SUCCESS || skip) goto done;
  code = sysTxnAlignColRef(pInfo, suid, pSchema, &pRefs);
  if (code != TSDB_CODE_SUCCESS) goto done;

  const SVChildOwnSchema* pOwn = &reader.me.own;
  code = ensureVcColsInputCapacity(pOperator, pBlock, 0, pSchema->nCols + pRefs->nTagRefs + pOwn->nOwnCols);
  if (code != TSDB_CODE_SUCCESS) goto done;
  code = sysTableUserColsFillOneVirtualTableCols(pInfo, dbname, pRows, pBlock, tableName, stableName, pSchema,
                                                 typeName, pRefs, pOwn, uid, pTask->id.vgId);

done:
  pAPI->metaReaderFn.clearReader(&reader);
  if (code == TSDB_CODE_SUCCESS) {
    pBlock->info.rows = *pRows;
  }
  qDebug("%s vc_cols stream lookup, uid:%" PRIu64 ", rows:%d, code:%d", GET_TASKID(pTask), uid, *pRows, code);
  return code;
}

static bool sysTableScanCanUseStreamUidPushdown(const SSysTableScanInfo* pInfo,
                                                const SSystemTableScanPhysiNode* pScanNode) {
  return pInfo->pSubTableListInfo != NULL && pInfo->pSubTableListInfo->pTableList != NULL &&
         pInfo->pSubTableListInfo->idInfo.suid != 0 && pInfo->pVtbRefReqs == NULL &&
         pInfo->readHandle.streamRtInfo != NULL && pInfo->readHandle.vnode != NULL && pInfo->readHandle.txnId == 0 &&
         pInfo->req.filterTb[0] == 0 && pScanNode->scan.virtualStableScan &&
         !sysTableScanHasStreamRootUid(&pInfo->readHandle, &pScanNode->scan);
}

static void sysTableScanBuildUidCacheFingerprint(tb_uid_t uid, uint64_t fingerprint[2]) {
  fingerprint[0] = uid;
  fingerprint[1] = UINT64_MAX;
}

static int32_t sysTableScanStreamVcColsByUidCached(SOperatorInfo* pOperator, const char* dbname, tb_uid_t uid,
                                                  SSDataBlock* pBlock) {
  SSysTableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  int32_t            rows = 0;

  // The cache key is independent of any column predicates used while filling the block.
  if (pInfo->cond.nUnits > 0 || pAPI->metaFn.getVtableGen == NULL) {
    return sysTableScanStreamVcColsByUid(pOperator, dbname, pBlock, uid, &rows);
  }

  const int64_t suid = pInfo->pSubTableListInfo->idInfo.suid;
  const int64_t vtableGen = sysTableScanVtableSuidGen(pInfo, pAPI, suid);
  if (vtableGen == 0) {
    return sysTableScanStreamVcColsByUid(pOperator, dbname, pBlock, uid, &rows);
  }

  uint64_t fingerprint[2] = {0};
  sysTableScanBuildUidCacheFingerprint(uid, fingerprint);
  SStreamVcColsCache* pCache = sysTableScanAcquireVcColsCache(
      &pAPI->metaFn, pInfo->readHandle.vnode, pTaskInfo->id.vgId, suid, fingerprint, vtableGen);
  if (pCache == NULL) {
    return sysTableScanStreamVcColsByUid(pOperator, dbname, pBlock, uid, &rows);
  }

  uint64_t generation = stStreamVcColsCacheGetGeneration(pCache);
  bool finished = false;
  int32_t code = stStreamVcColsCacheReadBlock(pCache, vtableGen, 0, pBlock, &generation, &finished);
  if (code == TSDB_CODE_SUCCESS) {
    qDebug("%s vc_cols uid cache hit, uid:%" PRIu64 ", rows:%" PRId64, GET_TASKID(pTaskInfo), uid,
           (int64_t)pBlock->info.rows);
    stStreamVcColsCacheUnref(pCache);
    return code;
  }
  if (code != TSDB_CODE_NOT_FOUND) {
    qWarn("vc_cols uid cache read failed, uid:%" PRIu64 ", suid:%" PRId64 ", code:%d; falling back to metadata",
          uid, suid, code);
    blockDataCleanup(pBlock);
  }

  code = sysTableScanStreamVcColsByUid(pOperator, dbname, pBlock, uid, &rows);
  if (code == TSDB_CODE_SUCCESS && rows > 0) {
    int64_t reservedBytes = blockDataGetMemorySize(pBlock);
    if (stStreamVcColsCacheTryReserve(reservedBytes)) {
      SSDataBlock* pCopy = NULL;
      SArray*      pBlocks = taosArrayInit(1, POINTER_BYTES);
      if (pBlocks != NULL && createOneDataBlock(pBlock, true, &pCopy) == TSDB_CODE_SUCCESS && pCopy != NULL) {
        int64_t copyBytes = blockDataGetMemorySize(pCopy);
        if (copyBytes <= reservedBytes && taosArrayPush(pBlocks, &pCopy) != NULL) {
          stStreamVcColsCacheRelease(reservedBytes - copyBytes);
          stStreamVcColsCacheCommit(pCache, pBlocks, generation, copyBytes);
          pBlocks = NULL;
          pCopy = NULL;
          reservedBytes = 0;
        }
      }
      blockDataDestroy(pCopy);
      taosArrayDestroy(pBlocks);
      stStreamVcColsCacheRelease(reservedBytes);
    }
  }
  stStreamVcColsCacheUnref(pCache);
  return code;
}

static SSDataBlock* sysTableScanUserVcColsByUidList(SOperatorInfo* pOperator) {
  SSysTableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SSDataBlock*       pBatch = NULL;
  SSDataBlock*       pChild = NULL;
  char               dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  int32_t            lino = 0;
  size_t             numUids = taosArrayGetSize(pInfo->pSubTableListInfo->pTableList);
  int32_t            code = doExtractDbName(dbname, pInfo, &pTaskInfo->storageAPI);
  QUERY_CHECK_CODE(code, lino, _end);

  blockDataCleanup(pInfo->pRes);
  if (pInfo->streamVcColsUidIdx >= numUids) {
    setOperatorCompleted(pOperator);
    return NULL;
  }

  // The metadata writer and UID cache both use the full system table column layout.
  pChild = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_VC_COLS);
  QUERY_CHECK_NULL(pChild, code, lino, _end, terrno);
  code = createOneDataBlock(pChild, false, &pBatch);
  QUERY_CHECK_CODE(code, lino, _end);

  while (pInfo->streamVcColsUidIdx < numUids) {
    const STableKeyInfo* key = tableListGetInfo(pInfo->pSubTableListInfo, pInfo->streamVcColsUidIdx++);
    if (key == NULL) continue;
    blockDataCleanup(pChild);
    code = sysTableScanStreamVcColsByUidCached(pOperator, dbname, key->uid, pChild);
    QUERY_CHECK_CODE(code, lino, _end);
    if (pChild->info.rows > 0) {
      code = ensureVcColsInputCapacity(pOperator, pBatch, pBatch->info.rows, pChild->info.rows);
      QUERY_CHECK_CODE(code, lino, _end);
      code = blockDataMerge(pBatch, pChild);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    if (pBatch->info.rows >= pOperator->resultInfo.capacity) {
      code = relocateAndFilterSysTagsScanResultRet(pInfo, pBatch->info.rows, pBatch, pOperator->exprSupp.pFilterInfo);
      QUERY_CHECK_CODE(code, lino, _end);
      if (pInfo->pRes->info.rows > 0) break;
    }
  }

  if (pBatch->info.rows > 0) {
    code = relocateAndFilterSysTagsScanResultRet(pInfo, pBatch->info.rows, pBatch, pOperator->exprSupp.pFilterInfo);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  if (pInfo->streamVcColsUidIdx >= numUids) {
    setOperatorCompleted(pOperator);
  }
  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  qDebug("stream vc_cols uid pushdown, task:%s, processed:%d, rows:%" PRId64 ", batchCapacity:%u",
         GET_TASKID(pTaskInfo), pInfo->streamVcColsUidIdx, pInfo->pRes->info.rows, pBatch->info.capacity);

_end:
  blockDataDestroy(pChild);
  blockDataDestroy(pBatch);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return pInfo->pRes->info.rows > 0 ? pInfo->pRes : NULL;
}

static SSDataBlock* sysTableScanUserVcCols(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            numOfRows = 0;
  int32_t            ret = 0;
  char               dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  SSDataBlock*       pDataBlock = NULL;

  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  if (pInfo->pVtbRefReqs != NULL) {
    return sysTableScanUserVcColsByReqs(pOperator);
  }

  const SSystemTableScanPhysiNode* pScanNode = pOperator->pPhyNode;
  if (sysTableScanCanUseStreamUidPushdown(pInfo, pScanNode)) {
    return sysTableScanUserVcColsByUidList(pOperator);
  }

  blockDataCleanup(pInfo->pRes);

  const bool singleChild = sysTableScanHasStreamRootUid(&pInfo->readHandle, &pScanNode->scan);
  if (!singleChild) {
    bool        cacheFinished = false;
    SSDataBlock* pCached = sysTableScanUserVcColsTryServeFromCache(pOperator, pInfo, pTaskInfo, pAPI,
                                                                   &cacheFinished, &code, &lino);
    if (pCached != NULL) {
      return pCached;
    }
    if (cacheFinished) {
      return NULL;
    }
    if (code != TSDB_CODE_SUCCESS) {
      goto _end;
    }
  }

  pDataBlock = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_VC_COLS);
  QUERY_CHECK_NULL(pDataBlock, code, lino, _end, terrno);

  if (!pInfo->lazyVcColsBuffers) {
    code = blockDataEnsureCapacity(pDataBlock, pOperator->resultInfo.capacity);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  // An empty child list only proves emptiness for a batch virtual-stable scan.
  // Normal virtual tables and stream readers resolve their sources separately.
  if (pScanNode->scan.virtualStableScan && pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH &&
      pTaskInfo->pStreamRuntimeInfo == NULL && pInfo->pSubTableListInfo != NULL &&
      taosArrayGetSize(pInfo->pSubTableListInfo->pTableList) == 0) {
    blockDataDestroy(pDataBlock);
    setOperatorCompleted(pOperator);
    return NULL;
  }

  code = doExtractDbName(dbname, pInfo, pAPI);
  QUERY_CHECK_CODE(code, lino, _end);

  if (!pInfo->condDisabled && pInfo->condCols.db_name > 0 &&
      !sysCondKeep(&pInfo->cond, pInfo->condCols.db_name, dbname)) {
    blockDataDestroy(pDataBlock);
    pInfo->loadInfo.totalRows = 0;
    setOperatorCompleted(pOperator);
    return NULL;
  }

  if (singleChild) {
    code = sysTableScanStreamVcColsByUid(pOperator, dbname, pDataBlock, pInfo->readHandle.uid, &numOfRows);
    QUERY_CHECK_CODE(code, lino, _end);
    code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, pDataBlock, pOperator->exprSupp.pFilterInfo);
    QUERY_CHECK_CODE(code, lino, _end);
    blockDataDestroy(pDataBlock);
    setOperatorCompleted(pOperator);
    pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
    return pInfo->pRes->info.rows > 0 ? pInfo->pRes : NULL;
  }

  // optimize when sql like where table_name='tablename' and xxx.
  if (pInfo->req.filterTb[0]) {
    SSDataBlock* p = doOptimizeTableNameFilter(pOperator, pDataBlock, dbname);
    blockDataDestroy(pDataBlock);
    return p;
  }

  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    if (pInfo->lazyVcColsBuffers) {
      QUERY_CHECK_NULL(pInfo->pCur, code, lino, _end, terrno);
    }
    if (pInfo->pCur) {
      pInfo->pCur->txnId = pInfo->readHandle.txnId;
      // Only virtual tables are materialized into ins_virtual_child_columns;
      // pre-filter every other type in metaTbCursorNext via a cheap header-only
      // decode instead of paying the full decode for every table in the vnode.
      pInfo->pCur->typeMask = (1 << TSDB_VIRTUAL_NORMAL_TABLE) | (1 << TSDB_VIRTUAL_CHILD_TABLE);
    }
  } else {
    code = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 0);
    if (code != 0) {
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  if (!pInfo->pCur) {
    qError("sysTableScanUserVcCols failed since %s", terrstr());
    blockDataDestroy(pDataBlock);
    pInfo->loadInfo.totalRows = 0;
    return NULL;
  }

  while (((ret = pAPI->metaFn.cursorNext(pInfo->pCur, TSDB_TABLE_MAX)) == 0)) {
    char typeName[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
    char tableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    char stableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};

    SSchemaWrapper* schemaRow = NULL;
    SColRefWrapper* colRef = NULL;

    if (pInfo->pCur->mr.me.type == TSDB_SUPER_TABLE) {
      continue;
    } else if (pInfo->pCur->mr.me.type == TSDB_CHILD_TABLE) {
      continue;
    } else if (pInfo->pCur->mr.me.type == TSDB_NORMAL_TABLE) {
      continue;
    } else if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
      qDebug("sysTableScanUserVcCols cursor get virtual normal table, %s", GET_TASKID(pTaskInfo));

      STR_TO_VARSTR(typeName, "VIRTUAL_NORMAL_TABLE");
      STR_TO_VARSTR(tableName, pInfo->pCur->mr.me.name);
      STR_TO_VARSTR(stableName, pInfo->pCur->mr.me.name);

      colRef = &pInfo->pCur->mr.me.colRef;
      schemaRow = &pInfo->pCur->mr.me.ntbEntry.schemaRow;
    } else if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      qDebug("sysTableScanUserVcCols cursor get virtual child table, %s", GET_TASKID(pTaskInfo));

      STR_TO_VARSTR(typeName, "VIRTUAL_CHILD_TABLE");
      STR_TO_VARSTR(tableName, pInfo->pCur->mr.me.name);
      bool needCollect = virtualChildTableNeedCollect(pInfo->pSubTableListInfo, pInfo->pCur->mr.me.uid);
      if (!needCollect) {
        qDebug("skip virtual child table:%s uid:%" PRId64 " %s", varDataVal(tableName), pInfo->pCur->mr.me.uid,
               GET_TASKID(pTaskInfo));
        continue;
      }
      colRef = &pInfo->pCur->mr.me.colRef;
      bool skip = false;
      code = sysTableScanUserVcColsResolveVChildSchema(pInfo, pTaskInfo, pAPI, pInfo->pCur->mr.me.ctbEntry.suid,
                                                       stableName, &schemaRow, &skip);
      if (skip) {
        // The super table is concurrently gone: skip only this child and keep
        // walking the cursor so unrelated tables can still contribute rows.
        continue;
      }
      QUERY_CHECK_CODE(code, lino, _end);
      // bindings are positional against the super table schema: re-align them to the txn's schema by colId
      code = sysTxnAlignColRef(pInfo, pInfo->pCur->mr.me.ctbEntry.suid, schemaRow, &colRef);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      qDebug("sysTableScanUserVcCols cursor get invalid table, %s", GET_TASKID(pTaskInfo));
      continue;
    }

    const SVChildOwnSchema* pOwn = pInfo->pCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE ? &pInfo->pCur->mr.me.own : NULL;
    int32_t nTagRefs = (colRef != NULL) ? colRef->nTagRefs : 0;
    int32_t                 nCols = schemaRow->nCols + nTagRefs + (pOwn != NULL ? pOwn->nOwnCols : 0);
    if ((numOfRows + nCols) > pOperator->resultInfo.capacity) {
      code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, pDataBlock, pOperator->exprSupp.pFilterInfo);
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto _end;
      }
      numOfRows = 0;

      if (pInfo->pRes->info.rows > 0) {
        pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
        break;
      }
    }
    code = ensureVcColsInputCapacity(pOperator, pDataBlock, numOfRows, nCols);
    QUERY_CHECK_CODE(code, lino, _end);
    // if pInfo->pRes->info.rows == 0, also need to add the meta to pDataBlock
    code = sysTableUserColsFillOneVirtualTableCols(pInfo, dbname, &numOfRows, pDataBlock, tableName, stableName,
                                                   schemaRow, typeName, colRef, pOwn, pInfo->pCur->mr.me.uid,
                                                   pOperator->pTaskInfo->id.vgId);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (numOfRows > 0) {
    pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, pDataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
    numOfRows = 0;
  }

  blockDataDestroy(pDataBlock);
  pDataBlock = NULL;
  if (ret != 0) {
    if (ret == TSDB_CODE_FAILED) {
      // Normal EOF: complete the scan so the accumulated blocks can be cached.
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
      setOperatorCompleted(pOperator);
    } else {
      code = ret;
      lino = __LINE__;
      goto _end;
    }
  }

  // Populate the shared reader cache with the produced blocks (deep-copied into
  // the operator-local accumulator). A failed copy, a concurrent install, or a
  // generation mismatch discards the round; the scan itself keeps returning rows.
  sysTableScanUserVcColsCommitCache(pInfo, pTaskInfo, pAPI, ret);

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  qDebug("get cols success, rows:%" PRIu64 " %s", pInfo->loadInfo.totalRows, GET_TASKID(pTaskInfo));

_end:
  if (code != TSDB_CODE_SUCCESS) {
    sysTableScanAbortVcCols(pInfo);
    blockDataDestroy(pDataBlock);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

// True when a virtual table carries at least one col/tag ref with hasRef set,
// i.e. filling its ins_virtual_tables_referencing rows will run
// validateSrcTableColRef, which may fire blocking cross-vnode RPCs.
static bool sysVtableHasRefCols(const SColRefWrapper* pColRef) {
  if (pColRef == NULL) {
    return false;
  }
  for (int32_t r = 0; pColRef->pColRef != NULL && r < pColRef->nCols; ++r) {
    if (pColRef->pColRef[r].hasRef) {
      return true;
    }
  }
  for (int32_t r = 0; pColRef->pTagRef != NULL && r < pColRef->nTagRefs; ++r) {
    if (pColRef->pTagRef[r].hasRef) {
      return true;
    }
  }
  return false;
}

// Fill ins_virtual_tables_referencing rows for one virtual table whose cols/tags
// carry refs, WITHOUT holding the table-meta cursor's meta read lock: ref
// validation (validateSrcTableColRef -> vtbRefValidateRemote) may fire blocking
// cross-vnode RPCs, and holding the meta rwlock across them deadlocks once a
// writer queues on it. schemaRow/colRef may point into the cursor's mr, so
// deep-copy them, pause the cursor, fill from the copies, then resume with
// move=1 to advance past the current key (tdbBtreeNext decodes the CURRENT cell
// before moving on; move=0 would re-return this row).
static int32_t vtbRefMergeOwnedColumns(SSchemaWrapper *schema, SColRefWrapper *refs,
                                       const SVChildOwnSchema *own) {
  if (own == NULL || own->nOwnCols == 0) return TSDB_CODE_SUCCESS;
  SSchema *merged = taosMemoryRealloc(schema->pSchema, (schema->nCols + own->nOwnCols) * sizeof(SSchema));
  if (merged == NULL) return terrno;
  schema->pSchema = merged;
  memcpy(merged + schema->nCols, own->pOwnColSchemas, own->nOwnCols * sizeof(SSchema));
  schema->nCols += own->nOwnCols;
  SColRef *copied = NULL;
  TAOS_CHECK_RETURN(vtbRefCopyColRefs(own->pOwnColRefs, own->nOwnCols, &copied));
  SColRef *allRefs = taosMemoryRealloc(refs->pColRef, (refs->nCols + own->nOwnCols) * sizeof(SColRef));
  if (allRefs == NULL) {
    tFreeSColRefArray(copied, own->nOwnCols);
    taosMemoryFree(copied);
    return terrno;
  }
  refs->pColRef = allRefs;
  memcpy(allRefs + refs->nCols, copied, own->nOwnCols * sizeof(SColRef));
  refs->nCols += own->nOwnCols;
  taosMemoryFree(copied);
  return TSDB_CODE_SUCCESS;
}

static int32_t sysTableFillVirtualRefWithOwned(const SSysTableScanInfo *pInfo, SExecTaskInfo *pTaskInfo,
    const char *dbname, int32_t *pNumOfRows, const SSDataBlock *dataBlock, SSchemaWrapper *schemaRow,
    SSchemaWrapper *schemaTag, SColRefWrapper *pColRef, SVirtualTableRefInfo *pRef) {
  if (pRef->pOwn == NULL || pRef->pOwn->nOwnCols == 0) {
    return sysTableFillOneVirtualTableRefImpl(pInfo, pTaskInfo, dbname, pNumOfRows, dataBlock,
                                             schemaRow, schemaTag, pColRef, pRef);
  }
  SSchemaWrapper *mergedSchema = tCloneSSchemaWrapper(schemaRow);
  if (mergedSchema == NULL) return terrno;
  SColRefWrapper mergedRefs = {0};
  int32_t code = vtbRefCopyColRefWrapper(pColRef, &mergedRefs);
  if (code == TSDB_CODE_SUCCESS) code = vtbRefMergeOwnedColumns(mergedSchema, &mergedRefs, pRef->pOwn);
  if (code == TSDB_CODE_SUCCESS) {
    code = sysTableFillOneVirtualTableRefImpl(pInfo, pTaskInfo, dbname, pNumOfRows, dataBlock,
                                             mergedSchema, schemaTag, &mergedRefs, pRef);
  }
  vtbRefFreeColRefWrapper(&mergedRefs);
  tDeleteSchemaWrapper(mergedSchema);
  return code;
}

static int32_t sysTableVirtualTableRefFillPaused(SOperatorInfo* pOperator, const char* dbname, int32_t* pNumOfRows,
                                                 SSDataBlock* pDataBlock, const SSchemaWrapper* schemaRow,
                                                 const SColRefWrapper* pColRef, SVirtualTableRefInfo* pRef) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            code = TSDB_CODE_SUCCESS;
  SSchemaWrapper*    pSchemaClone = NULL;
  SColRefWrapper     colRefClone = {0};
  SVtableReferenceExt referenceClone = {0};

  if (schemaRow == NULL || schemaRow->pSchema == NULL) {
    // Mirror sysTableFillOneVirtualTableRefImpl's guard; tCloneSSchemaWrapper
    // returns NULL for a NULL pSchema, which must not be confused with OOM.
    return TSDB_CODE_INVALID_PARA;
  }
  pSchemaClone = tCloneSSchemaWrapper(schemaRow);
  if (pSchemaClone == NULL) {
    return terrno;
  }
  code = vtbRefCopyColRefWrapper(pColRef, &colRefClone);
  if (code != TSDB_CODE_SUCCESS) {
    tDeleteSchemaWrapper(pSchemaClone);
    return code;
  }

  code = vtbRefMergeOwnedColumns(pSchemaClone, &colRefClone, pRef->pOwn);
  if (code != TSDB_CODE_SUCCESS) {
    vtbRefFreeColRefWrapper(&colRefClone);
    tDeleteSchemaWrapper(pSchemaClone);
    return code;
  }
  code = tCloneVtableReferenceExt(pRef->pReferenceExt, &referenceClone);
  if (code != TSDB_CODE_SUCCESS) {
    vtbRefFreeColRefWrapper(&colRefClone);
    tDeleteSchemaWrapper(pSchemaClone);
    return code;
  }

  // Re-ensure capacity for the copies actually used for the fill: the caller's
  // pre-check used the cursor entry read before the pause, and a concurrent
  // ALTER in the pause window could have changed nCols/nTagRefs. colDataSetVal
  // does not bounds-check rowIndex, so the block must be grown here rather
  // than relying on the stale pre-check. Do NOT relocate into pInfo->pRes
  // here: relocateAndFilterSysTagsScanResult overwrites pRes and may only run
  // when pRes is empty, which is not guaranteed mid-scan.
  int32_t totalOutputRows = pSchemaClone->nCols + colRefClone.nTagRefs + referenceClone.nReferences;
  if ((*pNumOfRows + totalOutputRows) > pOperator->resultInfo.capacity) {
    code = blockDataEnsureCapacity(pDataBlock, *pNumOfRows + totalOutputRows);
    if (code != TSDB_CODE_SUCCESS) {
      tFreeVtableReferenceExt(&referenceClone);
      vtbRefFreeColRefWrapper(&colRefClone);
      tDeleteSchemaWrapper(pSchemaClone);
      return code;
    }
  }

  const SVtableReferenceExt *savedExt = pRef->pReferenceExt;
  pRef->pReferenceExt = &referenceClone;
  pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);

  code = sysTableFillOneVirtualTableRefImpl(pInfo, pTaskInfo, dbname, pNumOfRows, pDataBlock, pSchemaClone, NULL,
                                            &colRefClone, pRef);

  pRef->pReferenceExt = savedExt;
  tFreeVtableReferenceExt(&referenceClone);
  vtbRefFreeColRefWrapper(&colRefClone);
  tDeleteSchemaWrapper(pSchemaClone);

  int32_t resumeCode = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 1);
  if (code == TSDB_CODE_SUCCESS) {
    code = resumeCode;
  }
  return code;
}

// Equality of a stored var-string column value against a plain C literal.
// STR_TO_VARSTR does not NUL-terminate and the reused info buffers keep bytes
// of the previous, possibly longer name, so a length-aware compare is required.
static bool sysTableVarStrEquals(const char* varstr, const char* plain) {
  int32_t len = varDataLen(varstr);
  return (int32_t)strlen(plain) == len && strncmp(varDataVal(varstr), plain, len) == 0;
}

static SSDataBlock* sysTableScanVirtualTableRef(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            numOfRows = 0;
  int32_t            ret = 0;
  char               dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  SSDataBlock*       pDataBlock = NULL;
  SVirtualTableRefInfo* pVtableRefInfo = NULL;

  // skip mnd read
  if (pInfo->readHandle.mnd != NULL) {
    setOperatorCompleted(pOperator);
    return NULL;
  }

  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  blockDataCleanup(pInfo->pRes);

  pDataBlock = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING);
  QUERY_CHECK_NULL(pDataBlock, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(pDataBlock, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  pInfo->req.filterTb[0] = '\0';
  if (sysCondGetEqString(&pInfo->cond, pInfo->condCols.virtual_table_name, pInfo->req.filterTb,
                         sizeof(pInfo->req.filterTb))) {
    code = doExtractDbName(dbname, pInfo, pAPI);
    QUERY_CHECK_CODE(code, lino, _end);

    return doOptimizeVTableNameFilter(pOperator, pDataBlock, dbname);
  }

  pVtableRefInfo = taosMemoryCalloc(1, sizeof(SVirtualTableRefInfo));
  if (pVtableRefInfo == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, terrstr());
    pTaskInfo->code = terrno;
    T_LONG_JMP(pTaskInfo->env, terrno);
  }

  code = doExtractDbName(pVtableRefInfo->vDbName, pInfo, pAPI);
  QUERY_CHECK_CODE(code, lino, _end);

  // Pre-filter for the full scan below: conditions on virtual_db_name /
  // virtual_stable_name / virtual_table_name are known before a single ref is
  // resolved, so non-matching virtual tables are skipped instead of being fully
  // validated (one blocking cross-vnode RPC per ref).
  const SSysCondColMap* c = &pInfo->condCols;

  // This vnode belongs to exactly one database, so a db condition that misses
  // it empties the scan.
  if (!pInfo->condDisabled && c->virtual_db_name > 0 &&
      !sysCondKeep(&pInfo->cond, c->virtual_db_name, pVtableRefInfo->vDbName)) {
    blockDataDestroy(pDataBlock);
    taosMemoryFreeClear(pVtableRefInfo);
    pInfo->loadInfo.totalRows = 0;
    setOperatorCompleted(pOperator);
    return NULL;
  }

  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    if (pInfo->pCur) {
      pInfo->pCur->txnId = pInfo->readHandle.txnId;
      pInfo->pCur->typeMask = (1 << TSDB_VIRTUAL_CHILD_TABLE) | (1 << TSDB_VIRTUAL_NORMAL_TABLE);
    }
  } else {
    code = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 0);
    if (code != 0) {
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  if (!pInfo->pCur) {
    qError("sysTableScanUserVcCols failed since %s", terrstr());
    blockDataDestroy(pDataBlock);
    taosMemoryFreeClear(pVtableRefInfo);
    pInfo->loadInfo.totalRows = 0;
    return NULL;
  }

  while (((ret = pAPI->metaFn.cursorNext(pInfo->pCur, TSDB_TABLE_MAX)) == 0)) {
    SSchemaWrapper* schemaRow = NULL;
    SColRefWrapper* colRef = NULL;

    if (pInfo->pCur->mr.me.type == TSDB_SUPER_TABLE) {
      continue;
    } else if (pInfo->pCur->mr.me.type == TSDB_CHILD_TABLE) {
      continue;
    } else if (pInfo->pCur->mr.me.type == TSDB_NORMAL_TABLE) {
      continue;
    }

    // virtual_table_name is decided by the entry's own name, so it is known
    // before the parent meta is read and before a single ref is resolved.
    if (!pInfo->condDisabled && c->virtual_table_name > 0) {
      char vName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(vName, pInfo->pCur->mr.me.name);
      if (!sysCondKeep(&pInfo->cond, c->virtual_table_name, vName)) continue;
    }

    if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
      qDebug("sysTableScanUserVcCols cursor get virtual normal table, %s", GET_TASKID(pTaskInfo));

      STR_TO_VARSTR(pVtableRefInfo->vTableName, pInfo->pCur->mr.me.name);
      STR_TO_VARSTR(pVtableRefInfo->vStbName, pInfo->pCur->mr.me.name);

      colRef = &pInfo->pCur->mr.me.colRef;
      schemaRow = &pInfo->pCur->mr.me.ntbEntry.schemaRow;
    } else if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      qDebug("sysTableScanUserVcCols cursor get virtual child table, %s", GET_TASKID(pTaskInfo));

      STR_TO_VARSTR(pVtableRefInfo->vTableName, pInfo->pCur->mr.me.name);

      colRef = &pInfo->pCur->mr.me.colRef;
      int64_t suid = pInfo->pCur->mr.me.ctbEntry.suid;
      const SSysStbBrief* pBrief = NULL;
      code = sysStbBriefGet(pInfo, pAPI, suid, SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA, META_READER_NOLOCK, &pBrief);
      if (code != TSDB_CODE_SUCCESS) {
        if (sysParentGoneByTxn(pInfo, pAPI, code)) {
          qWarn("skip orphan virtual child table in refs scan, cname:%s, suid:0x%" PRIx64 ", code:%s, %s",
                pInfo->pCur->mr.me.name, suid, tstrerror(code), GET_TASKID(pTaskInfo));
          code = TSDB_CODE_SUCCESS;
          continue;
        }
        qError("sysTableScanUserVcCols get meta by suid:%" PRId64 " error, code:%d, %s", suid, code,
               GET_TASKID(pTaskInfo));
        lino = __LINE__;
        goto _end;
      }
      if (pBrief->pRowSchema == NULL) {
        qWarn("sysTableScanVirtualTableRef: vstb suid:%" PRId64
              " has no schema, skipping virtual child table %s", suid, pInfo->pCur->mr.me.name);
        continue;
      }
      STR_TO_VARSTR(pVtableRefInfo->vStbName, pBrief->name);
      schemaRow = pBrief->pRowSchema;
    } else {
      qDebug("sysTableScanUserVcCols cursor get invalid table, %s", GET_TASKID(pTaskInfo));
      continue;
    }

    // Virtual stable name as this row will report it: the parent's for a child,
    // the entry's own name for a virtual normal table. Deliberately compared by
    // NAME rather than by a uid resolved before the loop: the cursor is paused
    // around every ref validation, so a stable dropped and recreated under the
    // same name in that window hands its new children a new suid; the summary
    // cache is keyed by suid, so the recreated stable is re-read and its name
    // compared afresh instead of being silently dropped by a stale uid. This
    // keeps the pre-filter equivalent to the block-level filter while still
    // skipping the refs of other virtual super tables, which is where the RPCs
    // go.
    if (!pInfo->condDisabled && c->virtual_stable_name > 0 &&
        !sysCondKeep(&pInfo->cond, c->virtual_stable_name, pVtableRefInfo->vStbName)) {
      continue;
    }

    if (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      // bindings are positional against the super table schema: re-align them to the txn's schema by colId
      code = sysTxnAlignColRef(pInfo, pInfo->pCur->mr.me.ctbEntry.suid, schemaRow, &colRef);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    pVtableRefInfo->pReferenceExt = &pInfo->pCur->mr.me.referenceExt;
    pVtableRefInfo->pOwn = &pInfo->pCur->mr.me.own;
    int32_t totalOutputRows = schemaRow->nCols + (colRef ? colRef->nTagRefs : 0) +
        pVtableRefInfo->pReferenceExt->nReferences;
    if ((numOfRows + totalOutputRows) > pOperator->resultInfo.capacity) {
      code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, pDataBlock, pOperator->exprSupp.pFilterInfo);
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto _end;
      }
      numOfRows = 0;

      if (pInfo->pRes->info.rows > 0) {
        pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
        break;
      }
    }

    // if pInfo->pRes->info.rows == 0, also need to add the meta to pDataBlock
    // Tables whose cols/tags carry refs must be filled without the cursor's
    // meta read lock held: ref validation inside (validateSrcTableColRef ->
    // vtbRefValidateRemote) may fire blocking cross-vnode RPCs, and a nested
    // LOCK reader or a lock held across RPC deadlocks once a writer queues on
    // the meta rwlock. The paused helper deep-copies the ref/schema data and
    // pauses/resumes the cursor around the fill.
    if (sysVtableHasRefCols(colRef) || pVtableRefInfo->pReferenceExt->nReferences > 0) {
      code = sysTableVirtualTableRefFillPaused(pOperator, dbname, &numOfRows, pDataBlock, schemaRow, colRef,
                                               pVtableRefInfo);
    } else {
      code = sysTableFillOneVirtualTableRefImpl(pInfo, pTaskInfo, dbname, &numOfRows, pDataBlock, schemaRow, NULL,
                                                colRef, pVtableRefInfo);
    }
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (numOfRows > 0) {
    pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, pDataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
    numOfRows = 0;
  }

  blockDataDestroy(pDataBlock);
  pDataBlock = NULL;
  if (ret != 0) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
    setOperatorCompleted(pOperator);
    if (ret != TSDB_CODE_FAILED) {
      // EOF is TSDB_CODE_FAILED; any other non-zero code is a real read error.
      code = ret;
      goto _end;
    }
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  qDebug("get cols success, rows:%" PRIu64 " %s", pInfo->loadInfo.totalRows, GET_TASKID(pTaskInfo));

_end:

  taosMemoryFreeClear(pVtableRefInfo);
  if (code != TSDB_CODE_SUCCESS) {
    if (pInfo->pCur != NULL) {
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
    }
    blockDataDestroy(pDataBlock);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

// True when a (virtual) child table carries at least one tag ref with hasRef set,
// i.e. filling its ins_tags rows will run sysTagsResolveRefTagVal.
static bool sysTableChildHasRefTags(const SMetaEntry* pEntry) {
  if (pEntry->type != TSDB_VIRTUAL_CHILD_TABLE) {
    return false;
  }
  const SColRefWrapper* pRefWrap = &pEntry->colRef;
  for (int32_t r = 0; pRefWrap->pTagRef != NULL && r < pRefWrap->nTagRefs; ++r) {
    if (pRefWrap->pTagRef[r].hasRef) {
      return true;
    }
  }
  return false;
}

// Fill ins_tags rows for one virtual child whose tags carry refs.
// The caller's table cursor holds the meta read lock, but ref-tag resolution
// (sysTagsResolveRefTagVal) opens nested LOCK readers and may fire cross-vnode
// RPCs  -  a nested rdlock deadlocks behind a queued writer on the meta rwlock,
// and holding the lock across RPCs risks cross-vnode deadlock. So pause the
// cursor, re-read the child entry on fresh readers with no lock held, fill from
// that, then resume the scan. Rows concurrently dropped are skipped, mirroring
// the inline path's tolerance.
static int32_t sysTableUserTagsFillRefTagsRow(SOperatorInfo* pOperator, const char* dbname, const char* tableName,
                                              int32_t* pNumOfRows, SSDataBlock* dataBlock) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            code = TSDB_CODE_SUCCESS;
  tb_uid_t           childUid = pInfo->pCur->mr.me.uid;
  bool                skipFill = false;
  SMetaReader         smrChildRef = {0};
  const SSysStbBrief* pBrief = NULL;

  pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
  // Pausing released the cursor's meta read lock; drop cached super-table
  // summaries so the parent is re-read under the fresh lock below.
  sysStbBriefClear(pInfo);

  pAPI->metaReaderFn.initReader(&smrChildRef, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                pInfo->readHandle.txnId);
  code = pAPI->metaReaderFn.getTableEntryByUid(&smrChildRef, childUid);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
      // Child dropped between cursor pause and re-read: skip the row.
      qWarn("skip ref-tags fill for concurrently dropped child, uid:0x%" PRIx64 ", %s", childUid,
            GET_TASKID(pTaskInfo));
      skipFill = true;
    }
    // else: genuine error (OOM, IO, ...)  -  propagate via code instead of
    // silently dropping the row.
  } else {
    pAPI->metaReaderFn.readerReleaseLock(&smrChildRef);
    // LOCK (not NOLOCK) when the brief is first built: no meta lock is held
    // here (cursor paused, child reader released).
    code = sysStbBriefGet(pInfo, pAPI, smrChildRef.me.ctbEntry.suid, SYS_BRIEF_BASE | SYS_BRIEF_TAG_SCHEMA,
                          META_READER_LOCK, &pBrief);
    if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
      if (pAPI->metaFn.hasPendingTxnEntries && pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode)) {
        // Txn race: parent STB may be invisible during async rollback/vacuum.
        // Skip row instead of aborting the whole scan.
        qWarn("skip ref-tags fill for orphan child table, cname:%s, suid:0x%" PRIx64 ", code:%s, %s",
              smrChildRef.me.name, smrChildRef.me.ctbEntry.suid, tstrerror(terrno), GET_TASKID(pTaskInfo));
        skipFill = true;
      }
      // else: genuine error, reported via code after resume below.
    } else {
      // Re-ensure capacity with the freshly read super entry: the caller's
      // pre-check used the pre-pause entry, and a concurrent ALTER STB
      // ADD/DROP TAG in the pause window could have changed nCols.
      // colDataSetVal does not bounds-check rowIndex, so the block must be
      // grown here rather than relying on the stale pre-check. Do NOT relocate
      // into pInfo->pRes here: relocateAndFilterSysTagsScanResult overwrites
      // pRes and may only run when pRes is empty, which mid-scan is not
      // guaranteed. Own (extension) tags of the virtual child count as rows too.
      int32_t nTotalTags = (pBrief->pTagSchema != NULL ? pBrief->pTagSchema->nCols : 0) + smrChildRef.me.own.nOwnTags;
      if ((nTotalTags + *pNumOfRows) > pOperator->resultInfo.capacity) {
        code = blockDataEnsureCapacity(dataBlock, nTotalTags + *pNumOfRows);
      }
      if (code == TSDB_CODE_SUCCESS) {
        code = sysTableUserTagsFillOneTableTags(pInfo, pBrief, &smrChildRef, dbname, tableName, pNumOfRows,
                                                dataBlock, pTaskInfo->id.queryId, pTaskInfo);
      }
    }
  }
  pAPI->metaReaderFn.clearReader(&smrChildRef);
  if (skipFill) {
    code = TSDB_CODE_SUCCESS;
  }

  // The current row has been filled (or deliberately skipped) at this point, so
  // resume with move=1 to advance past its key: tdbBtreeNext decodes the CURRENT
  // cell before moving on, and move=0 would make the next cursorNext return this
  // same row again (infinite duplicate fill / hang).
  int32_t resumeCode = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 1);
  if (code == TSDB_CODE_SUCCESS) {
    code = resumeCode;
  }
  return code;
}

static bool sysTableNtbHasRefTags(const SMetaEntry* pEntry) {
  if (pEntry->type != TSDB_VIRTUAL_NORMAL_TABLE) {
    return false;
  }
  const SColRefWrapper* pRefWrap = &pEntry->colRef;
  for (int32_t r = 0; pRefWrap->pTagRef != NULL && r < pRefWrap->nTagRefs; ++r) {
    if (pRefWrap->pTagRef[r].hasRef) {
      return true;
    }
  }
  return false;
}

// Fill ins_tags rows for a virtual normal table whose tags carry refs. Same cursor
// pause/resume discipline as sysTableUserTagsFillRefTagsRow (ref resolution opens nested
// LOCK readers and may fire cross-vnode RPCs), minus the super-table fetch: a normal
// table has no parent, its tag schema/values sit on its own entry.
static int32_t sysTableUserTagsFillNtbTags(const SSysTableScanInfo* pInfo, const SMetaEntry* pEntry,
                                           const char* dbname, const char* tableName, int32_t* pNumOfRows,
                                           const SSDataBlock* dataBlock, uint64_t reqId,
                                           SExecTaskInfo* pTaskInfo);

static int32_t sysTableUserTagsFillNtbRefTagsRow(SOperatorInfo* pOperator, const char* dbname, const char* tableName,
                                                 int32_t* pNumOfRows, SSDataBlock* dataBlock) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            code = TSDB_CODE_SUCCESS;
  tb_uid_t           uid = pInfo->pCur->mr.me.uid;
  bool               skipFill = false;
  SMetaReader        smrNtb = {0};

  pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);

  pAPI->metaReaderFn.initReader(&smrNtb, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                pInfo->readHandle.txnId);
  code = pAPI->metaReaderFn.getTableEntryByUid(&smrNtb, uid);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
      // Table dropped between cursor pause and re-read: skip the row.
      qWarn("skip ref-tags fill for concurrently dropped table, uid:0x%" PRIx64 ", %s", uid, GET_TASKID(pTaskInfo));
      skipFill = true;
    }
    // else: genuine error (OOM, IO, ...)  -  propagate via code instead of silently dropping the row.
  } else {
    pAPI->metaReaderFn.readerReleaseLock(&smrNtb);
    // Re-ensure capacity with the freshly read entry (concurrent ALTER ADD/DROP TAG in the
    // pause window could have changed nCols); colDataSetVal does not bounds-check rowIndex.
    if ((smrNtb.me.ntbEntry.schemaTag.nCols + *pNumOfRows) > pOperator->resultInfo.capacity) {
      code = blockDataEnsureCapacity(dataBlock, smrNtb.me.ntbEntry.schemaTag.nCols + *pNumOfRows);
    }
    if (code == TSDB_CODE_SUCCESS) {
      code = sysTableUserTagsFillNtbTags(pInfo, &smrNtb.me, dbname, tableName, pNumOfRows, dataBlock,
                                         pTaskInfo->id.queryId, pTaskInfo);
    }
  }
  pAPI->metaReaderFn.clearReader(&smrNtb);
  if (skipFill) {
    code = TSDB_CODE_SUCCESS;
  }

  // Resume with move=1 to advance past the current key (mirrors sysTableUserTagsFillRefTagsRow).
  int32_t resumeCode = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 1);
  if (code == TSDB_CODE_SUCCESS) {
    code = resumeCode;
  }
  return code;
}

// Serve a table_name EQ/IN name list for ins_tags with per-name point lookups
// in bounded lock batches. Rows whose tags carry refs are filled with the meta
// lock released: a lock-free reader re-reads the entry while the ref resolver
// may fire cross-vnode RPCs, mirroring the cursor path's pause/resume.
// Block-full continuation resumes from pInfo->nameListIdx.
static SSDataBlock* sysTableScanUserTagsByNameList(SOperatorInfo* pOperator, SSDataBlock* dataBlock,
                                                   const char* dbname, SArray* names) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            numOfRows = 0;
  int32_t            nNames = (int32_t)taosArrayGetSize(names);
  bool               needReturn = false;
  bool               readerInited = false;
  SMetaReader        smr = {0};

  // Fill rows for every name. Missing / non-table names simply produce no rows,
  // exactly like the block-level filter would discard them. Names are
  // processed in bounded lock batches for long lists.
  for (int32_t i = pInfo->nameListIdx; i < nNames && !needReturn;) {
    int32_t batchEnd = TMIN(i + SYS_TABLE_NAME_POINT_LOOKUP_MAX, nNames);
    pAPI->metaReaderFn.initReader(&smr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                  pInfo->readHandle.txnId);
    smr.txnId = pInfo->readHandle.txnId;
    readerInited = true;

    for (; i < batchEnd; ++i) {
      if (isTaskKilled(pTaskInfo)) {
        code = TSDB_CODE_TSC_QUERY_KILLED;
        goto _end;
      }
      const char* name = *(char**)taosArrayGet(names, i);
      code = pAPI->metaReaderFn.getTableEntryByName(&smr, name);
      if (code != TSDB_CODE_SUCCESS) {
        if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
          code = TSDB_CODE_SUCCESS;
          pInfo->nameListIdx = i + 1;
          continue;
        }
        goto _end;
      }

      int8_t type = smr.me.type;
      bool   isChild = (type == TSDB_CHILD_TABLE || type == TSDB_VIRTUAL_CHILD_TABLE);
      bool   isNtb = (type == TSDB_NORMAL_TABLE || type == TSDB_VIRTUAL_NORMAL_TABLE);
      // Snapshot the parent so the lock-free re-read below can detect a same-name
      // drop+recreate that changed the entry's class or parent.
      tb_uid_t suidSnapshot = isChild ? smr.me.ctbEntry.suid : 0;
      if (!isChild && !isNtb) {
        pInfo->nameListIdx = i + 1;
        continue;
      }
      // Tag-less normal/virtual-normal table produces no ins_tags rows.
      if (isNtb && smr.me.ntbEntry.schemaTag.nCols == 0) {
        pInfo->nameListIdx = i + 1;
        continue;
      }

      const SSysStbBrief* pBrief = NULL;
      int32_t             nTagCols = 0;
      if (isChild) {
        // smr holds the meta read lock; the brief reader must not re-acquire it.
        code = sysStbBriefGet(pInfo, pAPI, smr.me.ctbEntry.suid, SYS_BRIEF_BASE | SYS_BRIEF_TAG_SCHEMA,
                              META_READER_NOLOCK, &pBrief);
        if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
          // Orphan child (missing parent) or a txn race: no rows for this name.
          // Any other failure is a real read error and must be propagated.
          bool pending = (pAPI->metaFn.hasPendingTxnEntries != NULL &&
                          pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode));
          if (pBrief == NULL && (pending || code == TSDB_CODE_PAR_TABLE_NOT_EXIST ||
                                 code == TSDB_CODE_TDB_TABLE_NOT_EXIST)) {
            code = TSDB_CODE_SUCCESS;
            pInfo->nameListIdx = i + 1;
            continue;
          }
          if (code == TSDB_CODE_SUCCESS) {
            code = TSDB_CODE_INTERNAL_ERROR;
          }
          goto _end;
        }
        nTagCols = pBrief->pTagSchema != NULL ? pBrief->pTagSchema->nCols : 0;
      } else {
        nTagCols = smr.me.ntbEntry.schemaTag.nCols;
      }

      int32_t nOwnTags = (type == TSDB_VIRTUAL_CHILD_TABLE) ? smr.me.own.nOwnTags : 0;
      bool    hasRef = (isChild && sysTableChildHasRefTags(&smr.me)) ||
                       (!isChild && sysTableNtbHasRefTags(&smr.me));
      if (numOfRows > 0 && nTagCols + nOwnTags + numOfRows > pOperator->resultInfo.capacity) {
        // Return through _end so the batch reader below is released even when
        // the relocation/filter fails while it is locked.
        code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo);
        if (code != TSDB_CODE_SUCCESS) {
          goto _end;
        }
        numOfRows = 0;
        if (pInfo->pRes->info.rows > 0) {
          pInfo->nameListIdx = i;  // refill this name on the next call
          needReturn = true;
          break;
        }
      }
      // A single table's tag rows alone may exceed the block capacity
      // (colDataSetVal does no bounds check on rowIndex), so grow the buffer.
      code = blockDataEnsureCapacity(dataBlock, nTagCols + nOwnTags);
      if (code != TSDB_CODE_SUCCESS) {
        goto _end;
      }

      char tableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(tableName, name);
      if (hasRef) {
        // The ref resolver may fire cross-vnode RPCs: drop the batch's meta read
        // lock and re-read this entry on a lock-free reader, mirroring the
        // cursor path's pause/resume. The brief cache was captured while the
        // batch lock was held, so drop it too and re-read the parent fresh.
        pAPI->metaReaderFn.clearReader(&smr);
        readerInited = false;
        sysStbBriefClear(pInfo);
        SMetaReader refMr = {0};
        // The batch reader above was cleared, so no meta lock is held: read the
        // entry under the LOCK (a NOLOCK read races "compact ... meta_only",
        // which closes the tdb storage under the write lock), then release it
        // before the ref resolver runs cross-vnode RPCs. The decoded entry stays
        // valid in refMr until clearReader.
        pAPI->metaReaderFn.initReader(&refMr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                      pInfo->readHandle.txnId);
        refMr.txnId = pInfo->readHandle.txnId;
        code = pAPI->metaReaderFn.getTableEntryByName(&refMr, name);
        pAPI->metaReaderFn.readerReleaseLock(&refMr);
        if (code == TSDB_CODE_SUCCESS) {
          bool refIsChild = (refMr.me.type == TSDB_CHILD_TABLE || refMr.me.type == TSDB_VIRTUAL_CHILD_TABLE);
          bool churned = (refMr.me.type != type) ||
                         (isChild && (!refIsChild || refMr.me.ctbEntry.suid != suidSnapshot));
          if (churned) {
            // Same name, different object: the brief and tag counts above belong to the
            // object we dropped the lock for. Skip it here (no row is emitted with a
            // mismatched entry/schema); a later scan sees the new object.
            qDebug("skip table %s: changed between batch read and lock-free re-read", name);
            code = TSDB_CODE_SUCCESS;
          } else if (isChild) {
            const SSysStbBrief* pRefBrief = NULL;
            code = sysStbBriefGet(pInfo, pAPI, refMr.me.ctbEntry.suid, SYS_BRIEF_BASE | SYS_BRIEF_TAG_SCHEMA,
                                  META_READER_LOCK, &pRefBrief);
            if (code != TSDB_CODE_SUCCESS || pRefBrief == NULL) {
              bool pending = (pAPI->metaFn.hasPendingTxnEntries != NULL &&
                              pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode));
              if (pRefBrief == NULL && (pending || code == TSDB_CODE_PAR_TABLE_NOT_EXIST ||
                                        code == TSDB_CODE_TDB_TABLE_NOT_EXIST)) {
                qWarn("skip orphan child table in name-list tags scan, cname:%s, suid:0x%" PRIx64 ", code:%s, %s",
                      refMr.me.name, refMr.me.ctbEntry.suid, tstrerror(code), GET_TASKID(pTaskInfo));
                code = TSDB_CODE_SUCCESS;
              } else if (code == TSDB_CODE_SUCCESS) {
                code = TSDB_CODE_INTERNAL_ERROR;
              }
            } else {
              int32_t refTagCols = pRefBrief->pTagSchema != NULL ? pRefBrief->pTagSchema->nCols : 0;
              int32_t refOwnTags = (refMr.me.type == TSDB_VIRTUAL_CHILD_TABLE) ? refMr.me.own.nOwnTags : 0;
              if (numOfRows > 0 && refTagCols + refOwnTags + numOfRows > pOperator->resultInfo.capacity) {
                code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, dataBlock,
                                                             pOperator->exprSupp.pFilterInfo);
                if (code == TSDB_CODE_SUCCESS) {
                  numOfRows = 0;
                  if (pInfo->pRes->info.rows > 0) {
                    pInfo->nameListIdx = i;  // refill this name on the next call
                    needReturn = true;
                  }
                }
              }
              if (code == TSDB_CODE_SUCCESS && !needReturn) {
                code = blockDataEnsureCapacity(dataBlock, refTagCols + refOwnTags + numOfRows);
                if (code == TSDB_CODE_SUCCESS) {
                  code = sysTableUserTagsFillOneTableTags(pInfo, pRefBrief, &refMr, dbname, tableName, &numOfRows,
                                                          dataBlock, pTaskInfo->id.queryId, pTaskInfo);
                }
              }
            }
          } else {
            code = sysTableUserTagsFillNtbTags(pInfo, &refMr.me, dbname, tableName, &numOfRows, dataBlock,
                                               pTaskInfo->id.queryId, pTaskInfo);
          }
        } else if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
          // Dropped between the batch read and the lock-free re-read.
          code = TSDB_CODE_SUCCESS;
        }
        pAPI->metaReaderFn.clearReader(&refMr);
        if (code != TSDB_CODE_SUCCESS) {
          goto _end;
        }
        // Re-acquire the batch reader for the remaining names (also before a
        // needReturn break so the loop's clearReader releases the lock once).
        pAPI->metaReaderFn.initReader(&smr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                      pInfo->readHandle.txnId);
        smr.txnId = pInfo->readHandle.txnId;
        readerInited = true;
        if (needReturn) {
          break;
        }
      } else {
        if (isChild) {
          code = sysTableUserTagsFillOneTableTags(pInfo, pBrief, &smr, dbname, tableName, &numOfRows, dataBlock,
                                                  pTaskInfo->id.queryId, pTaskInfo);
        } else {
          code = sysTableUserTagsFillNtbTags(pInfo, &smr.me, dbname, tableName, &numOfRows, dataBlock,
                                             pTaskInfo->id.queryId, pTaskInfo);
        }
      }
      if (code != TSDB_CODE_SUCCESS) {
        goto _end;
      }
      pInfo->nameListIdx = i + 1;
    }
    pAPI->metaReaderFn.clearReader(&smr);
    readerInited = false;
    sysStbBriefClear(pInfo);
  }

  // names is no longer needed; free it before relocateAndFilterSysTagsScanResult
  // which can longjmp on error.
  if (names != NULL) {
    taosArrayDestroyEx(names, sysCondNameValueFree);
    names = NULL;
  }
  if (needReturn) {
    pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
    return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
  }

  if (numOfRows > 0) {
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
  }
  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  setOperatorCompleted(pOperator);
  qDebug("get tags by name list success, total rows:%" PRIu64 ", current:%" PRId64 " %s",
         pInfo->loadInfo.totalRows, pInfo->pRes->info.rows, GET_TASKID(pTaskInfo));
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;

_end:
  if (readerInited) {
    pAPI->metaReaderFn.clearReader(&smr);
  }
  if (names != NULL) {
    taosArrayDestroyEx(names, sysCondNameValueFree);
    names = NULL;
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    sysReleaseAccumBlock(pInfo, dataBlock);
    pInfo->loadInfo.totalRows = 0;
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return NULL;
}

static SSDataBlock* sysTableScanUserTags(SOperatorInfo* pOperator) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;
  SSDataBlock*   dataBlock = NULL;
  SArray*        pStableSuids = NULL;

  SSysTableScanInfo* pInfo = pOperator->info;
  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  blockDataCleanup(pInfo->pRes);
  int32_t numOfRows = 0;

  dataBlock = sysGetScratchBlock(pInfo, TSDB_INS_TABLE_TAGS);
  QUERY_CHECK_NULL(dataBlock, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(dataBlock, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  const char* db = NULL;
  int32_t     vgId = 0;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);

  SName sn = {0};
  char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);

  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  char condTableName[TSDB_TABLE_NAME_LEN] = {0};
  // optimize when sql like where table_name='tablename' and xxx.
  if (sysCondGetEqString(&pInfo->cond, pInfo->condCols.table_name, condTableName, sizeof(condTableName))) {
    char tableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(tableName, condTableName);

    SMetaReader smrChildTable = {0};
    pAPI->metaReaderFn.initReader(&smrChildTable, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
    smrChildTable.txnId = pInfo->readHandle.txnId;
    code = pAPI->metaReaderFn.getTableEntryByName(&smrChildTable, condTableName);
    if (code != TSDB_CODE_SUCCESS) {
      int32_t err = code;
      pAPI->metaReaderFn.clearReader(&smrChildTable);
      if (err == TSDB_CODE_PAR_TABLE_NOT_EXIST || err == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
        sysReleaseAccumBlock(pInfo, dataBlock);
        pInfo->loadInfo.totalRows = 0;
        return NULL;
      }
      // A real meta read error must not be turned into an empty result.
      code = err;
      lino = __LINE__;
      goto _end;
    }

    int8_t entryType = smrChildTable.me.type;
    bool   isChild = (entryType == TSDB_CHILD_TABLE || entryType == TSDB_VIRTUAL_CHILD_TABLE);
    bool   isNtb = (entryType == TSDB_NORMAL_TABLE || entryType == TSDB_VIRTUAL_NORMAL_TABLE);
    if (!isChild && !isNtb) {
      pAPI->metaReaderFn.clearReader(&smrChildTable);
      sysReleaseAccumBlock(pInfo, dataBlock);
      pInfo->loadInfo.totalRows = 0;
      return NULL;
    }

    // Child tables need the parent super table for the tag schema; normal/virtual-normal
    // tables carry the schema on their own entry.
    const SSysStbBrief* pBrief = NULL;
    int32_t             nTagCols = 0;
    if (isChild) {
      code = sysStbBriefGet(pInfo, pAPI, smrChildTable.me.ctbEntry.suid, SYS_BRIEF_BASE | SYS_BRIEF_TAG_SCHEMA,
                            META_READER_NOLOCK, &pBrief);
      if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
        int32_t err = (code != TSDB_CODE_SUCCESS) ? code : TSDB_CODE_INTERNAL_ERROR;
        pAPI->metaReaderFn.clearReader(&smrChildTable);
        if (err == TSDB_CODE_PAR_TABLE_NOT_EXIST || err == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
          sysReleaseAccumBlock(pInfo, dataBlock);
          pInfo->loadInfo.totalRows = 0;
          return NULL;
        }
        code = err;
        lino = __LINE__;
        goto _end;
      }
      nTagCols = pBrief->pTagSchema != NULL ? pBrief->pTagSchema->nCols : 0;
    } else {
      nTagCols = smrChildTable.me.ntbEntry.schemaTag.nCols;
    }
    // a virtual child's own (extension) tags are filled after the vstb tags  -  count them too
    if (smrChildTable.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      nTagCols += smrChildTable.me.own.nOwnTags;
    }
    code = blockDataEnsureCapacity(dataBlock, nTagCols);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pAPI->metaReaderFn.clearReader(&smrChildTable);
      lino = __LINE__;
      goto _end;
    }

    // Release smrChildTable's meta read lock before the call: ref-tag resolution
    // inside (sysTagsResolveRefTagVal) opens nested LOCK readers and may fire
    // cross-vnode RPCs  -  both must not happen while this reader holds the meta
    // rwlock (nested rdlock deadlocks behind a queued writer).
    // smrChildTable.me stays valid until clearReader.
    pAPI->metaReaderFn.readerReleaseLock(&smrChildTable);
    if (isChild) {
      code = sysTableUserTagsFillOneTableTags(pInfo, pBrief, &smrChildTable, dbname, tableName, &numOfRows,
                                              dataBlock, pTaskInfo->id.queryId, pTaskInfo);
    } else {
      code = sysTableUserTagsFillNtbTags(pInfo, &smrChildTable.me, dbname, tableName, &numOfRows, dataBlock,
                                         pTaskInfo->id.queryId, pTaskInfo);
    }
    pAPI->metaReaderFn.clearReader(&smrChildTable);

    QUERY_CHECK_CODE(code, lino, _end);

    if (numOfRows > 0) {
      relocateAndFilterSysTagsScanResult(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
      numOfRows = 0;
    }
    sysReleaseAccumBlock(pInfo, dataBlock);
    pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
    setOperatorCompleted(pOperator);
    return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
  }

  // Cheap pre-filter for the full scan below: db_name / stable_name conditions
  // let us skip tables (or the whole vnode scan) before the tag fill.
  if (!pInfo->condDisabled && pInfo->condCols.db_name > 0 &&
      !sysCondKeep(&pInfo->cond, pInfo->condCols.db_name, dbname)) {
    sysReleaseAccumBlock(pInfo, dataBlock);
    pInfo->loadInfo.totalRows = 0;
    setOperatorCompleted(pOperator);
    return NULL;
  }

  // table_name IN (...): point-lookup list served in bounded lock batches,
  // including rows whose tags carry refs (filled with the meta lock released).
  if (!pInfo->condDisabled && pInfo->condCols.table_name > 0) {
    SArray* names = sysCondGetNameList(&pInfo->cond, pInfo->condCols.table_name);
    if (names != NULL) {
      sysCondNameListDedupe(names);
      int32_t nNames = (int32_t)taosArrayGetSize(names);
      if (nNames > 0) {  // long lists are served in bounded lock batches
        // ByNameList takes ownership of names and frees it on every exit path.
        SSDataBlock* p = sysTableScanUserTagsByNameList(pOperator, dataBlock, dbname, names);
        sysReleaseAccumBlock(pInfo, dataBlock);
        return p;
      }
      taosArrayDestroyEx(names, sysCondNameValueFree);
    }
  }

  // Resolve stable_name EQ/IN to a suid set once, so the scan loop can skip
  // non-matching children without fetching the super table meta per child.
  if (!pInfo->condDisabled && pInfo->condCols.stable_name > 0) {
    SArray* names = sysCondGetNameList(&pInfo->cond, pInfo->condCols.stable_name);
    if (names != NULL) {
      pStableSuids = taosArrayInit(taosArrayGetSize(names), sizeof(uint64_t));
      QUERY_CHECK_NULL(pStableSuids, code, lino, _end, terrno);
      for (int32_t i = 0; i < taosArrayGetSize(names); ++i) {
        char*      name = *(char**)taosArrayGet(names, i);
        SMetaReader smrCondStable = {0};
        pAPI->metaReaderFn.initReader(&smrCondStable, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                      pInfo->readHandle.txnId);
        smrCondStable.txnId = pInfo->readHandle.txnId;
        if (pAPI->metaReaderFn.getTableEntryByName(&smrCondStable, name) == TSDB_CODE_SUCCESS &&
            smrCondStable.me.type == TSDB_SUPER_TABLE) {
          if (taosArrayPush(pStableSuids, &smrCondStable.me.uid) == NULL) {
            // A partial suid set would silently drop every child of the missing stable.
            int32_t pushCode = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
            pAPI->metaReaderFn.clearReader(&smrCondStable);
            taosArrayDestroyEx(names, sysCondNameValueFree);
            code = pushCode;
            QUERY_CHECK_CODE(code, lino, _end);
          }
        }
        pAPI->metaReaderFn.clearReader(&smrCondStable);
      }
      taosArrayDestroyEx(names, sysCondNameValueFree);
      if (taosArrayGetSize(pStableSuids) == 0) {
        taosArrayDestroy(pStableSuids);
        pStableSuids = NULL;
        sysReleaseAccumBlock(pInfo, dataBlock);
        pInfo->loadInfo.totalRows = 0;
        setOperatorCompleted(pOperator);
        return NULL;
      }
    }
  }

  int32_t ret = 0;
  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    if (pInfo->pCur) {
      pInfo->pCur->txnId = pInfo->readHandle.txnId;
      pInfo->pCur->typeMask = (1 << TSDB_CHILD_TABLE) | (1 << TSDB_VIRTUAL_CHILD_TABLE) |
                              (1 << TSDB_NORMAL_TABLE) | (1 << TSDB_VIRTUAL_NORMAL_TABLE);
      if (!pInfo->condDisabled && (pInfo->condCols.tag_name > 0 || pInfo->condCols.tag_type > 0)) {
        pInfo->schemaSkipMode = SYS_SCHEMA_SKIP_TAGS;
        pInfo->pCur->entryFilter = sysSchemaSkipEntryFilter;
        pInfo->pCur->entryFilterArg = pInfo;
      }
      sysApplySuidFilter(pInfo, pStableSuids);
    }
    QUERY_CHECK_NULL(pInfo->pCur, code, lino, _end, terrno);
  } else {
    code = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 0);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  while ((ret = pAPI->metaFn.cursorNext(pInfo->pCur, TSDB_SUPER_TABLE)) == 0) {
    ++pInfo->nEntriesSeen;
    // A single block fill may iterate hundreds of thousands of children, and
    // ref-tag resolution fires blocking RPCs per child  -  check the kill flag
    // per table, otherwise a killed/cancelled query keeps scanning to the very
    // end (the per-block check in doSysTableScanNext never gets a chance)
    if (isTaskKilled(pTaskInfo)) {
      qInfo("%s user tags scan aborted since query killed", GET_TASKID(pTaskInfo));
      code = TSDB_CODE_TSC_QUERY_KILLED;
      lino = __LINE__;
      goto _end;
    }

    int8_t entryType = pInfo->pCur->mr.me.type;
    bool   isChild = (entryType == TSDB_CHILD_TABLE || entryType == TSDB_VIRTUAL_CHILD_TABLE);
    bool   isNtb = (entryType == TSDB_NORMAL_TABLE || entryType == TSDB_VIRTUAL_NORMAL_TABLE);
    if (!isChild && !isNtb) {
      continue;
    }
    // Tag-less normal/virtual-normal table produces no ins_tags rows.
    if (isNtb && pInfo->pCur->mr.me.ntbEntry.schemaTag.nCols == 0) {
      continue;
    }

    if (!sysEntryKeepTags(pInfo, &pInfo->pCur->mr.me)) continue;

    // suid pre-filter from stable_name EQ/IN (resolved before the loop).
    if (pInfo->condCols.stable_name > 0 && pStableSuids != NULL) {
      if (!isChild || !sysUidInList(pStableSuids, pInfo->pCur->mr.me.ctbEntry.suid)) continue;
    }

    char tableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(tableName, pInfo->pCur->mr.me.name);

    // Child tables take the tag schema from the parent super table; normal/virtual-normal
    // tables carry it on their own entry (no super fetch needed).
    const SSysStbBrief* pBrief = NULL;
    int32_t             nTagCols = 0;
    if (isChild) {
      uint64_t suid = pInfo->pCur->mr.me.ctbEntry.suid;
      code = sysStbBriefGet(pInfo, pAPI, suid, SYS_BRIEF_BASE | SYS_BRIEF_TAG_SCHEMA, META_READER_NOLOCK, &pBrief);
      if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
        if (pAPI->metaFn.hasPendingTxnEntries && pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode)) {
          qWarn("skip orphan child table in tags scan, cname:%s, suid:0x%" PRIx64 ", code:%s, %s",
                pInfo->pCur->mr.me.name, suid, tstrerror(code), GET_TASKID(pTaskInfo));
          continue;
        }
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INTERNAL_ERROR;
        qError("failed to get super table meta, uid:0x%" PRIx64 ", code:%s, %s", suid, tstrerror(code),
               GET_TASKID(pTaskInfo));
        lino = __LINE__;
        goto _end;
      }
      nTagCols = pBrief->pTagSchema != NULL ? pBrief->pTagSchema->nCols : 0;
    } else {
      nTagCols = pInfo->pCur->mr.me.ntbEntry.schemaTag.nCols;
    }

    // own (extension) tags of a virtual child count as rows too (nTagCols covers vstb or ntb tags)
    int32_t nOwnTags = (pInfo->pCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) ? pInfo->pCur->mr.me.own.nOwnTags : 0;

    // Whole-entry skip: when no tag of this entry's tag schema (including a
    // virtual child's own tags) can satisfy the extracted tag_name / tag_type
    // units, no row it would produce can pass the block filter.
    const SSchemaWrapper* pEntryTagSchema =
        isChild ? pBrief->pTagSchema : &pInfo->pCur->mr.me.ntbEntry.schemaTag;
    if (!sysTagsMayKeepEntry(pInfo, pEntryTagSchema) &&
        !(nOwnTags > 0 && sysOwnTagsMayKeepEntry(pInfo, &pInfo->pCur->mr.me.own))) {
      continue;
    }

    if ((nTagCols + nOwnTags + numOfRows) > pOperator->resultInfo.capacity) {
      code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo);
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto _end;
      }
      numOfRows = 0;

      if (pInfo->pRes->info.rows > 0) {
        pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
        break;
      }

      // All relocated rows were filtered out; this table's tag rows alone may exceed the
      // block capacity (colDataSetVal does no bounds check on rowIndex), so grow the buffer
      // before the fill below.
      code = blockDataEnsureCapacity(dataBlock, nTagCols + nOwnTags);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        lino = __LINE__;
        goto _end;
      }
    }

    // if pInfo->pRes->info.rows == 0, also need to add the meta to pDataBlock
    // Rows whose tags carry refs must be filled without the cursor's meta read
    // lock held (nested LOCK readers + cross-vnode RPCs inside ref resolution);
    // the ref-rows fillers pause/resume the cursor around the fill.
    if (isChild) {
      if (sysTableChildHasRefTags(&pInfo->pCur->mr.me)) {
        code = sysTableUserTagsFillRefTagsRow(pOperator, dbname, tableName, &numOfRows, dataBlock);
      } else {
        code = sysTableUserTagsFillOneTableTags(pInfo, pBrief, &pInfo->pCur->mr, dbname, tableName, &numOfRows,
                                                dataBlock, pTaskInfo->id.queryId, pTaskInfo);
      }
    } else {
      if (sysTableNtbHasRefTags(&pInfo->pCur->mr.me)) {
        code = sysTableUserTagsFillNtbRefTagsRow(pOperator, dbname, tableName, &numOfRows, dataBlock);
      } else {
        code = sysTableUserTagsFillNtbTags(pInfo, &pInfo->pCur->mr.me, dbname, tableName, &numOfRows, dataBlock,
                                           pTaskInfo->id.queryId, pTaskInfo);
      }
    }

    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      lino = __LINE__;
      goto _end;
    }
  }

  if (numOfRows > 0) {
    pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, dataBlock, pOperator->exprSupp.pFilterInfo, pTaskInfo);
    numOfRows = 0;
  }

  sysReleaseAccumBlock(pInfo, dataBlock);
  dataBlock = NULL;
  if (ret != 0) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
    setOperatorCompleted(pOperator);
    if (ret != TSDB_CODE_FAILED) {
      // EOF is TSDB_CODE_FAILED; any other non-zero code is a real read error.
      code = ret;
      goto _end;
    }
    sysScanLogStats(pInfo, TSDB_INS_TABLE_TAGS, pTaskInfo);
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;

_end:
  taosArrayDestroy(pStableSuids);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    sysReleaseAccumBlock(pInfo, dataBlock);
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static int32_t relocateAndFilterSysTagsScanResultRet(SSysTableScanInfo* pInfo, int32_t numOfRows,
                                                     SSDataBlock* dataBlock, SFilterInfo* pFilterInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  // Stream virtual-column scans size the projected block only when rows are ready.
  code = blockDataEnsureCapacity(pInfo->pRes, numOfRows);
  QUERY_CHECK_CODE(code, lino, _end);
  dataBlock->info.rows = numOfRows;
  pInfo->pRes->info.rows = numOfRows;

  code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, dataBlock->pDataBlock, false);
  QUERY_CHECK_CODE(code, lino, _end);

  code = doFilter(pInfo->pRes, pFilterInfo, NULL, NULL);
  QUERY_CHECK_CODE(code, lino, _end);

  blockDataCleanup(dataBlock);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void relocateAndFilterSysTagsScanResult(SSysTableScanInfo* pInfo, int32_t numOfRows, SSDataBlock* dataBlock,
                                        SFilterInfo* pFilterInfo, SExecTaskInfo* pTaskInfo) {
  int32_t code = relocateAndFilterSysTagsScanResultRet(pInfo, numOfRows, dataBlock, pFilterInfo);
  if (code != TSDB_CODE_SUCCESS) {
    if (pInfo->lazyVcColsBuffers) {
      sysTableScanAbortVcCols(pInfo);
    }
    sysReleaseAccumBlock(pInfo, dataBlock);
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

int32_t convertTagDataToStr(char* str, int32_t strBuffLen, int type, void* buf, int32_t bufSize, int32_t* len,
                            void* charsetCxt) {
  int32_t n = 0;

  switch (type) {
    case TSDB_DATA_TYPE_NULL:
      n = snprintf(str, strBuffLen, "null");
      break;

    case TSDB_DATA_TYPE_BOOL:
      n = snprintf(str, strBuffLen, (*(int8_t*)buf) ? "true" : "false");
      break;

    case TSDB_DATA_TYPE_TINYINT:
      n = snprintf(str, strBuffLen, "%d", *(int8_t*)buf);
      break;

    case TSDB_DATA_TYPE_SMALLINT:
      n = snprintf(str, strBuffLen, "%d", *(int16_t*)buf);
      break;

    case TSDB_DATA_TYPE_INT:
      n = snprintf(str, strBuffLen, "%d", *(int32_t*)buf);
      break;

    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      n = snprintf(str, strBuffLen, "%" PRId64, *(int64_t*)buf);
      break;

    case TSDB_DATA_TYPE_FLOAT:
      n = snprintf(str, strBuffLen, "%.5f", GET_FLOAT_VAL(buf));
      break;

    case TSDB_DATA_TYPE_DOUBLE:
      n = snprintf(str, strBuffLen, "%.9f", GET_DOUBLE_VAL(buf));
      break;

    case TSDB_DATA_TYPE_BINARY:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY:
      if (bufSize < 0) {
        return TSDB_CODE_TSC_INVALID_VALUE;
      }

      memcpy(str, buf, bufSize);
      n = bufSize;
      break;
    case TSDB_DATA_TYPE_NCHAR:
      if (bufSize < 0) {
        return TSDB_CODE_TSC_INVALID_VALUE;
      }

      // Render NCHAR tag values in the query charset when the plan carried one;
      // fall back to the server default (tsCharsetCxt) for old plans / no charset.
      int32_t length = taosUcs4ToMbs((TdUcs4*)buf, bufSize, str,
                                     taosResolveCharsetCxt(charsetCxt));
      if (length <= 0) {
        return TSDB_CODE_TSC_INVALID_VALUE;
      }
      n = length;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      n = snprintf(str, strBuffLen, "%u", *(uint8_t*)buf);
      break;

    case TSDB_DATA_TYPE_USMALLINT:
      n = snprintf(str, strBuffLen, "%u", *(uint16_t*)buf);
      break;

    case TSDB_DATA_TYPE_UINT:
      n = snprintf(str, strBuffLen, "%u", *(uint32_t*)buf);
      break;

    case TSDB_DATA_TYPE_UBIGINT:
      n = snprintf(str, strBuffLen, "%" PRIu64, *(uint64_t*)buf);
      break;

    default:
      return TSDB_CODE_TSC_INVALID_VALUE;
  }

  if (len) *len = n;

  return TSDB_CODE_SUCCESS;
}

static int32_t sysTableGetGeomText(char* iGeom, int32_t nGeom, char** output, int32_t* nOutput) {
#ifdef USE_GEOS
  int32_t code = 0;
  char*   outputWKT = NULL;

  if (nGeom == 0) {
    if (!(*output = taosStrdup(""))) code = terrno;
    *nOutput = 0;
    return code;
  }

  if (TSDB_CODE_SUCCESS != (code = initCtxAsText()) ||
      TSDB_CODE_SUCCESS != (code = doAsText(iGeom, nGeom, &outputWKT))) {
    qError("geo text for systable failed:%s", getGeosErrMsg(code));
    *output = NULL;
    *nOutput = 0;
    return code;
  }

  *output = outputWKT;
  *nOutput = strlen(outputWKT);

  return code;
#else
  TAOS_RETURN(TSDB_CODE_OPS_NOT_SUPPORT);
#endif
}

static int32_t vtbRefGetDbVgInfo(void* clientRpc, SEpSet* pEpSet, int32_t acctId, const char* dbName, uint64_t reqId,
                                 SExecTaskInfo* pTaskInfo, SDBVgInfo** ppVgInfo);
static int32_t vtbRefGetVgId(SDBVgInfo* dbInfo, const char* dbFName, const char* tbName, int32_t* pVgId,
                             SEpSet* pEpSet);
static void    vtbRefBuildCacheKey(char* buf, int32_t size, const char* dbName, const char* tableName);

// Cache entry for one fetched remote table cfg in the ref-tag chain path (internal to
// this file: the exported Init/Clear pair encapsulates it, external callers only pass
// the raw SHashObj*). code caches negative outcomes too (e.g. dropped source table), so
// repeated refs to the same source never re-issue the RPC within a scan; pRspCont is
// the serialized STableCfgRsp on success, allocated with rpcMallocCont.
typedef struct SRefTableCfgCacheEntry {
  int32_t code;
  void*   pRspCont;
  int32_t contLen;
} SRefTableCfgCacheEntry;

// Bound on distinct source tables cached per scan; past the cap fetches pass
// through uncached instead of growing memory without limit
#define SYS_TAGS_REF_CFG_CACHE_MAX_NUM 100000
#define SYS_TAGS_REF_VALUE_CACHE_MAX_VALUE_BYTES 1024

typedef struct {
  char db[TSDB_DB_NAME_LEN];
  char table[TSDB_TABLE_NAME_LEN];
  char column[TSDB_COL_NAME_LEN];
} SRefTagValueKey;

typedef struct {
  char*    data;
  uint32_t len;
  bool     resolved;
} SRefTagValueCacheEntry;

static void sysTagsRefValueCacheEntryFree(void* pEntry) {
  taosMemoryFree(((SRefTagValueCacheEntry*)pEntry)->data);
}

void sysTagsRefValueCacheInit(SHashObj** ppCache) {
  if (*ppCache != NULL) return;
  *ppCache = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (*ppCache != NULL) taosHashSetFreeFp(*ppCache, sysTagsRefValueCacheEntryFree);
}

void sysTagsRefValueCacheClear(SHashObj** ppCache) {
  taosHashCleanup(*ppCache);
  *ppCache = NULL;
}

static void sysTagsCacheRefValue(SHashObj* pCache, const SRefTagValueKey* pKey,
                                const char* data, uint32_t len, bool resolved) {
  if (pCache == NULL || len > SYS_TAGS_REF_VALUE_CACHE_MAX_VALUE_BYTES ||
      taosHashGetSize(pCache) >= SYS_TAGS_REF_CFG_CACHE_MAX_NUM) return;
  SRefTagValueCacheEntry entry = {.len = len, .resolved = resolved};
  if (len > 0) {
    entry.data = taosMemoryMalloc(len);
    if (entry.data == NULL) return;  // Cache allocation is best effort.
    memcpy(entry.data, data, len);
  }
  if (taosHashPut(pCache, pKey, sizeof(*pKey), &entry, sizeof(entry)) != TSDB_CODE_SUCCESS) {
    taosMemoryFree(entry.data);
  }
}

static void sysTagsRefCfgCacheEntryFree(void* p) {
  SRefTableCfgCacheEntry* pEntry = (SRefTableCfgCacheEntry*)p;
  if (pEntry != NULL) {
    rpcFreeCont(pEntry->pRspCont);
    pEntry->pRspCont = NULL;
  }
}

// Create the per-scan ref-resolution cache pair. Idempotent (fields already set are left
// untouched); on allocation failure the pair stays NULL and the caller runs uncached.
// Single-thread use only (HASH_NO_LOCK) -- see the SRefChainCtx threading contract.
void sysTagsRefCachesInit(SHashObj** ppVgInfoCache, SHashObj** ppCfgCache) {
  if (*ppVgInfoCache == NULL) {
    *ppVgInfoCache = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (*ppVgInfoCache == NULL) {
      qError("failed to create ref db vgInfo cache since %s", tstrerror(terrno));
    }
  }
  if (*ppCfgCache == NULL) {
    *ppCfgCache = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (*ppCfgCache == NULL) {
      qError("failed to create ref table cfg cache since %s", tstrerror(terrno));
    } else {
      taosHashSetFreeFp(*ppCfgCache, sysTagsRefCfgCacheEntryFree);
    }
  }
}

// Destroy the cache pair from sysTagsRefCachesInit and reset both pointers to NULL.
void sysTagsRefCachesClear(SHashObj** ppVgInfoCache, SHashObj** ppCfgCache) {
  if (*ppVgInfoCache != NULL) {
    void* pIter = taosHashIterate(*ppVgInfoCache, NULL);
    while (pIter) {
      SDBVgInfo** ppVgInfo = (SDBVgInfo**)pIter;
      if (*ppVgInfo) {
        freeVgInfo(*ppVgInfo);
      }
      pIter = taosHashIterate(*ppVgInfoCache, pIter);
    }
    taosHashCleanup(*ppVgInfoCache);
    *ppVgInfoCache = NULL;
  }
  if (*ppCfgCache != NULL) {
    taosHashCleanup(*ppCfgCache);  // freeFp releases each entry's rpc cont
    *ppCfgCache = NULL;
  }
}

// Lazy-init the task-level ref-resolution caches on first use (best effort:
// on allocation failure the scan falls back to uncached fetches). pInfo is
// logically mutable operator state; the const in the callers' signatures is
// only a scan-semantics convention. Runs on the single scan worker thread, so
// no extra locking beyond HASH_NO_LOCK.
static void sysTagsEnsureRefCaches(const SSysTableScanInfo* pInfo) {
  SSysTableScanInfo* pMutable = (SSysTableScanInfo*)pInfo;
  sysTagsRefCachesInit(&pMutable->pRefDbVgInfoCache, &pMutable->pRefTableCfgCache);
  sysTagsRefValueCacheInit(&pMutable->pRefTagValueCache);
}

// Extract one tag value (by schema cid) from an STag container into a freshly malloc'd
// buffer. All three outputs are initialized at entry (NULL/0/false), so callers need no
// pre-setup. *pResolved flips to true when a type-matching entry is present (a stored 0
// or an empty var payload is still a value; a NULL-typed/ref entry resolves to nothing).
// Ownership: on *pResolved == true, *ppTagData is a malloc'd buffer owned by the CALLER
// (free it; nData == 0 yields a NULL pointer -- downstream tTagValToData renders '').
// On *pResolved == false, *ppTagData is NULL and *pTagLen is 0 (no free needed).
// *pTagLen is the source-schema byte width: for fixed-width types it equals
// tDataTypes[type].bytes, for var types the var payload length.
static int32_t extractTagValFromStag(const STag* pTag, const SSchema* pSrcSchema,
                                     char** ppTagData, uint32_t* pTagLen, bool* pResolved) {
  // outputs initialized at entry -- callers need no pre-setup, and the !exists early return
  // below can never leak an uninitialized *pResolved to the caller
  *ppTagData = NULL;
  *pTagLen = 0;
  *pResolved = false;

  STagVal srcVal = {.cid = pSrcSchema->colId};
  bool    exists = tTagGet(pTag, &srcVal);
  if (!exists) return TSDB_CODE_SUCCESS;

  if (IS_VAR_DATA_TYPE(pSrcSchema->type)) {
    // entry-typed (a NULL-typed placeholder entry for a ref/no-value tag does not match
    // the schema type and stays unresolved). A MATCHED entry with nData == 0 is a legal
    // empty string (SET TAG t = '') and resolves with an empty payload: the chain path
    // must project '' exactly like the owned-value direct path, not NULL. Downstream,
    // tTagValToData turns {pData=NULL, nData=0} into a zero-length var value.
    if (srcVal.type != pSrcSchema->type) {
      // type-drift entries (legacy data, rolling-upgrade residue, ALTER leftovers)
      // resolve to NULL: leave a trace so the silent NULL is diagnosable
      qWarn("extractTagValFromStag: entry type %d != schema type %d for cid %d, tag reads as NULL",
            srcVal.type, pSrcSchema->type, pSrcSchema->colId);
    } else {
      if (srcVal.nData > 0) {
        *ppTagData = taosMemoryMalloc(srcVal.nData);
        if (*ppTagData == NULL) {
          return terrno;
        }
        memcpy(*ppTagData, srcVal.pData, srcVal.nData);
      }
      *pTagLen = srcVal.nData;
      *pResolved = true;
    }
  } else if (srcVal.type != pSrcSchema->type) {
    qWarn("extractTagValFromStag: entry type %d != schema type %d for cid %d, tag reads as NULL",
          srcVal.type, pSrcSchema->type, pSrcSchema->colId);
  } else {
    // entry type matches the schema: resolve the fixed-width value
    *ppTagData = taosMemoryMalloc(tDataTypes[pSrcSchema->type].bytes);
    if (*ppTagData == NULL) {
      return terrno;
    }
    memcpy(*ppTagData, &srcVal.i64, tDataTypes[pSrcSchema->type].bytes);
    *pTagLen = tDataTypes[pSrcSchema->type].bytes;
    *pResolved = true;
  }
  return TSDB_CODE_SUCCESS;
}

// "the ref source table/db is genuinely gone" error-code family, unified across the
// local by-name/by-uid hops and the remote cfg hop. Meta lookups (metaGetTableEntryByName /
// ...ByUid) return TSDB_CODE_PAR_TABLE_NOT_EXIST; the underlying tdb layer can surface plain
// TSDB_CODE_NOT_FOUND / TSDB_CODE_TDB_TABLE_NOT_EXIST; a dropped ref db surfaces
// TSDB_CODE_MND_DB_NOT_EXIST from the vg-lookup RPC. All of these mean "broken chain":
// the tag resolves to NULL and the query must NOT fail. Everything else (transport
// errors, vnode/mnode outages, corrupt payloads) is a real fault and propagates.
static bool tagRefSourceGoneCode(int32_t code) {
  // deliberately narrow: meta by-name/by-uid lookups return TSDB_CODE_PAR_TABLE_NOT_EXIST
  // (metaQuery.c sets that terrno explicitly), the dropped-db vg lookup returns
  // TSDB_CODE_MND_DB_NOT_EXIST. The generic TSDB_CODE_NOT_FOUND is EXCLUDED on purpose --
  // tdb-layer internals can surface it for non-"table gone" conditions (metadata
  // inconsistency), and silently NULL-ing a tag over those would mask real faults.
  return code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST ||
         code == TSDB_CODE_MND_DB_NOT_EXIST;
}

// Rewrite the hop cursor (curDb/curTable/curCol) to the referenced source. The buffers are
// zeroed first: tstrncpy keeps stale tail bytes, and the "%s.%s" visited key built from
// them in resolveTagRefChain must stay strcmp-clean. Centralized so a future hop-advance
// site cannot forget the memset.
static void tagRefSetNextHop(char* curDb, char* curTable, char* curCol, const SColRef* pNext) {
  memset(curDb, 0, TSDB_DB_NAME_LEN);
  memset(curTable, 0, TSDB_TABLE_NAME_LEN);
  memset(curCol, 0, TSDB_COL_NAME_LEN);
  tstrncpy(curDb, pNext->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(curTable, pNext->refTableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(curCol, pNext->refColName, TSDB_COL_NAME_LEN);
}

static int32_t sysTagsFetchRemoteCfg(SRefChainCtx* pCtx, const char* refDbName, const char* refTableName,
                                     STableCfgRsp* pCfgRsp) {
  int32_t    code = TSDB_CODE_SUCCESS;
  SDBVgInfo* pDbVgInfo = NULL;
  void*      clientRpc = pCtx->clientRpc;

  // cfg cache: the same source table is fetched at most once per scan, no
  // matter how many ref tags (of how many child tables) point at it
  char cacheKey[TSDB_DB_FNAME_LEN + TSDB_TABLE_NAME_LEN + 2];
  vtbRefBuildCacheKey(cacheKey, sizeof(cacheKey), refDbName, refTableName);
  if (pCtx->pRefTableCfgCache != NULL) {
    SRefTableCfgCacheEntry* pEntry = taosHashGet(pCtx->pRefTableCfgCache, cacheKey, strlen(cacheKey));
    if (pEntry != NULL) {
      if (pEntry->code != TSDB_CODE_SUCCESS) {
        qDebug("sysTagsFetchRemoteCfg: cached failure for %s.%s, code=%s", refDbName, refTableName,
               tstrerror(pEntry->code));
        return pEntry->code;
      }
      code = tDeserializeSTableCfgRsp(pEntry->pRspCont, pEntry->contLen, pCfgRsp);
      if (code != TSDB_CODE_SUCCESS) {
        qDebug("sysTagsFetchRemoteCfg: deserialize cached cfg failed for %s.%s", refDbName, refTableName);
      }
      return code;
    }
  }

  // vgInfo cache: one GET_DB_INFO per ref db per scan
  bool vgInfoCached = false;
  if (pCtx->pRefDbVgInfoCache != NULL) {
    SDBVgInfo** ppCached = taosHashGet(pCtx->pRefDbVgInfoCache, refDbName, strlen(refDbName));
    if (ppCached != NULL) {
      pDbVgInfo = *ppCached;
      vgInfoCached = true;
    }
  }

  if (pDbVgInfo == NULL) {
    code = vtbRefGetDbVgInfo(clientRpc, pCtx->pMnodeEpSet, pCtx->accountId, refDbName, pCtx->reqId,
                             pCtx->pTaskInfo, &pDbVgInfo);
    if (code != TSDB_CODE_SUCCESS || pDbVgInfo == NULL) {
      code = (code != TSDB_CODE_SUCCESS) ? code : terrno;
      qDebug("sysTagsFetchRemoteCfg: failed to get db vg info for %s, code=%s", refDbName, tstrerror(code));
      return code;
    }
    if (pCtx->pRefDbVgInfoCache != NULL) {
      int32_t putCode =
          taosHashPut(pCtx->pRefDbVgInfoCache, refDbName, strlen(refDbName), &pDbVgInfo, POINTER_BYTES);
      if (putCode == TSDB_CODE_SUCCESS) {
        vgInfoCached = true;  // ownership moved to the hash
      }
      // put failures: fall back to uncached semantics, freed below
      // (the cache hash enables update, so put never returns TSDB_CODE_DUP_KEY)
    }
  }

  char    dbFName[TSDB_DB_FNAME_LEN] = {0};
  SEpSet  vnodeEpSet = {0};
  int32_t vgId = 0;
  (void)snprintf(dbFName, sizeof(dbFName), "%d.%s", pCtx->accountId, refDbName);

  code = vtbRefGetVgId(pDbVgInfo, dbFName, refTableName, &vgId, &vnodeEpSet);
  if (!vgInfoCached) {
    freeVgInfo(pDbVgInfo);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qDebug("sysTagsFetchRemoteCfg: failed to get vgId for %s.%s, code=%s", refDbName, refTableName, tstrerror(code));
    return code;
  }

  STableCfgReq req = {0};
  req.header.vgId = vgId;
  tstrncpy(req.dbFName, dbFName, sizeof(req.dbFName));
  tstrncpy(req.tbName, refTableName, sizeof(req.tbName));

  int32_t contLen = tSerializeSTableCfgReq(NULL, 0, &req);
  char*   buf = rpcMallocCont(contLen);
  if (buf == NULL) return terrno;
  if (tSerializeSTableCfgReq(buf, contLen, &req) < 0) {
    code = terrno;
    rpcFreeCont(buf);
    return code;
  }

  SRpcMsg rpcMsg = {
      .msgType = TDMT_VND_TABLE_CFG,
      .pCont = buf,
      .contLen = contLen,
      .info.ahandle = (void*)0x9527,
      .info.notFreeAhandle = 1,
  };

  SRpcMsg rpcRsp = {0};
  code = rpcSendRecv(clientRpc, &vnodeEpSet, &rpcMsg, &rpcRsp);
  if (code != TSDB_CODE_SUCCESS) {
    qDebug("sysTagsFetchRemoteCfg: rpcSendRecv failed for %s.%s vgId %d, code=%s",
           refDbName, refTableName, vgId, tstrerror(code));
    return code;
  }

  if (rpcRsp.code != TSDB_CODE_SUCCESS) {
    code = rpcRsp.code;
  } else if (rpcRsp.pCont == NULL || rpcRsp.contLen <= 0) {
    code = TSDB_CODE_APP_ERROR;
  }

  // cache the server-answered outcome (payload or server-side error such as
  // dropped table) so later refs to this source skip the RPC; transport-level
  // failures above are deliberately not cached
  if (pCtx->pRefTableCfgCache != NULL &&
      taosHashGetSize(pCtx->pRefTableCfgCache) < SYS_TAGS_REF_CFG_CACHE_MAX_NUM) {
    SRefTableCfgCacheEntry entry = {.code = code, .pRspCont = NULL, .contLen = 0};
    if (code == TSDB_CODE_SUCCESS) {
      entry.pRspCont = rpcMallocCont(rpcRsp.contLen);
      if (entry.pRspCont != NULL) {
        (void)memcpy(entry.pRspCont, rpcRsp.pCont, rpcRsp.contLen);
        entry.contLen = rpcRsp.contLen;
      } else {
        entry.code = terrno;
      }
    }
    int32_t putCode = taosHashPut(pCtx->pRefTableCfgCache, cacheKey, strlen(cacheKey), &entry, sizeof(entry));
    if (putCode != TSDB_CODE_SUCCESS) {
      rpcFreeCont(entry.pRspCont);  // not cached, ownership stays with us
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    qDebug("sysTagsFetchRemoteCfg: table %s.%s vgId %d failed, code=%s",
           refDbName, refTableName, vgId, tstrerror(code));
    rpcFreeCont(rpcRsp.pCont);
    return code;
  }

  code = tDeserializeSTableCfgRsp(rpcRsp.pCont, rpcRsp.contLen, pCfgRsp);
  rpcFreeCont(rpcRsp.pCont);
  if (code != TSDB_CODE_SUCCESS) {
    qDebug("sysTagsFetchRemoteCfg: deserialize failed for %s.%s vgId %d", refDbName, refTableName, vgId);
    return code;
  }

  qDebug("sysTagsFetchRemoteCfg: got cfg for %s.%s from vgId %d, numOfTags=%d",
         refDbName, refTableName, vgId, pCfgRsp->numOfTags);
  return TSDB_CODE_SUCCESS;
}

// LOCK CONTRACT: callers MUST NOT hold any meta read/write lock on this
// thread. The local-resolution readers below are META_READER_LOCK (the tdb
// B-tree read path has no internal latching  -  NOLOCK point lookups would race
// with vacuum/rollback WLock mutations), but each lock is dropped via
// readerReleaseLock right after its fetch, so no lock is ever held across the
// blocking cross-vnode RPC below (sysTagsFetchRemoteCfg -> rpcSendRecv), and
// with no outer lock held the rdlock cannot nest into the queued-writer
// self-deadlock. The ref-tag fill path pauses the cursor / releases the child
// reader before calling here precisely to preserve this contract.
// One local hop of a tag-ref chain: look up curTable on the local vnode and either extract
// curCol's terminal value or advance to the next hop (curDb/curTable/curCol rewritten to the
// referenced source). LOCK CONTRACT: short-lived LOCK readers, the lock is dropped right after
// each fetch; entry data (me) stays valid until clearReader, so value extraction happens after
// readerReleaseLock but before clearReader, and no lock is ever held across an RPC.
static int32_t resolveTagRefLocalHop(SRefChainCtx* pCtx, char* curDb, char* curTable, char* curCol,
                                     bool* pAdvanced, char** ppData, uint32_t* pLen, bool* pResolved) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SStorageAPI* pAPI = pCtx->pAPI;
  *pAdvanced = false;

  // The virtual-scan operator itself may carry no vnode handle (its data flows through
  // downstream exchanges) -- fall through to the remote cfg hop in that case.
  if (pCtx->vnode == NULL || pAPI == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  // Cross-db guard: a chain hop may target another db (cross-db chains are a first-class
  // scenario of this feature), and meta lookups below are by BARE table name only. A
  // same-named table in THIS vnode's db would be read here and resolve to a wrong value,
  // never reaching the (correct) remote hop that routes by dbFName. Only a hop whose db
  // is this vnode's own db may resolve locally; anything else goes straight to the remote
  // hop. getBasicInfo reports the "acctId.dbName" form -- compare the bare name part
  // (if a path ever reports a BARE db name, strchr finds no '.' and the fallback below
  // compares the whole string, which is still the bare local db name -- same result).
  const char* localDbFName = NULL;
  pAPI->metaFn.getBasicInfo(pCtx->vnode, &localDbFName, NULL, NULL);
  if (localDbFName != NULL) {
    const char* sep = strchr(localDbFName, '.');
    const char* localDb = (sep != NULL) ? (sep + 1) : localDbFName;
    if (strcmp(localDb, curDb) != 0) {
      qDebug("resolveTagRefLocalHop: %s.%s not on this vnode's db (%s), fall to remote hop",
             curDb, curTable, localDb);
      return TSDB_CODE_SUCCESS;
    }
  }

  SMetaReader srcTable = {0};
  pAPI->metaReaderFn.initReader(&srcTable, pCtx->vnode, META_READER_LOCK, &pAPI->metaFn, pCtx->txnId);
  code = pAPI->metaReaderFn.getTableEntryByName(&srcTable, curTable);
  pAPI->metaReaderFn.readerReleaseLock(&srcTable);

  if (tagRefSourceGoneCode(code)) {
    // genuinely absent locally (see tagRefSourceGoneCode) -- "fall back to a remote hop"
    pAPI->metaReaderFn.clearReader(&srcTable);
    return TSDB_CODE_SUCCESS;
  }
  if (code != TSDB_CODE_SUCCESS) {
    // real internal failure (IO/lock/corruption): report instead of silently
    // treating the hop as remote, which would mask the fault
    pAPI->metaReaderFn.clearReader(&srcTable);
    qError("resolveTagRefLocalHop: local read of %s failed, code:%s", curTable, tstrerror(code));
    return code;
  }

  if (srcTable.me.type == TSDB_CHILD_TABLE || srcTable.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    // the super-table read is not gated on ctbEntry.pTags: the tag-ref check below must run
    // even when the value blob is absent (a vchild whose only matching tag is a pure ref)
    if (srcTable.me.ctbEntry.suid != 0) {
      SMetaReader srcSuper = {0};
      pAPI->metaReaderFn.initReader(&srcSuper, pCtx->vnode, META_READER_LOCK, &pAPI->metaFn, pCtx->txnId);
      code = pAPI->metaReaderFn.getTableEntryByUid(&srcSuper, srcTable.me.ctbEntry.suid);
      pAPI->metaReaderFn.readerReleaseLock(&srcSuper);

      if (tagRefSourceGoneCode(code)) {
        // super entry concurrently dropped / rolled back between the child read and this
        // uid read: same broken-chain semantics as the by-name lookup above -- zero the
        // code, leave this hop unresolved and un-advanced, the remote cfg hop below
        // decides. A concurrent DDL must not fail the query.
        code = TSDB_CODE_SUCCESS;
      }
      if (code == TSDB_CODE_SUCCESS) {
        // inherited tags: schema on the super table, values in the shared ctbEntry.pTags blob
        const SSchema* pSrcSchema = NULL;
        for (int32_t j = 0; j < srcSuper.me.stbEntry.schemaTag.nCols; ++j) {
          if (strcmp(srcSuper.me.stbEntry.schemaTag.pSchema[j].name, curCol) == 0) {
            pSrcSchema = &srcSuper.me.stbEntry.schemaTag.pSchema[j];
            break;
          }
        }
        // vchild own tags: schema on the own extension, values in the same shared blob
        if (pSrcSchema == NULL && srcTable.me.type == TSDB_VIRTUAL_CHILD_TABLE &&
            srcTable.me.own.pOwnTagSchemas != NULL) {
          for (int32_t j = 0; j < srcTable.me.own.nOwnTags; ++j) {
            if (strcmp(srcTable.me.own.pOwnTagSchemas[j].name, curCol) == 0) {
              pSrcSchema = &srcTable.me.own.pOwnTagSchemas[j];
              break;
            }
          }
        }
        if (pSrcSchema != NULL) {
          // An active tag-ref wins over the stored static value: metaAlterTagRef deliberately
          // leaves a virtual child's pre-ref literal in ctbEntry.pTags, so reading the value
          // first would truncate the chain at a stale intermediate hop.
          bool refAdvanced = false;
          if (srcTable.me.type == TSDB_VIRTUAL_CHILD_TABLE && srcTable.me.colRef.pTagRef != NULL) {
            for (int32_t k = 0; k < srcTable.me.colRef.nTagRefs; ++k) {
              SColRef* pNext = &srcTable.me.colRef.pTagRef[k];
              if (pNext->hasRef && pNext->id == pSrcSchema->colId) {
                tagRefSetNextHop(curDb, curTable, curCol, pNext);
                *pAdvanced = true;
                refAdvanced = true;
                break;
              }
            }
          }
          if (!refAdvanced && srcTable.me.ctbEntry.pTags != NULL) {
            code = extractTagValFromStag((STag*)srcTable.me.ctbEntry.pTags, pSrcSchema, ppData, pLen, pResolved);
          }
        }
      }
      pAPI->metaReaderFn.clearReader(&srcSuper);
    }
  } else if (srcTable.me.type == TSDB_NORMAL_TABLE || srcTable.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    // ntb/vntb: tag schema in ntbEntry.schemaTag, owned values in ntbEntry.pTags (STag).
    // active tag-ref wins over a stale static value -- same priority order as the vchild
    // and remote-cfg branches: if a vntb ref tag ever keeps a leftover literal in its
    // STag (meta blob rebuild failure, old-version residue, SET TAG timing), a
    // value-first read would truncate the chain at this hop and return the stale value.
    SSchemaWrapper* pTagSchema = &srcTable.me.ntbEntry.schemaTag;
    for (int32_t j = 0; j < pTagSchema->nCols; ++j) {
      SSchema* pSchema = &pTagSchema->pSchema[j];
      if (strcmp(pSchema->name, curCol) != 0) continue;
      bool refAdvanced = false;
      if (srcTable.me.type == TSDB_VIRTUAL_NORMAL_TABLE && srcTable.me.colRef.pTagRef != NULL) {
        for (int32_t k = 0; k < srcTable.me.colRef.nTagRefs; ++k) {
          SColRef* pNext = &srcTable.me.colRef.pTagRef[k];
          if (pNext->hasRef && pNext->id == pSchema->colId) {
            tagRefSetNextHop(curDb, curTable, curCol, pNext);
            *pAdvanced = true;
            refAdvanced = true;
            break;
          }
        }
      }
      if (!refAdvanced && srcTable.me.ntbEntry.pTags != NULL) {
        code = extractTagValFromStag((STag*)srcTable.me.ntbEntry.pTags, pSchema, ppData, pLen, pResolved);
      }
      break;
    }
  }
  // other entry types (stb/sma/...): DDL validation keeps them out of tag-ref chains;
  // resolve to nothing rather than failing the query.

  pAPI->metaReaderFn.clearReader(&srcTable);
  if (code != TSDB_CODE_SUCCESS) {
    qError("resolveTagRefLocalHop: %s.%s failed, code:%s", curDb, curTable, tstrerror(code));
  }
  return code;
}

static int32_t resolveTagRefChainImpl(SRefChainCtx* pCtx, const char* refDb, const char* refTable,
                           const char* refCol, char** ppData, uint32_t* pLen, bool* pResolved) {
  // NOTE no destination-type parameter on purpose: the DDL type-match gate already
  // keeps source and destination tag types identical, and the value width always comes
  // from the per-hop source schema. Re-add a dst type (and check it) if/when a runtime
  // cross-type guard is ever needed -- a silently ignored parameter invites misuse.
  int32_t code = TSDB_CODE_SUCCESS;
  *ppData = NULL;
  *pLen = 0;
  *pResolved = false;

  char curDb[TSDB_DB_NAME_LEN];
  char curTable[TSDB_TABLE_NAME_LEN];
  char curCol[TSDB_COL_NAME_LEN];
  tstrncpy(curDb, refDb, sizeof(curDb));
  tstrncpy(curTable, refTable, sizeof(curTable));
  tstrncpy(curCol, refCol, sizeof(curCol));

  // Second line of defence: DDL-time checks reject cycles/over-depth, but a later SET TAG
  // re-pointing can still create one at runtime. Linear scan is fine (depth <= 33).
  //
  // UNIFIED DEPTH SEMANTICS -- three walkers of one chain must land on the SAME
  // boundary: this resolver, the parser pre-check (checkRefChainDepthAndCircular,
  // parTranslater.c) and the vnode backstop (metaCheckTagRefChainLocal, metaTable2.c).
  // Operative boundary with TSDB_MAX_VTABLE_REF_DEPTH = 32 (MAX): a legal chain has at
  // most 33 REFERENCE EDGES (34 tables incl. the source table X), the 34th edge is
  // rejected. Counting per site (each starts one step later than the previous):
  //   parser:    starts FROM the first ref target t1, walks depth = 1..MAX+1; following
  //              the 34th edge inside depth = MAX+1 rejects, a terminal reached within
  //              33 edges is legal;
  //   backstop:  seeds the altered table X into visited, walks hop = 0..MAX over
  //              t1..t33 -- identical boundary;
  //   resolver:  receives t1 as its INPUT (X's own edge is the caller's ref, NOT an
  //              iteration), so hop = 0..MAX processes t1..t33 and follows at most 32
  //              edges in-loop -- a 34-edge chain needs a 34th iteration and falls to
  //              REF_DEPTH_EXCEEDED below, same boundary as the other two.
  // visited is sized MAX+2: the loop records at most MAX+1 keys, the extra slot is
  // belt-and-braces only. Any change to one site's counting must be mirrored in the
  // other two -- pinned by test_vtable_tag_ref_depth_boundary.py (33 edges pass /
  // 34th rejected).
  char visited[TSDB_MAX_VTABLE_REF_DEPTH + 2][TSDB_TABLE_FNAME_LEN] = {0};
  int32_t nVisited = 0;

  for (int32_t hop = 0; hop <= TSDB_MAX_VTABLE_REF_DEPTH; ++hop) {
    char key[TSDB_TABLE_FNAME_LEN] = {0};
    (void)snprintf(key, sizeof(key), "%s.%s", curDb, curTable);
    for (int32_t i = 0; i < nVisited; ++i) {
      if (strcmp(visited[i], key) == 0) {
        qError("resolveTagRefChain: circular reference at %s", key);
        return TSDB_CODE_VTABLE_CIRCULAR_REF;
      }
    }
    if (nVisited < (int32_t)(sizeof(visited) / sizeof(visited[0]))) {
      tstrncpy(visited[nVisited++], key, sizeof(visited[0]));
    }

    // local hop first. Any local path that neither resolves nor advances (column absent
    // from the local schema, super entry gone, unsupported entry type) falls through to
    // the remote hop below, and every remote outcome below is a function-level return;
    // the only paths that re-enter this loop (advanced / nextFound) have rewritten
    // curDb/curTable via tagRefSetNextHop. A repeated visited key therefore always means
    // a genuine circular reference, never an unresolved no-progress retry.
    bool advanced = false;
    code = resolveTagRefLocalHop(pCtx, curDb, curTable, curCol, &advanced, ppData, pLen, pResolved);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (*pResolved) return TSDB_CODE_SUCCESS;
    if (advanced) continue;

    // remote hop: table lives on another vnode
    if (pCtx->clientRpc == NULL || pCtx->pMnodeEpSet == NULL) {
      qDebug("resolveTagRefChain: no clientRpc/mnode epset for %s, unresolved", key);
      return TSDB_CODE_SUCCESS;
    }
    STableCfgRsp cfgRsp = {0};
    code = sysTagsFetchRemoteCfg(pCtx, curDb, curTable, &cfgRsp);
    if (code != TSDB_CODE_SUCCESS) {
      tFreeSTableCfgRsp(&cfgRsp);
      if (tagRefSourceGoneCode(code)) {
        // the source table/db is genuinely gone (codes verified against
        // vnodeGetTableCfg -> metaGetTableEntryByName/ByUid -> TSDB_CODE_PAR_TABLE_NOT_EXIST,
        // and the vg lookup's TSDB_CODE_MND_DB_NOT_EXIST): broken chain resolves to NULL,
        // the query must not fail
        return TSDB_CODE_SUCCESS;
      }
      // RPC transport / mnode-vnode outage / corrupt payload: a silently-NULL tag would
      // hide the fault and return a wrong value -- report, mirroring the local hop above
      qError("resolveTagRefChain: remote hop %s failed, code=%s", key, tstrerror(code));
      return code;
    }
    if (cfgRsp.pTags == NULL || cfgRsp.pSchemas == NULL || cfgRsp.numOfTags <= 0) {
      // function-level return -- the chain ends here unresolved (tag reads as NULL);
      // no next hop iteration happens on this path, so curDb/curTable are never
      // re-compared against the visited set
      tFreeSTableCfgRsp(&cfgRsp);
      return TSDB_CODE_SUCCESS;
    }

    bool nextFound = false;
    for (int32_t t = 0; t < cfgRsp.numOfTags; ++t) {
      SSchema* pTagSchema = &cfgRsp.pSchemas[cfgRsp.numOfColumns + t];
      if (strcmp(pTagSchema->name, curCol) != 0) continue;
      // an active tag-ref wins over the stored static value -- same priority as the local
      // hop: the cfg rsp copies a virtual child's ctbEntry.pTags verbatim, including the
      // pre-ref literal metaAlterTagRef deliberately leaves behind, so value-first would
      // truncate the chain at a stale intermediate hop
      if (cfgRsp.pTagRefs != NULL) {
        for (int32_t r = 0; r < cfgRsp.numOfTagRefs; ++r) {
          SColRef* pNext = &cfgRsp.pTagRefs[r];
          if (pNext->hasRef && pNext->id == pTagSchema->colId) {
            tagRefSetNextHop(curDb, curTable, curCol, pNext);
            nextFound = true;
            break;
          }
        }
      }
      if (nextFound) break;
      // no active ref: owned/literal value (a vntb ref tag carries no stored value)
      code = extractTagValFromStag((STag*)cfgRsp.pTags, pTagSchema, ppData, pLen, pResolved);
      break;
    }
    tFreeSTableCfgRsp(&cfgRsp);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (*pResolved) return TSDB_CODE_SUCCESS;
    if (nextFound) continue;

    // tag exists in schema but carries no value and no ref -- treat as broken chain
    return TSDB_CODE_SUCCESS;
  }

  qError("resolveTagRefChain: depth exceeds %d at %s.%s", TSDB_MAX_VTABLE_REF_DEPTH, curDb, curTable);
  return TSDB_CODE_VTABLE_REF_DEPTH_EXCEEDED;
}

int32_t resolveTagRefChain(SRefChainCtx* pCtx, const char* refDb, const char* refTable,
                           const char* refCol, char** ppData, uint32_t* pLen, bool* pResolved) {
  *ppData = NULL;
  *pLen = 0;
  *pResolved = false;
  if (pCtx == NULL || refDb == NULL || refTable == NULL || refCol == NULL) return TSDB_CODE_INVALID_PARA;
  if (pCtx->pQueryTagValueCache == NULL) {
    return resolveTagRefChainImpl(pCtx, refDb, refTable, refCol, ppData, pLen, pResolved);
  }
  SRefTagValueKey key = {0};
  tstrncpy(key.db, refDb, sizeof(key.db));
  tstrncpy(key.table, refTable, sizeof(key.table));
  tstrncpy(key.column, refCol, sizeof(key.column));
  SRefTagValueCacheEntry* pCached = taosHashGet(pCtx->pQueryTagValueCache, &key, sizeof(key));
  if (pCached != NULL) {
    if (pCached->len > 0) {
      *ppData = taosMemoryMalloc(pCached->len);
      if (*ppData == NULL) return terrno;
      memcpy(*ppData, pCached->data, pCached->len);
    }
    *pLen = pCached->len;
    *pResolved = pCached->resolved;
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = resolveTagRefChainImpl(pCtx, refDb, refTable, refCol, ppData, pLen, pResolved);
  if (code == TSDB_CODE_SUCCESS) sysTagsCacheRefValue(pCtx->pQueryTagValueCache, &key, *ppData, *pLen, *pResolved);
  return code;
}

static int32_t sysTagsResolveRefTagVal(const SSysTableScanInfo* pInfo, const SColRef* pRef,
                                       char** ppTagData, uint32_t* pTagLen,
                                       bool* pResolved, uint64_t reqId, SExecTaskInfo* pTaskInfo) {
  void* clientRpc = (pInfo->readHandle.pMsgCb != NULL) ? pInfo->readHandle.pMsgCb->clientRpc : NULL;
  // lazy per-scan caches shared by every chain this scan resolves; on allocation
  // failure the pointers stay NULL and sysTagsFetchRemoteCfg runs uncached
  sysTagsEnsureRefCaches(pInfo);
  // epSet handed over writable on purpose (ctx.pMnodeEpSet is non-const: the RPC layer
  // may refresh the endpoints through it); pInfo's const is the scan-semantics
  // convention already cast away by sysTagsEnsureRefCaches above
  SRefChainCtx ctx = {.vnode = pInfo->readHandle.vnode,
                      .pAPI = pInfo->pAPI,
                      .accountId = pInfo->accountId,
                      .txnId = pInfo->readHandle.txnId,
                      .clientRpc = clientRpc,
                      .pMnodeEpSet = &((SSysTableScanInfo*)pInfo)->epSet,
                      .reqId = reqId,
                      .pTaskInfo = pTaskInfo,
                      .pRefDbVgInfoCache = pInfo->pRefDbVgInfoCache,
                      .pRefTableCfgCache = pInfo->pRefTableCfgCache,
                      .pQueryTagValueCache = pInfo->pRefTagValueCache};
  return resolveTagRefChain(&ctx, pRef->refDbName, pRef->refTableName, pRef->refColName,
                            ppTagData, pTagLen, pResolved);
}

// LOCK CONTRACT: callers MUST NOT hold any meta read/write lock on this
// thread  -  smrSuperTable/smrChildTable must be NOLOCK readers or readers whose
// lock was released via readerReleaseLock (their data stays valid). Rows with
// ref tags route into sysTagsResolveRefTagVal, which acquires its own LOCK
// readers and may fire cross-vnode RPCs; see its contract comment.
// Core ins_tags row filler shared by child tables (schema/values via super table entry) and
// normal/virtual-normal tables (schema/values on the table's own entry). stableName == NULL
// renders the stable_name column as NULL (normal tables have no super table).
// Format the ins_tags.tag_type value exactly as the row builder writes it:
// base type name plus the declared length for NCHAR/VARCHAR-like tags. Shared
// with the whole-entry prefilter so both compare the same string.
static int32_t sysTagTypeString(const SSchema* pTag, char* out, int32_t outLen) {
  int8_t  tagType = pTag->type;
  int32_t bufLen = outLen - VARSTR_HEADER_SIZE;
  int32_t len = snprintf(varDataVal(out), bufLen, "%s", tDataTypes[tagType].name);
  bufLen -= len;
  if (bufLen <= 0) return TSDB_CODE_INVALID_PARA;

  if (tagType == TSDB_DATA_TYPE_NCHAR) {
    len += snprintf(varDataVal(out) + len, bufLen, "(%d)",
                    (int32_t)((pTag->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE));
  } else if (IS_VAR_DATA_TYPE(tagType)) {
    if (IS_STR_DATA_BLOB(tagType)) return TSDB_CODE_BLOB_NOT_SUPPORT_TAG;
    len += snprintf(varDataVal(out) + len, bufLen, "(%d)", (int32_t)(pTag->bytes - VARSTR_HEADER_SIZE));
  }
  varDataSetLen(out, len);
  return TSDB_CODE_SUCCESS;
}

static int32_t sysTableUserTagsFillTags(const SSysTableScanInfo* pInfo, const SSchemaWrapper* pTagSchema,
                                        const STag* pTags, const char* stableName, const SColRef* pTagRefs,
                                        int32_t nTagRefs, const char* dbname, const char* tableName,
                                        int32_t* pNumOfRows, const SSDataBlock* dataBlock, uint64_t reqId,
                                        SExecTaskInfo* pTaskInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char    stableNameBuf[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  if (stableName != NULL) {
    STR_TO_VARSTR(stableNameBuf, stableName);
  }

  int32_t numOfRows = *pNumOfRows;

  int32_t numOfTags = pTagSchema->nCols;
  for (int32_t i = 0; i < numOfTags; ++i) {
    // tag_name pre-filter: this row would be discarded by the block-level
    // filter anyway, and skipping here also avoids the ref-tag resolution
    // (blocking cross-vnode RPC) below.
    if (pInfo->condCols.tag_name > 0) {
      char tagNameBuf[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(tagNameBuf, pTagSchema->pSchema[i].name);
      if (!sysCondKeep(&pInfo->cond, pInfo->condCols.tag_name, tagNameBuf)) continue;
    }

    SColumnInfoData* pColInfoData = NULL;

    // table name
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 0);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, tableName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // database name
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 1);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, dbname, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // super table name (NULL for normal/virtual-normal tables)
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 2);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, stableNameBuf, (stableName == NULL));
    QUERY_CHECK_CODE(code, lino, _end);

    // tag name
    char tagName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(tagName, pTagSchema->pSchema[i].name);
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 3);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, tagName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // tag type
    int8_t tagType = pTagSchema->pSchema[i].type;

    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 4);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    char    tagTypeStr[VARSTR_HEADER_SIZE + 32] = {0};
    code = sysTagTypeString(&pTagSchema->pSchema[i], tagTypeStr, sizeof(tagTypeStr));
    QUERY_CHECK_CODE(code, lino, _end);

    // tag_type pre-filter: compares the exact output-format type string,
    // still ahead of the ref-tag resolution below.
    if (pInfo->condCols.tag_type > 0 && !sysCondKeep(&pInfo->cond, pInfo->condCols.tag_type, tagTypeStr)) {
      continue;
    }

    code = colDataSetVal(pColInfoData, numOfRows, (char*)tagTypeStr, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // tag_value is not projected or referenced by the condition: no value read,
    // no ref resolution (possible cross-vnode RPC), and no string conversion.
    int32_t tagValueColId = sysCondColId(&pInfo->cond, "tag_value");
    if (tagValueColId > 0 && !sysScanNeedCol(pInfo, tagValueColId)) {
      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 5);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);
      ++numOfRows;
      continue;
    }

    STagVal tagVal = {0};
    tagVal.cid = pTagSchema->pSchema[i].colId;
    char*    tagData = NULL;
    uint32_t tagLen = 0;
    bool     tagDataFromRemote = false;

    const SColRef* pMatchedRef = NULL;
    if (pTagRefs != NULL) {
      col_id_t curColId = pTagSchema->pSchema[i].colId;
      for (int32_t r = 0; r < nTagRefs; ++r) {
        if (pTagRefs[r].id == curColId) {
          pMatchedRef = &pTagRefs[r];
          break;
        }
      }
    }

    if (pMatchedRef != NULL && pMatchedRef->hasRef) {
      bool resolved = false;
      code = sysTagsResolveRefTagVal(pInfo, pMatchedRef, &tagData, &tagLen, &resolved, reqId, pTaskInfo);
      QUERY_CHECK_CODE(code, lino, _end);
      if (resolved) {
        tagDataFromRemote = true;
      }
    } else {
      if (tagType == TSDB_DATA_TYPE_JSON) {
        tagData = (char*)pTags;
      } else {
        bool exist = tTagGet((STag*)pTags, &tagVal);
        if (exist) {
          if (tagType == TSDB_DATA_TYPE_GEOMETRY) {
            code = sysTableGetGeomText(tagVal.pData, tagVal.nData, &tagData, &tagLen);
            QUERY_CHECK_CODE(code, lino, _end);
          } else if (tagType == TSDB_DATA_TYPE_VARBINARY) {
            code = taosAscii2Hex(tagVal.pData, tagVal.nData, (void**)&tagData, &tagLen);
            if (code < 0) {
              qError("varbinary for systable failed since %s", tstrerror(code));
            }
          } else if (IS_VAR_DATA_TYPE(tagType)) {
            tagData = (char*)tagVal.pData;
            tagLen = tagVal.nData;
          } else {
            tagData = (char*)&tagVal.i64;
            tagLen = tDataTypes[tagType].bytes;
          }
        }
      }
    }

    char* tagVarChar = NULL;
    if (tagData != NULL) {
      if (IS_STR_DATA_BLOB(tagType)) {
        code = TSDB_CODE_BLOB_NOT_SUPPORT_TAG;
        if (tagDataFromRemote) taosMemoryFreeClear(tagData);
        goto _end;
      }

      if (tagType == TSDB_DATA_TYPE_JSON) {
        char* tagJson = NULL;
        parseTagDatatoJson(tagData, &tagJson, pInfo->charsetCxt);
        if (tagJson == NULL) {
          code = terrno;
          if (tagDataFromRemote) taosMemoryFreeClear(tagData);
          goto _end;
        }
        tagVarChar = taosMemoryMalloc(strlen(tagJson) + VARSTR_HEADER_SIZE);
        if (tagVarChar == NULL) {
          // OOM: the inline frees on the success path below are skipped via _end --
          // release the intermediate JSON string and a remote-fetched payload here
          code = terrno;
          lino = __LINE__;
          taosMemoryFree(tagJson);
          if (tagDataFromRemote) taosMemoryFreeClear(tagData);
          goto _end;
        }
        memcpy(varDataVal(tagVarChar), tagJson, strlen(tagJson));
        varDataSetLen(tagVarChar, strlen(tagJson));
        taosMemoryFree(tagJson);
      } else {
        int32_t bufSize = IS_VAR_DATA_TYPE(tagType) ? (tagLen + VARSTR_HEADER_SIZE)
                                                    : (3 + DBL_MANT_DIG - DBL_MIN_EXP + VARSTR_HEADER_SIZE);
        tagVarChar = taosMemoryCalloc(1, bufSize + 1);
        if (tagVarChar == NULL) {
          // OOM: a remote-fetched payload would be leaked via _end -- release it here
          code = terrno;
          lino = __LINE__;
          if (tagDataFromRemote) taosMemoryFreeClear(tagData);
          goto _end;
        }
        int32_t len = -1;
        if (tagLen > 0)
          convertTagDataToStr(varDataVal(tagVarChar),
                              bufSize + 1 - VARSTR_HEADER_SIZE, tagType,
                              tagData, tagLen, &len, pInfo->charsetCxt);
        else
          len = 0;
        varDataSetLen(tagVarChar, len);
      }
    }
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 5);
    if (pColInfoData == NULL) {
      code = terrno;
      lino = __LINE__;
      // _end only logs -- free in place, mirroring the success-path cleanup below
      // (remote-fetched payload, or the locally converted geometry/varbinary buffer)
      if (tagDataFromRemote) {
        taosMemoryFreeClear(tagData);
      } else {
        if (tagType == TSDB_DATA_TYPE_GEOMETRY || tagType == TSDB_DATA_TYPE_VARBINARY) taosMemoryFreeClear(tagData);
      }
      taosMemoryFree(tagVarChar);
      goto _end;
    }
    code = colDataSetVal(pColInfoData, numOfRows, tagVarChar,
                         (tagData == NULL) || (tagType == TSDB_DATA_TYPE_JSON && tTagIsJsonNull(tagData)));
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      // same in-place cleanup as above: _end must stay a pure logging label
      if (tagDataFromRemote) {
        taosMemoryFreeClear(tagData);
      } else {
        if (tagType == TSDB_DATA_TYPE_GEOMETRY || tagType == TSDB_DATA_TYPE_VARBINARY) taosMemoryFreeClear(tagData);
      }
      taosMemoryFree(tagVarChar);
      goto _end;
    }

    if (tagDataFromRemote) {
      taosMemoryFreeClear(tagData);
    } else {
      if (tagType == TSDB_DATA_TYPE_GEOMETRY || tagType == TSDB_DATA_TYPE_VARBINARY) taosMemoryFreeClear(tagData);
    }
    taosMemoryFree(tagVarChar);
    ++numOfRows;
    ++((SSysTableScanInfo*)pInfo)->nRowsBuilt;
  }

  *pNumOfRows = numOfRows;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Fill one ins_columns row for a single column. extTypeMod is the column's extended
// typeMod (decimal precision/scale), 0 when not available; pColRefEntry is the column's
// origin reference, NULL when the column carries none.
static void sysColTypeString(const SSchema* pColSchema, int32_t extTypeMod, char* out, int32_t outLen) {
  int8_t colType = pColSchema->type;
  SDataType colDataType = {0};
  if (IS_DECIMAL_TYPE(colType)) {
    schemaToRefDataType(pColSchema, extTypeMod, &colDataType);
  }
  int32_t len = snprintf(varDataVal(out), outLen - VARSTR_HEADER_SIZE, "%s", tDataTypes[colType].name);
  int32_t remain = outLen - VARSTR_HEADER_SIZE - len;
  if (colType == TSDB_DATA_TYPE_VARCHAR) {
    len += snprintf(varDataVal(out) + len, remain, "(%d)", (int32_t)(pColSchema->bytes - VARSTR_HEADER_SIZE));
  } else if (colType == TSDB_DATA_TYPE_NCHAR) {
    len += snprintf(varDataVal(out) + len, remain, "(%d)",
                    (int32_t)((pColSchema->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE));
  } else if (IS_DECIMAL_TYPE(colType) && colDataType.precision > 0) {
    len += snprintf(varDataVal(out) + len, remain, "(%d,%d)", colDataType.precision, colDataType.scale);
  }
  varDataSetLen(out, len);
}

static bool sysColKeep(const SSysTableScanInfo* pInfo, const SSchema* pCol, int32_t extTypeMod,
                        bool colTypeIsString) {
  if (pInfo->condDisabled || pInfo->cond.nUnits == 0) return true;
  const SSysCondColMap* c = &pInfo->condCols;
  if (c->col_name > 0) {
    char name[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(name, pCol->name);
    if (!sysCondKeep(&pInfo->cond, c->col_name, name)) return false;
  }
  if (c->col_id > 0) {
    int32_t colId = pCol->colId;
    if (!sysCondKeep(&pInfo->cond, c->col_id, &colId)) return false;
  }
  if (colTypeIsString && c->col_type > 0) {
    char type[64 + VARSTR_HEADER_SIZE] = {0};
    sysColTypeString(pCol, extTypeMod, type, sizeof(type));
    if (!sysCondKeep(&pInfo->cond, c->col_type, type)) return false;
  }
  // ins_virtual_child_columns.col_type is a numeric 0/1 column, not a type
  // string; leave it to the block-level filter (colTypeIsString == false).
  return true;
}

// Whole-entry prefilter for ins_columns: true when at least one column of the
// table's schema can satisfy the extracted col_name / col_id / col_type units,
// i.e. the table may still produce a row. Reuses the per-column predicate of
// the row builder, so a skip can never contradict the block filter; it only
// avoids building rows for a table where every row would fail.
static bool sysColArrayMayKeep(const SSysTableScanInfo* pInfo, const SSchema* pColumns, int32_t nCols,
                               const SExtSchema* pExt) {
  if (pInfo->condDisabled || pInfo->cond.nUnits == 0) return true;
  const SSysCondColMap* c = &pInfo->condCols;
  if (c->col_name == 0 && c->col_id == 0 && c->col_type == 0) return true;
  if (pColumns == NULL || nCols <= 0) return true;
  for (int32_t i = 0; i < nCols; ++i) {
    int32_t extTypeMod = (pExt != NULL) ? pExt[i].typeMod : 0;
    if (sysColKeep(pInfo, &pColumns[i], extTypeMod, true)) return true;
  }
  return false;
}

static bool sysColsMayKeepEntry(const SSysTableScanInfo* pInfo, const SSchemaWrapper* pSchema,
                                const SExtSchema* pExtSchema) {
  if (pSchema == NULL) return true;
  return sysColArrayMayKeep(pInfo, pSchema->pSchema, pSchema->nCols, pExtSchema);
}

static bool sysOwnColsMayKeepEntry(const SSysTableScanInfo* pInfo, const SVChildOwnSchema* pOwn) {
  if (pOwn == NULL || pOwn->nOwnCols <= 0) return true;
  return sysColArrayMayKeep(pInfo, pOwn->pOwnColSchemas, pOwn->nOwnCols, pOwn->pOwnColExtSchemas);
}

// Whole-entry prefilter for ins_tags: a row exists per tag, so an entry whose
// tag schema has no tag satisfying the extracted tag_name / tag_type units can
// produce no matching row. tag_value has no extracted unit (value semantics
// stay with the block filter), so it never affects the skip.
static bool sysTagArrayMayKeep(const SSysTableScanInfo* pInfo, const SSchema* pTags, int32_t nTags) {
  if (pInfo->condDisabled || pInfo->cond.nUnits == 0) return true;
  const SSysCondColMap* c = &pInfo->condCols;
  if (c->tag_name == 0 && c->tag_type == 0) return true;
  if (pTags == NULL || nTags <= 0) return true;
  for (int32_t i = 0; i < nTags; ++i) {
    bool ok = true;
    if (c->tag_name > 0) {
      char name[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(name, pTags[i].name);
      if (!sysCondKeep(&pInfo->cond, c->tag_name, name)) ok = false;
    }
    if (ok && c->tag_type > 0) {
      char type[VARSTR_HEADER_SIZE + 32] = {0};
      if (sysTagTypeString(&pTags[i], type, sizeof(type)) != TSDB_CODE_SUCCESS ||
          !sysCondKeep(&pInfo->cond, c->tag_type, type)) {
        ok = false;
      }
    }
    if (ok) return true;
  }
  return false;
}

static bool sysTagsMayKeepEntry(const SSysTableScanInfo* pInfo, const SSchemaWrapper* pTagSchema) {
  if (pTagSchema == NULL) return true;
  return sysTagArrayMayKeep(pInfo, pTagSchema->pSchema, pTagSchema->nCols);
}

static bool sysOwnTagsMayKeepEntry(const SSysTableScanInfo* pInfo, const SVChildOwnSchema* pOwn) {
  if (pOwn == NULL || pOwn->nOwnTags <= 0) return true;
  return sysTagArrayMayKeep(pInfo, pOwn->pOwnTagSchemas, pOwn->nOwnTags);
}

// Cursor entryFilter: veto a child entry from uid.idx alone, before its table.db
// record is read. A physical child has no schema of its own, so when the parent
// super table cannot satisfy the extracted col_* / tag_* units the child can
// produce no matching row. Virtual super tables are exempt: their children may
// own extra columns/tags that are only visible in the child record itself.
static bool sysSchemaSkipEntryFilter(void* arg, tb_uid_t uid, tb_uid_t suid) {
  SSysTableScanInfo* pInfo = arg;
  if (pInfo == NULL || pInfo->condDisabled || pInfo->pAPI == NULL ||
      pInfo->schemaSkipMode == SYS_SCHEMA_SKIP_OFF) {
    return false;
  }

  // Children of one super table are normally adjacent in uid order; reuse the
  // previous verdict so only the first child pays the summary-cache lookup.
  if (pInfo->schemaSkipLastVerdict >= 0 && suid == pInfo->schemaSkipLastSuid) {
    return pInfo->schemaSkipLastVerdict != 0;
  }

  const SSysStbBrief* pBrief = NULL;
  uint32_t need = (pInfo->schemaSkipMode == SYS_SCHEMA_SKIP_COLS) ? (SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA)
                                                                  : (SYS_BRIEF_BASE | SYS_BRIEF_TAG_SCHEMA);
  int32_t code = sysStbBriefGet(pInfo, pInfo->pAPI, suid, need, META_READER_NOLOCK, &pBrief);
  if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
    // Let the normal path report/skip the child; a veto needs positive proof.
    return false;
  }
  bool veto = false;
  if ((pBrief->flags & META_ENTRY_FLAG_VIRTUAL) == 0) {
    if (pInfo->schemaSkipMode == SYS_SCHEMA_SKIP_COLS) {
      veto = !sysColsMayKeepEntry(pInfo, pBrief->pRowSchema, pBrief->pExtSchemas);
    } else {
      veto = !sysTagsMayKeepEntry(pInfo, pBrief->pTagSchema);
    }
  }
  pInfo->schemaSkipLastSuid = suid;
  pInfo->schemaSkipLastVerdict = veto ? 1 : 0;
  return veto;
}

static int32_t sysTableUserColsFillOneCol(const char* dbname, int32_t* pNumOfRows, const SSDataBlock* dataBlock,
                                          char* tName, const SSchema* pColSchema, int32_t extTypeMod, char* tableType,
                                          const SColRef* pColRefEntry, const SReferenceEntry* pReference) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t numOfRows = *pNumOfRows;

  SColumnInfoData* pColInfoData = NULL;

  // table name
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 0);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, tName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // database name
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 1);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, dbname, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 2);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, tableType, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col name
  char colName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(colName, pColSchema->name);
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 3);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, colName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col type
  int8_t colType = pColSchema->type;
  SDataType colDataType = {0};
  if (IS_DECIMAL_TYPE(colType)) {
    schemaToRefDataType(pColSchema, extTypeMod, &colDataType);
  }
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 4);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  int32_t colStrBufflen = 32;
  char    colTypeStr[VARSTR_HEADER_SIZE + 32];
  int     colTypeLen = snprintf(varDataVal(colTypeStr), colStrBufflen, "%s", tDataTypes[colType].name);
  colStrBufflen -= colTypeLen;
  if (colStrBufflen <= 0) {
    code = TSDB_CODE_INVALID_PARA;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  if (colType == TSDB_DATA_TYPE_VARCHAR) {
    colTypeLen += snprintf(varDataVal(colTypeStr) + colTypeLen, colStrBufflen, "(%d)",
                           (int32_t)(pColSchema->bytes - VARSTR_HEADER_SIZE));
  } else if (colType == TSDB_DATA_TYPE_NCHAR) {
    colTypeLen += snprintf(varDataVal(colTypeStr) + colTypeLen, colStrBufflen, "(%d)",
                           (int32_t)((pColSchema->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE));
  } else if (IS_DECIMAL_TYPE(colType)) {
    if (colDataType.precision > 0) {
      colTypeLen += snprintf(varDataVal(colTypeStr) + colTypeLen, sizeof(colTypeStr) - colTypeLen - VARSTR_HEADER_SIZE,
                             "(%d,%d)", colDataType.precision, colDataType.scale);
    }
  }
  varDataSetLen(colTypeStr, colTypeLen);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)colTypeStr, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col length
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 5);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (const char*)&pColSchema->bytes, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col precision
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 6);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  if (IS_DECIMAL_TYPE(colType) && colDataType.precision > 0) {
    int32_t precision = colDataType.precision;
    code = colDataSetVal(pColInfoData, numOfRows, (const char*)&precision, false);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfoData, numOfRows);
  }

  // col scale
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 7);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  if (IS_DECIMAL_TYPE(colType) && colDataType.precision > 0) {
    int32_t scale = colDataType.scale;
    code = colDataSetVal(pColInfoData, numOfRows, (const char*)&scale, false);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfoData, numOfRows);
  }

  // col nullable
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 8);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  colDataSetNULL(pColInfoData, numOfRows);

  // col data source
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 9);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  if (!pColRefEntry || !pColRefEntry->hasRef) {
    colDataSetNULL(pColInfoData, numOfRows);
  } else {
    char refColName[TSDB_EXT_SOURCE_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_DB_NAME_LEN +
                     TSDB_NAME_DELIMITER_LEN * 2 + TSDB_COL_FNAME_LEN + VARSTR_HEADER_SIZE + 1] = {0};
    char tmpColName[TSDB_EXT_SOURCE_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_DB_NAME_LEN +
                     TSDB_NAME_DELIMITER_LEN * 2 + TSDB_COL_FNAME_LEN + 1] = {0};

    TSlice refColNameBuf = {0};
    sliceInit(&refColNameBuf, tmpColName, sizeof(tmpColName));

    if (pColRefEntry->refSourceName[0] != '\0') {
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pColRefEntry->refSourceName, strlen(pColRefEntry->refSourceName)),
                       lino, _end);
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    }
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pColRefEntry->refDbName, strlen(pColRefEntry->refDbName)),
                     lino, _end);
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);

    // Render the schema whenever the reference carries one: SQL Server stores
    // it only when the path named it, PostgreSQL stores its creation-time
    // default.  Omitting it would make a five-part SQL Server reference
    // re-parse with the database segment read as a schema.
    if (pColRefEntry->refSchemaName[0] != '\0') {
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pColRefEntry->refSchemaName, strlen(pColRefEntry->refSchemaName)),
                       lino, _end);
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    }

    QUERY_CHECK_CODE(
        sliceAppend(&refColNameBuf, pColRefEntry->refTableName, strlen(pColRefEntry->refTableName)), lino,
        _end);

    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    QUERY_CHECK_CODE(
        sliceAppend(&refColNameBuf, pColRefEntry->refColName, strlen(pColRefEntry->refColName)), lino,
        _end);

    if (pReference != NULL) {
      int32_t displayCapacity = pColInfoData->info.bytes - VARSTR_HEADER_SIZE + 1;
      if (displayCapacity > sizeof(tmpColName)) displayCapacity = sizeof(tmpColName);
      code = nodesFormatReferenceSource(pColRefEntry, pReference, tmpColName, displayCapacity);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    STR_TO_VARSTR(refColName, tmpColName);

    code = colDataSetVal(pColInfoData, numOfRows, (char*)refColName, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  // col id
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 10);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (const char*)&pColSchema->colId, false);
  QUERY_CHECK_CODE(code, lino, _end);

  *pNumOfRows = numOfRows + 1;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t sysTableUserTagsFillOneTableTags(const SSysTableScanInfo* pInfo, const SSysStbBrief* pBrief,
                                                SMetaReader* smrChildTable, const char* dbname, const char* tableName,
                                                int32_t* pNumOfRows, const SSDataBlock* dataBlock,
                                                uint64_t reqId, SExecTaskInfo* pTaskInfo) {
  bool isVirtualChild = (smrChildTable->me.type == TSDB_VIRTUAL_CHILD_TABLE);
  int32_t code = sysTableUserTagsFillTags(pInfo, pBrief->pTagSchema,
                                          (const STag*)smrChildTable->me.ctbEntry.pTags, pBrief->name,
                                          isVirtualChild ? smrChildTable->me.colRef.pTagRef : NULL,
                                          isVirtualChild ? smrChildTable->me.colRef.nTagRefs : 0, dbname, tableName,
                                          pNumOfRows, dataBlock, reqId, pTaskInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  // vchild own (extension) tags: schema lives on the child entry, appended after the vstb tags;
  // literal values share the ctbEntry.pTags blob (by cid) and refs live in the same sparse
  // colRef.pTagRef array (own tag colIds start at TSDB_VCHILD_OWN_COL_ID_BASE, never colliding
  // with vstb tag colIds)
  const SVChildOwnSchema* pOwn = &smrChildTable->me.own;
  if (isVirtualChild && pOwn->nOwnTags > 0) {
    SSchemaWrapper ownTagSchema = {.nCols = pOwn->nOwnTags, .pSchema = pOwn->pOwnTagSchemas};
    code = sysTableUserTagsFillTags(pInfo, &ownTagSchema, (const STag*)smrChildTable->me.ctbEntry.pTags,
                                    pBrief->name, smrChildTable->me.colRef.pTagRef,
                                    smrChildTable->me.colRef.nTagRefs, dbname, tableName, pNumOfRows, dataBlock,
                                    reqId, pTaskInfo);
  }
  return code;
}

// Normal/virtual-normal table variant: tag schema and values live on the table's own entry
// (no super table, stable_name is NULL). vntb tag-refs resolve exactly like virtual-child refs.
static int32_t sysTableUserTagsFillNtbTags(const SSysTableScanInfo* pInfo, const SMetaEntry* pEntry,
                                           const char* dbname, const char* tableName, int32_t* pNumOfRows,
                                           const SSDataBlock* dataBlock, uint64_t reqId,
                                           SExecTaskInfo* pTaskInfo) {
  bool isVirtualNtb = (pEntry->type == TSDB_VIRTUAL_NORMAL_TABLE);
  return sysTableUserTagsFillTags(pInfo, &pEntry->ntbEntry.schemaTag, (const STag*)pEntry->ntbEntry.pTags, NULL,
                                  isVirtualNtb ? pEntry->colRef.pTagRef : NULL,
                                  isVirtualNtb ? pEntry->colRef.nTagRefs : 0, dbname, tableName, pNumOfRows,
                                  dataBlock, reqId, pTaskInfo);
}

// Number of columns a user can see: the hidden RECORD_RECV_TIME column is internal and always last.
static int32_t sysTableVisibleNumOfCols(const SSchemaWrapper* pSchema) {
  if (pSchema == NULL) return 0;
  int32_t n = pSchema->nCols;
  if (pSchema->pSchema != NULL && HAS_RECV_TIME_COL(pSchema->pSchema, n)) n--;
  return n;
}

static int32_t sysTableUserColsFillOneTableCols(const SSysTableScanInfo* pInfo, const char* dbname, int32_t* pNumOfRows,
                                                const SSDataBlock* dataBlock, char* tName, SSchemaWrapper* schemaRow,
                                                SExtSchema* extSchemaRow, char* tableType, SColRefWrapper* colRef,
                                                const SVChildOwnSchema* pOwn, const SVtableReferenceExt* pReferenceExt) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (schemaRow == NULL) {
    qError("sysTableUserColsFillOneTableCols schemaRow is NULL");
    return TSDB_CODE_SUCCESS;
  }

  int32_t colSourceColId = sysCondColId(&pInfo->cond, "col_source");
  bool    needColSource = !(colSourceColId > 0 && !sysScanNeedCol(pInfo, colSourceColId));
  int32_t numOfCols = schemaRow->nCols;
  // the hidden RECORD_RECV_TIME column is internal and always last: never list it in ins_columns
  if (HAS_RECV_TIME_COL(schemaRow->pSchema, numOfCols)) {
    numOfCols--;
  }
  for (int32_t i = 0; i < numOfCols; ++i) {
    if (!sysColKeep(pInfo, &schemaRow->pSchema[i], extSchemaRow ? extSchemaRow[i].typeMod : 0, true)) continue;
    // A virtual child's persisted bindings can be shorter than the super table schema (never read past them).
    const SColRef* pColRefEntry = (colRef != NULL && colRef->pColRef != NULL && i < colRef->nCols) ? &colRef->pColRef[i] : NULL;
    code = sysTableUserColsFillOneCol(dbname, pNumOfRows, dataBlock, tName, &schemaRow->pSchema[i],
                                      extSchemaRow ? extSchemaRow[i].typeMod : 0, tableType, pColRefEntry,
                                      needColSource ? tVtableReferenceForColumn(pReferenceExt, schemaRow->pSchema[i].colId)
                                                    : NULL);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  // vchild own (extension) columns: schema + origin refs live on the child entry itself,
  // appended after the vstb columns. Own columns always carry a reference. An own column's
  // decimal typeMod (precision/scale) comes from the child's own-col ext array, parallel to
  // pOwnColSchemas; pass it so ins_columns reports DECIMAL(p,s) instead of a bare DECIMAL.
  if (pOwn != NULL) {
    for (int32_t i = 0; i < pOwn->nOwnCols; ++i) {
      int32_t ownTypeMod = (pOwn->pOwnColExtSchemas != NULL) ? pOwn->pOwnColExtSchemas[i].typeMod : 0;
      if (!sysColKeep(pInfo, &pOwn->pOwnColSchemas[i], ownTypeMod, true)) continue;
      code = sysTableUserColsFillOneCol(dbname, pNumOfRows, dataBlock, tName, &pOwn->pOwnColSchemas[i], ownTypeMod,
                                        tableType, &pOwn->pOwnColRefs[i],
                                        needColSource ? tVtableReferenceForColumn(pReferenceExt, pOwn->pOwnColSchemas[i].colId)
                                                      : NULL);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int8_t sysVctbSourceType(const SColRef* pRef) {
  if (pRef == NULL || pRef->refSourceName[0] == '\0') {
    return VCTB_SOURCE_LOCAL;
  }
  return pRef->refSchemaName[0] == '\0' ? VCTB_SOURCE_EXTERNAL : VCTB_SOURCE_EXTERNAL_WITH_SCHEMA;
}

/*
 * Fill one `ins_vc_cols` row for one virtual-table column.
 *
 * @param dbname     database name in varstr format
 * @param pNumOfRows current output row counter
 * @param dataBlock  temporary system-table block
 * @param tName      virtual table name in varstr format
 * @param stName     virtual stable name in varstr format
 * @param schemaRow  schema wrapper of the virtual table column source
 * @param colRef     virtual table column reference wrapper
 * @param uid        virtual table uid
 * @param vgId       vnode id of the current virtual table
 * @param colIdx     target column index inside schemaRow/colRef
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code
 */
static int32_t sysTableUserColsFillOneVirtualTableCol(const char* dbname, int32_t* pNumOfRows,
                                                      const SSDataBlock* dataBlock, char* tName, char* stName,
                                                      SSchemaWrapper* schemaRow, SColRefWrapper* colRef, tb_uid_t uid,
                                                      int32_t vgId, int32_t colIdx) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (schemaRow == NULL) {
    qError("sysTableUserColsFillOneVirtualTableCol schemaRow is NULL");
    return TSDB_CODE_SUCCESS;
  }
  if (colIdx < 0 || colIdx >= schemaRow->nCols) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t          numOfRows = *pNumOfRows;
  SColumnInfoData* pColInfoData = NULL;

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 0);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, tName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 1);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, stName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 2);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, dbname, false);
  QUERY_CHECK_CODE(code, lino, _end);

  char colName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(colName, schemaRow->pSchema[colIdx].name);
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 3);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, colName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 4);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&uid, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 5);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  const SColRef* pRefEntry = colRef && colRef->pColRef[colIdx].hasRef ? &colRef->pColRef[colIdx] : NULL;
  const int8_t   sourceType = sysVctbSourceType(pRefEntry);
  if (!pRefEntry) {
    colDataSetNULL(pColInfoData, numOfRows);
  } else {
    code = colDataSetVal(pColInfoData, numOfRows, (const char*)&pRefEntry->id, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 6);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  if (!pRefEntry) {
    colDataSetNULL(pColInfoData, numOfRows);
  } else {
    char   refColName[TSDB_EXT_SOURCE_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_DB_NAME_LEN +
                      TSDB_NAME_DELIMITER_LEN * 2 + TSDB_COL_FNAME_LEN + VARSTR_HEADER_SIZE + 1] = {0};
    char   tmpColName[TSDB_EXT_SOURCE_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_DB_NAME_LEN +
                      TSDB_NAME_DELIMITER_LEN * 2 + TSDB_COL_FNAME_LEN + 1] = {0};
    TSlice refColNameBuf = {0};

    sliceInit(&refColNameBuf, tmpColName, sizeof(tmpColName));
    if (sourceType != VCTB_SOURCE_LOCAL) {
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pRefEntry->refSourceName, strlen(pRefEntry->refSourceName)),
                       lino, _end);
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    }
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pRefEntry->refDbName, strlen(pRefEntry->refDbName)), lino, _end);
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    // Schema is rendered whenever the reference carries one (same rule as
    // sysTableUserColsFillOneCol above).
    if (pRefEntry->refSchemaName[0] != '\0') {
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pRefEntry->refSchemaName, strlen(pRefEntry->refSchemaName)),
                       lino, _end);
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    }
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pRefEntry->refTableName, strlen(pRefEntry->refTableName)), lino,
                     _end);
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pRefEntry->refColName, strlen(pRefEntry->refColName)), lino, _end);
    STR_TO_VARSTR(refColName, tmpColName);

    code = colDataSetVal(pColInfoData, numOfRows, (char*)refColName, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 7);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&vgId, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 8);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  int32_t refVersion = colRef ? colRef->version : 0;
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&refVersion, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col type: 0=column ref, 1=tag ref
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 9);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  int32_t colType = 0;
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&colType, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 10);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (const char*)&sourceType, false);
  QUERY_CHECK_CODE(code, lino, _end);

  *pNumOfRows = numOfRows + 1;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Fill one tag-ref row for ins_vc_cols. Same schema as column-ref rows but with colType=1.
static int32_t sysTableUserColsFillOneVirtualTableTagRef(const char* dbname, int32_t* pNumOfRows,
                                                         const SSDataBlock* dataBlock, char* tName, char* stName,
                                                         const SColRef* pTagRef, const char* tagName, tb_uid_t uid,
                                                         int32_t vgId, int32_t refVersion) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (pTagRef == NULL || !pTagRef->hasRef) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t          numOfRows = *pNumOfRows;
  SColumnInfoData* pColInfoData = NULL;

  // 0: tableName
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 0);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, tName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // 1: stableName
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 1);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, stName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // 2: dbName
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 2);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, dbname, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // 3: colName (tag name)
  char colName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(colName, tagName);
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 3);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, colName, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // 4: uid
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 4);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&uid, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // 5: colId
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 5);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  int32_t tagId = pTagRef->id;
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&tagId, false);
  QUERY_CHECK_CODE(code, lino, _end);

  const int8_t sourceType = sysVctbSourceType(pTagRef);
  // 6: refColName (format "[source.]db.[schema.]table.col")
  {
    char   refColName[TSDB_EXT_SOURCE_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_DB_NAME_LEN +
                    TSDB_NAME_DELIMITER_LEN * 2 + TSDB_COL_FNAME_LEN + VARSTR_HEADER_SIZE + 1] = {0};
    char   tmpColName[sizeof(refColName) - VARSTR_HEADER_SIZE] = {0};
    TSlice refColNameBuf = {0};

    sliceInit(&refColNameBuf, tmpColName, sizeof(tmpColName));
    if (sourceType != VCTB_SOURCE_LOCAL) {
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pTagRef->refSourceName, strlen(pTagRef->refSourceName)), lino, _end);
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    }
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pTagRef->refDbName, strlen(pTagRef->refDbName)), lino, _end);
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    // Schema is rendered whenever the reference carries one (same rule as
    // sysTableUserColsFillOneCol above).
    if (pTagRef->refSchemaName[0] != '\0') {
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pTagRef->refSchemaName, strlen(pTagRef->refSchemaName)), lino,
                       _end);
      QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    }
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pTagRef->refTableName, strlen(pTagRef->refTableName)), lino, _end);
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, ".", 1), lino, _end);
    QUERY_CHECK_CODE(sliceAppend(&refColNameBuf, pTagRef->refColName, strlen(pTagRef->refColName)), lino, _end);
    STR_TO_VARSTR(refColName, tmpColName);

    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 6);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)refColName, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  // 7: vgId
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 7);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&vgId, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // 8: refVersion
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 8);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&refVersion, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // 9: colType = 1 (tag ref)
  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 9);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  int32_t colType = 1;
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&colType, false);
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(dataBlock->pDataBlock, 10);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, numOfRows, (const char*)&sourceType, false);
  QUERY_CHECK_CODE(code, lino, _end);

  *pNumOfRows = numOfRows + 1;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t sysTableUserColsFillOneVirtualTableCols(const SSysTableScanInfo* pInfo, const char* dbname,
                                                       int32_t* pNumOfRows, const SSDataBlock* dataBlock, char* tName,
                                                       char* stName, SSchemaWrapper* schemaRow, char* tableType,
                                                       SColRefWrapper* colRef, const SVChildOwnSchema* pOwn,
                                                       tb_uid_t uid, int32_t vgId) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  TAOS_UNUSED(pInfo);
  TAOS_UNUSED(tableType);

  if (schemaRow == NULL) {
    qError("sysTableUserColsFillOneTableCols schemaRow is NULL");
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < schemaRow->nCols; ++i) {
    if (!sysColKeep(pInfo, &schemaRow->pSchema[i], 0, false)) continue;
    code = sysTableUserColsFillOneVirtualTableCol(dbname, pNumOfRows, dataBlock, tName, stName, schemaRow, colRef,
                                                  uid, vgId, i);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (pOwn != NULL && pOwn->nOwnCols > 0) {
    SSchemaWrapper ownSchema = {.nCols = pOwn->nOwnCols, .pSchema = pOwn->pOwnColSchemas};
    SColRefWrapper ownRefs = {.nCols = pOwn->nOwnCols, .version = colRef->version, .pColRef = pOwn->pOwnColRefs};
    for (int32_t i = 0; i < pOwn->nOwnCols; ++i) {
      int32_t ownTypeMod = (pOwn->pOwnColExtSchemas != NULL) ? pOwn->pOwnColExtSchemas[i].typeMod : 0;
      if (!sysColKeep(pInfo, &pOwn->pOwnColSchemas[i], ownTypeMod, false)) continue;
      code = sysTableUserColsFillOneVirtualTableCol(dbname, pNumOfRows, dataBlock, tName, stName, &ownSchema, &ownRefs,
                                                    uid, vgId, i);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  // Emit tag-ref rows (colType=1) for DynQueryCtrl to resolve referenced tags.
  if (colRef != NULL && colRef->pTagRef != NULL) {
    int32_t     refVersion = colRef->version;
    for (int32_t i = 0; i < colRef->nTagRefs; ++i) {
      if (colRef->pTagRef[i].hasRef) {
        if (pInfo->condCols.col_name > 0) {
          char tagNameBuf[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
          STR_TO_VARSTR(tagNameBuf, colRef->pTagRef[i].colName);
          if (!sysCondKeep(&pInfo->cond, pInfo->condCols.col_name, tagNameBuf)) continue;
        }
        code =
            sysTableUserColsFillOneVirtualTableTagRef(dbname, pNumOfRows, dataBlock, tName, stName, &colRef->pTagRef[i],
                                                      colRef->pTagRef[i].colName, uid, vgId, refVersion);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/*
 * Release layered vc-cols request state cached on one systable scan operator.
 *
 * @param pInfo systable scan runtime info
 *
 * @return none
 */
static void destroySysTableScanVtbRefReqs(SSysTableScanInfo* pInfo) {
  if (pInfo->pVtbRefReqs != NULL) {
    taosArrayDestroy(pInfo->pVtbRefReqs);
    pInfo->pVtbRefReqs = NULL;
  }
  pInfo->vtbRefReqIdx = 0;
}

/*
 * Find the schema index for one requested virtual-table column.
 *
 * @param schemaRow schema wrapper to search
 * @param colName   requested column name
 * @param pColIdx   output schema index
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code
 */
static int32_t findVirtualTableColIndex(const SSchemaWrapper* schemaRow, const char* colName, int32_t* pColIdx) {
  for (int32_t i = 0; i < schemaRow->nCols; ++i) {
    if (strcmp(schemaRow->pSchema[i].name, colName) == 0) {
      *pColIdx = i;
      return TSDB_CODE_SUCCESS;
    }
  }

  return TSDB_CODE_PAR_INVALID_REF_COLUMN;
}

void reportStreamAlignMissingSource(SExecTaskInfo* task, const char* virtualColName, const char* dbName,
                                    const char* tbName, const char* colName) {
  if (colName != NULL) {
    tsnprintf(task->extErrMsg, sizeof(task->extErrMsg),
              "Stream TIME_ALIGN virtual column %s references missing source column %s.%s.%s", virtualColName, dbName,
              tbName, colName);
  } else {
    tsnprintf(task->extErrMsg, sizeof(task->extErrMsg),
              "Stream TIME_ALIGN virtual column %s references missing source table %s.%s", virtualColName, dbName,
              tbName);
  }
  qError("%s, %s", GET_TASKID(task), task->extErrMsg);
}

/*
 * Fill one requested virtual-table column row for layered vc-cols lookup.
 *
 * @param pOperator dyn-layer systable scan operator
 * @param pReq      one requested table/column lookup
 * @param dataBlock temporary result block
 * @param pNumOfRows current output row counter
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code
 */
static bool vtbRefColExistsInSchema(SSchema* pSchemas, int32_t numOfCols, int32_t numOfTags, const char* colName);

static int32_t sysTableScanFillRequestedVirtualTableCol(SOperatorInfo* pOperator, const SSysTableScanVtbRefReq* pReq,
                                                        const char* virtualColName, const SSDataBlock* dataBlock,
                                                        int32_t* pNumOfRows) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SMetaReader        smrTable = {0};
  SMetaReader        smrSuperTable = {0};
  bool               smrTableInited = false;
  bool               smrSuperTableInited = false;
  SSchemaWrapper*    schemaRow = NULL;
  SColRefWrapper*    colRef = NULL;
  int32_t            colIdx = -1;
  char               dbname[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char               tableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char               stableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};

  pAPI->metaReaderFn.initReader(&smrTable, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
  smrTableInited = true;
  code = pAPI->metaReaderFn.getTableEntryByName(&smrTable, pReq->tbName);
  if (code == TSDB_CODE_TDB_TABLE_NOT_EXIST || code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
    // This fill only serves virtual-table ref resolution, so a missing table
    // here is by construction a broken vtable dependency: upgrade to the
    // dedicated code so clients can tell it from a plain missing table, and
    // name the missing source in the client-visible detail text.
    if (virtualColName) {
      reportStreamAlignMissingSource(pTaskInfo, virtualColName, pReq->dbName, pReq->tbName, NULL);
    } else {
      qError(
          "virtual table ref resolution failed since source table %s.%s (col %s) does not exist, code:%s; "
          "run SHOW VTABLE VALIDATE for details",
          pReq->dbName, pReq->tbName, pReq->colName, tstrerror(code));
      (void)snprintf(pTaskInfo->extErrMsg, sizeof(pTaskInfo->extErrMsg), "%s: %s.%s",
                     tstrerror(TSDB_CODE_VTABLE_SRC_TABLE_NOT_EXIST), pReq->dbName, pReq->tbName);
    }
    code = TSDB_CODE_VTABLE_SRC_TABLE_NOT_EXIST;
  }
  QUERY_CHECK_CODE(code, lino, _return);

  if (smrTable.me.type != TSDB_VIRTUAL_NORMAL_TABLE && smrTable.me.type != TSDB_VIRTUAL_CHILD_TABLE) {
    // Physical terminal of the ref chain. The requested column must still
    // exist on it: a dropped source column is otherwise silently read back as
    // NULLs by the source scan instead of failing the query.
    SSchemaWrapper* pRowSchema = NULL;
    SSchemaWrapper* pTagSchema = NULL;
    if (smrTable.me.type == TSDB_NORMAL_TABLE) {
      pRowSchema = &smrTable.me.ntbEntry.schemaRow;
      pTagSchema = &smrTable.me.ntbEntry.schemaTag;
    } else if (smrTable.me.type == TSDB_SUPER_TABLE) {
      pRowSchema = &smrTable.me.stbEntry.schemaRow;
      pTagSchema = &smrTable.me.stbEntry.schemaTag;
    } else if (smrTable.me.type == TSDB_CHILD_TABLE) {
      // smrTable already holds the meta read lock; re-acquiring META_READER_LOCK here would self-deadlock
      // (non-recursive writer-priority rwlock vs. a waiting writer). Rely on smrTable's held lock.
      pAPI->metaReaderFn.initReader(&smrSuperTable, pInfo->readHandle.vnode, META_READER_NOLOCK, &pAPI->metaFn,
                                    pInfo->readHandle.txnId);
      smrSuperTableInited = true;
      code = pAPI->metaReaderFn.getTableEntryByUid(&smrSuperTable, smrTable.me.ctbEntry.suid);
      QUERY_CHECK_CODE(code, lino, _return);
      pRowSchema = &smrSuperTable.me.stbEntry.schemaRow;
      pTagSchema = &smrSuperTable.me.stbEntry.schemaTag;
    }
    if (pRowSchema != NULL && pRowSchema->pSchema != NULL) {
      bool found = vtbRefColExistsInSchema(pRowSchema->pSchema, pRowSchema->nCols, 0, pReq->colName);
      if (!found && pTagSchema != NULL && pTagSchema->pSchema != NULL && pTagSchema->nCols > 0) {
        found = vtbRefColExistsInSchema(pTagSchema->pSchema, pTagSchema->nCols, 0, pReq->colName);
      }
      if (!found) {
        if (virtualColName != NULL) {
          reportStreamAlignMissingSource(pTaskInfo, virtualColName, pReq->dbName, pReq->tbName, pReq->colName);
        } else {
          qError(
              "virtual table ref resolution failed since source column %s.%s.%s not found; "
              "run SHOW VTABLE VALIDATE for details",
              pReq->dbName, pReq->tbName, pReq->colName);
          (void)snprintf(pTaskInfo->extErrMsg, sizeof(pTaskInfo->extErrMsg), "%s: %s.%s.%s",
                         tstrerror(TSDB_CODE_VTABLE_SRC_COL_NOT_FOUND), pReq->dbName, pReq->tbName, pReq->colName);
        }
        code = TSDB_CODE_VTABLE_SRC_COL_NOT_FOUND;
        QUERY_CHECK_CODE(code, lino, _return);
      }
    }
    goto _return;
  }

  STR_TO_VARSTR(dbname, pReq->dbName);
  STR_TO_VARSTR(tableName, pReq->tbName);

  if (smrTable.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    schemaRow = &smrTable.me.ntbEntry.schemaRow;
    colRef = &smrTable.me.colRef;
    STR_TO_VARSTR(stableName, smrTable.me.name);
  } else {
    int64_t suid = smrTable.me.ctbEntry.suid;

    colRef = &smrTable.me.colRef;
    // smrTable already holds the meta read lock; re-acquiring META_READER_LOCK here would self-deadlock
    // (non-recursive writer-priority rwlock vs. a waiting writer). Rely on smrTable's held lock.
    pAPI->metaReaderFn.initReader(&smrSuperTable, pInfo->readHandle.vnode, META_READER_NOLOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
    smrSuperTableInited = true;
    code = pAPI->metaReaderFn.getTableEntryByUid(&smrSuperTable, suid);
    QUERY_CHECK_CODE(code, lino, _return);

    schemaRow = &smrSuperTable.me.stbEntry.schemaRow;
    STR_TO_VARSTR(stableName, smrSuperTable.me.name);
    // batch meta txn: the txn's version of the super table schema, with the bindings re-aligned to it by colId
    SExtSchema* pUnusedExt = NULL;
    sysTxnOverrideStbCols(pInfo, suid, &schemaRow, &pUnusedExt);
    code = sysTxnAlignColRef(pInfo, suid, schemaRow, &colRef);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  QUERY_CHECK_NULL(schemaRow, code, lino, _return, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  QUERY_CHECK_NULL(schemaRow->pSchema, code, lino, _return, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  QUERY_CHECK_NULL(colRef, code, lino, _return, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

  code = findVirtualTableColIndex(schemaRow, pReq->colName, &colIdx);
  if (code != TSDB_CODE_SUCCESS && smrTable.me.type == TSDB_VIRTUAL_CHILD_TABLE && smrTable.me.own.nOwnCols > 0) {
    SVChildOwnSchema* pOwn = &smrTable.me.own;
    SSchemaWrapper ownSchema = {.nCols = pOwn->nOwnCols, .pSchema = pOwn->pOwnColSchemas};
    SColRefWrapper ownRefs = {
        .nCols = pOwn->nOwnCols, .version = colRef->version, .pColRef = pOwn->pOwnColRefs};
    QUERY_CHECK_NULL(ownSchema.pSchema, code, lino, _return, TSDB_CODE_INVALID_MSG);
    QUERY_CHECK_NULL(ownRefs.pColRef, code, lino, _return, TSDB_CODE_INVALID_MSG);
    code = findVirtualTableColIndex(&ownSchema, pReq->colName, &colIdx);
    if (code == TSDB_CODE_SUCCESS) {
      code = sysTableUserColsFillOneVirtualTableCol(dbname, pNumOfRows, dataBlock, tableName, stableName, &ownSchema,
                                                    &ownRefs, smrTable.me.uid, pReq->vgId, colIdx);
      QUERY_CHECK_CODE(code, lino, _return);
      goto _return;
    }
  }
  if (code == TSDB_CODE_SUCCESS && colIdx >= 0) {
    code = sysTableUserColsFillOneVirtualTableCol(dbname, pNumOfRows, dataBlock, tableName, stableName, schemaRow,
                                                  colRef, smrTable.me.uid, pReq->vgId, colIdx);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    // Column not found in column schema - check tag refs
    code = TSDB_CODE_SUCCESS;
    if (colRef->pTagRef != NULL || virtualColName != NULL) {
      const SSchemaWrapper*   tags = smrTable.me.type == TSDB_VIRTUAL_NORMAL_TABLE
                                         ? &smrTable.me.ntbEntry.schemaTag
                                         : sysTxnStbTagSchema(pInfo, &smrSuperTable.me);
      const SVChildOwnSchema* own = &smrTable.me.own;
      SSchemaWrapper          ownTags = {.nCols = own->nOwnTags, .pSchema = own->pOwnTagSchemas};
      int32_t                 tagIdx = -1;
      if (findVirtualTableColIndex(tags, pReq->colName, &tagIdx) != TSDB_CODE_SUCCESS) {
        if (smrTable.me.type != TSDB_VIRTUAL_CHILD_TABLE ||
            findVirtualTableColIndex(&ownTags, pReq->colName, &tagIdx) != TSDB_CODE_SUCCESS) {
          if (virtualColName != NULL) {
            reportStreamAlignMissingSource(pTaskInfo, virtualColName, pReq->dbName, pReq->tbName, pReq->colName);
            code = TSDB_CODE_VTABLE_SRC_COL_NOT_FOUND;
            QUERY_CHECK_CODE(code, lino, _return);
          }
          goto _return;
        }
        tags = &ownTags;
      }
      for (int32_t i = 0; colRef->pTagRef != NULL && i < colRef->nTagRefs; ++i) {
        if (colRef->pTagRef[i].hasRef && colRef->pTagRef[i].id == tags->pSchema[tagIdx].colId) {
          code = sysTableUserColsFillOneVirtualTableTagRef(dbname, pNumOfRows, dataBlock, tableName, stableName,
                                                           &colRef->pTagRef[i], pReq->colName, smrTable.me.uid,
                                                           pReq->vgId, colRef->version);
          QUERY_CHECK_CODE(code, lino, _return);
          break;
        }
      }
    }
  }

_return:
  if (smrSuperTableInited) {
    pAPI->metaReaderFn.clearReader(&smrSuperTable);
  }
  if (smrTableInited) {
    pAPI->metaReaderFn.clearReader(&smrTable);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s, tb:%s, col:%s, vgId:%d", __func__, lino, tstrerror(code), pReq->tbName,
           pReq->colName, pReq->vgId);
  }
  return code;
}

/*
 * Apply layered vc-cols get-param to the current systable scan operator.
 *
 * @param pOperator systable scan operator
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code
 */
static int32_t sysTableScanApplyVtbRefReqParam(SOperatorInfo* pOperator) {
  int32_t                    code = TSDB_CODE_SUCCESS;
  int32_t                    lino = 0;
  SSysTableScanInfo*         pInfo = pOperator->info;
  SSysTableScanOperatorParam* pParam = NULL;
  const char*                name = tNameGetTableName(&pInfo->name);

  if (pOperator->pOperatorGetParam == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  QUERY_CHECK_CONDITION(pOperator->pOperatorGetParam->opType == QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN, code, lino,
                        _return, TSDB_CODE_INVALID_PARA)
  QUERY_CHECK_CONDITION(strncasecmp(name, TSDB_INS_TABLE_VC_COLS, TSDB_TABLE_FNAME_LEN) == 0, code, lino, _return,
                        TSDB_CODE_INVALID_PARA)

  if (pOperator->status == OP_EXEC_DONE && pOperator->fpSet.resetStateFn != NULL) {
    code = pOperator->fpSet.resetStateFn(pOperator);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  destroySysTableScanVtbRefReqs(pInfo);
  pParam = (SSysTableScanOperatorParam*)pOperator->pOperatorGetParam->value;
  if (pParam != NULL && pParam->pVtbRefReqs != NULL) {
    pInfo->pVtbRefReqs = taosArrayDup(pParam->pVtbRefReqs, NULL);
    QUERY_CHECK_NULL(pInfo->pVtbRefReqs, code, lino, _return, terrno)
  }

_return:
  freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
  pOperator->pOperatorGetParam = NULL;
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/*
 * Scan `ins_vc_cols` with layered request params instead of full vnode cursor iteration.
 *
 * @param pOperator systable scan operator
 *
 * @return result block on success, otherwise NULL
 */
static SSDataBlock* sysTableScanUserVcColsByReqs(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SSysTableScanInfo* pInfo = pOperator->info;
  SSDataBlock*       pDataBlock = NULL;
  int32_t            numOfRows = 0;

  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  blockDataCleanup(pInfo->pRes);

  pDataBlock = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_VC_COLS);
  QUERY_CHECK_NULL(pDataBlock, code, lino, _end, terrno);
  // A requested column contributes at most one row to this batch.
  int32_t remaining = (int32_t)taosArrayGetSize(pInfo->pVtbRefReqs) - pInfo->vtbRefReqIdx;
  code = blockDataEnsureCapacity(pDataBlock, TMIN(remaining, pOperator->resultInfo.capacity));
  QUERY_CHECK_CODE(code, lino, _end);

  while (pInfo->vtbRefReqIdx < taosArrayGetSize(pInfo->pVtbRefReqs)) {
    SSysTableScanVtbRefReq* pReq = taosArrayGet(pInfo->pVtbRefReqs, pInfo->vtbRefReqIdx++);
    QUERY_CHECK_NULL(pReq, code, lino, _end, terrno);

    if (pReq->vgId != pTaskInfo->id.vgId) {
      continue;
    }

    const char* virtualColName = pInfo->pVtbRefReqs->elemSize == sizeof(SStreamVtbRefReq)
                                     ? ((const SStreamVtbRefReq*)pReq)->virtualColName
                                     : NULL;
    code = sysTableScanFillRequestedVirtualTableCol(pOperator, pReq, virtualColName, pDataBlock, &numOfRows);
    QUERY_CHECK_CODE(code, lino, _end);

    if (numOfRows >= pOperator->resultInfo.capacity) {
      relocateAndFilterSysTagsScanResult(pInfo, numOfRows, pDataBlock, NULL, pTaskInfo);
      numOfRows = 0;
      if (pInfo->pRes->info.rows > 0) {
        break;
      }
    }
  }

  if (numOfRows > 0) {
    relocateAndFilterSysTagsScanResult(pInfo, numOfRows, pDataBlock, NULL, pTaskInfo);
    numOfRows = 0;
  }

  if (pInfo->vtbRefReqIdx >= taosArrayGetSize(pInfo->pVtbRefReqs)) {
    setOperatorCompleted(pOperator);
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;

_end:
  blockDataDestroy(pDataBlock);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

// ===================== Virtual Table Reference Validation =====================

// Context for async RPC used during virtual table reference validation.
// Shared between caller and callback via atomic refCount to prevent UAF on timeout.
typedef struct SVtbRefValidateCtx {
  tsem_t            ready;
  int32_t           rspCode;
  void*             pRsp;
  int32_t           rspLen;
  // refCount starts at 1 (waiter only). It is bumped to 2 immediately before
  // asyncSendMsgToServer (waiter + callback) so the callback can never access a
  // freed struct even if the waiter exits early. If the send fails,
  // asyncSendMsgToServer does NOT invoke fp, so we roll back to 1 and the
  // waiter's decRef at _return frees the struct.
  volatile int32_t  refCount;
} SVtbRefValidateCtx;

static void vtbRefValidateCtxDecRef(SVtbRefValidateCtx* pCtx) {
  if (atomic_sub_fetch_32(&pCtx->refCount, 1) == 0) {
    taosMemoryFree(pCtx->pRsp);
    TAOS_UNUSED(tsem_destroy(&pCtx->ready));
    taosMemoryFree(pCtx);
  }
}

// ===================== Table Schema Cache for Validation =====================

// Cached schema for a single table (used to avoid repeated meta reads)
typedef struct SVtbRefSchemaCache {
  SSchemaWrapper schemaRow;  // Data column schema
  SSchemaWrapper schemaTag;  // Tag schema (optional)
  bool           hasTagSchema;
  bool           ownsSchema;     // true if schema is deep-copied (remote tables), false if shallow (local tables)
  SHashObj*      pColNameIndex;  // Column name hash index for O(1) lookup
} SVtbRefSchemaCache;

// Cache entry for a single table
typedef struct SVtbRefTableCacheEntry {
  int32_t             errCode;       // Table validation result (TSDB_CODE_SUCCESS or error)
  int8_t              tableType;     // ETableType
  SVtbRefSchemaCache* pSchemaCache;  // Schema cache (NULL if errCode != SUCCESS)
  SColRefWrapper      colRef;        // Ref metadata for virtual tables
} SVtbRefTableCacheEntry;

static bool vtbRefIsVirtualTableType(int8_t tableType) {
  return tableType == TSDB_VIRTUAL_NORMAL_TABLE || tableType == TSDB_VIRTUAL_CHILD_TABLE;
}

static int32_t vtbRefCopyColRefs(const SColRef* pSrc, int32_t numOfRefs, SColRef** ppDst) {
  if (ppDst == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppDst = NULL;
  if (pSrc == NULL || numOfRefs <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SColRef* pDst = taosMemoryMalloc(numOfRefs * sizeof(SColRef));
  if (pDst == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  TAOS_MEMCPY(pDst, pSrc, numOfRefs * sizeof(SColRef));
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

static void vtbRefFreeColRefWrapper(SColRefWrapper* pColRef) {
  if (pColRef == NULL) {
    return;
  }

  taosMemoryFreeClear(pColRef->pColRef);
  taosMemoryFreeClear(pColRef->pTagRef);
  pColRef->nCols = 0;
  pColRef->nTagRefs = 0;
  pColRef->version = 0;
}

static int32_t vtbRefCopyColRefWrapper(const SColRefWrapper* pSrc, SColRefWrapper* pDst) {
  if (pDst == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  TAOS_MEMSET(pDst, 0, sizeof(*pDst));
  if (pSrc == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = vtbRefCopyColRefs(pSrc->pColRef, pSrc->nCols, &pDst->pColRef);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = vtbRefCopyColRefs(pSrc->pTagRef, pSrc->nTagRefs, &pDst->pTagRef);
  if (code != TSDB_CODE_SUCCESS) {
    vtbRefFreeColRefWrapper(pDst);
    return code;
  }

  pDst->nCols = pSrc->nCols;
  pDst->nTagRefs = pSrc->nTagRefs;
  pDst->version = pSrc->version;
  return TSDB_CODE_SUCCESS;
}

static int32_t vtbRefCopyColRefWrapperFromMetaRsp(const STableMetaRsp* pMetaRsp, SColRefWrapper* pDst) {
  if (pDst == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  TAOS_MEMSET(pDst, 0, sizeof(*pDst));
  if (pMetaRsp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = vtbRefCopyColRefs(pMetaRsp->pColRefs, pMetaRsp->numOfColRefs, &pDst->pColRef);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = vtbRefCopyColRefs(pMetaRsp->pTagRefs, pMetaRsp->numOfTagRefs, &pDst->pTagRef);
  if (code != TSDB_CODE_SUCCESS) {
    vtbRefFreeColRefWrapper(pDst);
    return code;
  }

  pDst->nCols = pMetaRsp->numOfColRefs;
  pDst->nTagRefs = pMetaRsp->numOfTagRefs;
  pDst->version = pMetaRsp->rversion;
  return TSDB_CODE_SUCCESS;
}

static int32_t vtbRefBuildColNameIndex(SSchema* pSchemas, int32_t numOfCols, int32_t numOfTags, SHashObj** ppIndex) {
  int32_t code = 0;
  int32_t totalCols = numOfCols + numOfTags;
  SHashObj* pIndex = taosHashInit(totalCols > 0 ? totalCols : 8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                  true, HASH_NO_LOCK);
  if (pIndex == NULL) {
    // capacity and hash function are always valid here, so this is an allocation failure
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  for (int32_t i = 0; i < totalCols; ++i) {
    code = taosHashPut(pIndex, pSchemas[i].name, strlen(pSchemas[i].name), &i, sizeof(int32_t));
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCleanup(pIndex);
      return code;
    }   
  }
  *ppIndex = pIndex;
  return TSDB_CODE_SUCCESS;
}

// Build the owned schema cache of the table the reader is positioned on.
// Returns TSDB_CODE_SUCCESS with *ppCache set. On failure *ppCache is NULL and the
// return value is the reason itself, never the thread's terrno (which may be a
// stale code from an earlier step): an allocation or index failure is transient
// and must not be shared, while an entry type this validator cannot follow is a
// permanent verdict about the table. The caller picks the two apart by code.
static int32_t vtbRefCreateSchemaCache(ETableType type, SMetaReader* pReader, SVtbRefSchemaCache** ppCache) {
  *ppCache = NULL;
  SVtbRefSchemaCache* pCache = taosMemoryCalloc(1, sizeof(SVtbRefSchemaCache));
  if (pCache == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numOfCols = 0;
  int32_t numOfTags = 0;
  SSchema* pSrcSchemas = NULL;
  SSchema* pSrcTagSchemas = NULL;

  if (type == TSDB_NORMAL_TABLE || type == TSDB_VIRTUAL_NORMAL_TABLE) {
    // the hidden RECORD_RECV_TIME column is internal: a virtual table must not be able to reference it
    numOfCols = sysTableVisibleNumOfCols(&pReader->me.ntbEntry.schemaRow);
    pSrcSchemas = pReader->me.ntbEntry.schemaRow.pSchema;
    pCache->hasTagSchema = false;
  } else if (type == TSDB_CHILD_TABLE || type == TSDB_SUPER_TABLE || type == TSDB_VIRTUAL_CHILD_TABLE) {
    numOfCols = sysTableVisibleNumOfCols(&pReader->me.stbEntry.schemaRow);
    numOfTags = pReader->me.stbEntry.schemaTag.nCols;
    pSrcSchemas = pReader->me.stbEntry.schemaRow.pSchema;
    pSrcTagSchemas = pReader->me.stbEntry.schemaTag.pSchema;
    pCache->hasTagSchema = true;
  } else {
    // An entry type this validator cannot follow: permanent for this table.
    taosMemoryFree(pCache);
    return TSDB_CODE_PAR_INVALID_REF_COLUMN;
  }

  // Allocate and copy schemas (deep copy to own the memory)
  int32_t totalCols = numOfCols + numOfTags;
  SSchema* pAllSchemas = taosMemoryMalloc(totalCols * sizeof(SSchema));
  if (pAllSchemas == NULL) {
    taosMemoryFree(pCache);
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  // Copy column schemas
  if (pSrcSchemas != NULL && numOfCols > 0) {
    memcpy(pAllSchemas, pSrcSchemas, numOfCols * sizeof(SSchema));
  }

  // Copy tag schemas
  if (pSrcTagSchemas != NULL && numOfTags > 0) {
    memcpy(pAllSchemas + numOfCols, pSrcTagSchemas, numOfTags * sizeof(SSchema));
  }

  pCache->schemaRow.nCols = numOfCols;
  pCache->schemaRow.pSchema = pAllSchemas;
  pCache->schemaTag.nCols = numOfTags;
  pCache->schemaTag.pSchema = (numOfTags > 0) ? pAllSchemas + numOfCols : NULL;
  pCache->ownsSchema = true;

  code = vtbRefBuildColNameIndex(pAllSchemas, numOfCols, numOfTags, &pCache->pColNameIndex);

  if (code != TSDB_CODE_SUCCESS) {
    // Allocation/index failure: transient, the caller reports it for this ref only.
    taosMemoryFree(pAllSchemas);
    taosMemoryFree(pCache);
    return code;
  }

  *ppCache = pCache;
  return TSDB_CODE_SUCCESS;
}

static void vtbRefFreeSchemaCache(SVtbRefSchemaCache* pCache) {
  if (pCache == NULL) {
    return;
  }
  if (pCache->ownsSchema) {
    taosMemoryFree(pCache->schemaRow.pSchema);
    // schemaTag.pSchema points into the same memory block as schemaRow.pSchema
    // Only free once to avoid double-free
    pCache->schemaTag.pSchema = NULL;
  }
  taosHashCleanup(pCache->pColNameIndex);
  taosMemoryFree(pCache);
}

// Free cache entry contents only (for hash table freeFp callback).
// The struct itself is part of the hash node and freed by the hash table.
static void vtbRefCleanupTableCacheEntryContents(void* p) {
  SVtbRefTableCacheEntry* pEntry = (SVtbRefTableCacheEntry*)p;
  if (pEntry != NULL) {
    vtbRefFreeSchemaCache(pEntry->pSchemaCache);
    vtbRefFreeColRefWrapper(&pEntry->colRef);
    pEntry->pSchemaCache = NULL;
  }
}

// Free a standalone (non-hash-owned) cache entry: contents + the struct itself.
static void vtbRefFreeTableCacheEntry(void* p) {
  SVtbRefTableCacheEntry* pEntry = (SVtbRefTableCacheEntry*)p;
  if (pEntry != NULL) {
    vtbRefFreeSchemaCache(pEntry->pSchemaCache);
    vtbRefFreeColRefWrapper(&pEntry->colRef);
    taosMemoryFree(pEntry);
  }
}

static bool vtbRefCheckColumnInCache(const SVtbRefSchemaCache* pCache, const char* colName) {
  if (pCache == NULL || colName == NULL || pCache->pColNameIndex == NULL) {
    return false;
  }
  return taosHashGet(pCache->pColNameIndex, colName, strlen(colName)) != NULL;
}

static const SColRef* vtbRefFindColumnRefInEntry(const SVtbRefTableCacheEntry* pEntry, const char* colName) {
  if (pEntry == NULL || colName == NULL || !vtbRefIsVirtualTableType(pEntry->tableType)) {
    return NULL;
  }

  if (pEntry->pSchemaCache == NULL || pEntry->pSchemaCache->pColNameIndex == NULL) {
    return NULL;
  }

  int32_t* pIndex = taosHashGet(pEntry->pSchemaCache->pColNameIndex, colName, strlen(colName));
  if (pIndex == NULL || *pIndex < 0) {
    return NULL;
  }

  if (*pIndex < pEntry->colRef.nCols && pEntry->colRef.pColRef != NULL) {
    return &pEntry->colRef.pColRef[*pIndex];
  }

  // For tag columns, schema index >= numOfCols; check pTagRef array
  int32_t numOfCols = pEntry->pSchemaCache->schemaRow.nCols;
  if (*pIndex >= numOfCols && pEntry->colRef.pTagRef != NULL) {
    int32_t tagIdx = *pIndex - numOfCols;
    if (tagIdx >= 0 && tagIdx < pEntry->colRef.nTagRefs) {
      return &pEntry->colRef.pTagRef[tagIdx];
    }
  }

  return NULL;
}

static int32_t vtbRefCreateSchemaCacheFromMetaRsp(STableMetaRsp* pMetaRsp, SVtbRefSchemaCache** ppCache) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pMetaRsp == NULL || pMetaRsp->pSchemas == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    return code;
  }

  SVtbRefSchemaCache* pCache = taosMemoryCalloc(1, sizeof(SVtbRefSchemaCache));
  if (pCache == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    return code;
  }

  int32_t numOfCols = pMetaRsp->numOfColumns;
  int32_t numOfTags = pMetaRsp->numOfTags;
  int32_t totalCols = numOfCols + numOfTags;

  SSchema* pAllSchemas = taosMemoryMalloc(totalCols * sizeof(SSchema));
  if (pAllSchemas == NULL) {
    taosMemoryFree(pCache);
    code = TSDB_CODE_OUT_OF_MEMORY;
    return code;
  }
  memcpy(pAllSchemas, pMetaRsp->pSchemas, totalCols * sizeof(SSchema));

  pCache->schemaRow.nCols = numOfCols;
  pCache->schemaRow.pSchema = pAllSchemas;
  pCache->schemaTag.nCols = numOfTags;
  pCache->schemaTag.pSchema = (numOfTags > 0) ? pAllSchemas + numOfCols : NULL;
  pCache->hasTagSchema = (numOfTags > 0);
  pCache->ownsSchema = true;
  code = vtbRefBuildColNameIndex(pAllSchemas, numOfCols, numOfTags, &pCache->pColNameIndex);

  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pAllSchemas);
    taosMemoryFree(pCache);
    return code;
  }

  *ppCache = pCache;
  return TSDB_CODE_SUCCESS;
}

// One key space for every path that resolves a source table (local meta read,
// remote vnode fetch, negative entries): the db-qualified "db.table". This keeps
// same-named tables in different databases from sharing one entry, which the
// old bare table name did once the hash outlived a single virtual table.
// It does NOT by itself make the local meta read db-aware -- a vnode only holds
// one database, so the bare-name lookup needs its own guard (see the cross-db
// guard in vtbRefGetTableEntry).
static void vtbRefBuildCacheKey(char* buf, int32_t size, const char* dbName, const char* tableName) {
  snprintf(buf, size, "%s.%s", dbName, tableName);
}

static SVtbRefTableCacheEntry* vtbRefGetCacheEntry(SHashObj* pTableCache, const char* dbName,
                                                   const char* tableName) {
  char key[TSDB_DB_FNAME_LEN + TSDB_TABLE_NAME_LEN + 2];
  vtbRefBuildCacheKey(key, sizeof(key), dbName, tableName);
  return (SVtbRefTableCacheEntry*)taosHashGet(pTableCache, key, strlen(key));
}

// taosHashPut updates in place (the cache is created with update=true), so a
// later authoritative entry replaces an earlier one under the same key and the
// freeFp releases the superseded contents.
static int32_t vtbRefPutCacheEntry(SHashObj* pTableCache, const char* dbName, const char* tableName,
                                   SVtbRefTableCacheEntry* pEntry) {
  char key[TSDB_DB_FNAME_LEN + TSDB_TABLE_NAME_LEN + 2];
  vtbRefBuildCacheKey(key, sizeof(key), dbName, tableName);
  int32_t code = taosHashPut(pTableCache, key, strlen(key), pEntry, sizeof(SVtbRefTableCacheEntry));

  return (code == TSDB_CODE_DUP_KEY) ? TSDB_CODE_SUCCESS : code;
}

// Upper bound on the scan-level table cache. Each entry carries a full schema
// cache (column-name hash included) plus a deep-copied colRef, and a scan over a
// database whose virtual tables all reference DIFFERENT source tables would
// otherwise grow this without backpressure until the statement ends. Past the
// bound new tables simply resolve uncached.
#define VTB_REF_TABLE_CACHE_MAX_NUM 4096

// Put with a size guard: an existing key is always updated (a placeholder must
// be replaceable by the authoritative answer), a new key is only added below the
// bound. Returns true when the hash took a copy, in which case it owns the
// entry contents; on false the caller keeps ownership and must release it.
static bool vtbRefTryPutCacheEntry(SHashObj* pTableCache, const char* dbName, const char* tableName,
                                   SVtbRefTableCacheEntry* pEntry) {
  if (pTableCache == NULL) {
    return false;
  }
  if (vtbRefGetCacheEntry(pTableCache, dbName, tableName) == NULL &&
      taosHashGetSize(pTableCache) >= VTB_REF_TABLE_CACHE_MAX_NUM) {
    static int32_t warned = 0;
    if (atomic_val_compare_exchange_32(&warned, 0, 1) == 0) {
      qWarn("vtb-ref table cache reached %d entries, resolving the rest uncached",
            VTB_REF_TABLE_CACHE_MAX_NUM);
    }
    return false;
  }
  return vtbRefPutCacheEntry(pTableCache, dbName, tableName, pEntry) == TSDB_CODE_SUCCESS;
}

// Whether a code authoritatively means "this table is not here" -- as opposed to
// a timeout, transport/send failure, deserialize error, OOM or an internal vnode
// error, which the fetch path maps onto the very same row error.
// The meta readers map only TSDB_CODE_NOT_FOUND to TSDB_CODE_PAR_TABLE_NOT_EXIST
// (metaQuery.c:94/117/219/286/311 and the name.idx lookup at :326) and return
// every other error unchanged, so
// this same test also separates "the table is gone" from "the read failed" on the
// local path. Only authoritative answers may be memoized: a transient one must
// stay retryable by the remaining refs of the scan.
// Not static on purpose: the unit test drives it directly.
bool vtbRefMetaCodeMeansTableGone(int32_t code) {
  return code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST;
}

// Whether a resolved verdict may be kept in the scan-level table cache. Only an
// answer that will still be true for the rest of the statement may be shared:
// a usable schema, an authoritative "not here", or a permanent verdict about the
// table's shape (an entry type this validator cannot follow). A transient read or
// allocation failure is none of those, so it stays call-owned: that one ref is
// reported failed and the next child re-reads the table, i.e. the scan can
// recover mid-statement instead of replaying the failure until it ends.
// Not static on purpose: the unit test drives it directly.
bool vtbRefVerdictCacheable(int32_t errCode) {
  return errCode == TSDB_CODE_SUCCESS || vtbRefMetaCodeMeansTableGone(errCode) ||
         errCode == TSDB_CODE_PAR_INVALID_REF_COLUMN;
}

// Replay a cached terminal verdict with the arguments its original failure used,
// so err_code and err_msg stay byte-identical: buildVtbRefErrMsg renders
// "database does not exist" only when no table is named, and "table does not
// exist" only when one is.
static void vtbRefFailFromEntry(SVtbRefFailure* pFail, const SVtbRefTableCacheEntry* pEntry, const char* refDbName,
                                const char* refTableName) {
  if (pEntry->errCode == TSDB_CODE_MND_DB_NOT_EXIST) {
    vtbRefFailSet(pFail, pEntry->errCode, refDbName, NULL, NULL);
  } else {
    vtbRefFailSet(pFail, pEntry->errCode, refDbName, refTableName, NULL);
  }
}

// Memorize a terminal "this table is gone" answer so the remaining refs to the
// same table do not repeat the RPC that already failed. Callers must have
// established that the answer is authoritative (see vtbRefMetaCodeMeansTableGone).
// errCode is stored as the caller's verdict (TSDB_CODE_PAR_TABLE_NOT_EXIST), NOT
// TSDB_CODE_TDB_TABLE_NOT_EXIST: the latter is the local path's "not on this
// vnode", which must keep falling through to the remote fetch.
static void vtbRefPutNegativeCacheEntry(SHashObj* pTableCache, const char* dbName, const char* tableName,
                                        int32_t errCode) {
  if (pTableCache == NULL) {
    return;
  }
  SVtbRefTableCacheEntry* pEntry = taosMemoryCalloc(1, sizeof(SVtbRefTableCacheEntry));
  if (pEntry == NULL) {
    return;  // best effort: without the entry the next ref just retries the RPC
  }
  pEntry->errCode = errCode;
  pEntry->tableType = 0;
  pEntry->pSchemaCache = NULL;
  // Nothing heap-based lives inside a negative entry, so only the hash's copy
  // needs to survive; the original is released either way.
  TAOS_UNUSED(vtbRefTryPutCacheEntry(pTableCache, dbName, tableName, pEntry));
  taosMemoryFree(pEntry);
}

// Lazy-init the scan-level caches used by ins_virtual_tables_referencing ref
// validation. Best effort: on allocation failure the scan runs uncached, it
// only loses the reuse. Runs on the single scan worker thread (HASH_NO_LOCK).
// The vgInfo hash is the same field the ins_tags path uses, so its existing
// init/clear pair keeps the ownership rules; the cfg hash of that pair is NOT
// created here, this path never reads TABLE_CFG and the two paths cannot run in
// one scan anyway (a scan serves a single system table).
static void vtbRefEnsureScanCaches(const SSysTableScanInfo* pInfo, SHashObj** ppDbVgInfoCache,
                                   SHashObj** ppTableCache) {
  SSysTableScanInfo* pMutable = (SSysTableScanInfo*)pInfo;
  if (pMutable->pRefDbVgInfoCache == NULL) {
    pMutable->pRefDbVgInfoCache =
        taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (pMutable->pRefDbVgInfoCache == NULL) {
      qError("failed to create ref db vgInfo cache since %s", tstrerror(terrno));
    }
  }
  if (pMutable->pVtbRefTableCache == NULL) {
    pMutable->pVtbRefTableCache =
        taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (pMutable->pVtbRefTableCache == NULL) {
      qError("failed to create vtb-ref table cache since %s", tstrerror(terrno));
    } else {
      taosHashSetFreeFp(pMutable->pVtbRefTableCache, vtbRefCleanupTableCacheEntryContents);
    }
  }
  *ppDbVgInfoCache = pMutable->pRefDbVgInfoCache;
  *ppTableCache = pMutable->pVtbRefTableCache;
}

// Drop the scan-level table cache (entry contents released by the freeFp).
static void vtbRefClearScanTableCache(SHashObj** ppTableCache) {
  if (*ppTableCache != NULL) {
    taosHashCleanup(*ppTableCache);
    *ppTableCache = NULL;
  }
}

// Callback for async RPC responses during validation
static int32_t vtbRefValidateCallback(void* param, SDataBuf* pMsg, int32_t code) {
  SVtbRefValidateCtx* pCtx = (SVtbRefValidateCtx*)param;
  if (TSDB_CODE_SUCCESS == code) {
    pCtx->pRsp = pMsg->pData;
    pCtx->rspLen = (int32_t)pMsg->len;
    pCtx->rspCode = TSDB_CODE_SUCCESS;
  } else {
    pCtx->rspCode = rpcCvtErrCode(code);
    pCtx->pRsp = NULL;
    pCtx->rspLen = 0;
    taosMemoryFree(pMsg->pData);
  }
  taosMemoryFree(pMsg->pEpSet);
  int32_t res = tsem_post(&pCtx->ready);
  if (res != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(res));
  }
  // Release the callback's reference; if the waiter already exited (timeout /
  // error), this may free pCtx  -  safe because we no longer access it.
  vtbRefValidateCtxDecRef(pCtx);
  return TSDB_CODE_SUCCESS;
}

// Fetch DB vgroup info from MNode via RPC
static int32_t vtbRefGetDbVgInfo(void* clientRpc, SEpSet* pEpSet, int32_t acctId, const char* dbName, uint64_t reqId,
                                 SExecTaskInfo* pTaskInfo, SDBVgInfo** ppVgInfo) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SVtbRefValidateCtx* pCtx = NULL;
  SUseDbReq          usedbReq = {0};
  SUseDbRsp          usedbRsp = {0};
  SUseDbOutput       output = {0};
  char*              buf = NULL;

  // Heap-allocate context; refCount starts at 1 (waiter only). It is bumped to
  // 2 (waiter + callback) immediately before asyncSendMsgToServer so that the
  // callback can never access a freed struct even if the waiter exits early.
  // If the send fails asyncSendMsgToServer does NOT invoke fp, so we roll back
  // the extra reference synchronously.
  pCtx = taosMemoryCalloc(1, sizeof(SVtbRefValidateCtx));
  QUERY_CHECK_NULL(pCtx, code, lino, _return, terrno);
  atomic_store_32(&pCtx->refCount, 1);

  code = tsem_init(&pCtx->ready, 0, 0);
  QUERY_CHECK_CODE(code, lino, _return);

  // Build full db name: "acctId.dbName"
  (void)snprintf(usedbReq.db, sizeof(usedbReq.db), "%d.%s", acctId, dbName);

  int32_t contLen = tSerializeSUseDbReq(NULL, 0, &usedbReq);
  buf = taosMemoryCalloc(1, contLen);
  QUERY_CHECK_NULL(buf, code, lino, _return, terrno);

  int32_t tempRes = tSerializeSUseDbReq(buf, contLen, &usedbReq);
  if (tempRes < 0) {
    code = terrno;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  QUERY_CHECK_NULL(pMsgSendInfo, code, lino, _return, terrno);

  pMsgSendInfo->param = pCtx;
  pMsgSendInfo->msgInfo.pData = buf;
  pMsgSendInfo->msgInfo.len = contLen;
  pMsgSendInfo->msgType = TDMT_MND_GET_DB_INFO;
  pMsgSendInfo->fp = vtbRefValidateCallback;
  pMsgSendInfo->requestId = reqId;

  // Bump refCount for the callback before sending; if send fails we roll back.
  int32_t newCount = atomic_add_fetch_32(&pCtx->refCount, 1);  // now 2: waiter + callback
  TAOS_UNUSED(newCount);
  code = asyncSendMsgToServer(clientRpc, pEpSet, NULL, pMsgSendInfo);
  if (code != TSDB_CODE_SUCCESS) {
    // asyncSendMsgToServer freed pMsgSendInfo without calling fp; the callback
    // will never fire, so roll back the reference we just added.
    newCount = atomic_sub_fetch_32(&pCtx->refCount, 1);  // back to 1: waiter only
    TAOS_UNUSED(newCount);
    buf = NULL;
    QUERY_CHECK_CODE(code, lino, _return);
  }
  buf = NULL;  // ownership transferred to pMsgSendInfo

  code = qSemWait((qTaskInfo_t)pTaskInfo, &pCtx->ready);
  QUERY_CHECK_CODE(code, lino, _return);

  if (pCtx->rspCode != TSDB_CODE_SUCCESS) {
    code = pCtx->rspCode;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  // Parse the response
  SUseDbRsp* pRsp = taosMemoryMalloc(sizeof(SUseDbRsp));
  QUERY_CHECK_NULL(pRsp, code, lino, _return, terrno);

  code = tDeserializeSUseDbRsp(pCtx->pRsp, pCtx->rspLen, pRsp);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pRsp);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  code = queryBuildUseDbOutput(&output, pRsp);
  tFreeSUsedbRsp(pRsp);
  taosMemoryFree(pRsp);
  QUERY_CHECK_CODE(code, lino, _return);

  *ppVgInfo = output.dbVgroup;
  output.dbVgroup = NULL;  // ownership transferred

_return:
  // Release the waiter's reference; if the callback has already fired this
  // may free pCtx, otherwise the callback will free it when it completes.
  if (pCtx) vtbRefValidateCtxDecRef(pCtx);
  taosMemoryFree(buf);
  if (output.dbVgroup) {
    freeVgInfo(output.dbVgroup);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int vtbRefVgInfoComp(const void* lp, const void* rp) {
  SVgroupInfo* pLeft = (SVgroupInfo*)lp;
  SVgroupInfo* pRight = (SVgroupInfo*)rp;
  if (pLeft->hashBegin < pRight->hashBegin) return -1;
  if (pLeft->hashBegin > pRight->hashBegin) return 1;
  return 0;
}

static int vtbRefHashValueComp(const void* lp, const void* rp) {
  uint32_t*    key = (uint32_t*)lp;
  SVgroupInfo* pVg = (SVgroupInfo*)rp;
  if (*key < pVg->hashBegin) return -1;
  if (*key > pVg->hashEnd) return 1;
  return 0;
}

// Calculate vgId for a table within a database's vgroup info
static int32_t vtbRefGetVgId(SDBVgInfo* dbInfo, const char* dbFName, const char* tbName, int32_t* pVgId,
                             SEpSet* pEpSet) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  // Build vgArray if not already built
  if (dbInfo->vgHash && NULL == dbInfo->vgArray) {
    int32_t vgSize = taosHashGetSize(dbInfo->vgHash);
    dbInfo->vgArray = taosArrayInit(vgSize, sizeof(SVgroupInfo));
    QUERY_CHECK_NULL(dbInfo->vgArray, code, lino, _return, terrno);

    void* pIter = taosHashIterate(dbInfo->vgHash, NULL);
    while (pIter) {
      if (NULL == taosArrayPush(dbInfo->vgArray, pIter)) {
        taosHashCancelIterate(dbInfo->vgHash, pIter);
        code = terrno;
        QUERY_CHECK_CODE(code, lino, _return);
      }
      pIter = taosHashIterate(dbInfo->vgHash, pIter);
    }

    taosArraySort(dbInfo->vgArray, vtbRefVgInfoComp);
  }

  int32_t vgNum = (int32_t)taosArrayGetSize(dbInfo->vgArray);
  if (vgNum <= 0) {
    qError("db vgroup cache invalid, db:%s, vgroup number:%d", dbFName, vgNum);
    code = TSDB_CODE_TSC_DB_NOT_SELECTED;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  // Calculate hash value for the table
  char tbFullName[TSDB_TABLE_FNAME_LEN];
  (void)snprintf(tbFullName, sizeof(tbFullName), "%s.%s", dbFName, tbName);
  uint32_t hashValue = taosGetTbHashVal(tbFullName, (int32_t)strlen(tbFullName), dbInfo->hashMethod, dbInfo->hashPrefix,
                                        dbInfo->hashSuffix);

  // Binary search for the vgroup
  SVgroupInfo* vgInfo = taosArraySearch(dbInfo->vgArray, &hashValue, vtbRefHashValueComp, TD_EQ);

  if (NULL == vgInfo) {
    qError("no hash range found for hash value [%u], db:%s, numOfVgId:%d", hashValue, dbFName, vgNum);
    code = TSDB_CODE_CTG_INTERNAL_ERROR;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  *pVgId = vgInfo->vgId;
  if (pEpSet) {
    *pEpSet = vgInfo->epSet;
  }

_return:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Fetch table schema from a specific vnode via RPC
static int32_t vtbRefFetchTableSchema(void* clientRpc, SEpSet* pVnodeEpSet, int32_t acctId, const char* dbName,
                                      const char* tbName, int32_t vgId, uint64_t reqId,
                                      SExecTaskInfo* pTaskInfo, STableMetaRsp* pMetaRsp) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SVtbRefValidateCtx* pCtx = NULL;
  char*               buf = NULL;

  // Heap-allocate context; refCount starts at 1 (waiter only). It is bumped to
  // 2 (waiter + callback) immediately before asyncSendMsgToServer. If the send
  // fails asyncSendMsgToServer does NOT invoke fp, so we roll back the extra
  // reference synchronously.
  pCtx = taosMemoryCalloc(1, sizeof(SVtbRefValidateCtx));
  QUERY_CHECK_NULL(pCtx, code, lino, _return, terrno);
  atomic_store_32(&pCtx->refCount, 1);

  code = tsem_init(&pCtx->ready, 0, 0);
  QUERY_CHECK_CODE(code, lino, _return);

  // Build the table info request
  STableInfoReq infoReq = {0};
  infoReq.header.vgId = vgId;
  infoReq.option = REQ_OPT_TBNAME;
  (void)snprintf(infoReq.dbFName, sizeof(infoReq.dbFName), "%d.%s", acctId, dbName);
  tstrncpy(infoReq.tbName, tbName, TSDB_TABLE_NAME_LEN);

  int32_t contLen = tSerializeSTableInfoReq(NULL, 0, &infoReq);
  buf = taosMemoryCalloc(1, contLen);
  QUERY_CHECK_NULL(buf, code, lino, _return, terrno);

  int32_t tempRes = tSerializeSTableInfoReq(buf, contLen, &infoReq);
  if (tempRes < 0) {
    code = terrno;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  QUERY_CHECK_NULL(pMsgSendInfo, code, lino, _return, terrno);

  pMsgSendInfo->param = pCtx;
  pMsgSendInfo->msgInfo.pData = buf;
  pMsgSendInfo->msgInfo.len = contLen;
  pMsgSendInfo->msgType = TDMT_VND_TABLE_META;
  pMsgSendInfo->fp = vtbRefValidateCallback;
  pMsgSendInfo->requestId = reqId;

  // Bump refCount for the callback before sending; if send fails we roll back.
  int32_t newCount = atomic_add_fetch_32(&pCtx->refCount, 1);  // now 2: waiter + callback
  TAOS_UNUSED(newCount);
  code = asyncSendMsgToServer(clientRpc, pVnodeEpSet, NULL, pMsgSendInfo);
  if (code != TSDB_CODE_SUCCESS) {
    // asyncSendMsgToServer freed pMsgSendInfo (via destroySendMsgInfo) without
    // calling fp; the callback will never fire, so roll back the extra ref.
    newCount = atomic_sub_fetch_32(&pCtx->refCount, 1);  // back to 1: waiter only
    TAOS_UNUSED(newCount);
    buf = NULL;
    QUERY_CHECK_CODE(code, lino, _return);
  }
  buf = NULL;  // ownership transferred to pMsgSendInfo, will be freed by destroySendMsgInfo

  code = qSemWait((qTaskInfo_t)pTaskInfo, &pCtx->ready);
  QUERY_CHECK_CODE(code, lino, _return);

  if (pCtx->rspCode != TSDB_CODE_SUCCESS) {
    code = pCtx->rspCode;
    QUERY_CHECK_CODE(code, lino, _return);
  }

  // Deserialize table meta response
  code = tDeserializeSTableMetaRsp(pCtx->pRsp, pCtx->rspLen, pMetaRsp);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  // Release waiter's reference; callback will free pCtx if it's last.
  if (pCtx) vtbRefValidateCtxDecRef(pCtx);
  taosMemoryFree(buf);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s, db:%s, tb:%s", __func__, lino, tstrerror(code), dbName, tbName);
  }
  return code;
}

// Check if a column exists in a table schema
static bool vtbRefColExistsInSchema(SSchema* pSchemas, int32_t numOfCols, int32_t numOfTags, const char* colName) {
  int32_t totalCols = numOfCols + numOfTags;
  for (int32_t j = 0; j < totalCols; ++j) {
    if (strcmp(pSchemas[j].name, colName) == 0) {
      return true;
    }
  }
  return false;
}

// Resolve one source table of a column/tag ref to a cache entry, and return the
// scan-owned entry in *ppEntry. Despite the historical name this is NOT only a
// local read: on a cache hit the entry may equally be a schema fetched earlier
// from a remote vnode, or a terminal "table is gone" verdict -- the caller
// dispatches on errCode (SUCCESS = resolve against this schema,
// TDB_TABLE_NOT_EXIST = "not on this vnode", still worth asking the remote
// path, anything else = terminal verdict to report as-is). Do NOT tighten the
// hit condition below to errCode == SUCCESS: the negative cache is consumed
// exactly here.
// Returns: TSDB_CODE_SUCCESS with *pEntry set, or an error code. *pEntryOwned is
// set when the entry is NOT in the cache -- either the cache is full, or the
// verdict is a transient failure that must not be shared -- and it then belongs
// to the CALLER, who releases it with vtbRefFreeTableCacheEntry; an entry that
// lives in the hash must not be freed. A NULL *pEntry means "not on this vnode",
// the same as a TDB_TABLE_NOT_EXIST entry.
// *pLocalGoneAuthoritative is set only when the local meta reader itself answered
// "no such table", which is what makes the vgId == localVgId shortcut below
// allowed to memorize a negative verdict.
static int32_t vtbRefGetTableEntry(const SSysTableScanInfo* pInfo, SStorageAPI* pAPI, const char* refDbName,
                                   const char* refTableName, SHashObj* pTableCache,
                                   SVtbRefTableCacheEntry** ppEntry, bool* pEntryOwned,
                                   bool* pLocalGoneAuthoritative) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaReader srcReader = {0};

  *ppEntry = NULL;
  *pEntryOwned = false;
  *pLocalGoneAuthoritative = false;

  // Check cache first
  SVtbRefTableCacheEntry* pEntry = vtbRefGetCacheEntry(pTableCache, refDbName, refTableName);
  if (pEntry != NULL) {
    *ppEntry = pEntry;
    return TSDB_CODE_SUCCESS;
  }

  // Create new cache entry
  pEntry = taosMemoryCalloc(1, sizeof(SVtbRefTableCacheEntry));
  if (pEntry == NULL) {
    return terrno;
  }

  // Cross-db guard. The meta lookup below is by BARE table name, because a
  // vnode holds the tables of exactly one database. A ref into another database
  // must therefore never be answered from here: a same-named table in THIS
  // vnode's db would be read instead and then cached under the other db's key,
  // reporting a valid ref as broken (or the reverse) without ever consulting
  // the db-routed remote path. getBasicInfo reports the "acctId.dbName" form,
  // so compare the part after the first '.' (a bare name has no '.' and then
  // the whole string is compared, which is still the local db name).
  const char* localDbFName = NULL;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &localDbFName, NULL, NULL);
  if (localDbFName != NULL) {
    const char* sep = strchr(localDbFName, '.');
    const char* localDb = (sep != NULL) ? (sep + 1) : localDbFName;
    if (strcmp(localDb, refDbName) != 0) {
      // Not this vnode's db: skip the meta read and let the caller route by db.
      // The remote fetch replaces this placeholder in place once it succeeds.
      pEntry->errCode = TSDB_CODE_TDB_TABLE_NOT_EXIST;
      pEntry->pSchemaCache = NULL;
      bool stored = vtbRefTryPutCacheEntry(pTableCache, refDbName, refTableName, pEntry);
      taosMemoryFree(pEntry);
      *ppEntry = stored ? vtbRefGetCacheEntry(pTableCache, refDbName, refTableName) : NULL;
      return TSDB_CODE_SUCCESS;
    }
  }

  // LOCK (not NOLOCK): callers hold no meta lock (the table-meta cursor is
  // paused / the reader released before validateSrcTableColRef runs), and the
  // tdb B-tree read path has no internal latching  -  a NOLOCK reader would race
  // with vacuum/rollback WLock mutations. The lock is dropped right after each
  // fetch; me stays valid until clearReader.
  pAPI->metaReaderFn.initReader(&srcReader, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
  srcReader.txnId = pInfo->readHandle.txnId;
  code = pAPI->metaReaderFn.getTableEntryByName(&srcReader, refTableName);
  pAPI->metaReaderFn.readerReleaseLock(&srcReader);

  if (code != TSDB_CODE_SUCCESS) {
    pAPI->metaReaderFn.clearReader(&srcReader);
    // Only an authoritative not-found becomes the shared "not on this vnode"
    // verdict (which the caller still routes to the remote path). A read failure
    // -- IO, lock, corruption, OOM -- keeps its own code and is never shared, so
    // this ref is reported failed while the next child re-reads the table.
    bool gone = vtbRefMetaCodeMeansTableGone(code);
    pEntry->errCode = gone ? TSDB_CODE_TDB_TABLE_NOT_EXIST : code;
    pEntry->pSchemaCache = NULL;
    *pLocalGoneAuthoritative = gone;
  } else {
    ETableType tableType = srcReader.me.type;
    pEntry->tableType = tableType;
    if (tableType == TSDB_CHILD_TABLE || tableType == TSDB_VIRTUAL_CHILD_TABLE) {
      int64_t suid = srcReader.me.ctbEntry.suid;
      if (tableType == TSDB_VIRTUAL_CHILD_TABLE) {
        code = vtbRefCopyColRefWrapper(&srcReader.me.colRef, &pEntry->colRef);
        if (code != TSDB_CODE_SUCCESS) {
          pAPI->metaReaderFn.clearReader(&srcReader);
          vtbRefFreeTableCacheEntry(pEntry);
          return code;
        }
      }
      pAPI->metaReaderFn.clearReader(&srcReader);
      pAPI->metaReaderFn.initReader(&srcReader, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
      code = pAPI->metaReaderFn.getTableEntryByUid(&srcReader, suid);
      pAPI->metaReaderFn.readerReleaseLock(&srcReader);
      if (code != TSDB_CODE_SUCCESS) {
        pAPI->metaReaderFn.clearReader(&srcReader);
        // Same distinction as the by-name read above: only a confirmed not-found
        // may be shared as "not on this vnode".
        bool gone = vtbRefMetaCodeMeansTableGone(code);
        pEntry->errCode = gone ? TSDB_CODE_TDB_TABLE_NOT_EXIST : code;
        pEntry->pSchemaCache = NULL;
        *pLocalGoneAuthoritative = gone;
      } else {
        // The builder reports its own reason (OUT_OF_MEMORY, an index failure, or a
        // permanent verdict about the entry type); terrno is not consulted, so a
        // stale code can never turn a transient failure into a cacheable verdict.
        pEntry->errCode = vtbRefCreateSchemaCache(tableType, &srcReader, &pEntry->pSchemaCache);
        pAPI->metaReaderFn.clearReader(&srcReader);
      }
    } else if (tableType == TSDB_NORMAL_TABLE || tableType == TSDB_SUPER_TABLE || tableType == TSDB_VIRTUAL_NORMAL_TABLE) {
      pEntry->errCode = vtbRefCreateSchemaCache(tableType, &srcReader, &pEntry->pSchemaCache);
      if (pEntry->pSchemaCache != NULL && tableType == TSDB_VIRTUAL_NORMAL_TABLE) {
        code = vtbRefCopyColRefWrapper(&srcReader.me.colRef, &pEntry->colRef);
        if (code != TSDB_CODE_SUCCESS) {
          pAPI->metaReaderFn.clearReader(&srcReader);
          vtbRefFreeTableCacheEntry(pEntry);
          return code;
        }
      }
      pAPI->metaReaderFn.clearReader(&srcReader);
    } else {
      pAPI->metaReaderFn.clearReader(&srcReader);
      pEntry->errCode = TSDB_CODE_PAR_INVALID_REF_COLUMN;
      pEntry->pSchemaCache = NULL;
    }
  }

  // Share the answer only when it will hold for the rest of the statement. A
  // transient read/allocation failure is handed back to the caller instead, so
  // it fails exactly this ref and the next child re-reads the table. Over the
  // entry bound the answer is likewise returned unshared.
  if (vtbRefVerdictCacheable(pEntry->errCode) &&
      vtbRefTryPutCacheEntry(pTableCache, refDbName, refTableName, pEntry)) {
    // Success - free original struct only, schema cache owned by hash table copy
    taosMemoryFree(pEntry);
    *ppEntry = vtbRefGetCacheEntry(pTableCache, refDbName, refTableName);
    return TSDB_CODE_SUCCESS;
  }

  *ppEntry = pEntry;
  *pEntryOwned = true;
  return TSDB_CODE_SUCCESS;
}

// Try to validate source table and column using local vnode meta
static int32_t vtbRefValidateLocal(const SSysTableScanInfo* pInfo, SStorageAPI* pAPI, const char* refTableName,
                                   const char* refColName, int32_t* pErrCode) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaReader srcReader = {0};

  pAPI->metaReaderFn.initReader(&srcReader, pInfo->readHandle.vnode, META_READER_NOLOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
  srcReader.txnId = pInfo->readHandle.txnId;
  code = pAPI->metaReaderFn.getTableEntryByName(&srcReader, refTableName);

  if (code != TSDB_CODE_SUCCESS) {
    // Table not found locally - could be on another vnode or deleted
    pAPI->metaReaderFn.clearReader(&srcReader);
    *pErrCode = TSDB_CODE_TDB_TABLE_NOT_EXIST;
    return TSDB_CODE_SUCCESS;  // Not a fatal error, just table not on this vnode
  }

  // Table found locally, check column existence
  SSchemaWrapper* pSchemaRow = NULL;
  SSchemaWrapper* pTagSchema = NULL;
  if (srcReader.me.type == TSDB_NORMAL_TABLE) {
    pSchemaRow = &srcReader.me.ntbEntry.schemaRow;
  } else if (srcReader.me.type == TSDB_CHILD_TABLE) {
    // For child table, we need to get the super table schema
    int64_t suid = srcReader.me.ctbEntry.suid;
    pAPI->metaReaderFn.clearReader(&srcReader);

    pAPI->metaReaderFn.initReader(&srcReader, pInfo->readHandle.vnode, META_READER_NOLOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
    srcReader.txnId = pInfo->readHandle.txnId;
    code = pAPI->metaReaderFn.getTableEntryByUid(&srcReader, suid);
    if (code != TSDB_CODE_SUCCESS) {
      pAPI->metaReaderFn.clearReader(&srcReader);
      *pErrCode = TSDB_CODE_TDB_TABLE_NOT_EXIST;
      return TSDB_CODE_SUCCESS;
    }
    pSchemaRow = &srcReader.me.stbEntry.schemaRow;
    pTagSchema = &srcReader.me.stbEntry.schemaTag;
  } else if (srcReader.me.type == TSDB_SUPER_TABLE) {
    pSchemaRow = &srcReader.me.stbEntry.schemaRow;
    pTagSchema = &srcReader.me.stbEntry.schemaTag;
  } else {
    pAPI->metaReaderFn.clearReader(&srcReader);
    *pErrCode = TSDB_CODE_PAR_INVALID_REF_COLUMN;
    return TSDB_CODE_SUCCESS;
  }

  // Check column existence in schema
  bool found = false;
  for (int32_t j = 0; j < pSchemaRow->nCols; ++j) {
    if (strcmp(pSchemaRow->pSchema[j].name, refColName) == 0) {
      found = true;
      break;
    }
  }
  if (!found && pTagSchema) {
    for (int32_t j = 0; j < pTagSchema->nCols; ++j) {
      if (strcmp(pTagSchema->pSchema[j].name, refColName) == 0) {
        found = true;
        break;
      }
    }
  }

  pAPI->metaReaderFn.clearReader(&srcReader);
  *pErrCode = found ? TSDB_CODE_SUCCESS : TSDB_CODE_PAR_INVALID_REF_COLUMN;
  return TSDB_CODE_SUCCESS;
}

// Fetches the source table from the vnode that owns it. The answer is cached in
// the scan-level table cache when there is room. When the cache is full the
// entry is NOT dropped: it is handed back through ppOwnedEntry (caller-owned)
// so the caller can still recurse into a remote virtual table's reference
// chain, preserving the "past the bound we resolve uncached" contract.
static int32_t vtbRefValidateRemote(void* clientRpc, SEpSet* pMnodeEpSet, int32_t acctId, const char* refDbName,
                                    const char* refTableName, const char* refColName, uint64_t reqId,
                                    SExecTaskInfo* pTaskInfo, SHashObj* pDbVgInfoCache,
                                    SHashObj* pTableCache, int32_t localVgId, SVtbRefFailure* pFail,
                                    SVtbRefTableCacheEntry** ppOwnedEntry, bool localGoneAuthoritative) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  SDBVgInfo*    pDbVgInfo = NULL;
  STableMetaRsp metaRsp = {0};
  bool          metaRspInited = false;

  if (ppOwnedEntry != NULL) {
    *ppOwnedEntry = NULL;
  }

  // The scan's table cache is consulted by the caller (vtbRefGetTableEntry)
  // before we get here, so reaching this point means the source table has no
  // entry yet, or only the local "not on this vnode" placeholder.

  // Step 1: Get DB vgroup info (with caching)
  SDBVgInfo** ppCached = (SDBVgInfo**)taosHashGet(pDbVgInfoCache, refDbName, strlen(refDbName));
  if (ppCached) {
    pDbVgInfo = *ppCached;
  } else {
    code = vtbRefGetDbVgInfo(clientRpc, pMnodeEpSet, acctId, refDbName, reqId, pTaskInfo, &pDbVgInfo);
    if (code != TSDB_CODE_SUCCESS) {
      // DB doesn't exist or network error (existing err_code semantics kept)
      vtbRefFailSet(pFail, TSDB_CODE_MND_DB_NOT_EXIST, refDbName, NULL, NULL);
      // Memorize the verdict only when the mnode actually said so: a transport
      // failure must stay retryable by the remaining refs of this scan.
      if (code == TSDB_CODE_MND_DB_NOT_EXIST) {
        vtbRefPutNegativeCacheEntry(pTableCache, refDbName, refTableName, TSDB_CODE_MND_DB_NOT_EXIST);
      }
      code = TSDB_CODE_SUCCESS;  // not a fatal error for validation
      goto _return;
    }
    code = taosHashPut(pDbVgInfoCache, refDbName, strlen(refDbName), &pDbVgInfo, POINTER_BYTES);
    if (code == TSDB_CODE_DUP_KEY) {
      code = TSDB_CODE_SUCCESS;
    } else if (code != TSDB_CODE_SUCCESS) {
      freeVgInfo(pDbVgInfo);
      pDbVgInfo = NULL;
    }
    QUERY_CHECK_CODE(code, lino, _return);
  }

  // Step 2: Calculate vgId for the source table
  int32_t vgId = 0;
  SEpSet  vnodeEpSet = {0};
  char    dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)snprintf(dbFName, sizeof(dbFName), "%d.%s", acctId, refDbName);

  code = vtbRefGetVgId(pDbVgInfo, dbFName, refTableName, &vgId, &vnodeEpSet);
  if (code != TSDB_CODE_SUCCESS) {
    // Internal failure of the vg lookup (no vgroups / no hash range covers this
    // table), NOT a statement about the table: keep the stock err_code for this
    // row and leave the verdict uncached so later refs retry.
    vtbRefFailSet(pFail, TSDB_CODE_PAR_TABLE_NOT_EXIST, refDbName, refTableName, NULL);
    code = TSDB_CODE_SUCCESS;
    goto _return;
  }

  // If the target vnode is the same as the local vnode, the table was already
  // checked locally (and not found). Skip the RPC to avoid self-deadlock.
  // Memorize it only when that local miss was the meta reader's own "no such
  // table": a read failure, or a cross-db placeholder that hashed back here,
  // must stay retryable by the remaining refs of this scan. The reported
  // err_code/err_msg are unchanged either way -- this branch has no local error
  // code of its own to report, and the entry it was reached from is the
  // "not on this vnode" placeholder.
  if (vgId == localVgId) {
    vtbRefFailSet(pFail, TSDB_CODE_PAR_TABLE_NOT_EXIST, refDbName, refTableName, NULL);
    if (localGoneAuthoritative) {
      vtbRefPutNegativeCacheEntry(pTableCache, refDbName, refTableName, TSDB_CODE_PAR_TABLE_NOT_EXIST);
    }
    code = TSDB_CODE_SUCCESS;
    goto _return;
  }

  // Step 3: Fetch table schema from the target vnode
  code = vtbRefFetchTableSchema(clientRpc, &vnodeEpSet, acctId, refDbName, refTableName, vgId, reqId, pTaskInfo, &metaRsp);
  metaRspInited = true;
  if (code != TSDB_CODE_SUCCESS) {
    // Table doesn't exist on the target vnode
    vtbRefFailSet(pFail, TSDB_CODE_PAR_TABLE_NOT_EXIST, refDbName, refTableName, NULL);
    // Remember it only when the target vnode itself answered "not found". The
    // same code is also what a timeout, a transport failure, a send failure, a
    // deserialize error or an internal vnode error is mapped into above, and
    // caching one of those would turn a single transient hiccup into a
    // scan-long "table is gone" for every remaining ref to this table.
    if (vtbRefMetaCodeMeansTableGone(code)) {
      vtbRefPutNegativeCacheEntry(pTableCache, refDbName, refTableName, TSDB_CODE_PAR_TABLE_NOT_EXIST);
    }
    code = TSDB_CODE_SUCCESS;
    goto _return;
  }

  bool found = vtbRefColExistsInSchema(metaRsp.pSchemas, metaRsp.numOfColumns, metaRsp.numOfTags, refColName);
  if (!found) {
    vtbRefFailSet(pFail, TSDB_CODE_PAR_INVALID_REF_COLUMN, refDbName, refTableName, refColName);
  }

  // The entry carries the column refs the caller needs to follow the chain below a
  // virtual source, so it is built whether or not the scan has a table cache (the
  // cache is best effort): without one it is handed to the caller instead of being
  // shared. A virtual source whose entry cannot be built gets the failure reported,
  // since its own refs cannot be validated without it; a plain table's ref was
  // already validated against the response and keeps its verdict.
  if (pTableCache != NULL || ppOwnedEntry != NULL) {
    SVtbRefTableCacheEntry* pNewEntry = taosMemoryCalloc(1, sizeof(SVtbRefTableCacheEntry));
    int32_t cacheCode = (pNewEntry == NULL) ? TSDB_CODE_OUT_OF_MEMORY : TSDB_CODE_SUCCESS;
    if (cacheCode == TSDB_CODE_SUCCESS) {
      cacheCode = vtbRefCreateSchemaCacheFromMetaRsp(&metaRsp, &pNewEntry->pSchemaCache);
    }
    if (cacheCode == TSDB_CODE_SUCCESS) {
      pNewEntry->errCode = TSDB_CODE_SUCCESS;
      pNewEntry->tableType = metaRsp.tableType;
      // Copy colRef and tagRef for virtual tables so recursive chain resolution works
      if (vtbRefIsVirtualTableType(metaRsp.tableType)) {
        cacheCode = vtbRefCopyColRefWrapperFromMetaRsp(&metaRsp, &pNewEntry->colRef);
      }
    }
    if (cacheCode != TSDB_CODE_SUCCESS) {
      // Without the entry (or its column refs) the chain below a virtual source cannot
      // be followed, and a half-built entry would read as "no ref" if it were shared.
      // Release it, report this ref with the real code unless it already carries the
      // authoritative "no such column" verdict, and let the next child fetch again.
      vtbRefFreeTableCacheEntry(pNewEntry);
      if (vtbRefIsVirtualTableType(metaRsp.tableType) && pFail->errCode == TSDB_CODE_SUCCESS) {
        vtbRefFailSet(pFail, cacheCode, refDbName, refTableName, NULL);
      }
      goto _return;
    }
    if (pTableCache != NULL && vtbRefTryPutCacheEntry(pTableCache, refDbName, refTableName, pNewEntry)) {
      taosMemoryFree(pNewEntry);  // Free struct only, schema cache owned by hash table
    } else if (ppOwnedEntry != NULL) {
      *ppOwnedEntry = pNewEntry;  // no cache, or declined (bound/alloc): caller owns it, see ppOwnedEntry
    } else {
      vtbRefFreeTableCacheEntry(pNewEntry);  // declined and no caller to take it
    }
  }

_return:
  if (metaRspInited) {
    tFreeSTableMetaRsp(&metaRsp);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}


static int32_t vtbRefResolveEntryColumn(const SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo,
                                        const SVtbRefTableCacheEntry* pEntry, const char* refDbName,
                                        const char* refTableName, const char* refColName, SHashObj* pDbVgInfoCache,
                                        SHashObj* pTableCache, int32_t localVgId, SHashObj* pSeenRefs,
                                        int32_t depth, SVtbRefFailure* pFail) {
  if (pFail == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pEntry == NULL) {
    vtbRefFailSet(pFail, TSDB_CODE_PAR_INVALID_REF_COLUMN, refDbName, refTableName, refColName);
    return TSDB_CODE_SUCCESS;
  }

  if (pEntry->errCode != TSDB_CODE_SUCCESS) {
    int32_t errCode = (pEntry->errCode == TSDB_CODE_TDB_TABLE_NOT_EXIST) ? TSDB_CODE_PAR_TABLE_NOT_EXIST : pEntry->errCode;
    vtbRefFailSet(pFail, errCode, refDbName, refTableName, NULL);
    return TSDB_CODE_SUCCESS;
  }

  if (pEntry->pSchemaCache == NULL || !vtbRefCheckColumnInCache(pEntry->pSchemaCache, refColName)) {
    vtbRefFailSet(pFail, TSDB_CODE_PAR_INVALID_REF_COLUMN, refDbName, refTableName, refColName);
    return TSDB_CODE_SUCCESS;
  }

  if (!vtbRefIsVirtualTableType(pEntry->tableType)) {
    return TSDB_CODE_SUCCESS;
  }

  const SColRef* pRef = vtbRefFindColumnRefInEntry(pEntry, refColName);
  if (pRef == NULL || !pRef->hasRef) {
    return TSDB_CODE_SUCCESS;
  }

  // External-source refs are validated by FederatedScan/runtime metadata checks,
  // not by local/remote vnode schema traversal.
  if (pRef->refSourceName[0] != 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pRef->refDbName[0] == 0 || pRef->refTableName[0] == 0 || pRef->refColName[0] == 0) {
    vtbRefFailSet(pFail, TSDB_CODE_PAR_INVALID_REF_COLUMN, refDbName, refTableName, refColName);
    return TSDB_CODE_SUCCESS;
  }

  return vtbRefResolveSrcColumnChain(pInfo, pTaskInfo, pRef->refDbName, pRef->refTableName, pRef->refColName, pDbVgInfoCache,
                                     pTableCache, localVgId, pSeenRefs, depth + 1, pFail);
}

static int32_t vtbRefResolveSrcColumnChain(const SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo, const char* refDbName,
                                           const char* refTableName, const char* refColName, SHashObj* pDbVgInfoCache,
                                           SHashObj* pTableCache, int32_t localVgId, SHashObj* pSeenRefs,
                                           int32_t depth, SVtbRefFailure* pFail) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  char                     refKey[TSDB_DB_NAME_LEN + TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 3] = {0};
  int8_t                   seenMark = 1;
  bool                     addedSeen = false;
  bool                     entryOwned = false;
  bool                     localGoneAuthoritative = false;
  SVtbRefTableCacheEntry*  pEntry = NULL;
  SVtbRefTableCacheEntry*  pOwnedEntry = NULL;
  SVtbRefTableCacheEntry*  pRemoteOwned = NULL;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;

  if (pFail == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  // Record this hop BEFORE the depth/seen checks so a cycle shows the repeated
  // hop (a -> b -> a) and a depth failure names the hop that tipped over.
  vtbRefChainAppendHop(pFail, refDbName, refTableName, refColName);

  if (depth >= TSDB_MAX_VTABLE_REF_DEPTH) {
    vtbRefFailSet(pFail, TSDB_CODE_VTABLE_REF_DEPTH_EXCEEDED, refDbName, refTableName, refColName);
    return TSDB_CODE_SUCCESS;
  }

  (void)snprintf(refKey, sizeof(refKey), "%s.%s.%s", refDbName, refTableName, refColName);
  if (taosHashGet(pSeenRefs, refKey, strlen(refKey)) != NULL) {
    vtbRefFailSet(pFail, TSDB_CODE_VTABLE_INVALID_REF_COLUMN, refDbName, refTableName, refColName);
    return TSDB_CODE_SUCCESS;
  }

  code = taosHashPut(pSeenRefs, refKey, strlen(refKey), &seenMark, sizeof(seenMark));
  if (code == TSDB_CODE_DUP_KEY) {
    vtbRefFailSet(pFail, TSDB_CODE_VTABLE_INVALID_REF_COLUMN, refDbName, refTableName, refColName);
    return TSDB_CODE_SUCCESS;
  }
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  addedSeen = true;

  code = vtbRefGetTableEntry(pInfo, pAPI, refDbName, refTableName, pTableCache, &pEntry, &entryOwned,
                             &localGoneAuthoritative);
  if (code != TSDB_CODE_SUCCESS) {
    goto _return;
  }
  // Keep the call-owned pointer separately: pEntry is reset below before the
  // remote fetch, and an unshared entry must still be released on the way out.
  pOwnedEntry = entryOwned ? pEntry : NULL;

  if (pEntry != NULL && pEntry->errCode == TSDB_CODE_SUCCESS) {
    code = vtbRefResolveEntryColumn(pInfo, pTaskInfo, pEntry, refDbName, refTableName, refColName, pDbVgInfoCache,
                                    pTableCache, localVgId, pSeenRefs, depth, pFail);
    goto _return;
  }

  if (pEntry != NULL && pEntry->errCode != TSDB_CODE_TDB_TABLE_NOT_EXIST) {
    vtbRefFailFromEntry(pFail, pEntry, refDbName, refTableName);
    goto _return;
  }

  if (pInfo->readHandle.pMsgCb == NULL || pInfo->readHandle.pMsgCb->clientRpc == NULL) {
    // No RPC channel: keep the stock err_code/text, do not claim the table is gone
    vtbRefFailSet(pFail, TSDB_CODE_PAR_TABLE_NOT_EXIST, refDbName, refTableName, NULL);
    pFail->useGenericMsg = true;
    goto _return;
  }

  pEntry = NULL;
  code = vtbRefValidateRemote(pInfo->readHandle.pMsgCb->clientRpc, (SEpSet*)&pInfo->epSet, pInfo->accountId,
                              refDbName, refTableName, refColName, pTaskInfo->id.queryId,
                              pTaskInfo, pDbVgInfoCache, pTableCache, localVgId, pFail, &pRemoteOwned,
                              localGoneAuthoritative);
  if (code != TSDB_CODE_SUCCESS) {
    goto _return;
  }

  // After remote validation succeeds, check if the target is a virtual table
  // and recursively resolve its reference chain. Prefer the caller-owned entry
  // when the scan cache was full: the cache then still holds the local
  // "not on this vnode" placeholder, which must not hide the authoritative
  // answer (that would silently skip the chain).
  if (pFail->errCode == TSDB_CODE_SUCCESS) {
    SVtbRefTableCacheEntry* pRemoteEntry = pRemoteOwned;
    if (pRemoteEntry == NULL) {
      pRemoteEntry = vtbRefGetCacheEntry(pTableCache, refDbName, refTableName);
    }
    if (pRemoteEntry != NULL && vtbRefIsVirtualTableType(pRemoteEntry->tableType)) {
      code = vtbRefResolveEntryColumn(pInfo, pTaskInfo, pRemoteEntry, refDbName, refTableName, refColName,
                                      pDbVgInfoCache, pTableCache, localVgId, pSeenRefs, depth, pFail);
      goto _return;
    }
  }

_return:
  if (pOwnedEntry != NULL) {
    vtbRefFreeTableCacheEntry(pOwnedEntry);
  }
  if (pRemoteOwned != NULL) {
    vtbRefFreeTableCacheEntry(pRemoteOwned);
  }
  if (addedSeen) {
    TAOS_UNUSED(taosHashRemove(pSeenRefs, refKey, strlen(refKey)));
  }
  return code;
}

typedef struct {
  int32_t errCode;
  SGetExtSourceRsp source;
} SVtbRefExternalSource;

typedef struct {
  char sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  char dbName[TSDB_DB_NAME_LEN];
  char schemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char objectName[TSDB_TABLE_NAME_LEN];
} SVtbRefExternalTableKey;

typedef struct {
  int32_t errCode;
  SExtTableMeta *pMeta;
  // Remote-side detail captured when the connector failed (empty on success or
  // when the failure produced no remote information).  Reported in the
  // SHOW VTABLE VALIDATE error text so the user sees the external source's own
  // diagnostics.
  char errMsg[TSDB_EXT_ERR_MSG_LEN];
} SVtbRefExternalTable;

typedef struct {
  SHashObj *pSources;
  SHashObj *pTables;
} SVtbRefExternalCache;

static void vtbRefFreeExternalTable(void *pValue) {
  SVtbRefExternalTable *pTable = pValue;
  extConnectorFreeTableSchema(pTable->pMeta);
}

static int32_t vtbRefFetchExternalSource(const SSysTableScanInfo *pInfo, const char *source,
                                        SGetExtSourceRsp *pSource) {
  if (pInfo->readHandle.pMsgCb == NULL || pInfo->readHandle.pMsgCb->clientRpc == NULL) {
    return TSDB_CODE_APP_ERROR;
  }
  SGetExtSourceReq request = {0};
  tstrncpy(request.source_name, source, sizeof(request.source_name));
  int32_t length = tSerializeSGetExtSourceReq(NULL, 0, &request);
  if (length < 0) return length;
  void *buffer = rpcMallocCont(length);
  if (buffer == NULL) return terrno;
  int32_t code = tSerializeSGetExtSourceReq(buffer, length, &request);
  if (code < 0) {
    rpcFreeCont(buffer);
    return code;
  }
  SRpcMsg requestMsg = {.msgType = TDMT_MND_GET_EXT_SOURCE, .pCont = buffer, .contLen = length,
                        .info.notFreeAhandle = 1};
  SRpcMsg response = {0};
  code = rpcSendRecv(pInfo->readHandle.pMsgCb->clientRpc, (SEpSet *)&pInfo->epSet, &requestMsg, &response);
  if (code == TSDB_CODE_SUCCESS) code = response.code;
  if (code == TSDB_CODE_SUCCESS) {
    code = tDeserializeSGetExtSourceRsp(response.pCont, response.contLen, pSource);
  }
  rpcFreeCont(response.pCont);
  return code;
}

static int32_t vtbRefGetExternalMeta(const SSysTableScanInfo *pInfo, const SReferenceEntry *pReference,
                                    SVtbRefExternalCache *pCache, EExtSourceType *pSourceType,
                                    const SExtTableMeta **ppMeta, char *errMsg, int32_t errMsgLen) {
  if (NULL != errMsg && errMsgLen > 0) {
    errMsg[0] = '\0';
  }
  if (pCache->pSources == NULL) {
    pCache->pSources = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (pCache->pSources == NULL) return terrno;
  }
  if (pCache->pTables == NULL) {
    pCache->pTables = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (pCache->pTables == NULL) return terrno;
    taosHashSetFreeFp(pCache->pTables, vtbRefFreeExternalTable);
  }
  int32_t sourceLen = strlen(pReference->sourceName);
  SVtbRefExternalSource *pSource = taosHashGet(pCache->pSources, pReference->sourceName, sourceLen);
  if (pSource == NULL) {
    SVtbRefExternalSource source = {0};
    source.errCode = vtbRefFetchExternalSource(pInfo, pReference->sourceName, &source.source);
    int32_t code = taosHashPut(pCache->pSources, pReference->sourceName, sourceLen, &source, sizeof(source));
    if (code != TSDB_CODE_SUCCESS) return code;
    pSource = taosHashGet(pCache->pSources, pReference->sourceName, sourceLen);
    if (pSource == NULL) return TSDB_CODE_APP_ERROR;
  }
  if (pSource->errCode != TSDB_CODE_SUCCESS) return pSource->errCode;
  const SGetExtSourceRsp *source = &pSource->source;
  *pSourceType = source->type;

  // Fixed, zero-filled fields preserve object identity even when names contain dots.
  SVtbRefExternalTableKey key = {0};
  tstrncpy(key.sourceName, pReference->sourceName, sizeof(key.sourceName));
  tstrncpy(key.dbName, pReference->dbName, sizeof(key.dbName));
  tstrncpy(key.schemaName, pReference->schemaName, sizeof(key.schemaName));
  tstrncpy(key.objectName, pReference->objectName, sizeof(key.objectName));
  SVtbRefExternalTable *pCached = taosHashGet(pCache->pTables, &key, sizeof(key));
  if (pCached != NULL) {
    *ppMeta = pCached->pMeta;
    if (NULL != errMsg && errMsgLen > 0) {
      tstrncpy(errMsg, pCached->errMsg, (size_t)errMsgLen);
    }
    return pCached->errCode;
  }

  SExtSourceCfg config = {.source_type = source->type, .port = source->port, .meta_version = source->meta_version};
  tstrncpy(config.source_name, source->source_name, sizeof(config.source_name));
  tstrncpy(config.host, source->host, sizeof(config.host));
  tstrncpy(config.user, source->user, sizeof(config.user));
  tstrncpy(config.password, source->password, sizeof(config.password));
  tstrncpy(config.default_database, source->database, sizeof(config.default_database));
  tstrncpy(config.default_schema, source->schema_name, sizeof(config.default_schema));
  tstrncpy(config.options, source->options, sizeof(config.options));
  SExtConnectorHandle *connection = NULL;
  SVtbRefExternalTable cached = {0};
  SExtTableNode table = {.sourceType = source->type};
  tstrncpy(table.sourceName, pReference->sourceName, sizeof(table.sourceName));
  if (source->type == EXT_SOURCE_ORACLE) {
    // Saved Oracle references keep the schema in dbName, while the provider
    // expects its single namespace level in schemaName.
    tstrncpy(table.schemaName, pReference->dbName, sizeof(table.schemaName));
  } else {
    tstrncpy(table.table.dbName, pReference->dbName, sizeof(table.table.dbName));
    tstrncpy(table.schemaName, pReference->schemaName, sizeof(table.schemaName));
  }
  tstrncpy(table.table.tableName, pReference->objectName, sizeof(table.table.tableName));
  SExtConnectorError connErr = {0};
  cached.errCode = extConnectorOpenEx(&config, &connection, &connErr);
  if (cached.errCode == TSDB_CODE_SUCCESS) {
    cached.errCode = extConnectorGetTableSchemaEx(connection, &table, &cached.pMeta, &connErr);
  }
  extConnectorClose(connection);
  if (cached.errCode == TSDB_CODE_SUCCESS && cached.pMeta == NULL) {
    cached.errCode = TSDB_CODE_EXT_TABLE_NOT_EXIST;
  }
  if (cached.errCode != TSDB_CODE_SUCCESS) {
    (void)extFormatErrorDetail(&connErr, cached.errMsg, (int32_t)sizeof(cached.errMsg));
    if (NULL != errMsg && errMsgLen > 0) {
      tstrncpy(errMsg, cached.errMsg, (size_t)errMsgLen);
    }
  }
  int32_t code = taosHashPut(pCache->pTables, &key, sizeof(key), &cached, sizeof(cached));
  if (code != TSDB_CODE_SUCCESS) {
    extConnectorFreeTableSchema(cached.pMeta);
    return code;
  }
  *ppMeta = cached.pMeta;
  return cached.errCode;
}

static int32_t vtbRefValidateExternal(const SSysTableScanInfo *pInfo, SExecTaskInfo *pTaskInfo,
                                     const SReferenceEntry *pReference, const SColRef *pRef,
                                     const SSchema *pSchema, SVtbRefExternalCache *pCache,
                                     char *errMsg, int32_t errMsgLen) {
  EExtSourceType sourceType = 0;
  const SExtTableMeta *metadata = NULL;
  int32_t code = vtbRefGetExternalMeta(pInfo, pReference, pCache, &sourceType, &metadata, errMsg, errMsgLen);
  if (code == TSDB_CODE_SUCCESS) {
    int32_t timeIndex = -1;
    SExternalBindingContext binding = {VTABLE_BINDING_REFERENCE, pReference->timeColumn};
    code = nodesValidateExternalFilterCurrentMetaEx(sourceType, metadata,
        pRef ? pRef->filterCondJson : NULL, pRef ? pRef->filterCondLen : 0,
        NULL, pInfo->charsetCxt, NULL, 0, &timeIndex, &binding);
    if (code == TSDB_CODE_SUCCESS && timeIndex >= 0) {
      int8_t precision = pTaskInfo->storageAPI.metaFn.getVnodePrecision(pInfo->readHandle.vnode);
      const SExtColumnDef* axis = &metadata->pCols[timeIndex];
      int8_t src = extTimestampTypePrecision(sourceType, axis->extTypeName,
                                             metadata->tsPrecision);
      if (!isTimePrecisionCompatible(src, precision, TS_PRECISION_NO_LOSS)) {
        code = TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE;
      }
    }
    if (code == TSDB_CODE_SUCCESS && pRef != NULL) {
      int32_t index = extFindColumnIndex(sourceType, metadata, pRef->refColName);
      if (index < 0) {
        code = TSDB_CODE_PAR_INVALID_REF_COLUMN;
      } else {
        SDataType mapped = {0};
        code = extTypeNameToTDengineType(sourceType, metadata->pCols[index].extTypeName,
                                         metadata->pCols[index].extCharsetName, &mapped);
        if (code == TSDB_CODE_SUCCESS && pSchema != NULL && mapped.type != pSchema->type) {
          code = TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE;
        }
      }
    }
  }
  return code;
}

static int32_t validateSrcTableColRef(const SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo, SSchemaWrapper* pSchema,
                                      SColRefWrapper* pColRef, const SVirtualTableRefInfo* pRef, SArray* pResult,
                                      SArray* pFailures, SVtbRefExternalCache *pExternalCache) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SStorageAPI* pAPI = &pTaskInfo->storageAPI;

  if (pSchema == NULL || pColRef == NULL || pResult == NULL || pFailures == NULL || pRef == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  // seed-hop names for the failure chain (the virtual table's own column)
  char vDbName[TSDB_DB_NAME_LEN] = {0};
  char vTbName[TSDB_TABLE_NAME_LEN] = {0};
  vtbRefVarStrToPlain(vDbName, sizeof(vDbName), pRef->vDbName);
  vtbRefVarStrToPlain(vTbName, sizeof(vTbName), pRef->vTableName);

  int32_t localVgId = 0;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, NULL, &localVgId, NULL);

  // Source-table and db-vgroup answers are cached per scan, not per virtual
  // table: the children of one virtual super table reference the same source
  // tables over and over, and each miss costs a blocking cross-vnode RPC.
  SHashObj* pDbVgInfoCache = NULL;
  SHashObj* pTableCache = NULL;
  vtbRefEnsureScanCaches(pInfo, &pDbVgInfoCache, &pTableCache);
  if (pDbVgInfoCache == NULL || pTableCache == NULL) {
    return terrno;  // keeps the stock out-of-memory failure of the per-call hashes
  }

  // Cycle detection only ever spans one chain: every hop removes its own mark
  // on the way out, so the set is empty again between two refs.
  SHashObj* pSeenRefs = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (pSeenRefs == NULL) {
    return terrno;
  }

  for (int32_t i = 0; i < pSchema->nCols; ++i) {
    SVtbRefFailure fail;
    memset(&fail, 0, sizeof(fail));

    // virtual_col_name pre-filter: a non-matching column is not validated and
    // produces no failure entry, but pResult stays aligned with the schema.
    if (!pInfo->condDisabled && pInfo->condCols.virtual_col_name > 0) {
      char vColName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(vColName, pSchema->pSchema[i].name);
      if (!sysCondKeep(&pInfo->cond, pInfo->condCols.virtual_col_name, vColName)) {
        code = vtbRefPushValidateResult(pResult, pFailures, TSDB_CODE_SUCCESS, NULL);
        QUERY_CHECK_CODE(code, lino, _cleanup);
        continue;
      }
    }

    if (i == 0 || pColRef == NULL || i >= pColRef->nCols || !pColRef->pColRef[i].hasRef) {
      code = vtbRefPushValidateResult(pResult, pFailures, TSDB_CODE_SUCCESS, NULL);
      QUERY_CHECK_CODE(code, lino, _cleanup);
      continue;
    }

    qDebug("vtb-ref validate col idx:%d src:%s db:%s tb:%s col:%s", i, pColRef->pColRef[i].refSourceName,
           pColRef->pColRef[i].refDbName, pColRef->pColRef[i].refTableName, pColRef->pColRef[i].refColName);

    if (pColRef->pColRef[i].refSourceName[0] != 0) {
      const SReferenceEntry *pReference =
          tVtableReferenceForColumn(pRef->pReferenceExt, pColRef->pColRef[i].id);
      int32_t validation = pReference == NULL ? TSDB_CODE_SUCCESS :
          vtbRefValidateExternal(pInfo, pTaskInfo, pReference, &pColRef->pColRef[i], &pSchema->pSchema[i],
                                 pExternalCache, fail.extDetail, (int32_t)sizeof(fail.extDetail));
      if (validation != TSDB_CODE_SUCCESS) {
        vtbRefFailSet(&fail, validation, pColRef->pColRef[i].refDbName,
                      pColRef->pColRef[i].refTableName, pColRef->pColRef[i].refColName);
      }
      code = vtbRefPushValidateResult(pResult, pFailures, validation,
                                     validation == TSDB_CODE_SUCCESS ? NULL : &fail);
      QUERY_CHECK_CODE(code, lino, _cleanup);
      continue;
    }

    const char* refDbName = pColRef->pColRef[i].refDbName;
    const char* refTableName = pColRef->pColRef[i].refTableName;
    const char* refColName = pColRef->pColRef[i].refColName;

    vtbRefChainAppendHop(&fail, vDbName, vTbName, pSchema->pSchema[i].name);
    code = vtbRefResolveSrcColumnChain(pInfo, pTaskInfo, refDbName, refTableName, refColName,
                                       pDbVgInfoCache, pTableCache, localVgId, pSeenRefs, 0, &fail);
    QUERY_CHECK_CODE(code, lino, _cleanup);

    code = vtbRefPushValidateResult(pResult, pFailures, fail.errCode, &fail);
    QUERY_CHECK_CODE(code, lino, _cleanup);
  }

  // Validate tag-ref chains
  for (int32_t i = 0; i < pColRef->nTagRefs; ++i) {
    SVtbRefFailure fail;
    memset(&fail, 0, sizeof(fail));

    if (!pColRef->pTagRef[i].hasRef) {
      code = vtbRefPushValidateResult(pResult, pFailures, TSDB_CODE_SUCCESS, NULL);
      QUERY_CHECK_CODE(code, lino, _cleanup);
      continue;
    }

    qDebug("vtb-ref validate tag idx:%d src:%s db:%s tb:%s col:%s", i, pColRef->pTagRef[i].refSourceName,
           pColRef->pTagRef[i].refDbName, pColRef->pTagRef[i].refTableName, pColRef->pTagRef[i].refColName);

    if (pColRef->pTagRef[i].refSourceName[0] != 0) {
      code = vtbRefPushValidateResult(pResult, pFailures, TSDB_CODE_SUCCESS, NULL);
      QUERY_CHECK_CODE(code, lino, _cleanup);
      continue;
    }

    const char* refDbName = pColRef->pTagRef[i].refDbName;
    const char* refTableName = pColRef->pTagRef[i].refTableName;
    const char* refColName = pColRef->pTagRef[i].refColName;

    vtbRefChainAppendHop(&fail, vDbName, vTbName, pColRef->pTagRef[i].colName);
    code = vtbRefResolveSrcColumnChain(pInfo, pTaskInfo, refDbName, refTableName, refColName,
                                       pDbVgInfoCache, pTableCache, localVgId, pSeenRefs, 0, &fail);
    QUERY_CHECK_CODE(code, lino, _cleanup);

    code = vtbRefPushValidateResult(pResult, pFailures, fail.errCode, &fail);
    QUERY_CHECK_CODE(code, lino, _cleanup);
  }

_cleanup:
  // The table/vgInfo caches belong to the scan (pInfo) and outlive this call;
  // only the per-vtable cycle-detection set is released here.
  taosHashCleanup(pSeenRefs);

  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t vtbRefFillReferenceFields(const SSDataBlock *pBlock, int32_t row,
                                        const SReferenceEntry *pReference) {
  if (pReference == NULL) {
    for (int32_t i = 10; i < 13; ++i) {
      SColumnInfoData *column = taosArrayGet(pBlock->pDataBlock, i);
      colDataSetNULL(column, row);
    }
    return TSDB_CODE_SUCCESS;
  }
  char alias[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char time[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  char object[TSDB_EXT_SOURCE_NAME_LEN + TSDB_DB_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN +
              TSDB_TABLE_NAME_LEN + 4 + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(alias, pReference->alias);
  STR_TO_VARSTR(time, pReference->timeColumn);
  int32_t len = tsnprintf(varDataVal(object), sizeof(object) - VARSTR_HEADER_SIZE,
                          "%s.%s%s%s%s%s", pReference->sourceName, pReference->dbName,
                          pReference->dbName[0] ? "." : "", pReference->schemaName,
                          pReference->schemaName[0] ? "." : "", pReference->objectName);
  varDataSetLen(object, len);
  const char *values[] = {alias, object, time};
  for (int32_t i = 0; i < 3; ++i) {
    SColumnInfoData *column = taosArrayGet(pBlock->pDataBlock, 10 + i);
    TAOS_CHECK_RETURN(colDataSetVal(column, row, values[i], false));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t sysTableFillOneVirtualTableRefImpl(const SSysTableScanInfo* pInfo, SExecTaskInfo* pTaskInfo,
                                                  const char* dbname, int32_t* pNumOfRows, const SSDataBlock* dataBlock,
                                                  SSchemaWrapper* schemaRow, SSchemaWrapper* schemaTag,
                                                  SColRefWrapper* pColRef, SVirtualTableRefInfo* pRef) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (schemaRow == NULL || schemaRow->pSchema == NULL) {
    qError("sysTableFillOneVirtualTableRefImpl schemaRow or pSchema is NULL");
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t numOfRows = *pNumOfRows;
  int32_t declarationCount = pRef->pReferenceExt ? pRef->pReferenceExt->nReferences : 0;
  TAOS_CHECK_RETURN(blockDataEnsureCapacity((SSDataBlock *)dataBlock,
      numOfRows + schemaRow->nCols + (pColRef ? pColRef->nTagRefs : 0) + declarationCount));

  int32_t numOfCols = schemaRow->nCols;

  // destroyed at _end: must read NULL on every path that reaches _end before init
  SArray* pFailures = NULL;
  SVtbRefExternalCache externalCache = {0};
  SArray* pResult = taosArrayInit(numOfCols, sizeof(int32_t));
  if (pResult == NULL) {
    QUERY_CHECK_CODE(code = terrno, lino, _end);
  }
  // Parallel to pResult: heap failure detail per validated ref, NULL on success.
  pFailures = taosArrayInit(numOfCols, POINTER_BYTES);
  if (pFailures == NULL) {
    QUERY_CHECK_CODE(code = terrno, lino, _end);
  }
  // Only validate if pColRef is valid, otherwise just fill with error codes
  if (pColRef != NULL) {
    code = validateSrcTableColRef(pInfo, pTaskInfo, schemaRow, pColRef, pRef, pResult, pFailures, &externalCache);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    // Fill pResult with success codes for all columns (columns without refs)
    for (int32_t i = 0; i < numOfCols; ++i) {
      int32_t errCode = TSDB_CODE_SUCCESS;
      SVtbRefFailure* pNone = NULL;
      if (NULL == taosArrayPush(pResult, &errCode) || NULL == taosArrayPush(pFailures, &pNone)) {
        code = terrno;
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }

  for (int32_t i = 1; i < numOfCols; ++i) {
    SColumnInfoData* pColInfoData = NULL;

    // Check if this column has a valid reference
    bool hasValidRef = (pColRef != NULL && i < pColRef->nCols && pColRef->pColRef[i].hasRef);

    // virtual db name
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 0);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, pRef->vDbName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // virtual stable name
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 1);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, pRef->vStbName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // virtual table name
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 2);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, pRef->vTableName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // virtual col name
    char vColName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(vColName, schemaRow->pSchema[i].name);

    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 3);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, vColName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // src db name
    char db[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    if (hasValidRef) {
      STR_TO_VARSTR(db, pColRef->pColRef[i].refDbName);
    } else {
      STR_TO_VARSTR(db, "");
    }

    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 4);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, db, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // src table name
    char srcTableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    if (hasValidRef) {
      STR_TO_VARSTR(srcTableName, pColRef->pColRef[i].refTableName);
    } else {
      STR_TO_VARSTR(srcTableName, "");
    }

    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 5);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, srcTableName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // src col name
    char srcColName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    if (hasValidRef) {
      STR_TO_VARSTR(srcColName, pColRef->pColRef[i].refColName);
    } else {
      STR_TO_VARSTR(srcColName, "");
    }

    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 6);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, srcColName, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // type (col ref type: 0=column, 1=tag)
    int32_t colType = 0;  // default: column reference
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 7);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&colType, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // err_code
    int32_t* pColErrCode = (int32_t*)taosArrayGet(pResult, i);
    int64_t  errCodeVal = pColErrCode ? (int64_t)(*pColErrCode) : 0;
    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 8);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&errCodeVal, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // err_msg
    char             errMsg[TSDB_SHOW_VALIDATE_VIRTUAL_TABLE_ERROR + VARSTR_HEADER_SIZE] = {0};
    SVtbRefFailure** ppColFail = (SVtbRefFailure**)taosArrayGet(pFailures, i);
    code = buildVtbRefErrMsg((ppColFail != NULL && *ppColFail != NULL) ? *ppColFail : NULL, errMsg, sizeof(errMsg));
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(dataBlock->pDataBlock, 9);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, errMsg, false);
    QUERY_CHECK_CODE(code, lino, _end);
    const SReferenceEntry *pReference = hasValidRef ?
        tVtableReferenceForColumn(pRef->pReferenceExt, pColRef->pColRef[i].id) : NULL;
    code = vtbRefFillReferenceFields(dataBlock, numOfRows, pReference);
    QUERY_CHECK_CODE(code, lino, _end);
    ++numOfRows;
  }

  // Output tag-ref validation results
  if (pColRef != NULL && pColRef->pTagRef != NULL && pColRef->nTagRefs > 0) {
    for (int32_t i = 0; i < pColRef->nTagRefs; ++i) {
      SColumnInfoData* pColInfoData = NULL;

      bool hasValidRef = pColRef->pTagRef[i].hasRef;

      // virtual db name
      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 0);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, pRef->vDbName, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // virtual stable name
      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 1);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, pRef->vStbName, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // virtual table name
      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 2);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, pRef->vTableName, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // virtual tag name
      char vTagName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      if (schemaTag != NULL && i < schemaTag->nCols) {
        STR_TO_VARSTR(vTagName, schemaTag->pSchema[i].name);
      } else {
        STR_TO_VARSTR(vTagName, pColRef->pTagRef[i].colName);
      }

      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 3);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, vTagName, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // src db name
      char db[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      if (hasValidRef) {
        STR_TO_VARSTR(db, pColRef->pTagRef[i].refDbName);
      } else {
        STR_TO_VARSTR(db, "");
      }

      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 4);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, db, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // src table name
      char srcTableName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      if (hasValidRef) {
        STR_TO_VARSTR(srcTableName, pColRef->pTagRef[i].refTableName);
      } else {
        STR_TO_VARSTR(srcTableName, "");
      }

      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 5);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, srcTableName, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // src col name
      char srcColName[TSDB_COL_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      if (hasValidRef) {
        STR_TO_VARSTR(srcColName, pColRef->pTagRef[i].refColName);
      } else {
        STR_TO_VARSTR(srcColName, "");
      }

      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 6);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, srcColName, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // type (1 = tag reference)
      int32_t colType = 1;
      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 7);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&colType, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // err_code
      int32_t* pTagErrCode = (int32_t*)taosArrayGet(pResult, numOfCols + i);
      int64_t  tagErrCodeVal = pTagErrCode ? (int64_t)(*pTagErrCode) : 0;
      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 8);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&tagErrCodeVal, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // err_msg
      char             errMsg[TSDB_SHOW_VALIDATE_VIRTUAL_TABLE_ERROR + VARSTR_HEADER_SIZE] = {0};
      SVtbRefFailure** ppTagFail = (SVtbRefFailure**)taosArrayGet(pFailures, numOfCols + i);
      code = buildVtbRefErrMsg((ppTagFail != NULL && *ppTagFail != NULL) ? *ppTagFail : NULL, errMsg, sizeof(errMsg));
      QUERY_CHECK_CODE(code, lino, _end);

      pColInfoData = taosArrayGet(dataBlock->pDataBlock, 9);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, errMsg, false);
      QUERY_CHECK_CODE(code, lino, _end);
      code = vtbRefFillReferenceFields(dataBlock, numOfRows, NULL);
      QUERY_CHECK_CODE(code, lino, _end);
      ++numOfRows;
    }
  }

  for (int32_t i = 0; i < declarationCount; ++i) {
    const SReferenceEntry *declaration = &pRef->pReferenceExt->pReferences[i];
    bool used = false;
    for (int32_t j = 0; j < pRef->pReferenceExt->nBindings; ++j) {
      const SVtableBindingLink *link = &pRef->pReferenceExt->pBindings[j];
      if (link->bindingKind == VTABLE_BINDING_REFERENCE && strcmp(link->alias, declaration->alias) == 0) {
        used = true;
        break;
      }
    }
    if (used) continue;
    for (int32_t j = 0; j < 13; ++j) {
      SColumnInfoData *column = taosArrayGet(dataBlock->pDataBlock, j);
      colDataSetNULL(column, numOfRows);
    }
    const char *names[] = {pRef->vDbName, pRef->vStbName, pRef->vTableName};
    for (int32_t j = 0; j < 3; ++j) {
      SColumnInfoData *column = taosArrayGet(dataBlock->pDataBlock, j);
      code = colDataSetVal(column, numOfRows, names[j], false);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    char sourceDb[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    char sourceTable[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(sourceDb, declaration->dbName);
    STR_TO_VARSTR(sourceTable, declaration->objectName);
    SColumnInfoData *sourceColumn = taosArrayGet(dataBlock->pDataBlock, 4);
    code = colDataSetVal(sourceColumn, numOfRows, sourceDb, false);
    QUERY_CHECK_CODE(code, lino, _end);
    sourceColumn = taosArrayGet(dataBlock->pDataBlock, 5);
    code = colDataSetVal(sourceColumn, numOfRows, sourceTable, false);
    QUERY_CHECK_CODE(code, lino, _end);
    int32_t declarationType = 2;
    SColumnInfoData *column = taosArrayGet(dataBlock->pDataBlock, 7);
    code = colDataSetVal(column, numOfRows, (char *)&declarationType, false);
    QUERY_CHECK_CODE(code, lino, _end);
    int64_t validation = vtbRefValidateExternal(pInfo, pTaskInfo, declaration, NULL, NULL, &externalCache,
                                                NULL, 0);
    column = taosArrayGet(dataBlock->pDataBlock, 8);
    code = colDataSetVal(column, numOfRows, (char *)&validation, false);
    QUERY_CHECK_CODE(code, lino, _end);
    char message[TSDB_SHOW_VALIDATE_VIRTUAL_TABLE_ERROR + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(message, validation == TSDB_CODE_SUCCESS ? "" : tstrerror((int32_t)validation));
    column = taosArrayGet(dataBlock->pDataBlock, 9);
    code = colDataSetVal(column, numOfRows, message, false);
    QUERY_CHECK_CODE(code, lino, _end);
    code = vtbRefFillReferenceFields(dataBlock, numOfRows, declaration);
    QUERY_CHECK_CODE(code, lino, _end);
    ++numOfRows;
  }

  *pNumOfRows = numOfRows;
_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  vtbRefFailuresDestroy(pFailures);
  taosArrayDestroy(pResult);
  taosHashCleanup(externalCache.pTables);
  taosHashCleanup(externalCache.pSources);
  return code;
}

static SSDataBlock* buildInfoSchemaTableMetaBlock(char* tableName) {
  size_t               size = 0;
  const SSysTableMeta* pMeta = NULL;
  getInfosDbMeta(&pMeta, &size);

  int32_t index = 0;
  for (int32_t i = 0; i < size; ++i) {
    if (strcmp(pMeta[i].name, tableName) == 0) {
      index = i;
      break;
    }
  }

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    terrno = code;
    return NULL;
  }

  for (int32_t i = 0; i < pMeta[index].colNum; ++i) {
    SColumnInfoData colInfoData =
        createColumnInfoData(pMeta[index].schema[i].type, pMeta[index].schema[i].bytes, i + 1);
    code = blockDataAppendColInfo(pBlock, &colInfoData);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      blockDataDestroy(pBlock);
      pBlock = NULL;
      terrno = code;
      break;
    }
  }

  return pBlock;
}

static SSDataBlock* sysGetScratchBlock(SSysTableScanInfo* pInfo, const char* tableName) {
  if (pInfo->pScratchBlock != NULL && strcmp(pInfo->scratchTable, tableName) == 0) {
    blockDataCleanup(pInfo->pScratchBlock);
    return pInfo->pScratchBlock;
  }
  blockDataDestroy(pInfo->pScratchBlock);
  pInfo->pScratchBlock = NULL;
  pInfo->scratchTable[0] = '\0';
  SSDataBlock* p = buildInfoSchemaTableMetaBlock((char*)tableName);
  if (p != NULL) {
    pInfo->pScratchBlock = p;
    tstrncpy(pInfo->scratchTable, tableName, sizeof(pInfo->scratchTable));
  }
  return p;
}

// Release a per-call accumulator block. When it is the shared scratch buffer it
// stays allocated (rows cleared) for the next call; any other block is owned by
// the caller and destroyed.
static void sysReleaseAccumBlock(SSysTableScanInfo* pInfo, SSDataBlock* pBlock) {
  if (pBlock == NULL) return;
  if (pBlock == pInfo->pScratchBlock) {
    blockDataCleanup(pBlock);
    return;
  }
  blockDataDestroy(pBlock);
}

// One line per completed local scan, consumed by the pytest scan-statistics
// cases. Debug level: the test dnode must set qDebugFlag with DEBUG_DEBUG.
static void sysScanLogStats(const SSysTableScanInfo* pInfo, const char* tableName,
                            SExecTaskInfo* pTaskInfo) {
  qDebug("sys table scan stats: table:%s entries:%" PRId64 " stbFetch:%" PRId64 " rows:%" PRId64 " %s", tableName,
         pInfo->nEntriesSeen, pInfo->nStbFetch, pInfo->nRowsBuilt, GET_TASKID(pTaskInfo));
}

int32_t buildDbTableInfoBlock(const SSysTableScanInfo* pInfo, const SSDataBlock* p,
                              const SSysTableMeta* pSysDbTableMeta, size_t size, const char* dbName, int64_t* pRows) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char    n[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  int32_t numOfRows = p->info.rows;

  for (int32_t i = 0; i < size; ++i) {
    const SSysTableMeta* pm = &pSysDbTableMeta[i];
    if (!pInfo->sysInfo && pm->sysInfo) {
      continue;
    }
#ifdef TD_ENTERPRISE
    if (dbName[0] == 'i') {
      if (pm->privCat == PRIV_CAT_BASIC) {
        if (pInfo->privInfoBasic == 0) continue;
      } else if (pm->privCat == PRIV_CAT_PRIVILEGED) {
        if (pInfo->privInfoPrivileged == 0) continue;
      } else if (pm->privCat == PRIV_CAT_SECURITY) {
        if (pInfo->privInfoSec == 0) continue;
      } else if (pm->privCat == PRIV_CAT_AUDIT) {
        if (pInfo->privInfoAudit == 0) continue;
      }
    } else if (dbName[0] == 'p') {
      if (pm->privCat == PRIV_CAT_BASIC) {
        if (pInfo->privPerfBasic == 0) continue;
      } else if (pm->privCat == PRIV_CAT_PRIVILEGED) {
        if (pInfo->privPerfPrivileged == 0) continue;
      }
    }
#endif

    if (strcmp(pm->name, TSDB_INS_TABLE_USERS_FULL) == 0) {
      continue;
    }

    SColumnInfoData* pColInfoData = taosArrayGet(p->pDataBlock, 0);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

    STR_TO_VARSTR(n, pm->name);
    code = colDataSetVal(pColInfoData, numOfRows, n, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // database name
    STR_TO_VARSTR(n, dbName);
    pColInfoData = taosArrayGet(p->pDataBlock, 1);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, n, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // create time
    pColInfoData = taosArrayGet(p->pDataBlock, 2);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, numOfRows);

    // number of columns
    pColInfoData = taosArrayGet(p->pDataBlock, 3);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&pm->colNum, false);
    QUERY_CHECK_CODE(code, lino, _end);

    for (int32_t j = 4; j <= 8; ++j) {
      pColInfoData = taosArrayGet(p->pDataBlock, j);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);
    }

    STR_TO_VARSTR(n, "SYSTEM_TABLE");

    pColInfoData = taosArrayGet(p->pDataBlock, 9);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, n, false);
    QUERY_CHECK_CODE(code, lino, _end);

    numOfRows += 1;
  }

  *pRows = numOfRows;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t buildSysDbTableInfo(const SSysTableScanInfo* pInfo, int32_t capacity) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* p = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_TABLES);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(p, capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  size_t               size = 0;
  const SSysTableMeta* pSysDbTableMeta = NULL;

  getInfosDbMeta(&pSysDbTableMeta, &size);
  code = buildDbTableInfoBlock(pInfo, p, pSysDbTableMeta, size, TSDB_INFORMATION_SCHEMA_DB, &p->info.rows);
  QUERY_CHECK_CODE(code, lino, _end);
  getPerfDbMeta(&pSysDbTableMeta, &size);
  code = buildDbTableInfoBlock(pInfo, p, pSysDbTableMeta, size, TSDB_PERFORMANCE_SCHEMA_DB, &p->info.rows);
  QUERY_CHECK_CODE(code, lino, _end);

  pInfo->pRes->info.rows = p->info.rows;
  code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
  QUERY_CHECK_CODE(code, lino, _end);

  blockDataDestroy(p);
  p = NULL;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(p);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doSetUserTableMetaInfoFromEntry(SSysTableScanInfo* pInfo, SStoreMetaReader* pMetaReaderFn,
                                               SStoreMeta* pMetaFn, void* pVnode, SMetaReader* pMReader,
                                               const char* dbname, int32_t vgId, int32_t dbSecLevel, SSDataBlock* p,
                                               int32_t rowIndex, const char* idStr, int64_t txnId, bool* pSkip) {
  char    n[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  int32_t lino = 0;
  int32_t code = TSDB_CODE_SUCCESS;

  STR_TO_VARSTR(n, pMReader->me.name);

  if (!sysEntryKeepTables(pInfo, &pMReader->me)) {
    *pSkip = true;
    return TSDB_CODE_SUCCESS;
  }

  // table name
  SColumnInfoData* pColInfoData = taosArrayGet(p->pDataBlock, 0);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

  code = colDataSetVal(pColInfoData, rowIndex, n, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // database name
  pColInfoData = taosArrayGet(p->pDataBlock, 1);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, rowIndex, dbname, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // vgId
  pColInfoData = taosArrayGet(p->pDataBlock, 6);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, rowIndex, (char*)&vgId, false);
  QUERY_CHECK_CODE(code, lino, _end);

  int32_t tableType = pMReader->me.type;
  if (tableType == TSDB_CHILD_TABLE) {
    // create time
    int64_t ts = pMReader->me.ctbEntry.btime;
    pColInfoData = taosArrayGet(p->pDataBlock, 2);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&ts, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // Parent fields come from the per-scan summary cache, so a long uid/name
    // list reads each super table once instead of once per child.
    const SSysStbBrief* pParent = NULL;
    int64_t             suid = pMReader->me.ctbEntry.suid;
    code = sysStbBriefGet(pInfo, pInfo->pAPI, suid, SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA, META_READER_NOLOCK,
                          &pParent);
    if (code != TSDB_CODE_SUCCESS || pParent == NULL) {
      if (code == TSDB_CODE_SUCCESS) {
        code = TSDB_CODE_INTERNAL_ERROR;
      }
      if ((code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) &&
          pMetaFn->hasPendingTxnEntries && pMetaFn->hasPendingTxnEntries(pVnode)) {
        // Txn race: parent STB may be invisible during async rollback/vacuum;
        // skip the orphan child, same as the full-scan path. Without pending
        // txn entries a missing parent is a genuine inconsistency and the
        // error below fails the query loudly.
        qWarn("skip orphan child table, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pMReader->me.name, suid,
              tstrerror(code), idStr);
        *pSkip = true;
        return TSDB_CODE_SUCCESS;
      }
      qError("failed to get super table meta, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pMReader->me.name, suid,
             tstrerror(code), idStr);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (isTsmaResSTb(pParent->name)) {
      *pSkip = true;
      return TSDB_CODE_SUCCESS;
    }

    if (!sysTableMacVisible(pInfo, tableType, pParent->securityLevel, dbSecLevel)) {
      *pSkip = true;
      return TSDB_CODE_SUCCESS;
    }

    pColInfoData = taosArrayGet(p->pDataBlock, 3);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

    // The brief already carries the batch-txn schema override.
    int32_t stbNumOfCols = pParent->nCols;
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&stbNumOfCols, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // super table name
    STR_TO_VARSTR(n, pParent->name);
    pColInfoData = taosArrayGet(p->pDataBlock, 4);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

    code = colDataSetVal(pColInfoData, rowIndex, n, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // table comment
    pColInfoData = taosArrayGet(p->pDataBlock, 8);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    if (pMReader->me.ctbEntry.commentLen > 0) {
      char comment[TSDB_TB_COMMENT_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(comment, pMReader->me.ctbEntry.comment);
      code = colDataSetVal(pColInfoData, rowIndex, comment, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else if (pMReader->me.ctbEntry.commentLen == 0) {
      char comment[VARSTR_HEADER_SIZE + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(comment, "");
      code = colDataSetVal(pColInfoData, rowIndex, comment, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      colDataSetNULL(pColInfoData, rowIndex);
    }

    // uid
    pColInfoData = taosArrayGet(p->pDataBlock, 5);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.uid, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // ttl
    pColInfoData = taosArrayGet(p->pDataBlock, 7);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.ctbEntry.ttlDays, false);
    QUERY_CHECK_CODE(code, lino, _end);

    STR_TO_VARSTR(n, "CHILD_TABLE");

  } else if (tableType == TSDB_NORMAL_TABLE) {
    // MAC visibility check before filling the rest of the row; cols 0/1/6
    // already hold scratch data for this slot, but a skipped row is not
    // counted and the next table overwrites the slot
    if (!sysTableMacVisible(pInfo, tableType, 0, dbSecLevel)) {
      *pSkip = true;
      return TSDB_CODE_SUCCESS;
    }

    // create time
    pColInfoData = taosArrayGet(p->pDataBlock, 2);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.ntbEntry.btime, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // number of columns
    pColInfoData = taosArrayGet(p->pDataBlock, 3);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

    code = colDataSetVal(pColInfoData, rowIndex,
                         (char*)&(int32_t){sysTableVisibleNumOfCols(&pMReader->me.ntbEntry.schemaRow)}, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // super table name
    pColInfoData = taosArrayGet(p->pDataBlock, 4);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, rowIndex);

    // table comment
    pColInfoData = taosArrayGet(p->pDataBlock, 8);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    if (pMReader->me.ntbEntry.commentLen > 0) {
      char comment[TSDB_TB_COMMENT_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(comment, pMReader->me.ntbEntry.comment);
      code = colDataSetVal(pColInfoData, rowIndex, comment, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else if (pMReader->me.ntbEntry.commentLen == 0) {
      char comment[VARSTR_HEADER_SIZE + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(comment, "");
      code = colDataSetVal(pColInfoData, rowIndex, comment, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      colDataSetNULL(pColInfoData, rowIndex);
    }

    // uid
    pColInfoData = taosArrayGet(p->pDataBlock, 5);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.uid, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // ttl
    pColInfoData = taosArrayGet(p->pDataBlock, 7);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.ntbEntry.ttlDays, false);
    QUERY_CHECK_CODE(code, lino, _end);

    STR_TO_VARSTR(n, "NORMAL_TABLE");
  } else if (tableType == TSDB_VIRTUAL_NORMAL_TABLE) {
    // create time
    pColInfoData = taosArrayGet(p->pDataBlock, 2);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.ntbEntry.btime, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // number of columns
    pColInfoData = taosArrayGet(p->pDataBlock, 3);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

    code = colDataSetVal(pColInfoData, rowIndex,
                         (char*)&(int32_t){sysTableVisibleNumOfCols(&pMReader->me.ntbEntry.schemaRow)}, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // super table name
    pColInfoData = taosArrayGet(p->pDataBlock, 4);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, rowIndex);

    // table comment
    pColInfoData = taosArrayGet(p->pDataBlock, 8);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, rowIndex);

    // uid
    pColInfoData = taosArrayGet(p->pDataBlock, 5);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.uid, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // ttl
    pColInfoData = taosArrayGet(p->pDataBlock, 7);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, rowIndex);

    STR_TO_VARSTR(n, "VIRTUAL_NORMAL_TABLE");
  } else if (tableType == TSDB_VIRTUAL_CHILD_TABLE) {
    // create time
    int64_t ts = pMReader->me.ctbEntry.btime;
    pColInfoData = taosArrayGet(p->pDataBlock, 2);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&ts, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // Parent fields come from the per-scan summary cache, so a long uid/name
    // list reads each virtual super table once instead of once per child.
    const SSysStbBrief* pParent = NULL;
    int64_t             suid = pMReader->me.ctbEntry.suid;
    code = sysStbBriefGet(pInfo, pInfo->pAPI, suid, SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA, META_READER_NOLOCK,
                          &pParent);
    if (code != TSDB_CODE_SUCCESS || pParent == NULL) {
      if (code == TSDB_CODE_SUCCESS) {
        code = TSDB_CODE_INTERNAL_ERROR;
      }
      if ((code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) &&
          pMetaFn->hasPendingTxnEntries && pMetaFn->hasPendingTxnEntries(pVnode)) {
        // Txn race: parent VSTB may be invisible during async rollback/vacuum;
        // skip the orphan child, same as the full-scan path. Without pending
        // txn entries a missing parent is a genuine inconsistency and the
        // error below fails the query loudly.
        qWarn("skip orphan virtual child table, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pMReader->me.name, suid,
              tstrerror(code), idStr);
        *pSkip = true;
        return TSDB_CODE_SUCCESS;
      }
      qError("failed to get super table meta, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pMReader->me.name, suid,
             tstrerror(code), idStr);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (isTsmaResSTb(pParent->name)) {
      *pSkip = true;
      return TSDB_CODE_SUCCESS;
    }

    if (!sysTableMacVisible(pInfo, tableType, pParent->securityLevel, dbSecLevel)) {
      *pSkip = true;
      return TSDB_CODE_SUCCESS;
    }

    pColInfoData = taosArrayGet(p->pDataBlock, 3);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

    // The brief already carries the batch-txn schema override.
    int32_t stbNumOfCols = pParent->nCols;
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&stbNumOfCols, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // super table name
    STR_TO_VARSTR(n, pParent->name);
    pColInfoData = taosArrayGet(p->pDataBlock, 4);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);

    code = colDataSetVal(pColInfoData, rowIndex, n, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // table comment
    pColInfoData = taosArrayGet(p->pDataBlock, 8);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, rowIndex);

    // uid
    pColInfoData = taosArrayGet(p->pDataBlock, 5);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, rowIndex, (char*)&pMReader->me.uid, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // ttl
    pColInfoData = taosArrayGet(p->pDataBlock, 7);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, rowIndex);

    STR_TO_VARSTR(n, "VIRTUAL_CHILD_TABLE");
  }

  pColInfoData = taosArrayGet(p->pDataBlock, 9);
  QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
  code = colDataSetVal(pColInfoData, rowIndex, n, false);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s, %s", __func__, lino, tstrerror(code), idStr);
  }
  return code;
}

static int32_t doSetUserTableMetaInfo(SSysTableScanInfo* pInfo, SStoreMetaReader* pMetaReaderFn,
                                      SStoreMeta* pMetaFn, void* pVnode, SMetaReader* pMReader, int64_t uid,
                                      const char* dbname, int32_t vgId, int32_t dbSecLevel, SSDataBlock* p,
                                      int32_t rowIndex, const char* idStr, int64_t txnId, bool* pSkip) {
  int32_t code = pMetaReaderFn->getTableEntryByUid(pMReader, uid);
  if (code < 0) {
    if (TSDB_CODE_PAR_TABLE_NOT_EXIST == code || TSDB_CODE_TDB_TABLE_NOT_EXIST == code) {
      qWarn("skip vanished table in uid fill, uid:%" PRId64 ", code:%s, %s", uid, tstrerror(code), idStr);
      *pSkip = true;
      return TSDB_CODE_SUCCESS;
    }
    qError("failed to get table meta, uid:%" PRId64 ", code:%s, %s", uid, tstrerror(terrno), idStr);
    return code;
  }
  return doSetUserTableMetaInfoFromEntry(pInfo, pMetaReaderFn, pMetaFn, pVnode, pMReader, dbname, vgId, dbSecLevel, p,
                                         rowIndex, idStr, txnId, pSkip);
}

static SSDataBlock* sysTableBuildUserTablesByUids(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SSysTableIndex*    pIdx = pInfo->pIdx;
  SSDataBlock*       p = NULL;
  blockDataCleanup(pInfo->pRes);
  int32_t numOfRows = 0;

  int ret = 0;

  const char* db = NULL;
  int32_t     vgId = 0;
  int32_t     dbSecLevel = pAPI->metaFn.getSecurityLevel(pInfo->readHandle.vnode);
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);

  SName sn = {0};
  char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);

  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  p = sysGetScratchBlock(pInfo, TSDB_INS_TABLE_TABLES);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(p, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  // One reader / one lock for the whole uid list; every entry is decoded once.
  SMetaReader mr = {0};
  bool        readerInited = false;
  pAPI->metaReaderFn.initReader(&mr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                pInfo->readHandle.txnId);
  mr.txnId = pInfo->readHandle.txnId;
  readerInited = true;

  int32_t i = pIdx->lastIdx;
  for (; i < taosArrayGetSize(pIdx->uids); i++) {
    tb_uid_t* uid = taosArrayGet(pIdx->uids, i);
    QUERY_CHECK_NULL(uid, code, lino, _end, terrno);

    bool skip = false;
    code = doSetUserTableMetaInfo(pInfo, &pAPI->metaReaderFn, &pAPI->metaFn, pInfo->readHandle.vnode, &mr, *uid,
                                  dbname, vgId, dbSecLevel, p, numOfRows, GET_TASKID(pTaskInfo),
                                  pInfo->readHandle.txnId, &skip);
    QUERY_CHECK_CODE(code, lino, _end);

    if (skip) {
      continue;
    }

    if (++numOfRows >= pOperator->resultInfo.capacity) {
      p->info.rows = numOfRows;
      pInfo->pRes->info.rows = numOfRows;

      // relocate/filter must not run while the stack-local LOCK reader is held:
      // they may longjmp on an error, leaking the meta read lock forever.
      if (readerInited) {
        pAPI->metaReaderFn.clearReader(&mr);
        readerInited = false;
      }
      code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
      QUERY_CHECK_CODE(code, lino, _end);

      code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
      QUERY_CHECK_CODE(code, lino, _end);

      blockDataCleanup(p);
      numOfRows = 0;

      if (pInfo->pRes->info.rows > 0) {
        break;
      }
      // All accumulated rows were filtered out: continue with the remaining
      // uids under a fresh reader.
      pAPI->metaReaderFn.initReader(&mr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                    pInfo->readHandle.txnId);
      mr.txnId = pInfo->readHandle.txnId;
      readerInited = true;
    }
  }

  if (readerInited) {
    pAPI->metaReaderFn.clearReader(&mr);
    readerInited = false;
  }

  if (numOfRows > 0) {
    p->info.rows = numOfRows;
    pInfo->pRes->info.rows = numOfRows;

    code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
    QUERY_CHECK_CODE(code, lino, _end);

    code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
    QUERY_CHECK_CODE(code, lino, _end);

    blockDataCleanup(p);
    numOfRows = 0;
  }

  if (i >= taosArrayGetSize(pIdx->uids)) {
    setOperatorCompleted(pOperator);
  } else {
    pIdx->lastIdx = i + 1;
  }

  blockDataCleanup(p);

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;

_end:
  if (readerInited) {
    pAPI->metaReaderFn.clearReader(&mr);
    readerInited = false;
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pInfo->pScratchBlock = NULL;
    blockDataDestroy(p);
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static bool sysTableOnlyDbNameEqual(const SSysTableScanInfo* pInfo) {
  if (pInfo->showRewrite || pInfo->pVtbRefReqs != NULL || (pInfo->pIdx != NULL && pInfo->pIdx->init == 1) ||
      pInfo->pCondition == NULL || pInfo->matchInfo.pList == NULL ||
      taosArrayGetSize(pInfo->matchInfo.pList) != 1 || taosArrayGetSize(pInfo->pRes->pDataBlock) != 1 ||
      nodeType(pInfo->pCondition) != QUERY_NODE_OPERATOR) {
    return false;
  }

  SColMatchItem* pMatch = taosArrayGet(pInfo->matchInfo.pList, 0);
  SColumnInfoData* pDbCol = taosArrayGet(pInfo->pRes->pDataBlock, 0);
  SOperatorNode* pCond = (SOperatorNode*)pInfo->pCondition;
  if (pMatch == NULL || pDbCol == NULL || pDbCol->info.type != TSDB_DATA_TYPE_VARCHAR ||
      pMatch->colId != TSDB_INS_USER_STABLES_DBNAME_COLID || pMatch->dstSlotId != 0 ||
      pCond->opType != OP_TYPE_EQUAL || pCond->pLeft == NULL || pCond->pRight == NULL ||
      nodeType(pCond->pLeft) != QUERY_NODE_COLUMN || nodeType(pCond->pRight) != QUERY_NODE_VALUE ||
      ((SColumnNode*)pCond->pLeft)->colId != TSDB_INS_USER_STABLES_DBNAME_COLID ||
      strcasecmp(((SColumnNode*)pCond->pLeft)->colName, "db_name") != 0) {
    return false;
  }

  SValueNode* pValue = (SValueNode*)pCond->pRight;
  return !pValue->isNull && pValue->node.resType.type == TSDB_DATA_TYPE_VARCHAR && pValue->datum.p != NULL;
}

static bool sysTableCountRowsOnly(const SSysTableScanInfo* pInfo) {
  return !pInfo->showRewrite && pInfo->pVtbRefReqs == NULL && pInfo->pCondition == NULL &&
         (pInfo->pIdx == NULL || pInfo->pIdx->init != 1) &&
         (pInfo->matchInfo.pList == NULL || taosArrayGetSize(pInfo->matchInfo.pList) == 0) &&
         taosArrayGetSize(pInfo->pRes->pDataBlock) == 0;
}

static SSDataBlock* sysTableBuildUserTablesCountOnly(SOperatorInfo* pOperator, bool countOnly) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  int32_t            dbSecLevel = pAPI->metaFn.getSecurityLevel(pInfo->readHandle.vnode);
  const SSysCondColMap* c = &pInfo->condCols;

  // Resolve stable_name EQ/IN once; NULL means there is no name-set to apply.
  SArray* pStableSuids = NULL;
  if (!pInfo->condDisabled && c->stable_name > 0) {
    SArray* names = sysCondGetNameList(&pInfo->cond, c->stable_name);
    if (names != NULL) {
      pStableSuids = taosArrayInit(taosArrayGetSize(names), sizeof(uint64_t));
      QUERY_CHECK_NULL(pStableSuids, code, lino, _end, terrno);
      for (int32_t i = 0; i < taosArrayGetSize(names); ++i) {
        char*      name = *(char**)taosArrayGet(names, i);
        SMetaReader smr = {0};
        pAPI->metaReaderFn.initReader(&smr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                      pInfo->readHandle.txnId);
        smr.txnId = pInfo->readHandle.txnId;
        if (pAPI->metaReaderFn.getTableEntryByName(&smr, name) == TSDB_CODE_SUCCESS &&
            smr.me.type == TSDB_SUPER_TABLE) {
          if (taosArrayPush(pStableSuids, &smr.me.uid) == NULL) {
            // A partial suid set would silently drop matching children from the count.
            int32_t pushCode = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
            pAPI->metaReaderFn.clearReader(&smr);
            taosArrayDestroyEx(names, sysCondNameValueFree);
            code = pushCode;
            QUERY_CHECK_CODE(code, lino, _end);
          }
        }
        pAPI->metaReaderFn.clearReader(&smr);
      }
      taosArrayDestroyEx(names, sysCondNameValueFree);
    }
  }

  if (!countOnly) {
    SSTabFltArg arg = {.pVnode = pInfo->readHandle.vnode, .pAPI = pAPI};
    code = sysFilte__DbName(&arg, pInfo->pCondition, NULL);
    if (code == -2) {
      blockDataCleanup(pInfo->pRes);
      setOperatorCompleted(pOperator);
      return NULL;
    }
    if (code == -1) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    QUERY_CHECK_CODE(code, lino, _end);
  }

  char dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  if (!countOnly) {
    const char* db = NULL;
    pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, NULL, NULL);
    QUERY_CHECK_NULL(db, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    SName sn = {0};
    code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
    QUERY_CHECK_CODE(code, lino, _end);
    code = tNameGetDbName(&sn, varDataVal(dbname));
    QUERY_CHECK_CODE(code, lino, _end);
    varDataSetLen(dbname, strlen(varDataVal(dbname)));
  }

  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    QUERY_CHECK_NULL(pInfo->pCur, code, lino, _end, terrno);
    pInfo->pCur->txnId = pInfo->readHandle.txnId;
    pInfo->pCur->typeMask = (1 << TSDB_CHILD_TABLE) | (1 << TSDB_VIRTUAL_CHILD_TABLE) |
                            (1 << TSDB_NORMAL_TABLE) | (1 << TSDB_VIRTUAL_NORMAL_TABLE);
    sysApplySuidFilter(pInfo, pStableSuids);
  } else {
    code = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 1);
    if (code != TSDB_CODE_SUCCESS) {
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  blockDataCleanup(pInfo->pRes);
  if (pOperator->resultInfo.capacity <= 0) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  code = blockDataEnsureCapacity(pInfo->pRes, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);
  int32_t rows = 0;
  int32_t ret = 0;
  uint64_t lastSuid = 0;
  int32_t lastType = 0;
  bool lastVisible = false;
  SColumnInfoData* pDbCol = NULL;
  if (!countOnly) {
    pDbCol = taosArrayGet(pInfo->pRes->pDataBlock, 0);
    QUERY_CHECK_NULL(pDbCol, code, lino, _end, terrno);
  }
  while (rows < pOperator->resultInfo.capacity &&
         (ret = pAPI->metaFn.cursorNext(pInfo->pCur, TSDB_SUPER_TABLE)) == 0) {
    if (isTaskKilled(pTaskInfo)) {
      code = TSDB_CODE_TSC_QUERY_KILLED;
      QUERY_CHECK_CODE(code, lino, _end);
    }
    if (!sysEntryKeepTables(pInfo, &pInfo->pCur->mr.me)) continue;

    int32_t type = pInfo->pCur->mr.me.type;
    if (c->stable_name > 0 && pStableSuids != NULL) {
      if ((type != TSDB_CHILD_TABLE && type != TSDB_VIRTUAL_CHILD_TABLE) ||
          !sysUidInList(pStableSuids, pInfo->pCur->mr.me.ctbEntry.suid)) {
        continue;
      }
    }
    if (type == TSDB_CHILD_TABLE || type == TSDB_VIRTUAL_CHILD_TABLE) {
      uint64_t suid = pInfo->pCur->mr.me.ctbEntry.suid;
      if (pInfo->macMode || suid != lastSuid || type != lastType) {
        SMetaReader mr = {0};
        pAPI->metaReaderFn.initReader(&mr, pInfo->readHandle.vnode, META_READER_NOLOCK, &pAPI->metaFn,
                                      pInfo->readHandle.txnId);
        mr.txnId = pInfo->readHandle.txnId;
        code = pAPI->metaReaderFn.getTableEntryByUid(&mr, suid);
        if (code != TSDB_CODE_SUCCESS) {
          pAPI->metaReaderFn.clearReader(&mr);
          if (pAPI->metaFn.hasPendingTxnEntries && pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode)) {
            code = TSDB_CODE_SUCCESS;
            lastSuid = 0;
            continue;
          }
          QUERY_CHECK_CODE(code, lino, _end);
        }
        lastVisible = !isTsmaResSTb(mr.me.name) &&
                      sysTableMacVisible(pInfo, type, mr.me.stbEntry.securityLevel, dbSecLevel);
        pAPI->metaReaderFn.clearReader(&mr);
        lastSuid = suid;
        lastType = type;
      }
      if (!lastVisible) continue;
    } else if (type == TSDB_NORMAL_TABLE || type == TSDB_VIRTUAL_NORMAL_TABLE) {
      // The full unfiltered scan does not apply a MAC check to virtual normal tables.
      if ((type == TSDB_NORMAL_TABLE || !countOnly) && !sysTableMacVisible(pInfo, type, 0, dbSecLevel)) continue;
    } else {
      continue;
    }

    if (!countOnly) {
      code = colDataSetVal(pDbCol, rows, dbname, false);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    ++rows;
  }

  // tdbBtreeNext returns TSDB_CODE_FAILED when its cursor reaches EOF.
  if (ret != 0 && ret != TSDB_CODE_FAILED) {
    code = ret;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  pInfo->pRes->info.rows = rows;
  if (ret != 0) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
    setOperatorCompleted(pOperator);
    if (ret != TSDB_CODE_FAILED) {
      // EOF is TSDB_CODE_FAILED; any other non-zero code is a real read error.
      code = ret;
      goto _end;
    }
  } else {
    pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
  }
  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  taosArrayDestroy(pStableSuids);
  return pInfo->pRes->info.rows == 0 ? NULL : pInfo->pRes;

_end:
  taosArrayDestroy(pStableSuids);
  pTaskInfo->code = code;
  if (pInfo->pCur != NULL) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
  }
  T_LONG_JMP(pTaskInfo->env, code);
  return NULL;
}

// Serve a bounded table_name EQ/IN list with one entry read per name. This
// replaces the old optSysTabFilte + by-uid path for these queries, which decoded
// every named entry twice (by name to get the uid, then by uid to build the
// row). pInfo->nameListIdx makes a block-full return resumable.
static bool sysTableIsUserTableType(int8_t type);

static SSDataBlock* sysTableBuildUserTablesByNames(SOperatorInfo* pOperator, bool* pHandled) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SSDataBlock*       p = NULL;
  int32_t            numOfRows = 0;
  SArray*            names = NULL;
  SArray*            pStableSuids = NULL;
  SMetaReader        mr = {0};
  bool               readerInited = false;

  *pHandled = false;
  if (pInfo->condDisabled || pInfo->condCols.table_name <= 0) return NULL;

  names = sysCondGetNameList(&pInfo->cond, pInfo->condCols.table_name);
  if (names == NULL) return NULL;
  sysCondNameListDedupe(names);
  int32_t nNames = (int32_t)taosArrayGetSize(names);
  if (nNames <= 0) {
    taosArrayDestroyEx(names, sysCondNameValueFree);
    return NULL;
  }
  *pHandled = true;

  const SSysCondColMap* c = &pInfo->condCols;
  const char*           db = NULL;
  int32_t               vgId = 0;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);
  int32_t dbSecLevel = pAPI->metaFn.getSecurityLevel(pInfo->readHandle.vnode);

  SName sn = {0};
  char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);
  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);
  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  if (c->db_name > 0 && !sysCondKeep(&pInfo->cond, c->db_name, dbname)) {
    pInfo->loadInfo.totalRows = 0;
    setOperatorCompleted(pOperator);
    goto _end;
  }
  if (c->vgroup_id > 0 && !sysCondKeep(&pInfo->cond, c->vgroup_id, &vgId)) {
    pInfo->loadInfo.totalRows = 0;
    setOperatorCompleted(pOperator);
    goto _end;
  }

  if (c->stable_name > 0) {
    SArray* stbNames = sysCondGetNameList(&pInfo->cond, c->stable_name);
    if (stbNames != NULL) {
      pStableSuids = taosArrayInit(taosArrayGetSize(stbNames), sizeof(uint64_t));
      QUERY_CHECK_NULL(pStableSuids, code, lino, _end, terrno);
      for (int32_t i = 0; i < taosArrayGetSize(stbNames); ++i) {
        char*      stbName = *(char**)taosArrayGet(stbNames, i);
        SMetaReader stbReader = {0};
        pAPI->metaReaderFn.initReader(&stbReader, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                      pInfo->readHandle.txnId);
        stbReader.txnId = pInfo->readHandle.txnId;
        if (pAPI->metaReaderFn.getTableEntryByName(&stbReader, stbName) == TSDB_CODE_SUCCESS &&
            stbReader.me.type == TSDB_SUPER_TABLE) {
          if (taosArrayPush(pStableSuids, &stbReader.me.uid) == NULL) {
            // A partial suid set would silently hide children of the missing stable.
            int32_t pushCode = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
            pAPI->metaReaderFn.clearReader(&stbReader);
            taosArrayDestroyEx(stbNames, sysCondNameValueFree);
            code = pushCode;
            QUERY_CHECK_CODE(code, lino, _end);
          }
        }
        pAPI->metaReaderFn.clearReader(&stbReader);
      }
      taosArrayDestroyEx(stbNames, sysCondNameValueFree);
      if (taosArrayGetSize(pStableSuids) == 0) {
        pInfo->loadInfo.totalRows = 0;
        setOperatorCompleted(pOperator);
        goto _end;
      }
    }
  }

  p = sysGetScratchBlock(pInfo, TSDB_INS_TABLE_TABLES);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);
  code = blockDataEnsureCapacity(p, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  // Serve the names in bounded batches: one meta read lock per
  // SYS_TABLE_NAME_POINT_LOOKUP_MAX names, so a long IN list never holds the
  // lock for its whole length.
  bool pageFull = false;
  for (int32_t i = pInfo->nameListIdx; i < nNames && !pageFull;) {
    int32_t batchEnd = TMIN(i + SYS_TABLE_NAME_POINT_LOOKUP_MAX, nNames);
    pAPI->metaReaderFn.initReader(&mr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn,
                                  pInfo->readHandle.txnId);
    mr.txnId = pInfo->readHandle.txnId;
    readerInited = true;

    for (; i < batchEnd; ++i) {
      if (isTaskKilled(pTaskInfo)) {
        code = TSDB_CODE_TSC_QUERY_KILLED;
        QUERY_CHECK_CODE(code, lino, _end);
      }
      const char* name = *(char**)taosArrayGet(names, i);
      if (pAPI->metaFn.tbNameInHashRange != NULL && !pAPI->metaFn.tbNameInHashRange(pInfo->readHandle.vnode, name)) {
        pInfo->nameListIdx = i + 1;
        continue;
      }
      code = pAPI->metaReaderFn.getTableEntryByName(&mr, name);
      if (code != TSDB_CODE_SUCCESS) {
        if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
          code = TSDB_CODE_SUCCESS;
          pInfo->nameListIdx = i + 1;
          continue;
        }
        QUERY_CHECK_CODE(code, lino, _end);
      }

      int8_t type = mr.me.type;
      // Match the cursor path's four-class whitelist. getTableEntryByName can also
      // resolve non-table meta entries (e.g. TSMA), which the row filler has no
      // branch for; emitting them would make the result depend on point-lookup.
      if (!sysTableIsUserTableType(type)) {
        pInfo->nameListIdx = i + 1;
        continue;
      }
      if (c->stable_name > 0 && pStableSuids != NULL) {
        if ((type != TSDB_CHILD_TABLE && type != TSDB_VIRTUAL_CHILD_TABLE) ||
            !sysUidInList(pStableSuids, mr.me.ctbEntry.suid)) {
          pInfo->nameListIdx = i + 1;
          continue;
        }
      }

      bool skip = false;
      code = doSetUserTableMetaInfoFromEntry(pInfo, &pAPI->metaReaderFn, &pAPI->metaFn, pInfo->readHandle.vnode, &mr,
                                             dbname, vgId, dbSecLevel, p, numOfRows, GET_TASKID(pTaskInfo),
                                             pInfo->readHandle.txnId, &skip);
      QUERY_CHECK_CODE(code, lino, _end);
      pInfo->nameListIdx = i + 1;
      if (skip) continue;

      ++numOfRows;
      if (numOfRows >= pOperator->resultInfo.capacity) {
        p->info.rows = numOfRows;
        pInfo->pRes->info.rows = numOfRows;
        code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
        QUERY_CHECK_CODE(code, lino, _end);
        code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
        QUERY_CHECK_CODE(code, lino, _end);
        blockDataCleanup(p);
        numOfRows = 0;
        if (pInfo->pRes->info.rows > 0) {
          pageFull = true;  // hand this page back, resume at nameListIdx
          break;
        }
      }
    }
    pAPI->metaReaderFn.clearReader(&mr);
    readerInited = false;
  }

  if (numOfRows > 0) {
    p->info.rows = numOfRows;
    pInfo->pRes->info.rows = numOfRows;
    code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
    QUERY_CHECK_CODE(code, lino, _end);
    code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
    QUERY_CHECK_CODE(code, lino, _end);
    blockDataCleanup(p);
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  // When the page filled up mid-list, hand it back and resume from nameListIdx
  // on the next call; marking the operator complete here would drop the names
  // that have not been visited yet.
  if (!pageFull) {
    setOperatorCompleted(pOperator);
  }

_end:
  if (readerInited) pAPI->metaReaderFn.clearReader(&mr);
  taosArrayDestroy(pStableSuids);
  taosArrayDestroyEx(names, sysCondNameValueFree);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static SSDataBlock* sysTableBuildUserTables(SOperatorInfo* pOperator) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;
  int8_t         firstMetaCursor = 0;
  SSDataBlock*   p = NULL;
  SArray*        pStableSuids = NULL;

  SSysTableScanInfo* pInfo = pOperator->info;
  if (sysTableCountRowsOnly(pInfo)) {
    return sysTableBuildUserTablesCountOnly(pOperator, true);
  }
  if (sysTableOnlyDbNameEqual(pInfo)) {
    return sysTableBuildUserTablesCountOnly(pOperator, false);
  }
  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    QUERY_CHECK_NULL(pInfo->pCur, code, lino, _end, terrno);
    pInfo->pCur->txnId = pInfo->readHandle.txnId;
    pInfo->pCur->typeMask = (1 << TSDB_CHILD_TABLE) | (1 << TSDB_VIRTUAL_CHILD_TABLE) |
                            (1 << TSDB_NORMAL_TABLE) | (1 << TSDB_VIRTUAL_NORMAL_TABLE);
    firstMetaCursor = 1;
  }
  if (!firstMetaCursor) {
    code = pAPI->metaFn.resumeTableMetaCursor(pInfo->pCur, 0, 1);
    if (code != 0) {
      pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      pInfo->pCur = NULL;
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  blockDataCleanup(pInfo->pRes);
  int32_t numOfRows = 0;

  const char* db = NULL;
  int32_t     vgId = 0;
  int32_t     dbSecLevel = pAPI->metaFn.getSecurityLevel(pInfo->readHandle.vnode);
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);

  SName sn = {0};
  char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);

  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  const SSysCondColMap* c = &pInfo->condCols;
  if (!pInfo->condDisabled && pInfo->cond.nUnits > 0) {
    if (c->db_name > 0 && !sysCondKeep(&pInfo->cond, c->db_name, dbname)) {
      // Release the cursor's meta read lock before completing the scan.
      if (pInfo->pCur != NULL) pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
      pInfo->loadInfo.totalRows = 0;
      setOperatorCompleted(pOperator);
      return NULL;
    }
    if (c->vgroup_id > 0 && !sysCondKeep(&pInfo->cond, c->vgroup_id, &vgId)) {
      if (pInfo->pCur != NULL) pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
      pInfo->loadInfo.totalRows = 0;
      setOperatorCompleted(pOperator);
      return NULL;
    }
  }

  // Resolve stable_name EQ/IN to a suid set once per scan call: non-matching
  // children are skipped before the parent super table is read.
  if (!pInfo->condDisabled && c->stable_name > 0) {
    SArray* names = sysCondGetNameList(&pInfo->cond, c->stable_name);
    if (names != NULL) {
      pStableSuids = taosArrayInit(taosArrayGetSize(names), sizeof(uint64_t));
      QUERY_CHECK_NULL(pStableSuids, code, lino, _end, terrno);
      for (int32_t i = 0; i < taosArrayGetSize(names); ++i) {
        char*      name = *(char**)taosArrayGet(names, i);
        SMetaReader smr = {0};
        // The table cursor opened/resumed above already holds the meta read
        // lock; a LOCK reader here would recurse on the non-recursive,
        // writer-preferring meta rwlock and deadlock behind a queued writer.
        pAPI->metaReaderFn.initReader(&smr, pInfo->readHandle.vnode, META_READER_NOLOCK, &pAPI->metaFn,
                                      pInfo->readHandle.txnId);
        smr.txnId = pInfo->readHandle.txnId;
        if (pAPI->metaReaderFn.getTableEntryByName(&smr, name) == TSDB_CODE_SUCCESS &&
            smr.me.type == TSDB_SUPER_TABLE) {
          if (taosArrayPush(pStableSuids, &smr.me.uid) == NULL) {
            // A partial suid set would silently hide children of the missing stable.
            int32_t pushCode = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
            pAPI->metaReaderFn.clearReader(&smr);
            taosArrayDestroyEx(names, sysCondNameValueFree);
            code = pushCode;
            QUERY_CHECK_CODE(code, lino, _end);
          }
        }
        pAPI->metaReaderFn.clearReader(&smr);
      }
      taosArrayDestroyEx(names, sysCondNameValueFree);
      if (taosArrayGetSize(pStableSuids) == 0) {
        taosArrayDestroy(pStableSuids);
        pStableSuids = NULL;
        // Release the cursor's meta read lock before completing the scan.
        if (pInfo->pCur != NULL) pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
        pInfo->loadInfo.totalRows = 0;
        setOperatorCompleted(pOperator);
        return NULL;
      }
      sysApplySuidFilter(pInfo, pStableSuids);
    }
  }

  p = sysGetScratchBlock(pInfo, TSDB_INS_TABLE_TABLES);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(p, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  char n[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};

  int32_t ret = 0;
  while ((ret = pAPI->metaFn.cursorNext(pInfo->pCur, TSDB_SUPER_TABLE)) == 0) {
    if (isTaskKilled(pTaskInfo)) {
      code = TSDB_CODE_TSC_QUERY_KILLED;
      goto _end;
    }
    ++pInfo->nEntriesSeen;
    STR_TO_VARSTR(n, pInfo->pCur->mr.me.name);

    if (!sysEntryKeepTables(pInfo, &pInfo->pCur->mr.me)) continue;

    if (c->stable_name > 0 && pStableSuids != NULL) {
      if ((pInfo->pCur->mr.me.type != TSDB_CHILD_TABLE &&
           pInfo->pCur->mr.me.type != TSDB_VIRTUAL_CHILD_TABLE) ||
          !sysUidInList(pStableSuids, pInfo->pCur->mr.me.ctbEntry.suid)) {
        continue;
      }
    }

    // table name
    SColumnInfoData* pColInfoData = taosArrayGet(p->pDataBlock, 0);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, n, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // database name
    pColInfoData = taosArrayGet(p->pDataBlock, 1);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, dbname, false);
    QUERY_CHECK_CODE(code, lino, _end);

    // vgId
    pColInfoData = taosArrayGet(p->pDataBlock, 6);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&vgId, false);
    QUERY_CHECK_CODE(code, lino, _end);

    int32_t tableType = pInfo->pCur->mr.me.type;
    if (tableType == TSDB_CHILD_TABLE) {
      // create time
      int64_t ts = pInfo->pCur->mr.me.ctbEntry.btime;
      pColInfoData = taosArrayGet(p->pDataBlock, 2);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&ts, false);
      QUERY_CHECK_CODE(code, lino, _end);

      uint64_t            suid = pInfo->pCur->mr.me.ctbEntry.suid;
      const SSysStbBrief* pBrief = NULL;
      code = sysStbBriefGet(pInfo, pAPI, suid, SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA | SYS_BRIEF_TAG_SCHEMA,
                            META_READER_NOLOCK, &pBrief);
      if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
        if (pAPI->metaFn.hasPendingTxnEntries && pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode)) {
          qWarn("skip orphan child table, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pInfo->pCur->mr.me.name, suid,
                tstrerror(code), GET_TASKID(pTaskInfo));
          continue;
        }
        qError("failed to get super table meta, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pInfo->pCur->mr.me.name,
               suid, tstrerror(code), GET_TASKID(pTaskInfo));
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INTERNAL_ERROR;
        lino = __LINE__;
        goto _end;
      }

      if (isTsmaResSTb(pBrief->name)) continue;
      if (!sysTableMacVisible(pInfo, tableType, pBrief->securityLevel, dbSecLevel)) continue;

      // stable_name values that need the parent entry (e.g. LIKE); EQ/IN was already
      // resolved to pStableSuids before the loop.
      if (c->stable_name > 0 && pStableSuids == NULL) {
        char sn[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
        STR_TO_VARSTR(sn, pBrief->name);
        if (!sysCondKeep(&pInfo->cond, c->stable_name, sn)) continue;
      }

      // number of columns
      pColInfoData = taosArrayGet(p->pDataBlock, 3);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      int32_t stbNumOfCols = pBrief->nCols;
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&stbNumOfCols, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // super table name
      STR_TO_VARSTR(n, pBrief->name);
      pColInfoData = taosArrayGet(p->pDataBlock, 4);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, n, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // table comment
      pColInfoData = taosArrayGet(p->pDataBlock, 8);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      if (pInfo->pCur->mr.me.ctbEntry.commentLen > 0) {
        char comment[TSDB_TB_COMMENT_LEN + VARSTR_HEADER_SIZE] = {0};
        STR_TO_VARSTR(comment, pInfo->pCur->mr.me.ctbEntry.comment);
        code = colDataSetVal(pColInfoData, numOfRows, comment, false);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (pInfo->pCur->mr.me.ctbEntry.commentLen == 0) {
        char comment[VARSTR_HEADER_SIZE + VARSTR_HEADER_SIZE] = {0};
        STR_TO_VARSTR(comment, "");
        code = colDataSetVal(pColInfoData, numOfRows, comment, false);
        QUERY_CHECK_CODE(code, lino, _end);
      } else {
        colDataSetNULL(pColInfoData, numOfRows);
      }

      // uid
      pColInfoData = taosArrayGet(p->pDataBlock, 5);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.uid, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // ttl
      pColInfoData = taosArrayGet(p->pDataBlock, 7);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.ctbEntry.ttlDays, false);
      QUERY_CHECK_CODE(code, lino, _end);

      STR_TO_VARSTR(n, "CHILD_TABLE");
    } else if (tableType == TSDB_NORMAL_TABLE) {
      // MAC visibility check before writing any column data for this row
      if (!sysTableMacVisible(pInfo, tableType, 0, dbSecLevel)) {
        continue;
      }

      // create time
      pColInfoData = taosArrayGet(p->pDataBlock, 2);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.ntbEntry.btime, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // number of columns
      pColInfoData = taosArrayGet(p->pDataBlock, 3);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows,
                           (char*)&(int32_t){sysTableVisibleNumOfCols(&pInfo->pCur->mr.me.ntbEntry.schemaRow)}, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // super table name
      pColInfoData = taosArrayGet(p->pDataBlock, 4);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);

      // table comment
      pColInfoData = taosArrayGet(p->pDataBlock, 8);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      if (pInfo->pCur->mr.me.ntbEntry.commentLen > 0) {
        char comment[TSDB_TB_COMMENT_LEN + VARSTR_HEADER_SIZE] = {0};
        STR_TO_VARSTR(comment, pInfo->pCur->mr.me.ntbEntry.comment);
        code = colDataSetVal(pColInfoData, numOfRows, comment, false);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (pInfo->pCur->mr.me.ntbEntry.commentLen == 0) {
        char comment[VARSTR_HEADER_SIZE + VARSTR_HEADER_SIZE] = {0};
        STR_TO_VARSTR(comment, "");
        code = colDataSetVal(pColInfoData, numOfRows, comment, false);
        QUERY_CHECK_CODE(code, lino, _end);
      } else {
        colDataSetNULL(pColInfoData, numOfRows);
      }

      // uid
      pColInfoData = taosArrayGet(p->pDataBlock, 5);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.uid, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // ttl
      pColInfoData = taosArrayGet(p->pDataBlock, 7);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.ntbEntry.ttlDays, false);
      QUERY_CHECK_CODE(code, lino, _end);

      STR_TO_VARSTR(n, "NORMAL_TABLE");
    } else if (tableType == TSDB_VIRTUAL_NORMAL_TABLE) {
      // create time
      pColInfoData = taosArrayGet(p->pDataBlock, 2);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.ntbEntry.btime, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // number of columns
      pColInfoData = taosArrayGet(p->pDataBlock, 3);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows,
                           (char*)&(int32_t){sysTableVisibleNumOfCols(&pInfo->pCur->mr.me.ntbEntry.schemaRow)}, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // super table name
      pColInfoData = taosArrayGet(p->pDataBlock, 4);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);

      // table comment
      pColInfoData = taosArrayGet(p->pDataBlock, 8);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);

      // uid
      pColInfoData = taosArrayGet(p->pDataBlock, 5);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.uid, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // ttl
      pColInfoData = taosArrayGet(p->pDataBlock, 7);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);

      STR_TO_VARSTR(n, "VIRTUAL_NORMAL_TABLE");
    } else if (tableType == TSDB_VIRTUAL_CHILD_TABLE) {
      // create time
      int64_t ts = pInfo->pCur->mr.me.ctbEntry.btime;
      pColInfoData = taosArrayGet(p->pDataBlock, 2);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&ts, false);
      QUERY_CHECK_CODE(code, lino, _end);

      uint64_t            suid = pInfo->pCur->mr.me.ctbEntry.suid;
      const SSysStbBrief* pBrief = NULL;
      code = sysStbBriefGet(pInfo, pAPI, suid, SYS_BRIEF_BASE | SYS_BRIEF_ROW_SCHEMA, META_READER_NOLOCK, &pBrief);
      if (code != TSDB_CODE_SUCCESS || pBrief == NULL) {
        if (pAPI->metaFn.hasPendingTxnEntries && pAPI->metaFn.hasPendingTxnEntries(pInfo->readHandle.vnode)) {
          qWarn("skip orphan virtual child table, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pInfo->pCur->mr.me.name,
                suid, tstrerror(code), GET_TASKID(pTaskInfo));
          continue;
        }
        qError("failed to get super table meta, cname:%s, suid:0x%" PRIx64 ", code:%s, %s", pInfo->pCur->mr.me.name,
               suid, tstrerror(code), GET_TASKID(pTaskInfo));
        if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INTERNAL_ERROR;
        lino = __LINE__;
        goto _end;
      }

      if (isTsmaResSTb(pBrief->name)) continue;
      if (!sysTableMacVisible(pInfo, tableType, pBrief->securityLevel, dbSecLevel)) continue;

      if (c->stable_name > 0 && pStableSuids == NULL) {
        char sn[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
        STR_TO_VARSTR(sn, pBrief->name);
        if (!sysCondKeep(&pInfo->cond, c->stable_name, sn)) continue;
      }

      // number of columns
      pColInfoData = taosArrayGet(p->pDataBlock, 3);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      int32_t stbNumOfCols = pBrief->nCols;
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&stbNumOfCols, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // super table name
      STR_TO_VARSTR(n, pBrief->name);
      pColInfoData = taosArrayGet(p->pDataBlock, 4);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, n, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // table comment
      pColInfoData = taosArrayGet(p->pDataBlock, 8);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);

      // uid
      pColInfoData = taosArrayGet(p->pDataBlock, 5);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&pInfo->pCur->mr.me.uid, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // ttl
      pColInfoData = taosArrayGet(p->pDataBlock, 7);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      colDataSetNULL(pColInfoData, numOfRows);

      STR_TO_VARSTR(n, "VIRTUAL_CHILD_TABLE");
    }

    pColInfoData = taosArrayGet(p->pDataBlock, 9);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    code = colDataSetVal(pColInfoData, numOfRows, n, false);
    QUERY_CHECK_CODE(code, lino, _end);

    ++pInfo->nRowsBuilt;
    if (++numOfRows >= pOperator->resultInfo.capacity) {
      p->info.rows = numOfRows;
      pInfo->pRes->info.rows = numOfRows;

      code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
      QUERY_CHECK_CODE(code, lino, _end);

      code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
      QUERY_CHECK_CODE(code, lino, _end);

      blockDataCleanup(p);
      numOfRows = 0;

      if (pInfo->pRes->info.rows > 0) {
        pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
        break;
      }
    }
  }

  if (numOfRows > 0) {
    pAPI->metaFn.pauseTableMetaCursor(pInfo->pCur);
    p->info.rows = numOfRows;
    pInfo->pRes->info.rows = numOfRows;

    code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
    QUERY_CHECK_CODE(code, lino, _end);

    code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
    QUERY_CHECK_CODE(code, lino, _end);

    blockDataCleanup(p);
    numOfRows = 0;
  }

  blockDataCleanup(p);

  // todo temporarily free the cursor here, the true reason why the free is not valid needs to be found
  if (ret != 0) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
    setOperatorCompleted(pOperator);
    if (ret != TSDB_CODE_FAILED) {
      // EOF is TSDB_CODE_FAILED; any other non-zero code is a real read error.
      code = ret;
      goto _end;
    }
  }

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;

_end:
  taosArrayDestroy(pStableSuids);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pInfo->pScratchBlock = NULL;
    blockDataDestroy(p);
    pTaskInfo->code = code;
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static int32_t buildVgDiskUsage(SOperatorInfo* pOperator, SDbSizeStatisInfo* pStaticsInfo) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            vgId = 0;
  const char*        db = NULL;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &pStaticsInfo->dbname, &vgId, NULL);

  pStaticsInfo->vgId = vgId;

  // db_name (1) and vgroup_id (2) are vnode constants; columns 3..10 are the
  // capacity numbers. Skip the four directory walks when none is requested.
  if (sysScanNeedAnyCol(pInfo, 3, 10)) {
    code = pAPI->metaFn.getDBSize(pInfo->readHandle.vnode, pStaticsInfo);
    QUERY_CHECK_CODE(code, lino, _end);

    code = vnodeEstimateRawDataSize(pOperator, pStaticsInfo);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  pStaticsInfo->memSize = pStaticsInfo->memSize >> 10;
  pStaticsInfo->l1Size = pStaticsInfo->l1Size >> 10;
  pStaticsInfo->l2Size = pStaticsInfo->l2Size >> 10;
  pStaticsInfo->l3Size = pStaticsInfo->l3Size >> 10;
  pStaticsInfo->cacheSize = pStaticsInfo->cacheSize >> 10;
  pStaticsInfo->walSize = pStaticsInfo->walSize >> 10;
  pStaticsInfo->metaSize = pStaticsInfo->metaSize >> 10;
  pStaticsInfo->rawDataSize = pStaticsInfo->rawDataSize >> 10;
  pStaticsInfo->ssSize = pStaticsInfo->ssSize >> 10;

_end:
  return code;
}

static int8_t shouldEstimateRawDataSize(SOperatorInfo* pOperator) {
  int32_t lino = 0;
  size_t  size = 0;
  int32_t index = 0;

  const SSysTableMeta* pMeta = NULL;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;

  SSysTableScanInfo* pInfo = pOperator->info;
  getInfosDbMeta(&pMeta, &size);

  for (int32_t i = 0; i < size; ++i) {
    if (strcmp(pMeta[i].name, TSDB_INS_DISK_USAGE) == 0) {
      index = i;
      break;
    }
  }
  if (index >= size) {
    return 1;
  }
  const SSysTableMeta* pTgtMeta = &pMeta[index];
  int32_t              colNum = pTgtMeta->colNum;
  SColumnInfoData      colInfoData =
      createColumnInfoData(pTgtMeta->schema[colNum - 1].type, pTgtMeta->schema[colNum - 1].bytes, colNum);
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->matchInfo.pList); i++) {
    SColMatchItem* pItem = taosArrayGet(pInfo->matchInfo.pList, i);
    if (pItem->colId == colInfoData.info.colId) {
      return 1;
    }
  }
  return 0;
}
static SSDataBlock* sysTableBuildVgUsage(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SDbSizeStatisInfo  staticsInfo = {.estimateRawData = 1};

  char*        buf = NULL;
  SSDataBlock* p = NULL;

  const char* db = NULL;
  int32_t     numOfCols = 0;
  int32_t     numOfRows = 0;

  // the retrieve is executed on the mnode, so return tables that belongs to the information schema database.
  if (pInfo->readHandle.mnd != NULL) {
    setOperatorCompleted(pOperator);
    return NULL;
  }
  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    if (pInfo->pCur == NULL) {
      code = terrno;
      QUERY_CHECK_CODE(code, lino, _end);
    }
    if (pInfo->pCur) {
      pInfo->pCur->txnId = pInfo->readHandle.txnId;
      pInfo->pCur->typeMask = (1 << TSDB_SUPER_TABLE) | (1 << TSDB_NORMAL_TABLE);
    }
  }

  SSDataBlock* pBlock = pInfo->pRes;

  if (!pInfo->showRewrite) {
    staticsInfo.estimateRawData = shouldEstimateRawDataSize(pOperator);
  }

  code = buildVgDiskUsage(pOperator, &staticsInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pInfo->showRewrite) {
    SSDataBlock*      pBlock = pInfo->pRes;
    SDBBlockUsageInfo usageInfo = {0};
    int32_t           len = tSerializeBlockDbUsage(NULL, 0, &usageInfo);

    usageInfo.dataInDiskSize = staticsInfo.l1Size + staticsInfo.l2Size + staticsInfo.l3Size;
    usageInfo.walInDiskSize = staticsInfo.walSize;
    usageInfo.rawDataSize = staticsInfo.rawDataSize;

    buf = taosMemoryCalloc(1, len + VARSTR_HEADER_SIZE);
    QUERY_CHECK_NULL(buf, code, lino, _end, terrno);

    int32_t tempRes = tSerializeBlockDbUsage(varDataVal(buf), len, &usageInfo);
    if (tempRes != len) {
      QUERY_CHECK_CODE(TSDB_CODE_INVALID_MSG, lino, _end);
    }

    varDataSetLen(buf, len);

    int32_t          slotId = 1;
    SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, 1);
    QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
    code = colDataSetVal(pColInfo, 0, buf, false);
    QUERY_CHECK_CODE(code, lino, _end);
    taosMemoryFreeClear(buf);
    if (slotId != 0) {
      SColumnInfoData* p1 = taosArrayGet(pBlock->pDataBlock, 0);
      QUERY_CHECK_NULL(p1, code, lino, _end, terrno);
    }

    pBlock->info.rows = 1;
    pOperator->status = OP_EXEC_DONE;
    pInfo->pRes->info.rows = pBlock->info.rows;
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    SName sn = {0};
    char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
    code = tNameFromString(&sn, staticsInfo.dbname, T_NAME_ACCT | T_NAME_DB);
    QUERY_CHECK_CODE(code, lino, _end);

    code = tNameGetDbName(&sn, varDataVal(dbname));
    QUERY_CHECK_CODE(code, lino, _end);

    varDataSetLen(dbname, strlen(varDataVal(dbname)));

    p = buildInfoSchemaTableMetaBlock(TSDB_INS_DISK_USAGE);
    QUERY_CHECK_NULL(p, code, lino, _end, terrno);

    code = blockDataEnsureCapacity(p, pOperator->resultInfo.capacity);
    QUERY_CHECK_CODE(code, lino, _end);

    SColumnInfoData* pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, dbname, false);
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.vgId, false);
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.walSize, false);  // wal
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.l1Size, false);  // l1_size
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.l2Size, false);  // l2_size
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.l3Size, false);  // l3_size
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.cacheSize, false);  // cache_size
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.metaSize, false);  // meta_size
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.ssSize, false);  // ss_size
    QUERY_CHECK_CODE(code, lino, _end);

    pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
    code = colDataSetVal(pColInfoData, numOfRows, (char*)&staticsInfo.rawDataSize, false);  // estimate_size
    QUERY_CHECK_CODE(code, lino, _end);
    numOfRows += 1;

    if (numOfRows > 0) {
      p->info.rows = numOfRows;
      pInfo->pRes->info.rows = numOfRows;

      code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
      QUERY_CHECK_CODE(code, lino, _end);

      code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    blockDataDestroy(p);
    p = NULL;

    pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
    setOperatorCompleted(pOperator);
  }
_end:
  taosMemoryFree(buf);
  if (pInfo->pCur) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    blockDataDestroy(p);
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static SSDataBlock* sysTableScanUserTables(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SSysTableScanInfo* pInfo = pOperator->info;

  SNode* pCondition = pInfo->pCondition;
  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  // the retrieve is executed on the mnode, so return tables that belongs to the information schema database.
  if (pInfo->readHandle.mnd != NULL) {
    code = buildSysDbTableInfo(pInfo, pOperator->resultInfo.capacity);
    QUERY_CHECK_CODE(code, lino, _end);

    code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
    QUERY_CHECK_CODE(code, lino, _end);
    pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;

    setOperatorCompleted(pOperator);
    return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
  } else {
    // table_name EQ/IN: one entry read per name, no uid round-trip.
    bool         byNameHandled = false;
    SSDataBlock* byNameBlock = sysTableBuildUserTablesByNames(pOperator, &byNameHandled);
    if (byNameHandled) return byNameBlock;

    if (pInfo->showRewrite == false) {
      if (pCondition != NULL && pInfo->pIdx == NULL) {
        SSTabFltArg arg = {.pMeta = pInfo->readHandle.vnode,
                           .pVnode = pInfo->readHandle.vnode,
                           .pAPI = &pTaskInfo->storageAPI,
                           .txnId = pInfo->readHandle.txnId};

        SSysTableIndex* idx = taosMemoryMalloc(sizeof(SSysTableIndex));
        QUERY_CHECK_NULL(idx, code, lino, _end, terrno);
        idx->init = 0;
        idx->uids = taosArrayInit(128, sizeof(int64_t));
        QUERY_CHECK_NULL(idx->uids, code, lino, _end, terrno);
        idx->lastIdx = 0;

        pInfo->pIdx = idx;  // set idx arg

        int flt = optSysTabFilte(&arg, pCondition, idx->uids);
        if (flt == 0) {
          pInfo->pIdx->init = 1;
          SSDataBlock* blk = sysTableBuildUserTablesByUids(pOperator);
          return blk;
        } else if ((flt == -1) || (flt == -2)) {
          qDebug("%s failed to get sys table info by idx, scan sys table one by one", GET_TASKID(pTaskInfo));
        } else {
          code = flt;
          QUERY_CHECK_CODE(code, lino, _end);
        }
      } else if (pCondition != NULL && (pInfo->pIdx != NULL && pInfo->pIdx->init == 1)) {
        SSDataBlock* blk = sysTableBuildUserTablesByUids(pOperator);
        return blk;
      }
    }

    return sysTableBuildUserTables(pOperator);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return NULL;
}
static SSDataBlock* sysTableScanUsage(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SSysTableScanInfo* pInfo = pOperator->info;

  SNode* pCondition = pInfo->pCondition;
  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }
  return sysTableBuildVgUsage(pOperator);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return NULL;
}

static SSDataBlock* sysTableBuildLastCacheStats(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SLastCacheStats    stats = {0};

  SSDataBlock* p = NULL;
  const char*  db = NULL;
  int32_t      vgId = 0;
  int32_t      numOfCols = 0;
  int32_t      numOfRows = 0;

  // the retrieve is executed on the mnode, so return tables that belongs to the information schema database.
  if (pInfo->readHandle.mnd != NULL) {
    setOperatorCompleted(pOperator);
    return NULL;
  }

  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);
  if (db == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    QUERY_CHECK_CODE(code, lino, _end);
  }

  // dnode_id/vgroup_id/db_name are columns 1..3; 4..31 are RocksDB properties.
  // When none of the property columns is projected the RocksDB reads can be
  // skipped, but the identity read must still run: it is the only place that
  // fills stats.dnodeId and it decides whether a row exists at all (no last
  // cache -> INVALID_PARA -> no row).
  if (sysScanNeedAnyCol(pInfo, 4, 32)) {
    code = pAPI->metaFn.getLastCacheStats(pInfo->readHandle.vnode, &stats);
  } else if (pAPI->metaFn.getLastCacheStatsBasic != NULL) {
    code = pAPI->metaFn.getLastCacheStatsBasic(pInfo->readHandle.vnode, &stats.dnodeId);
  } else {
    // Storage API implementation without the split accessor: fall back to the
    // full read so identity and existence stay correct.
    code = pAPI->metaFn.getLastCacheStats(pInfo->readHandle.vnode, &stats);
  }
  if (code == TSDB_CODE_INVALID_PARA) {
    // this vnode has no last cache (RocksDB not compiled in, or its tsdb not opened yet) -
    // treat as "no stats to report" rather than a fatal query error
    setOperatorCompleted(pOperator);
    return NULL;
  }
  QUERY_CHECK_CODE(code, lino, _end);

  SName sn = {0};
  char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);

  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  p = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_LAST_CACHE_STATS);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(p, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  int64_t updateTime = taosGetTimestampMs();

  SColumnInfoData* pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.dnodeId, false);  // dnode_id
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&vgId, false);  // vgroup_id
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, dbname, false);  // db_name
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.blockCacheCapacity, false);  // block_cache_capacity
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.blockCacheUsage, false);  // block_cache_usage
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.blockCachePinnedUsage,
                        false);  // block_cache_pinned_usage
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.estimateTableReadersMem,
                        false);  // estimate_table_readers_mem
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.curSizeActiveMemTable,
                        false);  // cur_size_active_mem_table
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code =
      colDataSetVal(pColInfoData, numOfRows, (char*)&stats.curSizeAllMemTables, false);  // cur_size_all_mem_tables
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code =
      colDataSetVal(pColInfoData, numOfRows, (char*)&stats.numImmutableMemTable, false);  // num_immutable_mem_table
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code =
      colDataSetVal(pColInfoData, numOfRows, (char*)&stats.memTableFlushPending, false);  // mem_table_flush_pending
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.numRunningFlushes, false);  // num_running_flushes
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.compactionPending, false);  // compaction_pending
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.numRunningCompactions,
                        false);  // num_running_compactions
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.estimatePendingCompactionBytes,
                        false);  // estimate_pending_compaction_bytes
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.isWriteStopped, false);  // is_write_stopped
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.actualDelayedWriteRate,
                        false);  // actual_delayed_write_rate
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.numFilesAtLevel0, false);  // num_files_at_level0
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.totalSstFilesSize, false);  // total_sst_files_size
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.estimateNumKeys, false);  // estimate_num_keys
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.numLiveVersions, false);  // num_live_versions
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&stats.backgroundErrors, false);  // background_errors
  QUERY_CHECK_CODE(code, lino, _end);

  pColInfoData = taosArrayGet(p->pDataBlock, numOfCols++);
  code = colDataSetVal(pColInfoData, numOfRows, (char*)&updateTime, false);  // update_time
  QUERY_CHECK_CODE(code, lino, _end);

  numOfRows += 1;

  p->info.rows = numOfRows;
  pInfo->pRes->info.rows = numOfRows;

  code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
  QUERY_CHECK_CODE(code, lino, _end);

  code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
  QUERY_CHECK_CODE(code, lino, _end);

  blockDataDestroy(p);
  p = NULL;

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  setOperatorCompleted(pOperator);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    blockDataDestroy(p);
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static SSDataBlock* sysTableScanLastCacheStats(SOperatorInfo* pOperator) {
  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }
  return sysTableBuildLastCacheStats(pOperator);
}

static SSDataBlock* sysTableScanUserSTables(SOperatorInfo* pOperator) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SSysTableScanInfo* pInfo = pOperator->info;
  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  pInfo->pRes->info.rows = 0;
  pOperator->status = OP_EXEC_DONE;

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static int32_t doSetQueryFileSetRow() {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  // TODO

_exit:
  return code;
}

// ---------------------------------------------------------------------------
// ins_table_fixed_distributed: per-vnode block distribution scan handler
// ---------------------------------------------------------------------------

// forward declarations for static functions defined later in this file
static int32_t doGetTableRowSize(SReadHandle* pHandle, uint64_t uid, int32_t* rowLen, const char* idstr);
static int32_t initTableblockDistQueryCond(uint64_t uid, SQueryTableDataCond* pCond);
static int32_t buildTableListInfo(SOperatorInfo* pOperator, STableId* id, STableListInfo** ppTableListInfo);

// Conservative AST walk for `col = 'literal'` on a top-level operator or an AND conjunct.
// Used only as a fallback when the extracted-condition form is unavailable (scalarMode
// disables extraction entirely), so routing never depends on whether prefiltering is on.
// Note: after planner's setConditionsSlotId, column userAlias may be empty.
static bool sysTableEqStringFromOpNode(SNode* pNode, const char* colName, char* out, int32_t outLen) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_OPERATOR) return false;

  SOperatorNode* pOp = (SOperatorNode*)pNode;
  if (pOp->opType != OP_TYPE_EQUAL || pOp->pLeft == NULL || pOp->pRight == NULL) return false;
  if (nodeType(pOp->pLeft) != QUERY_NODE_COLUMN || nodeType(pOp->pRight) != QUERY_NODE_VALUE) return false;

  SColumnNode* pCol = (SColumnNode*)pOp->pLeft;
  const char*  name = pCol->colName[0] != '\0' ? pCol->colName
                                               : (pCol->node.userAlias[0] != '\0' ? pCol->node.userAlias : "");
  if (strcasecmp(name, colName) != 0) return false;

  SValueNode* pVal = (SValueNode*)pOp->pRight;
  if (pVal->node.resType.type != TSDB_DATA_TYPE_NCHAR && pVal->node.resType.type != TSDB_DATA_TYPE_VARCHAR) {
    return false;
  }
  char* v = nodesGetValueFromNode(pVal);
  tstrncpy(out, varDataVal(v), outLen);
  return true;
}

static bool sysTableExtractEqStringFallback(SNode* pCondition, const char* colName, char* out, int32_t outLen) {
  if (pCondition == NULL || colName == NULL || out == NULL || outLen <= 0) return false;

  if (nodeType(pCondition) == QUERY_NODE_OPERATOR) {
    return sysTableEqStringFromOpNode(pCondition, colName, out, outLen);
  }

  if (nodeType(pCondition) == QUERY_NODE_LOGIC_CONDITION) {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pCondition;
    if (pLogic->condType == LOGIC_COND_TYPE_AND) {
      SNode* pChild = NULL;
      FOREACH(pChild, pLogic->pParameterList) {
        if (sysTableEqStringFromOpNode(pChild, colName, out, outLen)) return true;
      }
    }
  }
  return false;
}

// The row-filling paths (cursor and name-list point lookup) only ever emit these
// four table classes for ins_tables; keep the point lookup consistent with them.
static bool sysTableIsUserTableType(int8_t type) {
  return type == TSDB_CHILD_TABLE || type == TSDB_VIRTUAL_CHILD_TABLE || type == TSDB_NORMAL_TABLE ||
         type == TSDB_VIRTUAL_NORMAL_TABLE;
}

static SSDataBlock* sysTableBuildTableFixedDist(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SSDataBlock*       p = NULL;
  void*              pHandle = NULL;
  STableListInfo*    pTableListInfo = NULL;

  // ---- extract db_name & vgroup_id from vnode ----
  const char* db = NULL;
  int32_t     vgId = 0;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);

  SName sn = {0};
  char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);
  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);
  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  // ---- extract table_name from WHERE condition ----
  // Note: after planner's setConditionsSlotId, column userAlias may be empty.
  // Check colName directly: userAlias is empty in the serialized plan.
  // which relies on nodesGetNameFromColumnNode (returns userAlias).
  char condTableName[TSDB_TABLE_NAME_LEN] = {0};
  bool foundTableName = sysCondGetEqString(&pInfo->cond, pInfo->condCols.table_name, condTableName,
                                           sizeof(condTableName));
  if (!foundTableName) {
    // This handler needs table_name to route at all. The extracted-condition form is
    // empty whenever prefiltering is disabled (notably scalarMode), so fall back to a
    // conservative AST walk instead of silently returning an empty result.
    foundTableName = sysTableExtractEqStringFallback(pInfo->pCondition, "table_name", condTableName,
                                                     sizeof(condTableName));
  }
  if (!foundTableName) {
    qDebug("ins_table_fixed_distributed: table_name condition not found, returning empty");
    setOperatorCompleted(pOperator);
    return NULL;
  }

  // ---- look up the table to get uid & type ----
  SMetaReader smr = {0};
  pAPI->metaReaderFn.initReader(&smr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
  code = pAPI->metaReaderFn.getTableEntryByName(&smr, condTableName);
  if (code != TSDB_CODE_SUCCESS) {
    pAPI->metaReaderFn.clearReader(&smr);
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      qDebug("ins_table_fixed_distributed: table '%s' not found in this vnode, returning empty", condTableName);
      setOperatorCompleted(pOperator);
      return NULL;
    }
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }

  STableId tableId = {0};
  tb_uid_t suid = 0;  // supertable uid for TSDB reader context
  if (smr.me.type == TSDB_SUPER_TABLE) {
    tableId.type = TSDB_SUPER_TABLE;
    tableId.uid = smr.me.uid;
    suid = smr.me.uid;
  } else if (smr.me.type == TSDB_CHILD_TABLE) {
    // Single child table scan  -  only scan this child's blocks, not all siblings.
    // Use the child's own uid for the table list, and suid for reader context.
    tableId.type = TSDB_NORMAL_TABLE;
    tableId.uid = smr.me.uid;
    suid = smr.me.ctbEntry.suid;
  } else {
    tableId.type = TSDB_NORMAL_TABLE;
    tableId.uid = smr.me.uid;
  }
  uint64_t rowSizeUid = smr.me.uid;  // uid used for doGetTableRowSize
  pAPI->metaReaderFn.clearReader(&smr);

  // ---- build table list for TSDB reader ----
  code = buildTableListInfo(pOperator, &tableId, &pTableListInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  SQueryTableDataCond cond = {0};
  code = initTableblockDistQueryCond(suid, &cond);
  QUERY_CHECK_CODE(code, lino, _end);

  int32_t numTables = 0;
  code = tableListGetSize(pTableListInfo, &numTables);
  QUERY_CHECK_CODE(code, lino, _end);

  void* pList = tableListGetInfo(pTableListInfo, 0);
  code = pInfo->readHandle.api.tsdReader.tsdReaderOpen(pInfo->readHandle.vnode, &cond, pList, numTables, NULL,
                                                       &pHandle, pTaskInfo->id.str, NULL);
  cleanupQueryTableDataCond(&cond);
  QUERY_CHECK_CODE(code, lino, _end);

  // ---- collect block distribution info ----
  STableBlockDistInfo blockDistInfo = {.minRows = INT_MAX, .maxRows = INT_MIN};
  code = doGetTableRowSize(&pInfo->readHandle, rowSizeUid, (int32_t*)&blockDistInfo.rowSize, GET_TASKID(pTaskInfo));
  QUERY_CHECK_CODE(code, lino, _end);

  code = pAPI->tsdReader.tsdReaderGetDataBlockDistInfo(pHandle, &blockDistInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  code = pAPI->tsdReader.tsdReaderGetNumOfInMemRows(pHandle, &blockDistInfo.numOfInmemRows);
  QUERY_CHECK_CODE(code, lino, _end);

  pInfo->readHandle.api.tsdReader.tsdReaderClose(pHandle);
  pHandle = NULL;

  // ---- build output data block (1 row) ----
  p = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_TABLE_FIXED_DISTRIBUTED);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);
  code = blockDataEnsureCapacity(p, 1);
  QUERY_CHECK_CODE(code, lino, _end);

  int32_t          colIdx = 0;
  SColumnInfoData* pColInfo = NULL;

  // col 0: db_name (VARCHAR)
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, dbname, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 1: table_name (VARCHAR)
  char tblNameVar[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(tblNameVar, condTableName);
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, tblNameVar, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 2: vgroup_id (INT)
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&vgId, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 3: total_blocks (BIGINT)
  int64_t totalBlocks = (int64_t)blockDistInfo.numOfBlocks;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&totalBlocks, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 4: total_size (BIGINT)
  int64_t totalSize = (int64_t)blockDistInfo.totalSize;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&totalSize, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 5: average_size (DOUBLE)
  double avgSize = (totalBlocks > 0) ? ((double)totalSize / totalBlocks) : 0.0;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&avgSize, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 6: compression_ratio (DOUBLE)
  int64_t totalRows = (int64_t)blockDistInfo.totalRows;
  double  compRatio = 0.0;
  if (totalRows > 0 && blockDistInfo.rowSize > 0) {
    compRatio = (double)totalSize * 100.0 / ((double)blockDistInfo.rowSize * (double)totalRows);
  }
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&compRatio, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 7: block_rows (BIGINT)
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&totalRows, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 8: min_rows (INT)
  int32_t minRows = (blockDistInfo.minRows == INT_MAX) ? 0 : blockDistInfo.minRows;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&minRows, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 9: max_rows (INT)
  int32_t maxRows = (blockDistInfo.maxRows == INT_MIN) ? 0 : blockDistInfo.maxRows;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&maxRows, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 10: avg_rows (DOUBLE)
  double avgRows = (totalBlocks > 0) ? ((double)totalRows / totalBlocks) : 0.0;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&avgRows, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 11: in_mem_rows (BIGINT)
  int64_t inMemRows = (int64_t)blockDistInfo.numOfInmemRows;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&inMemRows, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 12: stt_rows (BIGINT)
  int64_t sttRows = (int64_t)blockDistInfo.numOfSttRows;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&sttRows, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 13: total_tables (BIGINT)
  int64_t totalTables = (int64_t)blockDistInfo.numOfTables;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&totalTables, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 14: total_filesets (BIGINT)
  int64_t totalFilesets = (int64_t)blockDistInfo.numOfFiles;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&totalFilesets, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 15: total_vgroups (BIGINT)  -  always 1 per vnode row
  int64_t totalVgroups = 1;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&totalVgroups, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // col 16: row_size (INT)
  int32_t rowSize = (int32_t)blockDistInfo.rowSize;
  pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, 0, (char*)&rowSize, false);
  QUERY_CHECK_CODE(code, lino, _end);

  // cols 17-24: block_dist_64 .. block_dist_other (BIGINT x8)
  for (int32_t i = 0; i < 8; ++i) {
    int64_t histVal = (int64_t)blockDistInfo.blockRowsHistoFixed[i];
    pColInfo = taosArrayGet(p->pDataBlock, colIdx++);
    QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
    code = colDataSetVal(pColInfo, 0, (char*)&histVal, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  p->info.rows = 1;
  pInfo->pRes->info.rows = 1;

  code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
  QUERY_CHECK_CODE(code, lino, _end);

  code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
  QUERY_CHECK_CODE(code, lino, _end);

  blockDataDestroy(p);
  p = NULL;
  tableListDestroy(pTableListInfo);
  setOperatorCompleted(pOperator);

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;

_end:
  if (pHandle != NULL) {
    pInfo->readHandle.api.tsdReader.tsdReaderClose(pHandle);
  }
  blockDataDestroy(p);
  tableListDestroy(pTableListInfo);

  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return NULL;
}

static SSDataBlock* sysTableScanTableFixedDist(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SSysTableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;

  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  if (pInfo->readHandle.mnd != NULL) {
    return NULL;
  }

  return sysTableBuildTableFixedDist(pOperator);
}

static SSDataBlock* sysTableBuildUserFileSets(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SSDataBlock*       p = NULL;

  // open cursor if not opened
  if (pInfo->pFileSetReader == NULL) {
    code = pAPI->tsdReader.fileSetReaderOpen(pInfo->readHandle.vnode, &pInfo->pFileSetReader);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  blockDataCleanup(pInfo->pRes);
  int32_t numOfRows = 0;

  const char* db = NULL;
  int32_t     vgId = 0;
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);

  SName sn = {0};
  char  dbname[TSDB_DB_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tNameGetDbName(&sn, varDataVal(dbname));
  QUERY_CHECK_CODE(code, lino, _end);

  varDataSetLen(dbname, strlen(varDataVal(dbname)));

  p = buildInfoSchemaTableMetaBlock(TSDB_INS_TABLE_FILESETS);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);

  code = blockDataEnsureCapacity(p, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _end);

  char    n[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  int32_t ret = 0;

  // loop to query each entry
  for (;;) {
    int32_t ret = pAPI->tsdReader.fileSetReadNext(pInfo->pFileSetReader);
    if (ret) {
      if (ret == TSDB_CODE_NOT_FOUND) {
        // no more scan entry
        setOperatorCompleted(pOperator);
        pAPI->tsdReader.fileSetReaderClose(&pInfo->pFileSetReader);
        break;
      } else {
        code = ret;
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }

    // fill the data block
    {
      SColumnInfoData* pColInfoData;
      int32_t          index = 0;

      // db_name
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, dbname, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // vgroup_id
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&vgId, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // fileset_id
      int32_t filesetId = 0;
      code = pAPI->tsdReader.fileSetGetEntryField(pInfo->pFileSetReader, "fileset_id", &filesetId);
      QUERY_CHECK_CODE(code, lino, _end);
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&filesetId, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // start_time
      int64_t startTime = 0;
      code = pAPI->tsdReader.fileSetGetEntryField(pInfo->pFileSetReader, "start_time", &startTime);
      QUERY_CHECK_CODE(code, lino, _end);
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&startTime, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // end_time
      int64_t endTime = 0;
      code = pAPI->tsdReader.fileSetGetEntryField(pInfo->pFileSetReader, "end_time", &endTime);
      QUERY_CHECK_CODE(code, lino, _end);
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&endTime, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // total_size
      int64_t totalSize = 0;
      code = pAPI->tsdReader.fileSetGetEntryField(pInfo->pFileSetReader, "total_size", &totalSize);
      QUERY_CHECK_CODE(code, lino, _end);
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&totalSize, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // last_compact
      int64_t lastCompact = 0;
      code = pAPI->tsdReader.fileSetGetEntryField(pInfo->pFileSetReader, "last_compact_time", &lastCompact);
      QUERY_CHECK_CODE(code, lino, _end);
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&lastCompact, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // should_compact: skip the entry-field read when the column is not projected
      bool shouldCompact = false;
      if (sysScanNeedCol(pInfo, 8)) {
        code = pAPI->tsdReader.fileSetGetEntryField(pInfo->pFileSetReader, "should_compact", &shouldCompact);
        QUERY_CHECK_CODE(code, lino, _end);
      }
      pColInfoData = taosArrayGet(p->pDataBlock, index++);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      code = colDataSetVal(pColInfoData, numOfRows, (char*)&shouldCompact, false);
      QUERY_CHECK_CODE(code, lino, _end);

      // // details
      // const char* details = NULL;
      // code = pAPI->tsdReader.fileSetGetEntryField(pInfo->pFileSetReader, "details", &details);
      // QUERY_CHECK_CODE(code, lino, _end);
      // pColInfoData = taosArrayGet(p->pDataBlock, index++);
      // QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      // code = colDataSetVal(pColInfoData, numOfRows, (char*)&vgId, false);
      // QUERY_CHECK_CODE(code, lino, _end);
    }

    // check capacity
    if (++numOfRows >= pOperator->resultInfo.capacity) {
      p->info.rows = numOfRows;
      pInfo->pRes->info.rows = numOfRows;

      code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
      QUERY_CHECK_CODE(code, lino, _end);

      code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
      QUERY_CHECK_CODE(code, lino, _end);

      blockDataCleanup(p);
      numOfRows = 0;

      if (pInfo->pRes->info.rows > 0) {
        break;
      }
    }
  }

  if (numOfRows > 0) {
    p->info.rows = numOfRows;
    pInfo->pRes->info.rows = numOfRows;

    code = relocateColumnData(pInfo->pRes, pInfo->matchInfo.pList, p->pDataBlock, false);
    QUERY_CHECK_CODE(code, lino, _end);

    code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
    QUERY_CHECK_CODE(code, lino, _end);

    blockDataCleanup(p);
    numOfRows = 0;
  }

  blockDataDestroy(p);
  p = NULL;

  pInfo->loadInfo.totalRows += pInfo->pRes->info.rows;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    blockDataDestroy(p);
    pTaskInfo->code = code;
    pAPI->tsdReader.fileSetReaderClose(&pInfo->pFileSetReader);
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
}

static SSDataBlock* sysTableScanUserFileSets(SOperatorInfo* pOperator) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SSysTableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SNode*             pCondition = pInfo->pCondition;

  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  if (pInfo->readHandle.mnd != NULL) {
    // do nothing on mnode
    qTrace("This operator do nothing on mnode, task id:%s", GET_TASKID(pTaskInfo));
    return NULL;
  } else {
#if 0
    if (pInfo->showRewrite == false) {
      if (pCondition != NULL && pInfo->pIdx == NULL) {
        SSTabFltArg arg = {
            .pMeta = pInfo->readHandle.vnode, .pVnode = pInfo->readHandle.vnode, .pAPI = &pTaskInfo->storageAPI};

        SSysTableIndex* idx = taosMemoryMalloc(sizeof(SSysTableIndex));
        QUERY_CHECK_NULL(idx, code, lino, _end, terrno);
        idx->init = 0;
        idx->uids = taosArrayInit(128, sizeof(int64_t));
        QUERY_CHECK_NULL(idx->uids, code, lino, _end, terrno);
        idx->lastIdx = 0;

        pInfo->pIdx = idx;  // set idx arg

        int flt = optSysTabFilte(&arg, pCondition, idx->uids);
        if (flt == 0) {
          pInfo->pIdx->init = 1;
          SSDataBlock* blk = sysTableBuildUserTablesByUids(pOperator);
          return blk;
        } else if ((flt == -1) || (flt == -2)) {
          qDebug("%s failed to get sys table info by idx, scan sys table one by one", GET_TASKID(pTaskInfo));
        }
      } else if (pCondition != NULL && (pInfo->pIdx != NULL && pInfo->pIdx->init == 1)) {
        SSDataBlock* blk = sysTableBuildUserTablesByUids(pOperator);
        return blk;
      }
    }
#endif

    return sysTableBuildUserFileSets(pOperator);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return NULL;
}

static int32_t getSysTableDbNameColId(const char* pTable) {
  // if (0 == strcmp(TSDB_INS_TABLE_INDEXES, pTable)) {
  //   return 1;
  // }
  return TSDB_INS_USER_STABLES_DBNAME_COLID;
}

static bool isXnodeRetrieveTargetColumn(const SSystemTableScanPhysiNode* pScanPhyNode, const SColumnNode* pColumn,
                                        int8_t* pFilterType) {
  const char* tableName = tNameGetTableName(&pScanPhyNode->scan.tableName);
  if (pColumn->tableId != pScanPhyNode->scan.uid || pColumn->tableType != TSDB_SYSTEM_TABLE) {
    return false;
  }
  if (strcasecmp(tableName, TSDB_INS_TABLE_XNODE_TASKS) == 0 && pColumn->colId == TSDB_INS_XNODE_TASKS_ID_COLID) {
    *pFilterType = XNODE_RETRIEVE_FILTER_ID_EQ;
    return true;
  }
  if (strcasecmp(tableName, TSDB_INS_TABLE_XNODE_JOBS) == 0 && pColumn->colId == TSDB_INS_XNODE_JOBS_TASKID_COLID) {
    *pFilterType = XNODE_RETRIEVE_FILTER_TASK_ID_EQ;
    return true;
  }
  return false;
}

static bool getXnodeRetrieveFilterValue(const SValueNode* pValue, int64_t* pFilterValue) {
  if (pValue == NULL || pValue->isNull || pValue->placeholderNo > 0 || (pValue->flag & VALUE_FLAG_VAL_UNSET) ||
      !IS_INTEGER_TYPE(pValue->node.resType.type)) {
    return false;
  }

  if (IS_UNSIGNED_NUMERIC_TYPE(pValue->node.resType.type)) {
    if (pValue->datum.u > INT32_MAX) {
      return false;
    }
    *pFilterValue = (int64_t)pValue->datum.u;
  } else {
    if (pValue->datum.i < 0 || pValue->datum.i > INT32_MAX) {
      return false;
    }
    *pFilterValue = pValue->datum.i;
  }
  return true;
}

static bool extractXnodeRetrieveFilterFromOperator(const SSystemTableScanPhysiNode* pScanPhyNode,
                                                   const SOperatorNode* pOperator, int8_t* pFilterType,
                                                   int64_t* pFilterValue) {
  if (pOperator == NULL || pOperator->opType != OP_TYPE_EQUAL) {
    return false;
  }

  const SColumnNode* pColumn = NULL;
  const SValueNode* pValue = NULL;
  if (nodeType(pOperator->pLeft) == QUERY_NODE_COLUMN && nodeType(pOperator->pRight) == QUERY_NODE_VALUE) {
    pColumn = (const SColumnNode*)pOperator->pLeft;
    pValue = (const SValueNode*)pOperator->pRight;
  } else if (nodeType(pOperator->pRight) == QUERY_NODE_COLUMN && nodeType(pOperator->pLeft) == QUERY_NODE_VALUE) {
    pColumn = (const SColumnNode*)pOperator->pRight;
    pValue = (const SValueNode*)pOperator->pLeft;
  } else {
    return false;
  }

  int8_t filterType = XNODE_RETRIEVE_FILTER_NONE;
  if (!isXnodeRetrieveTargetColumn(pScanPhyNode, pColumn, &filterType) ||
      !getXnodeRetrieveFilterValue(pValue, pFilterValue)) {
    return false;
  }
  *pFilterType = filterType;
  return true;
}

static bool extractXnodeRetrieveFilterFromCondition(const SSystemTableScanPhysiNode* pScanPhyNode,
                                                    const SNode* pCondition, int8_t* pFilterType,
                                                    int64_t* pFilterValue) {
  if (pCondition == NULL) {
    return false;
  }
  if (nodeType(pCondition) == QUERY_NODE_OPERATOR) {
    return extractXnodeRetrieveFilterFromOperator(pScanPhyNode, (const SOperatorNode*)pCondition, pFilterType,
                                                  pFilterValue);
  }
  if (nodeType(pCondition) != QUERY_NODE_LOGIC_CONDITION) {
    return false;
  }
  const SLogicConditionNode* pLogic = (const SLogicConditionNode*)pCondition;
  if (pLogic->condType != LOGIC_COND_TYPE_AND) {
    return false;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pLogic->pParameterList) {
    if (extractXnodeRetrieveFilterFromCondition(pScanPhyNode, pChild, pFilterType, pFilterValue)) {
      return true;
    }
  }
  return false;
}

static EDealRes getDBNameFromConditionWalker(SNode* pNode, void* pContext) {
  int32_t   code = TSDB_CODE_SUCCESS;
  ENodeType nType = nodeType(pNode);

  switch (nType) {
    case QUERY_NODE_OPERATOR: {
      SOperatorNode* node = (SOperatorNode*)pNode;
      if (OP_TYPE_EQUAL == node->opType) {
        *(int32_t*)pContext = 1;
        return DEAL_RES_CONTINUE;
      }

      *(int32_t*)pContext = 0;
      return DEAL_RES_IGNORE_CHILD;
    }
    case QUERY_NODE_COLUMN: {
      if (1 != *(int32_t*)pContext) {
        return DEAL_RES_CONTINUE;
      }

      SColumnNode* node = (SColumnNode*)pNode;
      if (getSysTableDbNameColId(node->tableName) == node->colId) {
        *(int32_t*)pContext = 2;
        return DEAL_RES_CONTINUE;
      }

      *(int32_t*)pContext = 0;
      return DEAL_RES_CONTINUE;
    }
    case QUERY_NODE_VALUE: {
      if (2 != *(int32_t*)pContext) {
        return DEAL_RES_CONTINUE;
      }

      SValueNode* node = (SValueNode*)pNode;
      char*       dbName = nodesGetValueFromNode(node);
      tstrncpy((char*)pContext, varDataVal(dbName), TSDB_DB_NAME_LEN);
      return DEAL_RES_END;  // stop walk
    }
    default:
      break;
  }
  return DEAL_RES_CONTINUE;
}

static void getDBNameFromCondition(SNode* pCondition, const char* dbName) {
  if (NULL == pCondition) {
    return;
  }
  nodesWalkExpr(pCondition, getDBNameFromConditionWalker, (char*)dbName);
}

static int32_t doSysTableScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  // build message and send to mnode to fetch the content of system tables.
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SSysTableScanInfo* pInfo = pOperator->info;
  char               dbName[TSDB_DB_NAME_LEN] = {0};
  int32_t            code = TSDB_CODE_SUCCESS;

  if (pOperator->pOperatorGetParam != NULL) {
    code = sysTableScanApplyVtbRefReqParam(pOperator);
    if (code != TSDB_CODE_SUCCESS) {
      pTaskInfo->code = code;
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      T_LONG_JMP(pTaskInfo->env, code);
    }
  }

  while (1) {
    // A page break drops the meta lock between scan calls or when an empty
    // filtered page loops back. Restart the super-table summary cache and
    // schema-skip memo so concurrent DDL cannot keep serving stale metadata.
    sysStbBriefClear(pInfo);
    pInfo->schemaSkipLastSuid = 0;
    pInfo->schemaSkipLastVerdict = -1;

    if (isTaskKilled(pOperator->pTaskInfo)) {
      setOperatorCompleted(pOperator);
      (*ppRes) = NULL;
      break;
    }

    // LIMIT 0 is legal and means "produce no rows"; do not scan at all.
    if (pInfo->limitInfo.limit.limit == 0) {
      setOperatorCompleted(pOperator);
      (*ppRes) = NULL;
      break;
    }

    blockDataCleanup(pInfo->pRes);

    const char* name = tNameGetTableName(&pInfo->name);
    if (pInfo->showRewrite) {
      getDBNameFromCondition(pInfo->pCondition, dbName);
      if (strncasecmp(name, TSDB_INS_TABLE_COMPACTS, TSDB_TABLE_FNAME_LEN) != 0 &&
          strncasecmp(name, TSDB_INS_TABLE_SCANS, TSDB_TABLE_FNAME_LEN) != 0 &&
          strncasecmp(name, TSDB_INS_TABLE_COMPACT_DETAILS, TSDB_TABLE_FNAME_LEN) != 0 &&
          strncasecmp(name, TSDB_INS_TABLE_SSMIGRATES, TSDB_TABLE_FNAME_LEN) != 0 &&
          strncasecmp(name, TSDB_INS_TABLE_SCAN_DETAILS, TSDB_TABLE_FNAME_LEN) != 0 &&
          strncasecmp(name, TSDB_INS_TABLE_TRANSACTION_DETAILS, TSDB_TABLE_FNAME_LEN) != 0) {
        TAOS_UNUSED(snprintf(pInfo->req.db, sizeof(pInfo->req.db), "%d.%s", pInfo->accountId, dbName));
      }
    } else if (strncasecmp(name, TSDB_INS_TABLE_COLS, TSDB_TABLE_FNAME_LEN) == 0) {
      getDBNameFromCondition(pInfo->pCondition, dbName);
      if (dbName[0]) TAOS_UNUSED(snprintf(pInfo->req.db, sizeof(pInfo->req.db), "%d.%s", pInfo->accountId, dbName));
      pInfo->req.filterTb[0] = '\0';
      (void)sysCondGetEqString(&pInfo->cond, pInfo->condCols.table_name, pInfo->req.filterTb,
                               sizeof(pInfo->req.filterTb));
    }
    bool         filter = true;
    SSDataBlock* pBlock = NULL;
    if (strncasecmp(name, TSDB_INS_TABLE_TABLES, TSDB_TABLE_FNAME_LEN) == 0) {
      pBlock = sysTableScanUserTables(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_TAGS, TSDB_TABLE_FNAME_LEN) == 0) {
      pBlock = sysTableScanUserTags(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_COLS, TSDB_TABLE_FNAME_LEN) == 0 && pInfo->readHandle.mnd == NULL) {
      pBlock = sysTableScanUserCols(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_VC_COLS, TSDB_TABLE_FNAME_LEN) == 0 && pInfo->readHandle.mnd == NULL) {
      pBlock = sysTableScanUserVcCols(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_STABLES, TSDB_TABLE_FNAME_LEN) == 0 && pInfo->showRewrite &&
               IS_SYS_DBNAME(dbName)) {
      pBlock = sysTableScanUserSTables(pOperator);
    } else if (strncasecmp(name, TSDB_INS_DISK_USAGE, TSDB_TABLE_FNAME_LEN) == 0) {
      pBlock = sysTableScanUsage(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_LAST_CACHE_STATS, TSDB_TABLE_FNAME_LEN) == 0) {
      pBlock = sysTableScanLastCacheStats(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_FILESETS, TSDB_TABLE_FNAME_LEN) == 0) {
      pBlock = sysTableScanUserFileSets(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_TABLE_FIXED_DISTRIBUTED, TSDB_TABLE_FNAME_LEN) == 0) {
      pBlock = sysTableScanTableFixedDist(pOperator);
    } else if (strncasecmp(name, TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING, TSDB_TABLE_FNAME_LEN) == 0) {
      pBlock = sysTableScanVirtualTableRef(pOperator);
    } else {  // load the meta from mnode of the given epset
      // Push a single equality name into the request for the mnode-side point
      // lookups (MR-3b). ins_columns sets filterTb above already.
      if (strncasecmp(name, TSDB_INS_TABLE_STABLES, TSDB_TABLE_FNAME_LEN) == 0) {
        pInfo->req.filterTb[0] = '\0';
        (void)sysCondGetEqString(&pInfo->cond, pInfo->condCols.stable_name, pInfo->req.filterTb,
                                 sizeof(pInfo->req.filterTb));
        // Do not push req.db here: the enterprise permission plugin treats a
        // non-empty req.db as a db-scope request, and 5.12.3 requires evaluating
        // that with the plugin before enabling it. The mnode-side O(1) lookup
        // still works on SHOW paths, which already carry req.db.
      } else if (strncasecmp(name, TSDB_INS_TABLE_DATABASES, TSDB_TABLE_FNAME_LEN) == 0) {
        pInfo->req.filterTb[0] = '\0';
        (void)sysCondGetEqString(&pInfo->cond, sysCondColId(&pInfo->cond, "name"), pInfo->req.filterTb,
                                 sizeof(pInfo->req.filterTb));
      } else if (strncasecmp(name, TSDB_INS_TABLE_XNODE_TASKS, TSDB_TABLE_FNAME_LEN) == 0) {
        pInfo->req.filterTb[0] = '\0';
        int32_t idCol = sysCondColId(&pInfo->cond, "id");
        if (!sysCondGetEqString(&pInfo->cond, idCol, pInfo->req.filterTb, sizeof(pInfo->req.filterTb))) {
          int64_t idVal = 0;
          if (sysCondGetEqInt64(&pInfo->cond, idCol, &idVal)) {
            (void)snprintf(pInfo->req.filterTb, sizeof(pInfo->req.filterTb), "%" PRId64, idVal);
          }
        }
      }
      pBlock = sysTableScanFromMNode(pOperator, pInfo, name, pTaskInfo);
    }

    /* record input rows before filter */
    pOperator->cost.inputRows += (pBlock == NULL) ? 0 : pBlock->info.rows;
    if (!pInfo->skipFilterTable && pInfo->pVtbRefReqs == NULL) {
      sysTableScanFillTbName(pOperator, pInfo, name, pBlock);
    }
    if (pBlock != NULL) {
      bool limitReached = applyLimitOffset(&pInfo->limitInfo, pBlock, pTaskInfo);
      if (limitReached) {
        sysScanLogStats(pInfo, name, pTaskInfo);
        setOperatorCompleted(pOperator);
      }

      if (pBlock->info.rows == 0) {
        continue;
      }
      (*ppRes) = pBlock;
    } else {
      (*ppRes) = NULL;
    }
    break;
  }

  if (pTaskInfo->code) {
    qError("%s failed since %s", __func__, tstrerror(pTaskInfo->code));
    T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
  }
  return pTaskInfo->code;
}

static void sysTableScanFillTbName(SOperatorInfo* pOperator, const SSysTableScanInfo* pInfo, const char* name,
                                   SSDataBlock* pBlock) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  if (pBlock == NULL) {
    return;
  }

  if (pInfo->tbnameSlotId != -1) {
    SColumnInfoData* pColumnInfoData = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, pInfo->tbnameSlotId);
    QUERY_CHECK_NULL(pColumnInfoData, code, lino, _end, terrno);
    char varTbName[TSDB_TABLE_FNAME_LEN - 1 + VARSTR_HEADER_SIZE] = {0};
    STR_TO_VARSTR(varTbName, name);

    code = colDataSetNItems(pColumnInfoData, 0, varTbName, pBlock->info.rows, 1, true);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  // Single-pass filter: when the condition never references tbname, filling the
  // pseudo column cannot change the result, so the builder's own doFilter pass
  // is authoritative and this second pass is skipped.
  if (pInfo->filterUsesTbname) {
    code = doFilter(pBlock, pOperator->exprSupp.pFilterInfo, NULL, NULL);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

static void sysTableScanSetRetrieveCols(SSysTableScanInfo* pInfo) {
  pInfo->req.colMaskSet = 0;
  (void)memset(pInfo->req.colMask, 0, sizeof(pInfo->req.colMask));

  int32_t numOfCols = (int32_t)taosArrayGetSize(pInfo->matchInfo.pList);
  if (numOfCols <= 0) {
    return;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    SColMatchItem* pItem = taosArrayGet(pInfo->matchInfo.pList, i);
    if (pItem == NULL || pItem->colId <= 0 || pItem->colId > TSDB_RETRIEVE_COL_MASK_BYTES * 8) {
      (void)memset(pInfo->req.colMask, 0, sizeof(pInfo->req.colMask));
      return;
    }
    int32_t bit = pItem->colId - 1;
    pInfo->req.colMask[bit / 8] |= (uint8_t)(1u << (bit % 8));
  }
  pInfo->req.colMaskSet = 1;
}

// System tables served by a dnode instead of an MNode. The same classification selects the RPC
// target and decides whether the scan keeps the plan endpoint, so keep both uses on this
// predicate.
static bool sysTableTargetsDnode(const char* name) {
  return strcasecmp(name, TSDB_INS_TABLE_DNODE_VARIABLES) == 0 ||
         strcasecmp(name, TSDB_INS_TABLE_CPU_ALLOCATION) == 0;
}

static SSDataBlock* sysTableScanFromMNode(SOperatorInfo* pOperator, SSysTableScanInfo* pInfo, const char* name,
                                          SExecTaskInfo* pTaskInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (pOperator->status == OP_EXEC_DONE) {
    return NULL;
  }

  sysTableScanSetRetrieveCols(pInfo);

  while (1) {
    int64_t startTs = taosGetTimestampUs();
    tstrncpy(pInfo->req.tb, tNameGetTableName(&pInfo->name), tListLen(pInfo->req.tb));
    tstrncpy(pInfo->req.user, pInfo->pUser, tListLen(pInfo->req.user));
    pInfo->req.txnId = pInfo->readHandle.txnId;

    int32_t contLen = tSerializeSRetrieveTableReq(NULL, 0, &pInfo->req);
    if (contLen < 0) {
      pTaskInfo->code = contLen;
      return NULL;
    }
    char*   buf1 = taosMemoryCalloc(1, contLen);
    if (!buf1) {
      return NULL;
    }
    int32_t tempRes = tSerializeSRetrieveTableReq(buf1, contLen, &pInfo->req);
    if (tempRes < 0) {
      code = tempRes;
      taosMemoryFree(buf1);
      pTaskInfo->code = code;
      return NULL;
    }

    // send the fetch remote task result reques
    SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
    if (NULL == pMsgSendInfo) {
      qError("%s prepare message %d failed", GET_TASKID(pTaskInfo), (int32_t)sizeof(SMsgSendInfo));
      pTaskInfo->code = terrno;
      taosMemoryFree(buf1);
      return NULL;
    }

    int32_t msgType = sysTableTargetsDnode(name) ? TDMT_DND_SYSTABLE_RETRIEVE : TDMT_MND_SYSTABLE_RETRIEVE;

    // Allocate a lightweight wrapper that holds only the ref ID; the callback
    // frees it via paramFreeFp = taosAutoMemoryFree after the callback returns.
    SSysTableScanCbParam* pWrapper = taosMemoryCalloc(1, sizeof(SSysTableScanCbParam));
    if (!pWrapper) {
      pTaskInfo->code = terrno;
      taosMemoryFree(buf1);
      taosMemoryFree(pMsgSendInfo);
      T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
    }
    pWrapper->sysTableScanId = pInfo->self;

    // reset rspCode from the previous iteration
    pInfo->rspCode = 0;

    pMsgSendInfo->param = pWrapper;
    pMsgSendInfo->paramFreeFp = taosAutoMemoryFree;
    pMsgSendInfo->msgInfo.pData = buf1;
    pMsgSendInfo->msgInfo.len = contLen;
    pMsgSendInfo->msgType = msgType;
    pMsgSendInfo->fp = loadSysTableCallback;
    pMsgSendInfo->requestId = pTaskInfo->id.queryId;

    code = asyncSendMsgToServer(pInfo->readHandle.pMsgCb->clientRpc, &pInfo->epSet, NULL, pMsgSendInfo);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pTaskInfo->code = code;
      T_LONG_JMP(pTaskInfo->env, code);
    }

    // Block this worker thread until the response arrives.  qSemWait notifies
    // the worker pool and waits, then re-acquires on wake-up.
    code = qSemWait((qTaskInfo_t)pTaskInfo, &pInfo->ready);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s tsem_wait failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pTaskInfo->code = code;
      T_LONG_JMP(pTaskInfo->env, code);
    }

    if (pInfo->rspCode != TSDB_CODE_SUCCESS) {
      qError("%s load meta data from mnode failed, totalRows:%" PRIu64 ", code:%s", GET_TASKID(pTaskInfo),
             pInfo->loadInfo.totalRows, tstrerror(pInfo->rspCode));
      pTaskInfo->code = pInfo->rspCode;
      return NULL;
    }

    SRetrieveMetaTableRsp* pRsp = pInfo->pRsp;
    if (pRsp == NULL || pInfo->rspLen < (int32_t)sizeof(*pRsp) || pRsp->numOfRows < 0) {
      pTaskInfo->code = TSDB_CODE_INVALID_MSG;
      taosMemoryFreeClear(pInfo->pRsp);
      T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
    }
    pInfo->req.showId = pRsp->handle;

    if (pRsp->numOfRows == 0 || pRsp->completed) {
      pOperator->status = OP_EXEC_DONE;
      qDebug("%s load meta data from mnode completed, rowsOfSource:%d, totalRows:%" PRIu64, GET_TASKID(pTaskInfo),
             pRsp->numOfRows, pInfo->loadInfo.totalRows);

      if (pRsp->numOfRows == 0) {
        taosMemoryFreeClear(pInfo->pRsp);
        return NULL;
      }
    }

    char* pStart = pRsp->data;
    code = extractDataBlockFromFetchRsp(pInfo->pRes, pRsp->data, (size_t)pInfo->rspLen - sizeof(*pRsp),
                                        pInfo->matchInfo.pList, &pStart, false);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pTaskInfo->code = code;
      taosMemoryFreeClear(pInfo->pRsp);
      T_LONG_JMP(pTaskInfo->env, code);
    }
    updateLoadRemoteInfo(&pInfo->loadInfo, pRsp->numOfRows, pRsp->compLen, startTs, pOperator);
    code = doFilter(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pTaskInfo->code = code;
      taosMemoryFreeClear(pInfo->pRsp);
      T_LONG_JMP(pTaskInfo->env, code);
    }
    taosMemoryFreeClear(pInfo->pRsp);
    if (pInfo->pRes->info.rows > 0) {
      return pInfo->pRes;
    } else if (pOperator->status == OP_EXEC_DONE) {
      return NULL;
    }
  }
}

static int32_t resetSysTableScanOperState(SOperatorInfo* pOper) {
  SSysTableScanInfo* pInfo = pOper->info;

  // A rescan must not reuse terminal values from the previous scan.
  sysTagsRefValueCacheClear(&pInfo->pRefTagValueCache);
  sysTagsRefCachesClear(&pInfo->pRefDbVgInfoCache, &pInfo->pRefTableCfgCache);
  vtbRefClearScanTableCache(&pInfo->pVtbRefTableCache);

  SSystemTableScanPhysiNode* pScanPhyNode = (SSystemTableScanPhysiNode*)pOper->pPhyNode;
  pOper->status = OP_NOT_OPENED;
  blockDataEmpty(pInfo->pRes);

  // A mid-serve vc_cols cache invalidation aborts the scan with
  // TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY and longjmps after publishing the
  // error into the task code. The redeploy resets the operator here, but the
  // stale task code would make the next qExecTaskOpt bail out at isTaskKilled
  // before the scan can re-run. Clear the recoverable error so the re-deployed
  // reader starts clean.
  if (pOper->pTaskInfo != NULL && pOper->pTaskInfo->code == TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY) {
    pOper->pTaskInfo->code = TSDB_CODE_SUCCESS;
  }

  if (pInfo->name.type == TSDB_TABLE_NAME_T) {
    const char* name = tNameGetTableName(&pInfo->name);
    if (strncasecmp(name, TSDB_INS_TABLE_TABLES, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_TAGS, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_COLS, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_VC_COLS, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING, TSDB_TABLE_FNAME_LEN) == 0 ||
        pInfo->pCur != NULL) {
      if (pInfo->pAPI != NULL && pInfo->pAPI->metaFn.closeTableMetaCursor != NULL) {
        pInfo->pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      }

      pInfo->pCur = NULL;
    }
  } else {
    qError("pInfo->name is not initialized");
  }

  initLimitInfo(pScanPhyNode->scan.node.pLimit, pScanPhyNode->scan.node.pSlimit, &pInfo->limitInfo);
  pInfo->loadInfo.totalRows = 0;
  pInfo->nEntriesSeen = 0;
  pInfo->nStbFetch = 0;
  pInfo->nRowsBuilt = 0;
  pInfo->nameListIdx = 0;
  pInfo->streamVcColsUidIdx = 0;

  if (pScanPhyNode->scan.virtualStableScan) {
    SExecTaskInfo* pTaskInfo = pOper->pTaskInfo;
    SSubplan*     pPlan = pTaskInfo->pSubplan;
    SNode*        pTagCond = pScanPhyNode->scan.pTagCond;
    SNode*        pTagIndexCond = pScanPhyNode->scan.pTagIndexCond;
    if (!pScanPhyNode->scan.tagCondOnScans && pPlan != NULL) {
      // Single-scan plans serialize tag conditions on the subplan.
      pTagCond = pPlan->pTagCond;
      pTagIndexCond = pPlan->pTagIndexCond;
    }
    tableListDestroy(pInfo->pSubTableListInfo);
    pInfo->pSubTableListInfo = NULL;
    if (sysTableScanHasStreamRootUid(&pInfo->readHandle, &pScanPhyNode->scan) &&
        pTagCond == NULL && pTagIndexCond == NULL) {
      qDebug("%s skipped child enumeration for vc_cols, uid:%" PRIu64 ", suid:%" PRIu64,
             GET_TASKID(pTaskInfo), pInfo->readHandle.uid, pScanPhyNode->scan.suid);
    } else {
      pInfo->pSubTableListInfo = tableListCreate();
      if (!pInfo->pSubTableListInfo) {
        pTaskInfo->code = terrno;
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }

      bool savedDynamicOp = pScanPhyNode->scan.node.dynamicOp;
      pScanPhyNode->scan.node.dynamicOp = false;
      int32_t code = createScanTableListInfo((SScanPhysiNode*)pScanPhyNode, NULL, false, &pInfo->readHandle,
                                             pInfo->pSubTableListInfo, pTagCond, pTagIndexCond, pTaskInfo, NULL);
      pScanPhyNode->scan.node.dynamicOp = savedDynamicOp;
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        tableListDestroy(pInfo->pSubTableListInfo);
        pInfo->pSubTableListInfo = NULL;
        return code;
      }
    }
  }

  if (pInfo->pIdx) {
    taosArrayDestroy(pInfo->pIdx->uids);
    taosMemoryFree(pInfo->pIdx);
    pInfo->pIdx = NULL;
  }

  sysStbBriefClear(pInfo);

  // The brief cache is dropped above, so the one-entry skip memo must not answer
  // from a schema it can no longer see. The cursor is reopened lazily and will
  // re-derive schemaSkipMode when it is recreated.
  pInfo->schemaSkipMode = SYS_SCHEMA_SKIP_OFF;
  pInfo->schemaSkipLastSuid = 0;
  pInfo->schemaSkipLastVerdict = -1;

  pInfo->readHandle.mnd = NULL;
  destroySysTableScanVtbRefReqs(pInfo);

  // Reset the vc_cols cache walk: the next full scan starts from block 0 and
  // re-accumulates a fresh copy; any partial accumulator is discarded.
  pInfo->vcColsServeIdx = 0;
  pInfo->vcColsServeGen = 0;
  pInfo->vcColsScanGen = 0;
  pInfo->vcColsAccumFailed = false;
  if (pInfo->pVcColsServeCache != NULL) {
    stStreamVcColsCacheUnref(pInfo->pVcColsServeCache);
    pInfo->pVcColsServeCache = NULL;
  }
  sysTableScanDiscardVcColsAccum(pInfo);

  return 0;
}

int32_t createSysTableScanOperatorInfo(void* readHandle, SSystemTableScanPhysiNode* pScanPhyNode,
                                       STableListInfo* pTableListInfo, const char* pUser, SExecTaskInfo* pTaskInfo,
                                       SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SSysTableScanInfo* pInfo = taosMemoryCalloc(1, sizeof(SSysTableScanInfo));
  SOperatorInfo*     pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    lino = __LINE__;
    goto _error;
  }
  pInfo->schemaSkipLastVerdict = -1;
  initOperatorCostInfo(pOperator);

  pOperator->pPhyNode = pScanPhyNode;
  SScanPhysiNode*     pScanNode = &pScanPhyNode->scan;
  SDataBlockDescNode* pDescNode = pScanNode->node.pOutputDataBlockDesc;
  QUERY_CHECK_CODE(code, lino, _error);

  int32_t num = 0;
  code = extractColMatchInfo(pScanNode->pScanCols, pDescNode, &num, COL_MATCH_FROM_COL_ID, &pInfo->matchInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  extractTbnameSlotId(pInfo, pScanNode);

  pInfo->pAPI = &pTaskInfo->storageAPI;

  pInfo->accountId = pScanPhyNode->accountId;
  pInfo->pUser = taosStrdup((void*)pUser);
  QUERY_CHECK_NULL(pInfo->pUser, code, lino, _error, terrno);
  pInfo->privInfo = pScanPhyNode->privInfo;
  pInfo->sysInfo = pScanPhyNode->sysInfo;
  pInfo->showRewrite = pScanPhyNode->showRewrite;
  // Restore the borrowed query charset from the serialized name; an empty name
  // (old plans or the server-default charset) leaves it NULL, which the tag
  // renderers below map to the server default tsCharsetCxt.
  code = nodesDecodeCharsetName(pScanPhyNode->charsetName, &pInfo->charsetCxt);
  QUERY_CHECK_CODE(code, lino, _error);
  code = queryDecodeTxnStbSchemas(pScanPhyNode->pTxnStbSchemas, pScanPhyNode->txnStbSchemasLen, &pInfo->pTxnStb);
  QUERY_CHECK_CODE(code, lino, _error);
  pInfo->req.xnodeDsnOutputMode = pScanPhyNode->xnodeDsnOutputMode;
  if (pInfo->showRewrite) {
    (void)extractXnodeRetrieveFilterFromCondition(pScanPhyNode, pScanNode->node.pConditions,
                                                  &pInfo->req.xnodeRetrieveFilterType,
                                                  &pInfo->req.xnodeRetrieveFilterValue);
  }
  pInfo->pRes = createDataBlockFromDescNode(pDescNode);
  QUERY_CHECK_NULL(pInfo->pRes, code, lino, _error, terrno);

  pInfo->pCondition = pScanNode->node.pConditions;

  tNameAssign(&pInfo->name, &pScanNode->tableName);
  const char* name = tNameGetTableName(&pInfo->name);
  if (pInfo->showRewrite == false) {
    code = filterInitFromNode(pScanNode->node.pConditions, &pOperator->exprSupp.pFilterInfo, 0,
                              pTaskInfo->pStreamRuntimeInfo);
  } else {
    if (strncasecmp(name, TSDB_INS_DISK_USAGE, TSDB_TABLE_FNAME_LEN) == 0) {
      pInfo->skipFilterTable = true;
      code = filterInitFromNode(NULL, &pOperator->exprSupp.pFilterInfo, 0, pTaskInfo->pStreamRuntimeInfo);
    } else {
      code = filterInitFromNode(pScanNode->node.pConditions, &pOperator->exprSupp.pFilterInfo, 0,
                                pTaskInfo->pStreamRuntimeInfo);
    }
  }
  QUERY_CHECK_CODE(code, lino, _error);
  filterSetExecContext(pOperator->exprSupp.pFilterInfo, pTaskInfo, isTaskKilled);

  const SSysTableMeta* pSysMeta = findSysTableMeta(name);
  bool                 scalarMode = filterIsScalarMode(pOperator->exprSupp.pFilterInfo);
  // skipFilterTable: the block filter is intentionally not applied (e.g. SHOW disk_usage), so
  // prefiltering on the same condition could drop rows nothing else would drop.
  pInfo->condDisabled = (pSysMeta == NULL) || scalarMode || pOperator->exprSupp.pFilterInfo == NULL ||
                        pInfo->skipFilterTable;
  if (!pInfo->condDisabled) {
    code = sysCondExtract(pInfo->pCondition, pSysMeta, false, &pInfo->cond);
    QUERY_CHECK_CODE(code, lino, _error);
  } else {
    memset(&pInfo->cond, 0, sizeof(pInfo->cond));
    pInfo->cond.pMeta = pSysMeta;  // schema-only: lets the pruning invariant resolve columns
  }
  sysCondResolveCols(&pInfo->cond, &pInfo->condCols);

  pInfo->filterUsesTbname = false;
  if (pInfo->tbnameSlotId != -1 && pInfo->pCondition != NULL) {
    SSysTbnameSlotCtx ctx = {.slot = pInfo->tbnameSlotId, .found = false};
    nodesWalkExpr(pInfo->pCondition, sysCondUsesTbnameSlot, &ctx);
    pInfo->filterUsesTbname = ctx.found;
  }

  pInfo->colPruningDisabled = false;
  if (pInfo->pCondition != NULL) {
    SNodeList* pCondCols = NULL;
    if (nodesCollectColumnsFromNode(pInfo->pCondition, NULL, COLLECT_COL_TYPE_ALL, &pCondCols) ==
        TSDB_CODE_SUCCESS) {
      SNode* pColNode = NULL;
      FOREACH(pColNode, pCondCols) {
        SColumnNode* pCol = (SColumnNode*)pColNode;
        const char*  name = pCol->colName[0] != '\0' ? pCol->colName : pCol->node.userAlias;
        int32_t      colId = sysCondColId(&pInfo->cond, name);
        if (colId <= 0) continue;  // not a system table column; nothing to prune for it
        bool found = false;
        for (int32_t i = 0; i < taosArrayGetSize(pInfo->matchInfo.pList); ++i) {
          SColMatchItem* pItem = taosArrayGet(pInfo->matchInfo.pList, i);
          if (pItem->colId == colId) {
            found = true;
            break;
          }
        }
        if (!found) {
          pInfo->colPruningDisabled = true;
          qInfo("%s column pruning disabled: condition column %s missing from matchInfo %s", __func__, name,
                GET_TASKID(pTaskInfo));
          break;
        }
      }
      nodesDestroyList(pCondCols);
    }
  }

  initLimitInfo(pScanPhyNode->scan.node.pLimit, pScanPhyNode->scan.node.pSlimit, &pInfo->limitInfo);
  // Keep the logical batch size large enough for wide local column scans.
  // Stream executors, however, keep one sys-table scan operator per execution slot for a long
  // time (thousands of them across a node), and their vc_cols results are served from the shared
  // stream cache in stream-sized batches. A 32768-row buffer per operator is mostly preallocation,
  // so stream tasks use the stream batch size instead.
  int32_t resultRows = pTaskInfo->pStreamRuntimeInfo != NULL ? STREAM_RETURN_ROWS_NUM : 32768;
  initResultSizeInfo(&pOperator->resultInfo, resultRows);
  bool localScan = strncasecmp(name, TSDB_INS_TABLE_TABLES, TSDB_TABLE_FNAME_LEN) == 0 ||
                   strncasecmp(name, TSDB_INS_TABLE_TAGS, TSDB_TABLE_FNAME_LEN) == 0 ||
                   (strncasecmp(name, TSDB_INS_TABLE_COLS, TSDB_TABLE_FNAME_LEN) == 0 &&
                    ((SReadHandle*)readHandle)->mnd == NULL) ||
                   (strncasecmp(name, TSDB_INS_TABLE_VC_COLS, TSDB_TABLE_FNAME_LEN) == 0 &&
                    ((SReadHandle*)readHandle)->mnd == NULL && ((SReadHandle*)readHandle)->streamRtInfo == NULL) ||
                   strncasecmp(name, TSDB_INS_DISK_USAGE, TSDB_TABLE_FNAME_LEN) == 0 ||
                   strncasecmp(name, TSDB_INS_TABLE_LAST_CACHE_STATS, TSDB_TABLE_FNAME_LEN) == 0 ||
                   strncasecmp(name, TSDB_INS_TABLE_FILESETS, TSDB_TABLE_FNAME_LEN) == 0 ||
                   strncasecmp(name, TSDB_INS_TABLE_TABLE_FIXED_DISTRIBUTED, TSDB_TABLE_FNAME_LEN) == 0 ||
                   strncasecmp(name, TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING, TSDB_TABLE_FNAME_LEN) == 0;
  const SReadHandle* reader = readHandle;
  pInfo->lazyVcColsBuffers = pTaskInfo->execModel == OPTR_EXEC_MODEL_STREAM && reader->streamRtInfo != NULL &&
                            reader->vnode != NULL && reader->mnd == NULL &&
                            strncasecmp(name, TSDB_INS_TABLE_VC_COLS, TSDB_TABLE_FNAME_LEN) == 0;
  if (localScan) {
    code = blockDataEnsureCapacity(pInfo->pRes, pOperator->resultInfo.capacity);
    QUERY_CHECK_CODE(code, lino, _error);
  }

  if (strncasecmp(name, TSDB_INS_TABLE_TABLES, TSDB_TABLE_FNAME_LEN) == 0 ||
      strncasecmp(name, TSDB_INS_TABLE_TAGS, TSDB_TABLE_FNAME_LEN) == 0 ||
      strncasecmp(name, TSDB_INS_TABLE_FILESETS, TSDB_TABLE_FNAME_LEN) == 0 ||
      strncasecmp(name, TSDB_INS_TABLE_TABLE_FIXED_DISTRIBUTED, TSDB_TABLE_FNAME_LEN) == 0) {
    pInfo->readHandle = *(SReadHandle*)readHandle;
    pInfo->epSet = pScanPhyNode->mgmtEpSet;
  } else {
    if (tsem_init(&pInfo->ready, 0, 0) != TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_FAILED;
      goto _error;
    }
    pInfo->epSet = pScanPhyNode->mgmtEpSet;
    pInfo->readHandle = *(SReadHandle*)readHandle;

    // Register pInfo in the per-file ref pool so that loadSysTableCallback can
    // safely acquire/release it even after the operator has been destroyed.
    (void)taosThreadOnce(&sysTableScanRefPoolOnce, initSysTableScanRefPool);
    int64_t refId = taosAddRef(sysTableScanRefPool, pInfo);
    if (refId < 0) {
      qError("%s failed to add ref for sysTableScan since %s", GET_TASKID(pTaskInfo), tstrerror(terrno));
      code = terrno;
      goto _error;
    }
    pInfo->self = refId;
  }

  // The plan endpoint is a client-side snapshot. In a single-node deployment reached through a
  // public/NAT entry it holds the client's entry address, which the server cannot reach from
  // itself, so the MNode RPCs below use this node's current MNode endpoints instead. Dnode-bound
  // system tables (TDMT_DND_SYSTABLE_RETRIEVE) keep the endpoint the planner selected for them.
  if (!sysTableTargetsDnode(name)) {
    execPreferCurrentMnodeEpset(&pInfo->epSet);
  }

  pInfo->pSubTableListInfo = pTableListInfo;

  setOperatorInfo(pOperator, "SysTableScanOperator", QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN, false, OP_NOT_OPENED,
                  pInfo, pTaskInfo);
  if (pScanNode->node.dynamicOp) {
    pOperator->dynamicTask = true;
  }
  pOperator->exprSupp.numOfExprs = taosArrayGetSize(pInfo->pRes->pDataBlock);
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, doSysTableScanNext, NULL, destroySysScanOperator,
                                         optrDefaultBufFn, NULL, optrDefaultGetNextExtFn, NULL);
  setOperatorResetStateFn(pOperator, resetSysTableScanOperState);

  // The system table scan refills pRes in place, so a handed-off block needs a replacement.
  optrRegisterResField(pOperator, &pInfo->pRes);

  *pOptrInfo = pOperator;
  return code;

_error:
  if (pInfo != NULL) {
    destroySysScanOperator(pInfo);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  pTaskInfo->code = code;
  return code;
}

void extractTbnameSlotId(SSysTableScanInfo* pInfo, const SScanPhysiNode* pScanNode) {
  pInfo->tbnameSlotId = -1;
  if (pScanNode->pScanPseudoCols != NULL) {
    SNode* pNode = NULL;
    FOREACH(pNode, pScanNode->pScanPseudoCols) {
      STargetNode* pTargetNode = NULL;
      if (nodeType(pNode) == QUERY_NODE_TARGET) {
        pTargetNode = (STargetNode*)pNode;
        SNode* expr = pTargetNode->pExpr;
        if (nodeType(expr) == QUERY_NODE_FUNCTION) {
          SFunctionNode* pFuncNode = (SFunctionNode*)expr;
          if (pFuncNode->funcType == FUNCTION_TYPE_TBNAME) {
            pInfo->tbnameSlotId = pTargetNode->slotId;
          }
        }
      }
    }
  }
}

// doDestroySysTableScanInfo: actual teardown for SSysTableScanInfo.
// For operators that use the ref pool (MNode path, self > 0), this function
// is the pool destructor invoked automatically when the last ref is dropped
// via taosRemoveRef / taosReleaseRef  -  do NOT call it directly on those.
// For local-scan operators (self == 0), destroySysScanOperator calls it
// directly since there is no ref pool involved.
static void doDestroySysTableScanInfo(void* param) {
  SSysTableScanInfo* pInfo = (SSysTableScanInfo*)param;
  int32_t            code = tsem_destroy(&pInfo->ready);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  }
  blockDataDestroy(pInfo->pRes);

  if (pInfo->name.type == TSDB_TABLE_NAME_T) {
    const char* name = tNameGetTableName(&pInfo->name);
    if (strncasecmp(name, TSDB_INS_TABLE_TABLES, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_TAGS, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_COLS, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_VC_COLS, TSDB_TABLE_FNAME_LEN) == 0 ||
        strncasecmp(name, TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING, TSDB_TABLE_FNAME_LEN) == 0 ||
        pInfo->pCur != NULL) {
      if (pInfo->pAPI != NULL && pInfo->pAPI->metaFn.closeTableMetaCursor != NULL) {
        pInfo->pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
      }

      pInfo->pCur = NULL;
    }
  } else {
    qError("pInfo->name is not initialized");
  }

  if (pInfo->pIdx) {
    taosArrayDestroy(pInfo->pIdx->uids);
    taosMemoryFree(pInfo->pIdx);
    pInfo->pIdx = NULL;
  }

  queryDestroyTxnStbSchemas(pInfo->pTxnStb);
  pInfo->pTxnStb = NULL;
  taosMemoryFreeClear(pInfo->pTxnColRefBuf);
  pInfo->txnColRefCap = 0;
  sysTagsRefCachesClear(&pInfo->pRefDbVgInfoCache, &pInfo->pRefTableCfgCache);
  sysTagsRefValueCacheClear(&pInfo->pRefTagValueCache);
  vtbRefClearScanTableCache(&pInfo->pVtbRefTableCache);
  destroySysTableScanVtbRefReqs(pInfo);
  tableListDestroy(pInfo->pSubTableListInfo);

  if (pInfo->pVcColsServeCache != NULL) {
    stStreamVcColsCacheUnref(pInfo->pVcColsServeCache);
    pInfo->pVcColsServeCache = NULL;
  }
  sysTableScanDiscardVcColsAccum(pInfo);

  sysCondDestroy(&pInfo->cond);
  sysStbBriefClear(pInfo);
  blockDataDestroy(pInfo->pScratchBlock);
  pInfo->pScratchBlock = NULL;
  taosArrayDestroy(pInfo->matchInfo.pList);
  taosMemoryFreeClear(pInfo->pUser);

  taosMemoryFreeClear(param);
}

// destroySysScanOperator: operator destroy callback.  For operators that use
// the ref pool (MNode path), we just remove our reference  -  actual cleanup
// happens inside doDestroySysTableScanInfo when all refs are released.  For
// local-scan operators (no ref pool entry), do the teardown inline.
static void destroySysScanOperator(void* param) {
  SSysTableScanInfo* pInfo = (SSysTableScanInfo*)param;
  if (pInfo->self > 0) {
    // MNode path: remove the operator's own ref; the pool calls
    // doDestroySysTableScanInfo when all refs (operator + any in-flight
    // callbacks) are dropped.
    int32_t refCode = taosRemoveRef(sysTableScanRefPool, pInfo->self);
    if (refCode != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(refCode));
    }
  } else {
    // Local scan path: no ref pool  -  destroy directly.
    doDestroySysTableScanInfo(pInfo);
  }
}

static int32_t loadSysTableCallback(void* param, SDataBuf* pMsg, int32_t code) {
  SSysTableScanCbParam* pWrapper = (SSysTableScanCbParam*)param;

  // Acquire the SSysTableScanInfo from the ref pool.  If it returns NULL the
  // operator has already been destroyed  -  discard the response safely.
  SSysTableScanInfo* pInfo = (SSysTableScanInfo*)taosAcquireRef(sysTableScanRefPool, pWrapper->sysTableScanId);
  if (pInfo == NULL) {
    // Operator is gone; free the response payload and bail out.
    taosMemoryFree(pMsg->pData);
    taosMemoryFree(pMsg->pEpSet);
    return TSDB_CODE_SUCCESS;
  }

  if (TSDB_CODE_SUCCESS == code) {
    if (pMsg->pData == NULL || pMsg->len < (int32_t)sizeof(SRetrieveMetaTableRsp)) {
      pInfo->rspCode = TSDB_CODE_INVALID_MSG;
      taosMemoryFree(pMsg->pData);
      goto _free_ep_set;
    }
    pInfo->pRsp = pMsg->pData;
    pInfo->rspLen = pMsg->len;

    SRetrieveMetaTableRsp* pRsp = pInfo->pRsp;
    pRsp->numOfRows = htonl(pRsp->numOfRows);
    pRsp->useconds = htobe64(pRsp->useconds);
    pRsp->handle = htobe64(pRsp->handle);
    pRsp->compLen = htonl(pRsp->compLen);
  } else {
    int32_t cvtCode = rpcCvtErrCode(code);
    if (cvtCode != code) {
      qError("load systable rsp received, error:%s, cvted error:%s", tstrerror(code), tstrerror(cvtCode));
    } else {
      qError("load systable rsp received, error:%s", tstrerror(code));
    }
    pInfo->rspCode = cvtCode;
    taosMemoryFree(pMsg->pData);
  }
_free_ep_set:
  taosMemoryFree(pMsg->pEpSet);
  // Release our acquired ref BEFORE posting the semaphore.
  // If we post first, the waiter can race ahead: task completes  ->  taosRemoveRef
  // drops the count to 1, then doDestroyTask frees the task memory pool (which
  // owns pInfo).  Our subsequent taosReleaseRef would then drop the count to 0
  // and call doDestroySysTableScanInfo on already-freed memory.
  // By releasing first (count 2 -> 1, destructor not triggered), pInfo remains
  // valid for the tsem_post call below, and doDestroySysTableScanInfo is
  // called only later, inside destroySysScanOperator, when pInfo is still live.
  int32_t refCode = taosReleaseRef(sysTableScanRefPool, pWrapper->sysTableScanId);
  if (refCode != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(refCode));
  }

  int32_t res = tsem_post(&pInfo->ready);
  if (res != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(res));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t sysChkFilter__Comm(SNode* pNode) {
  // impl
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  EOperatorType  opType = pOper->opType;
  if (opType != OP_TYPE_EQUAL && opType != OP_TYPE_LOWER_EQUAL && opType != OP_TYPE_LOWER_THAN &&
      opType != OP_TYPE_GREATER_EQUAL && opType != OP_TYPE_GREATER_THAN) {
    return -1;
  }
  return 0;
}

static int32_t sysChkFilter__DBName(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;

  if (pOper->opType != OP_TYPE_EQUAL && pOper->opType != OP_TYPE_NOT_EQUAL) {
    return -1;
  }

  SValueNode* pVal = (SValueNode*)pOper->pRight;
  if (!IS_STR_DATA_TYPE(pVal->node.resType.type)) {
    return -1;
  }

  return 0;
}
static int32_t sysChkFilter__VgroupId(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  if (!IS_INTEGER_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}
static int32_t sysChkFilter__TableName(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  if (OP_TYPE_IN == pOper->opType) {
    // every list element must be a string literal for the meta name lookup
    if (QUERY_NODE_NODE_LIST != nodeType(pOper->pRight)) {
      return -1;
    }
    SNode* pItem = NULL;
    FOREACH(pItem, ((SNodeListNode*)pOper->pRight)->pNodeList) {
      if (QUERY_NODE_VALUE != nodeType(pItem)) {
        return -1;
      }
      SValueNode* pVal = (SValueNode*)pItem;
      if (pVal->isNull || !IS_STR_DATA_TYPE(pVal->node.resType.type)) {
        return -1;
      }
      if (TSDB_DATA_TYPE_VARCHAR == pVal->node.resType.type && NULL == pVal->datum.p) {
        return -1;
      }
    }
    return 0;
  }

  SValueNode* pVal = (SValueNode*)pOper->pRight;
  if (!IS_STR_DATA_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}
static int32_t sysChkFilter__CreateTime(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;

  if (!IS_TIMESTAMP_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}

static int32_t sysChkFilter__Ncolumn(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;

  if (!IS_INTEGER_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}
static int32_t sysChkFilter__Ttl(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;

  if (!IS_INTEGER_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}
static int32_t sysChkFilter__STableName(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  if (!IS_STR_DATA_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}
static int32_t sysChkFilter__Uid(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  if (!IS_INTEGER_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}
static int32_t sysChkFilter__Type(SNode* pNode) {
  SOperatorNode* pOper = (SOperatorNode*)pNode;
  SValueNode*    pVal = (SValueNode*)pOper->pRight;
  if (!IS_INTEGER_TYPE(pVal->node.resType.type)) {
    return -1;
  }
  return sysChkFilter__Comm(pNode);
}
// `table_name IN ('a', 'b', ...)` is also resolvable through the meta name
// index; every other IN condition falls back to the full scan
static bool optSysIsTableNameInCond(SNode* pCond) {
  if (QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return false;
  }
  SOperatorNode* pOper = (SOperatorNode*)pCond;
  if (OP_TYPE_IN != pOper->opType) {
    return false;
  }
  if (QUERY_NODE_COLUMN != nodeType(pOper->pLeft) || QUERY_NODE_NODE_LIST != nodeType(pOper->pRight)) {
    return false;
  }
  return 0 == strcmp(((SColumnNode*)pOper->pLeft)->colName, "table_name");
}

static int32_t optSysTabFilteImpl(void* arg, SNode* cond, SArray* result) {
  if (optSysCheckOper(cond) != 0 && !optSysIsTableNameInCond(cond)) return -1;

  SOperatorNode* pNode = (SOperatorNode*)cond;

  int8_t i = 0;
  for (; i < SYSTAB_FILTER_DICT_SIZE; i++) {
    if (strcmp(filterDict[i].name, ((SColumnNode*)(pNode->pLeft))->colName) == 0) {
      break;
    }
  }
  if (i >= SYSTAB_FILTER_DICT_SIZE) return -1;

  if (filterDict[i].chkFunc(cond) != 0) return -1;

  return filterDict[i].fltFunc(arg, cond, result);
}

static int32_t optSysCheckOper(SNode* pOpear) {
  if (nodeType(pOpear) != QUERY_NODE_OPERATOR) return -1;

  SOperatorNode* pOper = (SOperatorNode*)pOpear;
  if (pOper->opType < OP_TYPE_GREATER_THAN || pOper->opType > OP_TYPE_NOT_EQUAL) {
    return -1;
  }

  if (nodeType(pOper->pLeft) != QUERY_NODE_COLUMN || nodeType(pOper->pRight) != QUERY_NODE_VALUE) {
    return -1;
  }
  return 0;
}

static FORCE_INLINE int optSysBinarySearch(SArray* arr, int s, int e, uint64_t k) {
  uint64_t v;
  int32_t  m;
  while (s <= e) {
    m = s + (e - s) / 2;
    v = *(uint64_t*)taosArrayGet(arr, m);
    if (v >= k) {
      e = m - 1;
    } else {
      s = m + 1;
    }
  }
  return s;
}

int32_t optSysIntersection(SArray* in, SArray* out) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  MergeIndex* mi = NULL;
  int32_t     sz = (int32_t)taosArrayGetSize(in);
  if (sz <= 0) {
    goto _end;
  }
  mi = taosMemoryCalloc(sz, sizeof(MergeIndex));
  QUERY_CHECK_NULL(mi, code, lino, _end, terrno);
  for (int i = 0; i < sz; i++) {
    SArray* t = taosArrayGetP(in, i);
    mi[i].len = (int32_t)taosArrayGetSize(t);
    mi[i].idx = 0;
  }

  SArray* base = taosArrayGetP(in, 0);
  for (int i = 0; i < taosArrayGetSize(base); i++) {
    uint64_t tgt = *(uint64_t*)taosArrayGet(base, i);
    bool     has = true;
    for (int j = 1; j < taosArrayGetSize(in); j++) {
      SArray* oth = taosArrayGetP(in, j);
      int     mid = optSysBinarySearch(oth, mi[j].idx, mi[j].len - 1, tgt);
      if (mid >= 0 && mid < mi[j].len) {
        uint64_t val = *(uint64_t*)taosArrayGet(oth, mid);
        has = (val == tgt ? true : false);
        mi[j].idx = mid;
      } else {
        has = false;
      }
    }
    if (has == true) {
      void* tmp = taosArrayPush(out, &tgt);
      if (!tmp) {
        code = terrno;
        goto _end;
      }
    }
  }

_end:
  taosMemoryFreeClear(mi);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int tableUidCompare(const void* a, const void* b) {
  int64_t u1 = *(int64_t*)a;
  int64_t u2 = *(int64_t*)b;
  if (u1 == u2) {
    return 0;
  }
  return u1 < u2 ? -1 : 1;
}

static int32_t optSysMergeRslt(SArray* mRslt, SArray* rslt) {
  // TODO, find comm mem from mRslt
  for (int i = 0; i < taosArrayGetSize(mRslt); i++) {
    SArray* arslt = taosArrayGetP(mRslt, i);
    taosArraySort(arslt, tableUidCompare);
  }
  return optSysIntersection(mRslt, rslt);
}

static int32_t optSysSpecialColumn(SNode* cond) {
  SOperatorNode* pOper = (SOperatorNode*)cond;
  SColumnNode*   pCol = (SColumnNode*)pOper->pLeft;
  for (int i = 0; i < sizeof(SYSTABLE_SPECIAL_COL) / sizeof(SYSTABLE_SPECIAL_COL[0]); i++) {
    if (0 == strcmp(pCol->colName, SYSTABLE_SPECIAL_COL[i])) {
      return 1;
    }
  }
  return 0;
}

static int32_t optSysTabFilte(void* arg, SNode* cond, SArray* result) {
  int ret = TSDB_CODE_FAILED;
  if (nodeType(cond) == QUERY_NODE_OPERATOR) {
    ret = optSysTabFilteImpl(arg, cond, result);
    if (ret == 0) {
      // db_name/vgroup_id only tell whether this vnode can match at all and
      // produce no uids; any other column that passed yields an authoritative
      // uid list (possibly empty)
      if (optSysSpecialColumn(cond)) {
        return -1;
      }
      return 0;
    }
    return ret;
  }

  if (nodeType(cond) != QUERY_NODE_LOGIC_CONDITION || ((SLogicConditionNode*)cond)->condType != LOGIC_COND_TYPE_AND) {
    return ret;
  }

  SLogicConditionNode* pNode = (SLogicConditionNode*)cond;
  SNodeList*           pList = (SNodeList*)pNode->pParameterList;

  int32_t len = LIST_LENGTH(pList);

  bool    hasRslt = true;
  bool    hasUidIdx = false;
  SArray* mRslt = taosArrayInit(len, POINTER_BYTES);
  if (!mRslt) {
    return terrno;
  }

  SListCell* cell = pList->pHead;
  for (int i = 0; i < len; i++) {
    if (cell == NULL) break;

    SArray* aRslt = taosArrayInit(16, sizeof(int64_t));
    if (!aRslt) {
      ret = terrno;
      goto _cleanup;
    }

    ret = optSysTabFilteImpl(arg, cell->pNode, aRslt);
    if (ret == 0) {
      if (optSysSpecialColumn(cell->pNode) == 0) {
        // the condition produced an authoritative uid list
        hasUidIdx = true;
        void* tmp = taosArrayPush(mRslt, &aRslt);
        if (!tmp) {
          ret = terrno;
          taosArrayDestroy(aRslt);
          goto _cleanup;
        }
      } else {
        // db_name/vgroup not result
        taosArrayDestroy(aRslt);
      }
    } else if (ret == -2) {
      // current vg
      hasRslt = false;
      taosArrayDestroy(aRslt);
      break;
    } else if (ret != -1) {
      taosArrayDestroy(aRslt);
      goto _cleanup;
    } else {
      taosArrayDestroy(aRslt);
    }
    cell = cell->pNext;
  }
  if (hasRslt && hasUidIdx) {
    int32_t code = optSysMergeRslt(mRslt, result);
    if (code != TSDB_CODE_SUCCESS) {
      ret = code;
      goto _cleanup;
    }
  }

_cleanup:
  for (int i = 0; i < taosArrayGetSize(mRslt); i++) {
    SArray* aRslt = taosArrayGetP(mRslt, i);
    taosArrayDestroy(aRslt);
  }
  taosArrayDestroy(mRslt);
  if (ret != 0 && ret != -1 && ret != -2) {
    return ret;
  }
  if (hasRslt == false) {
    return -2;
  }
  // the merged uid list is usable only when at least one uid-producing
  // condition matched; a lone db_name/vgroup_id match still requires the full
  // scan of this vnode
  if (hasUidIdx) {
    return 0;
  }
  return -1;
}

static int32_t doGetTableRowSize(SReadHandle* pHandle, uint64_t uid, int32_t* rowLen, const char* idstr) {
  *rowLen = 0;

  SMetaReader mr = {0};
  pHandle->api.metaReaderFn.initReader(&mr, pHandle->vnode, META_READER_LOCK, &pHandle->api.metaFn, pHandle->txnId);
  int32_t code = pHandle->api.metaReaderFn.getTableEntryByUid(&mr, uid);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to get table meta, uid:0x%" PRIx64 ", code:%s, %s", uid, tstrerror(terrno), idstr);
    pHandle->api.metaReaderFn.clearReader(&mr);
    return terrno;
  }

  if (mr.me.type == TSDB_SUPER_TABLE) {
    int32_t numOfCols = sysTableVisibleNumOfCols(&mr.me.stbEntry.schemaRow);
    for (int32_t i = 0; i < numOfCols; ++i) {
      (*rowLen) += mr.me.stbEntry.schemaRow.pSchema[i].bytes;
    }
  } else if (mr.me.type == TSDB_CHILD_TABLE) {
    uint64_t suid = mr.me.ctbEntry.suid;
    tDecoderClear(&mr.coder);
    code = pHandle->api.metaReaderFn.getTableEntryByUid(&mr, suid);
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to get table meta, uid:0x%" PRIx64 ", code:%s, %s", suid, tstrerror(terrno), idstr);
      pHandle->api.metaReaderFn.clearReader(&mr);
      return terrno;
    }

    int32_t numOfCols = sysTableVisibleNumOfCols(&mr.me.stbEntry.schemaRow);

    for (int32_t i = 0; i < numOfCols; ++i) {
      (*rowLen) += mr.me.stbEntry.schemaRow.pSchema[i].bytes;
    }
  } else if (mr.me.type == TSDB_NORMAL_TABLE) {
    int32_t numOfCols = sysTableVisibleNumOfCols(&mr.me.ntbEntry.schemaRow);
    for (int32_t i = 0; i < numOfCols; ++i) {
      (*rowLen) += mr.me.ntbEntry.schemaRow.pSchema[i].bytes;
    }
  }

  pHandle->api.metaReaderFn.clearReader(&mr);
  return TSDB_CODE_SUCCESS;
}

static int32_t doBlockInfoScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (pOperator->status == OP_EXEC_DONE) {
    (*ppRes) = NULL;
    return code;
  }

  SBlockDistInfo* pBlockScanInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*    pAPI = &pTaskInfo->storageAPI;

  STableBlockDistInfo blockDistInfo = {.minRows = INT_MAX, .maxRows = INT_MIN};
  code = doGetTableRowSize(&pBlockScanInfo->readHandle, pBlockScanInfo->uid, (int32_t*)&blockDistInfo.rowSize,
                           GET_TASKID(pTaskInfo));
  QUERY_CHECK_CODE(code, lino, _end);

  code = pAPI->tsdReader.tsdReaderGetDataBlockDistInfo(pBlockScanInfo->pHandle, &blockDistInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  code = (int32_t)pAPI->tsdReader.tsdReaderGetNumOfInMemRows(pBlockScanInfo->pHandle, &blockDistInfo.numOfInmemRows);
  QUERY_CHECK_CODE(code, lino, _end);

  SSDataBlock* pBlock = pBlockScanInfo->pResBlock;

  int32_t          slotId = pOperator->exprSupp.pExprInfo->base.resSchema.slotId;
  SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, slotId);
  QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);

  int32_t len = tSerializeBlockDistInfo(NULL, 0, &blockDistInfo);
  char*   p = taosMemoryCalloc(1, len + VARSTR_HEADER_SIZE);
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);

  int32_t tempRes = tSerializeBlockDistInfo(varDataVal(p), len, &blockDistInfo);
  if (tempRes < 0) {
    code = terrno;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  varDataSetLen(p, len);

  code = colDataSetVal(pColInfo, 0, p, false);
  QUERY_CHECK_CODE(code, lino, _end);

  taosMemoryFree(p);

  // make the valgrind happy that all memory buffer has been initialized already.
  if (slotId != 0) {
    SColumnInfoData* p1 = taosArrayGet(pBlock->pDataBlock, 0);
    QUERY_CHECK_NULL(p1, code, lino, _end, terrno);
    int64_t v = 0;
    colDataSetInt64(p1, 0, &v);
  }

  pBlock->info.rows = 1;
  pOperator->status = OP_EXEC_DONE;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  (*ppRes) = pBlock;
  return code;
}

static void destroyBlockDistScanOperatorInfo(void* param) {
  SBlockDistInfo* pDistInfo = (SBlockDistInfo*)param;
  blockDataDestroy(pDistInfo->pResBlock);
  if (pDistInfo->readHandle.api.tsdReader.tsdReaderClose != NULL) {
    pDistInfo->readHandle.api.tsdReader.tsdReaderClose(pDistInfo->pHandle);
  }
  tableListDestroy(pDistInfo->pTableListInfo);
  taosMemoryFreeClear(param);
}

static int32_t initTableblockDistQueryCond(uint64_t uid, SQueryTableDataCond* pCond) {
  memset(pCond, 0, sizeof(SQueryTableDataCond));

  pCond->order = TSDB_ORDER_ASC;
  pCond->numOfCols = 1;
  pCond->colList = taosMemoryCalloc(1, sizeof(SColumnInfo));
  pCond->pSlotList = taosMemoryMalloc(sizeof(int32_t));
  if (pCond->colList == NULL || pCond->pSlotList == NULL) {
    taosMemoryFree(pCond->colList);
    taosMemoryFree(pCond->pSlotList);
    return terrno;
  }

  pCond->colList->colId = 1;
  pCond->colList->type = TSDB_DATA_TYPE_TIMESTAMP;
  pCond->colList->bytes = sizeof(TSKEY);
  pCond->colList->pk = 0;

  pCond->pSlotList[0] = 0;

  pCond->twindows = (STimeWindow){.skey = INT64_MIN, .ekey = INT64_MAX};
  pCond->suid = uid;
  pCond->type = TIMEWINDOW_RANGE_CONTAINED;
  pCond->startVersion = -1;
  pCond->endVersion = -1;

  return TSDB_CODE_SUCCESS;
}

int32_t createDataBlockInfoScanOperator(SReadHandle* readHandle, SBlockDistScanPhysiNode* pBlockScanNode,
                                        STableListInfo* pTableListInfo, SExecTaskInfo* pTaskInfo,
                                        SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t         code = 0;
  int32_t         lino = 0;
  SBlockDistInfo* pInfo = taosMemoryCalloc(1, sizeof(SBlockDistInfo));
  SOperatorInfo*  pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    pTaskInfo->code = code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);

  pInfo->pResBlock = createDataBlockFromDescNode(pBlockScanNode->node.pOutputDataBlockDesc);
  QUERY_CHECK_NULL(pInfo->pResBlock, code, lino, _error, terrno);
  code = blockDataEnsureCapacity(pInfo->pResBlock, 1);
  QUERY_CHECK_CODE(code, lino, _error);

  {
    SQueryTableDataCond cond = {0};
    code = initTableblockDistQueryCond(pBlockScanNode->suid, &cond);
    QUERY_CHECK_CODE(code, lino, _error);

    pInfo->pTableListInfo = pTableListInfo;
    int32_t num = 0;
    code = tableListGetSize(pTableListInfo, &num);
    QUERY_CHECK_CODE(code, lino, _error);

    void* pList = tableListGetInfo(pTableListInfo, 0);

    code = readHandle->api.tsdReader.tsdReaderOpen(readHandle->vnode, &cond, pList, num, pInfo->pResBlock,
                                                   (void**)&pInfo->pHandle, pTaskInfo->id.str, NULL);
    cleanupQueryTableDataCond(&cond);
    QUERY_CHECK_CODE(code, lino, _error);
  }

  pInfo->readHandle = *readHandle;
  pInfo->uid = (pBlockScanNode->suid != 0) ? pBlockScanNode->suid : pBlockScanNode->uid;

  int32_t    numOfCols = 0;
  SExprInfo* pExprInfo = NULL;
  code = createExprInfo(pBlockScanNode->pScanPseudoCols, NULL, &pExprInfo, &numOfCols);
  QUERY_CHECK_CODE(code, lino, _error);

  code = initExprSupp(&pOperator->exprSupp, pExprInfo, numOfCols, &pTaskInfo->storageAPI.functionStore);
  QUERY_CHECK_CODE(code, lino, _error);

  setOperatorInfo(pOperator, "DataBlockDistScanOperator", QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN, false,
                  OP_NOT_OPENED, pInfo, pTaskInfo);
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, doBlockInfoScanNext, NULL, destroyBlockDistScanOperatorInfo,
                                         optrDefaultBufFn, NULL, optrDefaultGetNextExtFn, NULL);
  // This operator produces exactly one block and then completes, so after a handoff the field is
  // simply cleared: destroying it at teardown would free memory the consumer owns.
  optrRegisterDetachField(pOperator, &pInfo->pResBlock);
  *pOptrInfo = pOperator;
  return code;

_error:
  if (pInfo) {
    pInfo->pTableListInfo = NULL;
    destroyBlockDistScanOperatorInfo(pInfo);
  }
  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  return code;
}

static int32_t buildTableListInfo(SOperatorInfo* pOperator, STableId* id, STableListInfo** ppTableListInfo) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            line = 0;
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  SReadHandle*       pReadHandle = &pInfo->readHandle;
  SArray*            pList = NULL;

  STableListInfo* pTableListInfo = tableListCreate();
  QUERY_CHECK_NULL(ppTableListInfo, code, line, _end, terrno);

  if (id->type == TSDB_SUPER_TABLE) {
    pList = taosArrayInit(4, sizeof(uint64_t));
    QUERY_CHECK_NULL(pList, code, line, _end, terrno);

    code = pReadHandle->api.metaFn.getChildTableList(pReadHandle->vnode, id->uid, pList);
    QUERY_CHECK_CODE(code, line, _end);

    size_t num = taosArrayGetSize(pList);
    for (int32_t i = 0; i < num; ++i) {
      uint64_t* id = taosArrayGet(pList, i);
      if (id == NULL) {
        continue;
      }
      code = tableListAddTableInfo(pTableListInfo, *id, 0);
      QUERY_CHECK_CODE(code, line, _end);
    }
    taosArrayDestroy(pList);
    pList = NULL;

  } else if (id->type == TSDB_NORMAL_TABLE) {
    code = tableListAddTableInfo(pTableListInfo, id->uid, 0);
    QUERY_CHECK_CODE(code, line, _end);
  }
  *ppTableListInfo = pTableListInfo;
  return code;
_end:
  taosArrayDestroy(pList);
  tableListDestroy(pTableListInfo);
  return code;
}
static int32_t vnodeEstimateDataSizeByUid(SOperatorInfo* pOperator, STableId* id, SDbSizeStatisInfo* pStaticInfo) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             line = 0;
  SExecTaskInfo*      pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*        pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo*  pInfo = pOperator->info;
  SQueryTableDataCond cond = {0};

  SReadHandle* pReadHandle = &pInfo->readHandle;

  STableListInfo* pTableListInfo = NULL;
  code = buildTableListInfo(pOperator, id, &pTableListInfo);
  QUERY_CHECK_CODE(code, line, _end);

  tb_uid_t tbId = id->type == TSDB_SUPER_TABLE ? id->uid : 0;

  code = initTableblockDistQueryCond(tbId, &cond);
  QUERY_CHECK_CODE(code, line, _end);

  pInfo->pTableListInfo = pTableListInfo;

  int32_t num = 0;
  code = tableListGetSize(pTableListInfo, &num);
  QUERY_CHECK_CODE(code, line, _end);

  void* pList = tableListGetInfo(pTableListInfo, 0);

  code = pReadHandle->api.tsdReader.tsdReaderOpen(pReadHandle->vnode, &cond, pList, num, NULL, (void**)&pInfo->pHandle,
                                                  pTaskInfo->id.str, NULL);
  cleanupQueryTableDataCond(&cond);
  QUERY_CHECK_CODE(code, line, _end);

  STableBlockDistInfo blockDistInfo = {.minRows = INT_MAX, .maxRows = INT_MIN};
  code = doGetTableRowSize(pReadHandle, id->uid, (int32_t*)&blockDistInfo.rowSize, GET_TASKID(pTaskInfo));
  QUERY_CHECK_CODE(code, line, _end);

  code = pAPI->tsdReader.tsdReaderGetDataBlockDistInfo(pInfo->pHandle, &blockDistInfo);
  QUERY_CHECK_CODE(code, line, _end);

  code = pAPI->tsdReader.tsdReaderGetNumOfInMemRows(pInfo->pHandle, &blockDistInfo.numOfInmemRows);
  QUERY_CHECK_CODE(code, line, _end);

  int64_t rawDiskSize = 0, rawCacheSize = 0;
  rawDiskSize = (blockDistInfo.totalRows + blockDistInfo.numOfSttRows) * blockDistInfo.rowSize;
  rawCacheSize = blockDistInfo.numOfInmemRows * blockDistInfo.rowSize;
  pStaticInfo->rawDataSize += rawDiskSize;
  pStaticInfo->cacheSize += rawCacheSize;

  if (pInfo->pHandle != NULL) {
    pReadHandle->api.tsdReader.tsdReaderClose(pInfo->pHandle);
    pInfo->pHandle = NULL;
  }

  tableListDestroy(pInfo->pTableListInfo);
  pInfo->pTableListInfo = NULL;
  return code;
_end:

  if (pInfo->pHandle != NULL) {
    pReadHandle->api.tsdReader.tsdReaderClose(pInfo->pHandle);
    pInfo->pHandle = NULL;
  }

  tableListDestroy(pInfo->pTableListInfo);
  pInfo->pTableListInfo = NULL;
  if (code) {
    pTaskInfo->code = code;
    return code;
  }
  cleanupQueryTableDataCond(&cond);
  return code;
}

static int32_t vnodeEstimateRawDataSizeImpl(SOperatorInfo* pOperator, SArray* pTableList,
                                            SDbSizeStatisInfo* pStaticInfo) {
  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;

  int32_t rowLen = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int i = 0; i < taosArrayGetSize(pTableList); i++) {
    STableId* id = (STableId*)taosArrayGet(pTableList, i);
    code = vnodeEstimateDataSizeByUid(pOperator, id, pStaticInfo);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return code;
}

static int32_t vnodeEstimateRawDataSize(SOperatorInfo* pOperator, SDbSizeStatisInfo* pStaticInfo) {
  int32_t code = TSDB_CODE_SUCCESS;

  int32_t line = 0;
  SArray* pIdList = NULL;

  SExecTaskInfo*     pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*       pAPI = &pTaskInfo->storageAPI;
  SSysTableScanInfo* pInfo = pOperator->info;
  int32_t            numOfRows = 0;
  int32_t            ret = 0;
  if (pStaticInfo->estimateRawData == 0) {
    pStaticInfo->rawDataSize = 0;
    return code;
  }

  if (pStaticInfo->estimateRawData == 0) {
    pStaticInfo->rawDataSize = 0;
    return code;
  }

  if (pInfo->pCur == NULL) {
    pInfo->pCur = pAPI->metaFn.openTableMetaCursor(pInfo->readHandle.vnode);
    if (pInfo->pCur == NULL) {
      TAOS_CHECK_GOTO(terrno, &line, _exit);
    }
    pInfo->pCur->txnId = pInfo->readHandle.txnId;
  }

  pIdList = taosArrayInit(16, sizeof(STableId));
  if (pIdList == NULL) {
    TAOS_CHECK_GOTO(terrno, &line, _exit);
  }

  while (((ret = pAPI->metaFn.cursorNext(pInfo->pCur, TSDB_CHILD_TABLE)) == 0)) {
    if (pInfo->pCur->mr.me.type == TSDB_SUPER_TABLE) {
      STableId id = {.type = TSDB_SUPER_TABLE, .uid = pInfo->pCur->mr.me.uid};
      if (taosArrayPush(pIdList, &id) == NULL) {
        TAOS_CHECK_GOTO(terrno, &line, _exit);
      }
    } else if (pInfo->pCur->mr.me.type == TSDB_CHILD_TABLE) {
      continue;
    } else if (pInfo->pCur->mr.me.type == TSDB_NORMAL_TABLE) {
      STableId id = {.type = TSDB_NORMAL_TABLE, .uid = pInfo->pCur->mr.me.uid};
      if (taosArrayPush(pIdList, &id) == NULL) {
        TAOS_CHECK_GOTO(terrno, &line, _exit);
      }
    }
  }
  if (pInfo->pCur) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
  }

  code = vnodeEstimateRawDataSizeImpl(pOperator, pIdList, pStaticInfo);

_exit:
  if (pInfo->pCur) {
    pAPI->metaFn.closeTableMetaCursor(pInfo->pCur);
    pInfo->pCur = NULL;
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, line, tstrerror(code));
    pTaskInfo->code = code;
  }

  taosArrayDestroy(pIdList);
  return code;
}

#if defined(BUILD_TEST)
SEpSet* sysTableScanTestGetEpSet(SOperatorInfo* pOperator) {
  SSysTableScanInfo* pInfo = NULL != pOperator ? (SSysTableScanInfo*)pOperator->info : NULL;
  return NULL != pInfo ? &pInfo->epSet : NULL;
}
#endif
