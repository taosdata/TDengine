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

#ifndef _TD_VNODE_H_
#define _TD_VNODE_H_

#include "os.h"
#include "thash.h"
#include "tmsgcb.h"
#include "tqueue.h"
#include "trpc.h"

#include "sync.h"
#include "tarray.h"
#include "tfs.h"
#include "wal.h"

#include "filter.h"
#include "tcommon.h"
#include "tfs.h"
#include "tgrant.h"
#include "tmsg.h"
#include "trow.h"

#include "storageapi.h"
#include "tdb.h"

#include "libs/metrics/metrics.h"

#ifdef __cplusplus
extern "C" {
#endif

// vnode
typedef struct SVnode             SVnode;
typedef struct STsdbCfg           STsdbCfg;  // todo: remove
typedef struct SVnodeCfg          SVnodeCfg;
typedef struct SVSnapReader       SVSnapReader;
typedef struct SVSnapWriter       SVSnapWriter;
typedef struct SVnodeWriteMetrics SVnodeWriteMetrics;

extern const SVnodeCfg vnodeCfgDefault;

typedef void (*StopDnodeFp)();

int32_t vnodeInit(StopDnodeFp stopDnodeFp);
void    vnodeCleanup();
int32_t vnodeCreate(const char *path, SVnodeCfg *pCfg, int32_t diskPrimary, STfs *pTfs);
bool    vnodeShouldRemoveWal(SVnode *pVnode);
int32_t vnodeAlterReplica(const char *path, SAlterVnodeReplicaReq *pReq, int32_t diskPrimary, STfs *pTfs);
int32_t vnodeAlterHashRange(const char *srcPath, const char *dstPath, SAlterVnodeHashRangeReq *pReq,
                            int32_t diskPrimary, STfs *pTfs);
// Require an empty transaction marker and WAL metadata before offline split.
// Materialize accepts only relative paths in the form vnode/vnode<N> and its
// disposable working copy must be discarded by the caller after any failure.
int32_t vnodeOfflineSplitCheckWalFiles(const char *walDir);
// Operates only on an exclusively owned disposable copy; discard the copy after any failure.
int32_t vnodeOfflineSplitMaterialize(const char *srcPath, const char *dstPath, const SAlterVnodeHashRangeReq *req,
                                     uint32_t expectedBegin, uint32_t expectedEnd, int32_t diskPrimary, STfs *tfs);
int32_t vnodeRestoreVgroupId(const char *srcPath, const char *dstPath, int32_t srcVgId, int32_t dstVgId,
                             int32_t diskPrimary, STfs *pTfs);
void    vnodeDestroy(int32_t vgId, const char *path, STfs *pTfs, int32_t nodeId);
SVnode *vnodeOpen(const char *path, int32_t diskPrimary, STfs *pTfs, STfs *pMountTfs, SMsgCb msgCb, bool force);
void    vnodePreClose(SVnode *pVnode);
void    vnodePostClose(SVnode *pVnode);
void    vnodeSyncCheckTimeout(SVnode *pVnode);
void    vnodeClose(SVnode *pVnode);
int32_t vnodeSyncCommit(SVnode *pVnode);
int32_t vnodeBegin(SVnode *pVnode);

int32_t vnodeStart(SVnode *pVnode);
void    vnodeStop(SVnode *pVnode);
int64_t vnodeGetSyncHandle(SVnode *pVnode);
int32_t vnodeGetSnapshot(SVnode *pVnode, SSnapshot *pSnapshot);
int32_t vnodeSetWalKeepVersion(SVnode *pVnode, int64_t keepVersion);
void vnodeGetInfo(void *pVnode, const char **dbname, int32_t *vgId, SVnodeTableNums *pNums);
int8_t    vnodeGetSecurityLevel(void *pVnode);
int8_t    vnodeGetTsdbPrecision(void *pVnode);
bool      vnodeHasPendingTxnEntries(void *pVnode);
int32_t   vnodeGetTableList(void *pVnode, int8_t type, SArray *pList);
int32_t   vnodeGetAllTableList(SVnode *pVnode, uint64_t uid, SArray *list);
int32_t   vnodeIsCatchUp(SVnode *pVnode);
ESyncRole vnodeGetRole(SVnode *pVnode);
int32_t   vnodeGetArbToken(SVnode *pVnode, char *outToken);
int32_t   vnodeGetDBSize(void *pVnode, SDbSizeStatisInfo *pInfo);
int32_t   vnodeGetLastCacheStats(void *pVnode, SLastCacheStats *pStats);
int32_t   vnodeGetLastCacheStatsBasic(void *pVnode, int32_t *pDnodeId);
void      vnodeSetDnodeId(int32_t dnodeId);
int32_t   vnodeGetDnodeId(void);

int32_t vnodeUpdateArbTerm(SVnode *pVnode, int64_t arbTerm);

int32_t vnodeGetCtbIdList(void *pVnode, int64_t suid, SArray *list);
int32_t vnodeGetCtbIdListByFilter(SVnode *pVnode, int64_t suid, SArray *list, bool (*filter)(void *arg), void *arg);
int32_t vnodeGetStbIdList(SVnode *pVnode, int64_t suid, SArray *list);
int32_t vnodeGetStbIdListByFilter(SVnode *pVnode, int64_t suid, SArray *list, bool (*filter)(void *arg, void *arg1),
                                  void *arg);
void   *vnodeGetIdx(void *pVnode);
void   *vnodeGetIvtIdx(void *pVnode);

int32_t vnodeGetCtbNum(SVnode *pVnode, int64_t suid, int64_t *num);
int32_t vnodeGetStbColumnNum(SVnode *pVnode, tb_uid_t suid, int *num);
int32_t vnodeGetStbInfo(SVnode *pVnode, tb_uid_t suid, int64_t *keep, int8_t *flags);
int32_t vnodeGetTimeSeriesNum(SVnode *pVnode, int64_t *num);
bool    vnodeIsTimeSeriesExcluded(SVnode *pVnode);
int32_t vnodeGetAllCtbNum(SVnode *pVnode, int64_t *num);

int32_t vnodeGetTableSchema(void *pVnode, int64_t uid, STSchema **pSchema, int64_t *suid, SSchemaWrapper **pTagSchema);

void    vnodeResetLoad(SVnode *pVnode, SVnodeLoad *pLoad);
int32_t vnodeSetSyncTimeout(SVnode *pVnode, int32_t ms);
int32_t vnodeGetLoad(SVnode *pVnode, SVnodeLoad *pLoad);
int32_t vnodeGetLoadLite(SVnode *pVnode, SVnodeLoadLite *pLoad);
int32_t vnodeValidateTableHash(SVnode *pVnode, char *tableFName);
// true when the vnode's [hashBegin, hashEnd] owns tbName under the same hash the
// table-placement router uses; false lets callers skip the meta name-index lookup
bool vnodeTbNameInHashRange(void *pVnode, const char *tbName);

int32_t vnodePreProcessWriteMsg(SVnode *pVnode, SRpcMsg *pMsg);
int32_t vnodePreprocessQueryMsg(SVnode *pVnode, SRpcMsg *pMsg);
// Lets a preprocess hook (e.g. vnodeSvr.c's vnodePreProcessDeleteMsg) propose additional,
// independent write messages beyond the one write-queue item it was called for.
int32_t vnodeProposeMsg(SVnode *pVnode, SRpcMsg *pMsg, bool isWeak);

int32_t vnodeProcessWriteMsg(SVnode *pVnode, SRpcMsg *pMsg, int64_t version, SRpcMsg *pRsp);
int32_t vnodeProcessSyncMsg(SVnode *pVnode, SRpcMsg *pMsg, SRpcMsg **pRsp);
int32_t vnodeProcessQueryMsg(SVnode *pVnode, SRpcMsg *pMsg, SQueueInfo *pInfo);
int32_t vnodeProcessFetchMsg(SVnode *pVnode, SRpcMsg *pMsg, SQueueInfo *pInfo);
int32_t vnodeProcessStreamReaderMsg(SVnode *pVnode, SRpcMsg *pMsg, SQueueInfo *pInfo);
int32_t vnodeProcessBackupSnapReq(SVnode *pVnode, SRpcMsg *pMsg);
void    vnodeCloseBackupSnap(SVnode *pVnode);
void    vnodeCheckBackupSnapTimeout(SVnode *pVnode);

void    vnodeProposeWriteMsg(SQueueInfo *pInfo, STaosQall *qall, int32_t numOfMsgs);
void    vnodeApplyWriteMsg(SQueueInfo *pInfo, STaosQall *qall, int32_t numOfMsgs);
void    vnodeProposeCommitOnNeed(SVnode *pVnode, bool atExit);
void    vnodeAlterTagForQuerySub(SVnode *pVnode, const SArray* tbUidList, const SArray *tags, const SArray* uidTags);

// meta
void        _metaReaderInit(SMetaReader *pReader, void *pVnode, int32_t flags, SStoreMeta *pAPI, int64_t txnId);
void        metaReaderReleaseLock(SMetaReader *pReader);
void        metaReaderClear(SMetaReader *pReader);
int32_t     metaReaderGetTableEntryByUid(SMetaReader *pReader, tb_uid_t uid);
int32_t     metaReaderGetTableEntryByVersionUid(SMetaReader *pReader, int64_t version, tb_uid_t uid);
int32_t     metaReaderGetTableEntryByUidCache(SMetaReader *pReader, tb_uid_t uid);
int32_t     metaGetTbnameByIdIfTableNotExist(SMeta *pMeta, int64_t uid, char *tbname);
int32_t     metaGetTableTags(void *pVnode, uint64_t suid, SArray *uidList, int64_t txnId);
int32_t     metaGetTableTagsByUidsVersion(void *pVnode, int64_t suid, SArray *uidList, int64_t version, int64_t txnId);
int32_t     metaReadNext(SMetaReader *pReader);
const void *metaGetTableTagVal(const void *tag, int16_t type, STagVal *tagVal);
int32_t     metaGetTableNameByUid(void *pVnode, uint64_t uid, char *tbName, int64_t txnId);

int      metaGetTableSzNameByUid(void *meta, uint64_t uid, char *tbName);
int      metaGetTableUidByName(void *pVnode, char *tbName, uint64_t *uid, int64_t txnId);
int      metaGetTableTypeSuidByName(void *meta, char *tbName, ETableType *tbType, uint64_t *suid, int64_t txnId);
int      metaGetTableTtlByUid(void *meta, uint64_t uid, int64_t *ttlDays);
bool     metaIsTableExist(void *pVnode, tb_uid_t uid);
int32_t  metaGetCachedTableUidList(void *pVnode, tb_uid_t suid, const uint8_t *key, int32_t keyLen, SArray *pList,
                                   bool *acquired);
int32_t  metaUidFilterCachePut(void *pVnode, uint64_t suid, const void *pKey, int32_t keyLen, void *pPayload,
                               int32_t payloadLen, double selectivityRatio);
int32_t  metaStableTagFilterCacheGet(void *pVnode, tb_uid_t suid, const uint8_t *pTagCondKey, int32_t tagCondKeyLen,
                                     const uint8_t *pKey, int32_t keyLen, SArray *pList, bool *acquired,
                                     bool *needWarmup, int64_t *pMissGeneration);
int32_t  metaWarmupStableTagFilterCache(void *pVnode, uint64_t suid, const void *pTagCondKey, int32_t tagCondKeyLen,
                                        const uint8_t *pKey, int32_t keyLen, const SArray *pTagColIds, SArray *pList,
                                        bool *acquired);
int32_t  metaStableTagFilterCachePut(void *pVnode, uint64_t suid, const void *pTagCondKey, int32_t tagCondKeyLen,
                                     const void *pKey, int32_t keyLen, SArray *pUidList, SArray **pTagColIds,
                                     int64_t missGeneration, bool *pCacheable);
int32_t  metaStableTagFilterCacheDropSTable(SMeta *pMeta, tb_uid_t suid);
typedef enum {
  STABLE_TAG_FILTER_CACHE_DROP_TABLE = 1,
  STABLE_TAG_FILTER_CACHE_ADD_TABLE = 2,
} ETagFilterCacheAction;
int32_t metaStableTagFilterCacheUpdateUid(
  SMeta* pMeta, const SMetaEntry* pDroppedTable,
  const SMetaEntry* pSuperTable, ETagFilterCacheAction action);
int32_t metaStableTagFilterCacheReplaceUid(SMeta* pMeta, const SMetaEntry* pOldChild,
                                          const SMetaEntry* pNewChild, const SMetaEntry* pSuperTable);
int32_t metaStableTagFilterCacheDropTag(
  SMeta* pMeta, tb_uid_t suid, col_id_t tagColId);
tb_uid_t metaGetTableEntryUidByName(SMeta *pMeta, const char *name);
int32_t  metaGetCachedTbGroup(void *pVnode, tb_uid_t suid, const uint8_t *pKey, int32_t keyLen, SArray **pList);
int32_t  metaPutTbGroupToCache(void *pVnode, uint64_t suid, const void *pKey, int32_t keyLen, void *pPayload,
                               int32_t payloadLen);

int32_t metaGetStbStats(void *pVnode, int64_t uid, int64_t *numOfTables, int32_t *numOfCols, int8_t *flags);

int32_t metaGetCachedRefDbs(void *pVnode, tb_uid_t suid, SArray *pList);
int32_t metaPutRefDbsToCache(void *pVnode, tb_uid_t suid, SArray *pList);
int32_t metaGetCachedExtSources(void *pVnode, tb_uid_t suid, SArray *pList);
int32_t metaPutExtSourcesToCache(void *pVnode, tb_uid_t suid, SArray *pList);

// tsdb
typedef struct STsdbReader STsdbReader;

#define TSDB_DEFAULT_STT_FILE  8
#define TSDB_DEFAULT_PAGE_SIZE 4096

#define TIMEWINDOW_RANGE_CONTAINED 1
#define TIMEWINDOW_RANGE_EXTERNAL  2

#define CACHESCAN_RETRIEVE_TYPE_ALL    0x1
#define CACHESCAN_RETRIEVE_TYPE_SINGLE 0x2
#define CACHESCAN_RETRIEVE_LAST_ROW    0x4
#define CACHESCAN_RETRIEVE_LAST        0x8
#define CACHESCAN_RETRIEVE_BATCH_ALL   0x10

int32_t  tsdbReaderOpen2(void *pVnode, SQueryTableDataCond *pCond, void *pTableList, int32_t numOfTables,
                         SSDataBlock *pResBlock, void **ppReader, const char *idstr, SHashObj **pIgnoreTables);
/** Open/activate one group; ranges are copied. Release the previous block before activation. */
int32_t  tsdbReaderOpenGroup2(void *vnode, SQueryTableDataCond *cond, const STableScanRange *ranges, int32_t numTables,
                              SSDataBlock *output, void **reader, const char *id, SHashObj **ignoreTables);
// Atomic per-field sampling; safe during suspend or a held clean block, not after close.
int32_t  tsdbReaderActivateGroup2(void *reader, const STableScanRange *ranges, int32_t numTables);
int32_t  tsdbSetTableList2(void *pReader, const void *pTableList, int32_t num);
int32_t  tsdbReaderSetId(void *pReader, const char *idstr);
void     tsdbReaderClose2(void *pReader);
int32_t  tsdbNextDataBlock2(void *pReader, bool *hasNext);
bool tsdbReaderFilesetEnd2(void *reader, int64_t *endTs);
int32_t  tsdbNextDataBlockWithCutoff2(void *pReader, int64_t cutoffTs, bool *hasNext);
// sourceRows is the physical block size, independent of candidate rows.
int32_t  tsdbRetrieveDatablockSMA2(void *reader, SSDataBlock *block,
                                 bool *allHave, bool *hasNullSMA,
                                 int64_t *sourceRows);
// Borrowed view/map preserve output slots; only loaded dependencies are usable.
// Invalidated by Retrieve, Release, Next, reset or candidate error cleanup.
int32_t  tsdbReaderGetFilterBlock(void *reader, SSDataBlock **view,
                                 const int32_t **rowMap);
// Use a physical row in the current candidate after complete filtering.
int32_t  tsdbReaderSetLastScanCandidate(void *reader, int32_t row);
// Requires the candidate held by the same Next, without intervening Release.
// Rows are strictly ascending and unique. Success and failure release the lock;
// invalid reader/output arguments are rejected before acquiring ownership.
int32_t  tsdbReaderRetrieveSelectedDataBlock(void *reader,
                                           const int32_t *rows, int32_t count,
                                           SSDataBlock **block);
void     tsdbReleaseDataBlock2(void *pReader);
int32_t  tsdbRetrieveDataBlock2(void *pReader, SSDataBlock **pBlock);
int32_t  tsdbReaderReset2(void *pReader, SQueryTableDataCond *pCond);
int32_t  tsdbReaderSetBlockSmaMode(void *pReader, ETsdReaderBlockSmaMode mode);
int32_t  tsdbGetFileBlocksDistInfo2(STsdbReader *pReader, STableBlockDistInfo *pTableBlockInfo);
void     tsdbGetDataBlock(STsdbReader* pReader, SSDataBlock** pBlock);
int32_t  tsdbSetDataBlock(STsdbReader* pReader, SSDataBlock* pBlock);
int32_t  tsdbSetReaderCapacity(void* pReader, int32_t capacity);
int64_t  tsdbGetNumOfRowsInMemTable2(STsdbReader *pHandle, uint32_t *rows);
void    *tsdbGetIdx2(SMeta *pMeta);
void    *tsdbGetIvtIdx2(SMeta *pMeta);
uint64_t tsdbGetReaderMaxVersion2(STsdbReader *pReader);
void     tsdbReaderSetCloseFlag(STsdbReader *pReader);
int64_t  tsdbGetLastTimestamp2(SVnode *pVnode, void *pTableList, int32_t numOfTables, const char *pIdStr);
void     tsdbSetFilesetDelimited(STsdbReader *pReader);
void     tsdbReaderSetNotifyCb(STsdbReader *pReader, TsdReaderNotifyCbFn notifyFn, void *param);
int32_t  tsdbCreateFirstLastTsIter(void *pVnode, STimeWindow *pWindow, SVersionRange *pVerRange, uint64_t suid, void *pTableList,
                                   int32_t numOfTables, int32_t order, void **pIter, const char *idstr);
int32_t  tsdbNextFirstLastTsBlock(void *pIter, SSDataBlock *pRes, bool* hasNext);
void     tsdbDestroyFirstLastTsIter(void *pIter);
int32_t  tsdbReaderStepDone(STsdbReader *pReader, int64_t notifyTs);
void     tsdbReaderSetExecInfo(const STsdbReader *pReader, STableScanAnalyzeInfo *pExecInfo);

int32_t tsdbReuseCacherowsReader(void *pReader, void *pTableIdList, int32_t numOfTables);
int32_t tsdbCacherowsReaderOpen(void *pVnode, int32_t type, void *pTableIdList, int32_t numOfTables, int32_t numOfCols,
                                SArray *pCidList, int32_t *pSlotIds, uint64_t suid, void **pReader, const char *idstr,
                                SArray *pFuncTypeList, SColumnInfo *pkCol, int32_t numOfPks);
int32_t tsdbRetrieveCacheRows(void *pReader, SSDataBlock *pResBlock, const int32_t *slotIds, const int32_t *dstSlotIds,
                              SArray *pTableUids, bool *pGotAllRows);
void    tsdbCacherowsReaderClose(void *pReader);

void    tsdbCacheSetCapacity(SVnode *pVnode, size_t capacity);
size_t  tsdbCacheGetCapacity(SVnode *pVnode);
size_t  tsdbCacheGetUsage(SVnode *pVnode);
int32_t tsdbCacheGetElems(SVnode *pVnode);

//// tq
typedef struct SIdInfo {
  int64_t version;
  int32_t index;
} SIdInfo;

typedef struct SVTColInfo {
  int32_t vColId;  // column id of virtual table
  int32_t pColId;  // column id of physical table
  int64_t pTbUid;  // uid of physical table
} SVTColInfo;

typedef struct SVTSourceScanInfo {
  SHashObj  *pVirtualTables;       // source column info of each vtable column. key: vtUid, value: SArray<SVTColInfo>*
  SHashObj  *pPhysicalTables;      // set of vtables for each ptable. Key: ptUid, value: SArray<vtUid>*
  SLRUCache *pPhyTblSchemaCache;   // cache for physical table schema
  int32_t    nextVirtualTableIdx;  // index in the value of pVirtualTables
  uint64_t   metaFetch;
  uint64_t   cacheHit;
} SVTSourceScanInfo;

typedef struct STqReader {
  SPackedData       msg;
  SSubmitReq2       submit;
  int32_t           nextBlk;
  int64_t           lastBlkUid;
  SWalReader       *pWalReader;
  SVnode           *pVnode;
  SHashObj         *tbIdHash;
  int32_t           cachedSchemaVer;
  int64_t           cachedSchemaSuid;
  int64_t           cachedSchemaUid;
  SSchemaWrapper   *pSchemaWrapper;
  STSchema         *pTSchema;
  int64_t           lastTs;
  bool              hasPrimaryKey;
  SExtSchema       *extSchema;
  SHashObj         *pTableTagCacheForTmq;
  SRWLatch          tagCachelock;
} STqReader;

STqReader *tqReaderOpen(SVnode *pVnode);
void       tqReaderClose(STqReader *);

bool tqGetTablePrimaryKey(STqReader *pReader);
void tqSetTablePrimaryKey(STqReader *pReader, int64_t uid);

int32_t tqReaderSetTbUidList(STqReader *pReader, const SArray *tbUidList, const char *id);
void    tqReaderAddTbUidList(STqReader *pReader, const SArray *pTableUidList);
void    tqReaderRemoveTbUidList(STqReader *pReader, const SArray *tbUidList);

bool tqReaderIsQueriedTable(STqReader *pReader, uint64_t uid);
bool tqCurrentBlockConsumed(const STqReader *pReader);

int32_t      tqReaderSeek(STqReader *pReader, int64_t ver, const char *id);
int32_t      tqNextBlockInWal(STqReader *pReader, SSDataBlock* pRes, SHashObj* pCol2SlotId, SExprInfo* pPseudoExpr, int32_t numOfPseudoExpr,
                              int sourceExcluded, int32_t minPollRows, int64_t timeout, int8_t enableReplay);
SWalReader  *tqGetWalReader(STqReader *pReader);
int64_t      tqGetResultBlockTime(STqReader *pReader);

void      tqUpdateTableTagCache(STqReader* pReader, SExprInfo* pExprInfo, int32_t numOfExpr, int64_t uid, col_id_t colId);


int32_t tqReaderSetSubmitMsg(STqReader *pReader, void *msgStr, int32_t msgLen, int64_t ver, SArray* rawList, SDecoder* decoder);
void    tqReaderClearSubmitMsg(STqReader *pReader);

int32_t tqOffsetCommit(void* p);
// sma
int32_t smaGetTSmaDays(SVnodeCfg *pCfg, void *pCont, uint32_t contLen, int32_t *days);

// SVSnapReader
int32_t vnodeSnapReaderOpen(SVnode *pVnode, SSnapshotParam *pParam, SVSnapReader **ppReader);
void    vnodeSnapReaderClose(SVSnapReader *pReader);
int32_t vnodeSnapRead(SVSnapReader *pReader, uint8_t **ppData, uint32_t *nData);
// SVSnapWriter
int32_t vnodeSnapWriterOpen(SVnode *pVnode, SSnapshotParam *pParam, SVSnapWriter **ppWriter);
int32_t vnodeBackupSnapWriterOpen(SVnode *pVnode, SSnapshotParam *pParam, const char *baseFileSets,
                                  SVSnapWriter **ppWriter);
int32_t vnodeSnapWriterClose(SVSnapWriter *pWriter, int8_t rollback, SSnapshot *pSnapshot);
int32_t vnodeSnapWrite(SVSnapWriter *pWriter, uint8_t *pData, uint32_t nData);

bool    taosXGetTablePrimaryKey(SSnapContext *ctx);
void    taosXSetTablePrimaryKey(SSnapContext *ctx, int64_t uid);
int32_t buildSnapContext(SVnode *pVnode, int64_t snapVersion, int64_t suid, int8_t subType, int8_t withMeta,
                         const SArray *pTbUidList, SSnapContext **ctxRet);
int32_t getTableInfoFromSnapshot(SSnapContext *ctx, void **pBuf, int32_t *contLen, int16_t *type, int64_t *uid);
int32_t getMetaTableInfoFromSnapshot(SSnapContext *ctx, SMetaTableInfo *info);
int32_t setForSnapShot(SSnapContext *ctx, int64_t uid);
void    destroySnapContext(SSnapContext *ctx);

// structs
struct STsdbCfg {
  int8_t  precision;
  int8_t  update;
  int8_t  compression;
  int8_t  slLevel;
  int32_t minRows;
  int32_t maxRows;
  int32_t days;   // just for save config, don't use in tsdbRead/tsdbCommit/..., and use STsdbKeepCfg in STsdb instead
  int32_t keep0;  // just for save config, don't use in tsdbRead/tsdbCommit/..., and use STsdbKeepCfg in STsdb instead
  int32_t keep1;  // just for save config, don't use in tsdbRead/tsdbCommit/..., and use STsdbKeepCfg in STsdb instead
  int32_t keep2;  // just for save config, don't use in tsdbRead/tsdbCommit/..., and use STsdbKeepCfg in STsdb instead
  int32_t keepTimeOffset;  // just for save config, use STsdbKeepCfg in STsdb instead
  SRetention retentions[TSDB_RETENTION_MAX];
  int32_t    encryptAlgr;
  SEncryptData encryptData;
};

typedef struct {
  int64_t numOfSTables;
  int64_t numOfCTables;
  int64_t numOfNTables;
  int64_t numOfVTables;
  int64_t numOfVCTables;
  int64_t numOfRSMAs;
  int64_t numOfReportedTimeSeries;
  int64_t numOfNTimeSeries;
  int64_t numOfTimeSeries;
  // int64_t itvTimeSeries;
  int64_t pointsWritten;
  int64_t totalStorage;
  int64_t compStorage;
  int64_t storageLastUpd;
} SVnodeStats;

struct SVnodeCfg {
  int32_t     vgId;
  int32_t     mountVgId;
  char        dbname[TSDB_DB_FNAME_LEN];
  uint64_t    dbId;
  int32_t     cacheLastSize;
  int32_t     cacheLastShardBits;  // Number of shards for last cache LRU, -1 for auto
  int32_t     szPage;
  int32_t     szCache;
  uint64_t    szBuf;
  bool        isHeap;
  bool        isWeak;
  int8_t      cacheLast;
  int8_t      isTsma;
  int8_t      isRsma;
  int8_t      hashMethod;
  int8_t      standby;
  STsdbCfg    tsdbCfg;
  SWalCfg     walCfg;
  SSyncCfg    syncCfg;
  SVnodeStats vndStats;
  uint32_t    hashBegin;
  uint32_t    hashEnd;
  bool        hashChange;
  int16_t     sttTrigger;
  int16_t     hashPrefix;
  int16_t     hashSuffix;
  int32_t     tsdbPageSize;
  int32_t      tdbEncryptAlgr;
  SEncryptData tdbEncryptData;
  int32_t     ssChunkSize;
  int32_t     ssKeepLocal;
  int8_t      ssCompact;
  int8_t      isAudit;
  int8_t      allowDrop;
  int8_t      secureDelete;
  int8_t      securityLevel;
  // runtime only, never persisted: set when the loaded config predates the
  // persisted virtual-table counters, requesting a one-time rebuild at open
  bool        rebuildVTableStats;
};

#define TABLE_ROLLUP_ON         ((int8_t)0x1)
#define TABLE_IS_ROLLUP(FLG)    (((FLG) & (TABLE_ROLLUP_ON)) != 0)
#define TABLE_SET_ROLLUP(FLG)   ((FLG) |= TABLE_ROLLUP_ON)
#define TABLE_RESET_ROLLUP(FLG) ((FLG) &= ~TABLE_ROLLUP_ON)

#define TABLE_COL_COMPRESSED          ((int8_t)0x2)
#define TABLE_IS_COL_COMPRESSED(FLG)  (((FLG) & (TABLE_COL_COMPRESSED)) != 0)
#define TABLE_SET_COL_COMPRESSED(FLG) ((FLG) |= TABLE_COL_COMPRESSED)

#define TABLE_VIRTUAL          ((int8_t)0x4)
#define TABLE_IS_VIRTUAL(FLG)  (((FLG) & (TABLE_VIRTUAL)) != 0)
#define TABLE_SET_VIRTUAL(FLG) ((FLG) |= TABLE_VIRTUAL)

// Bit 6 (0x40) of the encoded type byte marks an entry carrying txnId/txnStatus.
// Only set when txnId != 0 (entry is in a batch meta transaction).
// Non-txn entries pay zero disk overhead.
#define TABLE_TYPE_TXN_BIT    ((int8_t)0x40)
#define TABLE_TYPE_HAS_TXN(T) ((T) > 0 && ((T) & TABLE_TYPE_TXN_BIT))
#define TABLE_TYPE_SET_TXN(T) ((int8_t)((T) | TABLE_TYPE_TXN_BIT))
#define TABLE_TYPE_CLR_TXN(T) ((int8_t)((T) & ~TABLE_TYPE_TXN_BIT))

// Bit 5 (0x20) of the encoded type byte marks a normal/virtual-normal table entry
// carrying its own tag schema + tag values (ntbEntry.schemaTag / ntbEntry.pTags) as a
// trailing trailer. Only set when the table actually has tags (numOfTags > 0).
// Tables without tags and old records pay zero disk overhead. Newer than the txn bit,
// so it must be bit-signaled (isEnd alone cannot distinguish it from the txn trailer).
#define TABLE_TYPE_NTB_TAG_BIT    ((int8_t)0x20)
#define TABLE_TYPE_HAS_NTB_TAG(T) ((T) > 0 && ((T) & TABLE_TYPE_NTB_TAG_BIT))
#define TABLE_TYPE_SET_NTB_TAG(T) ((int8_t)((T) | TABLE_TYPE_NTB_TAG_BIT))
#define TABLE_TYPE_CLR_NTB_TAG(T) ((int8_t)((T) & ~TABLE_TYPE_NTB_TAG_BIT))

struct SFileSetReader;
int32_t tsdbFileSetReaderOpen(void *pVnode, struct SFileSetReader **ppReader);
int32_t tsdbFileSetReaderNext(struct SFileSetReader *pReader);
int32_t tsdbFileSetGetEntryField(struct SFileSetReader *pReader, const char *field, void *value);
void    tsdbFileSetReaderClose(struct SFileSetReader **ppReader);
/* Collect the key ranges of the physical files (data + STT) that hold rows of `uid` in
 * [begin, endExclusive).  Returns an SArray<SFileRangeUnit> owned by the caller. */
int32_t tsdbCollectTableFileRanges(void *pVnode, uint64_t uid, int64_t begin, int64_t endExclusive,
                                   SArray **ppRanges);
/* Data blocks whose key range intersects [begin, endExclusive), across this vnode's file sets. */
int32_t tsdbCountBlocksInRange(void *pVnode, int64_t begin, int64_t endExclusive, int64_t *pBlocks);

int32_t metaFetchEntryByUid(SMeta *pMeta, int64_t uid, SMetaEntry **ppEntry);
int32_t metaFetchEntryByName(SMeta *pMeta, const char *name, SMetaEntry **ppEntry);
void    metaFetchEntryFree(SMetaEntry **ppEntry);

/**
 * @brief Get raw write metrics for a vnode
 *
 * @param pVnode Pointer to the vnode object
 * @param pRawMetrics Pointer to the SRawWriteMetrics struct to fill with raw metrics
 * @return 0 on success, non-zero on error
 */
int32_t vnodeGetRawWriteMetrics(void *pVnode, SRawWriteMetrics *pRawMetrics);

/**
 * @brief Reset raw write metrics for a vnode by subtracting old values
 *
 * @param pVnode Pointer to the vnode object
 * @param pOldMetrics Pointer to the SRawWriteMetrics struct containing values to subtract
 * @return 0 on success, non-zero on error
 */
int32_t vnodeResetRawWriteMetrics(void *pVnode, const SRawWriteMetrics *pOldMetrics);

#ifdef __cplusplus
}
#endif

#endif /*_TD_VNODE_H_*/
