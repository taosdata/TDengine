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

#ifndef _TD_CATALOG_H_
#define _TD_CATALOG_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "os.h"
#include "query.h"
#include "taosdef.h"
#include "tarray.h"
#include "tcommon.h"
#include "thash.h"
#include "tmsg.h"
#include "tname.h"
#include "transport.h"
#include "nodes.h"
// SExtSourceCapability / EExtSourceType / TSDB_EXT_* are provided by tmsg.h above.

// SExtSourceInfo  -  composite external source descriptor stored by the Catalog.
// Combines connection info from the mnode (SGetExtSourceRsp) with the
// SExtSourceInfo  -  composite external source descriptor stored in catalog.
// Combines mnode connection info (SGetExtSourceRsp) with connector-probed
// capability.  This is a pure in-memory structure and is NOT serialised over
// the wire.
typedef struct SExtSourceInfo {
  char    source_name[TSDB_EXT_SOURCE_NAME_LEN];
  int8_t  type;         // EExtSourceType
  char    host[TSDB_EXT_SOURCE_HOST_LEN];
  int32_t port;
  char    user[TSDB_EXT_SOURCE_USER_LEN];
  char    password[TSDB_EXT_SOURCE_PASSWORD_LEN];
  char    database[TSDB_EXT_SOURCE_DATABASE_LEN];
  char    schema_name[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char    options[TSDB_EXT_SOURCE_OPTIONS_LEN];
  int64_t meta_version;
  int64_t create_time;
  SExtSourceCapability capability;
  int64_t sourceInstanceId;
} SExtSourceInfo;

typedef struct SCatalog SCatalog;

enum {
  CTG_DBG_DB_NUM = 1,
  CTG_DBG_META_NUM,
  CTG_DBG_STB_NUM,
  CTG_DBG_VIEW_NUM,
  CTG_DBG_DB_RENT_NUM,
  CTG_DBG_STB_RENT_NUM,
  CTG_DBG_VIEW_RENT_NUM,
};

typedef enum {
  AUTH_TYPE_READ = 1,
  AUTH_TYPE_WRITE,
  AUTH_TYPE_ALTER,
  AUTH_TYPE_OTHER,
  AUTH_TYPE_READ_OR_WRITE,
} AUTH_TYPE;

#define AUTH_OWNED_MASK 0x1
#define AUTH_AUTHORIZED_MASK 0x2

typedef struct SUserAuthInfo {
  char    user[TSDB_USER_LEN];
  int64_t userId;
  SName   tbName;
  bool    isView;
  union {
    uint8_t flag;
    struct {
      uint8_t useDb : 2;  // check use db firstly: 0x1 owned db, 0x2 authorized db
      uint8_t smlInsert : 1;
      uint8_t dbOwner : 1;
      uint8_t reserve : 4;
    };
  };
  EPrivType    privType;
  EPrivObjType objType;
} SUserAuthInfo;

typedef enum {
  AUTH_RES_BASIC = 0,
  AUTH_RES_VIEW,
  AUTH_RES_MAX_VALUE
} AUTH_RES_TYPE;

typedef struct SUserAuthRes {
  bool    pass[AUTH_RES_MAX_VALUE];
  SNode*  pCond[AUTH_RES_MAX_VALUE];
  SArray* pCols;  // applicable to basic auth only
} SUserAuthRes;

typedef struct SUserAuthRsp {
  union {
    uint8_t flag;
    struct {
      uint8_t exists : 1;
      uint8_t withInsertCond : 1;
      uint8_t reserve : 6;
    };
  };
} SUserAuthRsp;

typedef struct SDbInfo {
  int32_t vgVer;
  int32_t tbNum;
  int64_t dbId;
  int64_t stateTs;
} SDbInfo;

typedef struct STablesReq {
  char    dbFName[TSDB_DB_FNAME_LEN];
  SArray* pTables;
  uint8_t autoCreate;  // 0x0 not auto create, 0x01 auto create
} STablesReq;

typedef struct {
  SName   name;
  uint8_t flags;  // TABLE_COLUMN_RANGE_FLAG_*
  char    colName[TSDB_COL_NAME_LEN];
  /*
   * Set by the catalog when this job has already dispatched a sample request for the table.
   * Several meta tasks of one job can race on the same table before any response refreshes the
   * cache; the first dispatch carries the sample and the rest degrade to plain meta fetches,
   * so the vnode sampler runs once per job instead of once per racing task.
   */
  bool    sampleRequested;
} STableRangeReq;

typedef struct {
  bool    have;
  bool    expired;
  int8_t  type;
  int16_t colId;
  int64_t lo;
  int64_t hi;
  int64_t rows;
  int64_t distinct;
  int64_t sampledAtMs;
} SCatalogColumnRange;

#define CTG_COLUMN_RANGE_TTL_MS (60 * 1000)

typedef struct SCatalogReq {
  SArray* pDbVgroup;      // element is db full name
  SArray* pDbCfg;         // element is db full name
  SArray* pDbInfo;        // element is db full name
  SArray* pTableMeta;     // element is STablesReq
  SArray* pTableHash;     // element is STablesReq
  SArray* pUdf;           // element is udf name
  SArray* pIndex;         // element is index name
  SArray* pUser;          // element is SUserAuthInfo
  SArray* pTableIndex;    // element is SNAME
  SArray* pTableCfg;      // element is SNAME
  SArray* pTableTag;      // element is SNAME
  SArray* pView;          // element is STablesReq
  SArray* pTableTSMAs;    // element is STablesReq
  SArray* pTSMAs;         // element is STablesReq
  SArray* pTableName;     // element is STablesReq
  SArray* pVStbRefDbs;       // element is SName
  SArray* pExtSourceCheck;   // element is char[TSDB_TABLE_NAME_LEN]  -  Phase A: probe source by name
  SArray* pExtTableMeta;     // element is SExtTableMetaReq            -  Phase B: resolve ext table schema
  SArray* pTableRanges;      // element is STableRangeReq; optional column-range sample per table
  bool    qNodeRequired;     // valid qnode
  bool    dNodeRequired;     // valid dnode
  bool    svrVerRequired;
  bool    forceUpdate;
  bool    forceUpdateTbMetaOnly;  // preserve cached DB vgroup routing while refreshing table metadata
  bool    deferMissingVtableSources;  // Stream plans resolve the columns they consume at execution.
  bool    cloned;
  bool    forceFetchViewMeta;
  bool    cqSourceBinding;
} SCatalogReq;

/*
 * Cached column-range sample. One entry per (account, db, table, column); a miss or an expired
 * entry makes the table-meta fetch carry the sample request, and a fresh entry is served without
 * touching the server. The sample itself is the same [min, max] the value-range plan uses.
 */
int32_t catalogGetCachedColumnRange(SCatalog* pCtg, const SName* pName, const char* colName,
                                    SCatalogColumnRange* pRange);
int32_t catalogPutCachedColumnRange(SCatalog* pCtg, const SName* pName, const char* colName,
                                    const STableColumnRangeRsp* pRsp);

typedef struct SMetaRes {
  int32_t code;
  void*   pRes;
  // Optional remote-side detail (owned by the producer; freed together with the
  // result array).  Only federated-query external table metadata fills it today:
  // it carries the external source's error code and message so the planner can
  // append them to the user-visible error text.
  char*   errMsg;
} SMetaRes;

typedef struct SMetaData {
  bool      ctgFree;      // need to freed by catalog module
  SArray*   pDbVgroup;    // pRes = SArray<SVgroupInfo>*
  SArray*   pDbCfg;       // pRes = SDbCfgInfo*
  SArray*   pDbInfo;      // pRes = SDbInfo*
  SArray*   pTableMeta;   // pRes = STableMeta*
  SArray*   pTableHash;   // pRes = SVgroupInfo*
  SArray*   pTableIndex;  // pRes = SArray<STableIndexInfo>*
  SArray*   pUdfList;     // pRes = SFuncInfo*
  SArray*   pIndex;       // pRes = SIndexInfo*
  SArray*   pUser;        // pRes = SUserAuthRes*
  SArray*   pQnodeList;   // pRes = SArray<SQueryNodeLoad>*
  SArray*   pTableCfg;    // pRes = STableCfg*
  SArray*   pTableTag;    // pRes = SArray<STagVal>*
  SArray*   pDnodeList;   // pRes = SArray<SDNodeAddr>*
  SArray*   pView;        // pRes = SViewMeta*
  SArray*   pTableTsmas;  // pRes = SArray<STableTSMAInfo*>
  SArray*   pTsmas;       // pRes = SArray<STableTSMAInfo*>
  SArray*   pVStbRefDbs;      // pRes = SArray<SVStbRefDbsRsp*>
  SArray*   pExtSourceInfo;   // pRes = SExtSourceInfo*
  SArray*   pExtTableMetaRsp; // pRes = SExtTableMeta*
  SMetaRes* pSvrVer;          // pRes = char*
} SMetaData;

typedef struct SCatalogCfg {
  uint32_t maxTblCacheNum;
  uint32_t maxViewCacheNum;
  uint32_t maxDBCacheNum;
  uint32_t maxUserCacheNum;
  uint32_t maxTSMACacheNum;
  uint32_t dbRentSec;
  uint32_t stbRentSec;
  uint32_t viewRentSec;
  uint32_t tsmaRentSec;
} SCatalogCfg;

typedef struct SSTableVersion {
  char     dbFName[TSDB_DB_FNAME_LEN];
  char     stbName[TSDB_TABLE_NAME_LEN];
  int64_t  dbId;
  uint64_t suid;
  int32_t  sversion;
  int32_t  tversion;
  int32_t  smaVer;
} SSTableVersion;

typedef struct SDbCacheInfo {
  char    dbFName[TSDB_DB_FNAME_LEN];
  int64_t dbId;
  int32_t vgVersion;
  int32_t cfgVersion;
  int32_t numOfTable;  // unit is TSDB_TABLE_NUM_UNIT
  int64_t stateTs;
  int32_t tsmaVersion;
} SDbCacheInfo;

typedef struct SDynViewVersion {
  int64_t  svrBootTs;
  uint64_t dynViewVer;
} SDynViewVersion;

typedef struct SViewVersion {
  char     dbFName[TSDB_DB_FNAME_LEN];
  char     viewName[TSDB_VIEW_NAME_LEN];
  int64_t  dbId;
  uint64_t viewId;
  int32_t  version;
} SViewVersion;

typedef struct STSMAVersion {
  char     dbFName[TSDB_DB_FNAME_LEN];
  char     tbName[TSDB_TABLE_NAME_LEN];
  char     name[TSDB_TABLE_NAME_LEN];
  uint64_t dbId;
  uint64_t tsmaId;
  int32_t  version;
} STSMAVersion;

typedef struct STbSVersion {
  char*   tbFName;
  int32_t sver;
  int32_t tver;
  int32_t rver; // virtual table's column ref's version
} STbSVersion;

typedef struct SUserAuthVersion {
  char    user[TSDB_USER_LEN];
  int32_t version;
} SUserAuthVersion;

typedef SUserIndexRsp SIndexInfo;

typedef void (*catalogCallback)(SMetaData* pResult, void* param, int32_t code);

int32_t catalogInit(SCatalogCfg* cfg);

/**
 * Get a cluster's catalog handle for all later operations.
 * @param clusterId
 * @param catalogHandle (output, NO need to free it)
 * @return error code
 */
int32_t catalogGetHandle(int64_t clusterId, SCatalog** catalogHandle);

// Return the cluster's reusable stream compiler handle after synchronously clearing its metadata.
int32_t catalogGetStreamReloadHandle(int64_t clusterId, SCatalog** catalogHandle);

int32_t catalogGetDBVgVersion(SCatalog* pCtg, const char* dbFName, int32_t* version, int64_t* dbId, int32_t* tableNum, int64_t* stateTs);

/**
 * Get a DB's all vgroup info.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pDBName (input, full db name)
 * @param pVgroupList (output, vgroup info list, element is SVgroupInfo, NEED to simply free the array by caller)
 * @return error code
 */
int32_t catalogGetDBVgList(SCatalog* pCatalog, SRequestConnInfo* pConn, const char* pDBName, SArray** pVgroupList);

int32_t catalogGetDBVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, TAOS_DB_ROUTE_INFO* pInfo);

int32_t catalogUpdateDBVgInfo(SCatalog* pCatalog, const char* dbName, uint64_t dbId, SDBVgInfo* dbInfo);

int32_t catalogUpdateDbCfg(SCatalog* pCtg, const char* dbFName, uint64_t dbId, SDbCfgInfo* cfgInfo);

int32_t catalogRemoveDB(SCatalog* pCatalog, const char* dbName, uint64_t dbId);

int32_t catalogRemoveTableMeta(SCatalog* pCtg, SName* pTableName);

int32_t catalogRemoveTableRelatedMeta(SCatalog* pCtg, SName* pTableName);

int32_t catalogRemoveStbMeta(SCatalog* pCtg, const char* dbFName, uint64_t dbId, const char* stbName, uint64_t suid);

/**
 * Get a table's meta data.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pTableName (input, table name)
 * @param pTableMeta(output, table meta data, NEED to free it by calller)
 * @return error code
 */
int32_t catalogGetTableMeta(SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName,
                            STableMeta** pTableMeta);

/**
 * Get a super table's meta data.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pTableName (input, table name)
 * @param pTableMeta(output, table meta data, NEED to free it by calller)
 * @return error code
 */
int32_t catalogGetSTableMeta(SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName,
                             STableMeta** pTableMeta);

int32_t catalogUpdateTableMeta(SCatalog* pCatalog, STableMetaRsp* rspMsg);

int32_t catalogAsyncUpdateTableMeta(SCatalog* pCtg, STableMetaRsp* pMsg);

int32_t catalogGetCachedTableMeta(SCatalog* pCtg, const SName* pTableName, STableMeta** pTableMeta);

int32_t catalogGetCachedSTableMeta(SCatalog* pCtg, const SName* pTableName, STableMeta** pTableMeta);

// Returns tableType and suid from catalog cache without resolving parent STB schema.
// Returns TSDB_CODE_SUCCESS with *pTableType=0 and *pSuid=0 if not in cache.
int32_t catalogGetCachedTableTypeAndSuid(SCatalog* pCtg, const SName* pTableName, int8_t* pTableType, uint64_t* pSuid);

int32_t catalogGetTablesHashVgId(SCatalog* pCtg, SRequestConnInfo* pConn, int32_t acctId, const char* pDb, const char* pTableName[],
                                  int32_t tableNum, int32_t *vgId);

int32_t catalogGetCachedTableHashVgroup(SCatalog* pCtg, const SName* pTableName, SVgroupInfo* pVgroup, bool* exists);

int32_t catalogGetCachedTableVgMeta(SCatalog* pCtg, const SName* pTableName,          SVgroupInfo* pVgroup, STableMeta** pTableMeta);

/**
 * Force refresh DB's local cached vgroup info.
 * @param pCtg (input, got with catalogGetHandle)
 * @param pTrans (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param dbFName (input, db full name)
 * @return error code
 */
int32_t catalogRefreshDBVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName);

/**
 * Refresh a system database's cached vgroup info only when mnode reports that
 * the cached vgroup version is stale. Passes the cached version to mnode so an
 * unchanged cluster does not rebuild or serialize the full vgroup list.
 * @param pCtg (input, got with catalogGetHandle)
 * @param pConn (input, rpc info)
 * @param dbFName (input, db full name)
 * @return error code
 */
int32_t catalogRefreshSysDbVgInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName);

int32_t catalogChkTbMetaVersion(SCatalog* pCtg, SRequestConnInfo* pConn, SArray* pTables);

/**
 * Force refresh a table's local cached meta data.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pTableName (input, table name)
 * @param isSTable (input, is super table or not, 1:supposed to be stable, 0: supposed not to be stable, -1:not sure)
 * @return error code
 */
int32_t catalogRefreshTableMeta(SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName, int32_t isSTable);

/**
 * Force refresh a table's local cached meta data and get the new one.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pTableName (input, table name)
 * @param pTableMeta(output, table meta data, NEED to free it by calller)
 * @param isSTable (input, is super table or not, 1:supposed to be stable, 0: supposed not to be stable, -1:not sure)
 * @return error code
 */
int32_t catalogRefreshGetTableMeta(SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName,
                                   STableMeta** pTableMeta, int32_t isSTable);

/**
 * Get a table's actual vgroup, for stable it's all possible vgroup list.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pTableName (input, table name)
 * @param pVgroupList (output, vgroup info list, element is SVgroupInfo, NEED to simply free the array by caller)
 * @return error code
 */
int32_t catalogGetTableDistVgInfo(SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pTableName,
                                  SArray** pVgroupList);

/**
 * Get a table's vgroup from its name's hash value.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pTableName (input, table name)
 * @param vgInfo (output, vgroup info)
 * @return error code
 */
int32_t catalogGetTableHashVgroup(SCatalog* pCatalog, SRequestConnInfo* pConn, const SName* pName, SVgroupInfo* vgInfo);

/**
 * Get all meta data required in pReq.
 * @param pCatalog (input, got with catalogGetHandle)
 * @param pTransporter (input, rpc object)
 * @param pMgmtEps (input, mnode EPs)
 * @param pReq (input, reqest info)
 * @param pRsp (output, response data)
 * @return error code
 */
int32_t catalogGetAllMeta(SCatalog* pCatalog, SRequestConnInfo* pConn, const SCatalogReq* pReq, SMetaData* pRsp);

// Fetch the complete virtual-table reference graph on the calling thread.
int32_t catalogGetVStbRefsSync(SCatalog* pCtg, SRequestConnInfo* pConn, const SCatalogReq* req, SArray** refs);

int32_t catalogAsyncGetAllMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SCatalogReq* pReq, catalogCallback fp,
                               void* param, int64_t* jobId);

int32_t catalogGetQnodeList(SCatalog* pCatalog, SRequestConnInfo* pConn, SArray* pQnodeList);

int32_t catalogGetDnodeList(SCatalog* pCatalog, SRequestConnInfo* pConn, SArray** pDnodeList);

int32_t catalogGetExpiredSTables(SCatalog* pCatalog, SSTableVersion** stables, uint32_t* num);

/*
 * Collect the cached view versions to report in one heartbeat round.
 * reqId identifies the heartbeat batch (used to correlate the response).
 * At most one round is outstanding at a time; a new batch is produced only after the
 * previous response has been applied (or timed out).
 */
int32_t catalogGetExpiredViews(SCatalog* pCtg, int64_t reqId, SViewVersion** views, uint32_t* num,
                               SDynViewVersion** dynViewVersion);

/*
 * Apply the global view version returned by a heartbeat response and mark the slots
 * carried by the corresponding request as verified. The committed dynViewVer is only
 * advanced after every view rent slot has been verified (catalogViewSweepTryCommit).
 */
int32_t catalogApplyViewHbVersion(SCatalog* pCtg, const SDynViewVersion* pVer, int64_t rspReqId);

// Finish the sweep bookkeeping for one heartbeat batch response.
int32_t catalogViewSweepOnHbRspDone(SCatalog* pCtg, int64_t rspReqId, bool sawDynVer);

// Commit the pending global view version when the whole rent has been verified.
int32_t catalogViewSweepTryCommit(SCatalog* pCtg);

// Drop the outstanding view heartbeat round after a send/receive failure.
int32_t catalogViewSweepOnHbError(SCatalog* pCtg);

int32_t catalogGetExpiredDBs(SCatalog* pCatalog, SDbCacheInfo** dbs, uint32_t* num);

int32_t catalogGetExpiredUsers(SCatalog* pCtg, SUserAuthVersion** users, uint32_t* num);

int32_t catalogGetExpiredTsmas(SCatalog* pCtg, STSMAVersion** tsmas, uint32_t* num);

int32_t catalogGetDBCfg(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, SDbCfgInfo* pDbCfg);

int32_t catalogGetVstLeaves(SCatalog* pCtg, SRequestConnInfo* pConn, const char* dbFName, int64_t suid,
                            SVstLeavesRsp* pRsp);

/**
 * Check whether a column/tag may be renamed by the current privilege policies (RESTRICT dependency check).
 * @param pCtg (input, got with catalogGetHandle)
 * @param pConn (input, rpc connection info, mgmt eps must be valid)
 * @param tbFName (input, table full name, i.e. db.table)
 * @param colId (input, column/tag id, used for column-list grants)
 * @param colName (input, column/tag name, used for row-level tag conditions)
 * @return error code, TSDB_CODE_SUCCESS means no privilege references the column/tag
 */
int32_t catalogChkColRefByPriv(SCatalog* pCtg, SRequestConnInfo* pConn, const char* tbFName, col_id_t colId,
                               const char* colName);

int32_t catalogGetIndexMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const char* indexName, SIndexInfo* pInfo);

int32_t catalogGetTableIndex(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SArray** pRes);

int32_t catalogGetTableTag(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SArray** pRes);

int32_t catalogRefreshGetTableCfg(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, STableCfg** pCfg);

int32_t catalogUpdateTableIndex(SCatalog* pCtg, STableIndexRsp* pRsp);

int32_t catalogGetUdfInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* funcName, SFuncInfo* pInfo);

int32_t catalogChkAuth(SCatalog* pCtg, SRequestConnInfo* pConn, SUserAuthInfo *pAuth, SUserAuthRes* pRes);

int32_t catalogChkAuthFromCache(SCatalog* pCtg, SUserAuthInfo *pAuth, SUserAuthRes* pRes, SUserAuthRsp *pRsp);

int32_t catalogUpdateUserAuthInfo(SCatalog* pCtg, SGetUserAuthRsp* pAuth);

int32_t catalogUpdateVgEpSet(SCatalog* pCtg, const char* dbFName, int32_t vgId, SEpSet* epSet);

int32_t catalogGetServerVersion(SCatalog* pCtg, SRequestConnInfo* pConn, char** pVersion);

int32_t ctgdLaunchAsyncCall(SCatalog* pCtg, SRequestConnInfo* pConn, uint64_t reqId, bool forceUpdate);

int32_t catalogClearCache(void);

SMetaData* catalogCloneMetaData(SMetaData* pData);

void catalogFreeMetaData(SMetaData* pData);

int32_t catalogRemoveViewMeta(SCatalog* pCtg, const char* dbFName, uint64_t dbId, const char* viewName, uint64_t viewId);

int32_t catalogUpdateDynViewVer(SCatalog* pCtg, SDynViewVersion* pVer);

int32_t catalogUpdateViewMeta(SCatalog* pCtg, SViewMetaRsp* pMsg);

int32_t catalogAsyncUpdateViewMeta(SCatalog* pCtg, SViewMetaRsp* pMsg);

int32_t catalogGetViewMeta(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pViewName, STableMeta** pTableMeta);

int32_t ctgdEnableDebug(char* option, bool enable);

int32_t ctgdHandleDbgCommand(char* command);

int32_t catalogAsyncUpdateTSMA(SCatalog* pCtg, STableTSMAInfo** pTsma, int32_t tsmaVersion);

int32_t catalogUpdateTSMA(SCatalog* pCtg, STableTSMAInfo** ppTsma);

int32_t catalogRemoveTSMA(SCatalog* pCtg, const STableTSMAInfo* pTsma);

int32_t catalogGetTableTsmas(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTableName, SArray** pRes);

int32_t catalogGetTsma(SCatalog* pCtg, SRequestConnInfo* pConn, const SName* pTsmaName, STableTSMAInfo** pTsma);

int32_t catalogGetRsma(SCatalog* pCtg, SRequestConnInfo* pConn, const char* name, SRsmaInfoRsp** pRes);
int32_t catalogGetStreamCreateSQL(SCatalog* pCtg, SRequestConnInfo* pConn, const char* streamFName, char** ppSQL);
int32_t catalogGetStreamTriggerTable(SCatalog* pCtg, SRequestConnInfo* pConn, const char* streamFName,
                                     SName* pTriggerTable);

int32_t catalogGetUserAuth(SCatalog* pCtg, SRequestConnInfo* pConn, const char* user, SGetUserAuthRsp* pRes);

int32_t catalogRefreshUserAuth(SCatalog* pCtg, SRequestConnInfo* pConn, const char* user);

int32_t catalogAsyncUpdateDbTsmaVersion(SCatalog* pCtg, int32_t tsmaVersion, const char* dbFName, int64_t dbId);

int32_t ctgHashValueComp(void const* lp, void const* rp);

/**
 * Federated query: external source cache management.
 *
 * catalogRemoveExtSource  -  invalidate a single external source and all of its
 *   cached table schemas from the catalog cache (enqueues a cache-write op).
 *
 * catalogUpdateExtSourceCapability  -  store connector-probed pushdown flags for
 *   a source so subsequent planner calls can read them without re-probing.
 *
 * catalogDemoteExtSourceCapability - persist a precise demote entry into the
 *   source capability profile (func/op/clause/type), then enqueue async cache
 *   write on the catalog update thread.
 *
 * catalogClearExtSourceDemotions / catalogClearExtSourceDemoteEntry - clear all
 *   or one specific persisted demotion entry from the source capability profile.
 *
 * catalogGetExtSrcGlobalVer - return the client's currently cached global version
 *   of the ext-source list (0 = unknown/never synced).  Used by heartbeat to tell
 *   mnode which global version the client has.
 *
 * catalogGetExtSrcDdlGen - return the client-local ext-source invalidation
 *   generation.  It is bumped on every local cache invalidation (DDL pre-clear,
 *   post-DDL invalidation, error-driven refresh) and is used by the heartbeat
 *   receive path to reject pushes requested before such an invalidation.
 *
 * catalogUpdateAllExtSources  -  atomically replace the entire ext-source cache with
 *   the pushed list from mnode and record the new global version.  Called when mnode
 *   detects a version mismatch and pushes all sources in the heartbeat response.
 *
 * catalogDisableExtSourceCapabilities - mark all coarse pushdown clauses as
 *   disabled in catalog capability (compat API kept for legacy callers).
 *
 * catalogRestoreExtSourceCapabilities - remove catalog-level demotions for a
 *   source (compat API kept for legacy callers).
 */
int32_t catalogIsExtSource(SCatalog* pCtg, const char* sourceName, bool* pIsExtSource);
int32_t catalogRemoveExtSource(SCatalog* pCtg, const char* sourceName);
int32_t catalogUpdateExtSourceCapability(SCatalog* pCtg, const char* sourceName,
                                         const SExtSourceCapability* pCap, int64_t capFetchedAt);
int32_t catalogGetExtSourceInfo(SCatalog* pCtg, const char* sourceName, SExtSourceInfo** ppInfo);
int32_t catalogSyncGetExtSourceInfo(SCatalog* pCtg, SRequestConnInfo* pConn, const char* sourceName,
                                    SExtSourceInfo** ppInfo);
int32_t catalogSyncGetCqSourceBinding(SCatalog* pCtg, SRequestConnInfo* pConn, const char* sourceName,
                                      SExtSourceInfo** ppInfo);
int32_t catalogGetExtTableMetaFromCache(SCatalog* pCtg, const char* sourceName, const char* dbName,
                                        const char* tableName, SExtTableMeta** ppMeta);
int32_t catalogDemoteExtSourceCapability(SCatalog* pCtg, const char* sourceName,
                                         const SExtCapDemoteSpec* pSpec);
int32_t catalogGetExtSourceCapability(SCatalog* pCtg, const char* sourceName,
                                      SExtSourceCapability* pCap, bool* pFound);
int32_t catalogClearExtSourceDemotions(SCatalog* pCtg, const char* sourceName);
int32_t catalogClearExtSourceDemoteEntry(SCatalog* pCtg, const char* sourceName,
                                         const SExtCapDemoteSpec* pSpec);
int32_t catalogGetExtSrcGlobalVer(SCatalog* pCtg, int64_t* pGlobalVer);
int32_t catalogGetExtSrcDdlGen(SCatalog* pCtg, int64_t* pDdlGen);
int32_t catalogUpdateAllExtSources(SCatalog* pCtg, int64_t globalVer, SArray* pSources);
int32_t catalogDisableExtSourceCapabilities(SCatalog* pCtg, const char* sourceName);
int32_t catalogRestoreExtSourceCapabilities(SCatalog* pCtg, const char* sourceName);

/**
 * Destroy catalog and relase all resources
 */
void catalogDestroy(void);

#ifdef __cplusplus
}
#endif

#endif /*_TD_CATALOG_H_*/
