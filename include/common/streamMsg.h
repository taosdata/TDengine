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

#ifndef TDENGINE_STREAMMSG_H
#define TDENGINE_STREAMMSG_H

#include "tarray.h"
#include "tmsg.h"

// Forward declaration: SExtColTypeMapping is defined in plannodes.h.
// Declared here to avoid a common  ->  nodes layer dependency.
typedef struct SExtColTypeMapping SExtColTypeMapping;
#include "tjson.h"

#ifdef __cplusplus
extern "C" {
#endif

// Forward decl: SSDataBlock is defined in tcommon.h; avoid pulling it in here
// to keep this header light-weight. Consumers that dereference the pointer
// must include "tcommon.h" themselves.
struct SSDataBlock;
typedef struct SSDataBlock SSDataBlock;


typedef enum EStreamTriggerType {
  STREAM_TRIGGER_PERIOD = 0,
  STREAM_TRIGGER_SLIDING,  // sliding is 1 , can not change, because used in doOpenExternalWindow
  STREAM_TRIGGER_SESSION,
  STREAM_TRIGGER_COUNT,
  STREAM_TRIGGER_STATE,
  STREAM_TRIGGER_EVENT,
} EStreamTriggerType;

typedef struct SStreamManualRecalcAttemptId {
  uint64_t chainId;
  uint32_t executionOrdinal;
} SStreamManualRecalcAttemptId;

typedef struct STokenBucket       STokenBucket;

#define COPY_STR(_p) ((_p) ? (taosStrdup(_p)) : NULL)

#define BIT_FLAG_MASK(n)               (1 << n)
#define BIT_FLAG_SET_MASK(val, mask)   ((val) |= (mask))
#define BIT_FLAG_UNSET_MASK(val, mask) ((val) &= ~(mask))
#define BIT_FLAG_TEST_MASK(val, mask)  (((val) & (mask)) != 0)

#define STREAM_WINDOW_PLAN_VERSION         1
#define STREAM_WINDOW_PLAN_FRAME_VERSION   1
#define STREAM_CONTEXT_POLICY_VERSION       1
#define STREAM_CONTEXT_POLICY_FRAME_VERSION 1
#define STREAM_ANCESTOR_CONTEXT_VERSION       3
#define STREAM_ANCESTOR_FRAME_VERSION      1
#define STREAM_FETCH_RESET_MODE_FRAME_VERSION 1
#define STREAM_TWO_PASS_RESCAN_FRAME_VERSION  1
#define STREAM_RUNNER_FETCH_FRAME_VERSION     1
#define STREAM_PREV_WINDOW_FRAME_VERSION      1
#define STREAM_READER_FETCH_ID_FRAME_VERSION   1
#define STREAM_READER_FETCH_ID_FRAME_MAGIC     UINT32_C(0x4e575246)
#define STREAM_READER_GROUP_MODE_FRAME_VERSION 1
#define STREAM_READER_DIMENSION_BATCH_FRAME_VERSION 1
#define STREAM_RUNNER_EOG_BATCH_FRAME_VERSION  1
#define STREAM_EXTERNAL_WINDOW_PREV_FRAME_VERSION 1
#define STREAM_RUNNER_FETCH_BATCH_VERSION      1
#define STREAM_RUNNER_EOG_BATCH_MAX            64
#define STREAM_READER_FETCH_BATCH_VERSION      1
#define STREAM_WINDOW_MAX_LAYERS           8
#define STREAM_NESTED_TRIGGER_ID_LEN       33
#define STREAM_CALC_REQ_MAX_WIN_NUM           40960
#define STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM 100000
#define STREAM_WINDOW_PLAN_FRAME_MAGIC     UINT32_C(0x4e57504c)
#define STREAM_CONTEXT_POLICY_FRAME_MAGIC   UINT32_C(0x4e574350)
#define STREAM_ANCESTOR_FRAME_MAGIC        UINT32_C(0x4e574354)
#define STREAM_FETCH_RESET_MODE_FRAME_MAGIC   UINT32_C(0x4e574652)
#define STREAM_TWO_PASS_RESCAN_FRAME_MAGIC    UINT32_C(0x4e575052)
#define STREAM_PREV_WINDOW_FRAME_MAGIC        UINT32_C(0x4e575056)
#define STREAM_READER_GROUP_MODE_FRAME_MAGIC   UINT32_C(0x4e57474d)
#define STREAM_READER_DIMENSION_BATCH_FRAME_MAGIC   UINT32_C(0x4e574442)
#define STREAM_RUNNER_EOG_BATCH_FRAME_MAGIC    UINT32_C(0x4e575242)
#define STREAM_EXTERNAL_WINDOW_PREV_FRAME_MAGIC UINT32_C(0x4e574550)
#define STREAM_EXT_PREFILTER_AST_FRAME_MAGIC  UINT32_C(0x4e574541)
#define STREAM_EXT_PREFILTER_AST_FRAME_VERSION 1
#define STREAM_DERIVATIVE_LOG_FRAME_MAGIC       UINT32_C(0x4e57444c)
#define STREAM_DERIVATIVE_LOG_FRAME_VERSION     1
#define STREAM_DERIVATIVE_CONFIG_FRAME_VERSION  2
#define STREAM_OPTION_FLUSH_ON_OUTER_CLOSE BIT_FLAG_MASK(4)
#define STREAM_OPTION_NESTED_WINDOW_PLAN   BIT_FLAG_MASK(5)
#define STREAM_OPTION_TIME_CONFIG_PRESENT     BIT_FLAG_MASK(6)
#define STREAM_OPTION_DERIVATIVE_TAG          BIT_FLAG_MASK(7)
#define STREAM_OPTION_TIME_ALIGN                    BIT_FLAG_MASK(8)
#define STREAM_OPTION_OUTPUT_NEEDS_TRIGGER_VALUES   BIT_FLAG_MASK(9)
#define STREAM_OPTION_PRECREATE_OUTPUT_ANALYZED     BIT_FLAG_MASK(10)
#define STREAM_OPTION_OUTPUT_NEEDS_GROUP_VALUES     BIT_FLAG_MASK(11)
#define STREAM_OPTION_TSMA                          BIT_FLAG_MASK(12)
#define STREAM_OPTION_TRIGGER_SOURCE_COLS           BIT_FLAG_MASK(13)
#define STREAM_OPTION_CALC_READ_VGROUPS             BIT_FLAG_MASK(14)
// Set on a trigger/runner deploy entry that must carry a notification record in the heartbeat
// response deploy extension. A set bit with no record rejects the whole response.
#define STREAM_OPTION_NOTIFY_PERSIST                BIT_FLAG_MASK(15)
#define STREAM_TIME_ALIGN_FRAME_MAGIC               UINT32_C(0x4e575441)
#define STREAM_TIME_ALIGN_FRAME_VERSION             1
#define STREAM_RESULT_ADMISSION_FRAME_MAGIC         UINT32_C(0x4e575241)
#define STREAM_RESULT_ADMISSION_VERSION             1
#define STREAM_RESULT_ADMISSION_TIMEOUT_MS          5000
#define STREAM_VTABLE_RETRY_PROGRESS_FRAME_MAGIC    UINT32_C(0x4e575652)
#define STREAM_VTABLE_RETRY_PROGRESS_FRAME_VERSION  1
#define STREAM_CREATE_GROUPS_FRAME_MAGIC            UINT32_C(0x43524750)
#define STREAM_CREATE_GROUPS_FRAME_VERSION          1
#define STREAM_CREATE_TABLE_BATCH_SIZE              500
#define STREAM_COUNT_WINDOW_DEF_FRAME_MAGIC         UINT32_C(0x4e574357)
#define STREAM_COUNT_WINDOW_DEF_FRAME_VERSION       1
// Negative marker that cannot collide with a WAL version. Empty WAL responses
// append [marker, replayStartVer] only when restart replay was resolved.
#define STREAM_WAL_EMPTY_REPLAY_MARKER INT64_MIN

typedef enum EStreamRunnerFetchType {
  STREAM_RUNNER_FETCH_LEGACY = 0,
  STREAM_RUNNER_FETCH_DATA = 1,
  STREAM_RUNNER_FETCH_EOG = 2,
  STREAM_READER_FETCH_BATCH = 3,
  STREAM_RUNNER_FETCH_BATCH = 4,
} EStreamRunnerFetchType;

typedef struct {
  int8_t       type;
  uint64_t     baseGId;
  SSDataBlock* pBlock;  // owned for DATA, NULL for EOG
} SStreamReaderFetchItem;

/** Decodes an exact Reader batch payload. The returned array owns all DATA blocks. */
int32_t tDecodeStreamReaderFetchBatch(const void* pData, int32_t len, SArray** ppItems);
void    tDestroyStreamReaderFetchItem(void* pItem);

typedef struct SStreamRunnerFetchFrame {
  EStreamRunnerFetchType type;
  uint64_t               baseGId;
  SArray*                pLineage;  // owned SArray<int64_t>, DATA only
} SStreamRunnerFetchFrame;

int32_t tSerializeSStreamRunnerFetchFrame(void* buf, int32_t bufLen, const SStreamRunnerFetchFrame* pFrame);
/**
 * pFrame must be zero-initialized or initialized by a previous call to this function. Any owned state is released
 * before decoding, and pFrame is left empty on failure.
 */
int32_t tDeserializeSStreamRunnerFetchFrame(const void* buf, int32_t bufLen, SStreamRunnerFetchFrame* pFrame);
int32_t tValidateSStreamRunnerFetchFrame(const SStreamRunnerFetchFrame* pFrame, int64_t rows);
void    tDestroySStreamRunnerFetchFrame(SStreamRunnerFetchFrame* pFrame);

/** Owns at most one DATA block with its lineage, followed by EOG gids. */
typedef struct SStreamRunnerFetchBatch {
  SSDataBlock*            pBlock;
  SStreamRunnerFetchFrame dataFrame;
  SArray*                 pEogGids;  // owned SArray<uint64_t>
} SStreamRunnerFetchBatch;

int32_t tValidateSStreamRunnerFetchBatch(const SStreamRunnerFetchBatch* pBatch);
int32_t tSerializeSStreamRunnerFetchBatch(void* buf, int32_t bufLen, const SStreamRunnerFetchBatch* pBatch);
/** pBatch must be initialized; prior owned state is released, and any decode failure leaves it empty. */
int32_t tDeserializeSStreamRunnerFetchBatch(const void* buf, int32_t bufLen, SStreamRunnerFetchBatch* pBatch);
void    tDestroySStreamRunnerFetchBatch(SStreamRunnerFetchBatch* pBatch);

#define PLACE_HOLDER_NONE             0
#define PLACE_HOLDER_PREV_TS          BIT_FLAG_MASK(0)
#define PLACE_HOLDER_CURRENT_TS       BIT_FLAG_MASK(1)
#define PLACE_HOLDER_NEXT_TS          BIT_FLAG_MASK(2)
#define PLACE_HOLDER_WSTART           BIT_FLAG_MASK(3)
#define PLACE_HOLDER_WEND             BIT_FLAG_MASK(4)
#define PLACE_HOLDER_WDURATION        BIT_FLAG_MASK(5)
#define PLACE_HOLDER_WROWNUM          BIT_FLAG_MASK(6)
#define PLACE_HOLDER_PREV_LOCAL       BIT_FLAG_MASK(7)
#define PLACE_HOLDER_NEXT_LOCAL       BIT_FLAG_MASK(8)
#define PLACE_HOLDER_LOCALTIME        BIT_FLAG_MASK(9)
#define PLACE_HOLDER_PARTITION_IDX    BIT_FLAG_MASK(10)
#define PLACE_HOLDER_PARTITION_TBNAME BIT_FLAG_MASK(11)
#define PLACE_HOLDER_PARTITION_ROWS   BIT_FLAG_MASK(12)
#define PLACE_HOLDER_GRPID                BIT_FLAG_MASK(13)
#define PLACE_HOLDER_IDLE_START           BIT_FLAG_MASK(14)
#define PLACE_HOLDER_IDLE_END             BIT_FLAG_MASK(15)
#define PLACE_HOLDER_ROLLUP_TAG           BIT_FLAG_MASK(16)
#define PLACE_HOLDER_ROLLUP_TBCOUNT       BIT_FLAG_MASK(17)
#define PLACE_HOLDER_EVENT_CONDITION_PATH BIT_FLAG_MASK(18)
#define PLACE_HOLDER_PREV_WSTART          BIT_FLAG_MASK(19)
#define PLACE_HOLDER_PREV_WEND            BIT_FLAG_MASK(20)

#define CREATE_STREAM_FLAG_NONE                     0
#define CREATE_STREAM_FLAG_TRIGGER_VIRTUAL_STB      BIT_FLAG_MASK(0)
// Bit 1: this stream references at least one EXTERNAL SOURCE table
// (trigger and/or calc). Set by taosc in buildCreateStreamReq when
// pExtSourceNames is non-empty. mnode uses this as a fast hint to skip
// full plan traversal; SCAN_TYPE_EXTERNAL detection in pStream->plan
// remains the source of truth. See DS Sec 6.1.1 / Sec 6.1.2.
#define CREATE_STREAM_FLAG_REF_EXT_SOURCE           BIT_FLAG_MASK(1)

typedef enum EStreamPlaceholder {
  SP_NONE = 0,
  SP_CURRENT_TS = 1,
  SP_WSTART,
  SP_WEND,
  SP_WDURATION,
  SP_WROWNUM,
  SP_LOCALTIME,
  SP_PARTITION_IDX,
  SP_PARTITION_TBNAME,
  SP_PARTITION_ROWS
} EStreamPlaceholder;

typedef struct SStreamOutCol {
  void*     expr;
  SDataType type;
} SStreamOutCol;

void destroySStreamOutCols(void* p);
typedef struct SSessionTrigger {
  int16_t slotId;
  int64_t sessionVal;
} SSessionTrigger;

// Sentinel value in deploy msg binary encoding to distinguish v2 (multi-slot)
// from v1 (single-slot) state window format. Must not collide with any valid
// slotId value; -1 is reserved for expression keys, so we use -2.
#define STATE_WIN_SLOT_SENTINEL_V2  ((int16_t)-2)

typedef struct SStateWinTrigger {
  SArray* pSlotIds;  // SArray<int16_t>
  int16_t extend;
  void*   zeroth;  // serialized nodelist
  int32_t trueForType;
  int32_t trueForCount;
  int64_t trueForDuration;
  col_id_t trueForDurationTagColId;  // 0 = use trueForDuration literal; otherwise PARTITION BY tag
  col_id_t trueForCountTagColId;     // 0 = use trueForCount literal; otherwise PARTITION BY tag
  void*   expr;  // serialized nodelist
  int32_t startTrueForType;
  int32_t startTrueForCount;
  int64_t startTrueForDuration;
  int32_t endTrueForType;
  int32_t endTrueForCount;
  int64_t endTrueForDuration;
} SStateWinTrigger;

typedef struct SSlidingTrigger {
  int8_t  intervalUnit;
  int8_t  slidingUnit;
  int8_t  offsetUnit;
  int8_t  soffsetUnit;
  int8_t  precision;
  int64_t interval;
  int64_t offset;
  int64_t sliding;
  int64_t soffset;
  int8_t  overlap;
} SSlidingTrigger;

typedef struct SEventTrigger {
  void*   startCond;
  void*   endCond;
  int32_t trueForType;
  int32_t trueForCount;
  int64_t trueForDuration;
  // start condition consecutive-streak limit (0 = no limit)
  int32_t startTrueForType;
  int32_t startTrueForCount;
  int64_t startTrueForDuration;
  // end condition consecutive-streak limit (0 = no limit)
  int32_t endTrueForType;
  int32_t endTrueForCount;
  int64_t endTrueForDuration;
  col_id_t trueForDurationTagColId;       // 0 = use trueForDuration literal
  col_id_t startTrueForDurationTagColId;  // 0 = use startTrueForDuration literal
  col_id_t endTrueForDurationTagColId;    // 0 = use endTrueForDuration literal
  col_id_t trueForCountTagColId;          // 0 = use trueForCount literal
  col_id_t startTrueForCountTagColId;     // 0 = use startTrueForCount literal
  col_id_t endTrueForCountTagColId;       // 0 = use endTrueForCount literal
} SEventTrigger;

typedef struct SCountTrigger {
  int64_t countVal;
  int64_t sliding;
  void*   condCols;
} SCountTrigger;

typedef struct SPeriodTrigger {
  char    periodUnit;
  char    offsetUnit;
  int8_t  precision;
  int64_t period;
  int64_t offset;
} SPeriodTrigger;

typedef union {
  SSessionTrigger  session;
  SStateWinTrigger stateWin;
  SSlidingTrigger  sliding;
  SEventTrigger    event;
  SCountTrigger    count;
  SPeriodTrigger   period;
} SStreamTrigger;

/** PREV output rule; source columns and timestamp contributors are independent. */
typedef struct SStreamTimeAlignColumn {
  col_id_t  srcColId;
  SDataType type;
  char      outName[TSDB_COL_NAME_LEN];
  bool      hasSpan;
  int64_t   amount;
  int8_t    unit;
} SStreamTimeAlignColumn;

typedef struct SStreamTimeAlignSpec {
  bool    outputRaw;
  int8_t  precision;
  SArray* pRowsetColIds;  // unique virtual source column IDs
  SArray* pColumns;       // complete SStreamTimeAlignColumn definitions
  char*   timezone;
} SStreamTimeAlignSpec;

typedef struct SStreamTimeConfig {
  char   timezone[TD_TIMEZONE_LEN];
  int8_t firstDayOfWeek;
} SStreamTimeConfig;

typedef struct {
  int16_t tsSlotId;
  int16_t pkSlotId;
  int16_t eventStartSlotId;
  int16_t eventEndSlotId;
  SArray* pConditionSlotIds;
} SStreamWindowLayerInputSpec;

typedef struct {
  int8_t                      triggerType;
  char                        name[TSDB_TABLE_NAME_LEN];
  int64_t                     placeholderMask;
  SStreamWindowLayerInputSpec input;
  SStreamTrigger              trigger;
} SStreamWindowLayerSpec;

typedef struct {
  int32_t version;
  SArray* pLayers;
} SStreamWindowPlan;

typedef struct {
  int32_t layerIndex;
  int8_t  triggerType;
  TSKEY   openingTs;
  int64_t nativeDiscriminator;
} SScopeInstanceId;

typedef struct {
  SArray* pScopes;
} SWindowLineage;

typedef struct {
  int64_t        gid;
  SWindowLineage lineage;
} SStreamCacheScope;

typedef struct {
  int64_t        gid;
  SWindowLineage lineage;
  int8_t         triggerType;
  TSKEY          openingTs;
  int64_t        nativeDiscriminator;
} SLeafInstanceId;

typedef union {
  struct {
    TSKEY prevTs;
    TSKEY currentTs;
    TSKEY nextTs;
  } sliding;
  struct {
    TSKEY   start;
    TSKEY   end;
    int64_t duration;
    int64_t rownum;
    TSKEY   prevStart;
    TSKEY   prevEnd;
    bool    hasPrevWindow;
  } window;
} SWindowAncestorValues;

typedef struct {
  int32_t               layerIndex;
  int8_t                triggerType;
  int64_t               placeholderMask;
  SWindowAncestorValues values;
} SWindowAncestorSnapshot;

typedef struct {
  int32_t         paramIndex;
  SLeafInstanceId leafIdentity;
  SArray*         pSnapshots;
} SStreamAncestorParamContext;

typedef struct {
  int32_t           vgId;
  int32_t           readInfoIndex;
  SStreamCacheScope scope;
} SStreamReadScopeBinding;

typedef struct {
  SArray* pParamContexts;
  SArray* pReadScopeBindings;
  SSHashObj* pParamIndex;
} SStreamAncestorContext;

typedef enum {
  STREAM_CONTEXT_POLICY_NONE = 0,
  STREAM_CONTEXT_POLICY_ANCESTOR = 1,
} EStreamContextPolicy;

typedef struct {
  int64_t gid;
  int32_t paramIndex;
  int8_t  contextPolicy;
} SStreamContextPolicyEntry;

typedef struct {
  SArray* pEntries;
} SStreamContextPolicy;

typedef struct SStreamContextFrames {
  int32_t                       size;
  void*                         pData;
  const SStreamContextPolicy*   pContextPolicy;    // borrowed identity anchor
  const SStreamAncestorContext* pAncestorContext;  // borrowed identity anchor
  SArray*                       pPolicyRefs;
  SArray*                       pParamRefs;
  SArray*                       pBindingRefs;
} SStreamContextFrames;

typedef struct SStreamPreparedFetchContext  SStreamPreparedFetchContext;
typedef struct SStreamFetchContextSelection SStreamFetchContextSelection;

typedef struct {
  bool    isExtTrigger;
  bool    hasCompositePrimaryKey;
  bool    isSuperTable;
  bool    partitionByTbname;
  bool    partitionByTag;
  bool    hasRollup;
  bool    deleteRecalc;
  bool    ignoreNoDataTrigger;
  bool    flushOnOuterClose;
  int64_t eventTypes;
} SStreamWindowPlanValidationCtx;

typedef struct {
  SArray* vgList;  // vgId, SArray<int32>
  int8_t  readFromCache;
  void*   scanPlan;
  // Per-scan external-source identity (federated calc). Empty for non-ext scans
  // and for streams created before this field existed (single-source fallback).
  // Lets the mnode bind each calc reader to the RIGHT source/table when a calc
  // query JOINs multiple external tables/sources. tsColumn cannot be recovered
  // from the serialized scanPlan (pExtMeta is runtime-only), so it is carried here.
  char    sourceName[TSDB_EXT_SOURCE_NAME_LEN];  // owning external source name
  char    extTable[TSDB_TABLE_NAME_LEN];         // remote table this scan reads
  char    tsColumn[TSDB_COL_NAME_LEN];           // resolved ts column for this table
} SStreamCalcScan;

// NOTIFY_PERSIST configuration carried by the create-stream request and by the persisted
// stream definition. enabled == 0 means the feature is off and dbFName must stay NULL.
typedef struct SStreamNotifyPersistConfig {
  int8_t enabled;
  char*  dbFName;  // owned, normalized "<acctId>.<db>"
} SStreamNotifyPersistConfig;

// Resolved notification sink identity. dbUid/stbUid/schemaVersion/ctbUid/pSchema are assigned
// once by mnode when the stream is created and must be reused verbatim on restore: rebinding by
// name would silently redirect old rows into a replacement table.
typedef struct SStreamNotifyPersistTarget {
  SStreamNotifyPersistConfig config;
  int64_t         dbUid;
  uint64_t        stbUid;
  int32_t         schemaVersion;
  uint64_t        ctbUid;
  char            ctbName[TSDB_TABLE_NAME_LEN];  // name of ctbUid at assignment time; diagnostics only
  int32_t         vgId;                          // vgroup that owns ctbUid: the task writes straight to it
  SSchemaWrapper* pSchema;  // owned; real column/tag colId, bytes and flags
} SStreamNotifyPersistTarget;

// Validates the config/target pair. Creation (requireIdentity == false) permits zero identities
// because mnode has not assigned them yet; save/deploy and recovery require the full identity
// and schema, so a restored stream cannot silently rebind to a same-named replacement table.
int32_t streamNotifyPersistTargetValidate(const SStreamNotifyPersistTarget* pTarget,
                                          bool                             requireIdentity);
// Deep-copies pSrc into pDst. pDst is left as an empty (cleared) target on failure.
int32_t streamNotifyPersistTargetClone(const SStreamNotifyPersistTarget* pSrc,
                                       SStreamNotifyPersistTarget*       pDst);
// Releases the owned members of pTarget and zeroes it. Safe on a NULL or cleared target.
void streamNotifyPersistTargetClear(SStreamNotifyPersistTarget* pTarget);



// Deploy-time identity of one task. A taskId or stream name alone cannot address a deploy:
// only the (streamId, taskId, seriousId, type) tuple identifies one concrete task instance.
typedef struct SStreamNotifyPersistTaskKey {
  int64_t streamId;
  int64_t taskId;
  int64_t seriousId;
  int8_t  taskType;  // EStreamTaskType
} SStreamNotifyPersistTaskKey;

// One notification record of the heartbeat-response deploy extension: which task owns it, the
// protocol version it was written with, and the fully resolved sink it must write to.
typedef struct SStreamNotifyPersistDeploy {
  SStreamNotifyPersistTaskKey key;
  int16_t                     protocolVersion;
  SStreamNotifyPersistTarget  target;  // owned
} SStreamNotifyPersistDeploy;

void tFreeSStreamNotifyPersistDeploy(void* param);

// Encodes the deploy extension as one length-bounded tail frame: magic, version, payload length
// and a record array. Nothing is written when pDeploys is NULL or empty.
int32_t tEncodeStreamNotifyPersistFrame(SEncoder* pEncoder, const SArray* pDeploys);
// Binds every decoded record to exactly one task that declared the requirement. A task that
// declared the requirement without a record, a duplicate record, a record for an undeclared or
// unknown task, and a type mismatch all reject the whole deploy list.
int32_t tBindStreamNotifyPersistDeploys(const SArray* pStreamList, SArray* pDeploys);

typedef struct SCMCreateStreamReq {
  char*   name;         // full name
  int64_t streamId;
  char*   sql;

  char*   streamDB;    // db full name
  char*   triggerDB;   // db full name
  char*   outDB;       // db full name
  SArray* calcDB;      // char*, db full name

  char* triggerTblName;  // table name
  char* outTblName;      // table name

  int8_t igExists;
  int8_t triggerType;
  int8_t igDisorder;
  int8_t deleteReCalc;
  int8_t deleteOutTbl;
  int8_t fillHistory;
  int8_t fillHistoryFirst;
  int8_t calcNotifyOnly;
  int8_t lowLatencyCalc;
  int8_t igNoDataTrigger;
  int8_t enableMultiGroupCalc;

  // notify options
  SArray* pNotifyAddrUrls;
  int32_t notifyEventTypes;
  int32_t addOptions;
  int8_t  notifyHistory;

  // Notification persistence: the user database that receives the notification copies.
  // notifyDb is the normalized "<acctId>.<db>" full name owned by this request; the object
  // identity below is filled by mnode (client values are never trusted) and becomes required
  // when the stream is restored or redeployed.
  int8_t   notifyPersist;
  char*    notifyDb;
  int64_t  notifyDbUid;
  uint64_t notifyStbSuid;
  int32_t  notifyStbSver;
  int32_t  notifyStbColVer;
  uint64_t notifyCtbUid;
  int32_t  notifyVgId;  // vgroup that owns notifyCtbUid, resolved by mnode in the create transaction

  void*          triggerFilterCols;     // nodelist of SColumnNode
  void*          triggerCols;           // nodelist of SColumnNode
  void*          partitionCols;         // nodelist of SColumnNode (user PARTITION BY + injected duration tags for fetch)
  void*          durationTagCols;       // duration/count tags injected for fetch only (not user PARTITION BY)
  void*          derivativeTagCols;     // referenced DERIVATIVE unit tags; schema dependency only
  void*          rollupTagCols;         // serialized SNodeList* of SColumnNode; NULL = not rollup
  SArray*        outCols;               // array of SFieldWithOptions
  SArray*        outStbFullCols;        // full out stb columns when outStbExists
  SArray*        outStbFullColCids;      // colIds for outStbFullCols
  SArray*        outTags;               // array of SFieldWithOptions
  int64_t        maxDelay;              // precision is ms
  col_id_t       maxDelayTagColId;      // 0 = use maxDelay literal; otherwise PARTITION BY duration tag
  int64_t        fillHistoryStartTime;  // precision same with triggerDB, INT64_MIN for no value specified
  int64_t        watermark;             // precision same with triggerDB
  int64_t        expiredTime;           // precision same with triggerDB
  int64_t        idleTimeoutMs;         // idle timeout in milliseconds (0 = disabled)
  SStreamTrigger trigger;

  int8_t   triggerTblType;
  uint64_t triggerTblUid;  // uid
  uint64_t triggerTblSuid; // suid
  uint8_t  triggerPrec;
  int8_t   vtableCalc;     // virtual table calc exits
  int8_t   outTblType;
  int8_t   outStbExists;
  uint64_t outStbUid;
  int32_t  outStbSversion;
  int64_t  eventTypes;
  int64_t  flags;
  int64_t  tsmaId;
  int64_t  placeHolderBitmap;
  int16_t  calcTsSlotId;  // only used when using %%trows
  int16_t  triTsSlotId;
  int16_t  calcPkSlotId;  // only used when using %%trows
  int16_t  triPkSlotId;

  // only for (virtual) child table and normal table
  int32_t triggerTblVgId;
  int32_t outTblVgId;

  // reader part
  void*   triggerScanPlan;   // block include all
                             // preFilter<>triggerPrevFilter/partitionCols<>subTblNameExpr+tagValueExpr/triggerCols<>triggerCond/calcRows
  SArray* calcScanPlanList;  // for calc action, SArray<SStreamCalcScan>

  // trigger part
  int8_t  triggerHasPF;       // Since some filter will be processed in trigger's reader, triggerPrevFilter will be NULL.
                              // Use this flag to mark whether trigger has preFilter.
  void*   triggerPrevFilter;  // filter for trigger table

  // runner part
  int32_t numOfCalcSubplan;
  void*   calcPlan;        // for calc action
  void*   subTblNameExpr;
  void*   tagValueExpr;
  SArray* forceOutCols;  // array of SStreamOutCol, only available when forceOutput is true
  SArray* colCids;       // array of SStreamCidCol, only available when colCids is not empty
  SArray* tagCids;       // array of SStreamCidTag, only available when tagCids is not empty
  int8_t  nodelayCreateSubtable;  // 1 = create sub-tables at stream create time; 0 = default
  SStreamTimeConfig timeConfig;

  // Federated query: external source trigger / calc reader specs.
  // Built by parser (Pt A4) when the stream references any EXTERNAL SOURCE
  // table. Each element is SStreamExtTriggerSpec*. encryptedPassword left
  // zero on the taosc side; mnode fills it from sdb (P1 B2). Serialized as
  // a 14-field TLV section appended to tSerializeSCMCreateStreamReq
  // (P1 B6 / Pt A6); old mnodes safely skip the trailing unknown TLV.
  int32_t numOfExtSpecs;
  SArray* extSpecs;
  SStreamWindowPlan* pWindowPlan;
  SStreamTimeAlignSpec* pTimeAlign;

  // batch-meta-txn (stream phase 2): owning txn, 0 = not in a txn. Encoded in the
  // outer frame of tSerializeSCMCreateStreamReq, NOT in the JSON body, because the
  // JSON body is what gets persisted into SDB as part of SStreamObj.pCreate - a
  // txnId baked in there would outlive the txn. The authoritative persisted copy
  // is SStreamObj.txnId.
  txn_id_t txnId;

  // Virtual trigger columns whose referenced entities drive window input.
  SArray* triggerSourceColIds;  // SArray<col_id_t>

  // batch-meta-txn (stream phase 2): 1 when the INTO target already exists, whatever
  // its type. Needed because outStbExists above is only set for an existing SUPER
  // table - translateStreamOutTable leaves it 0 for an existing NORMAL table - so it
  // cannot answer "does the target exist?". The txn path must not try to create an
  // existing table: unlike the non-txn path it does not honour TD_CREATE_IF_NOT_EXISTS
  // (vnodeSvr.c takes metaCreateTable2's return code as final when txnId != 0), so the
  // CREATE STREAM would fail with TABLE_ALREADY_EXIST inside a txn while succeeding
  // outside one. Encoded in the outer frame, same reasoning as txnId above.
  int8_t outTblExists;
  char charset[TD_CHARSET_LEN];
  uint64_t outTableUid;  // Identity of an existing INTO target at compilation.
  char parseDb[TSDB_DB_NAME_LEN];  // Original default database for unqualified references.
} SCMCreateStreamReq;

// Builds the deploy-time notification target from the values mnode assigned when the stream was
// created. The row layout is passed in so the caller stays the single owner of the notify table
// definition; the wrapper takes a copy, and its version is the schema version rows are encoded
// with. ctbName is the name mnode gave the assigned child table, kept for diagnostics only: every
// write addresses the table by uid and vgroup, never by name. A disabled feature builds an empty
// target, and a feature enabled without its assigned identity is rejected instead of producing a
// target that can never persist.
int32_t streamNotifyPersistTargetBuildDeploy(const SCMCreateStreamReq* pCreate, const char* ctbName,
                                             const SSchema* pCols, int32_t numOfCols,
                                             SStreamNotifyPersistTarget* pTarget);

typedef enum SStreamMsgType {
  STREAM_MSG_START,
  STREAM_MSG_UNDEPLOY,
  STREAM_MSG_ORIGTBL_READER_INFO,
  STREAM_MSG_UPDATE_RUNNER,
  STREAM_MSG_USER_RECALC,
  STREAM_MSG_RUNNER_ORIGTBL_READER,
  STREAM_MSG_EXT_ORIGTBL_READER_INFO,
  STREAM_MSG_EXT_SOURCE_IDENTITY_INFO,
  STREAM_MSG_MIXED_ORIGTBL_READER_INFO,
} SStreamMsgType;

typedef struct SStreamMsg {
  SStreamMsgType msgType;
} SStreamMsg;

int32_t tEncodeSStreamMsg(SEncoder* pEncoder, const SStreamMsg* pMsg);
int32_t tDecodeSStreamMsg(SDecoder* pDecoder, SStreamMsg* pMsg);

typedef struct SStreamStartTaskMsg {
  SStreamMsg header;
} SStreamStartTaskMsg;

int32_t tEncodeSStreamStartTaskMsg(SEncoder* pEncoder, const SStreamStartTaskMsg* pMsg);
int32_t tDecodeSStreamStartTaskMsg(SDecoder* pDecoder, SStreamStartTaskMsg* pMsg);

enum {
  STREAM_RELOAD_OBSERVE = 1,
  STREAM_RELOAD_ARM,
  STREAM_RELOAD_CLOSED,
  STREAM_RELOAD_RESTORED,
  STREAM_RELOAD_DRAIN_CANDIDATE,
  STREAM_RELOAD_VERIFY_START,
  STREAM_RELOAD_THAW,
  STREAM_RELOAD_VERIFY_STOP,
  STREAM_RELOAD_PREPARE_TRIGGER,
  STREAM_RELOAD_VALIDATE_CHECKPOINT,
  STREAM_RELOAD_VERIFY_RECOVERY,
  STREAM_RELOAD_VERIFY_CANDIDATE_STOP,
};

typedef enum {
  STREAM_RELOAD_WAIT_UNKNOWN,
  STREAM_RELOAD_WAIT_TASK,
  STREAM_RELOAD_WAIT_CHECKPOINT,
  STREAM_RELOAD_WAIT_VERSION,
  STREAM_RELOAD_WAIT_RECOVERY,
  STREAM_RELOAD_WAIT_FROZEN,
  STREAM_RELOAD_WAIT_ACTIVE_WORK,
  STREAM_RELOAD_WAIT_INSTANCE,
  STREAM_RELOAD_WAIT_TASK_STATUS,
  STREAM_RELOAD_WAIT_TASK_FAILED,
  STREAM_RELOAD_WAIT_CHECKPOINT_FAILED,
  STREAM_RELOAD_WAIT_RECOVERY_WAL,
  STREAM_RELOAD_WAIT_RECOVERY_WINDOW,
  STREAM_RELOAD_WAIT_WAL_REPLY,
  STREAM_RELOAD_WAIT_EXT_REPLY,
  STREAM_RELOAD_WAIT_GROUP_REPLY,
  STREAM_RELOAD_WAIT_MGMT_REPLY,
  STREAM_RELOAD_WAIT_CHECKPOINT_DRAIN,
  STREAM_RELOAD_WAIT_TIME_ALIGN_SEED,
} EStreamReloadWaitReason;

typedef struct {
  int64_t streamId;
  int64_t taskId;
  int64_t seriousId;
  int64_t operation;
  int32_t transaction;
  int32_t version;
  int8_t  mode;
} SStreamReloadProbe;

int32_t tSerializeStreamReloadProbe(void* buf, int32_t len, const SStreamReloadProbe* probe);
int32_t tDeserializeStreamReloadProbe(const void* buf, int32_t len, SStreamReloadProbe* probe);

typedef struct SStreamUndeployTaskMsg {
  SStreamMsg header;
  int8_t     doCheckpoint;
  int8_t     doCleanup;
} SStreamUndeployTaskMsg;

int32_t tEncodeSStreamUndeployTaskMsg(SEncoder* pEncoder, const SStreamUndeployTaskMsg* pMsg);
int32_t tDecodeSStreamUndeployTaskMsg(SDecoder* pDecoder, SStreamUndeployTaskMsg* pMsg);

void tFreeSStreamMgmtRsp(void* param);

typedef enum {
  STREAM_STATUS_UNDEPLOYED = 0,
  STREAM_STATUS_INIT = 1,
  STREAM_STATUS_RUNNING,
  STREAM_STATUS_STOPPED,
  STREAM_STATUS_FAILED,
  STREAM_STATUS_DROPPING,
} EStreamStatus;

static const char* gStreamStatusStr[] = {"Undeployed", "Idle", "Running", "Stopped", "Failed", "Dropping"};

typedef enum EStreamTaskType {
  STREAM_READER_TASK = 0,
  STREAM_TRIGGER_TASK,
  STREAM_RUNNER_TASK,
} EStreamTaskType;

static const char* gStreamTaskTypeStr[] = {"Reader", "Trigger", "Runner"};

// Bounds-checked accessors for the static stream enum string tables.
// type/status may be supplied on the wire (e.g. a forged stream heartbeat) and,
// if out of range, would index far past the end of the table and either crash the
// mnode (reading an invalid pointer as a C string) or leak adjacent memory via
// SHOW STREAM TASKS (CWE-129: Improper Array Index Validation). These helpers
// always stay within the table and return a fixed fallback string instead.
static inline const char* mndStreamTaskTypeStr(int32_t type) {
  if (type < STREAM_READER_TASK || type > STREAM_RUNNER_TASK) {
    return "UnknownTaskType";
  }
  return gStreamTaskTypeStr[type];
}

static inline const char* mndStreamStatusStr(int32_t status) {
  int32_t n = (int32_t)(sizeof(gStreamStatusStr) / sizeof(gStreamStatusStr[0]));
  if (status < STREAM_STATUS_UNDEPLOYED || status >= n) {
    return "UnknownStatus";
  }
  return gStreamStatusStr[status];
}

/* External source trigger spec, carried for each EXT reader task in
 * SCMCreateStreamReq.extSpecs (SArray<SStreamExtTriggerSpec*>)  -  this is the
 * sole persisted home; SStreamObj itself does not keep a separate copy.
 * Serialized as JSON via extTriggerSpecToJson/jsonToExtTriggerSpec
 * (streamJson.c). See DS section 6.2.1 for the full field semantics. */
typedef struct SStreamExtTriggerSpec {
  char        sourceName[TSDB_EXT_SOURCE_NAME_LEN];  // External source name
  int8_t      sourceType;                            // EExtSourceType (tmsg.h:225): MySQL/PostgreSQL/InfluxDB/TDengine.
                                                     // Required by streamReaderExt.c to dispatch the driver-specific
                                                     // SQL builder and (for InfluxDB) the N=64 uid OR-grouping loop.
                                                     // Added in P1 B0 (DS v1.20 flagged the P0 omission).
  char        extDb[TSDB_DB_NAME_LEN];               // Default db under the source (MySQL/InfluxDB)
  char        extSchema[TSDB_EXT_SOURCE_SCHEMA_LEN]; // Default schema (PG only; empty for MySQL/InfluxDB)
  char        extTable[TSDB_TABLE_NAME_LEN];         // External table name
  char        tsColumn[TSDB_COL_NAME_LEN];           // Resolved ts column
  int8_t      precision;                             // Stream trigger table precision for returned timestamp columns
  SArray*     triggerColumns;                        // col names referenced by trigger (SArray<char[TSDB_COL_NAME_LEN]>)
  // Column type mappings for triggerColumns: one SExtColTypeMapping entry per
  // triggerColumns element, in the same order.  Built from SColumnNode.resType
  // in stReaderTaskDeploy and deep-copied into SStreamTriggerReaderInfo.spec.
  // Used by fetchDataForUid to pass typed mappings to extConnectorFetchBlock so
  // the returned SSDataBlock has correctly typed columns (not empty-column fallback).
  SExtColTypeMapping *pColMappings;                  // owned; free with taosMemoryFree
  int32_t             numColMappings;
  // Columns needed by the calc (aggregate) reader: SELECT list of the calc scan plan.
  // Populated from calcCacheScanPlan.pScanCols in stReaderTaskDeploy (EXT path).
  // handleCalcDataPull uses these instead of triggerColumns so that the SQL
  // fetches the correct aggregate-input columns (e.g. SUM(val) needs val, not ts).
  SArray*             calcColumns;                   // SArray<char[TSDB_COL_NAME_LEN]>; owned
  SExtColTypeMapping *pCalcMappings;                 // owned; free with taosMemoryFree
  int32_t             numCalcMappings;
  // WHERE clause (without leading "WHERE") for the CALC reader: derived from the
  // calc SELECT's WHERE clause.  AND-ed into every data-fetch SQL in
  // handleCalcDataPull / extFetchDataBuildSql.  NULL/empty means none.
  // Null-terminated C string; its length is self-describing via strlen.
  char*       prefilter;
  // WHERE clause (without leading "WHERE") for the TRIGGER reader: derived from
  // the PRE_FILTER option in the CREATE STREAM ... TRIGGER ... PRE_FILTER clause.
  // AND-ed into every meta/data-pull SQL in handleLastTsPull,
  // handleMetaPullRelational, handleMetaPullInflux, and fetchDataForUid (trigger
  // path).  NULL/empty means no pre-filter for the trigger reader.
  // Null-terminated C string; its length is self-describing via strlen.
  char*       triggerPrefilter;
  // Serialized AST of the same PRE_FILTER (nodesNodeToString).  InfluxDB 1.8 has
  // no SQL endpoint, so its reader cannot reuse the rendered triggerPrefilter
  // fragment; the AST is rendered to InfluxQL by the 1.8 provider instead.
  // NULL when the stream has no PRE_FILTER.
  char*       triggerPrefilterAst;
  int32_t     tagCondLen;
  char*       tagCondJson;
  // --- Connection snapshot (sized via the SCreateExtSourceReq / SGetExtSourceRsp
  //     field set in tmsg.h:235-248) ---
  char        host[TSDB_EXT_SOURCE_HOST_LEN];        // External source host/IP
  uint16_t    port;                                  // External source port
  char        user[TSDB_EXT_SOURCE_USER_LEN];        // External source user (longer than TDengine usernames)
  uint8_t     encryptedPassword[TSDB_EXT_SOURCE_ENC_PASSWORD_LEN];  // AES-128-CBC ciphertext
  uint64_t    connCfgVersion;                        // Snapshot version of conn params
  char        options[TSDB_EXT_SOURCE_OPTIONS_LEN];  // OPTIONS JSON string (e.g. api_token, protocol)
  int8_t      partitionByTag;                        // 1 = stream uses PARTITION BY on this ext source.
  // 1 = the PARTITION BY / ROLLUP BY list includes a bare tbname reference
  // (either alone -- "PARTITION BY tbname" -- or mixed with explicit tag
  // columns, e.g. "PARTITION BY tag1, tbname, tag2"). Independent of
  // partitionTagCols: tbname forces groupId = uid (finest granularity)
  // regardless of what other tags are also listed, since tbname already
  // determines every tag's value for a given sub-table.
  int8_t      partitionByTbname;
  // PARTITION BY tag column names for InfluxDB group-id derivation and for
  // OUTPUT_SUBTABLE/tags %%n / column-name placeholder resolution
  // (SArray<char[TSDB_COL_NAME_LEN]>; owned; free with taosArrayDestroy).
  // Built with ONE entry per PARTITION BY / ROLLUP BY list item, in the same
  // order. A bare tag stores its column name, a bare tbname stores the
  // INFLUXDB_PARTITION_BY_TBNAME sentinel, and every other expression stores
  // an empty column-name slot paired with its complete serialized AST in
  // partitionTagExprs. This keeps the arrays positionally aligned
  // with the 1-based idx that rewriteTagSubtableExpr (parTranslater.c) bakes
  // into _placeholder_column(idx) and that a literal %%n reference carries
  // directly.
  // Encoding of the partition semantics (consumed by streamReaderExt.c):
  //   partitionByTag==0                                                 -> no PARTITION BY; groupId = hash(measurement)
  //                                                                         single group; partitionTagCols NULL.
  //   partitionByTag==1 && partitionByTbname==1                         -> tbname is in the PARTITION BY list (alone
  //                                                                         -- "PARTITION BY tbname" -- or mixed with
  //                                                                         explicit tag columns, e.g. "PARTITION BY
  //                                                                         host, tbname, region"); groupId = uid
  //                                                                         always. partitionTagCols is NEVER NULL in
  //                                                                         this case: tbname itself always occupies
  //                                                                         a positional slot (the "tbname" sentinel),
  //                                                                         so even a bare "PARTITION BY tbname" (no
  //                                                                         other tags) yields a 1-entry array. This
  //                                                                         is what lets a literal %%1 resolve to the
  //                                                                         sub-table's own synthesized tbname
  //                                                                         instead of being unresolvable. Any real
  //                                                                         tag columns mixed in occupy their own
  //                                                                         positions in the same array and are
  //                                                                         referenceable both by %%n and by name in
  //                                                                         OUTPUT_SUBTABLE/tags.
  //   partitionByTag==1 && partitionByTbname==0 && partitionTagCols set   -> PARTITION BY <tags subset> (no tbname);
  //                                                                      groupId = hash(subset tagset), so multiple
  //                                                                      uids may share one groupId.
  // partitionTagCols is NULL only when the stream has no PARTITION BY list.
  SArray*     partitionTagCols;
  // partitionTagExprs: parallel to partitionTagCols, SAME length whenever
  // non-NULL (NULL overall iff partitionTagCols is NULL). SArray<char*>;
  // owned, nullable heap strings -- free each entry then the array (see
  // taosArrayDestroyP usage for pNotifyAddrUrls for the pattern). Each entry
  // is either "" (bare column or tbname sentinel) or the nodesNodeToString()
  // serialization of the complete PARTITION BY expression. The ext reader
  // deserializes this, binds every referenced tag by column name, and runs
  // vectorized scalarCalculate while preserving the expression's result
  // type. The typed result is used both for groupId hashing
  // (extInitInfluxTagPartition) and for %%n/OUTPUT_SUBTABLE placeholder
  // resolution (handleGroupColValuePull), so the two stay consistent.
  SArray*     partitionTagExprs;
} SStreamExtTriggerSpec;

void    tCleanupSStreamExtTriggerSpec(SStreamExtTriggerSpec* pSpec);
void    tFreeSStreamExtTriggerSpec(SStreamExtTriggerSpec* pSpec);

#define INFLUXDB_PARTITION_BY_TBNAME "__tbname__"
typedef enum SStreamMgmtReqType {
  STREAM_MGMT_REQ_TRIGGER_ORIGTBL_READER = 0,
  STREAM_MGMT_REQ_RUNNER_ORIGTBL_READER,
  STREAM_MGMT_REQ_TRIGGER_EXT_ORIGTBL_READER,
  STREAM_MGMT_REQ_TRIGGER_EXT_SOURCE_IDENTITY,
  STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER,
} SStreamMgmtReqType;

#define STREAM_EXT_ORIGTBL_READER_PROTOCOL_VERSION 2
#define STREAM_EXT_ORIGTBL_READER_MAX_COLUMNS TSDB_MAX_COLUMNS_NON_VIRTUAL
#define STREAM_EXT_SOURCE_IDENTITY_MAX_TAG_COND_LEN TSDB_MAX_JSON_TAG_LEN

typedef struct SStreamExtSourceIdentityReq {
  char    sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  char    schemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char    dbName[TSDB_EXT_SOURCE_DATABASE_LEN];
  char    tableName[TSDB_TABLE_NAME_LEN];
  int32_t tagCondLen;
  char*   tagCondJson;
} SStreamExtSourceIdentityReq;

typedef struct SStreamExtSourceIdentityRsp {
  SStreamExtSourceIdentityReq req;
  int8_t                      sourceType;
  int64_t                     sourceConfigVersion;
  int32_t                     code;
} SStreamExtSourceIdentityRsp;

void    tFreeSStreamExtSourceIdentityReq(SStreamExtSourceIdentityReq* pReq);
void    tFreeSStreamExtSourceIdentityRsp(SStreamExtSourceIdentityRsp* pRsp);
int32_t tCloneSStreamExtSourceIdentityReq(const SStreamExtSourceIdentityReq* pSrc, SStreamExtSourceIdentityReq** ppDst);
int32_t tCloneSStreamExtSourceIdentityRsp(const SStreamExtSourceIdentityRsp* pSrc, SStreamExtSourceIdentityRsp** ppDst);
int32_t tEncodeSStreamExtSourceIdentityReq(SEncoder* pEncoder, const SStreamExtSourceIdentityReq* pReq);
int32_t tDecodeSStreamExtSourceIdentityReq(SDecoder* pDecoder, SStreamExtSourceIdentityReq* pReq);
int32_t tEncodeSStreamExtSourceIdentityRsp(SEncoder* pEncoder, const SStreamExtSourceIdentityRsp* pRsp);
int32_t tDecodeSStreamExtSourceIdentityRsp(SDecoder* pDecoder, SStreamExtSourceIdentityRsp* pRsp);

typedef enum EStreamExtOrigTblReaderCapability {
  STREAM_EXT_ORIGTBL_READER_CAP_CREATE = 1 << 0,
  STREAM_EXT_ORIGTBL_READER_CAP_START = 1 << 1,
  STREAM_EXT_ORIGTBL_READER_CAP_PATCH = 1 << 2,
  STREAM_EXT_ORIGTBL_READER_CAP_RECOVER = 1 << 3,
  STREAM_EXT_ORIGTBL_READER_CAP_GUARDED_DEPLOY = 1 << 4,
} EStreamExtOrigTblReaderCapability;

typedef struct SStreamExtOrigTblReaderIdentity {
  char sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  char dbName[TSDB_EXT_SOURCE_DATABASE_LEN];
  char schemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char tableName[TSDB_TABLE_NAME_LEN];
} SStreamExtOrigTblReaderIdentity;

typedef struct SStreamTaskAddr {
  int64_t taskId;
  int32_t nodeId;
  SEpSet  epset;
} SStreamTaskAddr;

int32_t tDecodeSStreamTaskAddr(SDecoder* pDecoder, SStreamTaskAddr* pMsg);
int32_t tEncodeSStreamTaskAddr(SEncoder* pEncoder, const SStreamTaskAddr* pMsg);

typedef enum EStreamExtOrigTblReaderBindingKind {
  STREAM_EXT_ORIGTBL_READER_BINDING_TRIGGER = 0,
  STREAM_EXT_ORIGTBL_READER_BINDING_CALC = 1,
} EStreamExtOrigTblReaderBindingKind;

typedef struct SStreamExtOrigTblReaderBinding {
  int64_t bindingId;
  int64_t virtualUid;
  int64_t virtualGid;
  int32_t virtualSlot;
  int8_t  kind;  // EStreamExtOrigTblReaderBindingKind
  char    externalColumn[TSDB_COL_NAME_LEN];
  int8_t  expectedType;
  // Declared precision/scale of the virtual column. Only checked for DECIMAL bindings: a remote
  // DECIMAL whose precision/scale changed after the stream was created would otherwise be accepted
  // (same type enum) and silently re-interpret the integer payload under the virtual column's scale.
  int8_t  expectedPrecision;
  int8_t  expectedScale;
  int32_t resultColumnSlot;
} SStreamExtOrigTblReaderBinding;

typedef struct SStreamExtOrigTblReaderResult {
  SStreamExtOrigTblReaderBinding binding;
  int8_t                          actualType;
  int32_t                         code;
} SStreamExtOrigTblReaderResult;

#define STREAM_EXT_ORIGTBL_READER_MAX_BINDINGS \
  ((int32_t)(TSDB_MAX_MSG_SIZE / sizeof(SStreamExtOrigTblReaderResult)))

typedef struct SStreamExtOrigTblReaderReq {
  int64_t                         registryEntryId;
  int64_t                         deploymentGeneration;
  int32_t                         protocolVersion;
  int32_t                         capabilities;
  int8_t                          sourceType;
  int64_t                         sourceConfigVersion;
  SStreamExtOrigTblReaderIdentity identity;
  int32_t                         tagCondLen;
  char                           *tagCondJson;
  SArray*                         bindings;  // SArray<SStreamExtOrigTblReaderBinding>
} SStreamExtOrigTblReaderReq;

typedef struct SStreamExtOrigTblReaderRsp {
  int64_t                         registryEntryId;
  int64_t                         deploymentGeneration;
  int32_t                         protocolVersion;
  int32_t                         capabilities;
  SStreamExtOrigTblReaderIdentity identity;
  SStreamTaskAddr                 readerTaskAddr;
  int32_t                         acceptedTriggerBindingCount;
  int32_t                         acceptedCalcBindingCount;
  int32_t                         code;
  SArray*                         results;  // SArray<SStreamExtOrigTblReaderResult>
} SStreamExtOrigTblReaderRsp;

void    tFreeSStreamExtOrigTblReaderReq(SStreamExtOrigTblReaderReq* pReq);
void    tFreeSStreamExtOrigTblReaderRsp(SStreamExtOrigTblReaderRsp* pRsp);
int32_t tCloneSStreamExtOrigTblReaderReq(const SStreamExtOrigTblReaderReq* pSrc, SStreamExtOrigTblReaderReq** ppDst);
int32_t tCloneSStreamExtOrigTblReaderRsp(const SStreamExtOrigTblReaderRsp* pSrc, SStreamExtOrigTblReaderRsp** ppDst);
int32_t tEncodeSStreamExtOrigTblReaderReq(SEncoder* pEncoder, const SStreamExtOrigTblReaderReq* pReq);
int32_t tDecodeSStreamExtOrigTblReaderReq(SDecoder* pDecoder, SStreamExtOrigTblReaderReq* pReq);
int32_t tEncodeSStreamExtOrigTblReaderRsp(SEncoder* pEncoder, const SStreamExtOrigTblReaderRsp* pRsp);
int32_t tDecodeSStreamExtOrigTblReaderRsp(SDecoder* pDecoder, SStreamExtOrigTblReaderRsp* pRsp);
int32_t tDecodeSStreamExtOrigTblReaderBindings(SDecoder* pDecoder, SArray** ppBindings);

typedef struct SStreamDbTableName {
  char dbFName[TSDB_DB_FNAME_LEN];
  char tbName[TSDB_TABLE_NAME_LEN];
} SStreamDbTableName;

typedef struct SStreamOReaderDeployReq {
  int32_t execId;
  int64_t uid;
  SArray* vgIds;
} SStreamOReaderDeployReq;

typedef struct SStreamOReaderDeployRsp {
  int32_t execId;
  SArray* vgList;   // SArray<SStreamTaskAddr>
} SStreamOReaderDeployRsp;


typedef struct SStreamMgmtReqCont {
  SArray*            pReqs;  // for trigger SArray<SStreamDbTableName>, full table names of the original tables
                             // for runner  SArray<SStreamOReaderDeployReq>, original tables groups
  SStreamExtOrigTblReaderReq* pExtOrigTblReader;
  SArray*                     pExtOrigTblReaders;  // SArray<SStreamExtOrigTblReaderReq>
  SStreamExtSourceIdentityReq* pExtSourceIdentity;
} SStreamMgmtReqCont;

typedef struct SStreamMgmtReq {
  int64_t            reqId;
  SStreamMgmtReqType type;
  SStreamMgmtReqCont cont;
  int64_t legacyReaderDeadline;  // Receiver-local deadline for a legacy CREATE that only returns a missing address.
} SStreamMgmtReq;

void tFreeSStreamMgmtReq(SStreamMgmtReq* pReq);
int32_t tCloneSStreamMgmtReq(SStreamMgmtReq* pSrc, SStreamMgmtReq** ppDst);
int32_t tEncodeSStreamMgmtReq(SEncoder* pEncoder, const SStreamMgmtReq* pReq);
int32_t tDecodeSStreamMgmtReq(SDecoder* pDecoder, SStreamMgmtReq* pReq);
void tFreeRunnerOReaderDeployReq(void* param);

typedef void (*taskUndeplyCallback)(void*);

typedef struct SStreamTask {
  EStreamTaskType type;

  /** KEEP TOGETHER **/
  int64_t streamId;  // ID of the stream
  int64_t taskId;    // ID of the current task
  int64_t seriousId;  // task deploy idx
  /** KEEP TOGETHER **/

  int64_t       flags;
  int32_t       deployId;   // runner task's deploy id
  int32_t       nodeId;     // ID of the vgroup/snode
  int64_t       sessionId;  // ID of the current session (real-time, historical, or recalculation)
  int32_t       taskIdx;

  EStreamStatus status;
  int32_t       detailStatus; // status index in pTriggerStatus
  int32_t       errorCode;
  char*         extraErrMsg;

  SStreamMgmtReq* pMgmtReq;  // request that should be handled by stream mgmt thread

  // Carried by the optional heartbeat acknowledgment tail only.
  int64_t ackedSchemaReqId;

  // FOR LOCAL PART
  SRWLatch        mgmtReqLock;
  SRWLatch        entryLock;       

  SStreamUndeployTaskMsg undeployMsg;
  taskUndeplyCallback    undeployCb;
  
  int8_t          deployed;      // concurrent undeloy

  // Fixed-target persistence for this task's notifications, NULL until the task's lifecycle opens
  // it and again once it closes. Owned by the task, never by the notification call sites.
  struct SStreamNotifyPersistContext* persistNotify;
  // The sink persistNotify was opened with, NULL together with it. A task owns the pair for exactly
  // as long as it is deployed.
  void* notifySubmit;
  char charset[TD_CHARSET_LEN];  // Creator connection; transported in the heartbeat tail frame.
  void *charsetCxt;  // Runtime-only converter owned by the process converter cache.
} SStreamTask;

typedef struct SStreamMgmtRspCont {
  // FOR STREAM_MSG_ORIGTBL_READER_INFO
  SArray*    vgIds;       // SArray<int32_t>, same size and order as fullTableNames in SStreamMgmtReqCont
  SArray*    readerList;  // SArray<SStreamTaskAddr>, each SStreamTaskAddr has an unique nodeId

  // FOR STREAM_MSG_UPDATE_RUNNER
  SArray*    runnerList;  // SArray<SStreamRunnerTarget>, full runner list

  // FOR STREAM_MSG_USER_RECALC
  SArray*    recalcList;  // SArray<SStreamRecalcReq>

  // FOR STREAM_MSG_RUNNER_ORIGTBL_READER
  SArray*    execRspList;  // SArray<SStreamOReaderDeployRsp>

  // FOR STREAM_MSG_EXT_ORIGTBL_READER_INFO
  SStreamExtOrigTblReaderRsp* pExtOrigTblReader;

  // FOR STREAM_MSG_EXT_SOURCE_IDENTITY_INFO
  SStreamExtSourceIdentityRsp* pExtSourceIdentity;

  // FOR STREAM_MSG_MIXED_ORIGTBL_READER_INFO
  SArray*                      pExtOrigTblReaders;  // SArray<SStreamExtOrigTblReaderRsp>
} SStreamMgmtRspCont;

typedef struct SStreamMgmtRsp {
  SStreamMsg         header;
  int64_t            reqId;
  int32_t            code;
  SStreamTask        task;
  SStreamMgmtRspCont cont;
} SStreamMgmtRsp;

int32_t tEncodeSStreamMgmtRsp(SEncoder* pEncoder, const SStreamMgmtRsp* pRsp);
int32_t tDecodeSStreamMgmtRsp(SDecoder* pDecoder, SStreamMgmtRsp* pRsp);

typedef struct SStreamRecalcReq {
  int64_t recalcId;
  TSKEY   start;
  TSKEY   end;
  bool    notifyHistory;
} SStreamRecalcReq;

typedef struct SSTriggerRecalcProgress {
  int64_t recalcId;  // same with SStreamRecalcReq in stTriggerTaskExecute
  int32_t progress;  // 0-100, 0 means not started, 100 means finished
  TSKEY   start;
  TSKEY   end;
} SSTriggerRecalcProgress;

typedef struct SSTriggerRuntimeStatus {
  int32_t autoRecalcNum;
  int32_t realtimeSessionNum;
  int32_t historySessionNum;
  int32_t recalcSessionNum;
  int32_t histroyProgress; // 0-100, 0 means not started, 100 means finished
  SArray* userRecalcs;  // SArray<SSTriggerRecalcProgress>
} SSTriggerRuntimeStatus;


typedef SStreamTask SStmTaskStatusMsg;

#define STREAM_HB_OBSERVABILITY_VERSION_V1 1
#define STREAM_HB_READER_DEPLOY_EPOCH_MAGIC UINT32_C(0x52444550)  // RDEP
#define STREAM_HB_READER_RUNTIME_MAGIC      UINT32_C(0x5252554E)  // RRUN
#define STREAM_HB_TRIGGER_SOURCE_COLS_MAGIC UINT32_C(0x5453434c)  // TSCL
#define STREAM_HB_SCHEMA_ACK_MAGIC         UINT32_C(0x5341434B)  // SACK
#define STREAM_HB_NOTIFY_PERSIST_MAGIC     UINT32_C(0x4E504453)  // NPDS
#define STREAM_NOTIFY_PERSIST_VERSION      2
#define STREAM_HB_RECALC_PROGRESS_MAGIC    UINT32_C(0x52435047)
#define STREAM_HB_RECALC_FINISH_TIME_MAGIC UINT32_C(0x52434654)
#define STREAM_RECALC_PROGRESS_SCALE       10
#define STREAM_RECALC_PROGRESS_FULL        (100 * STREAM_RECALC_PROGRESS_SCALE)

typedef enum EStreamTaskMetric {
  STREAM_METRIC_PHYSICAL_INPUT = 1ULL << 0,
  STREAM_METRIC_LOGICAL_INPUT = 1ULL << 1,
  STREAM_METRIC_DELIVERED_OUTPUT = 1ULL << 2,
  STREAM_METRIC_RESULT_LATENCY = 1ULL << 3,
  STREAM_METRIC_REALTIME_LAG = 1ULL << 4,
  STREAM_METRIC_HISTORY_PROGRESS = 1ULL << 5,
  STREAM_METRIC_RECALCULATES = 1ULL << 6,
} EStreamTaskMetric;

#define STREAM_HB_RECALC_DETAIL_VERSION_V1 1
#define STREAM_RECALC_MAX_ATTEMPT_ORDINAL 3

typedef enum EStreamRecalcDetailState {
  STREAM_RECALC_DETAIL_ABSENT = 0,
  STREAM_RECALC_DETAIL_RECOGNIZED_VALID = 1,
  STREAM_RECALC_DETAIL_UNKNOWN_VERSION = 2,
  STREAM_RECALC_DETAIL_INVALID = 3,
} EStreamRecalcDetailState;

typedef struct SStreamRecalcDetail {
  int64_t recalcId;
  int32_t retryOrdinal;
  int32_t errorCode;
  char*   errorText;
} SStreamRecalcDetail;

typedef struct SStreamTaskMetricsSnapshot {
  uint64_t applicableMask;
  uint64_t validMask;
  bool     windowReady;
  uint64_t physicalInputRows1m;
  uint64_t logicalInputRows1m;
  uint64_t deliveredOutputRows1m;
  uint64_t resultLatencyUs1m;
  uint64_t resultLatencySamples1m;
  int64_t  realtimeLagMs;
  bool     historyProgressValid;
  int32_t  historyProgressPct;
  SArray*  pRecalculates;
  SArray*  pRecalcDetails;
} SStreamTaskMetricsSnapshot;

typedef enum EStreamRecalcStatus {
  STREAM_RECALC_STATUS_PENDING = 0,
  STREAM_RECALC_STATUS_RUNNING = 1,
  STREAM_RECALC_STATUS_FINISHED = 2,
  STREAM_RECALC_STATUS_FAILED = 3,
} EStreamRecalcStatus;

typedef struct SStreamRecalcSnapshot {
  int64_t             recalcId;
  TSKEY               start;
  TSKEY               end;
  int32_t             progressPct;
  EStreamRecalcStatus status;
  int32_t             progressTenths;
  int64_t             finishTimeMs;
} SStreamRecalcSnapshot;

typedef struct SStreamTaskMetricsEntry {
  int32_t                    taskStatusIndex;
  int64_t                    streamId;
  int64_t                    taskId;
  int64_t                    seriousId;
  int32_t                    decodeCode;
  EStreamRecalcDetailState   recalcDetailState;
  SStreamTaskMetricsSnapshot snapshot;
} SStreamTaskMetricsEntry;

// An snode echoes the mnode's challenge only for its current task-map lifetime.
typedef struct {
  int64_t id;
  int64_t challenge;
} SStreamReaderRuntime;

typedef struct SStreamHbMsg {
  int32_t dnodeId;
  int32_t streamGId;
  int32_t snodeId;
  int32_t runnerThreadNum;
  SArray* pVgLeaders;     // SArray<int32_t>
  SArray* pStreamStatus;  // SArray<SStmTaskStatusMsg>
  SArray* pStreamReq;     // SArray<int32_t>, task index in pStreamStatus
  SArray* pTriggerStatus; // SArray<SSTriggerRuntimeStatus>
  int32_t observabilityVersion;
  SArray* pTaskMetrics;  // SArray<SStreamTaskMetricsEntry>
  int64_t readerDeployEpoch;  // Nonzero when the target can discard a retired remote Reader deployment.
  SStreamReaderRuntime readerRuntime;
  bool    supportsTriggerSourceCols;
} SStreamHbMsg;

int32_t tEncodeStreamHbMsg(SEncoder* pEncoder, const SStreamHbMsg* pReq);
int32_t tDecodeStreamHbMsg(SDecoder* pDecoder, SStreamHbMsg* pReq);
void    tCleanupStreamHbMsg(SStreamHbMsg* pMsg, bool deepClean);

typedef struct {
  char*   triggerTblName;
  int64_t triggerTblUid;  // suid or uid
  int64_t triggerTblSuid;
  int8_t  triggerTblType;
  int8_t  isTriggerTblVirt;
  bool    timeAlignConsumer;
  int8_t  deleteReCalc;
  int8_t  deleteOutTbl;
  bool    requireLocalVtableRefs;
  void*   partitionCols;  // nodelist of SColumnNode
  void*   rollupTagCols;  // nodelist of SColumnNode
  void*   triggerCols;    // nodelist of SColumnNode
  // void*   triggerPrevFilter;
  void* triggerScanPlan;
  void* calcCacheScanPlan;
} SStreamReaderDeployFromTrigger;

typedef struct {
  int32_t execReplica;
  void*   calcScanPlan;
  bool    freeScanPlan;
  // Per-scan external table identity for federated multi-source calc. Empty for
  // non-ext calc readers and old mnodes. The reader overrides its ext spec's
  // extTable/tsColumn with these so each calc reader scans its own table when a
  // calc query JOINs multiple external tables/sources.
  char    extTable[TSDB_TABLE_NAME_LEN];
  char    tsColumn[TSDB_COL_NAME_LEN];
} SStreamReaderDeployFromCalc;

typedef union {
  SStreamReaderDeployFromTrigger trigger;
  SStreamReaderDeployFromCalc    calc;
} SStreamReaderDeploy;

typedef struct SStreamReaderDeployMsg {
  int8_t                 triggerReader;
  bool                   ownsExtSpec;  // true when mnode allocated a transient external reader spec
  SStreamExtTriggerSpec* pExtSpec;  // P1 B5: non-NULL for federated (EXT-source) reader tasks
  SStreamReaderDeploy    msg;
} SStreamReaderDeployMsg;

typedef struct SStreamRunnerTarget {
  SStreamTaskAddr addr;
  int32_t         execReplica;
} SStreamRunnerTarget;

typedef struct SStreamSnodeInfo {
  int32_t leaderSnodeId;
  int32_t replicaSnodeId;
  SEpSet  leaderEpSet;
  SEpSet  replicaEpSet; // may be empty
} SStreamSnodeInfo;

typedef struct {
  int8_t triggerType;
  int8_t igDisorder;
  int8_t fillHistory;
  int8_t fillHistoryFirst;
  int8_t lowLatencyCalc;
  int8_t igNoDataTrigger;
  int8_t enableMultiGroupCalc;
  int8_t isTriggerTblVirt;
  int8_t triggerHasPF;
  int8_t isTriggerTblStb;
  int8_t precision;
  void*  partitionCols;
  void*  rollupTagCols;

  // notify options
  SArray* pNotifyAddrUrls;
  int32_t notifyEventTypes;
  int32_t addOptions;
  int8_t  notifyHistory;
  SStreamWindowPlan* pWindowPlan;
  SStreamTimeAlignSpec* pTimeAlign;

  int64_t        maxDelay;              // precision is ms
  col_id_t       maxDelayTagColId;      // 0 = use maxDelay literal; otherwise PARTITION BY duration tag
  int64_t        fillHistoryStartTime;  // precision same with triggerDB, INT64_MIN for no value specified
  int64_t        watermark;             // precision same with triggerDB
  int64_t        expiredTime;           // precision same with triggerDB
  int64_t        idleTimeoutMs;         // idle timeout in milliseconds
  SStreamTrigger trigger;

  int64_t eventTypes;
  int64_t placeHolderBitmap;
  int16_t calcTsSlotId;  // only used when using %%trows
  int16_t triTsSlotId;
  int16_t calcPkSlotId;  // only used when using %%trows
  int16_t triPkSlotId;
  void*   triggerPrevFilter;
  void*   triggerScanPlan;    // virtual tables or non-external nested streams using %%trows
  void*   calcCacheScanPlan;  // virtual tables or non-external nested streams using %%trows

  SArray* readerList;  // SArray<SStreamTaskAddr>
  SArray* runnerList;  // SArray<SStreamRunnerTarget>

  int32_t leaderSnodeId;
  int32_t reloadCheckpointVersion;  // Positive only when this trigger must recover a reloaded stream.
  char*   streamName;
  int8_t  nodelayCreateSubtable;  // 1 = create sub-tables at stream create time; 0 = create on the fly during trigger
  SStreamTimeConfig timeConfig;
  SArray* pCalcReadVgIds;
  SArray* triggerSourceColIds;  // SArray<col_id_t>
} SStreamTriggerDeployMsg;

typedef struct SStreamRunnerDeployMsg {
  int32_t execReplica;

  char*  streamName;
  void*  pPlan;
  char*  outDBFName;
  char*  outTblName;
  int8_t outTblType;
  int8_t lowLatencyCalc;
  int8_t calcNotifyOnly;
  int8_t topPlan;

  // notify options
  SArray* pNotifyAddrUrls;
  int32_t addOptions;

  SArray*  outCols;  // array of SFieldWithOptions
  SArray*  outStbFullCols;     // full out stb columns when outStbExists
  SArray*  outStbFullColCids;  // colIds for outStbFullCols
  SArray*  outTags;            // array of SFieldWithOptions
  uint64_t outStbUid;
  int64_t  outStbSversion;

  void*   subTblNameExpr;
  void*   tagValueExpr;
  SArray* forceOutCols;  // array of SStreamOutCol, only available when forceOutput is true

  SArray* colCids;  // array of SStreamCidCol, only available when colCids is not empty
  SArray* tagCids;  // array of SStreamCidTag, only available when tagCids is not empty

} SStreamRunnerDeployMsg;

typedef union {
  SStreamReaderDeployMsg  reader;
  SStreamTriggerDeployMsg trigger;
  SStreamRunnerDeployMsg  runner;
} SStreamDeployTaskMsg;

typedef struct {
  SStreamTask          task;
  SStreamDeployTaskMsg msg;
  int64_t              colocatedReaderRuntime;  // Receiver-local snode role for a co-delivered legacy install.
  // Notification sink bound from the heartbeat-response deploy extension. Owned; NULL for every
  // task that did not declare the requirement, so the base task layout and encoding are unchanged.
  struct SStreamNotifyPersistTarget* pNotifyTarget;
} SStmTaskDeploy;

typedef struct {
  int64_t         streamId;
  SArray*         readerTasks;  // SArray<SStmTaskDeploy>
  SStmTaskDeploy* triggerTask;
  SArray*         runnerTasks;  // SArray<SStmTaskDeploy>
  int64_t         readerDeployEpoch;  // Local copy of the enclosing heartbeat epoch.
} SStmStreamDeploy;


void tFreeSStmStreamDeploy(void* param);
void tDeepFreeSStmStreamDeploy(void* param);
void tFreeSStmTaskDeploy(void* param);
int32_t tEncodeSStmTaskDeploy(SEncoder* encoder, const SStmTaskDeploy* task);
int32_t tDecodeSStmTaskDeploy(SDecoder* decoder, SStmTaskDeploy* task);

typedef struct {
  SArray* streamList;  // SArray<SStmStreamDeploy>
} SStreamDeployActions;

typedef struct {
  SStreamTask         task;
  SStreamStartTaskMsg startMsg;
} SStreamTaskStart;

typedef struct {
  SArray* taskList;  // SArray<SStreamTaskStart>
} SStreamStartActions;

typedef struct {
  SStreamTask            task;
  SStreamUndeployTaskMsg undeployMsg;
} SStreamTaskUndeploy;

typedef struct {
  int8_t  undeployAll;
  SArray* taskList;  // SArray<SStreamTaskUndeploy>
  int64_t readerDeployEpoch;  // Local copy of the enclosing heartbeat epoch.
} SStreamUndeployActions;

typedef struct {
  SArray* rspList;   // SArray<SStreamMgmtRsp>
} SStreamMgmtRsps;

typedef struct {
  int32_t streamGid;
} SStreamMsgGrpHeader;

typedef struct {
  int32_t                streamGId;
  SStreamDeployActions   deploy;
  SStreamStartActions    start;
  SStreamUndeployActions undeploy;
  SStreamMgmtRsps        rsps;
  int64_t                readerDeployEpoch;
  SStreamReaderRuntime   readerRuntime;
} SMStreamHbRspMsg;


void tFreeSMStreamHbRspMsg(SMStreamHbRspMsg* pRsp);
void tDeepFreeSMStreamHbRspMsg(SMStreamHbRspMsg* pRsp);
int32_t tEncodeStreamHbRsp(SEncoder* pEncoder, const SMStreamHbRspMsg* pRsp);
int32_t tDecodeStreamHbRsp(SDecoder* pDecoder, SMStreamHbRspMsg* pRsp);

typedef struct {
  SMsgHead head;
  int64_t  streamId;
  int32_t  taskId;
  int32_t  reqType;
} SStreamTaskRunReq;

int32_t tEncodeStreamTaskRunReq(SEncoder* pEncoder, const SStreamTaskRunReq* pReq);
int32_t tDecodeStreamTaskRunReq(SDecoder* pDecoder, SStreamTaskRunReq* pReq);

typedef struct {
  SMsgHead head;
  int64_t  streamId;
} SStreamTaskStopReq;

int32_t tEncodeStreamTaskStopReq(SEncoder* pEncoder, const SStreamTaskStopReq* pReq);
int32_t tDecodeStreamTaskStopReq(SDecoder* pDecoder, SStreamTaskStopReq* pReq);

typedef struct SStreamProgressReq {
  int64_t streamId;
  int64_t taskId;
  int32_t fetchIdx;
} SStreamProgressReq;

int32_t tSerializeStreamProgressReq(void* buf, int32_t bufLen, const SStreamProgressReq* pReq);
int32_t tDeserializeStreamProgressReq(void* buf, int32_t bufLen, SStreamProgressReq* pReq);

typedef struct SStreamProgressRsp {
  int64_t streamId;
  bool    fillHisFinished;
  int64_t progressDelay;
  int32_t fetchIdx;
} SStreamProgressRsp;

int32_t tSerializeStreamProgressRsp(void* buf, int32_t bufLen, const SStreamProgressRsp* pRsp);
int32_t tDeserializeSStreamProgressRsp(void* buf, int32_t bufLen, SStreamProgressRsp* pRsp);

typedef struct {
  int64_t streamId;
} SCMCreateStreamRsp;

void tFreeStreamOutCol(void* pCol);
int32_t tSerializeSCMCreateStreamReq(void* buf, int32_t bufLen, const SCMCreateStreamReq* pReq);
int32_t tDeserializeSCMCreateStreamReq(void* buf, int32_t bufLen, SCMCreateStreamReq* pReq);
void    tFreeSCMCreateStreamReq(SCMCreateStreamReq* pReq);
int32_t tCloneStreamCreateDeployPointers(SCMCreateStreamReq *pSrc, SCMCreateStreamReq** ppDst);

int32_t tValidateStreamTimeAlignSpec(const SStreamTimeAlignSpec* pSpec);
int32_t tCloneStreamTimeAlignSpec(const SStreamTimeAlignSpec* pSrc, SStreamTimeAlignSpec** ppDst);
void    tDestroyStreamTimeAlignSpec(SStreamTimeAlignSpec** ppSpec);
int32_t tEncodeStreamTimeAlignSpec(SEncoder* pEncoder, const SStreamTimeAlignSpec* pSpec);
int32_t tDecodeStreamTimeAlignSpec(SDecoder* pDecoder, SStreamTimeAlignSpec** ppSpec);
int32_t tCloneStreamWindowPlan(const SStreamWindowPlan* pSrc, SStreamWindowPlan** ppDst);
void    tDestroyStreamWindowPlan(SStreamWindowPlan** ppPlan);
int32_t tValidateStreamWindowPlan(const SStreamWindowPlan* pPlan, const SStreamWindowPlanValidationCtx* pCtx);
int32_t tValidateStreamWindowPlanLeafProjection(const SStreamWindowPlan* pPlan, int8_t leafWindowType,
                                                const SStreamTrigger* pLeafTrigger);
int32_t tEncodeStreamWindowPlan(SEncoder* pEncoder, const SStreamWindowPlan* pPlan);
int32_t tDecodeStreamWindowPlan(SDecoder* pDecoder, SStreamWindowPlan** ppPlan);
int32_t tCloneStreamAncestorContext(const SStreamAncestorContext* pSrc, SStreamAncestorContext** ppDst);
void    tDestroyStreamAncestorContext(SStreamAncestorContext** ppContext);
int32_t tPrepareStreamAncestorParamIndex(SStreamAncestorContext* pContext);
int32_t tLookupStreamAncestorParam(const SStreamAncestorContext* pContext, int64_t gid, int32_t paramIndex,
                                   const SStreamAncestorParamContext** ppParam);
int32_t tEncodeStreamAncestorContext(SEncoder* pEncoder, const SStreamAncestorContext* pContext);
int32_t tDecodeStreamAncestorContext(SDecoder* pDecoder, SStreamAncestorContext** ppContext);
int32_t tDecodeStreamAncestorContextWithOffsets(SDecoder* pDecoder, SStreamAncestorContext** ppContext,
                                                SArray** ppParamRefs, SArray** ppBindingRefs);
int32_t tCloneStreamContextPolicy(const SStreamContextPolicy* pSrc, SStreamContextPolicy** ppDst);
void    tDestroyStreamContextPolicy(SStreamContextPolicy** ppPolicy);
int32_t tEncodeStreamContextPolicy(SEncoder* pEncoder, const SStreamContextPolicy* pPolicy);
int32_t tDecodeStreamContextPolicy(SDecoder* pDecoder, SStreamContextPolicy** ppPolicy);
int32_t tDecodeStreamContextPolicyWithOffsets(SDecoder* pDecoder, SStreamContextPolicy** ppPolicy, SArray** ppRefs);
void    tDestroyStreamContextFrames(SStreamContextFrames** ppFrames);
// Optional retention: allocation failure leaves *ppFrames NULL.
void    tTryRetainStreamContextFrames(const SDecoder* pDecoder, int32_t policyStart, int32_t policyLength,
                                      int32_t ancestorStart, int32_t ancestorLength, const SStreamContextPolicy* pPolicy,
                                      const SStreamAncestorContext* pContext, SArray** ppPolicyRefs,
                                      int32_t policyPayloadStart, SArray** ppParamRefs, SArray** ppBindingRefs,
                                      int32_t ancestorPayloadStart, SStreamContextFrames** ppFrames);
int32_t tAdmitStreamContext(const SStreamContextPolicy* pPolicy, const SStreamAncestorContext* pContext,
                            bool requiresContextPolicy);
int32_t tProjectStreamAncestorContext(const SStreamAncestorContext* pSrc, int64_t gid, int32_t srcParamIndex,
                                      int32_t dstParamIndex, SStreamAncestorContext** ppDst);

typedef struct {
  uint32_t magic;
  uint16_t version;
  uint16_t flags;
  uint32_t payloadLength;
  SDecoder payloadDecoder;
} SStreamTailFrameDecoder;

int32_t tStartEncodeStreamTailFrame(SEncoder* pEncoder, uint32_t magic, uint16_t version, uint16_t flags);
void    tEndEncodeStreamTailFrame(SEncoder* pEncoder);
int32_t tDecodeNextStreamTailFrame(SDecoder* pParent, SStreamTailFrameDecoder* pFrame);
int32_t tFinishDecodeStreamTailFrame(SStreamTailFrameDecoder* pFrame, bool requirePayloadEnd);
// Decodes the payload of an already-read deploy extension tail frame into *ppDeploys. The caller
// has verified the frame magic/version/flags and finishes the frame (requirePayloadEnd=true) on
// success, or releases it on failure. An over-long payload or a malformed record rejects the frame.
int32_t tDecodeStreamNotifyPersistFrame(SStreamTailFrameDecoder* pFrame, SArray** ppDeploys);

int32_t tStartEncodeStreamDefinition(SEncoder* encoder, const SCMCreateStreamReq* req);
int32_t tStartDecodeStreamDefinition(SDecoder* decoder, bool* aligned);
int32_t tSerializeSCMCreateStreamReqImpl(SEncoder* pEncoder, const SCMCreateStreamReq* pReq);
int32_t tDeserializeSCMCreateStreamReqImplOld(
  SDecoder *pDecoder, SCMCreateStreamReq *pReq, int32_t leftBytes);
int32_t tDeserializeSCMCreateStreamReqImpl(SDecoder* pDecoder, SCMCreateStreamReq* pReq);

int32_t scmCreateStreamReqToJson(
  const SCMCreateStreamReq* pReq, bool format, char** ppStr, int32_t* pStrLen);
int32_t jsonToSCMCreateStreamReq(const void* pJson, void* pReq);

typedef enum ESTriggerPullType {
  STRIGGER_PULL_SET_TABLE,
  STRIGGER_PULL_LAST_TS,
  STRIGGER_PULL_FIRST_TS,
  STRIGGER_PULL_TSDB_META,
  STRIGGER_PULL_TSDB_META_NEXT,
  STRIGGER_PULL_TSDB_TS_DATA,
  STRIGGER_PULL_TSDB_TRIGGER_DATA,
  STRIGGER_PULL_TSDB_TRIGGER_DATA_NEXT,
  STRIGGER_PULL_TSDB_CALC_DATA,
  STRIGGER_PULL_TSDB_CALC_DATA_NEXT,
  STRIGGER_PULL_TSDB_DATA,  // 10
  STRIGGER_PULL_TSDB_DATA_NEXT,
  STRIGGER_PULL_GROUP_COL_VALUE,
  STRIGGER_PULL_VTABLE_INFO,
  STRIGGER_PULL_VTABLE_PSEUDO_COL,
  STRIGGER_PULL_OTABLE_INFO,
  STRIGGER_PULL_WAL_META_NEW,
  STRIGGER_PULL_WAL_DATA_NEW,
  STRIGGER_PULL_WAL_META_DATA_NEW,
  STRIGGER_PULL_WAL_CALC_DATA_NEW,
  /* External-source PULL subtypes  -  all transported via TDMT_STREAM_TRIGGER_PULL_EXT.
   * See DS section 6.1.5 and section 6.2.4 for request/response semantics. */
  STRIGGER_PULL_LAST_TS_EXT,         /* returns SArray<{uid,gid,ts}>          */
  STRIGGER_PULL_META_EXT,            /* returns SSDataBlock metaBlock         */
  STRIGGER_PULL_DATA_EXT,            /* returns dataBlock + indexHash         */
  STRIGGER_PULL_META_DATA_EXT,       /* returns metaBlock + dataBlock + indexHash */
  STRIGGER_PULL_CALC_DATA_EXT,       /* returns dataBlock(calc cols) + indexHash */
  STRIGGER_PULL_GROUP_COL_VALUE_EXT, /* returns SArray<SStreamGroupValue> for one gid */
  STRIGGER_PULL_TIME_ALIGN_DATA,
  STRIGGER_PULL_TIME_ALIGN_DATA_NEXT,
  STRIGGER_PULL_TIME_ALIGN_DATA_CLOSE,
  STRIGGER_PULL_TIME_ALIGN_BOUND,
  STRIGGER_PULL_TIME_ALIGN_VALIDATE,
  STRIGGER_PULL_TIME_ALIGN_RELEASE,
  STRIGGER_PULL_TIME_ALIGN_WAL_CHECK,
  STRIGGER_PULL_TIME_ALIGN_WAL_RANGE,
  STRIGGER_PULL_GROUP_COL_VALUE_BATCH,
  STRIGGER_PULL_TYPE_MAX,
} ESTriggerPullType;

#define STREAM_TRIGGER_REALTIME_SESSIONID 1
#define STREAM_TRIGGER_HISTORY_SESSIONID  2
#define STREAM_TRIGGER_FIRST_RECALC_SESSIONID 3
#define STREAM_TRIGGER_RECALC_SESSIONS 4

typedef struct SSTriggerPullRequest {
  ESTriggerPullType type;
  int64_t           streamId;
  int64_t           readerTaskId;
  int64_t           sessionId;
  int64_t           triggerTaskId;  // does not serialize
  uint64_t          progressStepId;        // does not serialize
  uint64_t          progressRequestToken;  // does not serialize
  SStreamManualRecalcAttemptId manualAttempt;         // does not serialize
  uint32_t          retryCount;  // does not serialize
  int64_t           retryDueNs;  // does not serialize, earliest re-send of a retried pull
  bool              waitForReaderBinding;
  uint64_t                     timeAlignWalRound;    // WAL reads for an admitted TIME_ALIGN round
  uint64_t                     timeAlignWalRequest;  // stable across a transport retry
  bool                         supportsTaskNotReady;
} SSTriggerPullRequest;

#define STREAM_TIME_ALIGN_WAL_CHECK_CELLS 256

typedef struct {
  int64_t  version, uid, ts;
  col_id_t cid;
  bool     written;
  bool     physical;     // ts is an exact source tick
  bool     unavailable;  // local result when the checked WAL page has expired
} STimeAlignWalProbe;

int32_t tCompareTimeAlignWalProbe(const void* lhs, const void* rhs);
int32_t tDecodeTimeAlignWalCheckRsp(const void* buf, int32_t len, uint64_t pageId, STimeAlignWalProbe* cells,
                                    int32_t n);

typedef struct {
  SSTriggerPullRequest base;
  uint64_t             metaRequest;  // WAL_META response that admitted these versions
  SArray*              cells;        // sorted by submit version, uid, timestamp and physical column
} SSTriggerTimeAlignWalCheckRequest;

// Check the available WAL for changes to the selected sources, one page at a time.
typedef struct {
  SSTriggerPullRequest base;
  uint64_t             roundId;
  int64_t              firstVer, throughTs;
  bool                 hasFromTs;
  int64_t              fromTs;  // inclusive lower limit for submits; deletes retain their own policy
  SArray*              uids;    // sorted physical UIDs on registration, omitted on continuation
  uint64_t             selectionId;  // zero uses the full-list protocol
} SSTriggerTimeAlignWalRangeRequest;

typedef struct {
  uint64_t roundId;
  int64_t  firstVer, nextVer;
  bool     changed;
} SSTriggerTimeAlignWalRangeRsp;

int32_t tSerializeSTriggerTimeAlignWalRangeRsp(void* buf, int32_t len, const SSTriggerTimeAlignWalRangeRsp* rsp);
int32_t tDeserializeSTriggerTimeAlignWalRangeRsp(void* buf, int32_t len, SSTriggerTimeAlignWalRangeRsp* rsp);

typedef struct SStreamWalSlotWidth {
  int16_t slot;
  int32_t bytes;
} SStreamWalSlotWidth;

typedef struct SSTriggerSetTableRequest {
  SSTriggerPullRequest base;
  SSHashObj*           uidInfoTrigger;    // < uid->SHashObj<slotId->colId> >
  SSHashObj*           uidInfoCalc;    // < uid->SHashObj<slotId->colId> >
  int8_t               timeAlignPrecision;  // virtual table precision + 1, zero for a legacy binding
  bool                 physicalWalCells;    // preserve NONE and the exact PREV source tick
  bool                 physicalWalKeys;     // preserve source row identity across precision conversion
  SArray*              physicalWidths[2];
  SArray*              physicalAliases[2];  // additional trigger and calc WAL slots -> logical template slot
} SSTriggerSetTableRequest;

typedef struct SSTriggerLastTsRequest {
  SSTriggerPullRequest base;
} SSTriggerLastTsRequest;

typedef struct SSTriggerFirstTsRequest {
  SSTriggerPullRequest base;
  int64_t              gid;  // optional, 0 by default
  int64_t              startTime;
  int64_t              ver;
  uint64_t             roundId;
  SArray*              uids;
  bool                 withRecalcBounds;
  STimeWindow          recalcBounds;
  SArray*              recalcEnds;
} SSTriggerFirstTsRequest;

#define STREAM_RECALC_MAX_BOUNDARY_ENDS 256

typedef struct SSTriggerTsdbMetaRequest {
  SSTriggerPullRequest base;
  int64_t              startTime;
  int64_t              endTime;
  int64_t              gid;    // optional, 0 by default
  int8_t               order;  // 1 for asc, 2 for desc
  int64_t              ver;
  uint64_t             roundId;
  uint64_t             requestId;  // reused when retrying this metadata page
  SArray*              uids;
  bool                 withWindowPresence;
  bool                 batchPresencePages;
} SSTriggerTsdbMetaRequest;

#define STREAM_HISTORY_PRESENCE_PAGE_ROWS 64
#define STREAM_HISTORY_PRESENCE_BATCH_ROWS 256
#define STREAM_HISTORY_PRESENCE_TIMES_PER_ROW 4096

typedef struct SSTriggerTsdbTsDataRequest {
  SSTriggerPullRequest base;
  int64_t              suid;
  int64_t              uid;
  int64_t              skey;
  int64_t              ekey;
  int64_t              ver;
  int64_t              historyTagVersion;
} SSTriggerTsdbTsDataRequest;

typedef struct SSTriggerTsdbTriggerDataRequest {
  SSTriggerPullRequest base;
  int64_t              startTime;
  int64_t              gid;    // optional, 0 by default
  int8_t               order;  // 1 for asc, 2 for desc
  int64_t              ver;
  int64_t              historyTagVersion;
} SSTriggerTsdbTriggerDataRequest;

typedef struct SSTriggerTsdbCalcDataRequest {
  SSTriggerPullRequest base;
  int64_t              gid;
  int64_t              skey;
  int64_t              ekey;
  int64_t              ver;
  int64_t              historyTagVersion;
} SSTriggerTsdbCalcDataRequest;

typedef struct SSTriggerTsdbDataRequest {
  SSTriggerPullRequest base;
  int64_t              suid;
  int64_t              uid;
  int64_t              skey;
  int64_t              ekey;
  SArray*              cids;   // SArray<col_id_t>, col_id starts from 0
  int8_t               order;  // 1 for asc, 2 for desc
  int64_t              ver;
} SSTriggerTsdbDataRequest;

typedef struct SSTriggerWalMetaNewRequest {
  SSTriggerPullRequest base;
  int64_t              lastVer;  // next WAL version to read, inclusive
  int64_t              ctime;    // inclusive ingest-time cutoff in ns; INT64_MAX means no cutoff
  bool                 withGroupColVals;
  uint64_t             requestId;  // stable across retries; acknowledges the previous response
  bool                 requireAllVersions;
  int64_t              historyVersion;
  SArray*              historyGroups;
  int64_t              restartReplayCutoffUs;  // WAL ingest-time lower bound, microseconds
  int64_t              restartReplayEndVer;    // checkpoint savedVer exclusive recovery bound
  bool                 restartReplayLookup;    // resolve the start version from restartReplayCutoffUs
} SSTriggerWalMetaNewRequest;

typedef enum {
  TABLE_BLOCK_DROP = 0,
  TABLE_BLOCK_ADD,
  TABLE_BLOCK_RETIRE,
  // A column-reference change discovered by the reader-side vtable cache recheck. The trigger queues
  // it like TABLE_BLOCK_ADD, but it is stamped with the pull request cursor instead of the version
  // of a WAL record, so it must not take part in replay dedup: several independent rechecks can share
  // one cursor (the WAL cursor does not move), and each change is emitted once because the reader
  // cache is updated before the notification is sent.
  TABLE_BLOCK_ADD_RECHECK,
  // A terminal column widened on this WAL reader. The uid belongs to the flat virtual trigger table.
  TABLE_BLOCK_REFRESH_WIDTH,
} ETableBlockType;

// Local column ID for the hidden physical timestamp immediately before the WAL version.
#define STREAM_WAL_PHYSICAL_TS_COL_ID (INT16_MIN + 1)
#define STREAM_WAL_NULL_MASK_COL_ID   (INT16_MIN + 2)
int32_t tStreamWalNullMaskSlot(const SSDataBlock* block);
int32_t tStreamWalPhysicalTsSlot(const SSDataBlock* block);

// An archive-only poll can look ahead across at most 16 complete 4 MiB pages.
// The first cursor remains in the legacy empty response. Later cursors are optional.
#define STREAM_WAL_ARCHIVE_MAX_PAGES 16
typedef struct {
  int32_t count;
  int64_t cursors[STREAM_WAL_ARCHIVE_MAX_PAGES][2];  // next WAL version, ingest time in us
} SStreamWalArchivePages;

typedef struct SSTriggerWalNewRsp {
  SSHashObj*           indexHash;
  void*                dataBlock;
  void*                metaBlock;
  void*                deleteBlock;
  void*                tableBlock;
  SArray*              groupInfos;  // SArray<SStreamGroupInfoWithId>
  int64_t              ver;
  int64_t              verTime;  // us
  int64_t              checkedHistoryVersion;
  bool                 walScanIncomplete;  // archive skip budget exhausted; reader has not caught up
  bool                 restartReplayResolved;
  int64_t              replayStartVer;     // resolved restart replay boundary; 0 when unchanged or absent

  // The following fields are not serialized and only used by the reader task
  SSHashObj*           uidHash;
  int32_t              totalRows;
  int32_t              totalDataRows;
  bool                 isCalc;
  bool                 checkAlter;
  bool                 needReturn;
  SStreamWalArchivePages* archivePages;  // local storage for the optional empty-page suffix
} SSTriggerWalNewRsp;

typedef struct SSTriggerWalDataNewRequest {
  SSTriggerPullRequest base;
  SArray*              versions;  // SArray<int64_t>
  SSHashObj*           ranges;    // SSHash<gid, {skey, ekey}>
  bool                 requireAllVersions;  // fail if WAL retention removed any requested version
} SSTriggerWalDataNewRequest;

typedef struct SSTriggerWalMetaDataNewRequest {
  SSTriggerPullRequest base;
  int64_t              lastVer;
  int64_t              endVer;  // exclusive upper bound; 0 means unbounded, -1 an empty aligned page at cursor 0
  bool                 withGroupColVals;
  uint64_t             requestId;  // stable across retries; acknowledges the previous response
  bool                 requireAllVersions;
  int64_t              historyVersion;
  SArray*              historyGroups;
  int64_t              restartReplayCutoffUs;  // WAL ingest-time lower bound, microseconds
  int64_t              restartReplayEndVer;    // exclusive recovery bound, 0 when absent
  bool                 restartReplayLookup;    // resolve the start version from restartReplayCutoffUs
} SSTriggerWalMetaDataNewRequest;

typedef struct SSTriggerGroupColValueRequest {
  SSTriggerPullRequest base;
  int64_t              gid;
  SArray*              gids;  // Ordered int64_t group ids, batch pulls only.
} SSTriggerGroupColValueRequest;

typedef struct SSTriggerVirTableInfoRequest {
  SSTriggerPullRequest base;
  SArray*              cids;  // SArray<col_id_t>, col ids of the virtual table
  SArray*              uids;
  bool                 fetchAllTable;  // if true, ignore uids and fetch all virtual tables' info
  int64_t              ver;            // -1 for first, rsp.ver in walMeta info if vtable changes
} SSTriggerVirTableInfoRequest;

typedef struct SSTriggerVirTablePseudoColRequest {
  SSTriggerPullRequest base;
  int64_t              uid;
  SArray*              cids;  // SArray<col_id_t>, -1 means tbname
  int64_t              ver;   // -1 for first, rsp.ver in walMeta info if vtable changes
} SSTriggerVirTablePseudoColRequest;
typedef struct OTableInfoRsp {
  int64_t  suid;
  int64_t  uid;
  col_id_t cid;
  int32_t  bytes;
} OTableInfoRsp;

typedef struct OTableInfo {
  char     refTableName[TSDB_TABLE_NAME_LEN];
  char     refColName[TSDB_COL_NAME_LEN];
} OTableInfo;

typedef struct SSTriggerOrigTableInfoRequest {
  SSTriggerPullRequest base;
  SArray*              cols;  // SArray<OTableInfo>
  int64_t              ver;   // -1 for first, rsp.ver in walMeta info if original table changes
} SSTriggerOrigTableInfoRequest;

typedef struct SSTriggerOrigTableInfoRsp {
  SArray*              cols;  // SArray<OTableInfoRsp>
} SSTriggerOrigTableInfoRsp;

typedef enum {
  STREAM_VREF_KIND_COL = 1,
  STREAM_VREF_KIND_TAG = 2,
} EStreamVRefKind;

typedef struct SVTableRefResolveItem {
  int8_t  kind;                                  // EStreamVRefKind
  bool    hasRef;                                // false => triple is NULL/empty (no ref); true => triple is a real ref
  int8_t  refType;                               // 0=internal, 1=external terminal
  char    refSourceName[TSDB_EXT_SOURCE_NAME_LEN];
  char    refSchemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char    refDbName   [TSDB_DB_NAME_LEN];
  char    refTableName[TSDB_TABLE_NAME_LEN];
  char    refColName  [TSDB_COL_NAME_LEN];
  int32_t tagCondLen;                              // serialized SERIES condition length, excluding NUL
  char   *tagCondJson;                             // owned by resolve responses; NULL for no condition
} SVTableRefResolveItem;

// Per-column spec within a table-grouped request item.
typedef struct SVTableRefResolveColSpec {
  char    colName[TSDB_COL_NAME_LEN];
  int8_t  kind;                                  // EStreamVRefKind
} SVTableRefResolveColSpec;

// Table-grouped request item: one (db, table) with multiple columns to resolve.
typedef struct SVTableRefResolveGroupItem {
  char    dbName   [TSDB_DB_NAME_LEN];
  char    tableName[TSDB_TABLE_NAME_LEN];
  SArray *cols;                                  // SArray<SVTableRefResolveColSpec>
} SVTableRefResolveGroupItem;

typedef struct SVTableRefResolveReq {
  int64_t  ver;
  SArray  *groups;                               // SArray<SVTableRefResolveGroupItem> (table-grouped)
  // Caller's metadata transaction snapshot, encoded as a trailing optional field
  // so peers that predate it keep decoding the frame and fall back to the
  // committed snapshot. Propagated to every meta reader opened on the target
  // vnode so entries created by the in-flight transaction (META_TXN_PRE_CREATE)
  // stay visible during chain resolution.
  // 0 means "no transaction context, read the latest committed snapshot".
  int64_t  txnId;
} SVTableRefResolveReq;

typedef struct SVTableRefResolveRspItem {
  int64_t physicalUid;  // Zero when the peer does not supply a physical identity.
  int32_t  code;
  bool     terminated;
  SVTableRefResolveItem nextRef;                 // doubly-purpose: next-hop ref OR terminal physical (kind=COL)
  // tag value carried separately to keep encoding straightforward:
  int8_t   tagType;
  int32_t  tagLen;
  char*    tagData;  // owned; NULL is SQL NULL, non-NULL with tagLen=0 is empty
} SVTableRefResolveRspItem;

typedef struct SVTableRefResolveRsp {
  SArray *items;                                 // SArray<SVTableRefResolveRspItem>, same order as req
} SVTableRefResolveRsp;

int32_t tSerializeSVTableRefResolveReq  (void *buf, int32_t bufLen, const SVTableRefResolveReq *pReq);
int32_t tDeserializeSVTableRefResolveReq(void *buf, int32_t bufLen,       SVTableRefResolveReq *pReq);
void    tFreeSVTableRefResolveReq       (SVTableRefResolveReq *pReq);

int32_t tSerializeSVTableRefResolveRsp  (void *buf, int32_t bufLen, const SVTableRefResolveRsp *pRsp);
int32_t tDeserializeSVTableRefResolveRsp(void *buf, int32_t bufLen,       SVTableRefResolveRsp *pRsp);
void    tFreeSVTableRefResolveRsp       (SVTableRefResolveRsp *pRsp);

int32_t tSerializeSTriggerOrigTableInfoRsp(void* buf, int32_t bufLen, const SSTriggerOrigTableInfoRsp* pReq);
int32_t tDserializeSTriggerOrigTableInfoRsp(void* buf, int32_t bufLen, SSTriggerOrigTableInfoRsp* pReq);
void    tDestroySTriggerOrigTableInfoRsp(SSTriggerOrigTableInfoRsp* pReq);

/* ---------------------------------------------------------------------------
 * External-source (ETR) PULL request / response structures.
 * Transported via TDMT_STREAM_TRIGGER_PULL_EXT.  See DS section 6.2.4.
 * The request is (de)serialized by the STRIGGER_PULL_*_EXT cases of
 * tSerialize/tDeserializeSTriggerPullRequest; the response by
 * tSerialize/tDeserializeSSTriggerExtPullRsp (both in streamMsg.c).
 * --------------------------------------------------------------------------- */

/* Per-uid window for DATA / CALC_DATA pulls: [skey, ekey] closed interval. */
typedef struct SExtUidWindow {
  int64_t skey;
  int64_t ekey;
} SExtUidWindow;

/* Single entry in the LAST_TS_EXT response array. */
typedef struct SExtLastTsInfo {
  int64_t uid;
  int64_t gid;
  int64_t ts;
} SExtLastTsInfo;

/* Index entry returned alongside dataBlock: describes the row range within the
 * dataBlock that belongs to one uid.  Key = int64_t uid in the indexHash. */
typedef struct SExtIndexEntry {
  int32_t startRow;  /* inclusive row index into dataBlock */
  int32_t rowCount;  /* number of rows for this uid */
} SExtIndexEntry;

/*
 * In-memory request descriptor for all STRIGGER_PULL_*_EXT subtypes.
 *
 * Callers on the trigger side fill this struct; it is serialized into
 * SRpcMsg.pCont by the STRIGGER_PULL_*_EXT cases of
 * tSerializeSTriggerPullRequest and decoded by tDeserializeSTriggerPullRequest.
 */
typedef struct SSTriggerExtPullReq {
  SSTriggerPullRequest base;           /* base.type = STRIGGER_PULL_*_EXT   */
  int64_t deploymentGeneration;        /* echoed by SSTriggerExtPullRsp for stale response filtering */
  /* Trigger always carries the full uid->maxTs watermark map so the reader
   * can use it directly without maintaining local state.
   * pUidMaxTs is SSHashObj<int64_t uid, int64_t maxTs>; borrowed ref. */
  SSHashObj *pUidMaxTs;
  /* For DATA_EXT / CALC_DATA_EXT:
   * pUidWindow is SSHashObj<int64_t uid, SExtUidWindow>; borrowed ref. */
  SSHashObj *pUidWindow;
  /* GROUP_COL_VALUE_EXT only: the group id to resolve partition tag value(s) for.
   * Ignored (0) for all other EXT pull subtypes. */
  int64_t    gid;
  /* META_EXT / META_DATA_EXT: piggyback group values for duration-tag freezing. */
  bool       withGroupColVals;
} SSTriggerExtPullReq;

/* Row threshold per EXT PULL response.  Reader returns rows >= this value
 * when more pages remain; trigger infers "more data" from the row count. */
#ifndef STREAM_RETURN_ROWS_NUM
#define STREAM_RETURN_ROWS_NUM 4096
#endif

/*
 * Response descriptor.  The reader fills this; it is serialized by
 * tSerializeSSTriggerExtPullRsp and decoded by tDeserializeSSTriggerExtPullRsp,
 * carried back to the trigger driver via SRpcMsg.pCont.
 */
typedef struct SSTriggerExtPullRsp {
  ESTriggerPullType pullType;
  int32_t           code;       /* TSDB_CODE_SUCCESS or error */
  int64_t           deploymentGeneration; /* copied from SSTriggerExtPullReq */
  /* LAST_TS_EXT response */
  SArray           *pLastTsArr; /* SArray<SExtLastTsInfo>; owned, caller frees */
  /* META_EXT / META_DATA_EXT response */
  SSDataBlock      *pMetaBlock; /* 5-col block: {groupId,skey,ekey,uid,rows}; owned */
  /* DATA_EXT / META_DATA_EXT / CALC_DATA_EXT response */
  SSDataBlock      *pDataBlock; /* owned */
  SSHashObj        *pIndexHash; /* SSHashObj<int64_t uid, SExtIndexEntry>; owned */
  /* GROUP_COL_VALUE_EXT response */
  SArray           *pGroupColVals; /* SArray<SStreamGroupValue>; owned, caller frees via tDestroySStreamGroupValue */
  /* META_EXT / META_DATA_EXT response; SArray<SStreamGroupInfoWithId>. */
  SArray           *pGroupInfos;
  /* No hasMore field: trigger infers "more data" from row count >= STREAM_RETURN_ROWS_NUM. */
} SSTriggerExtPullRsp;

// The Trigger reuses roundId across transport retries.
typedef struct SSTriggerTimeAlignRoundRequest {
  SSTriggerPullRequest base;
  uint64_t             roundId;
  STimeWindow          window;
  bool                 resumeWal;
} SSTriggerTimeAlignRoundRequest;

typedef struct SSTriggerTimeAlignDataRequest {
  SSTriggerPullRequest base;
  uint64_t             roundId;
  int64_t              roundSessionId;  // session that admitted the shared source vector
  uint64_t             scanId;
  uint64_t             batchId;
  int64_t              suid;
  int64_t              uid;
  int64_t              skey;
  int64_t              ekey;
  SArray*              cids;   // SArray<col_id_t>, col_id starts from 0
  int8_t               order;  // 1 for asc, 2 for desc
  int64_t              ver;
} SSTriggerTimeAlignDataRequest;

typedef struct SSTriggerTimeAlignDataRsp {
  uint64_t     scanId;
  uint64_t     batchId;
  bool         done;
  SSDataBlock* pBlock;
} SSTriggerTimeAlignDataRsp;

int32_t tSerializeSTriggerTimeAlignDataRsp(void* buf, int32_t len, const SSTriggerTimeAlignDataRsp* pRsp);
int32_t tDeserializeSTriggerTimeAlignDataRsp(void* buf, int32_t len, SSTriggerTimeAlignDataRsp* pRsp);
void    tDestroySTriggerTimeAlignDataRsp(SSTriggerTimeAlignDataRsp* pRsp);

typedef union SSTriggerPullRequestUnion {
  SSTriggerPullRequest                base;
  SSTriggerSetTableRequest            setTableReq;
  SSTriggerLastTsRequest              lastTsReq;
  SSTriggerFirstTsRequest             firstTsReq;
  SSTriggerTsdbMetaRequest            tsdbMetaReq;
  SSTriggerTsdbTsDataRequest          tsdbTsDataReq;
  SSTriggerTsdbTriggerDataRequest     tsdbTriggerDataReq;
  SSTriggerTsdbCalcDataRequest        tsdbCalcDataReq;
  SSTriggerTsdbDataRequest            tsdbDataReq;
  SSTriggerTimeAlignWalCheckRequest   walCheckReq;
  SSTriggerTimeAlignWalRangeRequest   walRangeReq;
  SSTriggerWalMetaNewRequest          walMetaNewReq;
  SSTriggerWalDataNewRequest          walDataNewReq;
  SSTriggerWalMetaDataNewRequest      walMetaDataNewReq;
  SSTriggerGroupColValueRequest       groupColValueReq;
  SSTriggerVirTableInfoRequest        virTableInfoReq;
  SSTriggerVirTablePseudoColRequest   virTablePseudoColReq;
  SSTriggerOrigTableInfoRequest       origTableInfoReq;
  SSTriggerExtPullReq                 extPullReq;
  SSTriggerTimeAlignDataRequest       timeAlignDataReq;
  SSTriggerTimeAlignRoundRequest      timeAlignRoundReq;
} SSTriggerPullRequestUnion;

int32_t tSerializeSTriggerPullRequest(void* buf, int32_t bufLen, const SSTriggerPullRequest* pReq);
int32_t tDeserializeSTriggerPullRequest(void* buf, int32_t bufLen, SSTriggerPullRequestUnion* pReq);
void    tDestroySTriggerPullRequest(SSTriggerPullRequestUnion* pReq);

/* Serialize / deserialize / destroy for EXT pull response. */
int32_t tSerializeSSTriggerExtPullRsp(void* buf, int32_t bufLen, const SSTriggerExtPullRsp* pRsp);
int32_t tDeserializeSSTriggerExtPullRsp(void* buf, int32_t bufLen, SSTriggerExtPullRsp* pRsp);
void    tDestroySSTriggerExtPullRsp(SSTriggerExtPullRsp* pRsp);

typedef struct SSTriggerCalcParam {
  union {
    struct {
      // Placeholder for Sliding Trigger
      int64_t prevTs;
      int64_t currentTs;
      int64_t nextTs;
    };
    struct {
      // Placeholder for Window Trigger
      int64_t wstart;
      int64_t wend;
      int64_t wduration;
      int64_t wrownum;
    };
    struct {
      // Placeholder for Period Trigger
      int64_t prevLocalTime;
      int64_t nextLocalTime;
    };
    struct {
      // Placeholder for Idle Trigger
      int64_t idlestart;  // _tidlestart
      int64_t idleend;    // _tidleend
    };
  };

  // General Placeholder
  int64_t triggerTime;  // _tlocaltime

  int32_t notifyType;           // See also: ESTriggerEventType
  bool    hasPrevWindow;
  int8_t  snapshotEventType;
  char*   eventConditionPath;   // _event_condition_path
  char*   extraNotifyContent;   // NULL if not available
  char*   resultNotifyContent;  // does not serialize
  uint64_t notifyResultRows;
  SArray* pExternalWindowData;

  // Keep the legacy plain prefix unchanged; these values use a separate wire frame.
  int64_t prevWstart;  // _tpre_wstart
  int64_t prevWend;    // _tpre_wend
  // Trigger-local snapshot identity; not serialized to readers or runners.
  int64_t countWindowIndex;
  SArray* stateEndKey;
} SSTriggerCalcParam;

void tCopySTriggerCalcParamValues(SSTriggerCalcParam* pDest, const SSTriggerCalcParam* pSource);
bool tEqualSTriggerCalcParamValues(const SSTriggerCalcParam* pLeft, const SSTriggerCalcParam* pRight);

typedef struct SSTriggerGroupCalcInfo {
  SArray* pParams;  // SArray<SSTriggerCalcParam>
  SArray* pGroupColVals;
  int8_t  createTable;
  int32_t rollupTbCount;
  void*   pRunnerGrpCtx; // reserved for runner
  int64_t derivativeLogEpoch;  // frozen realtime point-configuration generation
} SSTriggerGroupCalcInfo;

typedef struct SSTriggerGroupReadInfo {
  int64_t            gid;
  SSTriggerCalcParam firstParam;
  SSTriggerCalcParam lastParam;
  // pTables may be NULL if it is INTERVAL/SLIDING/PERIOD trigger type
  SArray*            pTables;  // SArray<uid uint64_t>, tables to read; tables are decided by reader if it is null
} SSTriggerGroupReadInfo;

// Identifies the Trigger-owned active calculation. Source routes are never carried by submitters.
typedef struct SStreamResultAdmission {
  int64_t  streamId;
  int64_t  triggerTaskId;
  int64_t  runnerTaskId;
  int64_t  sessionId;
  uint64_t roundId;
  uint64_t calcToken;
  uint64_t calcTokenHi;
  int32_t  triggerDnodeId;
} SStreamResultAdmission;

#define STREAM_RESULT_ADMISSION_WIRE_SIZE (1 + 7 * sizeof(uint64_t) + sizeof(int32_t))
int32_t tSerializeStreamResultAdmission(void* buf, int32_t len, const SStreamResultAdmission* admission);
int32_t tDeserializeStreamResultAdmission(void* buf, int32_t len, SStreamResultAdmission* admission);
// Appends the mandatory admission trailer to an ordinary submit buffer allocated by taosMemoryMalloc.
int32_t tAttachStreamResultAdmission(void** buf, int32_t* len, const SStreamResultAdmission* admission);

// One position in a precreation batch, preserved from the Reader through the Runner reply.
typedef struct SStreamCreateGroup {
  int64_t gid;
  SArray* groupColVals;  // SArray<SStreamGroupValue>, absent in the Runner reply
  int32_t rollupTbCount;
  int32_t code;
  int64_t uid;
} SStreamCreateGroup;

void    tDestroyStreamCreateGroup(void* group);
int32_t tSerializeStreamCreateGroups(void* buf, int32_t len, const SArray* groups, int32_t vgId);
int32_t tDeserializeStreamCreateGroups(void* buf, int32_t len, SArray** groups);

typedef struct SSTriggerCalcRequest {
  int64_t streamId;
  int64_t runnerTaskId;
  int64_t sessionId;
  bool    isWindowTrigger;
  int8_t  precision;
  int32_t triggerType;    // See also: EStreamTriggerType
  int64_t triggerTaskId;  // does not serialize
  int8_t  isMultiGroupCalc;
  int8_t  stbPartByTbname;  // trigger table is s-table and partitioned by tbname

  // The following fields are used for single group calculation
  int64_t gid;           // valid when isMultiGroupCalc is false
  SArray* params;        // SArray<SSTriggerCalcParam>
  SArray* groupColVals;  // SArray<SStreamGroupValue>, only provided at the first calculation of the group
  int8_t  createTable;
  int32_t rollupTbCount;

  SArray* createGroups;  // SArray<SStreamCreateGroup>, batched create-only requests

  // The following fields are used for multi-group calculation
  SSHashObj* pGroupCalcInfos;  // SSHashObj<gid int64_t, info SSTriggerGroupCalcInfo>, valid when isMultiGroupCalc is true
  // pGroupReadInfos may be NULL if trigger table and calc table are not the same
  SSHashObj* pGroupReadInfos;  // SSHashObj<vgId int32_t, pInfos SArray<SSTriggerGroupReadInfo>*>
  SStreamContextPolicy*   pContextPolicy;
  SStreamAncestorContext* pAncestorContext;
  SStreamContextFrames*   pContextFrames;  // optional owned validated frame copy
  int64_t derivativeLogEpoch;  // frozen single-point configuration or history-round identity
  // Already-notified prefix of a notify-only vtable batch, carried by the Trigger
  // across NEED_REDEPLOY retries. Zero during the first attempt.
  int32_t vtableCompletedWins;

  SStreamResultAdmission resultAdmission;

  // The following fields are not serialized
  int32_t assembledParamCount;  // only used by the trigger task
  int32_t historySourceReadUnits;
  int32_t calcBatchLimit;       // TIME_ALIGN batch cap frozen when the Trigger acquires the request

  // The following fields are only used by the runner task
  bool    brandNew;   // no serialize
  int32_t execId;     // no serialize
  int32_t curWinIdx;  // no serialize
  int32_t vtableRetryStartWins;   // no serialize, inbound completed-window count
  void*   pVtableRetryRsp;        // no serialize, preallocated response buffer
  int32_t vtableRetryRspLen;      // no serialize, preallocated capacity or encoded length
  bool    vtableRetryRspRetain;   // no serialize, caller owns the encoded progress buffer
  void*   pOutBlock;  // no serialize
  SStreamRunnerFetchFrame      outFrame;   // no serialize, owned runner output
  bool                         runnerEogBatch;        // no serialize, negotiated fetch capability
  SStreamRunnerFetchBatch      outBatch;              // no serialize, owned runner output
  bool                         outFinished;           // no serialize
  bool                         forceFetchCompleted;    // local copy of the single-response Fetch request flag
  uint64_t progressStepId;        // no serialize
  uint64_t progressRequestToken;  // no serialize
  SStreamManualRecalcAttemptId manualAttempt;         // no serialize
  int64_t firstCalcDispatchMonoUs;  // no serialize; first attempt of this admission round
  int64_t lastCalcDispatchMonoUs;   // no serialize; excludes the final Runner execution interval
  uint32_t calcAdmissionRejects;    // no serialize; INPUTQ_FULL responses for this round
  int64_t  resultStartMonoUs;             // no serialize; local precreate enqueue or TIME_ALIGN writer admission
  uint32_t calcAdmissionReportedRejects;  // no serialize; reject count already present in prior samples
  int64_t countWindowSize;          // Trigger definition; serialized only when batch execution is enabled
} SSTriggerCalcRequest;

int32_t tSerializeSTriggerCalcRequest(void* buf, int32_t bufLen, const SSTriggerCalcRequest* pReq);
int32_t tDeserializeSTriggerCalcRequest(void* buf, int32_t bufLen, SSTriggerCalcRequest* pReq);
int32_t tDeserializeSTriggerCalcRequestWithContextFrames(void* buf, int32_t bufLen, SSTriggerCalcRequest* pReq);
int32_t tValidateSTriggerCalcRequest(const SSTriggerCalcRequest* pReq);
int32_t tValidateSTriggerCalcRequestAncestorContext(const SSTriggerCalcRequest* pReq, bool nested);
void    tDestroySSTriggerCalcParam(void* ptr);
void    tDestroySSTriggerGroupCalcInfo(void* ptr);
void    tDestroySSTriggerGroupReadInfo(void* ptr);
void    tDestroySSTriggerGroupReadInfoArray(void* ptr);
void    tDestroySTriggerCalcRequest(SSTriggerCalcRequest* pReq);

typedef struct SSTriggerCalcResponse {
  int32_t vtableCompletedWins;
} SSTriggerCalcResponse;

int32_t tSerializeSTriggerCalcResponse(void* buf, int32_t bufLen, const SSTriggerCalcResponse* pRsp);
int32_t tDeserializeSTriggerCalcResponse(const void* buf, int32_t bufLen, SSTriggerCalcResponse* pRsp);

typedef struct SSTriggerDropRequest {
  int64_t streamId;
  int64_t runnerTaskId;
  int64_t sessionId;
  int64_t triggerTaskId;  // does not serialize

  int64_t gid;
  SArray* groupColVals;  // SArray<SStreamGroupValue>
} SSTriggerDropRequest;

int32_t tSerializeSTriggerDropTableRequest(void* buf, int32_t bufLen, const SSTriggerDropRequest* pReq);
int32_t tDeserializeSTriggerDropTableRequest(void* buf, int32_t bufLen, SSTriggerDropRequest* pReq);
void    tDestroySSTriggerDropRequest(SSTriggerDropRequest* pReq);

typedef enum ESTriggerCtrlType {
  STRIGGER_CTRL_START = 0,
  STRIGGER_CTRL_STOP = 1,
  STRIGGER_CTRL_CALC_RETRY = 2,
  STRIGGER_CTRL_WAL_CHECKPOINT = 3,
  STRIGGER_CTRL_GROUP_COL_RETRY = 4,
  STRIGGER_CTRL_REBIND_READER = 5,
  STRIGGER_CTRL_READER_INFO = 6,
  STRIGGER_CTRL_READER_BOUND = 7,
  STRIGGER_CTRL_HISTORY_PULL_RETRY = 8,
  STRIGGER_CTRL_HISTORY_WAKE = 9,
  STRIGGER_CTRL_HISTORY_ALIGN_FALLBACK = 10,
} ESTriggerCtrlType;

typedef enum {
  STREAM_GRP_READ_BORROWED = 0,
  STREAM_GRP_READ_OWNED_SHALLOW_VIEW,
  STREAM_GRP_READ_OWNED_DEEP,
} EStreamGroupReadOwnership;

typedef struct SSTriggerCtrlRequest {
  ESTriggerCtrlType type;
  int64_t           streamId;
  int64_t           taskId;
  int64_t           sessionId;
  int64_t           readerTaskId;
} SSTriggerCtrlRequest;

int32_t tSerializeSTriggerCtrlRequest(void* buf, int32_t bufLen, const SSTriggerCtrlRequest* pReq);
int32_t tDeserializeSTriggerCtrlRequest(void* buf, int32_t bufLen, SSTriggerCtrlRequest* pReq);

typedef struct SStreamRuntimeFuncInfo {
  int8_t  isMultiGroupCalc;
  int8_t  stbPartByTbname;

  // The following fields are used for single group calculation
  SArray* pStreamPesudoFuncVals;
  SArray* pStreamPartColVals;

  // The following fields are used for multi-group calculation
  SSHashObj*                pGroupCalcInfos;  // SSHashObj<gid int64_t, info SSTriggerGroupCalcInfo>
  SArray*                   pGroupCalcOrder;  // no serialize, SArray<uint64_t>, owned by runtime
  SSHashObj*                pGroupReadInfos;  // SSHashObj<vgId int32_t, pInfos SArray<SSTriggerGroupReadInfo>*>
  SSTriggerGroupCalcInfo*   curGrpCalc;
  int32_t                   curNodeId;
  SArray*                   curGrpRead;  // SArray<SSTriggerGroupReadInfo>
  EStreamGroupReadOwnership curGrpReadOwnership;

  SArray* pStreamBlkWinIdx;  // no serialize, SArray<int64_t->winOutIdx+rowStartIdx>
  STimeWindow curWindow;
//  STimeWindow wholeWindow;
  int64_t groupId;
  int32_t rollupTbCount;
  int32_t curIdx; // for pesudo func calculation
  char*    curEventConditionPath;
  int64_t sessionId;
  uint64_t streamGen;
  bool    withExternalWindow;
  // Valid only with withExternalWindow; sent in the SResFetchReq capability frame.
  bool    externalWindowNeedsPrevRow;
  bool    isWindowTrigger;
  int8_t  precision;
  int32_t curOutIdx; // to indicate the window index for current block, valid value start from 1
  int32_t triggerType;
  int32_t addOptions;
  bool    hasPlaceHolder;
  SStreamContextPolicy*   pContextPolicy;
  SStreamAncestorContext* pAncestorContext;
  int8_t* createTable;
  char*   outNormalTable;
  // Borrowed from the local runner; never serialized with calculation requests.
  struct SStreamDerivativeLogState* pDerivativeLogState;
  int64_t derivativeLogEpoch;

  // Runner-local clock shared across fetches of one calculation.
  int64_t statementTimeNs;
} SStreamRuntimeFuncInfo;

/** Borrowed members require the source to outlive this view. After prepare, keep
 * the view at a stable address: runtime points into its embedded structs. Do not
 * copy the prepared view by value. Clear only with tClearStreamReaderFetchView. */
typedef struct SStreamReaderFetchView {
  SStreamRuntimeFuncInfo runtime;
  SStreamContextPolicy   policy;
  SStreamAncestorContext ancestor;
  bool                   borrowedDimensionBatch;
} SStreamReaderFetchView;

int32_t tSerializeStRtFuncInfo(SEncoder* pEncoder, const SStreamRuntimeFuncInfo* pInfo, bool needStreamRtInfo, bool needStreamGrpInfo);
int32_t tDeserializeStRtFuncInfo(SDecoder* pDecoder, SStreamRuntimeFuncInfo* pInfo);
// Grouped calculations retain each point's frozen configuration generation.
static inline int64_t tStreamDerivativeLogEpoch(const SStreamRuntimeFuncInfo* pInfo) {
  if (pInfo->isMultiGroupCalc && pInfo->curGrpCalc != NULL && pInfo->curGrpCalc->derivativeLogEpoch != 0) {
    return pInfo->curGrpCalc->derivativeLogEpoch;
  }
  return pInfo->derivativeLogEpoch;
}

int32_t tEncodeStreamDerivativeLogFrame(SEncoder* pEncoder, int64_t epoch, SSHashObj* pGroups);
int32_t tDecodeStreamDerivativeLogFrame(SStreamTailFrameDecoder* pFrame, int64_t* pEpoch, SSHashObj* pGroups);
int32_t tEncodeStreamRuntimePrevWindowFrame(SEncoder* pEncoder, const SStreamRuntimeFuncInfo* pInfo,
                                             bool needStreamRtInfo, bool needStreamGrpInfo);
int32_t tDecodeStreamRuntimePrevWindowFrame(SDecoder* pDecoder, SStreamRuntimeFuncInfo* pInfo);
void    tDestroyStRtFuncInfo(SStreamRuntimeFuncInfo* pInfo);
void    tClearStreamCurrentGroupRead(SStreamRuntimeFuncInfo* pInfo);

typedef struct SStreamCalcContextGroupView {
  int64_t                 gid;
  SStreamContextPolicy*   pContextPolicy;
  SStreamAncestorContext* pAncestorContext;
} SStreamCalcContextGroupView;

int32_t tProjectStreamCalcContextForAllGroups(const SStreamContextPolicy*   pPolicy,
                                              const SStreamAncestorContext* pContext, SArray** ppViews);
void    tDestroyStreamCalcContextGroupViews(SArray** ppViews);
int32_t tProjectStreamCalcContextForGroup(const SStreamContextPolicy* pPolicy, const SStreamAncestorContext* pContext,
                                          int64_t gid, SStreamContextPolicy** ppPolicy,
                                          SStreamAncestorContext** ppContext);
int32_t tProjectStreamCalcContextForFetch(const SStreamRuntimeFuncInfo* pInfo, bool needStreamRtInfo,
                                          bool effectiveNeedStreamGrpInfo, SStreamContextPolicy** ppPolicy,
                                          SStreamAncestorContext** ppContext);
int32_t tValidateStreamCalcContextForFetch(const SStreamRuntimeFuncInfo* pInfo, bool needStreamRtInfo,
                                           bool effectiveNeedStreamGrpInfo);
int32_t tValidateStreamDimensionReaderContext(const SStreamRuntimeFuncInfo* pInfo, bool requiresContextPolicy);
int32_t tPrepareStreamReaderFetchView(const SStreamRuntimeFuncInfo* pSource, int32_t nodeId,
                                      SStreamReaderFetchView* pView);
void    tClearStreamReaderFetchView(SStreamReaderFetchView* pView);
int32_t tPrepareStreamFetchContext(const SStreamRuntimeFuncInfo* pSource, const SStreamContextFrames* pFrames,
                                   SStreamPreparedFetchContext** ppPrepared);
void    tDestroyStreamFetchContext(SStreamPreparedFetchContext** ppPrepared);
int32_t tSelectStreamFetchContextForNode(const SStreamPreparedFetchContext* pPrepared,
                                         const SStreamRuntimeFuncInfo* pSource, int32_t nodeId,
                                         const SStreamFetchContextSelection** ppSelection);
int32_t tSelectStreamFetchContextForGroup(const SStreamPreparedFetchContext* pPrepared,
                                          const SStreamRuntimeFuncInfo* pSource, int64_t gid,
                                          const SStreamFetchContextSelection** ppSelection);
int32_t tSelectStreamFetchContextForDimensionBatch(const SStreamPreparedFetchContext*   pPrepared,
                                                   const SStreamRuntimeFuncInfo*        pSource,
                                                   const SStreamFetchContextSelection** ppSelection);
bool    tStreamFetchSelectionBelongsToPrepared(const SStreamPreparedFetchContext*  pPrepared,
                                               const SStreamFetchContextSelection* pSelection);
int32_t tPrepareStreamFetchRuntimeView(const SStreamFetchContextSelection* pSelection,
                                       const SStreamRuntimeFuncInfo* pBatch, const SStreamRuntimeFuncInfo* pCurrent,
                                       SStreamReaderFetchView* pView);
int32_t tEncodeStreamFetchContext(SEncoder* pEncoder, const SStreamFetchContextSelection* pSelection);
typedef struct STsInfo {
  int64_t gId;
  int64_t  ts;
} STsInfo;

typedef struct SStreamRecalcTail {
  STsInfo point;
  TSKEY   end;
} SStreamRecalcTail;

typedef struct VTableInfo {
  int64_t        gId;      // group id
  int64_t        uid;      // table uid
  char           tbName[TSDB_TABLE_NAME_LEN];
  SColRefWrapper cols;
} VTableInfo;

typedef struct SStreamMsgVTableInfo {
  SArray*        infos;     // SArray<VTableInfo>
} SStreamMsgVTableInfo;

void tDestroyVTableInfo(void *ptr);
int32_t tSerializeSStreamMsgVTableInfo(void* buf, int32_t bufLen, const SStreamMsgVTableInfo* pRsp);
int32_t tDeserializeSStreamMsgVTableInfo(void* buf, int32_t bufLen, SStreamMsgVTableInfo *pBlock);
void    tDestroySStreamMsgVTableInfo(SStreamMsgVTableInfo *ptr);

typedef struct SStreamTsResponse {
  int64_t ver;
  SArray* tsInfo;  // SArray<STsInfo>
  uint64_t sourceId;  // Reader incarnation for TIME_ALIGN BOUND replies
  bool withRecalcBounds;
  SArray* recalcFirst;  // SArray<STsInfo>
  SArray* recalcLast;   // SArray<SStreamRecalcTail>
} SStreamTsResponse;

int32_t tSerializeSStreamTsResponse(void* buf, int32_t bufLen, const SStreamTsResponse* pRsp);
int32_t tDeserializeSStreamTsResponse(void* buf, int32_t bufLen, void *pBlock);
int32_t tDeserializeStreamFirstTsResponse(void* buf, int32_t bufLen, void* block, SStreamTsResponse* bounds);
int32_t tDeserializeTimeAlignBoundRsp(void* buf, int32_t bufLen, void* block, uint64_t* sourceId);

typedef struct SStreamWalDataSlice {
  int64_t  uid;
  uint64_t gId;
  int32_t startRowIdx;  // start row index of current slice in DataBlock
  int32_t currentRowIdx;
  int32_t numRows;      // number of rows in current slice
} SStreamWalDataSlice;

typedef struct SStreamWalDataResponse {
  void*      pDataBlock;
  SSHashObj* pSlices;  // SSHash<uid, SStreamWalDataSlice>
} SStreamWalDataResponse;

int32_t tSerializeSStreamWalDataResponse(void* buf, int32_t bufLen, SSTriggerWalNewRsp* metaBlock);
int32_t tDeserializeSStreamWalDataResponse(void* buf, int32_t bufLen, SSTriggerWalNewRsp* pRsp, SArray* pSlices);
int32_t tDecodeSStreamWalDataRestartReplay(const void* buf, int32_t bufLen, bool* pResolved,
                                           int64_t* pReplayStartVer);

typedef struct SStreamGroupValue {
  SValue        data;
  bool          isNull;
  bool          isTbname;
  int64_t       uid;
  int32_t       vgId;
} SStreamGroupValue;

typedef struct SStreamGroupInfo {
  SArray* gInfo;  // SArray<SStreamGroupValue>
} SStreamGroupInfo;

typedef struct SStreamGroupInfoWithId {
  int64_t gid;
  SArray* gInfo;  // SArray<SStreamGroupValue>
} SStreamGroupInfoWithId;

int32_t tSerializeSStreamGroupInfo(void* buf, int32_t bufLen, const SStreamGroupInfo* gInfo, int32_t vgId);
int32_t tDeserializeSStreamGroupInfo(void* buf, int32_t bufLen, SStreamGroupInfo* gInfo);
void    tDestroySStreamGroupValue(void *ptr);
int32_t tGetStreamRollupGroupLeaf(const SStreamGroupValue* pValue, const char** ppLeaf, int32_t* pLeafLen);

typedef enum EStreamWalMetaCol {
  STREAM_WAL_META_GID_COL = 0,
  STREAM_WAL_META_SKEY_COL,
  STREAM_WAL_META_EKEY_COL,
  STREAM_WAL_META_VER_COL,
  STREAM_WAL_META_ROLLUP_TBCOUNT_COL,
} EStreamWalMetaCol;

typedef enum EValueType {
  SCL_VALUE_TYPE_NULL = 0,
  SCL_VALUE_TYPE_START,
  SCL_VALUE_TYPE_END,
} EValueType;
typedef struct SStreamTSRangeParas { // used for stream
  EOperatorType      opType;    
  EValueType         eType;   
  int64_t            timeValue;
  bool               isNull;
} SStreamTSRangeParas;

typedef enum EWindowType {
  WINDOW_TYPE_INTERVAL = 1,
  WINDOW_TYPE_SESSION,
  WINDOW_TYPE_STATE,
  WINDOW_TYPE_EVENT,
  WINDOW_TYPE_COUNT,
  WINDOW_TYPE_ANOMALY,
  WINDOW_TYPE_EXTERNAL,
  WINDOW_TYPE_PERIOD
} EWindowType;

// Common checkpoint prefix versions read by both mnode admission and Trigger recovery.
#define STREAM_TRIGGER_CHECKPOINT_ADD_LAST_SCAN_VERSION    2
// v3 stores EXT progress by reader task ID. v4 adds registry identity and generation.
#define STREAM_TRIGGER_CHECKPOINT_ADD_EXT_PROGRESS_VERSION 3
#define STREAM_TRIGGER_CHECKPOINT_ADD_EXT_REGISTRY_VERSION 4
#define STREAM_TRIGGER_CHECKPOINT_ADD_EXT_BINDING_VERSION  5
#define STREAM_TRIGGER_CHECKPOINT_ADD_EXT_UID_MAPPING_VERSION 6
// v7 persists the LAST_TS_EXT bootstrap identities (uid -> reader gid). They are not derivable
// after a restart: boundDetermined is restored as true when any EXT progress was persisted, which
// permanently suppresses STRIGGER_PULL_LAST_TS_EXT, and the META map only holds uids that produced
// new rows. Without them an external virtual-table calc loses every remote uid that has no fresh
// row after the restart.
#define STREAM_TRIGGER_CHECKPOINT_ADD_EXT_BOOTSTRAP_UID_VERSION 7
// v15 stores the registry identity that owns every EXT binding record. A virtual table can be
// referenced through more than one external registry entry (its columns may come from different
// sources), and a zero-binding target's synthetic TRIGGER binding carries no column identity of
// its own, so (virtualUid, virtualGid, kind) could only be resolved to the FIRST reference that
// lists the virtual table: the recovered cutoff then landed on the wrong reader.
#define STREAM_TRIGGER_CHECKPOINT_ADD_EXT_BINDING_REGISTRY_VERSION 15
#define STREAM_TRIGGER_CHECKPOINT_ADD_STATE_REPLAY_VERSION 19
#define STREAM_TRIGGER_CHECKPOINT_STATE_SNAPSHOT_VERSION   20
// v21 adds the PERIOD resume tail: the next uncompleted tick window after the WAL progress.
#define STREAM_TRIGGER_CHECKPOINT_PERIOD_RESUME_VERSION    21
#define STREAM_TRIGGER_CHECKPOINT_FORMAT_VERSION           STREAM_TRIGGER_CHECKPOINT_PERIOD_RESUME_VERSION
#define STREAM_TRIGGER_CHECKPOINT_PERIOD_TAIL_BIT          16
#define STREAM_TRIGGER_CHECKPOINT_TAILS_MASK               31

typedef struct {
  char name[TSDB_STREAM_FNAME_LEN];
} SGetStreamCreateSqlReq;

typedef struct {
  char* sql;
  char* triggerDB;
  char* triggerTblName;
} SGetStreamCreateSqlRsp;

int32_t tSerializeGetStreamCreateSqlReq(void* buf, int32_t bufLen, const SGetStreamCreateSqlReq* pReq);
int32_t tDeserializeGetStreamCreateSqlReq(void* buf, int32_t bufLen, SGetStreamCreateSqlReq* pReq);
int32_t tSerializeGetStreamCreateSqlRsp(void* buf, int32_t bufLen, const SGetStreamCreateSqlRsp* pRsp);
int32_t tDeserializeGetStreamCreateSqlRsp(void* buf, int32_t bufLen, SGetStreamCreateSqlRsp* pRsp);
void    tFreeGetStreamCreateSqlRsp(SGetStreamCreateSqlRsp* pRsp);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_STREAMMSG_H
