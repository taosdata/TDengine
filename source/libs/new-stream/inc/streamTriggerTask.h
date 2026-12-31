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

#ifndef TDENGINE_TSTREAM_H
#define TDENGINE_TSTREAM_H

#include "common/tmsg.h"
#include "osTimezone.h"
#include "streamRecalcTracker.h"
#include "streamTaskStats.h"
#include "streamTriggerMerger.h"
#include "streamWindowChain.h"
#include "tcompare.h"
#include "theap.h"
#include "tobjpool.h"
#include "trbtree.h"
#include "tringbuf.h"
#include "tsimplehash.h"
#include "ttrace.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SWindowChainState          SWindowChainState;
typedef struct SStreamTriggerPeerMerger   SStreamTriggerPeerMerger;
typedef struct SStreamTriggerNoticeBatch  SStreamTriggerNoticeBatch;
typedef struct SSTriggerNestedRecovery    SSTriggerNestedRecovery;
typedef struct SSTriggerStateTrueForRuntime SSTriggerStateTrueForRuntime;
typedef struct SAlignedFutureRepair {
  int32_t                 refs;
  int8_t                  cancelled;
  bool                    running;
  TSKEY                   anchor, after, target;
  SWindowChainRepairCarry carry;
} SAlignedFutureRepair;

typedef struct SSTriggerRealtimeContext   SSTriggerRealtimeContext;
typedef struct SStagedNestedLeafEffects   SStagedNestedLeafEffects;

typedef struct {
  SSTriggerRealtimeContext *pContext;
} SSTriggerRealtimeBundle;

typedef enum {
  STRIGGER_NESTED_RECOVERY_VALIDATE = 1,
  STRIGGER_NESTED_RECOVERY_REPLAY_PENDING,
  STRIGGER_NESTED_RECOVERY_REPLAY,
  STRIGGER_NESTED_RECOVERY_REPLAY_DRAINED,
} ESTriggerNestedRecoveryPhase;

typedef enum {
  STRIGGER_NESTED_RECOVERY_ACTIVE = 1,
  STRIGGER_NESTED_RECOVERY_STALE,
} ESTriggerNestedRecoveryLifecycle;

typedef struct {
  uint64_t                     generation;
  ESTriggerNestedRecoveryPhase phase;
  int32_t                      vgId;
  int64_t                      taskId;
  SEpSet                       endpoint;
  uint32_t                     pageSeq;
  int64_t                      requestCursor;
} SSTriggerNestedWalToken;

typedef struct {
  int64_t requestCursor;
  int64_t endpoint;
} SSTriggerNestedWalPage;

typedef struct {
  SStreamTaskAddr         addr;
  int64_t                 startVer;
  int64_t                 replayStartVer;
  int64_t                 savedVer;
  int64_t                 cursor;
  uint32_t                nextPageSeq;
  uint64_t                activeAttemptSerial;
  bool                    completed;
  bool                    restartReplayLookupPending;
  bool                    expectedValid;
  bool                    roundParticipant;
  bool                    roundResponded;
  int64_t                 roundEndpoint;
  SSTriggerNestedWalToken expected;
  SArray                 *pValidateLedger;  // SArray<SSTriggerNestedWalPage>
} SSTriggerNestedWalReader;

struct SSTriggerNestedRecovery {
  volatile int32_t         refCount;
  volatile int32_t         inFlight;
  uint64_t                 generation;
  uint64_t                 nextAttemptSerial;
  uint64_t                 replayRoundSeq;
  volatile int8_t          lifecycle;
  int8_t                   phase;
  int32_t                  replayWalPending;
  volatile int32_t         replayPseudoInFlight;
  bool                     replayRoundActive;
  SSHashObj               *timeAlignSeeds;
  SArray                  *pReaders;     // immutable SArray<SStreamTaskAddr>
  SArray                  *pWalReaders;  // SArray<SSTriggerNestedWalReader>
  SSTriggerRealtimeBundle *pShadowBundle;
  SSTriggerNestedRecovery *pNextRetired;
};

typedef struct {
  SSTriggerNestedRecovery  *pRecovery;
  SSTriggerNestedWalToken   token;
  SSTriggerPullRequestUnion request;
  uint8_t                  *pRequestPayload;
  int32_t                   requestPayloadLen;
  int32_t                   readerIndex;
  uint64_t                  attemptSerial;
  bool                      handled;
} SSTriggerNestedWalAttempt;

typedef struct {
  SSTriggerNestedRecovery          *pRecovery;
  uint64_t                          recoveryGeneration;
  ESTriggerNestedRecoveryPhase      recoveryPhase;
  uint64_t                          replayRoundSeq;
  SStreamNestedInputRoute           route;
  SSTriggerVirTablePseudoColRequest request;
  uint8_t                          *pRequestPayload;
  int32_t                           requestPayloadLen;
  SEpSet                            endpoint;
  int32_t                           readerIndex;
  uint64_t                          attemptSerial;
  bool                              handled;
} SSTriggerNestedPseudoAttempt;


// #define SKIP_SEND_CALC_REQUEST

typedef struct SSTriggerVirtTableInfo {
  int64_t tbUid;
  int64_t tbVer;
  int32_t vgId;
  char    tbName[TSDB_TABLE_NAME_LEN];
  SArray *pTrigColRefs;  // SArray<SSTriggerTableColRef>
  SArray *pCalcColRefs;  // SArray<SSTriggerTableColRef>
  SArray *tbGids;        // SArray<int64_t>
  SArray *pSourceUids;   // SArray<int64_t>, resolved from selected virtual columns
  // True after trigger and calculation column references are built for this table.
  // Reset whenever either reference array is discarded and rebuilt.
  bool    colRefsInitialized;
} SSTriggerVirtTableInfo;

typedef struct {
  col_id_t cid;
  int32_t  bytes;
  col_id_t logical;
  int32_t  rank;  // position among this table's columns using the logical template slot
  uint64_t generation;
} STPhysicalWalSlot;

typedef struct SSTriggerOrigTableInfo {
  int64_t    tbSuid;
  int64_t    tbUid;
  int32_t    vgId;
  SSHashObj *pTrigColMap;  // SSHashObj<colId, slotId>
  SSHashObj *pCalcColMap;  // SSHashObj<colId, slotId>
  SSHashObj *physicalSlots[2];      // physical colId -> STPhysicalWalSlot
  SSHashObj *walLogicalColumns[2];  // logical slot -> dense array of STPhysicalWalSlot pointers
  SArray    *pVtbUids;     // SArray<int64_t>
  SArray    *pCalcVtbUids; // SArray<int64_t>
} SSTriggerOrigTableInfo;

typedef struct SSTriggerWindow {
  STimeWindow range;
  int64_t     wrownum;
  int64_t     countWindowIndex;  // ordinal among COUNT windows starting at the same timestamp
  int64_t     prevProcTime;  // only used in realtime group for max_delay check
  uint64_t    stateWindowId;  // one-based original row position for STATE S/E
  bool        stateZeroPending;
} SSTriggerWindow;

typedef struct SSTriggerRepairDueWindow {
  SSTriggerWindow window;
} SSTriggerRepairDueWindow;

typedef struct SSTriggerPrevWindowSnapshot {
  STimeWindow range;
  STimeWindow prevWindow;  // INT64_MIN marks an event with no predecessor
  int64_t     countWindowIndex;
  int8_t      eventType;  // OPEN/CLOSE; zero denotes a legacy timestamp-only snapshot
} SSTriggerPrevWindowSnapshot;

typedef struct SSTriggerNotifyWindow {
  STimeWindow range;
  int64_t     wrownum;
  int64_t     countWindowIndex;
  bool        forceWinOpen;
  bool        winOpenEmitted;
  bool        historyOpenConfirmedAtProgress;
  bool        stateZeroPending;
  bool        stateWindowOpen;
  bool        collapsedParent;
  bool        explicitEventEnd;  // END supplied a signed timestamp for this close
  int32_t     eventTreeNodeIdx;
  char       *pWinOpenNotify;
  char       *pWinCloseNotify;
  int64_t     stateQualifiedAtNs;
  int64_t     stateStartTs;
  int64_t     stateEndTs;
  SArray     *stateEndKey;
  bool        stateEndKeyExact;
  uint64_t    stateWindowId;
} SSTriggerNotifyWindow;

typedef struct SEventLeafStreak {
  int32_t count;
  TSKEY   firstTs;
  TSKEY   lastTs;
  TSKEY   prevTsBeforeFirst;
} SEventLeafStreak;

typedef TRINGBUF(SSTriggerWindow) TriggerWindowBuf;

/*
 * State-window deferred/pending NULL tracking fields shared by both
 * realtime and history group structs.  Extracted so that helpers like
 * stResolveDeferredOnCut() can accept a single pointer instead of 11+
 * individual arguments.
 */
typedef struct SStateDeferredState {
  SArray *pStateVals;          /* SArray<SValue>, state column values */
  bool   *stateKeyDefined;    /* per-column defined flags */
  int64_t pendingNullStart;
  int32_t numPendingNull;
  int32_t numDeferredPartialNull;
  int32_t numDeferredTailAllNull;
  TSKEY   firstDeferredPartialNullTs;
  TSKEY   lastDeferredPartialNullTs;
  SArray *pPendingStateVals;   /* shadow state for deferred partial-NULL rows */
  bool   *pendingColTouched;   /* per-column: non-NULL seen in pending row */
  bool    hasPendingPartialNull;
} SStateDeferredState;

typedef struct SSTriggerPrevWindowState {
  STimeWindow window;
  bool        hasClosed;
  bool        recalcNextOpen;
  bool        recalcNextClose;
} SSTriggerPrevWindowState;

typedef struct SSTriggerNestedPeerSource {
  struct SSTriggerRealtimeGroup *pGroup;
  int64_t tableUid;
  int64_t readerTaskId;
  int32_t sourceIndex;
  int32_t subSourceIndex;

  SSTriggerNewTimestampSorter *pSorter;
  SSDataBlock                 *pOutputBlock;  // borrowed WAL slice, sorter output, or vtable merger output
  SSTriggerNewVtableMerger *pVtableMerger;
  SArray                   *pTrigColRefs;  // owned SArray<SSTriggerTableColRef>
  int32_t                   rowIndex;
  int32_t                   endRowIndex;
  int32_t                   eventTsIndex;
  int32_t                   errorCode;

  SSTriggerVirTablePseudoColRequest request;
  bool                              needsInput;
  bool                              waitingForTimeAlignSeed;
  bool                              inFlight;
  bool                              dataBound;
  bool                              eof;
  bool                              failed;
} SSTriggerNestedPeerSource;

typedef struct SSTriggerNestedInputRetry {
  SStreamNestedInputRoute           route;
  SSTriggerVirTablePseudoColRequest request;
} SSTriggerNestedInputRetry;

typedef struct SSTriggerGroupDurationState {
  bool         durationsFrozen;
  bool         durationTagErrLogged; /* suppress repeated invalid-tag ELOG */
  int64_t      frozenMaxDelayNs;
  STrueForInfo frozenEventTrueFor;
  STrueForInfo frozenStartTrueFor;
  STrueForInfo frozenEndTrueFor;
  STrueForInfo frozenStateTrueFor;
} SSTriggerGroupDurationState;

typedef struct SSTriggerStateClock {
  uint64_t windowId;
  int64_t qualifiedAtNs;
} SSTriggerStateClock;

typedef struct SSTriggerStateReplay {
  uint64_t rows;
  uint64_t digest;
  int64_t  firstTs;
  int64_t  lastTs;
  uint64_t openThrough;
  uint64_t closeThrough;
  uint64_t timerWindowId;
  int64_t  timerNs;
} SSTriggerStateReplay;
typedef struct {
  uint64_t id, retryUid;
  int32_t  pending;
  bool     ready;
} STimeAlignSeedAdmission;

typedef struct SSTriggerRealtimeGroup {
  struct SAlignedNormalPage       *alignedNormalPage;
  STimeAlignSeedAdmission          seedAdmission;
  struct STriggerTimeAlignGroup   *pTimeAlignStates;
  int64_t                          derivativeLogEpoch;  // changes with this point's cached Tag snapshot
  struct SSTriggerRealtimeContext *pContext;
  SWindowChainState               *pWindowChain;
  SWindowChainState               *alignedOrdinaryChain;
  SStreamTriggerPeerMerger        *pPeerMerger;
  const SWindowChainPeerGroup     *pNestedPeerGroup;           // borrowed until explicitly released before merger reset
  SArray                          *pNestedPeerSources;         // SArray<SSTriggerNestedPeerSource>
  SList                            nestedInputRetries;         // SList<SSTriggerNestedInputRetry>
  SList                            pendingNestedEvents;        // SList<SStreamNestedPendingCalcEvent>
  SList                            pendingNestedParWinEvents;  // SList<SStreamNestedPendingCalcEvent>
  SSHashObj                       *pNestedCacheScopes;         // SSHashObj<scope key, SStreamCacheScope>
  uint64_t                         nestedInputGeneration;
  bool                             nestedInputRegistered;
  bool                             nestedInputFailed;
  bool                             nestedInputCancelled;
  bool                             nestedPeerGroupPinned;
  int64_t                          gid;
  int32_t                          vgId;
  int32_t                          activeVtableCount;
  bool                             recalcNextWindow;
  bool                             firstClosePending;
  bool                             recalcNextOpen;
  TSKEY                            lastOpenRepairStart;
  struct SAlignedFutureRepair     *alignedFuture;
  uint64_t                         alignedRepairId;
  uint64_t                         alignedCatchupId;
  bool                             alignedDraining;
  TSKEY                            alignedInputFloor;  // first raw live body (inclusive)
  bool                             hasAlignedInputFloor;
  uint64_t                         ordinaryInputRound;
  int32_t                          ordinarySubmitVg;
  int64_t                          ordinarySubmitVer;
  TSKEY                            ordinarySubmitFloor;
  bool                             ordinaryOverlap;
  TSKEY                            ordinaryOverlapThrough;
  uint8_t                          ordinaryBinding[16];
  TSKEY                            alignedFixedThrough;
  uint8_t                         *alignedRepairBinding;   // identity of the group which admitted an unfinished repair
  STimeWindow                      timeAlignNestedRepair;  // changed input through the affected fixed parent end
  bool                             repairCountDisorder;
  STimeWindow                      countDisorderRange;
  // For EXT/federated groups only (vgId == 0): the taskId of the SSTriggerExtProgress
  // that owns this group, so group-col-value pulls can be routed to the right reader.
  int64_t                          extReaderTaskId;
  TD_DLIST_NODE(SSTriggerRealtimeGroup);

  SSHashObj *pWalMetas;  // Virtual: reader key; non-virtual: vgId
  SSHashObj *pCalcWalMetas;  // Virtual reader key, for source-selected streams using trigger rows
  // Virtual EXT trigger readers only: consumed ekey per reader key. INT64_MIN
  // marks a reader that has been seen but has nothing consumed yet. Lets a
  // reader that has not yet delivered rows past the group threshold accept its
  // full first range instead of being clipped by [oldThreshold+1, newThreshold].
  SSHashObj *pReaderConsumedEkeys;
  SObjList   tableUids;  // Virtual: slice ref; non-virtual: {uid, vgId}
  // Dedup set mirroring the virtual slice refs appended to tableUids; cleared
  // together with the list so the append path stays O(1) instead of rescanning.
  SSHashObj *pSeenTableUids;
  int64_t    oldThreshold;
  int64_t    newThreshold;

  union {
    SStateDeferredState ds;  /* for state window trigger */
    struct {  // for event window trigger with sub-event
      SSTriggerNotifyWindow parentWindow;
      char                 *pFirstSubWinOpenNotify;
      int32_t               numSubWindows;
      int32_t               conditionIdx;
      // streak state (start/end, always scalar  -  sub-event + start/end is rejected at parse time)
      int32_t startCondCount;
      TSKEY   startCondFirstTs;
      int64_t endCondCount;
      TSKEY   endCondFirstTs;
      SArray *activePath;       // SArray<int32_t>, envelope..leaf
      SArray *openNodeWindows;  // SArray<SSTriggerNotifyWindow>, same order as activePath
      SArray *leafStreaks;      // SArray<SEventLeafStreak>, one per event-tree leaf
      SArray *eventTreePrevWindows;  // Envelope at 0; siblings use parent node index + 1
      int32_t activeLeaf;       // leaf array index, -1 when no active leaf
    };
    int64_t totalCount;  // for count window trigger
  };
  STimeWindow prevWindow;                // last closed window or initial interval cursor
  bool        hasClosedWindow;           // the initial interval cursor is not a closed window
  bool        hasStartupOverlap;         // Only the initial time windows can span the history cutoff.
  TSKEY       startupLastTs;
  bool        startupPending;
  SArray     *pStartupLimits;            // SStartupReadLimit, only while an overlapping backfill window is open
  TSKEY       prevWindowRepairThrough;   // latest applied automatic COUNT replay frontier
  STimeWindow prevParentWindow;          // last closed parent event window
  bool        hasClosedParentWindow;
  SArray     *pPrevWindowSnapshots;       // original event predecessors for replay and MAX_DELAY
  TSKEY       countWindowStart;
  int64_t     countWindowIndex;
  SObjList    windows;                   // SObjList<SSTriggerWindow>, windows not yet closed
  SObjList    pPendingParWinCalcParams;  // SObjList<SSTriggerCalcParam>
  SObjList    pPendingCalcParams;        // SObjList<SSTriggerCalcParam>
  int64_t     prevParentWinStart;        // for event window trigger with parent windows
  bool        pendingWinOpen;            // for event window trigger and state window trigger
  char       *pPendWinOpenNotify;        // for event window trigger and state window trigger

  // Frozen per-group TRUE_FOR / max_delay values resolved from PARTITION BY tags at first use.
  SSTriggerGroupDurationState dur;
  SSTriggerStateTrueForRuntime *pStateTrueFor;
  SSTriggerStateReplay stateReplay;
  SArray *pStateReplayClocks;
  bool stateReplayValidated;

  // Fixed MAX_DELAY cutoff while a TIME_ALIGN round is drained across capped requests.
  // Store a stable object-pool node index instead of a window pointer so growing the shared
  // window pool cannot invalidate the cursor. Live-window mutations advance the generation
  // and restart the cursor once without requiring every batch to rescan processed windows.
  int64_t  maxDelayRoundCutoff;
  int64_t  maxDelayRoundDelayNs;
  int64_t  maxDelayRoundNextIdx;
  uint64_t windowsGeneration;
  uint64_t maxDelayRoundWindowsGeneration;
  bool     hasMaxDelayRound;
  // Cache the earliest delay deadline from a complete scan, invalidated by window generation or delay changes.
  int64_t  maxDelayScanEarliest;
  int64_t  maxDelayScanDelayNs;
  uint64_t maxDelayScanWindowsGeneration;
  bool     maxDelayScanValid;
  // A due window remains owed while its predecessor repair is pending.
  bool     maxDelayRepairDue;
  SArray  *pMaxDelayRepairWindows;
  bool     maxDelayRepairPrefixPending;
  // Admit at most one MAX_DELAY round between input polls.
  bool     maxDelayAwaitingInput;
  int64_t  maxDelayInputBarrierDeadline;
  bool     nestedCollectedInRound;
  int64_t  nextExecTime;  // used for max delay and batch window mode
  HeapNode heapNode;      // used for max delay and batch window mode
  bool     inMaxDelayHeap;
  int64_t  nestedCalcDeadline;
  int64_t  nestedPendingParamCount;
  bool     nestedCalcIndexed;
  int64_t  nestedLeafDeadline;
  bool     nestedLeafDeadlineValid;
  HeapNode nestedCalcHeapNode;

  // Idle trigger fields
  int64_t lastRecvTimeMono;                        // last receive time (monotonic clock ms)
  int64_t lastRecvTimeWall;                        // last receive time (wall clock ns)
  int64_t idleEventTimeWall;                       // idle event time (wall clock ns)
  uint8_t idleState;                               // 0=ACTIVE, 1=IDLE
  TD_DLIST_NODE(SSTriggerRealtimeGroup) alignedWorkNode;
  TD_DLIST_NODE(SSTriggerRealtimeGroup) idleNode;  // for groupsToCheckIdle list
} SSTriggerRealtimeGroup;

typedef struct SSTriggerHistoryGroup {
  STimeAlignSeedAdmission         seedAdmission;
  struct STriggerTimeAlignGroup  *pTimeAlignStates;
  struct SSTriggerHistoryContext *pContext;
  int64_t                         gid;
  TD_DLIST_NODE(SSTriggerHistoryGroup);

  STimeWindow recalcDataBounds;
  TSKEY       recalcLastScanTs;
  TSKEY       recalcScanEnd;
  SArray    *pVirtTableInfos;  // SArray<SSTriggerVirtTableInfo *>
  SSHashObj *pTableMetas;      // SSHashObj<tbUid, SSTriggerTableMeta>

  int64_t finishTs;
  int64_t predecessorRepairStart;
  // Flat EVENT parents have a separate predecessor chain during auto repair.
  int64_t parentFinishTs;
  int64_t parentPredecessorRepairStart;

  TriggerWindowBuf winBuf;
  union {
    STimeWindow nextWindow;  // for sliding/period trigger
    SStateDeferredState ds;  /* for state window trigger */
    struct {  // for event window trigger with sub-event
      SSTriggerNotifyWindow parentWindow;
      int32_t               numSubWindows;
      int32_t               conditionIdx;
      int64_t               startCondCount;
      TSKEY                 startCondFirstTs;
      int64_t               endCondCount;
      TSKEY                 endCondFirstTs;
      SArray               *activePath;       // SArray<int32_t>, envelope..leaf
      SArray               *openNodeWindows;  // SArray<SSTriggerNotifyWindow>, same order as activePath
      SArray               *leafStreaks;      // SArray<SEventLeafStreak>, one per event-tree leaf
      SArray               *eventTreePrevWindows;  // Envelope at 0; siblings use parent node index + 1
      int32_t               activeLeaf;       // leaf array index, -1 when no active leaf
    };
  };

  TSKEY                     lastTriggerTs;             // latest qualifying row in a time window
  STimeWindow        prevWindow;                // the last closed window
  TSKEY              countWindowStart;
  int64_t            countWindowIndex;
  STimeWindow        prevParentWindow;          // the last closed parent event window
  bool               hasClosedParentWindow;
  SObjList           pPendingParWinCalcParams;  // SObjList<SSTriggerCalcParam>
  SObjList           pPendingCalcParams;        // SObjList<SSTriggerCalcParam>
  SWindowChainState        *pWindowChain;
  SWindowChainState        *pAlignedLiveChain;
  SStreamTriggerPeerMerger *pPeerMerger;
  SArray                   *pNestedPeerSources;
  SList                     pendingNestedEvents;
  SList                     pendingNestedParWinEvents;
  SSHashObj                *pNestedCacheScopes;        // SSHashObj<scope key, SStreamCacheScope>
  int64_t            prevParentWinStart;        // for event window trigger with parent windows
  bool               pendingWinOpen;            // for event window trigger and state window trigger
  SSTriggerCalcParam pendingWinParam;           // for event window trigger and state window trigger
  bool               calcChecked;                // current history step already checked for this group
  bool               inputPastNotifyProgress;
  bool               pendingOpenConfirmedAtProgress;
  bool               suppressNextOpenWindow;
  HeapNode           heapNode;
  bool               inMaxDelayHeap;

  SSTriggerGroupDurationState dur;
  SSTriggerStateTrueForRuntime *pStateTrueFor;
  bool stateReplayValidated;
} SSTriggerHistoryGroup;

typedef enum ESTriggerContextStatus {
  STRIGGER_CONTEXT_IDLE = 0,
  STRIGGER_CONTEXT_GATHER_VTABLE_INFO,
  STRIGGER_CONTEXT_DETERMINE_BOUND,
  STRIGGER_CONTEXT_ADJUST_START,
  STRIGGER_CONTEXT_FETCH_META,
  STRIGGER_CONTEXT_ACQUIRE_REQUEST,
  STRIGGER_CONTEXT_CHECK_CONDITION,
  STRIGGER_CONTEXT_SEND_CALC_REQ,
  STRIGGER_CONTEXT_WAIT_RECALC_REQ,
  STRIGGER_CONTEXT_SEND_DROP_REQ,
} ESTriggerContextStatus;

typedef struct {
  uint64_t operation;
  int32_t  pending;
  int32_t  error;
  bool     ready;
} SSTriggerTimeAlignValidation;

typedef struct {
  uint64_t round, pageId;
  int32_t  vgId, count;
} STimeAlignWalCheckPage;

typedef struct SSTriggerWalProgress {
  bool                      historyGroupsInstalled;
  // The vnode-side task of this reader still has to receive SET_TABLE: it was added after the last
  // binding publish, or it answered a pull with TASK_NOT_READY. Scoped to the reader so a republish
  // triggered by one reader does not rebind the healthy ones.
  bool                      vtableBindingStale;
  bool                      vtableBindingRepublish;
  // Consecutive republish attempts this reader answered with a missing or not-ready task. Re-sending
  // clears the request retry count, so this is the only budget that bounds the republish loop.
  uint32_t                  vtableBindingRepublishFails;
  ESTriggerPullType          walMetaAfterBinding;
  bool                      notifyHistoryOnBinding;
  bool                      needsInitialBindingBoundary;
  uint32_t                  pullBindingRetries;
  int64_t                   historyValidationScanVer;
  uint64_t                  walLayoutGeneration[2];
  SArray                   *physicalAliases[2];  // Reader-local extra slots -> logical template slots
  SArray                   *walLogicalRanges[2];
  SArray                   *physicalWidths[2];  // widened flat columns read by this vnode
  SStreamTaskAddr          *pTaskAddr;    // reader task address
  uint64_t                  timeAlignRound;
  int64_t                   alignedDrainedVer;  // completed input page awaiting Runner acknowledgment
  // Reader deployment identity for nested history handoff.
  uint64_t previousSourceId;
  uint64_t timeAlignBoundSourceId;
  struct {
    SArray  *cells;
    void    *metaReply;
    int32_t  metaLen, offset;
    uint64_t pageId;
    int64_t  retryAt;
    bool     ready;
  } timeAlignWalCheck;
  int64_t                   timeAlignMaxVer;
  bool                      timeAlignHasVersion;
  bool                      zeroStartConfirmed;  // Cursor zero is a known WAL replay origin.
  void                     *timeAlignBoundRsp;  // staged until every Reader acknowledged this round
  int32_t                   timeAlignBoundLen;
  uint64_t                  timeAlignValidationAck;
  int64_t                   startVer;     // version to start realtime check
  int64_t                   replayStartVer;  // runtime-only restart WAL cursor; not checkpointed
  bool                      restartReplayLookupPending;  // replayStartVer awaits WAL ingest-time lookup
  void                     *restartReplayRsp;            // bounded first-page copy while lookup decides
  int32_t                   restartReplayRspLen;
  int32_t                   restartReplayRspCode;
  uint64_t                  restartReplayRspSeq;
  bool                      restartReplayResponseExpected;
  bool                      restartReplayRspStaged;
  int64_t                   stateHistoryStartVer;
  int64_t                   savedVer;     // version saved in checkpoint
  int64_t                   doneVer;      // version already processed
  int64_t                   lastScanVer;  // version of the last committed record in previous scan
  int64_t                   verTime;      // commit time of the last commit record in previous scan
  SStreamWalArchivePages    archivePages;  // current cursor and verified archive-only successors
  // Highest WAL version of a table-block row (virtual table add/retire) already applied by this
  // reader. The table block carries the WAL version of the record that produced the change, so it
  // shares the WAL timeline with savedVer, but it needs its own watermark: the WAL window ends at
  // savedVer and a replay of that window re-delivers the row recorded at savedVer, which was
  // already turned into a patch item. Checkpoint recovery restores it as savedVer - 1, because the
  // checkpoint stores the next cursor to read rather than the last consumed record. Rows of type
  // TABLE_BLOCK_ADD_RECHECK are stamped with a pull cursor instead of a record version and never
  // take part in this comparison.
  int64_t                   savedTbVer;
  SSTriggerPullRequestUnion pullReq;
  // nodelay GROUP_COL_VALUE owns pullReq until its logical request finishes.
  bool                      groupColValuePullInFlight;
  int64_t                   groupColValuePullGid;
  SArray                   *reqCids;         // SArray<col_id_t>
  SArray                   *reqCols;         // SArray<OTableInfo>
  SArray                   *reqUids;         // SArray<int64_t>
  SSHashObj                *uidInfoTrigger;  // SSHashObj<uid, SSHashObj<slotId, colId>>
  SSHashObj                *uidInfoCalc;     // SSHashObj<uid, SSHashObj<slotId, colId>>
  SArray                   *pVersions;       // SArray<int64_t>
  SArray                   *pHistoryValidateGroups;
  SSDataBlock              *pTrigBlock;
  SSDataBlock              *pCalcBlock;
  int32_t                   pendingPulls;    // in-flight pull counter for this WAL reader
  ESTriggerPullType         pullType;         // in-flight pull type for diagnostics
  int64_t                   versionsIdleSinceMonoUs;
} SSTriggerWalProgress;

typedef enum ESTriggerReaderWatermarkState {
  STRIGGER_READER_WATERMARK_ACTIVE = 0,
  STRIGGER_READER_WATERMARK_IDLE = 1,
  STRIGGER_READER_WATERMARK_FAILED = 2,
  STRIGGER_READER_WATERMARK_REMOVED = 3,
} ESTriggerReaderWatermarkState;

typedef struct SStreamReaderProgressSnapshot {
  int64_t taskId;
  int32_t nodeId;
  int64_t startVer;
  int64_t savedVer;
  int64_t doneVer;
  int64_t lastScanVer;
  int64_t verTime;
  int64_t lastInvalidVerTime;
  bool    externalSource;
} SStreamReaderProgressSnapshot;

typedef enum EStreamTriggerDebugGauge {
  STREAM_TRIGGER_GAUGE_REALTIME_SESSION = 1ULL << 0,
  STREAM_TRIGGER_GAUGE_HISTORY_SESSION = 1ULL << 1,
  STREAM_TRIGGER_GAUGE_ACTIVE_RECALC = 1ULL << 2,
  STREAM_TRIGGER_GAUGE_HISTORY_PROGRESS = 1ULL << 3,
  STREAM_TRIGGER_GAUGE_PENDING_PULL_RETRY = 1ULL << 4,
  STREAM_TRIGGER_GAUGE_PENDING_CALC_RETRY = 1ULL << 5,
  STREAM_TRIGGER_GAUGE_PENDING_RECALC_REQUEST = 1ULL << 6,
  STREAM_TRIGGER_GAUGE_LAST_CHECKPOINT = 1ULL << 7,
  STREAM_TRIGGER_GAUGE_CHECKPOINT_LOADED = 1ULL << 8,
  STREAM_TRIGGER_GAUGE_RECOVERING = 1ULL << 9,
  STREAM_TRIGGER_GAUGE_REALTIME_GROUP = 1ULL << 10,
  STREAM_TRIGGER_GAUGE_HISTORY_GROUP = 1ULL << 11,
  STREAM_TRIGGER_GAUGE_PENDING_NOTIFY = 1ULL << 12,
  STREAM_TRIGGER_GAUGE_META_POOL = 1ULL << 13,
  STREAM_TRIGGER_GAUGE_TABLE_UID_POOL = 1ULL << 14,
  STREAM_TRIGGER_GAUGE_WINDOW_POOL = 1ULL << 15,
  STREAM_TRIGGER_GAUGE_CALC_PARAM_POOL = 1ULL << 16,
  STREAM_TRIGGER_GAUGE_POOL_MEMORY = 1ULL << 17,
  STREAM_TRIGGER_GAUGE_RECALC_MEMORY = 1ULL << 18,
} EStreamTriggerDebugGauge;

typedef struct SStreamTriggerRecalcMemory {
  int64_t requestCount;
  int64_t requestBytes;
  int64_t versionHashBytes;
  int64_t readyQueueBytes;
  int64_t totalBytes;
} SStreamTriggerRecalcMemory;

typedef struct SStreamTriggerDebugGauges {
  SStreamTriggerRecalcMemory recalcMemory;
  int64_t  realtimeSessionCount;
  int64_t  historySessionCount;
  int64_t  activeRecalcCount;
  int64_t  pendingPullRetryCount;
  int64_t  pendingCalcRetryCount;
  int64_t  pendingRecalcRequestCount;
  int64_t  lastCheckpointAtMs;
  bool     checkpointLoaded;
  bool     recovering;
  int64_t  realtimeGroupCount;
  int64_t  historyGroupCount;
  int64_t  pendingNotifyCount;
  int64_t  metaPoolUsed;
  int64_t  metaPoolCapacity;
  int64_t  metaPoolBytes;
  int64_t  tableUidPoolUsed;
  int64_t  tableUidPoolCapacity;
  int64_t  tableUidPoolBytes;
  int64_t  windowPoolUsed;
  int64_t  windowPoolCapacity;
  int64_t  windowPoolBytes;
  int64_t  calcParamPoolUsed;
  int64_t  calcParamPoolCapacity;
  int64_t  calcParamPoolBytes;
  int64_t  poolMemoryBytes;
  int32_t  historyProgressPct;
  uint64_t validMask;
} SStreamTriggerDebugGauges;

typedef struct SStreamTriggerCommonDebugGauges {
  SStreamTriggerRecalcMemory recalcMemory;
  int64_t  activeRecalcCount;
  int64_t  pendingRecalcRequestCount;
  int32_t  historyProgressPct;
  uint64_t validMask;
} SStreamTriggerCommonDebugGauges;

typedef struct SStreamTriggerRealtimeDebugGauges {
  SStreamTriggerRecalcMemory recalcMemory;
  bool     present;
  int64_t  pendingPullRetryCount;
  int64_t  pendingCalcRetryCount;
  int64_t  lastCheckpointAtMs;
  bool     checkpointLoaded;
  bool     recovering;
  int64_t  realtimeGroupCount;
  int64_t  pendingNotifyCount;
  int64_t  metaPoolUsed;
  int64_t  metaPoolCapacity;
  int64_t  metaPoolBytes;
  int64_t  tableUidPoolUsed;
  int64_t  tableUidPoolCapacity;
  int64_t  tableUidPoolBytes;
  int64_t  windowPoolUsed;
  int64_t  windowPoolCapacity;
  int64_t  windowPoolBytes;
  int64_t  calcParamPoolUsed;
  int64_t  calcParamPoolCapacity;
  int64_t  calcParamPoolBytes;
  uint64_t validMask;
} SStreamTriggerRealtimeDebugGauges;

typedef struct SStreamTriggerHistoryDebugGauges {
  SStreamTriggerRecalcMemory recalcMemory;
  bool     present;
  int64_t  pendingPullRetryCount;
  int64_t  pendingCalcRetryCount;
  int64_t  historyGroupCount;
  int64_t  pendingNotifyCount;
  int64_t  calcParamPoolUsed;
  int64_t  calcParamPoolCapacity;
  int64_t  calcParamPoolBytes;
  uint64_t validMask;
} SStreamTriggerHistoryDebugGauges;

/* Per (trigger task, EXT reader task) progress maintained by the trigger
 * driver. Sibling of SSTriggerWalProgress; lives in SSTriggerRealtimeContext
 * .pReaderExtProgress as SSHashObj<int64_t taskId, SSTriggerExtProgress*>.
 * P0 only defines the struct; producer/consumer is added in P3.
 * See DS section 6.2.2 for full field semantics. */
typedef struct SSTriggerExtProgress {
  SStreamTaskAddr *pTaskAddr;            // EXT reader task address
  SStreamTaskAddr  retiredTaskAddr;
  struct SSTriggerExtProgress *pNextRetired;
  bool            retired;
  SSHashObj       *triggerSideUidMaxTs;  // SSHashObj<int64_t uid, int64_t maxTs>;
                                         // trigger-side watermark map; sent on
                                         // every PULL so reader never stores it.
  SSHashObj       *recoveryCheckpointMaxTs;  // SSHashObj<int64_t uid, int64_t maxTs>;
                                             // FROZEN per-run recovery boundary: restored from the
                                             // checkpoint (or bootstrap) and never advanced afterwards.
                                             // The recovery filter dedups only rows below this boundary.
  SSHashObj       *recoveryCheckpointGroupMaxTs;  // SSHashObj<(registryEntryId, virtualGid), int64_t maxTs>;
                                                   // frozen per-group recovery boundary for virtual external
                                                   // bindings, same lifecycle as recoveryCheckpointMaxTs.
  SSHashObj       *pCompletedCutoffMaxTs;    // SSHashObj<int64_t registryEntryId, int64_t maxTs>;
                                             // rolling completed-cutoff advanced by successful calc
                                             // completion (stRealtimeContextUpdateExtCompletedCutoffForGroup);
                                             // serialized at checkpoint generation and restored into the
                                             // frozen recovery maps on the next restart.
  SSHashObj       *pCompletedCutoffGroupMaxTs;  // SSHashObj<(registryEntryId, virtualGid), int64_t maxTs>;
                                                // per-group rolling completed-cutoff, mirrors the frozen
                                                // per-group map.
  SSHashObj       *pUidWindow;           // SSHashObj<int64_t uid, SExtUidWindow>;
                                         // uid -> {skey,ekey} collected from the latest
                                         // META_EXT response; sent with DATA_EXT pull;
                                         // owned by this struct, freed after DATA pull is sent.
  SSHashObj       *pCalcUidWindow;       // SSHashObj<int64_t uid, SExtUidWindow>;
                                         // accumulated uid -> {skey,ekey} across all
                                         // DATA_EXT rounds that arrived while CALC_DATA_EXT
                                         // was deferred by maxDelay; each new DATA_EXT round
                                         // merges its pUidWindow here (skey=min, ekey=max)
                                         // instead of replacing.  Freed after CALC_DATA_EXT
                                         // response.
  SSHashObj       *pUidToGid;            // SSHashObj<int64_t uid, int64_t groupId>;
                                         // populated from META_COL_GROUP_ID in every
                                         // META_EXT/META_DATA_EXT response so that trigger
                                         // groups can be keyed by the reader's PARTITION BY
                                         // groupId (which may merge several uids) instead of
                                         // by raw uid.  Persists for the lifetime of this
                                         // progress (not cleared per-request like pUidWindow).
  SSHashObj       *pLastTsUidToGid;      // SSHashObj<int64_t uid, int64_t groupId>;
                                         // one entry per uid reported by the LAST_TS_EXT
                                         // bootstrap.  The META scan filters with
                                         // "ts > maxTs", so a reader whose remote rows all
                                         // predate that cutoff never reports a uid through
                                         // META_EXT and pUidToGid stays empty; the bootstrap
                                         // is then the only reader-confirmed uid set (and is
                                         // authoritative even for partial SERIES conditions,
                                         // unlike a reconstructed Influx tagset key).  Used
                                         // by stRealtimeContextEnsureVirtualExtCalcUidWindow.
  SSDataBlock     *pTrigDataBlock;       // owned data block returned by DATA_EXT/META_DATA_EXT;
                                         // borrowed by pSlices during trigger-side checks;
                                         // freed in stExtProgressDestroy and on next trigger
                                         // data response.
  SSDataBlock     *pCalcDataBlock;       // owned data block returned by CALC_DATA_EXT;
                                         // borrowed by pCalcSlices during %%trows calc;
                                         // freed in stExtProgressDestroy and on next CALC_DATA_EXT.
  int64_t          lastTsNs;             // driver-internal heuristic only;
                                         // NOT persisted, NOT in heartbeat,
                                         // undefined for InfluxDB multi-uid.
  int64_t          deploymentGeneration; // generation confirmed by external reader deployment.
  int64_t          inFlightDeploymentGeneration; // generation attached to the current in-flight pull.
  int64_t          lastSuccessfulPullTsNs; // timestamp of the latest non-stale successful pull.
  int32_t          pendingPulls;         // independent in-flight counter for this EXT reader.
  int32_t          pendingCalcPulls;     // in-flight CALC_DATA_EXT counter for this EXT reader.
  int8_t           watermarkState;       // ESTriggerReaderWatermarkState.
  bool             stateReplayExhausted; // source returned EOF during S/E reconstruction
  void            *pullReq;              // in-flight pull request handle, or NULL
  STraceId         inFlightPullTraceId;  // Trace id of the sole pull, or zero after pulls overlap.
                                         // Used only for teardown logging; not persisted or in heartbeat.
  ESTriggerPullType pullType;            // last in-flight pull type; used when
                                         // reader returns NO_DATA without payload.
  struct SStreamTriggerTask *pOwnerTask; // back ref for async PULL callback
  int32_t          sessionId;            // back ref for stTriggerTaskAddWaitSession
  int64_t          pendingGroupColValGid; // gid of the in-flight GROUP_COL_VALUE_EXT pull, if pullType == STRIGGER_PULL_GROUP_COL_VALUE_EXT
} SSTriggerExtProgress;

// (gid, pProgress) for nodelay create-table; each gid must be pulled from its owning reader
typedef struct {
  int64_t               gid;
  SSTriggerWalProgress *pProgress;
  int64_t               retryAt;      // Wall-clock wakeup after a local send failure.
  int32_t               attemptCount;  // 1-based, excludes admission waits and unattempted tables.
  int32_t               admissionDelayMs;
  int8_t                deferredBatches;  // Consecutive replies in which no table was attempted.
  bool                  transientGroupColVals;
  bool                  hasFallbackReader;
  bool                  resolved;
  SArray               *values;  // Owned until transferred to a create-only slot.
} SSTriggerPendingCreateTableEntry;

typedef enum ESTriggerWalMode {
  STRIGGER_WAL_META_ONLY,
  STRIGGER_WAL_META_WITH_DATA,
  STRIGGER_WAL_META_THEN_DATA,
} ESTriggerWalMode;

typedef struct SSTriggerVTablePatchItem {
  int64_t         vtbUid;
  int64_t         ver;
  int32_t         vgId;
  ETableBlockType op;
} SSTriggerVTablePatchItem;

// External terminal references are intentionally kept out of pOrigTableCols:
// that map drives vnode/WAL reader deployment and therefore has no source
// identity. The registry is populated while VTABLE_INFO is collected; mnode
// later completes sourceType and assigns the stable deployment identity.
typedef struct SSTriggerExtOrigTableBinding {
  int64_t  bindingId;
  int64_t  virtualUid;
  int64_t  virtualGid;
  col_id_t virtualColId;
  int8_t   kind;
  int32_t  virtualSlot;
  int32_t  resultColumnSlot;
  char     externalColumn[TSDB_COL_NAME_LEN];
} SSTriggerExtOrigTableBinding;

#define STRIGGER_EXT_SOURCE_TYPE_UNRESOLVED (-1)

typedef struct SSTriggerExtOrigTableRef {
  int64_t registryEntryId;  // zero until source metadata assigns the registry entry
  int8_t  refType;
  int8_t  sourceType;       // STRIGGER_EXT_SOURCE_TYPE_UNRESOLVED until mnode lookup completes
  int64_t sourceConfigVersion;
  SStreamTaskAddr readerTaskAddr;
  int32_t         acceptedBindingCount;
  bool            readerCleanupPending;  // Reader address retained for deferred management cleanup.
  SArray         *pReaderCleanupAddrs;   // SArray<SStreamTaskAddr>, deferred cleanup addresses.
  char    sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  char    schemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char    dbName[TSDB_DB_NAME_LEN];
  char    tableName[TSDB_TABLE_NAME_LEN];
  int32_t tagCondLen;
  char   *tagCondJson;
  char   *canonicalKey;
  SArray *bindings;  // SArray<SSTriggerExtOrigTableBinding>
  // Virtual-table UIDs that reference this external identity even when they
  // contribute no bound column (for example COUNT(*) over %%trows).
  SArray *vtableUids;  // SArray<int64_t>
  // virtualGid -> SArray<SSTriggerExtOrigTableBinding*>: lazily built index over bindings so a
  // per-group lookup is O(1) instead of rescanning every binding. Cleared on destroy and when
  // bindings are appended (patch merge), then rebuilt on next use.
  SSHashObj *pGidToBindings;
  // Lazily built membership index over bindings (TRIGGER peer pairs and virtual tables that own a
  // CALC binding).  Shared by every response that fans this ref out instead of being rebuilt per
  // response, and invalidated together with pGidToBindings whenever bindings or the virtual target
  // list change.  Opaque here: the layout lives in streamTriggerTask.c.
  struct STriggerExtBindingIndex *pBindingIndex;
} SSTriggerExtOrigTableRef;

typedef struct SSTriggerVTablePatchContext {
  SSHashObj *pPatchItems;          // SSHashObj<vtbUid, SSTriggerVTablePatchItem>
  SArray    *pVirTableInfoRsp;     // SArray<VTableInfo>
  SSHashObj *pOrigTableCols;       // SSHashObj<dbname, SSHashObj<tbname, SSTriggerOrigColumnInfo>*>
  SArray    *pExtOrigTableRefs;    // SArray<SSTriggerExtOrigTableRef>
  SArray    *pExtRegistryPatchIds; // SArray<int64_t>
  SArray    *pExtCleanupRefs;      // SArray<SSTriggerExtOrigTableRef>
  bool       extRegistryPatchPrepared;
  // Consecutive failures of the patch prepare step in the current patch round, and the monotonic
  // timestamp (ms) of the first failure of that streak. Reset when the round ends, either committed
  // or escalated as a task-level failure.
  int32_t    prepareFailures;
  int64_t    prepareFirstFailureMs;
} SSTriggerVTablePatchContext;

typedef struct SSTriggerPeriodSourceKey {
  int64_t                gid;
  int64_t                uid;
  int64_t                generation;
  SSTriggerReaderDataKey readerKey;
} SSTriggerPeriodSourceKey;

typedef struct SSTriggerPeriodBindingKey {
  int64_t generation;
  int64_t virtualUid;
} SSTriggerPeriodBindingKey;

typedef struct SSTriggerPeriodReader {
  int64_t  nextVer;
  int64_t  pendingVer;
  uint64_t committedToken;
  uint64_t pendingToken;
  int32_t  error;
  bool     atCutoff;
} SSTriggerPeriodReader;

typedef struct SSTriggerPeriodGroup {
  int32_t vgId;
  bool    hasInput;
} SSTriggerPeriodGroup;

typedef struct SSTriggerPeriodCycle {
  STimeWindow                  window;
  int64_t                      streamId;
  int64_t                      taskId;
  int64_t                      sessionId;
  SSHashObj                   *pGroups;   // gid -> SSTriggerPeriodGroup
  SSHashObj                   *pSources;  // SSTriggerPeriodSourceKey -> cache-local source id
  SSHashObj                   *pReaders;  // vgId -> SSTriggerPeriodReader
  void                        *pDataCache;
  SSHashObj                   *pBindings;  // SSTriggerPeriodBindingKey -> owned SSTriggerVirtTableInfo*
  int64_t                      bindingGeneration;
  bool                         sealed;
} SSTriggerPeriodCycle;

int32_t stRealtimePeriodCreate(int64_t streamId, int64_t taskId, int64_t sessionId, STimeWindow window,
                               SSTriggerPeriodCycle **ppCycle);
int32_t stRealtimePeriodBeginBatch(SSTriggerPeriodCycle *pCycle, int32_t readerId, uint64_t token, int64_t firstVer,
                                   int64_t nextVer, bool *pAccepted);
int32_t stRealtimePeriodCollectMeta(SSTriggerPeriodCycle *pCycle, int32_t readerId, uint64_t token, int64_t gid,
                                    int32_t vgId);
int32_t stRealtimePeriodCollectData(SSTriggerPeriodCycle *pCycle, int32_t readerId, uint64_t token,
                                    const SSTriggerPeriodSourceKey *pKey, SSDataBlock *pBlock, int32_t startIdx,
                                    int32_t endIdx, int32_t tsSlotId);
int32_t stRealtimePeriodCommitBatch(SSTriggerPeriodCycle *pCycle, int32_t readerId, uint64_t token, bool atCutoff);
int32_t stRealtimePeriodSeal(SSTriggerPeriodCycle *pCycle, bool *pSealed);
// Merge consecutive sealed cycles; on failure both must be discarded by task teardown.
int32_t stRealtimePeriodMerge(SSTriggerPeriodCycle *pPending, SSTriggerPeriodCycle *pCycle);
void    stRealtimePeriodDestroy(SSTriggerPeriodCycle **ppCycle);

typedef struct SSTriggerPeriodState SSTriggerPeriodState;

struct SSTriggerRealtimeContext {
  bool                       timeAlignWaiting;
  SSTriggerPeriodState      *pPeriod;
  struct SStreamTriggerTask *pTask;
  SSTriggerNestedRecovery   *pRecovery;
  EStreamTriggerType         triggerType;
  bool                       nestedWindowPlan;
  bool                       suppressOutput;
  bool                       stateTrueForHistoryApplied;
  bool                       stateTrueForHistoryCheckpointPending;
  bool                       stateTrueForInitialCheckpoint;
  bool                       stateReplayExhaustionChecked;
  bool                       stateRecoveryScheduling;
  int32_t                    stateRecoveryGroupIter;
  int64_t                    stateRecoveryGroupGid;
  int64_t                    sessionId;
  uint64_t                   nextNestedInputGeneration;
  ESTriggerWalMode           walMode;
  ESTriggerContextStatus     status;
  // The last dispatch pass found materialized calc work that could not obtain
  // a runner.
  bool                       calcDispatchBlocked;
  // A name lookup suspends this context until its group-value response is cached.
  bool                       notifyGroupColValuePending;
  int64_t                    notifyGroupColValueGid;
  // 0, STRIGGER_PULL_WAL_META_NEW or STRIGGER_PULL_WAL_META_DATA_NEW.
  int8_t notifyIdleContinuation;

  SSHashObj                  *pReaderWalProgress;  // SSHashObj<vgId, SSTriggerWalProgress>
  SSHashObj                  *pReaderExtProgress;  // SSHashObj<int64_t taskId, SSTriggerExtProgress*>; NULL until P3 producer is introduced (DS section 6.1.3)
  SSTriggerExtProgress        *pRetiredExtProgress;
  // gid -> SArray<SSTriggerExtOrigTableRef*> of the task's refs carrying a binding for the gid.
  // Lazy cache so a single-group completed-cutoff update is O(refs-of-group) instead of rescanning
  // every registry per group; invalidated when the task's refs array is replaced (registry patch).
  SSHashObj                   *pGidToExtRefs;
  int32_t                     curReaderIdx;
  int32_t                     metaPullReaderIdx;
  int32_t                     metaPullRoundRemaining;
  bool                        metaPullRoundHasMore;
  bool                        catchUp;  // whether all readers have caught up the latest wal data
  bool                        continueToFetch;
  bool                        walScanIncomplete;  // archive skip budget exhausted on the current WAL page
  int64_t                     archiveRepollDeadlineNs;  // monotonic, shared by the current reader batch
  SSTriggerVTablePatchContext patchContext;
  // Set when readers are added at runtime (e.g. calc readers deployed after the initial
  // binding publish). Their vnode-side task starts unbound and must receive SET_TABLE
  // before it can serve data pulls. The per-reader SSTriggerWalProgress.vtableBindingStale
  // flag records which readers still need it.
  bool bindingsDirty;
  // Earliest time the failed binding republish may be retried, so a persistent failure is not
  // re-attempted (and re-logged) on every pull response.
  int64_t bindingsRetryAtNs;
  ESTriggerPullType bindingRepublishContinuation;

  SSDataBlock *pMetaBlock;
  SSDataBlock *pDeleteBlock;
  SSDataBlock *pTableBlock;
  SArray      *pTempSlices;  // SSArray<{gid, uid, startIdx, endIdx}>
  // Owns EXT blocks still borrowed by pSlices or pCalcSlices after a rebind.
  SArray      *pStaleExtDataBlocks;
  SSHashObj   *pRanges;      // SSHashObj<gid, STimeWindow>

  SSHashObj *pGroups;  // SSHashObj<gid, SSTriggerRealtimeGroup*>
  SSHashObj *pOrdinaryBeforeInput;      // confirmed chains touched by the active reader round
  SSHashObj *pRecoveredOrdinary;        // gid -> original unfinished nested state at the saved WAL cut
  SSHashObj *pRecoveredAlignedRepairs;  // gid -> compact obligation, until the live group materializes
  SSHashObj *pRecoveredPrevWindows;  // SSHashObj<gid, checkpointed EXT predecessor state>
  TD_DLIST(SSTriggerRealtimeGroup) groupsToCheck;
  TD_DLIST(SSTriggerRealtimeGroup) groupsToCheckIdle;  // groups to check for idle timeout
  Heap                   *pMaxDelayHeap;
  Heap                   *pNestedCalcHeap;
  int64_t                 nestedPendingParamCount;
  int32_t                 maxDelayAwaitingInputCount;
  bool                    nestedDueCollectionPending;
  SSTriggerRealtimeGroup *pMinGroup;
  SArray                 *groupsToDelete;
  SSHashObj              *pGroupColVals;  // SSHashObj<gid, SArray<SStreamGroupValue>*>
  SSHashObj              *pRollupTbCount;      // SSHashObj<gid, int32_t>
  SSHashObj              *pRollupTbCountSeen;  // SSHashObj<{vgId, gid}, int32_t>

  // these fields need to be cleared each round
  bool       needCheckAgain;
  SSHashObj *pSlices;  // Trigger slices retained until every group on the page is checked.
  SSHashObj *pCalcSlices;  // Calc responses must not replace unchecked trigger input.
  SObjList   dumpTableUids;  // SObjList<{uid, vgId}>, backup ids for repeated check in one round
  // these fields are shared by all groups and need to reset for each group
  bool                         needPseudoCols;
  bool                         needMergeWindow;
  SSTriggerNewTimestampSorter *pSorter;
  SSTriggerNewVtableMerger    *pMerger;
  SArray                      *pParentWindows;  // SArray<SSTriggerNotifyWindow>, valid parent windows in this round
  SArray                      *pWindows;        // SArray<SSTriggerNotifyWindow>, valid windows in this round
  SSHashObj                   *pSparseWindows;  // pending sliding windows, retained across pseudo-column pulls
  SArray                      *pNotifyParams;   // SArray<SSTriggerCalcParam>
  STimeWindow                  calcRange;
  SSTriggerCalcParam          *pCurParam;
  int64_t                      curParamRows;
  int64_t                      lastSentWinEnd;
  bool                         calcWalPulled;
  SObjList                     pAllCalcTableUids;  // SObjList<{uid, vgId}>
  // Dedup set mirroring the virtual slice refs appended to pAllCalcTableUids;
  // cleared together with the list so the append path stays O(1) per binding.
  SSHashObj                   *pSeenCalcTableUids;
  SObjList                     pCalcTableUids;     // SObjList<{uid, vgId}>
  SSTriggerNewTimestampSorter *pCalcSorter;
  SSTriggerNewVtableMerger    *pCalcMerger;
  SSDataBlock                 *pExtCalcFilterBlock;  // Reused filtered EXT calc block for unordered source rows.
  void                        *pNestedCalcMaterialization;  // SRealtimeNestedCalcMaterialization
  // these fields are shared by all groups and do not need to reset for each group
  STimeWindow           periodWindow;  // for period trigger
  bool                  periodWindowClamped;  // restored periodWindow already passed lookback/catch-up clamping
  bool                  periodNoWalDispatchPending;  // no-WAL PERIOD tick awaits calc/notify completion
  bool                  periodNoWalFailed;  // no-WAL PERIOD dispatch failed; keep the tick unconfirmed
  SArray               *pPeriodRestoredGroups;  // SArray<{gid, vgId}> restored PERIOD groups
  SSTriggerCalcRequest *pCalcReq;
  SColumnInfoData       stateCol;       // for state window trigger with expr
  SColumnInfoData       eventStartCol;  // for event window trigger
  SColumnInfoData       eventEndCol;    // for event window trigger
  SObjPool              metaPool;       // SObjPool<SSTriggerWalMeta>
  SObjPool              tableUidPool;   // SObjPool<{uid, vgId}>
  SObjPool              windowPool;     // SObjPool<SSTriggerWindow>
  SObjPool              calcParamPool;  // SObjPool<SSTriggerCalcParam>
  int64_t               lastMetaPoolShrinkMonoUs;
  int64_t               lastCalcParamPoolShrinkMonoUs;
  int64_t               lastRetainedBufferLargeUseMonoUs;

  void     *pCalcDataCache;
  SHashObj *pCalcDataCacheIters;

  SList   retryPullReqs;  // SList<SSTriggerPullRequest*>
  SList   dropTableReqs;  // SList<SSTriggerDropRequest*>
  int32_t dropReqIndex;

  bool    haveReadCheckpoint;
  uint64_t                     timeAlignRound;
  int32_t                      timeAlignBoundsPending;
  uint64_t                     timeAlignWalReplyRound;  // first WAL reply makes this round ineligible for an idle close
  int64_t                      timeAlignWalCheckRetryAt;
  uint64_t                     timeAlignAbortedRound;
  SSHashObj                   *timeAlignRepairEnds;
  SSTriggerTimeAlignValidation timeAlignValidation;
  struct STriggerResultChecks *resultChecks;  // pending destination checks owned by this session
  bool                         timeAlignRestart;
  // Restart lookups are task-wide. Hold every Reader's first WAL page until
  // all ingests resolve so no group or recalc consumes a provisional range.
  bool     restartReplayDecisionPending;
  bool     restartReplayDeferredForStateHistory;
  uint64_t nextRestartReplayRspSeq;
  bool     boundDetermined;
  bool    recovering;
  bool    extCheckpointRecovered;
  bool    needAlignWalForExtTrigger;  // Mixed WAL/EXT trigger data must pull WAL rows before checking groups.
  int64_t lastCheckpointTime;
  int64_t walStallDeadlineUs;           // Monotonic deadline while scanned WAL is ahead of completed WAL.
  int64_t walCheckpointMaxDelayCutoff;  // Dispatch deadlines through the local write completion time before new WAL.
  SArray *pWalCheckpointWaits;          // Realtime slots captured after the paused WAL input has been dispatched.
  int32_t walCheckpointWaitIndex;       // First captured slot whose completion has not been observed.
  bool    drainingWalCheckpoint;
  int32_t walStallError;

  // LAST_TS create-table: need groupInfo before send create-table req; pull GROUP_COL_VALUE first
  SArray *pPendingCreateTableGids;  // SArray<SSTriggerPendingCreateTableEntry>, (gid, pProgress) per reader
  size_t  pendingCreateTableIndex;  // First entry awaiting a successful create request.
  SArray *createPullGids;           // One outstanding Reader request for the current batch.
  int32_t createBatchesInFlight;
  int32_t createError;
  TD_DLIST(SSTriggerRealtimeGroup) groupsWithAlignedWork;  // groups following a corrected window chain
  int32_t calcGroupValueMisses;   // While nonzero, the current calculation still needs its partition values.
  int64_t calcGroupValueWakeId;   // Identifies the delayed retry of the original Reader.
  int64_t lastVersionsCheckMonoUs;
  int64_t lastWalBlockCheckMonoUs;
  int64_t walBlockIdleSinceMonoUs;
};

typedef struct SSTriggerTsdbProgress {
  SStreamTaskAddr           taskAddr;   // reader task address (owned copy)
  SSTriggerPullRequestUnion pullReq;
  SArray                   *reqCids;     // SArray<col_id_t>
  SArray                   *metaUids;
  SSHashObj                *pSourceGroups;
  SArray                   *pMetadatas;  // SArray<SSDataBlock*>
  bool                      metaHasMore;
  bool                      metaScanRestarted;
  bool                      triggerDataHasMore;
  int64_t                   version;
  bool                      timeAlignBound;
  int64_t                   timeAlignStagedVersion;
  uint64_t                  timeAlignStagedSourceId;
  uint64_t                  timeAlignSourceId;
  uint64_t                  timeAlignValidationAck;
  uint64_t                  timeAlignIndexRequest;  // outstanding FIRST_TS or metadata pull
} SSTriggerTsdbProgress;

// While probing backwards, rows within each frozen history step still arrive in forward order.
typedef struct {
  SSTriggerHistoryGroup *group;
  int64_t                needed;
  TSKEY                  first, last, right, boundary;
  bool                   hasRows, hasRight, hasBoundary;
} STimeAlignPrefixProbe;

typedef struct SSTriggerHistoryContext {
  bool                         forceNotifyHistory;
  struct SAlignedFutureRepair *alignedFuture;
  uint64_t                     alignedRepairId;
  TSKEY                        alignedInputFloor;
  bool                         alignedFlush;
  int32_t                      alignedStaged;
  bool                         alignedReplaySuffix;
  TSKEY                        alignedReplayAfter;
  SArray                      *alignedTailEvents;
  bool                         alignedConfirmedAdvanced;
  bool                         alignedTailAdvanced;
  int32_t                      alignedFutureCalcError;
  bool                         alignedChainPosted;
  bool                         alignedChainCommitted;
  STimeAlignPrefixProbe        prefixProbe;
  SSTriggerHistoryGroup       *pTimeAlignIntervalProbe;  // borrowed through the first metadata step
  bool                         timeAlignWaiting;
  bool                         hasTimeAlignChange;
  STimeWindow                  timeAlignChange;
  uint64_t                     timeAlignSourceUid;
  struct SStreamTriggerTask *pTask;
  int64_t                    sessionId;
  ESTriggerContextStatus     status;
  bool                       executionInitialized;
  // A name lookup suspends this context until its group-value response is cached.
  bool                       notifyGroupColValuePending;
  int64_t                    notifyGroupColValueGid;

  int64_t              gid;
  STimeWindow          scanRange;
  TSKEY                predecessorScanThrough;  // request frontier before FIRST_TS narrows an empty scan
  STimeWindow          calcRange;
  STimeWindow          stepRange;
  STimeWindow          openRepairPrevWindow;  // captured OPEN predecessor, possibly NULL
  bool                 isHistory;
  bool                           startupCloses;  // calcRange holds the first and last inclusive close timestamps
  int32_t                        startupVgId;  // captured by the realtime worker
  STimeWindow                    startupStarts;
  STimeWindow                    startupPrev;
  SArray                        *pStartupLimits;
  TSKEY                          startupCalcStart;
  bool                 openWindowRepair;
  bool                 stateWindowPreview;
  int32_t              statePreviewVgId;
  bool                 stateWindowCloseRepair;
  uint64_t             stateWindowId;
  uint64_t             stateInputRevision;
  SSTriggerCalcParam   *pStateWindowSnapshot;
  bool                 ownsOpenRepairHold;
  bool                 openRepairPrevCaptured;
  bool                 needTsdbMeta;
  bool                 finishCheck;
  bool                 pendingToFinish;
  SArray              *pContributors;  // SArray<SStreamRecalcContributor>
  struct SSTriggerRecalcRequest *pManualRecalcRequest;
  SSHashObj                     *pManualRecalcGroups;
  int32_t                        manualBatchReaderCount;
  int32_t                        manualBatchError;
  bool                           manualBatchRunnerFailurePending;
  int64_t              derivativeLogEpoch;
  uint64_t             progressStepId;
  uint64_t             nextProgressRequestToken;
  SStreamProgressRange historyProgressStepRange;
  bool                 historyProgressTriggerDone;
  bool                 historyProgressReaderCompleting;
  TD_DLIST(SStagedNestedLeafEffects) pendingNestedLeafEffects;

  uint64_t                     timeAlignRound;
  int32_t                      timeAlignBoundsPending;
  bool                         timeAlignReady;
  bool                         timeAlignRestart;
  STimeWindow                  timeAlignOriginalScan;
  int32_t                      timeAlignBoundaryRetries;
  int64_t                      timeAlignBoundaryRetryAt;
  bool                         timeAlignRepair;
  SSTriggerTimeAlignValidation timeAlignValidation;
  struct STriggerResultChecks *resultChecks;  // pending destination checks owned by this session
  SArray                      *timeAlignBodies;
  SArray                      *timeAlignReaders;     // frozen, one SStreamTaskAddr per vgroup
  int64_t                      bindingRoundReaderId;
  int64_t                      bindingRoundRetryAtNs;
  int32_t                      bindingRoundRetries;
  SSHashObj *pReaderTsdbProgress;  // SSHashObj<vgId, SSTriggerTsdbProgress>
  int32_t    curReaderIdx;
  size_t     historyPresencePageBytes;
  size_t     historyPresenceMemoryLimit;
  size_t     historyPresenceAllocMisses;
  size_t     historyPresenceReaderFetches;
  TSKEY      historyCommonEnd;
  bool       historyCommonExecution;
  bool       historyMetadataPrefetched;
  STimeWindow historyPrefetchRange;
  int64_t    historyPrefetchStartUs;
  int64_t    historyMetaStartUs;
  int64_t    historyMetaReadyUs;
  int64_t    historyFirstDispatchUs;
  int32_t    recalcBoundsReplies;
  SArray    *recalcEnds;

  SSHashObj *pFirstTsMap;  // SSHashObj<gid, int64_t>, for sliding trigger
  int32_t    trigDataBlockIdx;
  SArray    *pTrigDataBlocks;  // SArray<SSDataBlock*>
  int32_t    calcDataBlockIdx;
  SArray    *pCalcDataBlocks;  // SArray<SSDataBlock*>

  SSHashObj *pGroups;
  TD_DLIST(SSTriggerHistoryGroup) groupsToCheck;
  TD_DLIST(SSTriggerHistoryGroup) groupsForceClose;
  Heap                  *pMaxDelayHeap;
  SSTriggerHistoryGroup *pMinGroup;
  SSHashObj             *pGroupColVals;  // SSHashObj<gid, SArray<SStreamGroupValue>*>
  SSHashObj             *pRollupTbCount;      // SSHashObj<gid, int32_t>
  SSHashObj             *pRollupTbCountSeen;  // SSHashObj<{vgId, gid}, int32_t>

  // these fields are shared by all groups and do not need to be destroyed
  bool                    reenterCheck;
  int32_t                 tbIter;
  SSTriggerVirtTableInfo *pCurVirTable;   // only for virtual tables
  SSTriggerTableMeta     *pCurTableMeta;  // only for non-virtual tables
  SSTriggerMetaData      *pMetaToFetch;
  SSTriggerTableColRef   *pColRefToFetch;
  SSTriggerCalcParam     *pParamToFetch;
  STimeWindow             paramCalcRange;
  SSTriggerCalcRequest   *pCalcReq;
  SArray                 *pNestedCalcRanges;  // SArray<SHistoryNestedCalcRange>
  int64_t                 lastSentWinEnd;
  // these fields are shared by all groups and need to be destroyed
  SSTriggerTimestampSorter *pSorter;
  SSTriggerVtableMerger    *pMerger;
  SArray                   *pSavedWindows;  // for sliding trigger and session window trigger
  SArray                   *pInitWindows;   // for sliding trigger and session window trigger
  SArray                   *pNotifyParams;  // SArray<SSTriggerCalcParam>
  SObjPool                  calcParamPool;  // SObjPool<SSTriggerCalcParam>
  int64_t                   lastCalcParamPoolShrinkMonoUs;

  void     *pCalcDataCache;
  SHashObj *pCalcDataCacheIters;

  SList retryPullReqs;  // SList<SSTriggerPullRequest*>

} SSTriggerHistoryContext;

typedef enum ESTriggerEventType {
  STRIGGER_EVENT_WINDOW_NONE = 0,
  STRIGGER_EVENT_WINDOW_CLOSE = 1 << 0,
  STRIGGER_EVENT_WINDOW_OPEN = 1 << 1,
  STRIGGER_EVENT_IDLE = 1 << 2,
  STRIGGER_EVENT_RESUME = 1 << 3,
  STRIGGER_EVENT_ON_TIME = 1 << 15,
} ESTriggerEventType;

typedef struct {
  int32_t vgId;
  int64_t version;
} SStreamNestedReaderVersion;

typedef struct {
  SSTriggerCalcParam calcParam;
  int8_t             contextPolicy;
  SLeafInstanceId    leafIdentity;
  SArray            *pSnapshots;
  STimeWindow        calcDataRange;
  SArray            *pReaderVersions;  // SArray<SStreamNestedReaderVersion>
} SStreamNestedPendingCalcEvent;

int32_t stAllocNestedPendingCalcNode(const SStreamNestedPendingCalcEvent *pSrc, SListNode **ppNode);
void    stDestroyNestedPendingCalcNode(SListNode **ppNode);

typedef struct SSTriggerCalcSlot {
  SSTriggerCalcRequest req;  // keep in the first place
  uint64_t             generation;
  int64_t              vtableRetryAtMs;  // monotonic deadline; zero when no retry is pending
  int64_t              vtableRetryDeadlineMs;
  int32_t              vtableRetryDelayMs;
  bool                 createTableOnly;
  size_t               createStart;                // Index in the pending queue, stable across retry appends.
  bool                 countWindowDefUnsupported;  // old Runner rejected the optional definition frame
  TD_DLIST_NODE(SSTriggerCalcSlot);
} SSTriggerCalcSlot;

typedef struct SSTriggerCalcNode {
  SArray *pSlots;  // SArray<SSTriggerCalcSlot>
  TD_DLIST(SSTriggerCalcSlot) idleSlots;
} SSTriggerCalcNode;

typedef struct SStreamEventTreeNode {
  char        *path;
  int32_t      parent;
  int32_t      firstChild;
  int32_t      childCount;
  int32_t      firstLeaf;
  int32_t      leafCount;
  bool         isLeaf;
  SNode       *pCond;  // borrowed from the AST used to build this tree
  STrueForInfo trueFor;
  bool         usesStartTrueFor;  // single leaf inherits the START WITH limit instead of the global limit
} SStreamEventTreeNode;

typedef struct SStreamEventTree {
  SArray *nodes;   // SArray<SStreamEventTreeNode>, index 0 is envelope
  SArray *leaves;  // SArray<int32_t>, pre-order leaf node indexes
  int32_t maxDepth;
} SStreamEventTree;

typedef struct SSTriggerGroupRunning {
  int32_t runningRequests;
  int32_t pendingOpenRepairs;  // pause MAX_DELAY until repaired snapshots and output are committed
  int32_t pendingStatePreviews;
  bool    runnerInitialized[];
} SSTriggerGroupRunning;

typedef struct SSTriggerRecalcRequest {
  int64_t     gid;
  STimeWindow scanRange;
  STimeWindow calcRange;
  SSHashObj  *pTsdbVersions;
  bool                         hasTimeAlignChange;
  STimeWindow                  timeAlignChange;
  uint64_t                     timeAlignSourceUid;
  SArray     *pContributors;  // SArray<SStreamRecalcContributor>
  bool        isHistory;
  SRecalcImpactDomain        impactDomain;
  struct SAlignedFutureRepair *alignedFuture;
  uint64_t                     alignedRepairId;
  TSKEY                        alignedInputFloor;
  bool                       frozen;
  bool                       noMerge;
  bool                         startupCloses;
  int32_t                      startupVgId;
  STimeWindow                  startupStarts;
  STimeWindow                  startupPrev;
  SArray                      *pStartupLimits;
  bool                       notifyHistory;
  bool                       openWindowRepair;
  bool                       stateWindowPreview;
  int32_t                    statePreviewVgId;
  bool                       stateWindowCloseRepair;
  uint64_t                   stateWindowId;
  uint64_t                   stateInputRevision;
  SSTriggerCalcParam         *pStateWindowSnapshot;
  int8_t                      *pFirstCloseDelivered;  // borrowed from the task until history output drains
  bool                         alignedCheckpointWork;
  bool                       waitForOutput;
  struct SStreamTriggerTask *pOpenRepairOwner;
  struct SStreamTriggerTask   *timeAlignRepairOwner;
  SArray                    *pRepairWaits;  // slot generations captured after original output dispatch
  bool                       retryScheduled;
  uint64_t                   batchProgressStepId;
  int32_t                    batchRunnerError;
  SStreamRecalcAttemptState *pPreparedAttempt;
  SStreamRecalcAttemptRef    attempt;
  int64_t                    pendingSeq;
  bool                       pendingIndexed;
  SRBTreeNode                pendingIndexNode;
  TD_DLIST_NODE(SSTriggerRecalcRequest);
} SSTriggerRecalcRequest;

typedef TD_DLIST(SSTriggerRecalcRequest) SSTriggerRecalcReqList;

typedef struct SSTriggerGroupPendingRecalc {
  int64_t                 progressTs;
  SSTriggerRecalcReqList  pendingRequests;
  SSTriggerRecalcRequest *tailEkeyHead;  // first request in the trailing equal-ekey segment
  int64_t                 nextPendingSeq;
  SRBTree                 pendingIndex;  // ordered by calcRange.ekey, then descending insertion order
} SSTriggerGroupPendingRecalc;

typedef enum {
  STREAM_CHECKPOINT_SYNC_PENDING = 0,
  STREAM_CHECKPOINT_SYNC_READY = 1,
  STREAM_CHECKPOINT_SYNC_RETRY = 2,
  STREAM_CHECKPOINT_SYNC_CORRUPTED = 3,
} EStreamCheckpointSyncState;

typedef struct {
  SSHashObj *byRequest;
  SSHashObj *byOperation;
  int64_t    nextRetryAt;
} STriggerTimeAlignCloseQueue;

typedef struct SStreamTriggerTask {
  SStreamTask                       task;
  SStreamTaskStats                 *pStats;
  SRWLatch                          readerProgressLock;
  SRWLatch                          prevWindowUpdateLock;
  struct SAlignedChainUpdate       *pAlignedChainUpdate;  // history publishes under prevWindowUpdateLock
  SArray                           *pPrevWindowUpdates;  // history-to-realtime value updates
  SArray                           *pStateTrueForHandoffs;
  SArray                           *pReaderProgressSnapshots;
  STriggerTimeAlignCloseQueue       timeAlignCloses;
  STriggerTimeAlignCloseQueue       historyTimeAlignCloses;
  SSHashObj                        *timeAlignSeeds;
  SSHashObj                        *historyTimeAlignSeeds;
  int64_t                           lastTimeAlignId;
  int32_t                           startupCloseRequests;  // queued or still delivering their outputs
  int32_t                           timeAlignRepairs;
  SRWLatch                          debugGaugesLock;
  SStreamTriggerCommonDebugGauges   commonDebugGauges;
  SStreamTriggerRealtimeDebugGauges realtimeDebugGauges;
  SStreamTriggerHistoryDebugGauges  historyDebugGauges;
  int64_t                           realtimeDebugGaugesAtMonoUs;
  int64_t                           commonDebugGaugesAtMonoUs;
  bool                              commonDebugGaugesSampled;

  // trigger options
  EStreamTriggerType triggerType;
  timezone_t         timezone;        // task-owned; SInterval.timezone borrows this handle for time triggers
  int8_t             firstDayOfWeek;  // task-owned time context, including nested time windows
  union {
    SInterval interval;  // for sliding window
    int64_t   gap;       // for session window
    struct {             // for count window
      int64_t windowCount;
      int64_t windowSliding;
    };
    struct {  // for state window
      SArray      *pStateSlotIds;  // SArray<int16_t>
      int64_t      stateExtend;
      SNodeList   *pStateZeroths;
      STrueForInfo stateTrueForInfo;
      STrueForInfo stateStartTrueForInfo;
      STrueForInfo stateEndTrueForInfo;
      SNodeList   *pStateExprs;
    };
    struct {  // for event window
      SNode       *pStartCond;
      SNode       *pEndCond;
      SNodeList        *pStartCondCols;
      SNodeList        *pEndCondCols;
      STrueForInfo      eventTrueForInfo;
      SStreamEventTree *pEventTree;
      STrueForInfo      startTrueForInfo;  // start condition consecutive-streak limit
      STrueForInfo      endTrueForInfo;    // end condition consecutive-streak limit
    };
  };
  int32_t trigTsIndex;
  int32_t calcTsIndex;
  int32_t trigPkIndex;
  int32_t calcPkIndex;
  int64_t maxDelayNs;
  col_id_t maxDelayTagColId;
  bool    useDurationTagRuntime;  // true only when max_delay/true_for use tag columns
  SNodeList *pPartitionCols;
  int64_t fillHistoryStartTime;
  int64_t watermark;
  int64_t expiredTime;
  int64_t idleTimeoutMs;  // idle timeout in milliseconds (0 = disabled)
  bool    ignoreDisorder;
  bool               countStepForcesOrderedInput;
  bool    fillHistory;
  bool    fillHistoryFirst;
  bool    lowLatencyCalc;
  bool    hasPartitionBy;
  bool    isRollup;
  bool    isVirtualTable;
  bool    useVirtualTime;
  bool    isSuperTable;
  bool    stbPartByTbname;
  bool               partitionByTbname;  // Actual partition expression, including direct child sources.
  SArray             *pTriggerSourceColIds;  // SArray<col_id_t>, empty preserves legacy source selection.
  bool    ignoreNoDataTrigger;
  bool    hasTriggerFilter;
  int8_t  precision;
  int64_t historyStep;
  bool    multiGroupBatch;
  int64_t placeHolderBitmap;
  SNode  *triggerFilter;
  SStreamWindowPlan *pWindowPlan;
  SStreamTimeAlignSpec     *pTimeAlign;
  struct SSTimeAlignConfig *pTimeAlignConfig;
  SArray            *pNestedInputProjections;
  bool               flushOnOuterClose;
  // trigger options: old version, to be removed
  int32_t    histTrigTsIndex;
  int32_t    histCalcTsIndex;
  int32_t    histTrigPkIndex;
  int32_t    histCalcPkIndex;
  int64_t    histStateSlotId;
  SArray     *pHistStateSlotIds;  // SArray<int16_t>
  SNode            *histTriggerFilter;
  SNode            *histStateExpr;
  SNodeList        *histStateExprs;
  SStreamEventTree *pHistEventTree;
  SNode            *histStartCond;
  SNode            *histEndCond;
  SNodeList        *histStartCondCols;
  SNodeList *histEndCondCols;
  // notify options
  ESTriggerEventType calcEventType;
  ESTriggerEventType notifyEventType;
  SArray            *pNotifyAddrUrls;
  int32_t            addOptions;
  bool               notifyHistory;
  int8_t             nodelayCreateSubtable;  // 1 = sub-tables created at stream create; 0 = create on the fly

  // task info
  int32_t leaderSnodeId;
  int32_t reloadCheckpointVersion;
  SRWLatch readerListLock;
  SArray *readerList;  // SArray<SStreamTaskAddr>
  SArray *runnerList;  // SArray<SStreamRunnerTarget>
  SArray *pCalcReadVgIds;

  // virtual table info: old version, to be removed
  SSDataBlock *pVirDataBlock;
  int32_t      nVirDataCols;   // number of non-pseudo data columns in pVirDataBlock
  SArray      *pVirTrigSlots;  // SArray<int32_t>
  SArray      *pVirCalcSlots;  // SArray<int32_t>
  // virtual table info: new version
  uint64_t     walLayoutGeneration;
  bool         flatVirtualScan;
  SSDataBlock *pVirtTrigBlock;    // trigger data schema for virtual table
  SSDataBlock *pVirtCalcBlock;    // calc data schema for virtual table
  SArray      *pTrigIsPseudoCol;  // SArray<bool>, whether the column in trig data is pseudo column, could be NULL
  SArray      *pCalcIsPseudoCol;  // SArray<bool>, whether the column in calc data is pseudo column, could be NULL
  col_id_t     trigTsSlotId;
  col_id_t     calcTsSlotId;
  bool         virScanTsOnly;  // whether the trigger and calc data only contains timestamp column
  bool         calcScanTsOnly;  // whether the calc data only contains timestamp column (pure COUNT(*))
  SSDataBlock *pNestedCalcCacheBlock;
  SArray      *pNestedCalcCacheProjection;  // SArray<SStreamDataCacheColumnProjection>
  SRWLatch     virTableInfoLock;
  SSHashObj   *pVirtTableInfos;  // SSHashObj<vtbUid, SSTriggerVirtTableInfo>
  SSHashObj   *pInternalGroupIndex;  // Derived gid-to-internal-reader summary; invalidated with virtual metadata.
  SSHashObj   *pVirtTableGidIndex;   // Derived gid-to-vtable pointers; invalidated with virtual metadata.
  SSHashObj   *pOrigTableInfos;  // SSHashObj<otbUid, SSTriggerOrigTableInfo>
  // virtual table info response
  bool       virTableInfoReady;
  SArray    *pVirTableInfoRsp;  // SArray<VTableInfo>
  SSHashObj *pOrigTableCols;    // SSHashObj<dbname, SSHashObj<tbname, SSTriggerOrigColumnInfo>*>
  SArray    *pExtOrigTableRefs; // SArray<SSTriggerExtOrigTableRef>

  // boundary between realtime and history
  SSHashObj           *pHistoryCutoffTime;
  SSHashObj           *pHistoryTimeWindows;  // filtered time windows and predecessor cursors
  SStreamProgressRange historyOriginalRange;
  bool                 historyOriginalRangeValid;

  // calc request pool
  SRWLatch   calcPoolLock;
  SRWLatch   calcDataCacheIterLock;
  SArray    *pCalcNodes;       // SArray<SSTriggerCalcNode>
  SSHashObj *pGroupRunning;    // SSHashObj<(sessionId, gid), SSTriggerGroupRunning>
  SSHashObj *pSessionRunning;  // SSHashObj<sessionId, cnt>

  SRWLatch   recalcRequestLock;
  bool                   activeAlignedCheckpointWork;
  SSHashObj             *pFirstCloseRepairs;  // gid -> first ordinary FILL_HISTORY close, across reader changes
  int8_t                *pActiveFirstCloseDelivered;
  uint64_t               activeAlignedRepairId;
  int32_t                alignedCheckpointHold;
  bool       recalcInProgress;     // Protected by recalcRequestLock through history completion.
  SList     *pRecalcRequests;       // SList<SSTriggerRecalcRequest>
  SSHashObj *pRecalcRequestMap;     // SSHashObj<gid, SSTriggerRecalcRequestList>
  SSHashObj *pGroupPendingRecalcs;  // SSHashObj<gid, SSTriggerGroupPendingRecalc>

  SRWLatch userRecalcRequestLock;
  SArray  *pUserRecalcRequests;        // SArray<SStreamRecalcReq>
  SArray  *pUserRecalcConversionGids;  // SArray<int64_t>, frozen groups for the head raw request
  int32_t  userRecalcConversionIndex;
  SStreamRecalcTracker *pRecalcTracker;

  // runtime status
  volatile int8_t           checkpointSyncState;
  volatile int64_t          checkpointSyncRequestId;  // in-flight startup request ID; 0 when idle
  volatile int8_t           historyFinished;
  int32_t                  restartReplaySeconds;  // runtime-only snapshot fixed for one task activation
  bool                     restartReplaySecondsValid;
  bool                     fastRestartReplay;  // runtime-only: recovery allows a bounded WAL lookup
  int64_t                  fastRestartReplayCutoffUs;  // runtime-only WAL ingest cutoff for fast replay
  bool                     fastRestartRangeShortened;   // runtime-only: a reader actually skipped WAL prefix
  bool                     stateTrueForHistoryReplay;
  bool                     stateTrueForHistoryCheckpoint;
  volatile int8_t           realtimeStarted;
  SRWLatch                  reloadAdmission;
  bool                      reloadDetached;
  int8_t                    reloadStandby;  // Recovery only. No output or checkpoint publication before commit.
  int8_t                    reloadCheckpointRead;
  int32_t                   reloadRecoveryWait;
  int64_t                   reloadFreezeUntilNs;
  int64_t                   reloadHandoffOperation;
  int64_t                   reloadObservedOperation;
  int64_t                   reloadObservedUntilNs;
  int32_t                   parsedReloadVersion;
  int32_t                   restoredReloadVersion;
  int32_t                   reloadCheckpointError;
  int32_t                   reloadReaderError;
  volatile int32_t          checkpointVersion;
  volatile int64_t          mgmtReqId;
  volatile int64_t          waitingMgmtReqId;
  volatile int64_t          latestVersionTime;
  bool                      historyCalcStarted;
  bool                      pendingPeriodicCheckpoint;
  int64_t                   checkpointSyncRetryMonoUs;
  int64_t                   walCheckpointWakeId;  // Also checked by the timer before retrying delivery.
  int64_t                   historyPullRetryWakeId;
  int64_t                   historyWakeId;
  int64_t                   recalcWakeIds[STREAM_TRIGGER_RECALC_SESSIONS];
  int64_t                   historyAlignFallbackWakeId;
  char                     *streamName;
  uint64_t                  nestedRecoveryGeneration;
  int32_t                   nestedRecoveryError;
  SSTriggerNestedRecovery  *pNestedRecovery;
  SSTriggerNestedRecovery  *pRetiredNestedRecoveries;
  SSTriggerRealtimeBundle  *pRealtimeBundle;
  SSTriggerRealtimeContext *pRealtimeContext;
  SSTriggerHistoryContext  *pHistoryContext;
  SSTriggerHistoryContext  *pRecalcContexts[STREAM_TRIGGER_RECALC_SESSIONS];
  SSHashObj                *resultDispatches;  // live token pair -> calc slot and generation, under calcPoolLock
} SStreamTriggerTask;

typedef struct SSTimeAlignSeed SSTimeAlignSeed;
int32_t stTriggerTimeAlignNext(SStreamTriggerTask *task, struct STriggerTimeAlignGroup **owner, int64_t sessionId,
                               int64_t gid, const SSTriggerVirtTableInfo *table, SSTriggerNewVtableMerger *newer,
                               SSTriggerVtableMerger *older, SSDataBlock **out, int32_t *start, int32_t *end,
                               bool *waiting);
void    stTriggerTimeAlignDestroyGroup(struct STriggerTimeAlignGroup *group);
int32_t stTriggerTaskAcquireTimeAlignSeed(SStreamTriggerTask *task, int64_t sessionId, int64_t gid,
                                          const SSTriggerVirtTableInfo *table, int64_t firstTs,
                                          const SSTimeAlignSeed **seed, uint64_t *generation, bool *waiting);
void    stTriggerTaskReleaseTimeAlignSeed(SStreamTriggerTask *task, int64_t sessionId, int64_t gid, uint64_t virtualUid,
                                          uint64_t generation);
int32_t stTriggerTaskDiscardTimeAlignSeed(SStreamTriggerTask *task, int64_t session, int64_t gid, uint64_t uid);
uint64_t stTriggerTaskTimeAlignGeneration(SStreamTriggerTask *task, int64_t sessionId, int64_t gid,
                                          uint64_t virtualUid);

// interfaces called by stream trigger thread
int32_t stTriggerTaskAcquireRequest(SStreamTriggerTask *pTask, int64_t sessionId, int64_t gid,
                                    SSTriggerCalcRequest **ppRequest);
int32_t stTriggerTaskReleaseRequest(SStreamTriggerTask *pTask, SSTriggerCalcRequest **ppRequest, bool completed);
int32_t stTriggerTaskGetRunningReq(SStreamTriggerTask *pTask, int64_t sessionId, int64_t *pNumRunningReq);
int32_t stTriggerTaskCheckCreate(SStreamTriggerTask *pTask, SSTriggerCalcRequest *pRequest, int64_t sessionId,
                                 int64_t gid);

int32_t stTriggerTaskAddRecalcRequest(SStreamTriggerTask *pTask, SSTriggerRealtimeGroup *pGroup,
                                      STimeWindow *pCalcRange, bool isHistory, bool isUserRecalc, bool isDetermined,
                                      int64_t recalcId);
int32_t stTriggerTaskTryAddNextWindowRecalc(SStreamTriggerTask *pTask, SSTriggerRealtimeGroup *pGroup,
                                            const STimeWindow *pRecalcRange);
int32_t stTriggerTaskReadyRecalcRequest(SStreamTriggerTask *pTask, SSTriggerRealtimeGroup *pGroup);
int32_t stTriggerTaskFetchRecalcRequest(SStreamTriggerTask *pTask, SSTriggerRecalcRequest **ppReq);
void    stTriggerTaskDestroyRecalcRequest(SSTriggerRecalcRequest **ppReq);

// interfaces called by stream mgmt thread
int32_t stTriggerTaskDeploy(SStreamTriggerTask *pTask, SStreamTriggerDeployMsg *pMsg);
int32_t stTriggerTaskUndeploy(SStreamTriggerTask **ppTask, bool force);
int32_t stTriggerTaskExecute(SStreamTriggerTask *pTask, const SStreamMsg *pMsg);
int32_t stTriggerTaskQueueReaderInfo(SStreamTriggerTask *pTask, const SStreamMgmtRsp *pRsp);
int32_t stTriggerTaskCopyReaderProgress(SStreamTriggerTask *pTask, SArray **ppSnapshots);
int32_t stTriggerTaskRefreshRealtimeLag(SStreamTriggerTask *pTask, int64_t nowMs);
int32_t stTriggerTaskGetMetrics(SStreamTriggerTask *pTask, SStreamTaskMetricsSnapshot *pSnapshot);
/** A NULL snapshot drains terminal recalculation events only. */
int32_t stTriggerTaskLogStats(SStreamTriggerTask *pTask, const SStreamTaskPeriodSnapshot *pSnapshot);
void    stTriggerTaskRefreshCommonDebugGauges(SStreamTriggerTask *pTask);
void    stTriggerTaskPublishRealtimeDebugGauges(SStreamTriggerTask *pTask, SSTriggerRealtimeContext *pContext);
void    stTriggerTaskUpdateRealtimeDebugGauges(SStreamTriggerTask *pTask, SSTriggerRealtimeContext *pContext);
void    stTriggerTaskPublishHistoryDebugGauges(SStreamTriggerTask *pTask, SSTriggerHistoryContext *pContext);
void    stTriggerTaskUpdateHistoryDebugGauges(SStreamTriggerTask *pTask, SSTriggerHistoryContext *pContext);
void    stTriggerTaskClearRealtimeDebugGauges(SStreamTriggerTask *pTask);
void    stTriggerTaskClearHistoryDebugGauges(SStreamTriggerTask *pTask);

uint64_t           streamTaskMetricMask(const SStreamTask *pTask);
SStreamTaskStats **streamTaskGetStatsSlot(SStreamTask *pTask);
SStreamTaskStats  *streamTaskGetStats(SStreamTask *pTask);
int32_t            streamTaskStatsInit(SStreamTask *pTask, SStreamTaskStats **ppStats);
int64_t            streamTaskGetMonotonicUs(void);

// helper function in trigger task
// check whether the state data equals to the zeroth state
int32_t     stIsStateEqualZeroth(void *pStateData, void *pZeroth, bool *pIsEqual);
SSTriggerReaderDataKey stTriggerTaskInternalReaderDataKey(int64_t suid, int64_t uid, int32_t vgId);
STimeWindow stTriggerTaskGetTimeWindow(SStreamTriggerTask *pTask, int64_t ts);
void        stTriggerTaskPrevTimeWindow(SStreamTriggerTask *pTask, STimeWindow *pWindow);
void        stTriggerTaskNextTimeWindow(SStreamTriggerTask *pTask, STimeWindow *pWindow);
int32_t     stTriggerTaskDoGenCheckpoint(SStreamTriggerTask *pTask, uint8_t *buf, int64_t *pLen, int32_t version);
int32_t     stTriggerTaskParseCheckpoint(SStreamTriggerTask *pTask, uint8_t *buf, int64_t len);
int32_t     streamSyncStartupCheckpoint(SStreamTriggerTask *pTask, SEpSet *epSet);
#ifdef BUILD_TEST
bool stTriggerTestReloadRecoveryComplete(SStreamTriggerTask *task);
bool stTriggerTestHandoffCheckpointDeferred(SStreamTriggerTask *task);
int32_t stTriggerTestFreezeReload(SStreamTriggerTask *task, const SStreamReloadProbe *probe, int32_t *wait);
int32_t stTriggerTestGenLegacyStateCheckpoint(SStreamTriggerTask *pTask, uint8_t *buf, int64_t *pLen, int32_t version);
#endif
int32_t     stTriggerTaskValidateExtHistory(const SStreamTriggerTask *pTask);
int32_t     stTriggerTaskMergeExtRegistryPatch(SSTriggerRealtimeContext *pContext);
int32_t     stTriggerTaskPrepareExtRegistryPatch(SSTriggerRealtimeContext *pContext);
SStreamProgressRange stTriggerTaskProgressRangeFromClosed(STimeWindow range);
/* Frozen per-binding recovery boundary (in task precision) used to clamp replayed EXT trigger metas
 * after a checkpoint restore, so rows a group already committed cannot re-enter its window state.
 * Returns INT64_MIN when no checkpoint-restored boundary applies. */
int64_t     stRealtimeContextExtTriggerRecoveryCutoff(const SSTriggerRealtimeContext *pContext,
                                                      const SSTriggerExtOrigTableRef *pRef,
                                                      const SSTriggerExtOrigTableBinding *pBinding,
                                                      const SSTriggerExtProgress *pProgress);
/* O(1) lookup of pRef's bindings belonging to gid via the lazily built per-ref gid index.
 * Returns TSDB_CODE_SUCCESS with *ppBindings == NULL when the ref has no binding for gid; the
 * returned array must not be modified by the caller. Index build failures are returned as an
 * error code and must be propagated instead of being treated as "no bindings". */
int32_t     stTriggerTaskGetExtRefBindingsForGid(SSTriggerExtOrigTableRef *pRef, int64_t gid, SArray **ppBindings);

#if defined(BUILD_TEST)
void stTriggerTestSetClock(const int64_t *wallNs, const int64_t *monoNs);
void stTriggerTestShrinkWalVersions(SSTriggerRealtimeContext *ctx,
                                    int64_t nowMonoUs);
void stTriggerTestSetShadowCalloc(void *(*allocate)(int64_t, int64_t));
void stTriggerTestPeriodPendingStats(SSTriggerRealtimeContext *pContext, int32_t *pCycles, int64_t *pGroups);
int32_t stTriggerTestPeriodSeedGroups(SSTriggerRealtimeContext *pContext);
bool stTriggerTestRecoveredPrevWindow(const SStreamTriggerTask *pTask, int64_t gid, bool *pHasClosedWindow,
                                      STimeWindow *pPrevWindow);
bool stTriggerTestPeriodDispatchSettled(const SStreamTriggerTask *pTask, const SSTriggerRealtimeContext *pContext);
int32_t stTriggerTestRestoreGroupPredecessor(SSTriggerRealtimeContext *pContext, int64_t gid);
STimeWindow stTriggerTestClampRestoreWindow(SStreamTriggerTask *pTask, STimeWindow window, int64_t now,
                                            bool *pCatchup);
bool stTriggerTestPeriodCheckpointWindow(SStreamTriggerTask *pTask, STimeWindow *pWin);
void stTriggerTestTrimRealtimeContextBuffers(SSTriggerRealtimeContext *pContext);
void stTriggerTestClearRealtimeContextBuffers(SSTriggerRealtimeContext *pContext);
const SArray *stTriggerTestStateOrigins(const SSTriggerStateTrueForRuntime *pRuntime);
size_t stTriggerTestStatePendingBytes(const SSTriggerStateTrueForRuntime *pRuntime);
size_t stTriggerTestStateSettledCount(const SSTriggerStateTrueForRuntime *pRuntime);
void stTriggerTestStateSetPendingLimit(SSTriggerStateTrueForRuntime *pRuntime, size_t limit);
uint64_t stTriggerTestStateOriginSpillCount(const SSTriggerStateTrueForRuntime *pRuntime);
int32_t stTriggerTestStateOriginSlice(const SSDataBlock *pBlock, int32_t startIdx, int32_t endIdx,
                                      uint64_t firstRowPos, const SArray *pSources, SArray *pRowPositions,
                                      SArray *pVersions);
int32_t stTriggerTestStateOriginSliceWithLimit(const SSDataBlock *pBlock, int32_t startIdx, int32_t endIdx,
                                               uint64_t firstRowPos, const SArray *pSources, size_t maxOrigins,
                                               SArray *pRowPositions, SArray *pVersions);
int32_t stTriggerTestStateOriginSpillFailureRetry(const SSDataBlock *pBlock, const char *failedTempDir);
/* Test seams for streamTriggerTaskTest. They expose the virtual-table patch state machine and the WAL
 * table-change gate so the retry/escalation and replay-dedup rules can be verified without a live
 * vnode. They are compiled only when BUILD_TEST is set, so the production library exports none of
 * them. */
int32_t stTriggerTestPrepareVtablePatch(SSTriggerRealtimeContext *pContext);
int32_t stTriggerTestHandleVtablePatchPrepareFailure(SSTriggerRealtimeContext *pContext, int32_t code);
bool stTriggerTestExtRegistryBindingsEqual(const SSTriggerExtOrigTableRef *pLeft,
                                           const SSTriggerExtOrigTableRef *pRight);
int32_t stTriggerTestProcWalMeta(SSTriggerRealtimeContext *pContext, SSTriggerWalProgress *pProgress,
                                 int64_t nowNs);
int32_t stTriggerTestTryPublishDirtyBindings(SSTriggerRealtimeContext *ctx);
void stTriggerTestShrinkWalBlocks(SSTriggerRealtimeContext *ctx, int64_t nowMonoUs);
bool stTriggerTestShouldResetWalBlockBeforePull(const SSDataBlock *pBlock, int64_t *pAllocBytes);
int32_t stTriggerTestResetWalBlock(SSDataBlock **ppBlock, size_t *pDiscardedBytes);
bool stTriggerTestCanResumeFromSavedCursor(const SStreamTriggerTask *pTask);
#endif

#ifdef __cplusplus
}
#endif

#endif /* ifndef TDENGINE_TSTREAM_H */
