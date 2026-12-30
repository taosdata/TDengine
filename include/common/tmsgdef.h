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

// clang-format off

#if 0
#undef TD_MSG_INFO_
#undef TD_MSG_TYPE_INFO_
#undef TD_MSG_NUMBER_
#undef TD_MSG_DICT_
#undef TD_MSG_SEG_CODE_
#endif

#if defined(TD_MSG_INFO_)

  #undef TD_NEW_MSG_SEG
  #undef TD_DEF_MSG_TYPE
  #undef TD_CLOSE_MSG_SEG
  #define TD_NEW_MSG_SEG(TYPE) "null",
  #define TD_DEF_MSG_TYPE(TYPE, MSG, REQ, RSP) MSG, MSG "-rsp",
  #define TD_CLOSE_MSG_SEG(TYPE)

  char *tMsgInfo[] = {

#elif defined(TD_MSG_RANGE_CODE_)

  #undef TD_NEW_MSG_SEG
  #undef TD_DEF_MSG_TYPE
  #undef TD_CLOSE_MSG_SEG
  #define TD_NEW_MSG_SEG(TYPE)
  #define TD_DEF_MSG_TYPE(TYPE, MSG, REQ, RSP)
  #define TD_CLOSE_MSG_SEG(TYPE) TYPE##_MAX,
  int32_t tMsgRangeDict[] = {

#elif defined(TD_MSG_NUMBER_)

  #undef TD_NEW_MSG_SEG
  #undef TD_DEF_MSG_TYPE
  #undef TD_CLOSE_MSG_SEG
  #define TD_NEW_MSG_SEG(TYPE) TYPE##_NUM_MIN,
  #define TD_DEF_MSG_TYPE(TYPE, MSG, REQ, RSP) TYPE##_NUM, TYPE##_RSP_NUM,
  #define TD_CLOSE_MSG_SEG(TYPE)

  enum {

#elif defined(TD_MSG_DICT_)

  #undef TD_NEW_MSG_SEG
  #undef TD_DEF_MSG_TYPE
  #undef TD_CLOSE_MSG_SEG
  #define TD_NEW_MSG_SEG(TYPE) TYPE##_NUM_MIN,
  #define TD_DEF_MSG_TYPE(TYPE, MSG, REQ, RSP)
  #define TD_CLOSE_MSG_SEG(type)

  int32_t tMsgDict[] = {


#elif defined(TD_MSG_SEG_CODE_)

  #undef TD_NEW_MSG_SEG
  #undef TD_DEF_MSG_TYPE
  #undef TD_CLOSE_MSG_SEG
  #define TD_NEW_MSG_SEG(TYPE) TYPE##_SEG_CODE,
  #define TD_DEF_MSG_TYPE(TYPE, MSG, REQ, RSP)
  #define TD_CLOSE_MSG_SEG(TYPE)

  enum {
#elif defined(TD_MSG_TYPE_INFO_)

  typedef struct {
    const char *name;
    const char *rspName;
    int32_t type;
    int32_t rspType;
  } SMsgTypeInfo;

  #undef TD_NEW_MSG_SEG
  #undef TD_DEF_MSG_TYPE
  #undef TD_CLOSE_MSG_SEG
  #define TD_NEW_MSG_SEG(TYPE)
  #define TD_DEF_MSG_TYPE(TYPE, MSG, REQ, RSP) { #TYPE, #TYPE "_RSP", TYPE, TYPE##_RSP },
  #define TD_CLOSE_MSG_SEG(TYPE)

  SMsgTypeInfo tMsgTypeInfo[] = {
#else

  #undef TD_NEW_MSG_SEG
  #undef TD_DEF_MSG_TYPE
  #undef TD_CLOSE_MSG_SEG
  #define TD_NEW_MSG_SEG(TYPE) TYPE##_MIN = ((TYPE##_SEG_CODE) << 8),
  #define TD_DEF_MSG_TYPE(TYPE, MSG, REQ, RSP) TYPE, TYPE##_RSP,
  #define TD_CLOSE_MSG_SEG(TYPE) TYPE##_MAX,

  enum { // WARN: new msg should be appended to segment tail
#endif
  TD_NEW_MSG_SEG(TDMT_DND_MSG)    // 0<<8
  TD_DEF_MSG_TYPE(TDMT_DND_CREATE_MNODE, "dnode-create-mnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_DROP_MNODE, "dnode-drop-mnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CREATE_QNODE, "dnode-create-qnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_DROP_QNODE, "dnode-drop-qnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CREATE_SNODE, "dnode-create-snode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_DROP_SNODE, "dnode-drop-snode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CREATE_BACKUP_NODE, "dnode-create-backup-node", NULL, NULL) // no longer used
  TD_DEF_MSG_TYPE(TDMT_DND_DROP_BACKUP_NODE, "dnode-drop-backup-node", NULL, NULL)     // no longer used
  TD_DEF_MSG_TYPE(TDMT_DND_CREATE_VNODE, "create-vnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_DROP_VNODE, "drop-vnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_SERVER_STATUS, "server-status", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_NET_TEST, "net-test", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CONFIG_DNODE, "config-dnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_SYSTABLE_RETRIEVE, "dnode-retrieve", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_UNUSED_CODE, "dnd-unused", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_ALTER_MNODE_TYPE, "dnode-alter-mnode-type", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_ALTER_VNODE_TYPE, "dnode-alter-vnode-type", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CHECK_VNODE_LEARNER_CATCHUP, "dnode-check-vnode-learner-catchup", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CREATE_ENCRYPT_KEY, "create-encrypt-key", NULL, NULL)
  // mnode msg overload
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_ANODE, "create-anode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPDATE_ANODE, "update-anode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_ANODE, "drop-anode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RETRIEVE_ANAL_ALGO, "retrieve-anal-algo", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_FAILED_STREAM, "create-stream-failed", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CHECK_STREAM_TIMER, "check-stream-status", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_DB_INFO, "get-db-info", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_USER_IP_WHITELIST_DUAL, "get-user-ip-whitelist-dual", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RETRIEVE_IP_WHITELIST_DUAL, "retrieve-ip-whitelist-dual", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_ALTER_SNODE, "dnode-alter-snode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_BNODE, "create-bnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_BNODE, "drop-bnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CREATE_BNODE, "dnode-create-bnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_DROP_BNODE, "dnode-drop-bnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_STREAM_PROGRESS, "stream-get-progress", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SND_BATCH_META, "snode-batch-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_RETRIEVE_MOUNT_PATH, "retrieve-mount-path", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_MOUNT_VNODE, "mount-vnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_SSMIGRATE, "kill-ssmigrate", NULL, NULL) // placeholder for future use
  TD_DEF_MSG_TYPE(TDMT_MND_UPDATE_SSMIGRATE_PROGRESS_TIMER, "update-ssmigrate-progress-tmr", NULL, NULL)
  
  TD_DEF_MSG_TYPE(TDMT_MND_SCAN_DB, "scan-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_SCAN, "kill-scan", SKillScanReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SCAN_TIMER, "scan-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SET_VGROUP_KEEP_VERSION, "set-vgroup-keep-version", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TRIM_DB_WAL, "trim-db-wal", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_USER_DATETIME_WHITELIST, "get-user-datetime-whitelist", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RETRIEVE_DATETIME_WHITELIST, "retrieve-datetime-whitelist", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_TOKEN, "create-token", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_TOKEN, "alter-token", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_TOKEN, "drop-token", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KEY_SYNC, "key-sync", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_ENCRYPT_KEY, "alter-encrypt-key", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_TOTP_SECRET, "create-totp-secret", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_TOTP_SECRET, "drop-totp-secret", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_KEY_EXPIRATION, "alter-key-expiration", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_QUERY_COMPACT_PROGRESS, "dnode-query-compact-progress", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_STREAM_CREATE_SQL, "stream-get-create-sql", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_QUERY_SNAP_SEND_PROGRESS, "dnode-query-snap-send-progress", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_CLOSE_VNODE, "close-vnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_OPEN_VNODE, "open-vnode", NULL, NULL)
  // DND variant of alter encrypt key: after receiving TDMT_MND_ALTER_ENCRYPT_KEY from a client, mnode
  // broadcasts this DND message to all dnodes for local key updates, as with TDMT_DND_CREATE_ENCRYPT_KEY.
  // A distinct message type is required because every msgType has one defaultNtype in the transport routing
  // table; TDMT_MND_ALTER_ENCRYPT_KEY cannot serve both the client-to-mnode and mnode-to-dnode hops.
  TD_DEF_MSG_TYPE(TDMT_DND_ALTER_ENCRYPT_KEY, "dnode-alter-encrypt-key", NULL, NULL)
  // DND variant of alter key expiration: after receiving TDMT_MND_ALTER_KEY_EXPIRATION from a client,
  // mnode broadcasts this DND message to all dnodes for local updates, as with alter encrypt key.
  TD_DEF_MSG_TYPE(TDMT_DND_ALTER_KEY_EXPIRATION, "dnode-alter-key-expiration", NULL, NULL)
  // Cluster-level backup/restore messages (mnode msg overload segment).
  // client -> mnode: start a backup / kill a backup chain
  TD_DEF_MSG_TYPE(TDMT_MND_BACKUP, "backup", SBackupReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_BACKUP, "kill-backup", SKillBackupReq, NULL)
  // mnode internal timer for polling backup progress
  TD_DEF_MSG_TYPE(TDMT_MND_BACKUP_TIMER, "backup-tmr", NULL, NULL)
  // dnode backup agent -> mnode: pull mnode metadata (sdb.data + mnode.json + sync/)
  TD_DEF_MSG_TYPE(TDMT_MND_BACKUP_META, "backup-meta", SBackupMetaReq, SBackupMetaRsp)
  // mnode -> dnode: dispatch backup job to the target dnode agent
  TD_DEF_MSG_TYPE(TDMT_DND_BACKUP, "dnode-backup", SBackupDnodeReq, SBackupRsp)
  // mnode -> dnode: query backup progress from the agent
  TD_DEF_MSG_TYPE(TDMT_DND_BACKUP_PROGRESS, "dnode-backup-progress", SBackupProgressReq, SBackupProgressRsp)
  // mnode -> dnode: cancel an active backup agent task
  TD_DEF_MSG_TYPE(TDMT_DND_KILL_BACKUP, "dnode-kill-backup", SBackupProgressReq, NULL)
  // dnode backup agent -> SNode dnode: package requested stream checkpoints
  TD_DEF_MSG_TYPE(TDMT_DND_BACKUP_SNODE, "dnode-backup-snode", SBackupSnodeReq, SBackupSnodeRsp)
  // dnode -> authority dnode: startup encryption key sync, served by the dnode itself (no mnode leader needed)
  TD_DEF_MSG_TYPE(TDMT_DND_KEY_SYNC, "dnode-key-sync", SKeySyncReq, SKeySyncRsp)
  TD_CLOSE_MSG_SEG(TDMT_DND_MSG)

  TD_NEW_MSG_SEG(TDMT_MND_MSG)  // 1<<8
  TD_DEF_MSG_TYPE(TDMT_MND_CONNECT, "connect", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_ACCT, "create-acct", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_ACCT, "alter-acct", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_ACCT, "drop-acct", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_USER, "create-user", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_USER, "alter-user", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_USER, "drop-user", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_USER_AUTH, "get-user-auth", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_DNODE, "create-dnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CONFIG_DNODE, "config-dnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_DNODE, "drop-dnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_MNODE, "create-mnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_MNODE, "alter-mnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_MNODE, "drop-mnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_QNODE, "create-qnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_QNODE, "alter-qnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_QNODE, "drop-qnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_QNODE_LIST, "qnode-list", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DNODE_LIST, "dnode-list", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_SNODE, "create-snode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_SNODE, "alter-snode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_SNODE, "drop-snode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_BACKUP_NODE, "create-backup-node", NULL, NULL) // no longer used
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_BACKUP_NODE, "alter-backup-node", NULL, NULL)   // no longer used
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_BACKUP_NODE, "drop-backup-node", NULL, NULL)     // no longer used
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_DB, "create-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_DB, "drop-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_USE_DB, "use-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_DB, "alter-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SYNC_DB, "sync-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_COMPACT_DB, "compact-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TRIM_DB, "trim-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_DB_CFG, "get-db-cfg", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_VGROUP_LIST, "vgroup-list", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_FUNC, "create-func", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RETRIEVE_FUNC, "retrieve-func", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_FUNC, "drop-func", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_STB, "create-stb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_STB, "alter-stb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_STB, "drop-stb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TABLE_META, "table-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_SMA, "create-sma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_SMA, "drop-sma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_STREAM, "create-stream", SCMCreateStreamReq, SCMCreateStreamRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_STREAM, "alter-stream", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_STREAM, "drop-stream", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RECOVER_STREAM, "recover-stream", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_INDEX, "create-index", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_INDEX, "drop-index", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_INDEX, "get-index", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_TABLE_INDEX, "get-table-index", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_BATCH_META, "batch-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TABLE_CFG, "table-cfg", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_CREATE_TOPIC, "create-topic", SMCreateTopicReq, SMCreateTopicRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSED1, "unused", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_DROP_TOPIC, "drop-topic", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_SUBSCRIBE, "subscribe", SCMSubscribeReq, SCMSubscribeRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_ASK_EP, "ask-ep", SMqAskEpReq, SMqAskEpRsp)
//  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_CONSUMER_LOST, "consumer-lost", SMqConsumerLostMsg, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_CONSUMER_RECOVER, "consumer-recover", SMqConsumerRecoverMsg, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_HB, "consumer-hb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_DO_REBALANCE, "do-rebalance", SMqDoRebalanceMsg, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_DROP_CGROUP, "drop-cgroup", SMqDropCGroupReq, SMqDropCGroupRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_VG, "create-vg", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_TIMER, "tmq-tmr", SMTimerReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TELEM_TIMER, "telem-tmr", SMTimerReq, SMTimerReq)
  TD_DEF_MSG_TYPE(TDMT_MND_TRANS_TIMER, "trans-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TTL_TIMER, "ttl-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GRANT_HB_TIMER, "grant-hb-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_NODECHECK_TIMER, "node-check-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_TRANS, "kill-trans", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_QUERY, "kill-query", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_CONN, "kill-conn", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_HEARTBEAT, "heartbeat", SClientHbBatchReq, SClientHbBatchRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_STATUS, "status", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SHOW, "show", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SYSTABLE_RETRIEVE, "mnd-retrieve", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GRANT, "grant", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_AUTH, "auth", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_APPLY_MSG, "mnode-apply", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_BALANCE_VGROUP, "balance-vgroup", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_MERGE_VGROUP, "merge-vgroup", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_REDISTRIBUTE_VGROUP, "redistribute-vgroup", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SPLIT_VGROUP, "split-vgroup", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SHOW_VARIABLES, "show-variables", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SERVER_VERSION, "server-version", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPTIME_TIMER, "uptime-timer", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TMQ_LOST_CONSUMER_CLEAR, "lost-consumer-clear", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STREAM_HEARTBEAT, "stream-heartbeat", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RETRIEVE_IP_WHITELIST, "retrieve-ip-whitelist", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_USER_IP_WHITELIST, "get-user-ip-whitelist", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_NOTIFY, "notify", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_BALANCE_VGROUP_LEADER, "balance-vgroup-leader", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RESTORE_DNODE, "restore-dnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STOP_STREAM, "stop-stream", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_START_STREAM, "start-stream", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RECALC_STREAM, "recalculate-stream", NULL, NULL)
  // dnode backup agent -> mnode: resolve the current leader for one vgroup
  TD_DEF_MSG_TYPE(TDMT_MND_BACKUP_VGROUP_LEADER, "backup-vgroup-leader", SBackupVgroupLeaderReq,
                  SBackupVgroupLeaderRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSED5, "mnd-unused5", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSED6, "mnd-unused6", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TRIM_DB_TIMER, "trim-db-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GRANT_NOTIFY, "grant-notify", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_VIEW, "create-view", SCMCreateViewReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_VIEW, "drop-view", SCMDropViewReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_VIEW_META, "view-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STATIS, "statis", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_COMPACT, "kill-compact", SKillCompactReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_COMPACT_TIMER, "compact-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STREAM_REQ_CHKPT, "stream-req-checkpoint", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CONFIG_CLUSTER, "config-cluster", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_ENCRYPT_KEY, "create-encrypt-key", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SSMIGRATE_DB, "ssmigrate-db", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_SSMIGRATE_DB_TIMER, "ssmigrate-db-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSED2, "mnd-unused2", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_TSMA, "create-tsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_TSMA, "drop-tsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STB_DROP, "drop-stb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_TABLE_TSMA, "get-table-tsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_TSMA, "get-tsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_TB_WITH_TSMA, "drop-tb-with-tsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_VST_LEAVES, "get-vst-leaves", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSED8, "mnd-unused8", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSED9, "mnd-unused9", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSEDa, "mnd-unuseda", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UNUSEDb, "mnd-unusedb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPDATE_DNODE_INFO, "update-dnode-info", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_AUDIT, "audit", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CONFIG, "init-config", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CONFIG_SDB, "config-sdb", NULL, NULL)
  // do not add new message type here, since mnode msg overload. you can add new message type after dnode msg
  TD_CLOSE_MSG_SEG(TDMT_END_MND_MSG)

  TD_NEW_MSG_SEG(TDMT_VND_MSG)  // 2<<8
  TD_DEF_MSG_TYPE(TDMT_VND_SUBMIT, "submit", SSubmitReq, SSubmitRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_CREATE_TABLE, "create-table", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_TABLE, "alter-table", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_DROP_TABLE, "drop-table", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UPDATE_TAG_VAL, "update-tag-val", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TABLE_META, "vnode-table-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TABLES_META, "vnode-tables-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TABLE_CFG, "vnode-table-cfg", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_BATCH_META, "vnode-batch-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_CREATE_STB, "vnode-create-stb", SVCreateStbReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_STB, "vnode-alter-stb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_DROP_STB, "vnode-drop-stb", SVDropStbReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_CHECK_HAS_CTB, "vnode-check-has-ctb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_CHECK_STB_ALTER_NAME, "vnode-check-stb-alter-name", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED3, "vnode-unused3", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED4, "vnode-unused4", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED5, "vnode-unused5", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED6, "vnode-unused6", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED7, "vnode-unused7", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED8, "vnode-unused8", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED9, "vnode-unused9", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED10, "vnode-unused10", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED11, "vnode-unused11", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED12, "vnode-unused12", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED13, "vnode-unused13", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED14, "vnode-unused14", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED15, "vnode-unused15", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED16, "vnode-unused16", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED17, "vnode-unused17", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_UNUSED18, "vnode-unused18", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_CREATE_RSMA, "vnode-create-rsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_DROP_RSMA, "vnode-drop-rsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_RSMA, "vnode-alter-rsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_DELETE, "delete-data", SVDeleteReq, SVDeleteRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_BATCH_DEL, "batch-delete", SBatchDeleteReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_CONFIG, "alter-config", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_REPLICA, "alter-replica", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_CONFIRM, "alter-confirm", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_HASHRANGE, "alter-hashrange", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_COMPACT, "vnode-compact", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_DROP_TTL_TABLE, "vnode-drop-ttl-stb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TRIM, "vnode-trim", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_COMMIT, "vnode-commit", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_CREATE_INDEX, "vnode-create-index", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_DROP_INDEX, "vnode-drop-index", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_DISABLE_WRITE, "vnode-disable-write", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_QUERY_COMPACT_PROGRESS, "vnode-query-compact-progress", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_KILL_COMPACT, "kill-compact", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_LIST_SSMIGRATE_FILESETS, "vnode-list-ssmigrate-filesets", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ARB_HEARTBEAT, "vnode-arb-hb", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ARB_CHECK_SYNC, "vnode-arb-check-sync", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_FETCH_TTL_EXPIRED_TBS, "vnode-fetch-ttl-expired-tbs", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TABLE_NAME, "vnode-table-name", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_VSUBTABLES_META, "vnode-virtual_stables-meta", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_VSTB_REF_DBS, "vnode-virtual-stables-ref-dbs", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_QUERY_SSMIGRATE_PROGRESS, "vnode-query-ssmigrate-progress", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_SSMIGRATE_FILESET, "vnode-ssmigrate-fileset", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_FOLLOWER_SSMIGRATE, "vnode-follower-ssmigrate", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_KILL_SSMIGRATE, "vnode-kill-ssmigrate", NULL, NULL) // placeholder for future use
  TD_DEF_MSG_TYPE(TDMT_VND_SNODE_DROP_TABLE, "snode-drop-table", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_QUERY_SCAN_PROGRESS, "vnode-query-scan-progress", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_KILL_SCAN, "kill-scan", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_SCAN, "vnode-scan", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_ALTER_ELECTBASELINE, "alter-elect-baseline", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_KILL_TRIM, "kill-trim", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_QUERY_TRIM_PROGRESS, "vnode-query-trim-progress", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_SET_KEEP_VERSION, "vnode-set-keep-version", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TRIM_WAL, "vnode-trim-wal", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_AUDIT_RECORD, "vnode-audit-record", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_VTABLE_REF_RESOLVE, "vnode-vtable-ref-resolve", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TXN_COMMIT, "vnode-txn-commit", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TXN_ROLLBACK, "vnode-txn-rollback", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_VTB_TAG_COND, "vnode-vtable-tag-cond", NULL, NULL)
  // dnode backup agent -> vnode leader: manage a vnode snapshot for backup
  TD_DEF_MSG_TYPE(TDMT_VND_BACKUP_SNAP, "vnode-backup-snap", SBackupVnodeSnapReq, SBackupVnodeSnapRsp)
  // vnode leader write queue: establish a committed boundary
  TD_DEF_MSG_TYPE(TDMT_VND_SYNC_COMMIT, "vnode-sync-commit", SVnodeSyncCommitReq, NULL)
  // stream-notification object persistence (strict create/drop of result child table)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_NOTIFY_OBJECT, "vnode-stream-notify-object", SStreamNotifyObjectReq, SStreamNotifyObjectRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_REBUILD_LAST_CACHE, "vnode-rebuild-last-cache", SVLastCacheBuildReq, SVLastCacheBuildRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_KILL_LAST_CACHE, "vnode-kill-last-cache", SVLastCacheKillReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_QUERY_LAST_CACHE_PROGRESS, "vnode-query-last-cache-progress", SVQueryLastCacheProgressReq, SVQueryLastCacheProgressRsp)
  TD_CLOSE_MSG_SEG(TDMT_VND_MSG)

  TD_NEW_MSG_SEG(TDMT_SCH_MSG)  // 3<<8
  TD_DEF_MSG_TYPE(TDMT_SCH_QUERY, "query", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_MERGE_QUERY, "merge-query", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_QUERY_CONTINUE, "query-continue", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_QUERY_HEARTBEAT, "query-heartbeat", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_FETCH, "fetch", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_MERGE_FETCH, "merge-fetch", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_CANCEL_TASK, "cancel-task", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_DROP_TASK, "drop-task", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_EXPLAIN, "explain", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_LINK_BROKEN, "link-broken", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_TASK_NOTIFY, "task-notify", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_TASK_RELEASE, "task-release", NULL, NULL)
  // New SCH messages must be appended at the segment tail to keep existing message numbers stable.
  TD_DEF_MSG_TYPE(TDMT_SCH_CQ_QUERY_CAPABILITY, "cq-query-capability", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_CQ_QUERY, "cq-query", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SCH_CQ_FETCH, "cq-fetch", NULL, NULL)
  TD_CLOSE_MSG_SEG(TDMT_SCH_MSG)


  TD_NEW_MSG_SEG(TDMT_STREAM_MSG)   //4 << 8
  TD_DEF_MSG_TYPE(TDMT_STREAM_FETCH, "stream-fetch", NULL, NULL)  //1025 1026
  TD_DEF_MSG_TYPE(TDMT_STREAM_FETCH_FROM_CACHE, "stream-fetch-cache", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_RUN, "stream-task-run", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_DISPATCH, "stream-task-dispatch", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_UPDATE_CHKPT, "stream-update-chkptinfo", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_RETRIEVE, "stream-retrieve", NULL, NULL)  //1035 1036
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_CHECKPOINT_READY, "stream-checkpoint-ready", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_REPORT_CHECKPOINT, "stream-report-checkpoint", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_RESTORE_CHECKPOINT, "stream-restore-checkpoint", NULL, NULL)  //unused
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_PAUSE, "stream-task-pause", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_RESUME, "stream-task-resume", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_STOP, "stream-task-stop", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_UNUSED, "stream-unused", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_UNUSED1, "stream-unused1", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_UNUSED2, "stream-unused2", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_RETRIEVE_TRIGGER, "stream-retri-trigger", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_CONSEN_CHKPT, "stream-consen-chkpt", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_CHKPT_EXEC, "stream-exec-chkpt", NULL, NULL)  //1059 1060
  TD_DEF_MSG_TYPE(TDMT_STREAM_TASK_START, "stream-task-start", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TRIGGER_CTRL, "stream-trigger-ctl", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TRIGGER_PULL, "stream-trigger-pull", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TRIGGER_CALC, "stream_trigger-calc", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_FETCH_FROM_RUNNER, "stream-fetch-runner", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_SYNC_CHECKPOINT, "stream-sync-checkpoint", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_DELETE_CHECKPOINT, "stream-delete-checkpoint", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TRIGGER_DROP, "stream-trigger-drop", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_TRIGGER_PULL_EXT, "stream-trigger-pull-ext", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_FETCH_EXT, "stream-fetch-ext", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_VALIDATE_RESULT, "stream-validate-result", NULL, NULL)
  
  TD_DEF_MSG_TYPE(TDMT_STREAM_RELOAD_PROBE, "stream-reload-probe", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_STREAM_RELOAD_CHECKPOINT, "stream-reload-checkpoint", NULL, NULL)
  TD_CLOSE_MSG_SEG(TDMT_STREAM_MSG)

  // Reserved EXCLUSIVELY for messages that must be defined
  // identically  -  at the same in-segment offset  -  across legacy (3.3.6) and newer (3.4+)
  // versions, so message numbers stay aligned and wire-compatible during rolling upgrades.
  //
  // CRITICAL: Do NOT add new-only feature messages here; append those to the tail of a new segment
  // that legacy versions do not recognize.
  TD_NEW_MSG_SEG(TDMT_COMPAT_MSG)  //5 << 8
  TD_DEF_MSG_TYPE(TDMT_MND_ENSURE_DEFAULT, "ensure-default", NULL, NULL)
  TD_CLOSE_MSG_SEG(TDMT_COMPAT_MSG)

  TD_NEW_MSG_SEG(TDMT_SYNC_MSG) //6 << 8
  TD_DEF_MSG_TYPE(TDMT_SYNC_TIMEOUT, "sync-timer", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_TIMEOUT_ELECTION, "sync-elect", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_PING_REPLY, "sync-ping-reply", NULL, NULL) // no longer used
  TD_DEF_MSG_TYPE(TDMT_SYNC_CLIENT_REQUEST, "sync-client-request", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_CLIENT_REQUEST_BATCH, "sync-client-request-batch", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_CLIENT_REQUEST_REPLY, "sync-client-request-reply", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_REQUEST_VOTE, "sync-request-vote", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_REQUEST_VOTE_REPLY, "sync-request-vote-reply", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_APPEND_ENTRIES, "sync-append-entries", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_APPEND_ENTRIES_BATCH, "sync-append-entries-batch", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_APPEND_ENTRIES_REPLY, "sync-append-entries-reply", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_NOOP, "sync-noop", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_UNKNOWN, "sync-unknown", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_COMMON_RESPONSE, "sync-common-response", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_APPLY_MSG, "sync-apply-msg", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_CONFIG_CHANGE, "sync-config-change", NULL, NULL)               // no longer used
  TD_DEF_MSG_TYPE(TDMT_SYNC_CONFIG_CHANGE_FINISH, "sync-config-change-finish", NULL, NULL) // no longer used
  TD_DEF_MSG_TYPE(TDMT_SYNC_SNAPSHOT_SEND, "sync-snapshot-send", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_SNAPSHOT_RSP, "sync-snapshot-rsp", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_LEADER_TRANSFER, "sync-leader-transfer", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_SET_MNODE_STANDBY, "set-mnode-standby", NULL, NULL) // no longer used
  TD_DEF_MSG_TYPE(TDMT_SYNC_SET_VNODE_STANDBY, "set-vnode-standby", NULL, NULL) // no longer used
  TD_DEF_MSG_TYPE(TDMT_SYNC_HEARTBEAT, "sync-heartbeat", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_HEARTBEAT_REPLY, "sync-heartbeat-reply", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_LOCAL_CMD, "sync-local-cmd", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_PREP_SNAPSHOT, "sync-prep-snapshot", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_PREP_SNAPSHOT_REPLY, "sync-prep-snapshot-reply", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_UNUSED_CODE, "sync-unused", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_FORCE_FOLLOWER, "sync-force-become-follower", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_SYNC_SET_ASSIGNED_LEADER, "sync-set-assigned-leader", NULL, NULL)
  TD_CLOSE_MSG_SEG(TDMT_SYNC_MSG)

  TD_NEW_MSG_SEG(TDMT_VND_STREAM_MSG) //7 << 8
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_SCAN_HISTORY, "vnode-stream-scan-history", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_CHECK_POINT_SOURCE, "vnode-stream-checkpoint-source", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_TASK_UPDATE, "vnode-stream-update", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_TASK_RESET, "vnode-stream-reset", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_TASK_CHECK, "vnode-stream-task-check", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_UNUSED, "vnd-stream-unused", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_UNUSED1, "vnd-stream-unused1", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_STREAM_ALL_STOP, "vnd-stream-allstop", NULL, NULL)
  TD_CLOSE_MSG_SEG(TDMT_VND_STREAM_MSG)

  TD_NEW_MSG_SEG(TDMT_VND_TMQ_MSG)  //8 << 8
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_SUBSCRIBE, "vnode-tmq-subscribe", SMqRebVgReq, SMqRebVgRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_DELETE_SUB, "vnode-tmq-delete-sub", SMqVDeleteReq, SMqVDeleteRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_COMMIT_OFFSET, "vnode-tmq-commit-offset", STqOffset, STqOffset)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_SEEK, "vnode-tmq-seek", NULL, NULL)      // no longer used
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_ADD_CHECKINFO, "vnode-tmq-add-checkinfo", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_DEL_CHECKINFO, "vnode-del-checkinfo", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_CONSUME, "vnode-tmq-consume", SMqPollReq, SMqDataBlkRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_CONSUME_PUSH, "vnode-tmq-consume-push", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_VG_WALINFO, "vnode-tmq-vg-walinfo", SMqPollReq, SMqDataBlkRsp)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_VG_COMMITTEDINFO, "vnode-tmq-committedinfo", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_VND_TMQ_COMMIT_CURSOR, "vnode-tmq-commit-cursor", SMqCommitCursorReq, SMqCommitCursorRsp)
  TD_CLOSE_MSG_SEG(TDMT_VND_TMQ_MSG)

  TD_NEW_MSG_SEG(TDMT_MND_EXT_MSG)  //9 << 8
  TD_DEF_MSG_TYPE(TDMT_MND_ARB_HEARTBEAT_TIMER, "mnd-arb-hb-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ARB_CHECK_SYNC_TIMER, "mnd-arb-check-sync-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ARB_UPDATE_GROUP, "mnd-arb-update-group", NULL, NULL) // no longer used
  TD_DEF_MSG_TYPE(TDMT_MND_ARB_UPDATE_GROUP_BATCH, "mnd-arb-update-group-batch", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ARB_ASSIGN_LEADER, "mnd-arb-assign-leader", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_MOUNT, "create-mount", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_MOUNT, "drop-mount", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_EXECUTE_MOUNT, "execute-mount", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_RSMA, "create-rsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_RSMA, "drop-rsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_RSMA, "get-rsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_QUERY_TRIM_TIMER, "query-trim-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_TRIM, "kill-trim", SKillRetentionReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_RSMA, "alter-rsma", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_AUTH_HB_TIMER, "auth-hb-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_AUTH_CHECK, "auth-check", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_REGISTER_INSTANCE, "register-instance", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_LIST_INSTANCES, "list-instances", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_INSTANCE_TIMER, "instance-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_ENCRYPT_ALGR, "create-encrypt-algr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_ENCRYPT_ALGR, "drop-encrypt-algr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_BUILTIN_ENCRYPT_ALGR, "builtin-encrypt-algr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_DNODE_RELOAD_TLS, "alter-tls", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_DND_RELOAD_DNODE_TLS, "dnode-reload-tls", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_BATCH_AUDIT, "batch-audit", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_ROLE, "create-role", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_ROLE, "drop-role", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_ROLE, "alter-role", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPGRADE_USER, "upgrade-user", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPGRADE_ROLE, "upgrade-role", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_EXT_SOURCE,  "create-ext-source",  NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALTER_EXT_SOURCE,   "alter-ext-source",   NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_EXT_SOURCE,    "drop-ext-source",    NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_REFRESH_EXT_SOURCE, "refresh-ext-source", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_GET_EXT_SOURCE,     "get-ext-source",     NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CLS_HB_TIMER, "cls-hb-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CLOSE_VNODE, "mnd-close-vnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_OPEN_VNODE, "mnd-open-vnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_BEGIN_TXN, "begin-txn", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_COMMIT_TXN, "commit-txn", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ROLLBACK_TXN, "rollback-txn", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_ALLOC_TXN_SEQ, "alloc-txn-seq", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_TXN_TIMER, "txn-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_AUTH_SASL, "auth-sasl", NULL, NULL)  // SCRAM-SHA-256 handshake round
  TD_DEF_MSG_TYPE(TDMT_MND_FLUSH_MNODE, "flush-mnode", NULL, NULL)  // moved from TDMT_MND_MSG: that segment is full (see "mnode msg overload" note above)
  // client parser -> mnode: check whether a column/tag is referenced by user/role privilege
  // (RENAME COLUMN / RENAME TAG on normal / virtual-normal tables, which go to the vnode directly)
  TD_DEF_MSG_TYPE(TDMT_MND_CHECK_COL_REF_BY_PRIV, "check-col-ref-by-priv", SMndCheckColRefReq, SMndCheckColRefRsp)
  // cls heartbeat thread -> mnode write thread: apply/save a CLS response (everything of cls that creates a transaction)
  TD_DEF_MSG_TYPE(TDMT_MND_CLS_APPLY, "cls-apply", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RELOAD_STREAM, "reload-stream", SMReloadStreamReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RELOAD_STREAM_STEP, "reload-stream-step", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STREAM_HANDOFF, "mnode-stream-handoff", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STREAM_HANDOFF_UNDO, "mnode-stream-handoff-undo", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_VERIFY_RELOAD_PROBE, "verify-reload-probe", NULL, NULL)
  // Notification persistence needs its own create-stream type so that a peer which does not know
  // the feature can never interpret a persistence request as a plain stream creation.
  // Keep it after VERIFY_RELOAD_PROBE: message numbers are persisted in mnode transaction records, so
  // it must not shift the types already released in 3.4.4.x.
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_STREAM_NOTIFY_PERSIST, "create-stream-notify-persist", SCMCreateStreamReq,
                  SCMCreateStreamRsp)
  // Append last-cache mnode messages after published types so 3.4.5.0 message numbers stay stable.
  TD_DEF_MSG_TYPE(TDMT_MND_REBUILD_LAST_CACHE, "rebuild-last-cache", SRebuildLastCacheReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_KILL_LAST_CACHE, "kill-last-cache", SKillLastCacheReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_LAST_CACHE_TIMER, "last-cache-tmr", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_CAPABILITY, "cq-capability", SCqCapabilityReq, SCqCapabilityRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_CREATE, "cq-create", SCqCreateReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_GET_DEFINITION, "cq-get-definition", SCqGetDefinitionReq, SCqGetDefinitionRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_GET_SOURCE_BINDING, "cq-get-source-binding", SCqGetSourceBindingReq, SCqGetSourceBindingRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_SUBSCRIBE_PREPARE, "cq-subscribe-prepare", SCqSubscribePrepareReq, SCqSubscribePrepareRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, "cq-subscribe-confirm", SCqSubscribeConfirmReq, SCqSubscribeConfirmRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_SUBSCRIBE_STATUS, "cq-subscribe-status", SCqSubscribeStatusReq, SCqSubscribeStatusRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_SUBSCRIBE_ABORT, "cq-subscribe-abort", SCqSubscribeAbortReq, SCqSubscribeAbortRsp)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_POSITION, "cq-position", SCqPositionReq, SCqPositionRsp)
  TD_CLOSE_MSG_SEG(TDMT_MND_EXT_MSG)

  TD_NEW_MSG_SEG(TDMT_MND_XNODE_MSG)  //10 << 8
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_XNODE, "create-xnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPDATE_XNODE, "update-xnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_XNODE, "drop-xnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DRAIN_XNODE, "drain-xnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_XNODE_TASK, "create-xnode-task", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_START_XNODE_TASK, "start-xnode-task", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_STOP_XNODE_TASK, "stop-xnode-task", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPDATE_XNODE_TASK, "update-xnode-task", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_XNODE_TASK, "drop-xnode-task", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_XNODE_AGENT, "create-xnode-agent", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_XNODE_AGENT, "drop-xnode-agent", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CREATE_XNODE_JOB, "create-xnode-job", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPDATE_XNODE_JOB, "update-xnode-job", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_REBALANCE_XNODE_JOB, "rebalance-xnode-job", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_REBALANCE_XNODE_JOBS_WHERE, "rebalance-xnode-jobs-where", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_DROP_XNODE_JOB, "drop-xnode-job", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UPDATE_XNODE_AGENT, "update-xnode-agent", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_RESTART_XNODE, "restart-xnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_UNDRAIN_XNODE, "undrain-xnode", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_XNODE_CHECK_REPLICA, "xnode-check-replica", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_XNODE_CONFIRM_CONTROLLER, "xnode-confirm-controller", NULL, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_EDIT_XNODE_TASK, "edit-xnode-task", NULL, NULL)
  TD_CLOSE_MSG_SEG(TDMT_MND_XNODE_MSG)

  TD_NEW_MSG_SEG(TDMT_MND_CQ_MSG)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_COMMIT, "cq-commit", SCqCommitReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_SEEK_TOPIC, "cq-seek-topic", SCqSeekReq, NULL)
  TD_DEF_MSG_TYPE(TDMT_MND_CQ_EXPIRE_TIMER, "cq-expire-timer", NULL, NULL)
  TD_CLOSE_MSG_SEG(TDMT_MND_CQ_MSG)

  TD_NEW_MSG_SEG(TDMT_MAX_MSG)  // msg end mark
  TD_CLOSE_MSG_SEG(TDMT_MAX_MSG)

  #if defined(TD_MSG_NUMBER_)
    TDMT_MAX
  #endif
};
