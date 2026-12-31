#ifndef _TD_MND_CQ_H_
#define _TD_MND_CQ_H_

#include "mndInt.h"
#include "tcq.h"

#ifdef __cplusplus
extern "C" {
#endif

#define CQ_PENDING_MAX_MS (24LL * 60 * 60 * 1000)

typedef struct {
  char    group[TSDB_CGROUP_LEN];
  bool    active;
  bool    hasSaved;
  int64_t savedOffset;
  int64_t consumerId;
  int64_t ownerEpoch;
  int64_t lastCommitSeq;
} SCqGroupState;

typedef struct {
  char    group[TSDB_CGROUP_LEN];
  int64_t consumerId;
  int64_t ownerEpoch;
  int64_t opId;
} SCqStagedGroup;

typedef struct {
  int64_t instanceId;
  char    topic[TSDB_TOPIC_FNAME_LEN];
  int64_t topicUid;
  int64_t stateVersion;
  int64_t nextOwnerEpoch;
  bool    revoked;
  SArray *groups;
  SArray *stagedGroups;
  SRWLatch lock;
} SCqTopicState;

typedef enum {
  CQ_MUTATION_ACTIVATE_GROUP = 1,
  CQ_MUTATION_RELEASE_GROUP,
  CQ_MUTATION_DROP_GROUP,
  CQ_MUTATION_COMMIT,
  CQ_MUTATION_SEEK_ALL,
  CQ_MUTATION_STAGE_GROUP,
  CQ_MUTATION_ACTIVATE_STAGED_GROUP,
  CQ_MUTATION_CLEAR_STAGED,
} ECqMutationType;

typedef struct {
  ECqMutationType type;
  int64_t        instanceId;
  char           group[TSDB_CGROUP_LEN];
  int64_t        consumerId;
  int64_t        ownerEpoch;
  int32_t        precision;
  int64_t        offset;
  int64_t        opId;
  int64_t        requestSeq;
} SCqMutation;

typedef struct {
  int8_t  topicType;
  char    topic[TSDB_TOPIC_FNAME_LEN];
  int64_t instanceId;
  int64_t ownerEpoch;
} SCqTopicInstanceRef;

typedef struct {
  int64_t opId;
  int32_t accountId;
  char    user[TSDB_USER_LEN];
  int64_t consumerId;
  char    cgroup[TSDB_CGROUP_LEN];
  int64_t requestSeq;
  int64_t oldSetVersion;
  int64_t newSetVersion;
  int32_t stage;
  int64_t expiresAtMs;
  int32_t sessionTimeoutMs;
  int32_t maxPollIntervalMs;
  int32_t ordinaryEpoch;
  SArray *oldTopics;
  SArray *newTopics;
} SCqSubscribeOp;

typedef struct {
  int64_t consumerId;
  int32_t accountId;
  char    user[TSDB_USER_LEN];
  char    cgroup[TSDB_CGROUP_LEN];
  bool    retired;
} SCqConsumerIdentity;

typedef struct {
  int8_t  topicType;
  char    topic[TSDB_TOPIC_FNAME_LEN];
  int64_t instanceId;
  int64_t ownerEpoch;
  bool    hasSaved;
  int64_t savedOffset;
  int32_t precision;
  int64_t stateVersion;
} SCqEffectiveTopic;

typedef struct {
  int64_t consumerId;
  int32_t accountId;
  char    user[TSDB_USER_LEN];
  char    cgroup[TSDB_CGROUP_LEN];
  int32_t stage;
  int64_t opId;
  int64_t requestSeq;
  SArray *topics;
} SCqEffectiveView;

int32_t mndInitCq(SMnode *mnode);
void    mndCleanupCq(SMnode *mnode);
int32_t mndCqInitState(SCqTopicState *state, int64_t instanceId, const char *topic, int64_t topicUid);
void    mndCqDestroyState(SCqTopicState *state);
void    mndCqFreeState(SCqTopicState *state);
int32_t mndCqCloneState(const SCqTopicState *source, SCqTopicState **destination);
int32_t mndCqValidateState(const SCqTopicState *state);
int32_t mndCqApplyMutation(const SCqTopicState *current, const SCqTimeConfig *timeConfig,
                           const SCqMutation *mutation, SCqTopicState **next);
SSdbRaw *mndCqStateActionEncode(SCqTopicState *state);
SSdbRow *mndCqStateActionDecode(SSdbRaw *raw);

typedef struct {
  int32_t accountId;
  bool hasOwnerDb;
  char database[TSDB_DB_FNAME_LEN];
  char topic[TSDB_TOPIC_NAME_LEN];
} SCqTopicPrivilegeScope;

int32_t mndCqGetTopicPrivilegeScope(const SMqTopicObj *topic, SCqTopicPrivilegeScope *scope);
int32_t mndCqCheckTopicPrivilege(SRpcMsg *request, const SMqTopicObj *topic, EPrivType privilege);
int32_t mndCqUpdateHeartbeatReports(SMnode *mnode, const SMqConsumerObj *consumer, const SArray *reports);
int32_t mndCqGetHeartbeatReport(int64_t instanceId, const char *group, SCqHbReport *report);
int32_t mndCqAcquirePair(SMnode *mnode, const char *name, SMqTopicObj **topic, SCqTopicState **state);
int32_t mndCqBeginTopicTransaction(SRpcMsg *request, const char *name, STrans **transaction,
                                    SMqTopicObj **topic, SCqTopicState **state);
int32_t mndCqCommitMutation(SRpcMsg *request, const char *name, const SCqMutation *mutation);
int32_t mndCqDropTopic(SRpcMsg *request, const SMDropTopicReq *drop);
int32_t mndCqDropGroup(SRpcMsg *request, const SMDropCgroupReq *drop);
int32_t mndProcessCqCreateReq(SRpcMsg *request);
int32_t mndProcessCqGetDefinitionReq(SRpcMsg *request);
int32_t mndProcessCqCapabilityReq(SRpcMsg *request);
int32_t mndProcessCqSubscribePrepareReq(SRpcMsg *request);
int32_t mndProcessCqSubscribeConfirmReq(SRpcMsg *request);
int32_t mndProcessCqSubscribeStatusReq(SRpcMsg *request);
int32_t mndProcessCqSubscribeAbortReq(SRpcMsg *request);
int32_t mndProcessCqExpireTimer(SRpcMsg *request);
void    mndCqQueueExpiredOps(SMnode *mnode);
int32_t mndProcessCqPositionReq(SRpcMsg *request);
int32_t mndProcessCqCommitReq(SRpcMsg *request);
int32_t mndProcessCqSeekTopicReq(SRpcMsg *request);

int32_t mndCqInitSubscribeOp(SCqSubscribeOp *op, int64_t opId, int32_t accountId, const char *user,
                             int64_t consumerId, const char *cgroup, int64_t requestSeq,
                             ECqSubscribeStage stage, int64_t expiresAtMs);
int32_t mndCqSubscribeOpAddTopic(SCqSubscribeOp *op, const SCqTopicInstanceRef *topic, bool oldSet);
void    mndCqFreeSubscribeOp(SCqSubscribeOp *op);
SSdbRaw *mndCqSubscribeOpActionEncode(SCqSubscribeOp *op);
SSdbRow *mndCqSubscribeOpActionDecode(SSdbRaw *raw);

int32_t mndCqInitConsumerIdentity(SCqConsumerIdentity *identity, int64_t consumerId, int32_t accountId,
                                  const char *user, const char *cgroup);
int32_t mndCqRetireConsumerIdentity(SCqConsumerIdentity *identity);
void    mndCqFreeConsumerIdentity(SCqConsumerIdentity *identity);
SSdbRaw *mndCqConsumerIdentityActionEncode(SCqConsumerIdentity *identity);
SSdbRow *mndCqConsumerIdentityActionDecode(SSdbRaw *raw);

int32_t mndCqUpdateConsumerReceipt(SMqConsumerObj *consumer, int64_t opId, int64_t requestSeq,
                                   ECqSubscribeStage stage, int64_t publishedOpId);
int32_t mndCqUpdateConsumerReceiptWithType(SMqConsumerObj *consumer, int64_t opId, int64_t requestSeq,
                                           ECqSubscribeStage stage, int64_t publishedOpId, int8_t updateType);
int32_t mndCqValidateConsumerReceiptTransition(const SMqConsumerObj *current, const SMqConsumerObj *incoming);
int32_t mndCqRebuildSubscriptionIndex(SMnode *mnode);
int32_t mndCqRetainSubscribeOpIndex(SMnode *mnode, const SCqSubscribeOp *op);
int32_t mndCqFoldSubscribeOpIndex(SMnode *mnode, int64_t opId);
int32_t mndCqHasRetainedConsumerOp(SMnode *mnode, int64_t consumerId);
int32_t mndCqCopyConsumerOpIds(SMnode *mnode, int64_t consumerId, SArray **opIds);
int32_t mndCqHasPendingConsumerOp(SMnode *mnode, int64_t consumerId);
int32_t mndCqLookupSubscribeOpIdByRequest(SMnode *mnode, int32_t accountId, int64_t consumerId,
                                          int64_t requestSeq, int64_t *opId);
int32_t mndCqCheckConsumerIdentity(SMnode *mnode, int64_t consumerId, int32_t accountId,
                                   const char *user, const char *cgroup);
int32_t mndCqGetConsumerState(SMnode *mnode, int64_t consumerId, bool *live, bool *pending,
                              bool *hasActiveCq);
int32_t mndCqRetireConsumer(SMnode *mnode, STrans *transaction, const SMqConsumerObj *consumer);
int32_t mndCqRetireConsumerForGroupDrop(SMnode *mnode, STrans *transaction, const SMqConsumerObj *consumer,
                                        const char *topic, const char *group);
int32_t mndCqRetireConsumerForTopicDrop(SMnode *mnode, STrans *transaction, const SMqConsumerObj *consumer,
                                        const char *topic);
int32_t mndCqBuildEffectiveView(SMnode *mnode, int64_t consumerId, SCqEffectiveView **view);
void    mndCqFreeEffectiveView(SCqEffectiveView *view);
int32_t mndCqRegisterSubscriptionTables(SMnode *mnode);
void    mndCqCleanupSubscriptions(SMnode *mnode);
int32_t mndCqAfterRestored(SMnode *mnode);
#ifdef BUILD_TEST_SEAM
typedef int32_t (*MndCqTableMetaRpcFn)(SRpcMsg *request, SRpcMsg *response, void *context);
void    mndCqTestSetTableMetaRpc(MndCqTableMetaRpcFn callback, void *context);
void    mndCqSubscribeTestSetTopicMutationFailure(int32_t after);
void    mndCqSubscriptionTestAllowIdentityDeletion(bool allow);
#endif

#ifdef __cplusplus
}
#endif

#endif
