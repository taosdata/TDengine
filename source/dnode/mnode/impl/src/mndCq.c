#include "mndCq.h"

#include <limits.h>
#include "mndConsumer.h"
#include "mndDb.h"
#include "mndExtSource.h"
#include "mndPrivilege.h"
#include "mndStb.h"
#include "mndStream.h"
#include "mndTopic.h"
#include "mndTrans.h"
#include "mndTxnSeq.h"
#include "mndUser.h"
#include "mndVgroup.h"
#include "mndView.h"
#include "parser.h"
#include "systable.h"
#include "tgrant.h"
#include "tname.h"

#define MND_CQ_STATE_VERSION 4
#define MND_CQ_GROUP_MIN_BYTES 28
#define MND_CQ_STAGED_MIN_BYTES 26

static SHashObj    *gCqReportHash = NULL;
static TdThreadMutex gCqReportLock;
static bool         gCqReportReady = false;

#ifdef BUILD_TEST_SEAM
// The test and mnode worker share this hook. Install and clear it only
// when no CQ table metadata request is in flight. Clear it on scope exit
// before the context expires. The hook borrows the request body and uses
// rpcMallocCont for any response body, which the caller frees.
static MndCqTableMetaRpcFn gCqTableMetaRpc = NULL;
static void *gCqTableMetaRpcContext = NULL;

void mndCqTestSetTableMetaRpc(MndCqTableMetaRpcFn callback, void *context) {
  gCqTableMetaRpc = callback;
  gCqTableMetaRpcContext = context;
}
#endif

static bool mndCqValidName(const char *name, size_t capacity) {
  return name != NULL && name[0] != '\0' && memchr(name, '\0', capacity) != NULL;
}

int32_t mndCqInitState(SCqTopicState *state, int64_t instanceId, const char *topic, int64_t topicUid) {
  if (state == NULL || instanceId == 0 || topicUid == 0 || !mndCqValidName(topic, TSDB_TOPIC_FNAME_LEN)) {
    return TSDB_CODE_INVALID_PARA;
  }
  memset(state, 0, sizeof(*state));
  state->instanceId = instanceId;
  tstrncpy(state->topic, topic, sizeof(state->topic));
  state->topicUid = topicUid;
  state->stateVersion = 1;
  state->nextOwnerEpoch = 1;
  mDebug("CQ instance:%" PRId64 " initialized topic:%s", instanceId, state->topic);
  return 0;
}

void mndCqDestroyState(SCqTopicState *state) {
  if (state != NULL) {
    taosArrayDestroy(state->groups);
    taosArrayDestroy(state->stagedGroups);
    state->groups = NULL;
    state->stagedGroups = NULL;
  }
}

void mndCqFreeState(SCqTopicState *state) {
  if (state == NULL) return;
  mndCqDestroyState(state);
  taosMemoryFree(state);
}

int32_t mndCqValidateState(const SCqTopicState *state) {
  if (state == NULL || state->instanceId == 0 || state->topicUid == 0 || state->stateVersion <= 0 ||
      state->nextOwnerEpoch <= 0 || !mndCqValidName(state->topic, sizeof(state->topic))) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (state->groups == NULL && state->stagedGroups == NULL) return 0;
  if ((state->groups != NULL &&
       (state->groups->elemSize != sizeof(SCqGroupState) || state->groups->size > state->groups->capacity ||
        state->groups->size > INT32_MAX / sizeof(SCqGroupState) ||
        (state->groups->size > 0 && state->groups->pData == NULL))) ||
      (state->stagedGroups != NULL &&
       (state->stagedGroups->elemSize != sizeof(SCqStagedGroup) ||
        state->stagedGroups->size > state->stagedGroups->capacity ||
        state->stagedGroups->size > INT32_MAX / sizeof(SCqStagedGroup) ||
        (state->stagedGroups->size > 0 && state->stagedGroups->pData == NULL)))) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  SHashObj *names = NULL;
  SHashObj *epochs = NULL;
  SHashObj *stagedNames = NULL;
  SHashObj *stagedOps = NULL;
  names = taosHashInit(taosArrayGetSize(state->groups), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                       HASH_NO_LOCK);
  epochs = taosHashInit(taosArrayGetSize(state->groups), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false,
                        HASH_NO_LOCK);
  int32_t code = 0;
  if (names == NULL || epochs == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  stagedNames = taosHashInit(taosArrayGetSize(state->stagedGroups),
                             taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  stagedOps = taosHashInit(taosArrayGetSize(state->stagedGroups),
                           taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (stagedNames == NULL || stagedOps == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  for (int32_t index = 0; index < taosArrayGetSize(state->groups); ++index) {
    const SCqGroupState *group = taosArrayGet(state->groups, index);
    if (!mndCqValidName(group->group, sizeof(group->group)) || group->lastCommitSeq < 0 ||
        (group->hasSaved ? group->savedOffset <= 0 : group->savedOffset != 0) ||
        (group->consumerId == 0 ? group->ownerEpoch != 0 : group->ownerEpoch <= 0) ||
        group->ownerEpoch >= state->nextOwnerEpoch ||
        (!group->active && (group->hasSaved || group->consumerId != 0 || group->ownerEpoch != 0))) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
    size_t nameLength = strlen(group->group);
    if (taosHashGet(names, group->group, nameLength) != NULL ||
        (group->ownerEpoch != 0 && taosHashGet(epochs, &group->ownerEpoch, sizeof(group->ownerEpoch)) != NULL)) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
    code = taosHashPut(names, group->group, nameLength, &index, sizeof(index));
    if (code != 0) goto _exit;
    if (group->ownerEpoch != 0) {
      code = taosHashPut(epochs, &group->ownerEpoch, sizeof(group->ownerEpoch), &index, sizeof(index));
      if (code != 0) goto _exit;
    }
  }
  for (int32_t index = 0; index < taosArrayGetSize(state->stagedGroups); ++index) {
    const SCqStagedGroup *staged = taosArrayGet(state->stagedGroups, index);
    if (!mndCqValidName(staged->group, sizeof(staged->group)) || staged->consumerId == 0 ||
        staged->ownerEpoch <= 0 || staged->ownerEpoch >= state->nextOwnerEpoch || staged->opId <= 0) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
    size_t nameLength = strlen(staged->group);
    int32_t *baseIndex = taosHashGet(names, staged->group, nameLength);
    if (baseIndex != NULL) {
      const SCqGroupState *base = taosArrayGet(state->groups, *baseIndex);
      if (base->active && base->consumerId != 0) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
    }
    if (taosHashGet(stagedNames, staged->group, nameLength) != NULL ||
        taosHashGet(stagedOps, &staged->opId, sizeof(staged->opId)) != NULL ||
        taosHashGet(epochs, &staged->ownerEpoch, sizeof(staged->ownerEpoch)) != NULL) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
    code = taosHashPut(stagedNames, staged->group, nameLength, &index, sizeof(index));
    if (code == 0) code = taosHashPut(stagedOps, &staged->opId, sizeof(staged->opId), &index, sizeof(index));
    if (code == 0) {
      code = taosHashPut(epochs, &staged->ownerEpoch, sizeof(staged->ownerEpoch), &index, sizeof(index));
    }
    if (code != 0) goto _exit;
  }
_exit:
  taosHashCleanup(names);
  taosHashCleanup(epochs);
  taosHashCleanup(stagedNames);
  taosHashCleanup(stagedOps);
  return code;
}

int32_t mndCqCloneState(const SCqTopicState *source, SCqTopicState **destination) {
  if (destination == NULL) return TSDB_CODE_INVALID_PARA;
  *destination = NULL;
  TAOS_CHECK_RETURN(mndCqValidateState(source));
  SCqTopicState *copy = taosMemoryCalloc(1, sizeof(*copy));
  if (copy == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  memcpy(copy, source, offsetof(SCqTopicState, lock));
  copy->groups = NULL;
  if (source->groups != NULL) {
    copy->groups = taosArrayDup(source->groups, NULL);
    if (copy->groups == NULL) {
      taosMemoryFree(copy);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  if (source->stagedGroups != NULL) {
    copy->stagedGroups = taosArrayDup(source->stagedGroups, NULL);
    if (copy->stagedGroups == NULL) {
      taosArrayDestroy(copy->groups);
      taosMemoryFree(copy);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  *destination = copy;
  return 0;
}

static SCqGroupState *mndCqFindGroup(const SCqTopicState *state, const char *name) {
  for (int32_t index = 0; index < taosArrayGetSize(state->groups); ++index) {
    SCqGroupState *group = taosArrayGet(state->groups, index);
    if (strcmp(group->group, name) == 0) return group;
  }
  return NULL;
}

static void mndCqBuildReportKey(int64_t instanceId, const char *group, char *key, int32_t capacity) {
  if (key == NULL || capacity <= 0) return;
  key[0] = '\0';
  (void)snprintf(key, capacity, "%" PRId64 ":%s", instanceId, group == NULL ? "" : group);
}

static void mndCqClearHeartbeatReport(int64_t instanceId, const char *group) {
  if (!gCqReportReady || group == NULL) return;
  char key[TSDB_CGROUP_LEN + 32] = {0};
  mndCqBuildReportKey(instanceId, group, key, sizeof(key));
  (void)taosThreadMutexLock(&gCqReportLock);
  TAOS_UNUSED(taosHashRemove(gCqReportHash, key, strlen(key)));
  (void)taosThreadMutexUnlock(&gCqReportLock);
}

int32_t mndCqGetHeartbeatReport(int64_t instanceId, const char *group, SCqHbReport *report) {
  if (!gCqReportReady || group == NULL || report == NULL) return TSDB_CODE_NOT_FOUND;
  char key[TSDB_CGROUP_LEN + 32] = {0};
  mndCqBuildReportKey(instanceId, group, key, sizeof(key));
  (void)taosThreadMutexLock(&gCqReportLock);
  const SCqHbReport *stored = taosHashGet(gCqReportHash, key, strlen(key));
  int32_t code = stored == NULL ? TSDB_CODE_NOT_FOUND : TSDB_CODE_SUCCESS;
  if (stored != NULL) {
    *report = *stored;
  }
  (void)taosThreadMutexUnlock(&gCqReportLock);
  return code;
}

static int32_t mndCqMutateCopy(SCqTopicState *state, const SCqMutation *mutation, bool *changed) {
  SCqGroupState *group = NULL;
  if (mutation->type != CQ_MUTATION_SEEK_ALL) group = mndCqFindGroup(state, mutation->group);
  *changed = true;
  switch (mutation->type) {
    case CQ_MUTATION_ACTIVATE_GROUP:
      if (mutation->consumerId == 0) return TSDB_CODE_INVALID_PARA;
      if (group != NULL && group->consumerId != 0) {
        if (group->consumerId != mutation->consumerId || group->ownerEpoch != mutation->ownerEpoch) {
          return TSDB_CODE_TMQ_CQ_GROUP_OCCUPIED;
        }
        *changed = false;
        return 0;
      }
      if (mutation->ownerEpoch != 0) return TSDB_CODE_TMQ_CQ_STALE_STATE;
      if (state->nextOwnerEpoch == INT64_MAX) return TSDB_CODE_OUT_OF_RANGE;
      if (group == NULL) {
        SCqGroupState newGroup = {0};
        tstrncpy(newGroup.group, mutation->group, sizeof(newGroup.group));
        if (state->groups == NULL) state->groups = taosArrayInit(1, sizeof(SCqGroupState));
        if (state->groups == NULL) return TSDB_CODE_OUT_OF_MEMORY;
        group = taosArrayPush(state->groups, &newGroup);
        if (group == NULL) return TSDB_CODE_OUT_OF_MEMORY;
      }
      group->active = true;
      group->consumerId = mutation->consumerId;
      group->ownerEpoch = state->nextOwnerEpoch++;
      group->lastCommitSeq = 0;
      mndCqClearHeartbeatReport(state->instanceId, group->group);
      return 0;
    case CQ_MUTATION_RELEASE_GROUP:
    case CQ_MUTATION_COMMIT:
      if (group == NULL || !group->active || mutation->consumerId == 0 || mutation->ownerEpoch <= 0 ||
          group->consumerId != mutation->consumerId || group->ownerEpoch != mutation->ownerEpoch) {
        return TSDB_CODE_TMQ_CQ_STALE_STATE;
      }
      if (mutation->type == CQ_MUTATION_RELEASE_GROUP) {
        group->consumerId = 0;
        group->ownerEpoch = 0;
        group->lastCommitSeq = 0;
        mndCqClearHeartbeatReport(state->instanceId, group->group);
      } else {
        if (mutation->requestSeq <= 0) return TSDB_CODE_INVALID_PARA;
        if (group->lastCommitSeq > mutation->requestSeq) return TSDB_CODE_TMQ_CQ_STALE_STATE;
        *changed = group->lastCommitSeq != mutation->requestSeq || !group->hasSaved ||
                   group->savedOffset != mutation->offset;
        group->lastCommitSeq = mutation->requestSeq;
        group->hasSaved = true;
        group->savedOffset = mutation->offset;
      }
      return 0;
    case CQ_MUTATION_DROP_GROUP:
      if (group == NULL) return TSDB_CODE_TMQ_CQ_NO_GROUP;
      group->active = false;
      group->hasSaved = false;
      group->savedOffset = 0;
      group->consumerId = 0;
      group->ownerEpoch = 0;
      group->lastCommitSeq = 0;
      mndCqClearHeartbeatReport(state->instanceId, group->group);
      return 0;
    case CQ_MUTATION_SEEK_ALL: {
      int32_t activeGroups = 0;
      *changed = false;
      for (int32_t index = 0; index < taosArrayGetSize(state->groups); ++index) {
        group = taosArrayGet(state->groups, index);
        if (!group->active) continue;
        ++activeGroups;
        if (!group->hasSaved || group->savedOffset != mutation->offset) *changed = true;
        group->hasSaved = true;
        group->savedOffset = mutation->offset;
      }
      return activeGroups == 0 ? TSDB_CODE_TMQ_CQ_NO_GROUP : 0;
    }
    case CQ_MUTATION_STAGE_GROUP: {
      if (mutation->consumerId == 0 || mutation->ownerEpoch <= 0 || mutation->opId <= 0) {
        return TSDB_CODE_TMQ_CQ_STALE_STATE;
      }
      for (int32_t index = 0; index < taosArrayGetSize(state->stagedGroups); ++index) {
        SCqStagedGroup *staged = taosArrayGet(state->stagedGroups, index);
        if (strcmp(staged->group, mutation->group) == 0) {
          *changed = staged->consumerId != mutation->consumerId ||
                     staged->ownerEpoch != mutation->ownerEpoch || staged->opId != mutation->opId;
          if (!*changed) return 0;
          return TSDB_CODE_TMQ_CQ_STALE_STATE;
        }
      }
      if (mutation->ownerEpoch != state->nextOwnerEpoch) {
        return TSDB_CODE_TMQ_CQ_STALE_STATE;
      }
      if (state->nextOwnerEpoch == INT64_MAX) {
        return TSDB_CODE_OUT_OF_RANGE;
      }
      if (group != NULL && group->active && group->consumerId != 0 &&
          (group->consumerId != mutation->consumerId || group->ownerEpoch != mutation->ownerEpoch)) {
        return TSDB_CODE_TMQ_CQ_GROUP_OCCUPIED;
      }
      if (state->stagedGroups == NULL) state->stagedGroups = taosArrayInit(4, sizeof(SCqStagedGroup));
      if (state->stagedGroups == NULL) return TSDB_CODE_OUT_OF_MEMORY;
      SCqStagedGroup staged = {.consumerId = mutation->consumerId,
                               .ownerEpoch = mutation->ownerEpoch,
                               .opId = mutation->opId};
      tstrncpy(staged.group, mutation->group, sizeof(staged.group));
      if (taosArrayPush(state->stagedGroups, &staged) == NULL) return TSDB_CODE_OUT_OF_MEMORY;
      state->nextOwnerEpoch++;
      return 0;
    }
    case CQ_MUTATION_ACTIVATE_STAGED_GROUP: {
      if (mutation->consumerId == 0 || mutation->ownerEpoch <= 0 || mutation->opId <= 0) {
        return TSDB_CODE_INVALID_PARA;
      }
      bool activeMatch = group != NULL && group->active && group->consumerId == mutation->consumerId &&
                         group->ownerEpoch == mutation->ownerEpoch;
      if (activeMatch) {
        *changed = false;
        for (int32_t index = taosArrayGetSize(state->stagedGroups) - 1; index >= 0; --index) {
          const SCqStagedGroup *staged = taosArrayGet(state->stagedGroups, index);
          if (strcmp(staged->group, mutation->group) != 0) continue;
          if (staged->consumerId != mutation->consumerId || staged->ownerEpoch != mutation->ownerEpoch ||
              staged->opId != mutation->opId) {
            return TSDB_CODE_TMQ_CQ_STALE_STATE;
          }
          taosArrayRemove(state->stagedGroups, index);
          *changed = true;
        }
        return 0;
      }
      int32_t stagedIndex = -1;
      for (int32_t index = 0; index < taosArrayGetSize(state->stagedGroups); ++index) {
        const SCqStagedGroup *staged = taosArrayGet(state->stagedGroups, index);
        if (strcmp(staged->group, mutation->group) == 0) {
          if (staged->consumerId != mutation->consumerId || staged->ownerEpoch != mutation->ownerEpoch ||
              staged->opId != mutation->opId) {
            return TSDB_CODE_TMQ_CQ_STALE_STATE;
          }
          stagedIndex = index;
          break;
        }
      }
      if (stagedIndex < 0) return TSDB_CODE_TMQ_CQ_STALE_STATE;
      if (group != NULL && group->active && group->consumerId != 0 &&
          (group->consumerId != mutation->consumerId || group->ownerEpoch != mutation->ownerEpoch)) {
        return TSDB_CODE_TMQ_CQ_GROUP_OCCUPIED;
      }
      if (group == NULL) {
        SCqGroupState newGroup = {0};
        tstrncpy(newGroup.group, mutation->group, sizeof(newGroup.group));
        if (state->groups == NULL) state->groups = taosArrayInit(1, sizeof(SCqGroupState));
        if (state->groups == NULL) return TSDB_CODE_OUT_OF_MEMORY;
        group = taosArrayPush(state->groups, &newGroup);
        if (group == NULL) return TSDB_CODE_OUT_OF_MEMORY;
      }
      group->active = true;
      group->consumerId = mutation->consumerId;
      group->ownerEpoch = mutation->ownerEpoch;
      group->lastCommitSeq = 0;
      mndCqClearHeartbeatReport(state->instanceId, group->group);
      taosArrayRemove(state->stagedGroups, stagedIndex);
      return 0;
    }
    case CQ_MUTATION_CLEAR_STAGED: {
      if (mutation->opId <= 0) return TSDB_CODE_INVALID_PARA;
      *changed = false;
      for (int32_t index = taosArrayGetSize(state->stagedGroups) - 1; index >= 0; --index) {
        SCqStagedGroup *staged = taosArrayGet(state->stagedGroups, index);
        if (staged->opId == mutation->opId) {
          taosArrayRemove(state->stagedGroups, index);
          *changed = true;
        }
      }
      return 0;
    }
    default:
      return TSDB_CODE_INVALID_PARA;
  }
}

int32_t mndCqApplyMutation(const SCqTopicState *current, const SCqTimeConfig *timeConfig,
                           const SCqMutation *mutation, SCqTopicState **next) {
  if (next == NULL) return TSDB_CODE_INVALID_PARA;
  *next = NULL;
  if (mutation == NULL || current == NULL || timeConfig == NULL) return TSDB_CODE_INVALID_PARA;
  if (current->revoked) return TSDB_CODE_TMQ_CQ_STALE_STATE;
  TAOS_CHECK_RETURN(cqValidateTimeConfigValues(timeConfig));
  if (mutation->instanceId != current->instanceId) return TSDB_CODE_TMQ_CQ_STALE_STATE;
  if (mutation->type != CQ_MUTATION_SEEK_ALL && !mndCqValidName(mutation->group, sizeof(mutation->group))) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (mutation->type == CQ_MUTATION_COMMIT || mutation->type == CQ_MUTATION_SEEK_ALL) {
    if (mutation->precision != timeConfig->precision) return TSDB_CODE_TMQ_CQ_PRECISION_CHANGED;
    if (mutation->offset <= 0 ||
        (mutation->type == CQ_MUTATION_COMMIT && timeConfig->hasEnd && mutation->offset > timeConfig->end)) {
      return TSDB_CODE_TMQ_CQ_INVALID_TIME;
    }
  }
  SCqTopicState *copy = NULL;
  int32_t code = mndCqCloneState(current, &copy);
  bool changed = false;
  if (code == 0) code = mndCqMutateCopy(copy, mutation, &changed);
  if (code == 0 && changed) {
    if (copy->stateVersion == INT64_MAX) code = TSDB_CODE_OUT_OF_RANGE;
    else ++copy->stateVersion;
  }
  if (code == 0) code = mndCqValidateState(copy);
  if (code != 0) {
    mWarn("CQ instance:%" PRId64 " mutation:%d failed, mutation instance:%" PRId64
          ", group:%s, consumer:%" PRId64 ", owner epoch:%" PRId64 ", op:%" PRId64
          ", next epoch:%" PRId64 ", version:%" PRId64 ", code:%s",
          current->instanceId, mutation->type, mutation->instanceId, mutation->group,
          mutation->consumerId, mutation->ownerEpoch, mutation->opId, current->nextOwnerEpoch,
          current->stateVersion, tstrerror(code));
    mndCqDestroyState(copy);
    taosMemoryFree(copy);
    return code;
  }
  *next = copy;
  mDebug("CQ instance:%" PRId64 " mutation:%d applied, version:%" PRId64 "->%" PRId64 ", changed:%d",
         current->instanceId, mutation->type, current->stateVersion, copy->stateVersion, changed);
  return 0;
}

static int32_t mndCqEncodeState(SEncoder *encoder, const SCqTopicState *state) {
  TAOS_CHECK_RETURN(tStartEncode(encoder));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, state->instanceId));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, state->topic));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, state->topicUid));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, state->stateVersion));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, state->nextOwnerEpoch));
  int32_t count = taosArrayGetSize(state->groups);
  TAOS_CHECK_RETURN(tEncodeI32(encoder, count));
  for (int32_t index = 0; index < count; ++index) {
    const SCqGroupState *group = taosArrayGet(state->groups, index);
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, group->group));
    TAOS_CHECK_RETURN(tEncodeU8(encoder, group->active));
    TAOS_CHECK_RETURN(tEncodeU8(encoder, group->hasSaved));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, group->savedOffset));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, group->consumerId));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, group->ownerEpoch));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, group->lastCommitSeq));
  }
  TAOS_CHECK_RETURN(tEncodeU8(encoder, state->revoked));
  int32_t stagedCount = taosArrayGetSize(state->stagedGroups);
  TAOS_CHECK_RETURN(tEncodeI32(encoder, stagedCount));
  for (int32_t index = 0; index < stagedCount; ++index) {
    const SCqStagedGroup *staged = taosArrayGet(state->stagedGroups, index);
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, staged->group));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, staged->consumerId));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, staged->ownerEpoch));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, staged->opId));
  }
  tEndEncode(encoder);
  return 0;
}

SSdbRaw *mndCqStateActionEncode(SCqTopicState *state) {
  int32_t code = mndCqValidateState(state);
  SSdbRaw *raw = NULL;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  if (code == 0) code = mndCqEncodeState(&encoder, state);
  int32_t length = encoder.pos;
  tEncoderClear(&encoder);
  if (code == 0 && (length <= 0 || length > SDB_CQ_MAX_RAW_BYTES ||
                    length > INT32_MAX - (int32_t)sizeof(SSdbRaw))) {
    code = TSDB_CODE_OUT_OF_RANGE;
  }
  if (code == 0) {
    raw = sdbAllocRaw(SDB_CQ_TOPIC_STATE, MND_CQ_STATE_VERSION, length);
    if (raw == NULL) code = TSDB_CODE_OUT_OF_MEMORY;
  }
  if (code == 0) {
    tEncoderInit(&encoder, raw->pData, length);
    code = mndCqEncodeState(&encoder, state);
    tEncoderClear(&encoder);
  }
  if (code != 0) {
    sdbFreeRaw(raw);
    terrno = code;
    mError("CQ state encode failed, code:%s", tstrerror(code));
    return NULL;
  }
  mDebug("CQ instance:%" PRId64 " encoded state version:%" PRId64 ", bytes:%d", state->instanceId,
         state->stateVersion, length);
  return raw;
}

static int32_t mndCqDecodeState(SDecoder *decoder, SCqTopicState *state, int8_t version) {
  TAOS_CHECK_RETURN(tStartDecode(decoder));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &state->instanceId));
  TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, state->topic, sizeof(state->topic)));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &state->topicUid));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &state->stateVersion));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &state->nextOwnerEpoch));
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &count));
  if (count < 0 || decoder->pos > decoder->size ||
      (uint32_t)count > (decoder->size - decoder->pos) / MND_CQ_GROUP_MIN_BYTES ||
      count > INT32_MAX / sizeof(SCqGroupState)) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (count > 0) {
    state->groups = taosArrayInit(count, sizeof(SCqGroupState));
    if (state->groups == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }
  for (int32_t index = 0; index < count; ++index) {
    SCqGroupState group = {0};
    uint8_t active = 0;
    uint8_t hasSaved = 0;
    TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, group.group, sizeof(group.group)));
    TAOS_CHECK_RETURN(tDecodeU8(decoder, &active));
    TAOS_CHECK_RETURN(tDecodeU8(decoder, &hasSaved));
    if (active > 1 || hasSaved > 1) return TSDB_CODE_INVALID_MSG;
    group.active = active != 0;
    group.hasSaved = hasSaved != 0;
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &group.savedOffset));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &group.consumerId));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &group.ownerEpoch));
    if (version >= 4) {
      TAOS_CHECK_RETURN(tDecodeI64(decoder, &group.lastCommitSeq));
    }
    if (taosArrayPush(state->groups, &group) == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (version >= 2) {
    uint8_t revoked = 0;
    TAOS_CHECK_RETURN(tDecodeU8(decoder, &revoked));
    if (revoked > 1) return TSDB_CODE_INVALID_MSG;
    state->revoked = revoked != 0;
  }
  if (version >= 3) {
    int32_t stagedCount = 0;
    TAOS_CHECK_RETURN(tDecodeI32(decoder, &stagedCount));
    if (stagedCount < 0 || decoder->pos > decoder->size ||
        (uint32_t)stagedCount > (decoder->size - decoder->pos) / MND_CQ_STAGED_MIN_BYTES ||
        stagedCount > INT32_MAX / sizeof(SCqStagedGroup)) {
      return TSDB_CODE_INVALID_MSG;
    }
    if (stagedCount > 0) {
      state->stagedGroups = taosArrayInit(stagedCount, sizeof(SCqStagedGroup));
      if (state->stagedGroups == NULL) return TSDB_CODE_OUT_OF_MEMORY;
    }
    for (int32_t index = 0; index < stagedCount; ++index) {
      SCqStagedGroup staged = {0};
      TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, staged.group, sizeof(staged.group)));
      TAOS_CHECK_RETURN(tDecodeI64(decoder, &staged.consumerId));
      TAOS_CHECK_RETURN(tDecodeI64(decoder, &staged.ownerEpoch));
      TAOS_CHECK_RETURN(tDecodeI64(decoder, &staged.opId));
      if (taosArrayPush(state->stagedGroups, &staged) == NULL) return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  if (!tDecodeIsEnd(decoder)) return TSDB_CODE_INVALID_MSG;
  tEndDecode(decoder);
  if (!tDecodeIsEnd(decoder)) return TSDB_CODE_INVALID_MSG;
  return mndCqValidateState(state);
}

SSdbRow *mndCqStateActionDecode(SSdbRaw *raw) {
  if (raw == NULL || raw->type != SDB_CQ_TOPIC_STATE || raw->dataLen <= 0 || raw->dataLen > SDB_CQ_MAX_RAW_BYTES) {
    terrno = TSDB_CODE_INVALID_MSG;
    return NULL;
  }
  if (raw->sver < 1 || raw->sver > MND_CQ_STATE_VERSION) {
    terrno = TSDB_CODE_SDB_INVALID_DATA_VER;
    return NULL;
  }
  SSdbRow *row = sdbAllocRow(sizeof(SCqTopicState));
  if (row == NULL) return NULL;
  SCqTopicState *state = sdbGetRowObj(row);
  SDecoder decoder = {0};
  tDecoderInit(&decoder, raw->pData, raw->dataLen);
  int32_t code = mndCqDecodeState(&decoder, state, raw->sver);
  tDecoderClear(&decoder);
  if (code != 0) {
    mndCqDestroyState(state);
    taosMemoryFree(row);
    terrno = code;
    mError("CQ state decode failed, bytes:%d, code:%s", raw->dataLen, tstrerror(code));
    return NULL;
  }
  mDebug("CQ instance:%" PRId64 " decoded state version:%" PRId64, state->instanceId, state->stateVersion);
  return row;
}

static int32_t mndCqStateActionInsert(SSdb *sdb, SCqTopicState *state) {
  return mndCqValidateState(state);
}

static int32_t mndCqStateActionDelete(SSdb *sdb, SCqTopicState *state, bool callFunc) {
  mndCqDestroyState(state);
  return 0;
}

static bool mndCqStateContentsEqual(const SCqTopicState *current, const SCqTopicState *next) {
  int32_t count = taosArrayGetSize(current->groups);
  int32_t stagedCount = taosArrayGetSize(current->stagedGroups);
  if (current->revoked != next->revoked || current->nextOwnerEpoch != next->nextOwnerEpoch ||
      count != taosArrayGetSize(next->groups) || stagedCount != taosArrayGetSize(next->stagedGroups)) {
    return false;
  }
  for (int32_t index = 0; index < count; ++index) {
    const SCqGroupState *left = taosArrayGet(current->groups, index);
    const SCqGroupState *right = taosArrayGet(next->groups, index);
    if (strcmp(left->group, right->group) != 0 || left->active != right->active ||
        left->hasSaved != right->hasSaved || left->savedOffset != right->savedOffset ||
        left->consumerId != right->consumerId || left->ownerEpoch != right->ownerEpoch ||
        left->lastCommitSeq != right->lastCommitSeq) {
      return false;
    }
  }
  for (int32_t index = 0; index < stagedCount; ++index) {
    const SCqStagedGroup *left = taosArrayGet(current->stagedGroups, index);
    const SCqStagedGroup *right = taosArrayGet(next->stagedGroups, index);
    if (strcmp(left->group, right->group) != 0 || left->consumerId != right->consumerId ||
        left->ownerEpoch != right->ownerEpoch || left->opId != right->opId) {
      return false;
    }
  }
  return true;
}

static int32_t mndCqStateActionUpdate(SSdb *sdb, SCqTopicState *current, SCqTopicState *next) {
  TAOS_CHECK_RETURN(mndCqValidateState(next));
  taosWLockLatch(&current->lock);
  if (current->instanceId != next->instanceId || current->topicUid != next->topicUid ||
      strcmp(current->topic, next->topic) != 0 || next->stateVersion < current->stateVersion ||
      next->nextOwnerEpoch < current->nextOwnerEpoch ||
      (current->revoked && !next->revoked) ||
      (next->stateVersion == current->stateVersion && !mndCqStateContentsEqual(current, next))) {
    taosWUnLockLatch(&current->lock);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  SCqTopicState previous = *current;
  memcpy(current, next, offsetof(SCqTopicState, lock));
  *next = previous;
  taosWUnLockLatch(&current->lock);
  mDebug("CQ instance:%" PRId64 " published state version:%" PRId64, current->instanceId, current->stateVersion);
  return 0;
}

static int32_t mndCqClassifyFileVersion(const SSdb *pSdb, const SSdbRaw *pRaw,
                                        int32_t *fileVersion) {
  (void)pSdb;
  if (pRaw == NULL || fileVersion == NULL) return TSDB_CODE_INVALID_MSG;
  *fileVersion = SDB_FILE_VERSION_CURRENT;
  return 0;
}

int32_t mndInitCq(SMnode *mnode) {
  if (mnode == NULL || mnode->pSdb == NULL) return TSDB_CODE_INVALID_PARA;
  if (!gCqReportReady) {
    if (taosThreadMutexInit(&gCqReportLock, NULL) != 0) {
      return terrno;
    }
    gCqReportHash =
        taosHashInit(32, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (gCqReportHash == NULL) {
      (void)taosThreadMutexDestroy(&gCqReportLock);
      return terrno;
    }
    gCqReportReady = true;
  }
  SSdbTable table = {
      .sdbType = SDB_CQ_TOPIC_STATE,
      .keyType = SDB_KEY_INT64,
      .encodeFp = (SdbEncodeFp)mndCqStateActionEncode,
      .decodeFp = (SdbDecodeFp)mndCqStateActionDecode,
      .insertFp = (SdbInsertFp)mndCqStateActionInsert,
      .updateFp = (SdbUpdateFp)mndCqStateActionUpdate,
      .deleteFp = (SdbDeleteFp)mndCqStateActionDelete,
      .classifyFileVersionFp = mndCqClassifyFileVersion,
  };
  mDebug("CQ registering topic state table");
  int32_t code = qInitKeywordsTable();
  if (code != 0) return code;
  code = sdbSetTable(mnode->pSdb, table);
  if (code == 0) {
    code = mndCqRegisterSubscriptionTables(mnode);
  }
  if (code == 0) {
    mndSetMsgHandle(mnode, TDMT_MND_CQ_CREATE, mndProcessCqCreateReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_GET_DEFINITION, mndProcessCqGetDefinitionReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_CAPABILITY, mndProcessCqCapabilityReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_SUBSCRIBE_PREPARE, mndProcessCqSubscribePrepareReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_SUBSCRIBE_CONFIRM, mndProcessCqSubscribeConfirmReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_SUBSCRIBE_STATUS, mndProcessCqSubscribeStatusReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_SUBSCRIBE_ABORT, mndProcessCqSubscribeAbortReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_EXPIRE_TIMER, mndProcessCqExpireTimer);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_POSITION, mndProcessCqPositionReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_COMMIT, mndProcessCqCommitReq);
    mndSetMsgHandle(mnode, TDMT_MND_CQ_SEEK_TOPIC, mndProcessCqSeekTopicReq);
  }
  return code;
}

void mndCleanupCq(SMnode *mnode) {
  mndCqCleanupSubscriptions(mnode);
  if (gCqReportReady) {
    taosHashCleanup(gCqReportHash);
    gCqReportHash = NULL;
    (void)taosThreadMutexDestroy(&gCqReportLock);
    gCqReportReady = false;
  }
}

static uint64_t mndCqCapabilities(void) {
  uint64_t capabilities = CQ_CAPABILITY_DEFINITION | CQ_CAPABILITY_PERSISTENT_CREATE |
                          CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_POSITION |
                          CQ_CAPABILITY_COMMIT | CQ_CAPABILITY_SEEK;
#ifdef TD_ENTERPRISE
  capabilities |= CQ_CAPABILITY_SOURCE_BINDING;
#endif
  return capabilities;
}

#ifdef TD_ENTERPRISE
static int32_t mndCqValidateExternalBinding(const SRealTableNode *table, const SParseContext *parseContext,
                                            const SCqSourceBinding *binding, void *context) {
  SMnode *mnode = context;
  if (mnode == NULL || table == NULL || parseContext == NULL || binding == NULL ||
      binding->sourceName[0] == '\0') {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  SExtSourceObj *source = mndAcquireExtSource(mnode, binding->sourceName);
  if (source == NULL) return TSDB_CODE_TMQ_CQ_STALE_STATE;

  int32_t code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  taosRLockLatch(&source->lock);
  const int8_t segments = table->numPathSegments;
  if (source->sourceInstanceId == binding->sourceInstanceId && segments >= 1 && segments <= 4) {
    const bool useContext = strcasecmp(parseContext->currentExtSource, binding->sourceName) == 0;
    const char *database = NULL;
    const char *schema = NULL;
    if (segments == 4 && source->type != EXT_SOURCE_SQLSERVER) {
      code = TSDB_CODE_PAR_SYNTAX_ERROR;
    } else {
      switch ((EExtSourceType)source->type) {
        case EXT_SOURCE_SQLSERVER: {
          const char *defaultDatabase =
              useContext && parseContext->currentExtNs1[0] != '\0' ? parseContext->currentExtNs1
                                                                   : source->defaultDatabase;
          const char *defaultSchema =
              useContext && parseContext->currentExtNs2[0] != '\0' ? parseContext->currentExtNs2
                                                                   : source->defaultSchema;
          database = segments == 4 ? table->extSeg[1] : defaultDatabase;
          schema = segments == 4 ? table->extSeg[2] : segments == 3 ? table->extSeg[1] : defaultSchema;
          break;
        }
        case EXT_SOURCE_POSTGRESQL:
          database = source->defaultDatabase;
          schema = segments == 3 ? table->extSeg[1]
                                 : source->defaultSchema[0] != '\0' ? source->defaultSchema
                                 : useContext ? parseContext->currentExtNs1
                                              : source->defaultSchema;
          break;
        case EXT_SOURCE_ORACLE:
          database = "";
          schema = segments == 3 ? table->extSeg[1]
                                 : useContext && parseContext->currentExtNs1[0] != '\0'
                                       ? parseContext->currentExtNs1
                                       : source->defaultSchema;
          break;
        case EXT_SOURCE_MYSQL:
        case EXT_SOURCE_INFLUXDB:
          database = segments == 3 ? table->extSeg[1]
                                   : source->defaultDatabase[0] != '\0'
                                         ? source->defaultDatabase
                                         : useContext ? parseContext->currentExtNs1 : source->defaultDatabase;
          schema = "";
          break;
        default:
          database = NULL;
          schema = NULL;
          break;
      }
      if (database != NULL && schema != NULL && strcmp(database, binding->database) == 0 &&
          strcmp(schema, binding->schema) == 0) {
        code = TSDB_CODE_SUCCESS;
      }
    }
    mDebug("CQ external namespace validation, source:%s, type:%d, segments:%d, database:%s, schema:%s, "
           "binding database:%s, binding schema:%s, result:%s",
           binding->sourceName, source->type, segments, database == NULL ? "" : database,
           schema == NULL ? "" : schema, binding->database, binding->schema, tstrerror(code));
  }
  taosRUnLockLatch(&source->lock);
  mndReleaseExtSource(mnode, source);
  return code;
}
#endif

int32_t mndCqGetTopicPrivilegeScope(const SMqTopicObj *topic, SCqTopicPrivilegeScope *scope) {
  if (topic == NULL || scope == NULL) return TSDB_CODE_INVALID_PARA;
  const char *separator = strchr(topic->name, '.');
  if (separator == NULL || separator == topic->name || separator[1] == '\0' ||
      strlen(separator + 1) >= sizeof(scope->topic) || strchr(separator + 1, '*') != NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  char accountDatabase[TSDB_DB_FNAME_LEN] = {0};
  size_t accountLength = separator - topic->name;
  if (accountLength >= TSDB_ACCT_ID_LEN) return TSDB_CODE_INVALID_MSG;
  memcpy(accountDatabase, topic->name, accountLength);
  tstrncpy(accountDatabase + accountLength, ".*", sizeof(accountDatabase) - accountLength);
  SName name = {0};
  TAOS_CHECK_RETURN(tNameFromString(&name, accountDatabase, T_NAME_ACCT | T_NAME_DB));
  memset(scope, 0, sizeof(*scope));
  scope->accountId = name.acctId;
  tstrncpy(scope->topic, separator + 1, sizeof(scope->topic));
  const char *database = topic->subType == TOPIC_SUB_TYPE__CQ && topic->cqDefinition != NULL
                             ? topic->cqDefinition->ownerDb : topic->db;
  scope->hasOwnerDb = database[0] != '\0';
  if (scope->hasOwnerDb) {
    SName owner = {0};
    TAOS_CHECK_RETURN(tNameFromString(&owner, database, T_NAME_ACCT | T_NAME_DB));
    if (owner.acctId != name.acctId || owner.dbname[0] == '\0' || strchr(owner.dbname, '*') != NULL) {
      return TSDB_CODE_INVALID_MSG;
    }
    tstrncpy(scope->database, database, sizeof(scope->database));
  } else {
    snprintf(scope->database, sizeof(scope->database), "%d.*", name.acctId);
  }
  return 0;
}

static int32_t mndCqAcquireUser(SRpcMsg *request, SUserObj **user) {
  SMnode *mnode = request->info.node;
  TAOS_CHECK_RETURN(mndAcquireUser(mnode, RPC_MSG_USER(request), user));
  if (!(*user)->enable) return TSDB_CODE_MND_USER_DISABLED;
#ifdef TD_ENTERPRISE
  return mndCheckDbPrivilege(mnode, RPC_MSG_USER(request), RPC_MSG_TOKEN(request), MND_OPER_USE_DB, NULL);
#else
  return 0;
#endif
}

int32_t mndCqCheckTopicPrivilege(SRpcMsg *request, const SMqTopicObj *topic, EPrivType privilege) {
  SMnode *mnode = request->info.node;
  SUserObj *user = NULL;
  SCqTopicPrivilegeScope scope = {0};
  int32_t code = mndCqAcquireUser(request, &user);
  if (code == 0) code = mndCqGetTopicPrivilegeScope(topic, &scope);
  if (code == 0 && scope.accountId != user->acctId) code = TSDB_CODE_MND_NO_RIGHTS;
  if (code == 0 && scope.hasOwnerDb) {
    code = mndCheckDbPrivilegeByName(mnode, RPC_MSG_USER(request), RPC_MSG_TOKEN(request), MND_OPER_USE_DB,
                                     scope.database, false);
  }
#ifdef TD_ENTERPRISE
  if (code == 0) {
    code = mndCheckObjPrivilegeRecF(mnode, user, privilege, PRIV_OBJ_TOPIC, topic->ownerId,
                                     scope.database, scope.topic);
  }
#else
  if (code == 0) {
    code = mndCheckSysObjPrivilege(mnode, user, RPC_MSG_TOKEN(request), privilege, PRIV_OBJ_TOPIC,
                                    topic->ownerId, scope.database, scope.topic);
  }
#endif
  mndReleaseUser(mnode, user);
  return code;
}

int32_t mndCqAcquirePair(SMnode *mnode, const char *name, SMqTopicObj **topic, SCqTopicState **state) {
  *topic = NULL;
  *state = NULL;
  TAOS_CHECK_RETURN(mndAcquireTopic(mnode, name, topic));
  taosRLockLatch(&(*topic)->lock);
  int32_t code = (*topic)->subType != TOPIC_SUB_TYPE__CQ ? TSDB_CODE_TMQ_CQ_NOT_SUPPORTED : 0;
  if (code == 0) {
    *state = sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &(*topic)->instanceId);
    if (*state == NULL) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    } else {
      taosRLockLatch(&(*state)->lock);
      if ((*state)->revoked || (*state)->instanceId != (*topic)->instanceId || (*state)->topicUid != (*topic)->uid ||
          strcmp((*state)->topic, (*topic)->name) != 0) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      taosRUnLockLatch(&(*state)->lock);
    }
  }
  taosRUnLockLatch(&(*topic)->lock);
  if (code != 0) {
    sdbRelease(mnode->pSdb, *state);
    mndReleaseTopic(mnode, *topic);
    *state = NULL;
    *topic = NULL;
  }
  return code;
}

int32_t mndCqUpdateHeartbeatReports(SMnode *mnode, const SMqConsumerObj *consumer, const SArray *reports) {
  if (mnode == NULL || consumer == NULL || reports == NULL) return 0;

  int32_t reportCount = taosArrayGetSize(reports);
  for (int32_t index = 0; index < reportCount; ++index) {
    const SCqHbReport *report = taosArrayGet(reports, index);
    if (report == NULL || report->consumerId != consumer->consumerId || report->readOffset <= 0 ||
        report->rows < 0 || report->reportSeq <= 0 || report->instanceId <= 0 || report->ownerEpoch <= 0) {
      mDebug("CQ heartbeat report ignored, consumer:0x%" PRIx64 ", invalid report", consumer->consumerId);
      continue;
    }

    SMqTopicObj *topic = NULL;
    SCqTopicState *state = NULL;
    int32_t code = mndCqAcquirePair(mnode, report->topic, &topic, &state);
    if (code != 0) {
      mDebug("CQ heartbeat report ignored, consumer:0x%" PRIx64 ", topic:%s, code:%s", consumer->consumerId,
             report->topic, tstrerror(code));
      continue;
    }

    int32_t precision = topic->cqDefinition == NULL ? -1 : topic->cqDefinition->precision;
    bool valid = false;
    taosRLockLatch(&state->lock);
    SCqGroupState *group = mndCqFindGroup(state, consumer->cgroup);
    valid = group != NULL && group->active && group->consumerId == consumer->consumerId &&
            group->ownerEpoch == report->ownerEpoch && state->instanceId == report->instanceId &&
            precision == report->precision;
    taosRUnLockLatch(&state->lock);

    if (valid && gCqReportReady) {
      char key[TSDB_CGROUP_LEN + 32] = {0};
      mndCqBuildReportKey(report->instanceId, consumer->cgroup, key, sizeof(key));
      (void)taosThreadMutexLock(&gCqReportLock);
      const SCqHbReport *current = taosHashGet(gCqReportHash, key, strlen(key));
      if (current == NULL || (report->reportSeq > current->reportSeq && report->rows >= current->rows)) {
        code = taosHashPut(gCqReportHash, key, strlen(key), report, sizeof(*report));
        mDebug("CQ heartbeat report updated, consumer:0x%" PRIx64 ", topic:%s, group:%s, offset:%" PRId64
               ", rows:%" PRId64 ", reportSeq:%" PRId64,
               consumer->consumerId, report->topic, consumer->cgroup, report->readOffset, report->rows,
               report->reportSeq);
      } else {
        code = 0;
        mDebug("CQ heartbeat report ignored, consumer:0x%" PRIx64 ", topic:%s, reportSeq:%" PRId64,
               consumer->consumerId, report->topic, report->reportSeq);
      }
      (void)taosThreadMutexUnlock(&gCqReportLock);
      if (code != 0) {
        mWarn("CQ heartbeat report update failed, consumer:0x%" PRIx64 ", topic:%s, code:%s",
              consumer->consumerId, report->topic, tstrerror(code));
      }
    } else {
      mDebug("CQ heartbeat report ignored, consumer:0x%" PRIx64 ", topic:%s, instance:%" PRId64
             ", owner:%" PRId64 ", reportSeq:%" PRId64,
             consumer->consumerId, report->topic, report->instanceId, report->ownerEpoch, report->reportSeq);
    }
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topic);
  }
  return 0;
}

int32_t mndCqBeginTopicTransaction(SRpcMsg *request, const char *name, STrans **transaction,
                                    SMqTopicObj **topic, SCqTopicState **state) {
  if (request == NULL || name == NULL || transaction == NULL || topic == NULL || state == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *topic = NULL;
  *state = NULL;
  SMnode *mnode = request->info.node;
  *transaction = mndTransCreate(mnode, TRN_POLICY_RETRY, TRN_CONFLICT_DB_INSIDE, request, "cq-state");
  if (*transaction == NULL) return terrno;
  mndTransSetDbName(*transaction, NULL, name);
  int32_t code = mndTransCheckConflict(mnode, *transaction);
  if (code == 0) code = mndCqAcquirePair(mnode, name, topic, state);
  mDebug("CQ topic:%s, transaction:%d, current state lookup:%s", name, (*transaction)->id, tstrerror(code));
  return code;
}

static int32_t mndCqAppendRaw(STrans *transaction, SSdbRaw *raw, ESdbStatus status) {
  if (raw == NULL) return terrno;
  int32_t code = sdbSetRawStatus(raw, status);
  if (code == 0) code = mndTransAppendCommitlog(transaction, raw);
  if (code != 0) sdbFreeRaw(raw);
  return code;
}

static int32_t mndCqMapLocalTableMetaError(int32_t code) {
  if (code == TSDB_CODE_TMQ_CQ_STALE_STATE || code == TSDB_CODE_PAR_TABLE_NOT_EXIST ||
      code == TSDB_CODE_TDB_TABLE_NOT_EXIST || code == TSDB_CODE_VND_HASH_MISMATCH) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return code;
}

static int32_t mndCqSendTableMetaReq(SMnode *mnode, SEpSet *epSet, SRpcMsg *req, SRpcMsg *rsp) {
#ifdef BUILD_TEST_SEAM
  if (gCqTableMetaRpc != NULL) {
    int32_t code = gCqTableMetaRpc(req, rsp, gCqTableMetaRpcContext);
    rpcFreeCont(req->pCont);
    req->pCont = NULL;
    return code;
  }
#endif
  return rpcSendRecvWithTimeout(mnode->msgCb.clientRpc, epSet, req, rsp, NULL, tsStatusSRTimeoutMs);
}

static int32_t mndCqValidateLocalTableBinding(SMnode *mnode, const SCqSourceBinding *binding,
                                              SSHashObj *pDbVgroups, int64_t *ownerId) {
  if (mnode == NULL || binding == NULL || pDbVgroups == NULL || ownerId == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  char dbFName[TSDB_DB_FNAME_LEN] = {0};
  char tbName[TSDB_TABLE_NAME_LEN] = {0};
  tstrncpy(dbFName, binding->database, sizeof(dbFName));
  tstrncpy(tbName, binding->table, sizeof(tbName));

  int32_t vgId = 0;
  int32_t code = mstGetTableVgId(pDbVgroups, dbFName, tbName, &vgId);
  if (code != 0 || vgId <= 0) return TSDB_CODE_TMQ_CQ_STALE_STATE;

  SEpSet epSet = mndGetVgroupEpsetById(mnode, vgId);
  if (epSet.numOfEps <= 0 || epSet.inUse < 0 || epSet.inUse >= epSet.numOfEps) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  STableInfoReq infoReq = {0};
  infoReq.header.vgId = vgId;
  infoReq.option = REQ_OPT_TBNAME;
  tstrncpy(infoReq.dbFName, dbFName, sizeof(infoReq.dbFName));
  tstrncpy(infoReq.tbName, tbName, sizeof(infoReq.tbName));
  int32_t reqLen = tSerializeSTableInfoReq(NULL, 0, &infoReq);
  if (reqLen <= 0) return reqLen < 0 ? reqLen : TSDB_CODE_INVALID_MSG;

  SRpcMsg req = {.msgType = TDMT_VND_TABLE_META, .contLen = reqLen, .pCont = rpcMallocCont(reqLen)};
  if (req.pCont == NULL) return terrno;
  if (tSerializeSTableInfoReq(req.pCont, reqLen, &infoReq) != reqLen) {
    rpcFreeCont(req.pCont);
    return TSDB_CODE_INVALID_MSG;
  }

  SRpcMsg rsp = {0};
  code = mndCqSendTableMetaReq(mnode, &epSet, &req, &rsp);
  if (code == 0) code = rsp.code;

  STableMetaRsp meta = {0};
  if (code == 0) {
    if (rsp.pCont == NULL || rsp.contLen <= 0) {
      code = TSDB_CODE_INVALID_MSG;
    } else {
      code = tDeserializeSTableMetaRsp(rsp.pCont, rsp.contLen, &meta);
    }
  }
  if (rsp.pCont != NULL) rpcFreeCont(rsp.pCont);

  if (code == 0) {
    const bool childType = binding->tableType == TSDB_CHILD_TABLE || binding->tableType == TSDB_VIRTUAL_CHILD_TABLE;
    if (meta.tableType != binding->tableType || meta.dbId != binding->dbUid ||
        (int64_t)meta.tuid != binding->tableUid ||
        (childType ? (int64_t)meta.suid != binding->suid : meta.suid != 0)) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    } else {
      *ownerId = meta.ownerId;
    }
  }
  tFreeSTableMetaRsp(&meta);

  if (code != 0) {
    int32_t returnCode = mndCqMapLocalTableMetaError(code);
    mWarn("CQ local source binding validation failed, db:%s table:%s code:%s, return:%s", binding->database,
          binding->table, tstrerror(code), tstrerror(returnCode));
    return returnCode;
  }
  return 0;
}

static int32_t mndCqValidateSources(SRpcMsg *request, const SCqDefinition *definition, SUserObj *user) {
  SMnode *mnode = request->info.node;
  validateCqExternalBindingFn validateExternal = NULL;
  void *context = NULL;
#ifdef TD_ENTERPRISE
  validateExternal = mndCqValidateExternalBinding;
  context = mnode;
#endif
  SSHashObj *pDbVgroups = NULL;
  int32_t code = qValidateCqSourceBindings(definition, definition->querySql, definition->creationDb, user->acctId,
                                           0, validateExternal, context);
  if (code != 0) return code;
  for (int32_t index = 0; index < taosArrayGetSize(definition->databaseDependencies); ++index) {
    const SCqDatabaseDependency *dependency = taosArrayGet(definition->databaseDependencies, index);
    SName databaseName = {0};
    code = tNameFromString(&databaseName, dependency->database, T_NAME_ACCT | T_NAME_DB);
    if (code != 0) goto _exit;
    if (databaseName.acctId != user->acctId) {
      code = TSDB_CODE_MND_NO_RIGHTS;
      goto _exit;
    }
    SDbObj *database = mndAcquireDb(mnode, dependency->database);
    if (database == NULL) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
    code = database->uid == dependency->dbUid ? 0 : TSDB_CODE_TMQ_CQ_STALE_STATE;
    if (code == 0) code = mndCheckDbPrivilege(mnode, RPC_MSG_USER(request), RPC_MSG_TOKEN(request), MND_OPER_USE_DB,
                                               database);
    mndReleaseDb(mnode, database);
    if (code != 0) goto _exit;
  }
  for (int32_t index = 0; index < taosArrayGetSize(definition->sourceBindings); ++index) {
    const SCqSourceBinding *binding = taosArrayGet(definition->sourceBindings, index);
    int64_t ownerId = 0;
    if (binding->sourceKind == CQ_SOURCE_EXTERNAL_TABLE) {
#ifdef TD_ENTERPRISE
      SExtSourceObj *source = mndAcquireExtSource(mnode, binding->sourceName);
      if (source == NULL) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
      taosRLockLatch(&source->lock);
      bool matches = source->sourceInstanceId == binding->sourceInstanceId;
      taosRUnLockLatch(&source->lock);
      mndReleaseExtSource(mnode, source);
      if (!matches) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
      continue;
#else
      code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
      goto _exit;
#endif
    }
    if (binding->sourceKind == CQ_SOURCE_SYSTEM_TABLE) {
      SName databaseName = {0};
      code = tNameFromString(&databaseName, binding->database, T_NAME_ACCT | T_NAME_DB);
      if (code != 0) goto _exit;
      const SSysTableMeta *metadata = getSysTableMeta(databaseName.dbname, binding->table);
      if (databaseName.acctId != user->acctId || metadata == NULL || binding->tableType != TSDB_SYSTEM_TABLE) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
      if (metadata->sysInfo && !user->sysInfo && !user->superUser) {
        code = TSDB_CODE_MND_NO_RIGHTS;
        goto _exit;
      }
#ifdef TD_ENTERPRISE
      EPrivType privilege;
      bool information = strcmp(databaseName.dbname, TSDB_INFORMATION_SCHEMA_DB) == 0;
      switch (metadata->privCat) {
        case PRIV_CAT_BASIC:
          privilege = information ? PRIV_INFO_SCHEMA_READ_BASIC : PRIV_PERF_SCHEMA_READ_BASIC;
          break;
        case PRIV_CAT_PRIVILEGED:
          privilege = information ? PRIV_INFO_SCHEMA_READ_PRIVILEGED : PRIV_PERF_SCHEMA_READ_PRIVILEGED;
          break;
        case PRIV_CAT_SECURITY: privilege = PRIV_INFO_SCHEMA_READ_SEC; break;
        case PRIV_CAT_AUDIT: privilege = PRIV_INFO_SCHEMA_READ_AUDIT; break;
        default:
          code = TSDB_CODE_TMQ_CQ_STALE_STATE;
          goto _exit;
      }
      code = mndCheckSysObjPrivilege(mnode, user, RPC_MSG_TOKEN(request), privilege, PRIV_OBJ_NONE, 0, NULL, NULL);
      if (code != 0) goto _exit;
#endif
      continue;
    }
    char fullName[TSDB_TABLE_FNAME_LEN] = {0};
    snprintf(fullName, sizeof(fullName), "%s.%s", binding->database, binding->table);
    if (binding->sourceKind == CQ_SOURCE_LOCAL_VIEW) {
#ifdef TD_ENTERPRISE
      SViewObj *view = mndAcquireView(mnode, fullName);
      if (view == NULL) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
      taosRLockLatch(&view->lock);
      bool matches = view->viewId == binding->tableUid && view->dbId == binding->dbUid;
      ownerId = view->ownerId;
      if (matches) {
        code = qValidateCqSourceBindings(definition, view->querySql, view->dbFName, user->acctId,
                                         binding->bindingId, validateExternal, context);
      }
      taosRUnLockLatch(&view->lock);
      mndReleaseView(mnode, view);
      if (!matches) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      if (code != 0) goto _exit;
#else
      code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
      goto _exit;
#endif
    } else if (binding->tableType == TSDB_SUPER_TABLE) {
      SStbObj *stable = mndAcquireStb(mnode, fullName);
      if (stable == NULL) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
      taosRLockLatch(&stable->lock);
      bool matches = stable->uid == binding->tableUid && stable->dbUid == binding->dbUid;
      ownerId = stable->ownerId;
      taosRUnLockLatch(&stable->lock);
      mndReleaseStb(mnode, stable);
      if (!matches) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
    } else {
      const int8_t tableType = binding->tableType;
      const bool childType = tableType == TSDB_CHILD_TABLE || tableType == TSDB_VIRTUAL_CHILD_TABLE;
      const bool normalType = tableType == TSDB_NORMAL_TABLE || tableType == TSDB_VIRTUAL_NORMAL_TABLE;
      if (binding->sourceKind != CQ_SOURCE_LOCAL_TABLE || (!childType && !normalType) || binding->tableUid <= 0 ||
          binding->dbUid <= 0 || (childType && binding->suid <= 0) || (normalType && binding->suid != 0)) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _exit;
      }
      if (pDbVgroups == NULL) {
        code = mstBuildDBVgroupsMap(mnode, &pDbVgroups);
        if (code != 0) goto _exit;
      }
      code = mndCqValidateLocalTableBinding(mnode, binding, pDbVgroups, &ownerId);
      if (code != 0) goto _exit;
    }
    EPrivObjType objectType = binding->sourceKind == CQ_SOURCE_LOCAL_VIEW ? PRIV_OBJ_VIEW : PRIV_OBJ_TBL;
    EPrivType privilege = binding->sourceKind == CQ_SOURCE_LOCAL_VIEW ? PRIV_VIEW_SELECT : PRIV_TBL_SELECT;
    code = mndCheckObjPrivilegeRecF(mnode, user, privilege, objectType, ownerId, binding->database,
                                    binding->table);
    if (code != 0) goto _exit;
  }

_exit:
  if (pDbVgroups != NULL) mstDestroyDbVgroupsHash(pDbVgroups);
  return code;
}

int32_t mndProcessCqCreateReq(SRpcMsg *request) {
  SMnode *mnode = request->info.node;
  SCqCreateReq create = {0};
  SUserObj *user = NULL;
  STrans *transaction = NULL;
  SMqTopicObj *existing = NULL;
  SMqTopicObj topic = {0};
  SCqTopicState state = {0};
  timezone_t timezone = NULL;
  int32_t code = tDeserializeSCqCreateReq(request->pCont, request->contLen, &create);
  if (code != 0) goto _exit;
  code = mndCqAcquireUser(request, &user);
  if (code != 0) goto _exit;
  tstrncpy(topic.name, create.topic, sizeof(topic.name));
  topic.subType = TOPIC_SUB_TYPE__CQ;
  topic.cqDefinition = &create.definition;
  SCqTopicPrivilegeScope scope = {0};
  code = mndCqGetTopicPrivilegeScope(&topic, &scope);
  if (code != 0) goto _exit;
  if (scope.accountId != user->acctId) {
    code = TSDB_CODE_MND_NO_RIGHTS;
    goto _exit;
  }
  transaction = mndTransCreate(mnode, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, request, "create-cq");
  if (transaction == NULL) {
    code = terrno;
    goto _exit;
  }
  code = mndTransCheckConflict(mnode, transaction);
  if (code != 0) goto _exit;
  code = mndAcquireTopic(mnode, create.topic, &existing);
  if (code == 0) {
    code = create.ifNotExists ? 0 : TSDB_CODE_MND_TOPIC_ALREADY_EXIST;
    goto _exit;
  }
  if (code != TSDB_CODE_MND_TOPIC_NOT_EXIST) goto _exit;
  code = grantCheck(TSDB_GRANT_SUBSCRIPTION);
  if (code != 0) goto _exit;
  if (sdbGetSize(mnode->pSdb, SDB_TOPIC) >= tmqMaxTopicNum) {
    code = TSDB_CODE_TMQ_TOPIC_OUT_OF_RANGE;
    goto _exit;
  }
  timezone = tzalloc(create.definition.timezoneName);
  if (timezone == NULL) {
    code = TSDB_CODE_TMQ_CQ_INVALID_TIME;
    goto _exit;
  }
  code = cqValidateDefinition(&create.definition, timezone);
  if (code == 0) code = mndCqValidateSources(request, &create.definition, user);
  if (code != 0) goto _exit;
  int64_t databaseOwner = 0;
  if (scope.hasOwnerDb) {
    SDbObj *database = mndAcquireDb(mnode, scope.database);
    if (database == NULL) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
    databaseOwner = database->ownerId;
    mndReleaseDb(mnode, database);
  }
#ifdef TD_ENTERPRISE
  code = mndCheckObjPrivilegeRecF(mnode, user, PRIV_TOPIC_CREATE, PRIV_OBJ_DB, databaseOwner, scope.database, NULL);
#else
  code = mndCheckSysObjPrivilege(mnode, user, RPC_MSG_TOKEN(request), PRIV_TOPIC_CREATE, PRIV_OBJ_DB,
                                   databaseOwner, scope.database, NULL);
#endif
  if (code != 0) goto _exit;
  code = mndGenTxnId(mnode, &topic.instanceId);
  if (code != 0) goto _exit;
  topic.uid = topic.instanceId;
  topic.version = 1;
  topic.createTime = taosGetTimestampMs();
  topic.updateTime = topic.createTime;
  topic.ownerId = user->uid;
  tstrncpy(topic.createUser, user->user, sizeof(topic.createUser));
  tstrncpy(topic.db, create.definition.ownerDb, sizeof(topic.db));
  topic.dbUid = create.definition.ownerDbUid;
  topic.sql = create.auditSql != NULL ? create.auditSql : create.definition.querySql;
  if (create.auditSql == NULL) {
    mDebug("CQ topic:%s uses query SQL because optional audit SQL is absent", topic.name);
  }
  topic.sqlLen = strlen(topic.sql) + 1;
  code = mndCqInitState(&state, topic.instanceId, topic.name, topic.uid);
  if (code == 0) code = mndCqAppendRaw(transaction, mndCqStateActionEncode(&state), SDB_STATUS_READY);
  if (code == 0) code = mndCqAppendRaw(transaction, mndTopicActionEncode(&topic), SDB_STATUS_READY);
  if (code == 0) code = mndTransPrepare(mnode, transaction);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;
_exit:
  mDebug("CQ topic:%s, create instance:%" PRId64 ", result:%s", create.topic, topic.instanceId, tstrerror(code));
  if (timezone != NULL) tzfree(timezone);
  mndCqDestroyState(&state);
  mndReleaseTopic(mnode, existing);
  mndTransDrop(transaction);
  mndReleaseUser(mnode, user);
  tFreeSCqCreateReq(&create);
  return code;
}

int32_t mndProcessCqCapabilityReq(SRpcMsg *request) {
  SCqCapabilityReq query = {0};
  TAOS_CHECK_RETURN(tDeserializeSCqCapabilityReq(request->pCont, request->contLen, &query));
  SUserObj *user = NULL;
  int32_t userCode = mndCqAcquireUser(request, &user);
  mndReleaseUser(request->info.node, user);
  if (userCode != 0) return userCode;
  SCqCapabilityRsp response = {.protocolVersion = CQ_PROTOCOL_VERSION, .capabilities = mndCqCapabilities()};
  if ((query.requiredCapabilities & ~response.capabilities) != 0) return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  int32_t length = tSerializeSCqCapabilityRsp(NULL, 0, &response);
  if (length < 0) return length;
  void *buffer = rpcMallocCont(length);
  if (buffer == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  int32_t code = tSerializeSCqCapabilityRsp(buffer, length, &response);
  if (code < 0) {
    rpcFreeCont(buffer);
    return code;
  }
  request->info.rsp = buffer;
  request->info.rspLen = length;
  mDebug("CQ capability response:%" PRIu64, response.capabilities);
  return 0;
}

int32_t mndProcessCqGetDefinitionReq(SRpcMsg *request) {
  SMnode *mnode = request->info.node;
  SCqGetDefinitionReq query = {0};
  TAOS_CHECK_RETURN(tDeserializeSCqGetDefinitionReq(request->pCont, request->contLen, &query));
  if ((query.requiredCapabilities & ~mndCqCapabilities()) != 0) return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  SMqTopicObj *topic = NULL;
  SCqTopicState *state = NULL;
  SCqGetDefinitionRsp response = {.protocolVersion = CQ_PROTOCOL_VERSION};
  int32_t code = mndCqAcquirePair(mnode, query.topic, &topic, &state);
  if (code != 0) return code;
  taosRLockLatch(&topic->lock);
  EPrivType privilege = query.purpose == CQ_DEFINITION_FOR_MANAGEMENT ? PRIV_CM_DROP : PRIV_CM_SUBSCRIBE;
  code = mndCqCheckTopicPrivilege(request, topic, privilege);
  if (code == 0) {
    response.topicType = topic->subType;
    response.topicUid = topic->uid;
    response.instanceId = topic->instanceId;
    code = cqCloneDefinition(topic->cqDefinition, &response.definition);
  }
  taosRUnLockLatch(&topic->lock);
  if (code == 0) {
    taosRLockLatch(&state->lock);
    if (state->revoked) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    taosRUnLockLatch(&state->lock);
  }
  if (code == 0) {
    int32_t length = tSerializeSCqGetDefinitionRsp(NULL, 0, &response);
    if (length < 0) code = length;
    else {
      void *buffer = rpcMallocCont(length);
      if (buffer == NULL) code = TSDB_CODE_OUT_OF_MEMORY;
      else {
        code = tSerializeSCqGetDefinitionRsp(buffer, length, &response);
        if (code < 0) rpcFreeCont(buffer);
        else {
          request->info.rsp = buffer;
          request->info.rspLen = length;
          code = 0;
        }
      }
    }
  }
  mDebug("CQ topic:%s, definition purpose:%d, result:%s", query.topic, query.purpose, tstrerror(code));
  tFreeSCqGetDefinitionRsp(&response);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topic);
  return code;
}

int32_t mndProcessCqCommitReq(SRpcMsg *request) {
  if (request == NULL || request->pCont == NULL || request->contLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SCqCommitReq commit = {0};
  TAOS_CHECK_RETURN(tDeserializeSCqCommitReq(request->pCont, request->contLen, &commit));
  if (commit.protocolVersion != CQ_PROTOCOL_VERSION) {
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  SCqMutation mutation = {
      .type = CQ_MUTATION_COMMIT,
      .instanceId = commit.instanceId,
      .consumerId = commit.consumerId,
      .ownerEpoch = commit.ownerEpoch,
      .precision = commit.precision,
      .offset = commit.offset,
      .requestSeq = commit.requestSeq,
  };
  tstrncpy(mutation.group, commit.cgroup, sizeof(mutation.group));
  int32_t code = mndCqCommitMutation(request, commit.topic, &mutation);
  mDebug("CQ commit topic:%s group:%s consumer:%" PRId64 " epoch:%" PRId64
         " precision:%d offset:%" PRId64 " request:%" PRId64 " result:%s",
         commit.topic, commit.cgroup, commit.consumerId, commit.ownerEpoch, commit.precision,
         commit.offset, commit.requestSeq, tstrerror(code));
  return code;
}

int32_t mndProcessCqSeekTopicReq(SRpcMsg *request) {
  if (request == NULL || request->pCont == NULL || request->contLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SCqSeekReq seek = {0};
  TAOS_CHECK_RETURN(tDeserializeSCqSeekReq(request->pCont, request->contLen, &seek));
  if (seek.protocolVersion != CQ_PROTOCOL_VERSION) {
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  SCqMutation mutation = {
      .type = CQ_MUTATION_SEEK_ALL,
      .instanceId = seek.instanceId,
      .precision = seek.precision,
      .offset = seek.offset,
  };
  int32_t code = mndCqCommitMutation(request, seek.topic, &mutation);
  mDebug("CQ seek topic:%s instance:%" PRId64 " precision:%d offset:%" PRId64 " result:%s",
         seek.topic, seek.instanceId, seek.precision, seek.offset, tstrerror(code));
  return code;
}

int32_t mndCqCommitMutation(SRpcMsg *request, const char *name, const SCqMutation *mutation) {
  if (request == NULL || mutation == NULL) return TSDB_CODE_INVALID_PARA;
  SMnode *mnode = request->info.node;
  STrans *transaction = NULL;
  SMqTopicObj *topic = NULL;
  SCqTopicState *state = NULL;
  SCqTopicState *next = NULL;
  int32_t code = mndCqBeginTopicTransaction(request, name, &transaction, &topic, &state);
  if (code == 0) {
    code = mndCqCheckTopicPrivilege(request, topic,
                                      mutation->type == CQ_MUTATION_SEEK_ALL ? PRIV_CM_DROP : PRIV_CM_SUBSCRIBE);
  }
  if (code == 0) {
    taosRLockLatch(&topic->lock);
    SCqTimeConfig config = {0};
    timezone_t timezone = tzalloc(topic->cqDefinition->timezoneName);
    code = timezone == NULL ? TSDB_CODE_TMQ_CQ_INVALID_TIME
                            : cqDefinitionToTimeConfig(topic->cqDefinition, timezone, &config);
    if (code == 0) {
      taosRLockLatch(&state->lock);
      code = mndCqApplyMutation(state, &config, mutation, &next);
      taosRUnLockLatch(&state->lock);
    }
    if (timezone != NULL) tzfree(timezone);
    taosRUnLockLatch(&topic->lock);
  }
  if (code == 0) code = mndCqAppendRaw(transaction, mndCqStateActionEncode(next), SDB_STATUS_READY);
  if (code == 0) code = mndTransPrepare(mnode, transaction);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;
  mndCqDestroyState(next);
  taosMemoryFree(next);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topic);
  mndTransDrop(transaction);
  return code;
}

static bool mndCqTopicHasPendingOp(SMnode *mnode, int64_t instanceId, const char *topicName) {
  void *iter = NULL;
  SCqSubscribeOp *op = NULL;
  bool found = false;
  while ((iter = sdbFetch(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, iter, (void **)&op)) != NULL) {
    if (op->stage == CQ_SUB_OP_PENDING) {
      const SArray *sets[] = {op->oldTopics, op->newTopics};
      for (int32_t s = 0; s < 2 && !found; ++s) {
        const SArray *topics = sets[s];
        for (int32_t i = 0; topics != NULL && i < taosArrayGetSize(topics); ++i) {
          const SCqTopicInstanceRef *ref = taosArrayGet(topics, i);
          if (ref != NULL && ref->topicType == CQ_SUB_TOPIC_CQ &&
              (ref->instanceId == instanceId || strcmp(ref->topic, topicName) == 0)) {
            found = true;
            break;
          }
        }
      }
    }
    sdbRelease(mnode->pSdb, op);
    op = NULL;
    if (found) {
      sdbCancelFetch(mnode->pSdb, iter);
      break;
    }
  }
  return found;
}

int32_t mndCqDropTopic(SRpcMsg *request, const SMDropTopicReq *drop) {
  SMnode *mnode = request->info.node;
  STrans *transaction = NULL;
  SMqTopicObj *topic = NULL;
  SCqTopicState *state = NULL;
  SCqTopicState *revoked = NULL;
  SArray *activeConsumers = taosArrayInit(4, sizeof(int64_t));
  if (activeConsumers == NULL) return terrno;
  int32_t code = mndCqBeginTopicTransaction(request, drop->name, &transaction, &topic, &state);
  if (code == 0) code = mndCqCheckTopicPrivilege(request, topic, PRIV_CM_DROP);
  if (code == 0 && mndCqTopicHasPendingOp(mnode, state->instanceId, topic->name)) {
    code = TSDB_CODE_MND_TOPIC_SUBSCRIBED;
  }
  if (code == 0) {
    taosRLockLatch(&state->lock);
    if (state->stagedGroups != NULL && taosArrayGetSize(state->stagedGroups) > 0) {
      code = TSDB_CODE_MND_TOPIC_SUBSCRIBED;
    }
    for (int32_t index = 0; code == 0 && index < taosArrayGetSize(state->groups); ++index) {
      const SCqGroupState *group = taosArrayGet(state->groups, index);
      if (!group->active || group->consumerId == 0) continue;
      if (!drop->force) {
        code = TSDB_CODE_MND_TOPIC_SUBSCRIBED;
        break;
      }
      bool exists = false;
      for (int32_t i = 0; i < taosArrayGetSize(activeConsumers); ++i) {
        const int64_t *consumerId = taosArrayGet(activeConsumers, i);
        if (consumerId != NULL && *consumerId == group->consumerId) {
          exists = true;
          break;
        }
      }
      if (!exists && taosArrayPush(activeConsumers, &group->consumerId) == NULL) {
        code = TSDB_CODE_OUT_OF_MEMORY;
        break;
      }
    }
    if (code == 0) code = mndCqCloneState(state, &revoked);
    taosRUnLockLatch(&state->lock);
  }
  if (code == 0 && revoked != NULL) {
    for (int32_t index = 0; index < taosArrayGetSize(revoked->groups); ++index) {
      const SCqGroupState *group = taosArrayGet(revoked->groups, index);
      mndCqClearHeartbeatReport(revoked->instanceId, group->group);
    }
  }
  if (code == 0 && revoked->stateVersion == INT64_MAX) code = TSDB_CODE_OUT_OF_RANGE;
  if (code == 0) {
    revoked->revoked = true;
    ++revoked->stateVersion;
    code = mndCqAppendRaw(transaction, mndCqStateActionEncode(revoked), SDB_STATUS_READY);
  }
  for (int32_t index = 0; code == 0 && index < taosArrayGetSize(activeConsumers); ++index) {
    const int64_t *consumerId = taosArrayGet(activeConsumers, index);
    if (consumerId == NULL || *consumerId == 0) continue;
    SMqConsumerObj *consumer = NULL;
    int32_t acquireCode = mndAcquireConsumer(mnode, *consumerId, &consumer);
    if (acquireCode == TSDB_CODE_MND_CONSUMER_NOT_EXIST) continue;
    if (acquireCode != 0) {
      code = acquireCode;
      break;
    }
    SMqConsumerObj *dropConsumer = NULL;
    code = tNewSMqConsumerObj(consumer->consumerId, consumer->cgroup, CONSUMER_CLEAR, NULL, NULL, &dropConsumer);
    if (code == 0) {
      code = mndSetConsumerDropLogsForCqTopic(mnode, transaction, dropConsumer, consumer, drop->name);
    }
    tDeleteSMqConsumerObj(dropConsumer);
    mndReleaseConsumer(mnode, consumer);
  }
  if (code == 0) {
    SCqTopicPrivilegeScope scope = {0};
    code = mndCqGetTopicPrivilegeScope(topic, &scope);
    char object[TSDB_DB_FNAME_LEN + TSDB_TOPIC_NAME_LEN] = {0};
    snprintf(object, sizeof(object), "%s.%s", scope.database, scope.topic);
    if (code == 0) code = mndUserRemoveTopic(mnode, transaction, object);
  }
  if (code == 0) code = mndCqAppendRaw(transaction, mndTopicActionEncode(topic), SDB_STATUS_DROPPED);
  if (code == 0) code = mndTransPrepare(mnode, transaction);
  if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;
  mDebug("CQ topic:%s, drop result:%s", drop->name, tstrerror(code));
  taosArrayDestroy(activeConsumers);
  mndCqDestroyState(revoked);
  taosMemoryFree(revoked);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topic);
  mndTransDrop(transaction);
  return code;
}

int32_t mndCqDropGroup(SRpcMsg *request, const SMDropCgroupReq *drop) {
  if (request == NULL || drop == NULL) return TSDB_CODE_INVALID_PARA;

  SMnode *mnode = request->info.node;
  STrans *transaction = NULL;
  SMqTopicObj *topic = NULL;
  SCqTopicState *state = NULL;
  SCqTopicState *next = NULL;
  SMqConsumerObj *consumer = NULL;
  SMqConsumerObj *dropConsumer = NULL;
  int32_t code = mndCqBeginTopicTransaction(request, drop->topic, &transaction, &topic, &state);
  if (code == 0) code = mndCqCheckTopicPrivilege(request, topic, PRIV_CM_DROP);

  bool missing = false;
  bool forceActive = false;
  int64_t ownerConsumerId = 0;
  if (code == 0) {
    taosRLockLatch(&state->lock);
    SCqGroupState *group = mndCqFindGroup(state, drop->cgroup);
    if (group == NULL) {
      missing = true;
    } else if (group->active && group->consumerId != 0) {
      if (!drop->force) {
        code = TSDB_CODE_MND_CGROUP_USED;
      } else {
        forceActive = true;
        ownerConsumerId = group->consumerId;
      }
    }
    if (code == 0 && !missing && !forceActive) code = mndCqCloneState(state, &next);
    taosRUnLockLatch(&state->lock);
  }

  if (code == 0 && missing) {
    code = drop->igNotExists ? 0 : TSDB_CODE_MND_SUBSCRIBE_NOT_EXIST;
  }
  if (code == 0 && forceActive) {
    code = mndAcquireConsumer(mnode, ownerConsumerId, &consumer);
    if (code == 0) {
      code = tNewSMqConsumerObj(consumer->consumerId, consumer->cgroup, CONSUMER_CLEAR, NULL, NULL,
                                &dropConsumer);
    }
    if (code == 0) {
      code = mndSetConsumerDropLogsForCqGroup(mnode, transaction, dropConsumer, consumer, drop->topic,
                                              drop->cgroup);
    }
    if (code == 0) code = mndTransPrepare(mnode, transaction);
  }
  if (code == 0 && next != NULL) {
    SCqGroupState *group = mndCqFindGroup(next, drop->cgroup);
    group->active = false;
    group->hasSaved = false;
    group->savedOffset = 0;
    group->consumerId = 0;
    group->ownerEpoch = 0;
    mndCqClearHeartbeatReport(next->instanceId, group->group);
    if (next->stateVersion == INT64_MAX) {
      code = TSDB_CODE_OUT_OF_RANGE;
    } else {
      ++next->stateVersion;
      code = mndCqAppendRaw(transaction, mndCqStateActionEncode(next), SDB_STATUS_READY);
    }
  }
  if (code == 0 && next != NULL) code = mndTransPrepare(mnode, transaction);
  if (code == 0 && (next != NULL || forceActive)) code = TSDB_CODE_ACTION_IN_PROGRESS;

  mDebug("CQ topic:%s group:%s drop result:%s", drop->topic, drop->cgroup, tstrerror(code));
  tDeleteSMqConsumerObj(dropConsumer);
  mndReleaseConsumer(mnode, consumer);
  mndCqDestroyState(next);
  taosMemoryFree(next);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topic);
  mndTransDrop(transaction);
  return code;
}
