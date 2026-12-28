#include <gtest/gtest.h>

#include <cstring>
#include <atomic>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "mndCq.h"
#include "mndTopic.h"
#include "tencrypt.h"
#include "tglobal.h"

extern "C" {
SSdbRaw *mndTopicActionEncode(SMqTopicObj *topic);
SSdbRow *mndTopicActionDecode(SSdbRaw *raw);
}

#ifdef CQ_TEST_ALLOC_STUB
#include "stub.h"

static std::atomic<int32_t> allocationFailureCountdown{-1};
static bool failAllocation() {
  int32_t remaining = allocationFailureCountdown.load();
  if (remaining < 0) return false;
  if (allocationFailureCountdown.fetch_sub(1) != 0) return false;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return true;
}

static Stub *allocationStub = nullptr;

static void *failCalloc(int64_t count, int64_t size) {
  if (failAllocation()) return nullptr;
  allocationStub->reset(taosMemCalloc);
  void *ptr = taosMemCalloc(count, size);
  allocationStub->set(taosMemCalloc, failCalloc);
  return ptr;
}

static void *failMalloc(int64_t size) {
  if (failAllocation()) return nullptr;
  allocationStub->reset(taosMemMalloc);
  void *ptr = taosMemMalloc(size);
  allocationStub->set(taosMemMalloc, failMalloc);
  return ptr;
}

static void *failRealloc(void *pointer, int64_t size) {
  if (failAllocation()) return nullptr;
  allocationStub->reset(taosMemRealloc);
  void *ptr = taosMemRealloc(pointer, size);
  allocationStub->set(taosMemRealloc, failRealloc);
  return ptr;
}

static void beginAllocationFailure(int32_t failureAt) {
  allocationFailureCountdown = failureAt;
  if (allocationStub == nullptr) {
    allocationStub = new Stub();
    allocationStub->set(taosMemCalloc, failCalloc);
    allocationStub->set(taosMemMalloc, failMalloc);
    allocationStub->set(taosMemRealloc, failRealloc);
  }
}

static void endAllocationFailure() {
  allocationFailureCountdown = -1;
  if (allocationStub != nullptr) {
    allocationStub->reset(taosMemCalloc);
    allocationStub->reset(taosMemMalloc);
    allocationStub->reset(taosMemRealloc);
    delete allocationStub;
    allocationStub = nullptr;
  }
}
#endif

namespace {

struct StateDeleter {
  void operator()(SCqTopicState *state) const {
    mndCqDestroyState(state);
    taosMemoryFree(state);
  }
};
using StateOwner = std::unique_ptr<SCqTopicState, StateDeleter>;
using RawOwner = std::unique_ptr<SSdbRaw, decltype(&sdbFreeRaw)>;

void releaseTopic(SMqTopicObj *topic) {
  mndDestroyTopic(topic);
}

struct TopicOwner {
  SMqTopicObj value{};
  ~TopicOwner() { releaseTopic(&value); }
};

struct TopicRowDeleter {
  void operator()(SSdbRow *row) const {
    if (row != nullptr) releaseTopic(static_cast<SMqTopicObj *>(sdbGetRowObj(row)));
    taosMemoryFree(row);
  }
};
using TopicRowOwner = std::unique_ptr<SSdbRow, TopicRowDeleter>;

struct StateRowDeleter {
  void operator()(SSdbRow *row) const {
    if (row != nullptr) mndCqDestroyState(static_cast<SCqTopicState *>(sdbGetRowObj(row)));
    taosMemoryFree(row);
  }
};
using StateRowOwner = std::unique_ptr<SSdbRow, StateRowDeleter>;

struct AcquiredObjectDeleter {
  SSdb *database;
  void operator()(void *object) const { sdbRelease(database, object); }
};

template <typename Object>
using AcquiredOwner = std::unique_ptr<Object, AcquiredObjectDeleter>;

SSdbRow *owningRow(void *object) {
  return reinterpret_cast<SSdbRow *>(static_cast<char *>(object) - sizeof(SSdbRow));
}

struct UpdateObserver {
  static UpdateObserver *active;
  SSdb *database;
  ESdbType type;
  SdbUpdateFp originalUpdate;
  SdbDeleteFp originalDelete;
  ESdbStatus observedStatus = SDB_STATUS_INIT;
  int32_t updateCalls = 0;
  int32_t deleteCalls = 0;
  int32_t failureCode = 0;
  int32_t failAllocationAt = -1;
  bool allocationFailed = false;

  UpdateObserver(SSdb *database, ESdbType type)
      : database(database), type(type), originalUpdate(database->updateFps[type]),
        originalDelete(database->deleteFps[type]) {
    EXPECT_EQ(active, nullptr);
    active = this;
    database->updateFps[type] = observeUpdate;
    database->deleteFps[type] = observeDelete;
  }

  ~UpdateObserver() {
    database->updateFps[type] = originalUpdate;
    database->deleteFps[type] = originalDelete;
    active = nullptr;
#ifdef CQ_TEST_ALLOC_STUB
    endAllocationFailure();
#endif
  }

  static int32_t observeUpdate(SSdb *database, void *current, void *next) {
    auto &observer = *active;
    ++observer.updateCalls;
    void *iterator = nullptr;
    void *object = nullptr;
    ESdbStatus status = SDB_STATUS_INIT;
    while ((iterator = sdbFetchAll(database, observer.type, iterator, &object, &status, false)) != nullptr) {
      if (object == current) observer.observedStatus = status;
      sdbReleaseLock(database, object, false);
    }
    if (observer.failureCode != 0) return observer.failureCode;
#ifdef CQ_TEST_ALLOC_STUB
    if (observer.failAllocationAt >= 0) {
      beginAllocationFailure(observer.failAllocationAt);
    }
#endif
    int32_t code = observer.originalUpdate(database, current, next);
#ifdef CQ_TEST_ALLOC_STUB
    observer.allocationFailed = observer.failAllocationAt >= 0 && allocationFailureCountdown < 0;
    if (observer.failAllocationAt >= 0) {
      endAllocationFailure();
    }
#endif
    return code;
  }

  static int32_t observeDelete(SSdb *database, void *object, bool callFunction) {
    ++active->deleteCalls;
    return active->originalDelete(database, object, callFunction);
  }
};

UpdateObserver *UpdateObserver::active = nullptr;

SCqTimeConfig makeConfig() {
  SCqTimeConfig config{};
  config.precision = TSDB_TIME_PRECISION_MILLI;
  config.start = 10;
  config.hasEnd = true;
  config.end = 100;
  config.intervalValue = 1;
  config.intervalUnit = 's';
  return config;
}

StateOwner makeState() {
  StateOwner state(static_cast<SCqTopicState *>(taosMemoryCalloc(1, sizeof(SCqTopicState))));
  EXPECT_EQ(mndCqInitState(state.get(), 7001, "0.cq_topic", 4001), 0);
  state->groups = taosArrayInit(2, sizeof(SCqGroupState));
  return state;
}

SCqMutation mutation(ECqMutationType type, const char *group = "group_a") {
  SCqMutation change{};
  change.type = type;
  change.instanceId = 7001;
  strcpy(change.group, group);
  change.precision = TSDB_TIME_PRECISION_MILLI;
  if (type == CQ_MUTATION_COMMIT) change.requestSeq = 1;
  return change;
}

SCqGroupState *groupAt(SCqTopicState *state, size_t index = 0) {
  return static_cast<SCqGroupState *>(taosArrayGet(state->groups, index));
}

int32_t applyChange(StateOwner &state, const SCqMutation &change, const SCqTimeConfig &config = makeConfig()) {
  SCqTopicState *next = nullptr;
  int32_t code = mndCqApplyMutation(state.get(), &config, &change, &next);
  if (code == 0) state.reset(next);
  else EXPECT_EQ(next, nullptr);
  return code;
}

void fillTopic(TopicOwner &topic, size_t sqlBytes = 64) {
  strcpy(topic.value.name, "0.cq_topic");
  strcpy(topic.value.createUser, "root");
  topic.value.uid = 4001;
  topic.value.instanceId = 7001;
  topic.value.subType = TOPIC_SUB_TYPE__CQ;
  topic.value.version = 1;
  topic.value.sql = taosStrdup("CREATE TOPIC cq_topic OPTIONS(type('cq'),start(10),interval(1s),delay(0)) AS SELECT 1");
  topic.value.sqlLen = strlen(topic.value.sql) + 1;
  topic.value.cqDefinition = static_cast<SCqDefinition *>(taosMemoryCalloc(1, sizeof(SCqDefinition)));
  cqInitDefinition(topic.value.cqDefinition);
  auto &definition = *topic.value.cqDefinition;
  definition.precision = TSDB_TIME_PRECISION_MILLI;
  definition.start = 10;
  definition.hasEnd = true;
  definition.end = 100;
  definition.intervalValue = 1;
  definition.intervalUnit = 's';
  strcpy(definition.timezoneName, "UTC");
  strcpy(definition.charset, "UTF-8");
  std::string sql = "SELECT now(), 'Exact Case' /* ";
  if (sqlBytes > sql.size() + 3) sql.append(sqlBytes - sql.size() - 3, 'x');
  sql += " */";
  definition.querySql = taosStrdup(sql.c_str());
}

TEST(CqStateMutation, activatesReleasesAndNeverReusesEpochAfterDrop) {
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);
  ASSERT_EQ(taosArrayGetSize(state->groups), 1);
  EXPECT_TRUE(groupAt(state.get())->active);
  EXPECT_FALSE(groupAt(state.get())->hasSaved);
  EXPECT_EQ(groupAt(state.get())->ownerEpoch, 1);
  EXPECT_EQ(state->nextOwnerEpoch, 2);

  auto commit = mutation(CQ_MUTATION_COMMIT);
  commit.consumerId = 91;
  commit.ownerEpoch = 1;
  commit.offset = 40;
  ASSERT_EQ(applyChange(state, commit), 0);
  auto release = mutation(CQ_MUTATION_RELEASE_GROUP);
  release.consumerId = 91;
  release.ownerEpoch = 1;
  ASSERT_EQ(applyChange(state, release), 0);
  EXPECT_TRUE(groupAt(state.get())->active);
  EXPECT_TRUE(groupAt(state.get())->hasSaved);
  EXPECT_EQ(groupAt(state.get())->savedOffset, 40);
  EXPECT_EQ(groupAt(state.get())->consumerId, 0);
  EXPECT_EQ(applyChange(state, commit), TSDB_CODE_TMQ_CQ_STALE_STATE);

  activate.consumerId = 92;
  ASSERT_EQ(applyChange(state, activate), 0);
  EXPECT_EQ(groupAt(state.get())->ownerEpoch, 2);
  EXPECT_EQ(groupAt(state.get())->savedOffset, 40);
  ASSERT_EQ(applyChange(state, mutation(CQ_MUTATION_DROP_GROUP)), 0);
  EXPECT_FALSE(groupAt(state.get())->active);
  EXPECT_FALSE(groupAt(state.get())->hasSaved);
  EXPECT_EQ(state->nextOwnerEpoch, 3);
  ASSERT_EQ(applyChange(state, activate), 0);
  EXPECT_EQ(groupAt(state.get())->ownerEpoch, 3);
  EXPECT_FALSE(groupAt(state.get())->hasSaved);
  EXPECT_EQ(applyChange(state, commit), TSDB_CODE_TMQ_CQ_STALE_STATE);
}

TEST(CqStateMutation, stagesAndClearsOperationOwnershipWithoutPublishing) {
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);

  auto stage = mutation(CQ_MUTATION_STAGE_GROUP, "group_b");
  stage.consumerId = 92;
  stage.ownerEpoch = 2;
  stage.opId = 801;
  ASSERT_EQ(applyChange(state, stage), 0);
  ASSERT_EQ(taosArrayGetSize(state->stagedGroups), 1);
  auto *staged = static_cast<SCqStagedGroup *>(taosArrayGet(state->stagedGroups, 0));
  EXPECT_STREQ(staged->group, "group_b");
  EXPECT_EQ(staged->consumerId, 92);
  EXPECT_EQ(staged->ownerEpoch, 2);
  EXPECT_EQ(staged->opId, 801);
  EXPECT_EQ(state->nextOwnerEpoch, 3);

  StateRowOwner row{mndCqStateActionDecode(mndCqStateActionEncode(state.get()))};
  ASSERT_NE(row.get(), nullptr);
  auto *decoded = static_cast<SCqTopicState *>(sdbGetRowObj(row.get()));
  ASSERT_EQ(taosArrayGetSize(decoded->stagedGroups), 1);
  EXPECT_EQ(static_cast<SCqStagedGroup *>(taosArrayGet(decoded->stagedGroups, 0))->opId, 801);

  auto clear = mutation(CQ_MUTATION_CLEAR_STAGED, "group_b");
  clear.opId = 801;
  ASSERT_EQ(applyChange(state, clear), 0);
  EXPECT_EQ(taosArrayGetSize(state->stagedGroups), 0);
  EXPECT_EQ(state->nextOwnerEpoch, 3);
}

TEST(CqStateMutation, activatesOnlyTheMatchingStagedOwnershipWithoutReallocating) {
  auto state = makeState();
  auto stage = mutation(CQ_MUTATION_STAGE_GROUP, "group_b");
  stage.consumerId = 92;
  stage.ownerEpoch = 1;
  stage.opId = 801;
  ASSERT_EQ(applyChange(state, stage), 0);
  ASSERT_EQ(taosArrayGetSize(state->stagedGroups), 1);

  auto activate = mutation(CQ_MUTATION_ACTIVATE_STAGED_GROUP, "group_b");
  activate.consumerId = 92;
  activate.ownerEpoch = 1;
  activate.opId = 802;
  EXPECT_EQ(applyChange(state, activate), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(taosArrayGetSize(state->stagedGroups), 1);

  activate.opId = 801;
  activate.ownerEpoch = 2;
  EXPECT_EQ(applyChange(state, activate), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(taosArrayGetSize(state->stagedGroups), 1);

  activate.ownerEpoch = 1;
  ASSERT_EQ(applyChange(state, activate), 0);
  ASSERT_EQ(taosArrayGetSize(state->stagedGroups), 0);
  ASSERT_EQ(taosArrayGetSize(state->groups), 1);
  EXPECT_TRUE(groupAt(state.get())->active);
  EXPECT_EQ(groupAt(state.get())->consumerId, 92);
  EXPECT_EQ(groupAt(state.get())->ownerEpoch, 1);
  EXPECT_EQ(state->nextOwnerEpoch, 2);
}

TEST(CqStateMutation, repeatedStageAndActivateMutationsAreIdempotent) {
  auto state = makeState();
  auto stage = mutation(CQ_MUTATION_STAGE_GROUP, "group_b");
  stage.consumerId = 92;
  stage.ownerEpoch = 1;
  stage.opId = 801;
  ASSERT_EQ(applyChange(state, stage), 0);
  ASSERT_EQ(applyChange(state, stage), 0);
  EXPECT_EQ(state->nextOwnerEpoch, 2);
  ASSERT_EQ(taosArrayGetSize(state->stagedGroups), 1);

  auto activate = mutation(CQ_MUTATION_ACTIVATE_STAGED_GROUP, "group_b");
  activate.consumerId = 92;
  activate.ownerEpoch = 1;
  activate.opId = 801;
  ASSERT_EQ(applyChange(state, activate), 0);
  ASSERT_EQ(applyChange(state, activate), 0);
  EXPECT_EQ(taosArrayGetSize(state->stagedGroups), 0);
  ASSERT_EQ(taosArrayGetSize(state->groups), 1);
  EXPECT_EQ(groupAt(state.get())->consumerId, 92);
  EXPECT_EQ(groupAt(state.get())->ownerEpoch, 1);
}

TEST(CqStateMutation, initializesEmptyStateAndRejectsInvalidIdentityWithoutMutation) {
  SCqTopicState state{};
  ASSERT_EQ(mndCqInitState(&state, 7001, "0.cq_topic", 4001), 0);
  EXPECT_EQ(mndCqValidateState(&state), 0);
  EXPECT_EQ(state.stateVersion, 1);
  EXPECT_EQ(state.nextOwnerEpoch, 1);
  EXPECT_EQ(state.groups, nullptr);
  EXPECT_NE(mndCqInitState(&state, 0, "0.cq_topic", 4001), 0);
  EXPECT_EQ(state.instanceId, 7001);
  EXPECT_NE(mndCqInitState(&state, 7001, "", 4001), 0);
  EXPECT_STREQ(state.topic, "0.cq_topic");
  mndCqDestroyState(&state);
}

TEST(CqStateMutation, commitsValidateOwnerPrecisionAndInclusiveEnd) {
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);
  activate.consumerId = 92;
  EXPECT_EQ(applyChange(state, activate), TSDB_CODE_TMQ_CQ_GROUP_OCCUPIED);

  auto commit = mutation(CQ_MUTATION_COMMIT);
  commit.consumerId = 91;
  commit.ownerEpoch = 1;
  commit.offset = 100;
  ASSERT_EQ(applyChange(state, commit), 0);
  EXPECT_EQ(groupAt(state.get())->savedOffset, 100);
  auto savedVersion = state->stateVersion;
  ASSERT_EQ(applyChange(state, commit), 0);
  EXPECT_EQ(state->stateVersion, savedVersion);
  commit.offset = 1;
  ASSERT_EQ(applyChange(state, commit), 0);
  EXPECT_EQ(groupAt(state.get())->savedOffset, 1);
  savedVersion = state->stateVersion;
  for (int64_t offset : {int64_t{0}, int64_t{101}, int64_t{-1}}) {
    commit.offset = offset;
    EXPECT_EQ(applyChange(state, commit), TSDB_CODE_TMQ_CQ_INVALID_TIME);
    EXPECT_EQ(state->stateVersion, savedVersion);
    EXPECT_EQ(groupAt(state.get())->savedOffset, 1);
  }
  commit.requestSeq = 2;
  commit.offset = 50;
  commit.precision = TSDB_TIME_PRECISION_MICRO;
  EXPECT_EQ(applyChange(state, commit), TSDB_CODE_TMQ_CQ_PRECISION_CHANGED);
  commit.precision = TSDB_TIME_PRECISION_MILLI;
  commit.ownerEpoch = 2;
  EXPECT_EQ(applyChange(state, commit), TSDB_CODE_TMQ_CQ_STALE_STATE);
  commit.ownerEpoch = 1;
  commit.instanceId++;
  EXPECT_EQ(applyChange(state, commit), TSDB_CODE_TMQ_CQ_STALE_STATE);
  commit.instanceId--;
  commit.precision = TSDB_TIME_PRECISION_MILLI;
  ASSERT_EQ(applyChange(state, commit), 0);
  EXPECT_EQ(groupAt(state.get())->lastCommitSeq, 2);
  commit.requestSeq = 1;
  commit.offset = 25;
  EXPECT_EQ(applyChange(state, commit), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(groupAt(state.get())->savedOffset, 50);
}

TEST(CqStateMutation, managementSeekChangesAllActiveGroupsIncludingUnsavedAndUnowned) {
  auto state = makeState();
  auto seek = mutation(CQ_MUTATION_SEEK_ALL, "");
  seek.offset = 150;
  EXPECT_EQ(applyChange(state, seek), TSDB_CODE_TMQ_CQ_NO_GROUP);
  for (const char *name : {"group_a", "group_b", "group_c"}) {
    auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP, name);
    activate.consumerId = 91;
    ASSERT_EQ(applyChange(state, activate), 0);
  }
  auto release = mutation(CQ_MUTATION_RELEASE_GROUP, "group_b");
  release.consumerId = 91;
  release.ownerEpoch = 2;
  ASSERT_EQ(applyChange(state, release), 0);
  ASSERT_EQ(applyChange(state, mutation(CQ_MUTATION_DROP_GROUP, "group_c")), 0);
  auto oldVersion = state->stateVersion;
  ASSERT_EQ(applyChange(state, seek), 0);
  EXPECT_EQ(state->stateVersion, oldVersion + 1);
  for (size_t index = 0; index < 2; ++index) {
    EXPECT_TRUE(groupAt(state.get(), index)->hasSaved);
    EXPECT_EQ(groupAt(state.get(), index)->savedOffset, 150);
  }
  EXPECT_EQ(groupAt(state.get(), 0)->consumerId, 91);
  EXPECT_EQ(groupAt(state.get(), 1)->consumerId, 0);
  EXPECT_FALSE(groupAt(state.get(), 2)->hasSaved);
  oldVersion = state->stateVersion;
  ASSERT_EQ(applyChange(state, seek), 0);
  EXPECT_EQ(state->stateVersion, oldVersion);
}

TEST(CqStateMutation, overflowAndFailureNeverPublishPartialState) {
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  state->nextOwnerEpoch = INT64_MAX;
  EXPECT_NE(applyChange(state, activate), 0);
  EXPECT_EQ(taosArrayGetSize(state->groups), 0);
  EXPECT_EQ(state->nextOwnerEpoch, INT64_MAX);
  state->nextOwnerEpoch = 1;
  state->stateVersion = INT64_MAX;
  EXPECT_NE(applyChange(state, activate), 0);
  EXPECT_EQ(taosArrayGetSize(state->groups), 0);
  EXPECT_EQ(state->nextOwnerEpoch, 1);
}

TEST(CqStateCodec, preservesGroupsAndRejectsEveryTruncatedPayload) {
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);
  auto seek = mutation(CQ_MUTATION_SEEK_ALL, "");
  seek.offset = 150;
  ASSERT_EQ(applyChange(state, seek), 0);
  RawOwner raw(mndCqStateActionEncode(state.get()), sdbFreeRaw);
  ASSERT_NE(raw, nullptr);
  StateRowOwner row(mndCqStateActionDecode(raw.get()));
  ASSERT_NE(row, nullptr);
  auto *decoded = static_cast<SCqTopicState *>(sdbGetRowObj(row.get()));
  EXPECT_EQ(decoded->instanceId, 7001);
  EXPECT_EQ(decoded->nextOwnerEpoch, 2);
  EXPECT_EQ(groupAt(decoded)->savedOffset, 150);
  EXPECT_EQ(groupAt(decoded)->ownerEpoch, 1);
  int32_t fullLength = raw->dataLen;
  for (int32_t length = 0; length < fullLength; ++length) {
    raw->dataLen = length;
    StateRowOwner truncated(mndCqStateActionDecode(raw.get()));
    EXPECT_EQ(truncated, nullptr) << length;
  }
  raw->dataLen = fullLength;
  raw->sver++;
  StateRowOwner future(mndCqStateActionDecode(raw.get()));
  EXPECT_EQ(future, nullptr);
}

TEST(CqTopicCodec, ownsDefinitionAndPreservesOriginalSql) {
  TopicOwner topic;
  fillTopic(topic);
  RawOwner raw(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  ASSERT_NE(raw, nullptr);
  TopicRowOwner row(mndTopicActionDecode(raw.get()));
  ASSERT_NE(row, nullptr);
  auto *decoded = static_cast<SMqTopicObj *>(sdbGetRowObj(row.get()));
  EXPECT_EQ(decoded->instanceId, 7001);
  ASSERT_NE(decoded->cqDefinition, nullptr);
  EXPECT_STREQ(decoded->cqDefinition->querySql, topic.value.cqDefinition->querySql);
  EXPECT_NE(decoded->cqDefinition->querySql, topic.value.cqDefinition->querySql);
  EXPECT_EQ(decoded->cqDefinition->end, 100);
  EXPECT_EQ(decoded->cqDefinition->precision, TSDB_TIME_PRECISION_MILLI);
}

TEST(CqTopicCodec, preservesStaticSourceIdentityDependenciesAndCreationContext) {
  TopicOwner topic;
  fillTopic(topic);
  auto &definition = *topic.value.cqDefinition;
  strcpy(definition.creationDb, "0.create_db");
  strcpy(definition.ownerDb, "0.source_db");
  definition.ownerDbUid = 55;
  strcpy(topic.value.db, definition.ownerDb);
  topic.value.dbUid = 55;
  strcpy(definition.timezoneName, "America/Los_Angeles");
  definition.firstDayOfWeek = 6;
  definition.precision = TSDB_TIME_PRECISION_NANO;
  definition.start = 1000000;
  definition.end = 100000000;
  definition.delayTicks = 2000000000;
  definition.sourceBindings = taosArrayInit(1, sizeof(SCqSourceBinding));
  definition.databaseDependencies = taosArrayInit(1, sizeof(SCqDatabaseDependency));
  SCqSourceBinding binding{};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_LOCAL_TABLE;
  strcpy(binding.syntaxPath, "query/from/0");
  strcpy(binding.originalName, "source_db.readings");
  strcpy(binding.database, "0.source_db");
  strcpy(binding.table, "readings");
  binding.dbUid = 55;
  binding.tableUid = 555;
  binding.tableType = TSDB_NORMAL_TABLE;
  ASSERT_NE(taosArrayPush(definition.sourceBindings, &binding), nullptr);
  SCqDatabaseDependency dependency{};
  strcpy(dependency.database, "0.source_db");
  dependency.dbUid = 55;
  ASSERT_NE(taosArrayPush(definition.databaseDependencies, &dependency), nullptr);
  RawOwner raw(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  ASSERT_NE(raw, nullptr);
  TopicRowOwner row(mndTopicActionDecode(raw.get()));
  ASSERT_NE(row, nullptr);
  auto *decoded = static_cast<SMqTopicObj *>(sdbGetRowObj(row.get()));
  ASSERT_NE(decoded->cqDefinition, nullptr);
  auto &restored = *decoded->cqDefinition;
  ASSERT_EQ(taosArrayGetSize(restored.sourceBindings), 1);
  EXPECT_EQ(static_cast<SCqSourceBinding *>(taosArrayGet(restored.sourceBindings, 0))->tableUid, 555);
  ASSERT_EQ(taosArrayGetSize(restored.databaseDependencies), 1);
  EXPECT_EQ(static_cast<SCqDatabaseDependency *>(taosArrayGet(restored.databaseDependencies, 0))->dbUid, 55);
  EXPECT_NE(restored.sourceBindings, definition.sourceBindings);
  EXPECT_NE(restored.databaseDependencies, definition.databaseDependencies);
  EXPECT_EQ(restored.precision, TSDB_TIME_PRECISION_NANO);
  EXPECT_EQ(restored.delayTicks, 2000000000);
  EXPECT_EQ(restored.firstDayOfWeek, 6);
  EXPECT_STREQ(restored.creationDb, "0.create_db");
  EXPECT_STREQ(restored.timezoneName, "America/Los_Angeles");
}

RawOwner legacyTopicRaw(int8_t version, int8_t subType = TOPIC_SUB_TYPE__DB) {
  RawOwner raw(sdbAllocRaw(SDB_TOPIC, version, 4096), sdbFreeRaw);
  int32_t position = 0;
  auto binary = [&](const void *value, int32_t length) {
    EXPECT_EQ(sdbSetRawBinary(raw.get(), position, static_cast<const char *>(value), length), 0);
    position += length;
  };
  auto int64 = [&](int64_t value) {
    EXPECT_EQ(sdbSetRawInt64(raw.get(), position, value), 0);
    position += sizeof(value);
  };
  auto int32 = [&](int32_t value) {
    EXPECT_EQ(sdbSetRawInt32(raw.get(), position, value), 0);
    position += sizeof(value);
  };
  auto int8 = [&](int8_t value) {
    EXPECT_EQ(sdbSetRawInt8(raw.get(), position, value), 0);
    position += sizeof(value);
  };
  char name[TSDB_TOPIC_FNAME_LEN] = "0.legacy";
  char database[TSDB_DB_FNAME_LEN] = "0.source_db";
  char user[TSDB_USER_LEN] = "legacy_user";
  char stable[TSDB_TABLE_FNAME_LEN] = "";
  char reserve[64]{};
  const char sql[] = "CREATE TOPIC legacy AS DATABASE source_db";
  binary(name, sizeof(name));
  binary(database, sizeof(database));
  if (version >= 2) binary(user, sizeof(user));
  int64(1000);
  int64(2000);
  int64(4001);
  int64(5001);
  int32(3);
  int8(subType);
  int8(1);
  int64(0);
  if (version >= 3) binary(stable, sizeof(stable));
  int32(sizeof(sql));
  binary(sql, sizeof(sql));
  int32(0);
  if (version >= 4) {
    int32(0);
    int64(601);
  }
  binary(reserve, sizeof(reserve));
  EXPECT_EQ(sdbSetRawDataLen(raw.get(), position), 0);
  return raw;
}

TEST(CqTopicCodec, readsAllLegacyVersionsWithoutInventingCqIdentity) {
  for (int8_t version = 1; version <= 4; ++version) {
    auto raw = legacyTopicRaw(version);
    TopicRowOwner row(mndTopicActionDecode(raw.get()));
    ASSERT_NE(row, nullptr) << static_cast<int>(version);
    auto *topic = static_cast<SMqTopicObj *>(sdbGetRowObj(row.get()));
    EXPECT_STREQ(topic->name, "0.legacy");
    EXPECT_STREQ(topic->db, "0.source_db");
    EXPECT_EQ(topic->uid, 4001);
    EXPECT_EQ(topic->instanceId, 0);
    EXPECT_EQ(topic->cqDefinition, nullptr);
    EXPECT_EQ(topic->ownerId, version >= 4 ? 601 : 0);
    EXPECT_STREQ(topic->createUser, version >= 2 ? "legacy_user" : "");
    auto fakeCq = legacyTopicRaw(version, TOPIC_SUB_TYPE__CQ);
    TopicRowOwner rejected(mndTopicActionDecode(fakeCq.get()));
    EXPECT_EQ(rejected, nullptr);
  }
}

TEST(CqTopicCodec, rejectsTruncatedInvalidLengthAndMismatchedDefinitions) {
  TopicOwner topic;
  fillTopic(topic);
  RawOwner raw(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  ASSERT_NE(raw, nullptr);
  const int32_t fullLength = raw->dataLen;
  for (int32_t length = 0; length < fullLength; ++length) {
    raw->dataLen = length;
    TopicRowOwner rejected(mndTopicActionDecode(raw.get()));
    EXPECT_EQ(rejected, nullptr) << length;
  }
  raw->dataLen = fullLength;
  int32_t definitionLength = tSerializeSCqDefinition(nullptr, 0, topic.value.cqDefinition);
  int32_t definitionLengthPosition = fullLength - 64 - definitionLength - sizeof(int32_t);
  ASSERT_EQ(sdbSetRawInt32(raw.get(), definitionLengthPosition, INT32_MAX), 0);
  TopicRowOwner huge(mndTopicActionDecode(raw.get()));
  EXPECT_EQ(huge, nullptr);
  ASSERT_EQ(sdbSetRawInt32(raw.get(), definitionLengthPosition, definitionLength), 0);
  int32_t badProtocol = CQ_PROTOCOL_VERSION + 1;
  memcpy(raw->pData + definitionLengthPosition + 2 * sizeof(int32_t), &badProtocol, sizeof(badProtocol));
  TopicRowOwner versionMismatch(mndTopicActionDecode(raw.get()));
  EXPECT_EQ(versionMismatch, nullptr);
  topic.value.instanceId = 0;
  RawOwner missingIdentity(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  EXPECT_EQ(missingIdentity, nullptr);
  topic.value.instanceId = 7001;
  topic.value.subType = TOPIC_SUB_TYPE__DB;
  RawOwner ordinaryWithDefinition(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  EXPECT_EQ(ordinaryWithDefinition, nullptr);
}

TEST(CqStateCodec, rejectsDuplicateGroupsEpochsAndInvalidTombstones) {
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);
  SCqGroupState duplicate = *groupAt(state.get());
  ASSERT_NE(taosArrayPush(state->groups, &duplicate), nullptr);
  EXPECT_NE(mndCqValidateState(state.get()), 0);
  strcpy(groupAt(state.get(), 1)->group, "group_b");
  EXPECT_NE(mndCqValidateState(state.get()), 0);
  groupAt(state.get(), 1)->ownerEpoch = 2;
  state->nextOwnerEpoch = 3;
  ASSERT_EQ(mndCqValidateState(state.get()), 0);
  groupAt(state.get(), 1)->active = false;
  EXPECT_NE(mndCqValidateState(state.get()), 0);
  groupAt(state.get(), 1)->consumerId = 0;
  groupAt(state.get(), 1)->ownerEpoch = 0;
  groupAt(state.get(), 1)->savedOffset = 50;
  EXPECT_NE(mndCqValidateState(state.get()), 0);
  groupAt(state.get(), 1)->savedOffset = 0;
  EXPECT_EQ(mndCqValidateState(state.get()), 0);
}

TEST(CqStateMutation, successfulCloneIsIndependentAndUnboundedCommitPreservesFullValue) {
  auto original = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  SCqTopicState *output = nullptr;
  auto config = makeConfig();
  ASSERT_EQ(mndCqApplyMutation(original.get(), &config, &activate, &output), 0);
  StateOwner next(output);
  EXPECT_EQ(taosArrayGetSize(original->groups), 0);
  EXPECT_EQ(original->nextOwnerEpoch, 1);
  EXPECT_EQ(original->stateVersion, 1);
  ASSERT_NE(next->groups, original->groups);
  config.hasEnd = false;
  config.end = 0;
  auto commit = mutation(CQ_MUTATION_COMMIT);
  commit.consumerId = 91;
  commit.ownerEpoch = 1;
  commit.offset = INT64_MAX;
  ASSERT_EQ(applyChange(next, commit, config), 0);
  EXPECT_EQ(groupAt(next.get())->savedOffset, INT64_MAX);
}

class CqSdbPersistence : public testing::Test {
 protected:
  std::unique_ptr<SMnode> mnode;
  int32_t savedEncryptionStatus{};
  int32_t savedEncryptionAlgorithm{};
  char savedMetaKey[sizeof(tsMetaKey)]{};
  std::string directory = TD_TMP_DIR_PATH "cq-state-p2a";

  void SetUp() override {
    savedEncryptionStatus = tsEncryptKeysStatus;
    savedEncryptionAlgorithm = tsEncryptAlgorithmType;
    memcpy(savedMetaKey, tsMetaKey, sizeof(tsMetaKey));
    memset(tsMetaKey, 0, sizeof(tsMetaKey));
    tsEncryptAlgorithmType = TSDB_ENCRYPT_ALGO_NONE;
    tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
    taosRemoveDir(directory.c_str());
    ASSERT_EQ(taosMkDir(directory.c_str()), 0);
    openDatabase();
  }

  void TearDown() override {
    closeDatabase();
    tsEncryptKeysStatus = savedEncryptionStatus;
    tsEncryptAlgorithmType = savedEncryptionAlgorithm;
    memcpy(tsMetaKey, savedMetaKey, sizeof(tsMetaKey));
    taosRemoveDir(directory.c_str());
  }

  void openDatabase() {
    mnode.reset(new SMnode{});
    SSdbOpt options{};
    options.path = directory.c_str();
    options.pMnode = mnode.get();
    mnode->pSdb = sdbInit(&options);
    ASSERT_NE(mnode->pSdb, nullptr);
    ASSERT_EQ(mndInitTopic(mnode.get()), 0);
    ASSERT_EQ(mndInitCq(mnode.get()), 0);
  }

  void closeDatabase() {
    if (mnode != nullptr) {
      sdbCleanup(mnode->pSdb);
      mnode->pSdb = nullptr;
      mnode.reset();
    }
  }

  void writeRaw(RawOwner raw, ESdbStatus status = SDB_STATUS_READY) {
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw.get(), status), 0);
    ASSERT_EQ(sdbWrite(mnode->pSdb, raw.release()), 0);
  }

  void saveSnapshot() {
    sdbSetApplyInfo(mnode->pSdb, 0, 0, 0);
    sdbSetApplyInfo(mnode->pSdb, 1, 1, 1);
    ASSERT_EQ(sdbWriteFile(mnode->pSdb, 0), 0);
  }

  void reopenSnapshot() {
    closeDatabase();
    openDatabase();
    ASSERT_EQ(sdbReadFile(mnode->pSdb), 0);
  }

  void checkRestored(size_t sqlLength, int64_t offset, int64_t epoch) {
    auto *topic = static_cast<SMqTopicObj *>(sdbAcquire(mnode->pSdb, SDB_TOPIC, "0.cq_topic"));
    ASSERT_NE(topic, nullptr);
    ASSERT_NE(topic->cqDefinition, nullptr);
    EXPECT_EQ(topic->instanceId, 7001);
    EXPECT_EQ(strlen(topic->cqDefinition->querySql), sqlLength);
    EXPECT_EQ(topic->cqDefinition->precision, TSDB_TIME_PRECISION_MILLI);
    sdbRelease(mnode->pSdb, topic);
    int64_t instanceId = 7001;
    auto *state = static_cast<SCqTopicState *>(sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &instanceId));
    ASSERT_NE(state, nullptr);
    EXPECT_EQ(state->topicUid, 4001);
    EXPECT_EQ(state->nextOwnerEpoch, epoch);
    ASSERT_NE(groupAt(state), nullptr);
    EXPECT_TRUE(groupAt(state)->hasSaved);
    EXPECT_EQ(groupAt(state)->savedOffset, offset);
    sdbRelease(mnode->pSdb, state);
  }

  void checkRejectedStateUpdate(ESdbStatus originalStatus, ESdbStatus targetStatus) {
    auto state = makeState();
    auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
    activate.consumerId = 91;
    ASSERT_EQ(applyChange(state, activate), 0);
    writeRaw(RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw), originalStatus);
    AcquiredOwner<SCqTopicState> stored(static_cast<SCqTopicState *>(
        sdbAcquireNotReadyObj(mnode->pSdb, SDB_CQ_TOPIC_STATE, &state->instanceId)), {mnode->pSdb});
    ASSERT_NE(stored, nullptr);
    auto *row = owningRow(stored.get());
    auto *groups = stored->groups;
    auto references = row->refCount;
    auto tableVersion = mnode->pSdb->tableVer[SDB_CQ_TOPIC_STATE];
    groupAt(state.get())->hasSaved = true;
    groupAt(state.get())->savedOffset = 50;
    RawOwner rejected(mndCqStateActionEncode(state.get()), sdbFreeRaw);
    ASSERT_NE(rejected, nullptr);
    ASSERT_EQ(sdbSetRawStatus(rejected.get(), targetStatus), 0);
    UpdateObserver observer(mnode->pSdb, SDB_CQ_TOPIC_STATE);
    EXPECT_EQ(sdbWrite(mnode->pSdb, rejected.release()), TSDB_CODE_TMQ_CQ_STALE_STATE);
    EXPECT_EQ(observer.updateCalls, 1);
    EXPECT_EQ(observer.observedStatus, targetStatus);
    EXPECT_EQ(observer.deleteCalls, 1);
    EXPECT_EQ(row->status, originalStatus);
    EXPECT_EQ(row->refCount, references);
    EXPECT_EQ(mnode->pSdb->tableVer[SDB_CQ_TOPIC_STATE], tableVersion);
    EXPECT_EQ(stored->groups, groups);
    EXPECT_EQ(stored->stateVersion, state->stateVersion);
    EXPECT_EQ(stored->nextOwnerEpoch, state->nextOwnerEpoch);
    EXPECT_FALSE(groupAt(stored.get())->hasSaved);
    EXPECT_EQ(groupAt(stored.get())->savedOffset, 0);
    AcquiredOwner<SCqTopicState> visible(static_cast<SCqTopicState *>(
        sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &state->instanceId)), {mnode->pSdb});
    EXPECT_EQ(visible.get(), originalStatus == SDB_STATUS_READY ? stored.get() : nullptr);
  }

#ifdef CQ_TEST_ALLOC_STUB
  void checkUpdateAllocationFailures(ESdbStatus originalStatus, ESdbStatus targetStatus) {
    auto state = makeState();
    auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
    activate.consumerId = 91;
    ASSERT_EQ(applyChange(state, activate), 0);
    auto commit = mutation(CQ_MUTATION_COMMIT);
    commit.consumerId = 91;
    commit.ownerEpoch = 1;
    commit.offset = 50;
    SCqTopicState *changed = nullptr;
    auto config = makeConfig();
    ASSERT_EQ(mndCqApplyMutation(state.get(), &config, &commit, &changed), 0);
    StateOwner next(changed);
    int32_t failures = 0;
    bool completed = false;
    for (int32_t failureAt = 0; failureAt < 100; ++failureAt) {
      SCOPED_TRACE(failureAt);
      sdbResetData(mnode->pSdb);
      writeRaw(RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw), originalStatus);
      AcquiredOwner<SCqTopicState> stored(static_cast<SCqTopicState *>(
          sdbAcquireNotReadyObj(mnode->pSdb, SDB_CQ_TOPIC_STATE, &state->instanceId)), {mnode->pSdb});
      ASSERT_NE(stored, nullptr);
      auto *row = owningRow(stored.get());
      auto *groups = stored->groups;
      auto references = row->refCount;
      auto tableVersion = mnode->pSdb->tableVer[SDB_CQ_TOPIC_STATE];
      RawOwner update(mndCqStateActionEncode(next.get()), sdbFreeRaw);
      ASSERT_NE(update, nullptr);
      ASSERT_EQ(sdbSetRawStatus(update.get(), targetStatus), 0);
      UpdateObserver observer(mnode->pSdb, SDB_CQ_TOPIC_STATE);
      observer.failAllocationAt = failureAt;
      int32_t code = sdbWrite(mnode->pSdb, update.release());
      EXPECT_EQ(observer.updateCalls, 1);
      EXPECT_EQ(observer.observedStatus, targetStatus);
      EXPECT_EQ(observer.deleteCalls, 1);
      EXPECT_EQ(row->refCount, references);
      if (observer.allocationFailed) {
        ++failures;
        EXPECT_EQ(code, TSDB_CODE_OUT_OF_MEMORY);
        EXPECT_EQ(row->status, originalStatus);
        EXPECT_EQ(mnode->pSdb->tableVer[SDB_CQ_TOPIC_STATE], tableVersion);
        EXPECT_EQ(stored->groups, groups);
        EXPECT_EQ(stored->stateVersion, state->stateVersion);
        EXPECT_EQ(stored->nextOwnerEpoch, state->nextOwnerEpoch);
        EXPECT_FALSE(groupAt(stored.get())->hasSaved);
        EXPECT_EQ(groupAt(stored.get())->savedOffset, 0);
      } else {
        EXPECT_EQ(code, 0);
        EXPECT_EQ(row->status, targetStatus);
        EXPECT_EQ(mnode->pSdb->tableVer[SDB_CQ_TOPIC_STATE], tableVersion + 1);
        EXPECT_EQ(stored->stateVersion, next->stateVersion);
        EXPECT_EQ(groupAt(stored.get())->savedOffset, 50);
        completed = true;
      }
      AcquiredOwner<SCqTopicState> visible(static_cast<SCqTopicState *>(
          sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &state->instanceId)), {mnode->pSdb});
      auto expectedStatus = observer.allocationFailed ? originalStatus : targetStatus;
      EXPECT_EQ(visible.get(), expectedStatus == SDB_STATUS_READY ? stored.get() : nullptr);
      if (completed) break;
    }
    EXPECT_GT(failures, 0);
    EXPECT_TRUE(completed);
  }
#endif
};

TEST_F(CqSdbPersistence, restoresDefinitionsAndWholeGroupSnapshotAfterDestroyAndReopen) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);
  writeRaw(RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw));
  activate = mutation(CQ_MUTATION_ACTIVATE_GROUP, "group_b");
  activate.consumerId = 92;
  ASSERT_EQ(applyChange(state, activate), 0);
  auto seek = mutation(CQ_MUTATION_SEEK_ALL, "");
  seek.offset = 150;
  ASSERT_EQ(applyChange(state, seek), 0);
  writeRaw(RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw));
  auto release = mutation(CQ_MUTATION_RELEASE_GROUP);
  release.consumerId = 91;
  release.ownerEpoch = 1;
  ASSERT_EQ(applyChange(state, release), 0);
  writeRaw(RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw));
  saveSnapshot();
  reopenSnapshot();
  checkRestored(64, 150, 3);
  int64_t instanceId = 7001;
  auto *restored = static_cast<SCqTopicState *>(sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &instanceId));
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(taosArrayGetSize(restored->groups), 2);
  EXPECT_EQ(groupAt(restored)->consumerId, 0);
  EXPECT_EQ(groupAt(restored, 1)->consumerId, 92);
  EXPECT_EQ(groupAt(restored, 1)->savedOffset, 150);
  sdbRelease(mnode->pSdb, restored);
}

TEST_F(CqSdbPersistence, rejectsChangedStateAtSameOrOlderVersion) {
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);
  writeRaw(RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw));
  groupAt(state.get())->hasSaved = true;
  groupAt(state.get())->savedOffset = 50;
  auto conflicting = RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw);
  ASSERT_NE(conflicting, nullptr);
  ASSERT_EQ(sdbSetRawStatus(conflicting.get(), SDB_STATUS_READY), 0);
  EXPECT_NE(sdbWrite(mnode->pSdb, conflicting.release()), 0);
  --state->stateVersion;
  auto stale = RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw);
  ASSERT_NE(stale, nullptr);
  ASSERT_EQ(sdbSetRawStatus(stale.get(), SDB_STATUS_READY), 0);
  EXPECT_NE(sdbWrite(mnode->pSdb, stale.release()), 0);
  int64_t instanceId = 7001;
  auto *unchanged = static_cast<SCqTopicState *>(sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &instanceId));
  ASSERT_NE(unchanged, nullptr);
  EXPECT_FALSE(groupAt(unchanged)->hasSaved);
  EXPECT_EQ(unchanged->stateVersion, 2);
  sdbRelease(mnode->pSdb, unchanged);
}

TEST_F(CqSdbPersistence, rejectedReadyUpdatePreservesCreatingVisibilityAndVersion) {
  checkRejectedStateUpdate(SDB_STATUS_CREATING, SDB_STATUS_READY);
}

TEST_F(CqSdbPersistence, rejectedDroppingUpdatePreservesReadyVisibilityAndVersion) {
  checkRejectedStateUpdate(SDB_STATUS_READY, SDB_STATUS_DROPPING);
}

#ifdef CQ_TEST_ALLOC_STUB
TEST_F(CqSdbPersistence, readyUpdateAllocationFailuresPreserveCreatingState) {
  checkUpdateAllocationFailures(SDB_STATUS_CREATING, SDB_STATUS_READY);
}

TEST_F(CqSdbPersistence, droppingUpdateAllocationFailuresPreserveReadyState) {
  checkUpdateAllocationFailures(SDB_STATUS_READY, SDB_STATUS_DROPPING);
}
#endif

TEST_F(CqSdbPersistence, ordinaryTopicUpdateCallbackSeesTargetStatusAndKeepsOwnedFields) {
  TopicOwner topic;
  strcpy(topic.value.name, "0.ordinary");
  strcpy(topic.value.db, "0.source_db");
  strcpy(topic.value.createUser, "root");
  topic.value.uid = 4001;
  topic.value.dbUid = 5001;
  topic.value.subType = TOPIC_SUB_TYPE__COLUMN;
  topic.value.sql = taosStrdup("CREATE TOPIC ordinary AS SELECT ts,value FROM source_db.table1");
  topic.value.sqlLen = strlen(topic.value.sql) + 1;
  topic.value.physicalPlan = taosStrdup("{\"plan\":\"unchanged\"}");
  topic.value.schema.nCols = 2;
  topic.value.schema.version = 4;
  topic.value.schema.pSchema = static_cast<SSchema *>(taosMemoryCalloc(2, sizeof(SSchema)));
  ASSERT_NE(topic.value.schema.pSchema, nullptr);
  strcpy(topic.value.schema.pSchema[0].name, "ts");
  topic.value.schema.pSchema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  topic.value.schema.pSchema[0].bytes = 8;
  topic.value.schema.pSchema[0].colId = 1;
  strcpy(topic.value.schema.pSchema[1].name, "value");
  topic.value.schema.pSchema[1].type = TSDB_DATA_TYPE_INT;
  topic.value.schema.pSchema[1].bytes = 4;
  topic.value.schema.pSchema[1].colId = 2;
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw), SDB_STATUS_CREATING);
  AcquiredOwner<SMqTopicObj> stored(static_cast<SMqTopicObj *>(
      sdbAcquireNotReadyObj(mnode->pSdb, SDB_TOPIC, topic.value.name)), {mnode->pSdb});
  ASSERT_NE(stored, nullptr);
  auto *row = owningRow(stored.get());
  auto references = row->refCount;
  auto tableVersion = mnode->pSdb->tableVer[SDB_TOPIC];
  UpdateObserver observer(mnode->pSdb, SDB_TOPIC);
  observer.failureCode = TSDB_CODE_APP_ERROR;
  RawOwner rejected(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  ASSERT_NE(rejected, nullptr);
  ASSERT_EQ(sdbSetRawStatus(rejected.get(), SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, rejected.release()), TSDB_CODE_APP_ERROR);
  EXPECT_EQ(observer.observedStatus, SDB_STATUS_READY);
  EXPECT_EQ(row->status, SDB_STATUS_CREATING);
  EXPECT_EQ(mnode->pSdb->tableVer[SDB_TOPIC], tableVersion);
  observer.failureCode = 0;
  for (auto status : {SDB_STATUS_READY, SDB_STATUS_DROPPING}) {
    writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw), status);
    EXPECT_EQ(observer.observedStatus, status);
    EXPECT_EQ(row->status, status);
    EXPECT_EQ(row->refCount, references);
    EXPECT_EQ(mnode->pSdb->tableVer[SDB_TOPIC], ++tableVersion);
    EXPECT_EQ(stored->instanceId, 0);
    EXPECT_EQ(stored->cqDefinition, nullptr);
    EXPECT_STREQ(stored->physicalPlan, topic.value.physicalPlan);
    ASSERT_EQ(stored->schema.nCols, 2);
    EXPECT_EQ(stored->schema.version, 4);
    EXPECT_STREQ(stored->schema.pSchema[1].name, "value");
    EXPECT_EQ(stored->schema.pSchema[1].type, TSDB_DATA_TYPE_INT);
  }
  EXPECT_EQ(observer.updateCalls, 3);
  EXPECT_EQ(observer.deleteCalls, 3);
}

TEST_F(CqSdbPersistence, updatesAndDeletesOwnedDefinitionsWithoutLosingState) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  topic.value.version = 2;
  taosMemoryFree(topic.value.cqDefinition->querySql);
  topic.value.cqDefinition->querySql = taosStrdup("SELECT 2");
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  auto *updated = static_cast<SMqTopicObj *>(sdbAcquire(mnode->pSdb, SDB_TOPIC, "0.cq_topic"));
  ASSERT_NE(updated, nullptr);
  EXPECT_STREQ(updated->cqDefinition->querySql, "SELECT 2");
  EXPECT_EQ(updated->version, 2);
  sdbRelease(mnode->pSdb, updated);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw), SDB_STATUS_DROPPED);
  EXPECT_EQ(sdbAcquire(mnode->pSdb, SDB_TOPIC, "0.cq_topic"), nullptr);
  topic.value.instanceId = 8001;
  topic.value.uid = 8002;
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  auto *replacement = static_cast<SMqTopicObj *>(sdbAcquire(mnode->pSdb, SDB_TOPIC, "0.cq_topic"));
  ASSERT_NE(replacement, nullptr);
  EXPECT_EQ(replacement->instanceId, 8001);
  sdbRelease(mnode->pSdb, replacement);
}

int32_t inspectCqRow(SSdbRaw *raw, void *context) {
  auto *count = static_cast<int32_t *>(context);
  if (raw->type == SDB_TOPIC) {
    TopicRowOwner row(mndTopicActionDecode(raw));
    if (row == nullptr) return terrno;
  } else if (raw->type == SDB_CQ_TOPIC_STATE) {
    StateRowOwner row(mndCqStateActionDecode(raw));
    if (row == nullptr) return terrno;
  } else {
    return TSDB_CODE_INVALID_MSG;
  }
  ++*count;
  return 0;
}

int32_t rewriteCqRow(SSdbRaw *raw, void *context, SSdbRaw **output) {
  *output = nullptr;
  if (raw->type != SDB_CQ_TOPIC_STATE) return 0;
  StateRowOwner row(mndCqStateActionDecode(raw));
  if (row == nullptr) return terrno;
  auto *state = static_cast<SCqTopicState *>(sdbGetRowObj(row.get()));
  ++state->stateVersion;
  groupAt(state)->savedOffset = 90;
  *output = mndCqStateActionEncode(state);
  if (*output == nullptr) return terrno;
  (*output)->status = raw->status;
  return 0;
}

int32_t rewriteLegacyTopic(SSdbRaw *raw, void *context, SSdbRaw **output) {
  auto *version = static_cast<int8_t *>(context);
  if (raw->type != SDB_TOPIC) return TSDB_CODE_INVALID_MSG;
  auto legacy = legacyTopicRaw(*version);
  legacy->status = raw->status;
  *output = legacy.release();
  return 0;
}

TEST_F(CqSdbPersistence, restoresLegacyVersionOneThroughFourFiles) {
  for (int8_t version = 1; version <= 4; ++version) {
    if (version > 1) {
      closeDatabase();
      taosRemoveDir(directory.c_str());
      ASSERT_EQ(taosMkDir(directory.c_str()), 0);
      openDatabase();
    }
    writeRaw(legacyTopicRaw(version));
    saveSnapshot();
    std::string snapshot = std::string(mnode->pSdb->currDir) + TD_DIRSEP "sdb.data";
    closeDatabase();
    ASSERT_EQ(sdbRewriteFile(snapshot.c_str(), false, rewriteLegacyTopic, &version), 0);
    openDatabase();
    ASSERT_EQ(sdbReadFile(mnode->pSdb), 0);
    auto *topic = static_cast<SMqTopicObj *>(sdbAcquire(mnode->pSdb, SDB_TOPIC, "0.legacy"));
    ASSERT_NE(topic, nullptr) << static_cast<int>(version);
    EXPECT_EQ(topic->uid, 4001);
    EXPECT_EQ(topic->instanceId, 0);
    EXPECT_EQ(topic->cqDefinition, nullptr);
    EXPECT_EQ(topic->ownerId, version >= 4 ? 601 : 0);
    sdbRelease(mnode->pSdb, topic);
  }
}

TEST_F(CqSdbPersistence, inspectsRewritesAndRestoresMaximumSqlBeyondThirtyTwoMiB) {
  TopicOwner topic;
  fillTopic(topic, CQ_MAX_SQL_TEXT_BYTES - 1);
  ASSERT_EQ(strlen(topic.value.cqDefinition->querySql), CQ_MAX_SQL_TEXT_BYTES - 1);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  auto state = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(state, activate), 0);
  auto seek = mutation(CQ_MUTATION_SEEK_ALL, "");
  seek.offset = 150;
  ASSERT_EQ(applyChange(state, seek), 0);
  writeRaw(RawOwner(mndCqStateActionEncode(state.get()), sdbFreeRaw));
  saveSnapshot();
  std::string snapshot = std::string(mnode->pSdb->currDir) + TD_DIRSEP "sdb.data";
  closeDatabase();
  std::unique_ptr<SSdb> header(new SSdb{});
  int32_t rowCount = 0;
  ASSERT_EQ(sdbInspectFile(snapshot.c_str(), false, header.get(), inspectCqRow, &rowCount), 0);
  EXPECT_EQ(rowCount, 2);
  ASSERT_EQ(sdbRewriteFile(snapshot.c_str(), false, rewriteCqRow, nullptr), 0);
  openDatabase();
  ASSERT_EQ(sdbReadFile(mnode->pSdb), 0);
  checkRestored(CQ_MAX_SQL_TEXT_BYTES - 1, 90, 2);
}

TEST_F(CqSdbPersistence, refusesCorruptRecordLengthsBeforeAllocatingPayload) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  saveSnapshot();
  std::string snapshot = std::string(mnode->pSdb->currDir) + TD_DIRSEP "sdb.data";
  closeDatabase();
  std::unique_ptr<SSdb> header(new SSdb{});
  TdFilePtr file = taosOpenFile(snapshot.c_str(), TD_FILE_READ | TD_FILE_WRITE);
  ASSERT_NE(file, nullptr);
  int64_t fileSize = 0;
  ASSERT_EQ(taosFStatFile(file, &fileSize, nullptr), 0);
  RawOwner original(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  ASSERT_NE(original, nullptr);
  int64_t rowPosition = fileSize - sizeof(SSdbRaw) - original->dataLen - sizeof(int32_t);
  ASSERT_GT(rowPosition, 0);
  int32_t visitCount = 0;
  for (int32_t length : {INT32_MAX, INT32_MAX - 15, int32_t{-1}, original->dataLen + 8}) {
    ASSERT_EQ(taosLSeekFile(file, rowPosition + offsetof(SSdbRaw, dataLen), SEEK_SET),
              rowPosition + offsetof(SSdbRaw, dataLen));
    ASSERT_EQ(taosWriteFile(file, &length, sizeof(length)), sizeof(length));
    ASSERT_EQ(taosFsyncFile(file), 0);
    EXPECT_EQ(sdbInspectFile(snapshot.c_str(), false, header.get(), inspectCqRow, &visitCount),
              TSDB_CODE_FILE_CORRUPTED);
    EXPECT_NE(sdbRewriteFile(snapshot.c_str(), false, rewriteCqRow, nullptr), 0);
    strcpy(tsMetaKey, "1234567890abcdef");
    tsEncryptAlgorithmType = TSDB_ENCRYPT_ALGO_SM4;
    EXPECT_EQ(sdbInspectFile(snapshot.c_str(), true, header.get(), inspectCqRow, &visitCount),
              TSDB_CODE_FILE_CORRUPTED);
    memset(tsMetaKey, 0, sizeof(tsMetaKey));
    tsEncryptAlgorithmType = TSDB_ENCRYPT_ALGO_NONE;
    EXPECT_EQ(visitCount, 0);
  }
  ASSERT_EQ(taosLSeekFile(file, rowPosition + offsetof(SSdbRaw, dataLen), SEEK_SET),
            rowPosition + offsetof(SSdbRaw, dataLen));
  ASSERT_EQ(taosWriteFile(file, &original->dataLen, sizeof(original->dataLen)), sizeof(original->dataLen));
  ASSERT_EQ(taosFtruncateFile(file, fileSize - 1), 0);
  ASSERT_EQ(taosCloseFile(&file), 0);
  EXPECT_EQ(sdbInspectFile(snapshot.c_str(), false, header.get(), inspectCqRow, &visitCount),
            TSDB_CODE_FILE_CORRUPTED);
}

TEST_F(CqSdbPersistence, encryptedLargeSnapshotPreservesPaddingAndChecksums) {
  strcpy(tsMetaKey, "1234567890abcdef");
  tsEncryptAlgorithmType = TSDB_ENCRYPT_ALGO_SM4;
  TopicOwner topic;
  fillTopic(topic, 33 * 1024 * 1024 + 7);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  saveSnapshot();
  ASSERT_TRUE(mnode->pSdb->encrypted);
  std::string snapshot = std::string(mnode->pSdb->currDir) + TD_DIRSEP "sdb.data";
  closeDatabase();
  std::unique_ptr<SSdb> header(new SSdb{});
  int32_t rowCount = 0;
  ASSERT_EQ(sdbInspectFile(snapshot.c_str(), true, header.get(), inspectCqRow, &rowCount), 0);
  EXPECT_EQ(rowCount, 1);
  ASSERT_EQ(sdbRewriteFile(snapshot.c_str(), true, rewriteCqRow, nullptr), 0);
  openDatabase();
  mnode->pSdb->encrypted = true;
  ASSERT_EQ(sdbReadFile(mnode->pSdb), 0);
  auto *restored = static_cast<SMqTopicObj *>(sdbAcquire(mnode->pSdb, SDB_TOPIC, "0.cq_topic"));
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(strlen(restored->cqDefinition->querySql), 33 * 1024 * 1024 + 7);
  EXPECT_STREQ(restored->cqDefinition->querySql, topic.value.cqDefinition->querySql);
  sdbRelease(mnode->pSdb, restored);
}

#ifdef CQ_TEST_ALLOC_STUB
TEST(CqStateMutation, allocationFailuresLeaveOriginalAndOutputUntouched) {
  auto original = makeState();
  auto activate = mutation(CQ_MUTATION_ACTIVATE_GROUP);
  activate.consumerId = 91;
  ASSERT_EQ(applyChange(original, activate), 0);
  auto commit = mutation(CQ_MUTATION_COMMIT);
  commit.consumerId = 91;
  commit.ownerEpoch = 1;
  commit.offset = 40;
  auto config = makeConfig();
  int32_t failures = 0;
  bool succeeded = false;
  for (int32_t failureAt = 0; failureAt < 100; ++failureAt) {
    SCqTopicState *result = nullptr;
    beginAllocationFailure(failureAt);
    int32_t code = mndCqApplyMutation(original.get(), &config, &commit, &result);
    bool reachedFailure = allocationFailureCountdown < 0;
    endAllocationFailure();
    StateOwner output(result);
    EXPECT_EQ(original->stateVersion, 2);
    EXPECT_FALSE(groupAt(original.get())->hasSaved);
    EXPECT_EQ(groupAt(original.get())->savedOffset, 0);
    if (code != 0) {
      ++failures;
      EXPECT_EQ(code, TSDB_CODE_OUT_OF_MEMORY);
      EXPECT_EQ(output, nullptr);
    } else {
      EXPECT_FALSE(reachedFailure);
      ASSERT_NE(output, nullptr);
      EXPECT_EQ(groupAt(output.get())->savedOffset, 40);
      succeeded = true;
      break;
    }
  }
  EXPECT_GE(failures, 4);
  EXPECT_TRUE(succeeded);
}

TEST(CqTopicCodec, allocationFailuresRejectPartialDecodedDefinitions) {
  TopicOwner topic;
  fillTopic(topic);
  RawOwner raw(mndTopicActionEncode(&topic.value), sdbFreeRaw);
  ASSERT_NE(raw, nullptr);
  int32_t failures = 0;
  bool succeeded = false;
  for (int32_t failureAt = 0; failureAt < 100; ++failureAt) {
    beginAllocationFailure(failureAt);
    SSdbRow *result = mndTopicActionDecode(raw.get());
    int32_t code = terrno;
    bool reachedFailure = allocationFailureCountdown < 0;
    endAllocationFailure();
    TopicRowOwner output(result);
    if (result == nullptr) {
      ++failures;
      EXPECT_EQ(code, TSDB_CODE_OUT_OF_MEMORY);
    } else {
      EXPECT_FALSE(reachedFailure);
      auto *decoded = static_cast<SMqTopicObj *>(sdbGetRowObj(result));
      ASSERT_NE(decoded->cqDefinition, nullptr);
      EXPECT_STREQ(decoded->cqDefinition->querySql, topic.value.cqDefinition->querySql);
      succeeded = true;
      break;
    }
  }
  EXPECT_GE(failures, 4);
  EXPECT_TRUE(succeeded);
}
#endif

}
