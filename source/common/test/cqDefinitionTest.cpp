#include <gtest/gtest.h>

#include <cstring>
#include <algorithm>
#include <functional>
#include <string>
#include <vector>

#include "tmsg.h"
#include "tcq.h"

namespace {

struct DefinitionOwner {
  SCqDefinition value{};
  ~DefinitionOwner() { cqDestroyDefinition(&value); }
};

void fillDefinition(SCqDefinition *definition) {
  cqInitDefinition(definition);
  definition->precision = TSDB_TIME_PRECISION_NANO;
  definition->start = 1700000000123456789LL;
  definition->hasEnd = true;
  definition->end = definition->start + 987654321;
  definition->delayTicks = 2000000123;
  definition->intervalValue = 7;
  definition->intervalUnit = 'u';
  strcpy(definition->creationDb, "0.createdb");
  strcpy(definition->timezoneName, "America/New_York");
  strcpy(definition->charset, "UTF-8");
  definition->firstDayOfWeek = 6;
  definition->querySql = taosStrdup("SELECT now(), '中文', `Q` /* 原文 */ FROM db1.a JOIN db2.b ON a.ts=b.ts");
}

void fillBindings(SCqDefinition *definition) {
  definition->sourceBindings = taosArrayInit(4, sizeof(SCqSourceBinding));
  definition->databaseDependencies = taosArrayInit(2, sizeof(SCqDatabaseDependency));
  SCqDatabaseDependency dependency{};
  strcpy(dependency.database, "0.db1");
  dependency.dbUid = 11;
  ASSERT_NE(nullptr, taosArrayPush(definition->databaseDependencies, &dependency));
  strcpy(dependency.database, "0.db2");
  dependency.dbUid = 22;
  ASSERT_NE(nullptr, taosArrayPush(definition->databaseDependencies, &dependency));
  SCqSourceBinding binding{};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_LOCAL_TABLE;
  strcpy(binding.syntaxPath, "query/from/0");
  strcpy(binding.originalName, "db1.a");
  strcpy(binding.database, "0.db1");
  strcpy(binding.table, "a");
  binding.dbUid = 11;
  binding.tableUid = 111;
  binding.tableType = TSDB_NORMAL_TABLE;
  ASSERT_NE(nullptr, taosArrayPush(definition->sourceBindings, &binding));
  binding.bindingId = 2;
  strcpy(binding.syntaxPath, "query/from/1");
  strcpy(binding.originalName, "db2.b");
  strcpy(binding.database, "0.db2");
  strcpy(binding.table, "b");
  binding.dbUid = 22;
  binding.tableUid = 222;
  binding.tableType = TSDB_VIRTUAL_CHILD_TABLE;
  binding.suid = 220;
  ASSERT_NE(nullptr, taosArrayPush(definition->sourceBindings, &binding));
  binding = {};
  binding.bindingId = 3;
  binding.parentBindingId = 2;
  binding.sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
  strcpy(binding.syntaxPath, "query/from/1/dependency/0");
  strcpy(binding.originalName, "source.remote.records");
  strcpy(binding.database, "remote");
  strcpy(binding.table, "records");
  strcpy(binding.sourceName, "source");
  binding.sourceInstanceId = 887766;
  ASSERT_NE(nullptr, taosArrayPush(definition->sourceBindings, &binding));
  strcpy(definition->ownerDb, "0.db1");
  definition->ownerDbUid = 11;
}

std::vector<uint8_t> encodeDefinition(const SCqDefinition &definition) {
  int32_t length = tSerializeSCqDefinition(nullptr, 0, &definition);
  EXPECT_GT(length, 0);
  if (length <= 0) return {};
  std::vector<uint8_t> buffer(length);
  EXPECT_EQ(length, tSerializeSCqDefinition(buffer.data(), length, &definition));
  return buffer;
}

TEST(CqDefinitionCodec, preservesSqlBeyondLegacyTopicLimit) {
  SCqCreateReq request = {};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  strcpy(request.topic, "0.cq_long_sql");
  fillDefinition(&request.definition);
  std::string sql = "/*" + std::string(TSDB_MAX_SAVED_SQL_LEN + 64, 'x') + "*/ SELECT _cqstart";
  taosMemoryFree(request.definition.querySql);
  request.definition.querySql = taosStrdup(sql.c_str());
  request.auditSql = taosStrdup(sql.c_str());
  int32_t length = tSerializeSCqCreateReq(nullptr, 0, &request);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> encoded(length);
  ASSERT_EQ(tSerializeSCqCreateReq(encoded.data(), encoded.size(), &request), length);
  SCqCreateReq decoded = {};
  ASSERT_EQ(tDeserializeSCqCreateReq(encoded.data(), encoded.size(), &decoded), TSDB_CODE_SUCCESS);
  EXPECT_EQ(std::string(decoded.definition.querySql), sql);
  EXPECT_EQ(std::string(decoded.auditSql), sql);
  tFreeSCqCreateReq(&decoded);
  tFreeSCqCreateReq(&request);
}

TEST(CqDefinitionCodec, rejectsSqlAboveProtocolBudget) {
  DefinitionOwner definition;
  fillDefinition(&definition.value);
  taosMemoryFree(definition.value.querySql);
  definition.value.querySql = (char*)taosMemoryMalloc(CQ_MAX_SQL_TEXT_BYTES + 1);
  ASSERT_NE(definition.value.querySql, nullptr);
  memset(definition.value.querySql, 'x', CQ_MAX_SQL_TEXT_BYTES);
  definition.value.querySql[CQ_MAX_SQL_TEXT_BYTES] = '\0';
  EXPECT_EQ(tSerializeSCqDefinition(nullptr, 0, &definition.value), TSDB_CODE_INVALID_MSG);
}

std::vector<uint8_t> replaceBindingWireText(const std::vector<uint8_t> &buffer, const std::string &original,
                                           const std::string &replacement) {
  std::vector<uint8_t> originalBytes(original.size() + 8);
  std::vector<uint8_t> replacementBytes(replacement.size() + 8);
  SEncoder encoder{};
  tEncoderInit(&encoder, originalBytes.data(), originalBytes.size());
  EXPECT_EQ(0, tEncodeCStr(&encoder, original.c_str()));
  originalBytes.resize(encoder.pos);
  tEncoderClear(&encoder);
  tEncoderInit(&encoder, replacementBytes.data(), replacementBytes.size());
  EXPECT_EQ(0, tEncodeCStr(&encoder, replacement.c_str()));
  replacementBytes.resize(encoder.pos);
  tEncoderClear(&encoder);
  auto position = std::search(buffer.begin(), buffer.end(), originalBytes.begin(), originalBytes.end());
  EXPECT_NE(buffer.end(), position);
  if (position == buffer.end()) return {};
  std::vector<uint8_t> result(buffer.begin(), position);
  result.insert(result.end(), replacementBytes.begin(), replacementBytes.end());
  result.insert(result.end(), position + originalBytes.size(), buffer.end());
  int32_t frameLength = result.size() - sizeof(int32_t);
  memcpy(result.data(), &frameLength, sizeof(frameLength));
  return result;
}

std::string quoteIdentifier(const std::string &name) {
  std::string quoted = "`";
  for (char character : name) {
    quoted += character;
    if (character == '`') quoted += '`';
  }
  return quoted + '`';
}

template <typename Message>
std::vector<uint8_t> encodeMessage(const Message &message,
                                  int32_t (*serialize)(void *, int32_t, const Message *)) {
  int32_t length = serialize(nullptr, 0, &message);
  EXPECT_GT(length, 0);
  if (length <= 0) return {};
  std::vector<uint8_t> buffer(length);
  EXPECT_EQ(length, serialize(buffer.data(), length, &message));
  return buffer;
}

template <typename Message>
void expectTruncationRejected(const Message &message, int32_t (*serialize)(void *, int32_t, const Message *),
                               int32_t (*deserialize)(void *, int32_t, Message *)) {
  auto buffer = encodeMessage(message, serialize);
  ASSERT_FALSE(buffer.empty());
  Message output{};
  output.protocolVersion = 77;
  for (size_t length = 4; length < buffer.size(); ++length) {
    auto truncated = buffer;
    int32_t frameLength = length - 4;
    memcpy(truncated.data(), &frameLength, sizeof(frameLength));
    EXPECT_NE(0, deserialize(truncated.data(), length, &output)) << length;
    EXPECT_EQ(77, output.protocolVersion);
  }
  int32_t version = 2;
  memcpy(buffer.data() + 4, &version, sizeof(version));
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, deserialize(buffer.data(), buffer.size(), &output));
  EXPECT_EQ(77, output.protocolVersion);
}

int32_t encodeLegacySource(SEncoder *encoder, const SGetExtSourceRsp &source) {
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, source.source_name));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, source.type));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, source.host));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, source.port));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, source.user));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, source.password));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, source.database));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, source.schema_name));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, source.options));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, source.meta_version));
  return tEncodeI64(encoder, source.create_time);
}

int32_t decodeLegacySource(SDecoder *decoder, SGetExtSourceRsp *source) {
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, source->source_name));
  TAOS_CHECK_RETURN(tDecodeI8(decoder, &source->type));
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, source->host));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &source->port));
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, source->user));
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, source->password));
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, source->database));
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, source->schema_name));
  TAOS_CHECK_RETURN(tDecodeCStrTo(decoder, source->options));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &source->meta_version));
  return tDecodeI64(decoder, &source->create_time);
}

SGetExtSourceRsp sourceInfo(const char *name, int64_t identity) {
  SGetExtSourceRsp source{};
  strcpy(source.source_name, name);
  source.type = EXT_SOURCE_MYSQL;
  strcpy(source.host, "localhost");
  source.port = 3306;
  strcpy(source.user, "testuser");
  strcpy(source.password, "test-only-password");
  strcpy(source.database, "remote");
  strcpy(source.schema_name, "schema");
  strcpy(source.options, "{}");
  source.meta_version = identity + 1;
  source.create_time = identity + 2;
  source.sourceInstanceId = identity;
  return source;
}

}

TEST(CqDefinitionCodec, PreservesNanosecondsAndOriginalQuery) {
  SCqDefinition input{};
  cqInitDefinition(&input);
  input.precision = TSDB_TIME_PRECISION_NANO;
  input.start = 1700000000123456789LL;
  input.intervalValue = 7;
  input.intervalUnit = 'u';
  strcpy(input.timezoneName, "UTC");
  strcpy(input.charset, "UTF-8");
  input.querySql = taosStrdup("SELECT now(), '中文', `Q` /* 原文 */ WHERE 1 = 1");
  int32_t length = tSerializeSCqDefinition(nullptr, 0, &input);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> buffer(length);
  ASSERT_EQ(length, tSerializeSCqDefinition(buffer.data(), length, &input));
  SCqDefinition output{};
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), length, &output));
  EXPECT_EQ(input.start, output.start);
  EXPECT_STREQ(input.querySql, output.querySql);
  EXPECT_NE(input.querySql, output.querySql);
  cqDestroyDefinition(&input);
  cqDestroyDefinition(&output);
}

TEST(CqExternalSourceCodec, RejectsNegativeCountWithoutPublishingOutput) {
  uint8_t buffer[64] = {};
  SEncoder encoder{};
  tEncoderInit(&encoder, buffer, sizeof(buffer));
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeI64(&encoder, 78));
  ASSERT_EQ(0, tEncodeI32(&encoder, -1));
  tEndEncode(&encoder);
  SExtSourceHbRsp output{};
  output.globalVer = 99;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSExtSourceHbRsp(buffer, encoder.pos, &output));
  EXPECT_EQ(99, output.globalVer);
  EXPECT_EQ(nullptr, output.pSources);
  tFreeSExtSourceHbRsp(&output);
  tEncoderClear(&encoder);
}

TEST(CqMessageCodec, CreatesDedicatedMessageWithSeparateAuditSql) {
  SCqCreateReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  strcpy(request.topic, "0.cq");
  request.ifNotExists = true;
  cqInitDefinition(&request.definition);
  request.definition.precision = TSDB_TIME_PRECISION_NANO;
  request.definition.start = 1234567;
  request.definition.intervalValue = 1;
  request.definition.intervalUnit = 's';
  strcpy(request.definition.timezoneName, "UTC");
  strcpy(request.definition.charset, "UTF-8");
  request.definition.querySql = taosStrdup("select now()");
  request.auditSql = taosStrdup("create topic cq as continuous query start(1) interval(1s) select now()");
  int32_t length = tSerializeSCqCreateReq(nullptr, 0, &request);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> buffer(length);
  ASSERT_EQ(length, tSerializeSCqCreateReq(buffer.data(), length, &request));
  SCqCreateReq output{};
  ASSERT_EQ(0, tDeserializeSCqCreateReq(buffer.data(), length, &output));
  EXPECT_STREQ(request.definition.querySql, output.definition.querySql);
  EXPECT_STREQ(request.auditSql, output.auditSql);
  EXPECT_TRUE(output.ifNotExists);
  EXPECT_NE(TDMT_MND_CQ_CREATE, TDMT_MND_TMQ_CREATE_TOPIC);
  EXPECT_EQ(TDMT_MND_EXT_MSG_MIN >> 8, TDMT_MND_CQ_GET_SOURCE_BINDING_RSP >> 8);
  cqDestroyDefinition(&request.definition);
  cqDestroyDefinition(&output.definition);
  taosMemoryFree(request.auditSql);
  taosMemoryFree(output.auditSql);
}

TEST(CqDefinitionCodec, RoundTripsAllBindingsAndOwnsIndependentCopies) {
  DefinitionOwner input;
  DefinitionOwner decoded;
  DefinitionOwner cloned;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  auto buffer = encodeDefinition(input.value);
  ASSERT_FALSE(buffer.empty());
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &decoded.value));
  EXPECT_EQ(1, decoded.value.protocolVersion);
  EXPECT_EQ(1, decoded.value.sqlVersion);
  EXPECT_EQ(6, decoded.value.firstDayOfWeek);
  EXPECT_STREQ("0.createdb", decoded.value.creationDb);
  EXPECT_STREQ("UTF-8", decoded.value.charset);
  EXPECT_STREQ("America/New_York", decoded.value.timezoneName);
  EXPECT_EQ(input.value.start, decoded.value.start);
  EXPECT_EQ(input.value.end, decoded.value.end);
  EXPECT_EQ(input.value.delayTicks, decoded.value.delayTicks);
  EXPECT_EQ(input.value.intervalValue, decoded.value.intervalValue);
  EXPECT_EQ(input.value.intervalUnit, decoded.value.intervalUnit);
  EXPECT_EQ(3, taosArrayGetSize(decoded.value.sourceBindings));
  EXPECT_EQ(2, taosArrayGetSize(decoded.value.databaseDependencies));
  for (size_t index = 0; index < 3; ++index) {
    auto *expected = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, index));
    auto *actual = static_cast<SCqSourceBinding *>(taosArrayGet(decoded.value.sourceBindings, index));
    EXPECT_EQ(expected->bindingId, actual->bindingId);
    EXPECT_EQ(expected->parentBindingId, actual->parentBindingId);
    EXPECT_EQ(expected->sourceKind, actual->sourceKind);
    EXPECT_STREQ(expected->syntaxPath, actual->syntaxPath);
    EXPECT_STREQ(expected->originalName, actual->originalName);
    EXPECT_STREQ(expected->database, actual->database);
    EXPECT_STREQ(expected->schema, actual->schema);
    EXPECT_STREQ(expected->table, actual->table);
    EXPECT_STREQ(expected->sourceName, actual->sourceName);
    EXPECT_EQ(expected->dbUid, actual->dbUid);
    EXPECT_EQ(expected->tableUid, actual->tableUid);
    EXPECT_EQ(expected->suid, actual->suid);
    EXPECT_EQ(expected->tableType, actual->tableType);
    EXPECT_EQ(expected->sourceInstanceId, actual->sourceInstanceId);
  }
  ASSERT_EQ(0, cqCloneDefinition(&decoded.value, &cloned.value));
  EXPECT_NE(cloned.value.sourceBindings, decoded.value.sourceBindings);
  EXPECT_NE(cloned.value.databaseDependencies, decoded.value.databaseDependencies);
  EXPECT_NE(cloned.value.querySql, decoded.value.querySql);
  std::string original = input.value.querySql;
  cqDestroyDefinition(&input.value);
  cqDestroyDefinition(&decoded.value);
  std::fill(buffer.begin(), buffer.end(), 0xff);
  EXPECT_STREQ(original.c_str(), cloned.value.querySql);
  EXPECT_STREQ("0.db1", cloned.value.ownerDb);
  EXPECT_EQ(11, cloned.value.ownerDbUid);
  EXPECT_EQ(0, cqValidateDefinition(&cloned.value, nullptr));
  SCqTimeConfig time{};
  ASSERT_EQ(0, cqDefinitionToTimeConfig(&cloned.value, nullptr, &time));
  EXPECT_EQ(TSDB_TIME_PRECISION_NANO, time.precision);
  EXPECT_EQ(1700000000123456789LL, time.start);
  EXPECT_EQ(2000000123, time.delayTicks);
  EXPECT_TRUE(time.hasEnd);
}

TEST(CqDefinitionCodec, CalendarDecodeSeparatesNumbersFromRuntimeTimezone) {
  DefinitionOwner input;
  DefinitionOwner decoded;
  fillDefinition(&input.value);
  input.value.intervalUnit = 'n';
  input.value.intervalValue = 1;
  input.value.hasEnd = false;
  input.value.end = 0;
#ifdef TD_ASTRA
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, cqValidateDefinitionStructure(&input.value));
#else
  auto buffer = encodeDefinition(input.value);
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &decoded.value));
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateDefinition(&decoded.value, nullptr));
  timezone_t timezone = tzalloc(decoded.value.timezoneName);
  ASSERT_NE(nullptr, timezone);
  SCqTimeConfig config{};
  EXPECT_EQ(0, cqDefinitionToTimeConfig(&decoded.value, timezone, &config));
  EXPECT_EQ(timezone, config.timezone);
  EXPECT_FALSE(config.hasEnd);
  EXPECT_EQ(0, config.end);
  tzfree(timezone);
#endif
}

TEST(CqDefinitionCodec, RejectsInvalidFieldsWithSpecificErrors) {
  struct Mutation {
    std::function<void(SCqDefinition &)> apply;
    int32_t code;
  };
  std::vector<Mutation> mutations = {
      {[](SCqDefinition &value) { value.protocolVersion = 2; }, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED},
      {[](SCqDefinition &value) { value.sqlVersion = 2; }, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED},
      {[](SCqDefinition &value) { value.precision = -1; }, TSDB_CODE_TMQ_CQ_INVALID_TIME},
      {[](SCqDefinition &value) { value.start = 0; }, TSDB_CODE_TMQ_CQ_INVALID_TIME},
      {[](SCqDefinition &value) { value.end = value.start; }, TSDB_CODE_TMQ_CQ_INVALID_TIME},
      {[](SCqDefinition &value) { value.delayTicks = -1; }, TSDB_CODE_TMQ_CQ_INVALID_TIME},
      {[](SCqDefinition &value) { value.intervalValue = INT64_MAX; value.intervalUnit = 'y'; }, TSDB_CODE_TMQ_CQ_TIME_OVERFLOW},
      {[](SCqDefinition &value) { value.intervalUnit = 'x'; }, TSDB_CODE_TMQ_CQ_INVALID_TIME},
      {[](SCqDefinition &value) { value.firstDayOfWeek = -1; }, TSDB_CODE_INVALID_MSG},
      {[](SCqDefinition &value) { value.firstDayOfWeek = 7; }, TSDB_CODE_INVALID_MSG},
      {[](SCqDefinition &value) { value.timezoneName[0] = 0; }, TSDB_CODE_INVALID_MSG},
      {[](SCqDefinition &value) { memset(value.charset, 'a', sizeof(value.charset)); }, TSDB_CODE_INVALID_MSG},
      {[](SCqDefinition &value) { value.querySql[0] = 0; }, TSDB_CODE_INVALID_MSG},
      {[](SCqDefinition &value) { value.ownerDbUid = 999; }, TSDB_CODE_INVALID_MSG}};
  for (size_t index = 0; index < mutations.size(); ++index) {
    SCOPED_TRACE(index);
    DefinitionOwner input;
    fillDefinition(&input.value);
    fillBindings(&input.value);
    mutations[index].apply(input.value);
    EXPECT_EQ(mutations[index].code, tSerializeSCqDefinition(nullptr, 0, &input.value));
  }
}

TEST(CqDefinitionCodec, RejectsDuplicateBindingsBrokenPathsAndInvalidIdentities) {
  for (int32_t scenario = 0; scenario < 12; ++scenario) {
    SCOPED_TRACE(scenario);
    DefinitionOwner input;
    fillDefinition(&input.value);
    fillBindings(&input.value);
    auto *first = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 0));
    auto *second = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 1));
    auto *external = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 2));
    switch (scenario) {
      case 0: second->bindingId = first->bindingId; break;
      case 1: strcpy(second->syntaxPath, first->syntaxPath); break;
      case 2: external->parentBindingId = 7; break;
      case 3: external->parentBindingId = 3; break;
      case 4: strcpy(external->syntaxPath, "query/from/0/dependency/0"); break;
      case 5: external->sourceInstanceId = 0; break;
      case 6: first->tableUid = 0; break;
      case 7: second->suid = 0; break;
      case 8: first->originalName[0] = 0; break;
      case 9: first->dbUid = 22; break;
      case 10: strcpy(first->schema, "invalid_local_schema"); break;
      case 11: memset(external->schema, 'a', sizeof(external->schema)); break;
    }
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSCqDefinition(nullptr, 0, &input.value));
  }
}

void fillSystemBinding(SCqDefinition* definition, const char* database) {
  fillDefinition(definition);
  definition->sourceBindings = taosArrayInit(1, sizeof(SCqSourceBinding));
  SCqSourceBinding binding = {};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_SYSTEM_TABLE;
  binding.tableType = TSDB_SYSTEM_TABLE;
  strcpy(binding.syntaxPath, "q/1");
  strcpy(binding.originalName, "information_schema.ins_databases");
  tstrncpy(binding.database, database, sizeof(binding.database));
  strcpy(binding.table, "ins_databases");
  ASSERT_NE(taosArrayPush(definition->sourceBindings, &binding), nullptr);
}

TEST(CqDefinitionCodec, PreservesSystemSourcesWithoutRequiringCurrentBuiltinRegistration) {
  for (const char* database : {"0.information_schema", "27.performance_schema", "2147483647.information_schema"}) {
    DefinitionOwner input;
    fillSystemBinding(&input.value, database);
    auto* binding = (SCqSourceBinding*)taosArrayGet(input.value.sourceBindings, 0);
    strcpy(binding->table, "builtin_from_a_different_version");
    auto wire = encodeDefinition(input.value);
    ASSERT_FALSE(wire.empty());
    DefinitionOwner output;
    ASSERT_EQ(tDeserializeSCqDefinition(wire.data(), wire.size(), &output.value), 0);
    DefinitionOwner cloned;
    ASSERT_EQ(cqCloneDefinition(&output.value, &cloned.value), 0);
    const auto* restored = (SCqSourceBinding*)taosArrayGet(cloned.value.sourceBindings, 0);
    EXPECT_EQ(restored->sourceKind, CQ_SOURCE_SYSTEM_TABLE);
    EXPECT_STREQ(restored->database, database);
    EXPECT_STREQ(restored->table, "builtin_from_a_different_version");
    EXPECT_EQ(restored->tableType, TSDB_SYSTEM_TABLE);
    EXPECT_EQ(restored->dbUid, 0);
    EXPECT_EQ(restored->tableUid, 0);
    EXPECT_EQ(restored->suid, 0);
    EXPECT_EQ(restored->sourceInstanceId, 0);
    EXPECT_STREQ(cloned.value.ownerDb, "");
    EXPECT_EQ(taosArrayGetSize(cloned.value.databaseDependencies), 0);
  }
}

TEST(CqDefinitionCodec, RejectsForgedSystemSourceIdentity) {
  for (const char* database : {"0.userdb", "information_schema", "0.INFORMATION_SCHEMA", "-1.information_schema",
                              "01.information_schema", "2147483648.information_schema", "x.information_schema",
                              "0.other.information_schema", "0.information_schema.extra"}) {
    DefinitionOwner input;
    fillSystemBinding(&input.value, database);
    EXPECT_EQ(tSerializeSCqDefinition(nullptr, 0, &input.value), TSDB_CODE_INVALID_MSG) << database;
  }
  for (int32_t mutation = 0; mutation < 9; ++mutation) {
    SCOPED_TRACE(mutation);
    DefinitionOwner input;
    fillSystemBinding(&input.value, "0.information_schema");
    auto* binding = (SCqSourceBinding*)taosArrayGet(input.value.sourceBindings, 0);
    switch (mutation) {
      case 0: binding->dbUid = 11; break;
      case 1: binding->tableUid = 12; break;
      case 2: binding->suid = 13; break;
      case 3: binding->sourceInstanceId = 14; break;
      case 4: binding->tableType = TSDB_NORMAL_TABLE; break;
      case 5: strcpy(binding->sourceName, "source"); break;
      case 6: strcpy(binding->schema, "public"); break;
      case 7: binding->sourceKind = CQ_SOURCE_LOCAL_TABLE; break;
      case 8: strcpy(input.value.ownerDb, "0.information_schema"); break;
    }
    EXPECT_EQ(tSerializeSCqDefinition(nullptr, 0, &input.value), TSDB_CODE_INVALID_MSG);
  }
  DefinitionOwner input;
  fillSystemBinding(&input.value, "0.information_schema");
  auto wire = encodeDefinition(input.value);
  auto forged = replaceBindingWireText(wire, "0.information_schema", "0.user_database");
  DefinitionOwner output;
  EXPECT_EQ(tDeserializeSCqDefinition(forged.data(), forged.size(), &output.value), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(output.value.sourceBindings, nullptr);
  DefinitionOwner forgedLocal;
  fillDefinition(&forgedLocal.value);
  fillBindings(&forgedLocal.value);
  auto* local = (SCqSourceBinding*)taosArrayGet(forgedLocal.value.sourceBindings, 0);
  auto* dependency = (SCqDatabaseDependency*)taosArrayGet(forgedLocal.value.databaseDependencies, 0);
  strcpy(local->database, "0.information_schema");
  strcpy(dependency->database, "0.information_schema");
  strcpy(forgedLocal.value.ownerDb, "0.information_schema");
  EXPECT_EQ(tSerializeSCqDefinition(nullptr, 0, &forgedLocal.value), TSDB_CODE_INVALID_MSG);
}

TEST(CqDefinitionCodec, AllowsExternalOnlyWithNoLocalOwner) {
  DefinitionOwner input;
  DefinitionOwner decoded;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  SCqSourceBinding external = *static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 2));
  external.parentBindingId = 0;
  strcpy(external.syntaxPath, "query/from/0");
  taosArrayClear(input.value.sourceBindings);
  ASSERT_NE(nullptr, taosArrayPush(input.value.sourceBindings, &external));
  taosArrayClear(input.value.databaseDependencies);
  input.value.ownerDb[0] = 0;
  input.value.ownerDbUid = 0;
  auto buffer = encodeDefinition(input.value);
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &decoded.value));
  EXPECT_EQ(0, decoded.value.ownerDbUid);
  EXPECT_STREQ("", decoded.value.ownerDb);
  EXPECT_EQ(0, taosArrayGetSize(decoded.value.databaseDependencies));
}

TEST(CqDefinitionCodec, PreservesSeparateSchemasForTheSameExternalDatabase) {
  DefinitionOwner input;
  DefinitionOwner output;
  DefinitionOwner copy;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  auto *external = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 2));
  strcpy(external->database, "database.with.dot");
  strcpy(external->schema, "schema.with.dot");
  SCqSourceBinding other = *external;
  other.bindingId = 4;
  strcpy(other.syntaxPath, "query/from/1/dependency/1");
  strcpy(other.schema, "other.schema");
  ASSERT_NE(nullptr, taosArrayPush(input.value.sourceBindings, &other));
  auto buffer = encodeDefinition(input.value);
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &output.value));
  auto *first = static_cast<SCqSourceBinding *>(taosArrayGet(output.value.sourceBindings, 2));
  auto *second = static_cast<SCqSourceBinding *>(taosArrayGet(output.value.sourceBindings, 3));
  EXPECT_STREQ("database.with.dot", first->database);
  EXPECT_STREQ("database.with.dot", second->database);
  EXPECT_STREQ("schema.with.dot", first->schema);
  EXPECT_STREQ("other.schema", second->schema);
  ASSERT_EQ(0, cqCloneDefinition(&output.value, &copy.value));
  cqDestroyDefinition(&output.value);
  auto *cloned = static_cast<SCqSourceBinding *>(taosArrayGet(copy.value.sourceBindings, 2));
  EXPECT_STREQ("schema.with.dot", cloned->schema);
}

TEST(CqDefinitionCodec, PreservesMaximumUnqualifiedNameInWireAndClone) {
  DefinitionOwner input;
  DefinitionOwner output;
  DefinitionOwner copy;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  const std::string originalName(192, 't');
  auto *binding = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 0));
  strcpy(binding->table, originalName.c_str());
  auto buffer = replaceBindingWireText(encodeDefinition(input.value), "db1.a", originalName);
  ASSERT_FALSE(buffer.empty());
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &output.value));
  ASSERT_EQ(0, cqCloneDefinition(&output.value, &copy.value));
  cqDestroyDefinition(&input.value);
  cqDestroyDefinition(&output.value);
  auto *cloned = static_cast<SCqSourceBinding *>(taosArrayGet(copy.value.sourceBindings, 0));
  EXPECT_STREQ(originalName.c_str(), cloned->originalName);
  EXPECT_EQ(buffer, encodeDefinition(copy.value));
}

TEST(CqDefinitionCodec, PreservesMaximumEscapedFourPartNameInWireAndClone) {
  DefinitionOwner input;
  DefinitionOwner output;
  DefinitionOwner copy;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  auto *binding = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 2));
  const std::string namespacePart(64, '`');
  const std::string tablePart(192, '`');
  strcpy(binding->sourceName, namespacePart.c_str());
  strcpy(binding->database, namespacePart.c_str());
  strcpy(binding->schema, namespacePart.c_str());
  strcpy(binding->table, tablePart.c_str());
  const std::string originalName = quoteIdentifier(namespacePart) + "." + quoteIdentifier(namespacePart) + "." +
                                   quoteIdentifier(namespacePart) + "." + quoteIdentifier(tablePart);
  ASSERT_EQ(779, originalName.size());
  auto buffer = replaceBindingWireText(encodeDefinition(input.value), "source.remote.records", originalName);
  ASSERT_FALSE(buffer.empty());
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &output.value));
  ASSERT_EQ(0, cqCloneDefinition(&output.value, &copy.value));
  cqDestroyDefinition(&input.value);
  cqDestroyDefinition(&output.value);
  auto *cloned = static_cast<SCqSourceBinding *>(taosArrayGet(copy.value.sourceBindings, 2));
  EXPECT_STREQ(originalName.c_str(), cloned->originalName);
  EXPECT_STREQ(namespacePart.c_str(), cloned->sourceName);
  EXPECT_STREQ(namespacePart.c_str(), cloned->database);
  EXPECT_STREQ(namespacePart.c_str(), cloned->schema);
  EXPECT_STREQ(tablePart.c_str(), cloned->table);
  EXPECT_EQ(buffer, encodeDefinition(copy.value));
}

TEST(CqDefinitionCodec, PreservesSyntaxPathAtPlatformIndependentWireLimit) {
  DefinitionOwner input;
  DefinitionOwner output;
  DefinitionOwner copy;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  std::string path = "query";
  while (path.size() + 11 <= 4095) path += "/subquery/0";
  path.append(4095 - path.size(), 'x');
  ASSERT_EQ(4095, path.size());
  auto buffer = replaceBindingWireText(encodeDefinition(input.value), "query/from/0", path);
  ASSERT_FALSE(buffer.empty());
  ASSERT_EQ(0, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &output.value));
  ASSERT_EQ(0, cqCloneDefinition(&output.value, &copy.value));
  cqDestroyDefinition(&output.value);
  auto *cloned = static_cast<SCqSourceBinding *>(taosArrayGet(copy.value.sourceBindings, 0));
  EXPECT_STREQ(path.c_str(), cloned->syntaxPath);
  EXPECT_EQ(buffer, encodeDefinition(copy.value));
}

TEST(CqDefinitionCodec, EnforcesStableBindingTextLimitsWithoutTruncationOrPartialOutput) {
  DefinitionOwner input;
  DefinitionOwner output;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  fillDefinition(&output.value);
  fillBindings(&output.value);
  auto *binding = static_cast<SCqSourceBinding *>(taosArrayGet(input.value.sourceBindings, 0));
  EXPECT_EQ(780, CQ_BINDING_ORIGINAL_NAME_LEN);
  EXPECT_EQ(4096, CQ_SYNTAX_PATH_LEN);
  EXPECT_EQ(780, sizeof(binding->originalName));
  EXPECT_EQ(4096, sizeof(binding->syntaxPath));
  char *originalQuery = output.value.querySql;
  SArray *originalBindings = output.value.sourceBindings;
  const auto buffer = encodeDefinition(input.value);
  for (const auto &field : {std::make_pair(std::string("db1.a"), std::string(780, 'n')),
                            std::make_pair(std::string("query/from/0"), std::string(4096, 'p'))}) {
    auto invalid = replaceBindingWireText(buffer, field.first, field.second);
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSCqDefinition(invalid.data(), invalid.size(), &output.value));
    EXPECT_EQ(originalQuery, output.value.querySql);
    EXPECT_EQ(originalBindings, output.value.sourceBindings);
  }
  memset(binding->originalName, 'n', sizeof(binding->originalName));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSCqDefinition(nullptr, 0, &input.value));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, cqCloneDefinition(&input.value, &output.value));
  EXPECT_EQ(originalQuery, output.value.querySql);
  EXPECT_EQ(originalBindings, output.value.sourceBindings);
  strcpy(binding->originalName, "db1.a");
  memset(binding->syntaxPath, 'p', sizeof(binding->syntaxPath));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSCqDefinition(nullptr, 0, &input.value));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, cqCloneDefinition(&input.value, &output.value));
  EXPECT_EQ(originalQuery, output.value.querySql);
  EXPECT_EQ(originalBindings, output.value.sourceBindings);
}

TEST(CqDefinitionCodec, RejectsTruncationAndMalformedWireWithoutChangingOutput) {
  DefinitionOwner input;
  DefinitionOwner output;
  fillDefinition(&input.value);
  fillBindings(&input.value);
  fillDefinition(&output.value);
  char *originalOutput = output.value.querySql;
  auto buffer = encodeDefinition(input.value);
  for (size_t length = 4; length < buffer.size(); ++length) {
    std::vector<uint8_t> truncated(buffer.begin(), buffer.begin() + length);
    int32_t frameLength = length - 4;
    memcpy(truncated.data(), &frameLength, sizeof(frameLength));
    EXPECT_NE(0, tDeserializeSCqDefinition(truncated.data(), length, &output.value)) << length;
    ASSERT_EQ(originalOutput, output.value.querySql);
  }
  struct WireMutation { size_t offset; int32_t value; int32_t code; };
  for (const auto &mutation : {WireMutation{4, 2, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED},
                               WireMutation{8, 2, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED},
                               WireMutation{12, 7, TSDB_CODE_TMQ_CQ_INVALID_TIME}}) {
    auto invalid = buffer;
    memcpy(invalid.data() + mutation.offset, &mutation.value, sizeof(mutation.value));
    EXPECT_EQ(mutation.code, tDeserializeSCqDefinition(invalid.data(), invalid.size(), &output.value));
    EXPECT_EQ(originalOutput, output.value.querySql);
  }
  auto invalid = buffer;
  invalid[24] = 2;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSCqDefinition(invalid.data(), invalid.size(), &output.value));
  invalid = buffer;
  std::fill(invalid.begin() + 50, invalid.begin() + 55, 0xff);
  EXPECT_NE(0, tDeserializeSCqDefinition(invalid.data(), invalid.size(), &output.value));
  invalid = buffer;
  const std::string path = "query/from/1";
  auto match = std::search(invalid.begin(), invalid.end(), path.begin(), path.end());
  ASSERT_NE(invalid.end(), match);
  *(match + path.size() - 1) = '0';
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSCqDefinition(invalid.data(), invalid.size(), &output.value));
  EXPECT_EQ(originalOutput, output.value.querySql);
}

TEST(CqMessageCodec, PreservesCapabilityBitsWithoutAdvertisingDefaults) {
  SCqCapabilityReq request{CQ_PROTOCOL_VERSION, CQ_CAPABILITY_DEFINITION | CQ_CAPABILITY_PERSISTENT_CREATE};
  auto buffer = encodeMessage(request, tSerializeSCqCapabilityReq);
  SCqCapabilityReq decoded{};
  ASSERT_EQ(0, tDeserializeSCqCapabilityReq(buffer.data(), buffer.size(), &decoded));
  EXPECT_EQ(request.requiredCapabilities, decoded.requiredCapabilities);
  SCqCapabilityRsp response{CQ_PROTOCOL_VERSION, 0};
  buffer = encodeMessage(response, tSerializeSCqCapabilityRsp);
  SCqCapabilityRsp output{};
  ASSERT_EQ(0, tDeserializeSCqCapabilityRsp(buffer.data(), buffer.size(), &output));
  EXPECT_EQ(0, output.capabilities);
  response.capabilities = CQ_CAPABILITY_DEFINITION | CQ_CAPABILITY_SOURCE_BINDING | CQ_CAPABILITY_PERSISTENT_CREATE |
                          CQ_CAPABILITY_RELIABLE_FETCH;
  buffer = encodeMessage(response, tSerializeSCqCapabilityRsp);
  ASSERT_EQ(0, tDeserializeSCqCapabilityRsp(buffer.data(), buffer.size(), &output));
  EXPECT_EQ(response.capabilities, output.capabilities);
  response.capabilities = uint64_t{1} << 63;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, tSerializeSCqCapabilityRsp(nullptr, 0, &response));
}

TEST(CqMessageCodec, WorkerCapabilityBindsResponseToStartupIdentity) {
  EXPECT_EQ(TDMT_SCH_CQ_QUERY_CAPABILITY_RSP, TDMT_SCH_CQ_QUERY_CAPABILITY + 1);
  EXPECT_EQ(TDMT_SCH_CQ_QUERY_RSP, TDMT_SCH_CQ_QUERY + 1);
  EXPECT_EQ(TDMT_SCH_CQ_FETCH_RSP, TDMT_SCH_CQ_FETCH + 1);

  SCqWorkerCapabilityReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  request.requiredCapabilities = CQ_CAPABILITY_QUERY_EXECUTION;
  request.nodeType = CQ_WORKER_NODE_QNODE;
  request.nodeId = QNODE_HANDLE;
  request.header.vgId = 17;
  auto buffer = encodeMessage(request, tSerializeSCqWorkerCapabilityReq);
  ASSERT_GE(buffer.size(), sizeof(SMsgHead));
  const SMsgHead *head = reinterpret_cast<const SMsgHead *>(buffer.data());
  EXPECT_EQ(17, ntohl(head->vgId));
  EXPECT_EQ(buffer.size(), ntohl(head->contLen));
  SCqWorkerCapabilityReq decodedRequest{};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSCqWorkerCapabilityReq(buffer.data(), buffer.size(), &decodedRequest));
  EXPECT_EQ(17, decodedRequest.header.vgId);
  EXPECT_EQ(request.requiredCapabilities, decodedRequest.requiredCapabilities);
  EXPECT_EQ(request.nodeType, decodedRequest.nodeType);
  EXPECT_EQ(request.nodeId, decodedRequest.nodeId);

  SMsgHead *hostHead = reinterpret_cast<SMsgHead *>(buffer.data());
  hostHead->vgId = 17;
  hostHead->contLen = static_cast<uint32_t>(buffer.size());
  SCqWorkerCapabilityReq hostDecodedRequest{};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSCqWorkerCapabilityReq(buffer.data(), buffer.size(), &hostDecodedRequest));
  EXPECT_EQ(17, hostDecodedRequest.header.vgId);

  SCqWorkerCapabilityRsp response{};
  response.protocolVersion = CQ_PROTOCOL_VERSION;
  response.capabilities = CQ_CAPABILITY_QUERY_EXECUTION;
  response.nodeType = CQ_WORKER_NODE_QNODE;
  response.nodeId = QNODE_HANDLE;
  response.startupId = 0x1122334455667788LL;
  buffer = encodeMessage(response, tSerializeSCqWorkerCapabilityRsp);
  SCqWorkerCapabilityRsp decodedResponse{};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSCqWorkerCapabilityRsp(buffer.data(), buffer.size(), &decodedResponse));
  EXPECT_EQ(response.capabilities, decodedResponse.capabilities);
  EXPECT_EQ(response.nodeType, decodedResponse.nodeType);
  EXPECT_EQ(response.nodeId, decodedResponse.nodeId);
  EXPECT_EQ(response.startupId, decodedResponse.startupId);

  decodedResponse.startupId = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG,
            tSerializeSCqWorkerCapabilityRsp(nullptr, 0, &decodedResponse));
}

TEST(CqMessageCodec, QueryEnvelopeCarriesStartupIdentityAndOriginalKind) {
  SSubQueryMsg request{};
  request.header.vgId = 7;
  request.queryId = 11;
  request.clientId = 12;
  request.taskId = 13;
  request.execId = 2;
  request.cqMode = 1;
  request.cqVersion = CQ_PROTOCOL_VERSION;
  request.cqStartupId = 0x2233445566778899LL;
  request.cqOriginalMsgType = TDMT_SCH_QUERY;
  request.correlation.rootExecutionId = 31;
  request.correlation.rootQueryId = 32;
  request.correlation.rootClientId = 33;
  request.correlation.executionGeneration = 1;
  request.correlation.templateId = -1;
  request.correlation.cqMode = CQ_QUERY_MODE_DISPATCH;
  request.correlation.cqVersion = CQ_PROTOCOL_VERSION;
  request.subEndPoints = taosArrayInit(0, POINTER_BYTES);
  ASSERT_NE(nullptr, request.subEndPoints);

  int32_t length = tSerializeSSubQueryMsg(nullptr, 0, &request);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> buffer(length);
  ASSERT_EQ(length, tSerializeSSubQueryMsg(buffer.data(), buffer.size(), &request));

  SSubQueryMsg decoded{};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSSubQueryMsg(buffer.data(), buffer.size(), &decoded));
  EXPECT_EQ(request.cqMode, decoded.cqMode);
  EXPECT_EQ(request.cqVersion, decoded.cqVersion);
  EXPECT_EQ(request.cqStartupId, decoded.cqStartupId);
  EXPECT_EQ(request.cqOriginalMsgType, decoded.cqOriginalMsgType);
  EXPECT_EQ(CQ_QUERY_MODE_DISPATCH, decoded.correlation.cqMode);
  EXPECT_EQ(CQ_PROTOCOL_VERSION, decoded.correlation.cqVersion);
  tFreeSSubQueryMsg(&decoded);

  request.cqMode = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSSubQueryMsg(nullptr, 0, &request));
  request.cqMode = 1;
  request.cqStartupId = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSSubQueryMsg(nullptr, 0, &request));
  taosArrayDestroy(request.subEndPoints);
}

TEST(CqMessageCodec, FetchEnvelopeCarriesSequenceAndWorkerIdentity) {
  SResFetchReq request{};
  request.header.vgId = 7;
  request.queryId = 11;
  request.clientId = 12;
  request.taskId = 13;
  request.srcTaskId = 14;
  request.execId = 2;
  request.cqMode = 1;
  request.cqVersion = CQ_PROTOCOL_VERSION;
  request.cqStartupId = 0x33445566778899aaLL;
  request.cqFetchSeq = 9;
  request.cqFetchRole = CQ_FETCH_ROLE_ROOT;

  int32_t length = tSerializeSResFetchReq(nullptr, 0, &request, false, false);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> buffer(length);
  ASSERT_EQ(length, tSerializeSResFetchReq(buffer.data(), buffer.size(), &request, false, false));

  SResFetchReq decoded{};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSResFetchReq(buffer.data(), buffer.size(), &decoded));
  EXPECT_EQ(request.cqMode, decoded.cqMode);
  EXPECT_EQ(request.cqVersion, decoded.cqVersion);
  EXPECT_EQ(request.cqStartupId, decoded.cqStartupId);
  EXPECT_EQ(request.cqFetchSeq, decoded.cqFetchSeq);
  EXPECT_EQ(request.cqFetchRole, decoded.cqFetchRole);
  tDestroySResFetchReq(&decoded);

  request.cqFetchRole = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSResFetchReq(nullptr, 0, &request, false, false));
  request.cqFetchRole = CQ_FETCH_ROLE_EXCHANGE;
  request.cqFetchSeq = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSResFetchReq(nullptr, 0, &request, false, false));
}

TEST(CqMessageCodec, QueryEnvelopeCarriesDownstreamFetchIdentity) {
  SSubQueryMsg request{};
  request.header.vgId = 7;
  request.queryId = 11;
  request.clientId = 12;
  request.taskId = 13;
  request.execId = 2;
  request.cqMode = CQ_QUERY_MODE_DISPATCH;
  request.cqVersion = CQ_PROTOCOL_VERSION;
  request.cqStartupId = 0x445566778899aabbLL;
  request.cqOriginalMsgType = TDMT_SCH_MERGE_QUERY;
  request.subEndPoints = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(nullptr, request.subEndPoints);

  SDownstreamSourceNode *source =
      static_cast<SDownstreamSourceNode *>(taosMemoryCalloc(1, sizeof(SDownstreamSourceNode)));
  ASSERT_NE(nullptr, source);
  source->type = QUERY_NODE_DOWNSTREAM_SOURCE;
  source->clientId = 12;
  source->taskId = 13;
  source->sId = 14;
  source->execId = 2;
  source->fetchMsgType = TDMT_SCH_CQ_FETCH;
  source->cqMode = CQ_QUERY_MODE_DISPATCH;
  source->cqVersion = CQ_PROTOCOL_VERSION;
  source->cqFetchRole = CQ_FETCH_ROLE_EXCHANGE;
  source->cqStartupId = 0x5566778899aabbccLL;
  ASSERT_NE(nullptr, taosArrayPush(request.subEndPoints, &source));

  int32_t length = tSerializeSSubQueryMsg(nullptr, 0, &request);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> buffer(length);
  ASSERT_EQ(length, tSerializeSSubQueryMsg(buffer.data(), buffer.size(), &request));

  SSubQueryMsg decoded{};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSSubQueryMsg(buffer.data(), buffer.size(), &decoded));
  ASSERT_EQ(1, taosArrayGetSize(decoded.subEndPoints));
  SDownstreamSourceNode *decodedSource =
      reinterpret_cast<SDownstreamSourceNode *>(taosArrayGetP(decoded.subEndPoints, 0));
  EXPECT_EQ(TDMT_SCH_CQ_FETCH, decodedSource->fetchMsgType);
  EXPECT_EQ(CQ_QUERY_MODE_DISPATCH, decodedSource->cqMode);
  EXPECT_EQ(CQ_PROTOCOL_VERSION, decodedSource->cqVersion);
  EXPECT_EQ(CQ_FETCH_ROLE_EXCHANGE, decodedSource->cqFetchRole);
  EXPECT_EQ(source->cqStartupId, decodedSource->cqStartupId);
  tFreeSSubQueryMsg(&decoded);
  tFreeSSubQueryMsg(&request);
}

TEST(CqMessageCodec, RejectsTruncatedCreateWithoutPublishingOrLosingOwnedFields) {
  SCqCreateReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  strcpy(request.topic, "0.cq");
  fillDefinition(&request.definition);
  fillBindings(&request.definition);
  auto buffer = encodeMessage(request, tSerializeSCqCreateReq);
  SCqCreateReq output{};
  strcpy(output.topic, "0.original");
  fillDefinition(&output.definition);
  output.auditSql = taosStrdup("original audit");
  char *originalQuery = output.definition.querySql;
  char *originalAudit = output.auditSql;
  for (size_t length = 4; length < buffer.size(); ++length) {
    std::vector<uint8_t> truncated(buffer.begin(), buffer.begin() + length);
    int32_t frameLength = length - 4;
    memcpy(truncated.data(), &frameLength, sizeof(frameLength));
    EXPECT_NE(0, tDeserializeSCqCreateReq(truncated.data(), length, &output)) << length;
    ASSERT_EQ(originalQuery, output.definition.querySql);
    ASSERT_EQ(originalAudit, output.auditSql);
    ASSERT_STREQ("0.original", output.topic);
  }
  EXPECT_EQ(0, tDeserializeSCqCreateReq(buffer.data(), buffer.size(), &output));
  EXPECT_EQ(nullptr, output.auditSql);
  EXPECT_STREQ(request.definition.querySql, output.definition.querySql);
  auto invalid = buffer;
  int32_t version = 2;
  memcpy(invalid.data() + 4, &version, sizeof(version));
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, tDeserializeSCqCreateReq(invalid.data(), invalid.size(), &output));
  invalid = buffer;
  invalid[8] = 0xff;
  invalid[9] = 0xff;
  invalid[10] = 0xff;
  EXPECT_NE(0, tDeserializeSCqCreateReq(invalid.data(), invalid.size(), &output));
  tFreeSCqCreateReq(&request);
  tFreeSCqCreateReq(&output);
}

TEST(CqMessageCodec, OrdinaryCreateRetainsOriginalWireFormatAndNumbers) {
  EXPECT_EQ(0, offsetof(SCqCreateReq, definition) % alignof(SCqDefinition));
  EXPECT_EQ(0, offsetof(SCqGetDefinitionRsp, definition) % alignof(SCqDefinition));
  SCMCreateTopicReq request{};
  strcpy(request.name, "0.regular");
  request.igExists = 1;
  request.subType = TOPIC_SUB_TYPE__COLUMN;
  request.withMeta = 0;
  strcpy(request.subDbName, "0.db");
  strcpy(request.subStbName, "0.db.stb");
  request.ast = const_cast<char *>("{\"type\":1}");
  request.sql = const_cast<char *>("create topic regular as select * from db.stb");
  request.reload = 0;
  auto actual = encodeMessage(request, tSerializeSCMCreateTopicReq);
  std::vector<uint8_t> expected(actual.size());
  SEncoder encoder{};
  tEncoderInit(&encoder, expected.data(), expected.size());
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeCStr(&encoder, request.name));
  ASSERT_EQ(0, tEncodeI8(&encoder, request.igExists));
  ASSERT_EQ(0, tEncodeI8(&encoder, request.subType));
  ASSERT_EQ(0, tEncodeI8(&encoder, request.withMeta));
  ASSERT_EQ(0, tEncodeCStr(&encoder, request.subDbName));
  ASSERT_EQ(0, tEncodeCStr(&encoder, request.subStbName));
  ASSERT_EQ(0, tEncodeI32(&encoder, strlen(request.ast)));
  ASSERT_EQ(0, tEncodeCStr(&encoder, request.ast));
  ASSERT_EQ(0, tEncodeI32(&encoder, strlen(request.sql)));
  ASSERT_EQ(0, tEncodeCStr(&encoder, request.sql));
  ASSERT_EQ(0, tEncodeI8(&encoder, request.reload));
  tEndEncode(&encoder);
  EXPECT_EQ(expected, actual);
  EXPECT_EQ(1, TOPIC_SUB_TYPE__DB);
  EXPECT_EQ(2, TOPIC_SUB_TYPE__TABLE);
  EXPECT_EQ(3, TOPIC_SUB_TYPE__COLUMN);
  EXPECT_EQ(4, TOPIC_SUB_TYPE__CQ);
  EXPECT_EQ(TDMT_MND_VERIFY_RELOAD_PROBE_RSP + 1, TDMT_MND_CREATE_STREAM_NOTIFY_PERSIST);
  EXPECT_EQ(TDMT_MND_CREATE_STREAM_NOTIFY_PERSIST_RSP + 1, TDMT_MND_REBUILD_LAST_CACHE);
  EXPECT_EQ(TDMT_MND_LAST_CACHE_TIMER_RSP + 1, TDMT_MND_CQ_CAPABILITY);
  EXPECT_EQ(TDMT_MND_CQ_GET_SOURCE_BINDING_RSP + 1, TDMT_MND_CQ_SUBSCRIBE_PREPARE);
  EXPECT_EQ(TDMT_MND_CQ_SUBSCRIBE_ABORT_RSP + 1, TDMT_MND_CQ_POSITION);
  EXPECT_EQ(TDMT_MND_CQ_POSITION_RSP + 1, TDMT_MND_EXT_MSG_MAX);
  EXPECT_EQ(TDMT_MND_CQ_CAPABILITY >> 8, TDMT_MND_CQ_POSITION_RSP >> 8);
  tEncoderClear(&encoder);
}

TEST(CqDefinitionCodec, RejectsInvalidCountsAndUnterminatedQuery) {
  DefinitionOwner input;
  DefinitionOwner output;
  fillDefinition(&input.value);
  auto buffer = encodeDefinition(input.value);
  SDecoder decoder{};
  tDecoderInit(&decoder, buffer.data(), buffer.size());
  ASSERT_EQ(0, tStartDecode(&decoder));
  decoder.pos = 46;
  char *text = nullptr;
  ASSERT_EQ(0, tDecodeCStr(&decoder, &text));
  ASSERT_EQ(0, tDecodeCStr(&decoder, &text));
  ASSERT_EQ(0, tDecodeCStr(&decoder, &text));
  ASSERT_EQ(0, tDecodeCStr(&decoder, &text));
  ASSERT_EQ(0, tDecodeCStr(&decoder, &text));
  int8_t firstDay = 0;
  ASSERT_EQ(0, tDecodeI8(&decoder, &firstDay));
  ASSERT_EQ(0, tDecodeCStr(&decoder, &text));
  ASSERT_EQ(0, tDecodeCStr(&decoder, &text));
  size_t countOffset = decoder.pos + 4;
  size_t queryEndOffset = countOffset - 1;
  tDecoderClear(&decoder);
  for (int32_t count : {-1, 1, CQ_MAX_SOURCE_BINDINGS + 1, INT32_MAX}) {
    auto invalid = buffer;
    memcpy(invalid.data() + countOffset, &count, sizeof(count));
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSCqDefinition(invalid.data(), invalid.size(), &output.value));
    EXPECT_EQ(nullptr, output.value.querySql);
  }
  buffer[queryEndOffset] = 'x';
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSCqDefinition(buffer.data(), buffer.size(), &output.value));
}

TEST(CqMessageCodec, ErrorsExposeAssignedCodesAndDescriptions) {
  EXPECT_EQ(static_cast<int32_t>(0x8000401E), TSDB_CODE_TMQ_CQ_COMPLETE);
  EXPECT_EQ(static_cast<int32_t>(0x8000401F), TSDB_CODE_TMQ_CQ_CONTEXT_LOST);
  EXPECT_EQ(static_cast<int32_t>(0x80004020), TSDB_CODE_TMQ_CQ_GROUP_OCCUPIED);
  EXPECT_EQ(static_cast<int32_t>(0x80004021), TSDB_CODE_TMQ_CQ_NO_GROUP);
  EXPECT_EQ(static_cast<int32_t>(0x80004025), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(static_cast<int32_t>(0x80004026), TSDB_CODE_TMQ_CQ_PRECISION_CHANGED);
  EXPECT_STREQ("Continuous query completed", tstrerror(TSDB_CODE_TMQ_CQ_COMPLETE));
  EXPECT_STREQ("Continuous query context lost", tstrerror(TSDB_CODE_TMQ_CQ_CONTEXT_LOST));
  EXPECT_STREQ("Continuous query consumer group occupied", tstrerror(TSDB_CODE_TMQ_CQ_GROUP_OCCUPIED));
  EXPECT_STREQ("Continuous query consumer group does not exist", tstrerror(TSDB_CODE_TMQ_CQ_NO_GROUP));
  EXPECT_STREQ("Continuous query state is stale", tstrerror(TSDB_CODE_TMQ_CQ_STALE_STATE));
  EXPECT_STREQ("Continuous query source precision changed", tstrerror(TSDB_CODE_TMQ_CQ_PRECISION_CHANGED));
}

TEST(CqMessageCodec, RejectsMalformedDefinitionSourceAndCapabilityMessages) {
  SCqCapabilityReq capabilityRequest{CQ_PROTOCOL_VERSION, CQ_CAPABILITY_DEFINITION};
  expectTruncationRejected(capabilityRequest, tSerializeSCqCapabilityReq, tDeserializeSCqCapabilityReq);
  SCqCapabilityRsp capabilityResponse{CQ_PROTOCOL_VERSION, CQ_CAPABILITY_SOURCE_BINDING};
  expectTruncationRejected(capabilityResponse, tSerializeSCqCapabilityRsp, tDeserializeSCqCapabilityRsp);
  SCqGetDefinitionReq definitionRequest{};
  definitionRequest.protocolVersion = CQ_PROTOCOL_VERSION;
  definitionRequest.purpose = CQ_DEFINITION_FOR_MANAGEMENT;
  strcpy(definitionRequest.topic, "0.topic");
  expectTruncationRejected(definitionRequest, tSerializeSCqGetDefinitionReq, tDeserializeSCqGetDefinitionReq);
  SCqGetDefinitionRsp definitionResponse{};
  definitionResponse.protocolVersion = CQ_PROTOCOL_VERSION;
  definitionResponse.topicType = TOPIC_SUB_TYPE__COLUMN;
  definitionResponse.topicUid = 123;
  expectTruncationRejected(definitionResponse, tSerializeSCqGetDefinitionRsp, tDeserializeSCqGetDefinitionRsp);
  SCqGetSourceBindingReq sourceRequest{};
  sourceRequest.protocolVersion = CQ_PROTOCOL_VERSION;
  strcpy(sourceRequest.sourceName, "source");
  expectTruncationRejected(sourceRequest, tSerializeSCqGetSourceBindingReq, tDeserializeSCqGetSourceBindingReq);
  SCqGetSourceBindingRsp sourceResponse{};
  sourceResponse.protocolVersion = CQ_PROTOCOL_VERSION;
  sourceResponse.source = sourceInfo("source", 123);
  expectTruncationRejected(sourceResponse, tSerializeSCqGetSourceBindingRsp, tDeserializeSCqGetSourceBindingRsp);
  auto buffer = encodeMessage(sourceResponse, tSerializeSCqGetSourceBindingRsp);
  int64_t zeroIdentity = 0;
  memcpy(buffer.data() + buffer.size() - sizeof(zeroIdentity), &zeroIdentity, sizeof(zeroIdentity));
  SCqGetSourceBindingRsp output{};
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSCqGetSourceBindingRsp(buffer.data(), buffer.size(), &output));
  EXPECT_EQ(0, output.protocolVersion);
}

TEST(CqMessageCodec, DefinitionResponsesDistinguishOrdinaryTopics) {
  SCqGetDefinitionReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  strcpy(request.topic, "0.topic");
  request.purpose = CQ_DEFINITION_FOR_SUBSCRIBE;
  request.requiredCapabilities = CQ_CAPABILITY_DEFINITION;
  auto buffer = encodeMessage(request, tSerializeSCqGetDefinitionReq);
  SCqGetDefinitionReq decoded{};
  ASSERT_EQ(0, tDeserializeSCqGetDefinitionReq(buffer.data(), buffer.size(), &decoded));
  EXPECT_STREQ(request.topic, decoded.topic);
  EXPECT_EQ(request.purpose, decoded.purpose);
  EXPECT_EQ(request.requiredCapabilities, decoded.requiredCapabilities);
  SCqGetDefinitionRsp response{};
  response.protocolVersion = CQ_PROTOCOL_VERSION;
  response.topicUid = 100;
  for (int8_t topicType : {TOPIC_SUB_TYPE__DB, TOPIC_SUB_TYPE__TABLE, TOPIC_SUB_TYPE__COLUMN}) {
    response.topicType = topicType;
    buffer = encodeMessage(response, tSerializeSCqGetDefinitionRsp);
    EXPECT_EQ(25, buffer.size());
    SCqGetDefinitionRsp output{};
    ASSERT_EQ(0, tDeserializeSCqGetDefinitionRsp(buffer.data(), buffer.size(), &output));
    EXPECT_EQ(topicType, output.topicType);
    EXPECT_EQ(100, output.topicUid);
    EXPECT_EQ(0, output.instanceId);
    EXPECT_EQ(nullptr, output.definition.querySql);
  }
  response.topicType = TOPIC_SUB_TYPE__CQ;
  response.instanceId = 101;
  fillDefinition(&response.definition);
  buffer = encodeMessage(response, tSerializeSCqGetDefinitionRsp);
  SCqGetDefinitionRsp output{};
  ASSERT_EQ(0, tDeserializeSCqGetDefinitionRsp(buffer.data(), buffer.size(), &output));
  EXPECT_EQ(TOPIC_SUB_TYPE__CQ, output.topicType);
  EXPECT_EQ(101, output.instanceId);
  EXPECT_STREQ(response.definition.querySql, output.definition.querySql);
  tFreeSCqGetDefinitionRsp(&response);
  tFreeSCqGetDefinitionRsp(&output);
}

TEST(CqMessageCodec, SourceBindingRequiresPersistentIdentityAndKeepsCompleteMetadata) {
  SCqGetSourceBindingReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  strcpy(request.sourceName, "source");
  auto buffer = encodeMessage(request, tSerializeSCqGetSourceBindingReq);
  SCqGetSourceBindingReq decoded{};
  ASSERT_EQ(0, tDeserializeSCqGetSourceBindingReq(buffer.data(), buffer.size(), &decoded));
  EXPECT_STREQ("source", decoded.sourceName);
  SCqGetSourceBindingRsp response{};
  response.protocolVersion = CQ_PROTOCOL_VERSION;
  response.source = sourceInfo("source", 123456);
  buffer = encodeMessage(response, tSerializeSCqGetSourceBindingRsp);
  SCqGetSourceBindingRsp output{};
  ASSERT_EQ(0, tDeserializeSCqGetSourceBindingRsp(buffer.data(), buffer.size(), &output));
  EXPECT_EQ(123456, output.source.sourceInstanceId);
  EXPECT_STREQ(response.source.password, output.source.password);
  EXPECT_STREQ(response.source.options, output.source.options);
  EXPECT_STREQ(response.source.schema_name, output.source.schema_name);
  EXPECT_EQ(response.source.meta_version, output.source.meta_version);
  response.source.sourceInstanceId = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tSerializeSCqGetSourceBindingRsp(nullptr, 0, &response));
}

TEST(CqExternalSourceCodec, SingleSourcePreservesNewIdentityAndDefaultsLegacyToZero) {
  auto source = sourceInfo("source", 111);
  std::vector<uint8_t> buffer(16384);
  SEncoder encoder{};
  tEncoderInit(&encoder, buffer.data(), buffer.size());
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, encodeLegacySource(&encoder, source));
  tEndEncode(&encoder);
  SGetExtSourceRsp output{};
  output.sourceInstanceId = 999;
  ASSERT_EQ(0, tDeserializeSGetExtSourceRsp(buffer.data(), encoder.pos, &output));
  EXPECT_EQ(0, output.sourceInstanceId);
  EXPECT_STREQ(source.source_name, output.source_name);
  tEncoderClear(&encoder);
  int32_t length = tSerializeSGetExtSourceRsp(buffer.data(), buffer.size(), &source);
  ASSERT_GT(length, 0);
  ASSERT_EQ(0, tDeserializeSGetExtSourceRsp(buffer.data(), length, &output));
  EXPECT_EQ(111, output.sourceInstanceId);
  SDecoder decoder{};
  tDecoderInit(&decoder, buffer.data(), length);
  ASSERT_EQ(0, tStartDecode(&decoder));
  SGetExtSourceRsp legacy{};
  ASSERT_EQ(0, decodeLegacySource(&decoder, &legacy));
  tEndDecode(&decoder);
  EXPECT_STREQ(source.password, legacy.password);
  EXPECT_EQ(source.create_time, legacy.create_time);
  tDecoderClear(&decoder);
}

TEST(CqExternalSourceCodec, AcceptsMinimalLegacyHeartbeatEntry) {
  std::vector<uint8_t> buffer(64);
  SEncoder encoder{};
  tEncoderInit(&encoder, buffer.data(), buffer.size());
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeI64(&encoder, 1));
  ASSERT_EQ(0, tEncodeI32(&encoder, 1));
  SGetExtSourceRsp source{};
  ASSERT_EQ(0, encodeLegacySource(&encoder, source));
  tEndEncode(&encoder);
  SExtSourceHbRsp output{};
  ASSERT_EQ(0, tDeserializeSExtSourceHbRsp(buffer.data(), encoder.pos, &output));
  ASSERT_EQ(1, taosArrayGetSize(output.pSources));
  EXPECT_EQ(0, static_cast<SGetExtSourceRsp *>(taosArrayGet(output.pSources, 0))->sourceInstanceId);
  tFreeSExtSourceHbRsp(&output);
  tEncoderClear(&encoder);
}

TEST(CqExternalSourceCodec, TwoSourceHeartbeatKeepsLegacyArrayLayout) {
  auto first = sourceInfo("first", 111);
  auto second = sourceInfo("second", 222);
  std::vector<uint8_t> buffer(32768);
  SEncoder encoder{};
  tEncoderInit(&encoder, buffer.data(), buffer.size());
  ASSERT_EQ(0, tStartEncode(&encoder));
  ASSERT_EQ(0, tEncodeI64(&encoder, 789));
  ASSERT_EQ(0, tEncodeI32(&encoder, 2));
  ASSERT_EQ(0, encodeLegacySource(&encoder, first));
  ASSERT_EQ(0, encodeLegacySource(&encoder, second));
  tEndEncode(&encoder);
  SExtSourceHbRsp legacyDecoded{};
  ASSERT_EQ(0, tDeserializeSExtSourceHbRsp(buffer.data(), encoder.pos, &legacyDecoded));
  ASSERT_EQ(2, taosArrayGetSize(legacyDecoded.pSources));
  EXPECT_EQ(0, static_cast<SGetExtSourceRsp *>(taosArrayGet(legacyDecoded.pSources, 0))->sourceInstanceId);
  EXPECT_EQ(0, static_cast<SGetExtSourceRsp *>(taosArrayGet(legacyDecoded.pSources, 1))->sourceInstanceId);
  tFreeSExtSourceHbRsp(&legacyDecoded);
  tEncoderClear(&encoder);
  SExtSourceHbRsp input{};
  input.globalVer = 789;
  input.pSources = taosArrayInit(2, sizeof(SGetExtSourceRsp));
  ASSERT_NE(nullptr, taosArrayPush(input.pSources, &first));
  ASSERT_NE(nullptr, taosArrayPush(input.pSources, &second));
  int32_t length = tSerializeSExtSourceHbRsp(buffer.data(), buffer.size(), &input);
  ASSERT_GT(length, 0);
  SExtSourceHbRsp output{};
  ASSERT_EQ(0, tDeserializeSExtSourceHbRsp(buffer.data(), length, &output));
  EXPECT_EQ(111, static_cast<SGetExtSourceRsp *>(taosArrayGet(output.pSources, 0))->sourceInstanceId);
  EXPECT_EQ(222, static_cast<SGetExtSourceRsp *>(taosArrayGet(output.pSources, 1))->sourceInstanceId);
  SDecoder decoder{};
  tDecoderInit(&decoder, buffer.data(), length);
  ASSERT_EQ(0, tStartDecode(&decoder));
  int64_t globalVersion = 0;
  int32_t count = 0;
  ASSERT_EQ(0, tDecodeI64(&decoder, &globalVersion));
  ASSERT_EQ(0, tDecodeI32(&decoder, &count));
  EXPECT_EQ(789, globalVersion);
  EXPECT_EQ(2, count);
  SGetExtSourceRsp legacyFirst{};
  SGetExtSourceRsp legacySecond{};
  ASSERT_EQ(0, decodeLegacySource(&decoder, &legacyFirst));
  ASSERT_EQ(0, decodeLegacySource(&decoder, &legacySecond));
  EXPECT_STREQ("first", legacyFirst.source_name);
  EXPECT_STREQ("second", legacySecond.source_name);
  EXPECT_EQ(first.meta_version, legacyFirst.meta_version);
  EXPECT_EQ(second.create_time, legacySecond.create_time);
  EXPECT_STREQ(second.password, legacySecond.password);
  int32_t tailOffset = decoder.pos + 4;
  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  int32_t wrongCount = 1;
  memcpy(buffer.data() + tailOffset + 4, &wrongCount, sizeof(wrongCount));
  SArray *originalOutput = output.pSources;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, tDeserializeSExtSourceHbRsp(buffer.data(), length, &output));
  EXPECT_EQ(originalOutput, output.pSources);
  tFreeSExtSourceHbRsp(&input);
  tFreeSExtSourceHbRsp(&output);
}
