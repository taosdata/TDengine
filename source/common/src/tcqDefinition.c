#include "tcq.h"

#include "taosdef.h"
#include "systable.h"
#include "tlog.h"

static bool cqValidText(const char *text, size_t capacity, bool required) {
  return text != NULL && (!required || text[0] != '\0') && memchr(text, '\0', capacity) != NULL;
}

static int32_t cqDefinitionError(const char *operation, int32_t code) {
  uError("%s failed, code:%s", operation, tstrerror(code));
  TAOS_RETURN(code);
}

static void cqCopyTimeConfig(const SCqDefinition *definition, timezone_t timezone, SCqTimeConfig *config) {
  *config = (SCqTimeConfig){.precision = definition->precision,
                          .start = definition->start,
                          .hasEnd = definition->hasEnd,
                          .end = definition->end,
                          .intervalValue = definition->intervalValue,
                          .intervalUnit = definition->intervalUnit,
                          .delayTicks = definition->delayTicks,
                          .timezone = timezone};
}

void cqInitDefinition(SCqDefinition *definition) {
  if (definition == NULL) return;
  memset(definition, 0, sizeof(*definition));
  definition->protocolVersion = CQ_PROTOCOL_VERSION;
  definition->sqlVersion = CQ_SQL_VERSION;
}

void cqDestroyDefinition(SCqDefinition *definition) {
  if (definition == NULL) return;
  taosMemoryFree(definition->querySql);
  taosArrayDestroy(definition->sourceBindings);
  taosArrayDestroy(definition->databaseDependencies);
  memset(definition, 0, sizeof(*definition));
}

static bool cqSystemDatabaseDomain(const char *database) {
  const char *separator = strchr(database, '.');
  return separator != NULL && (strcmp(separator + 1, TSDB_INFORMATION_SCHEMA_DB) == 0 ||
                               strcmp(separator + 1, TSDB_PERFORMANCE_SCHEMA_DB) == 0);
}

static bool cqCanonicalSystemDatabase(const char *database) {
  if (!cqSystemDatabaseDomain(database) || database[0] < '0' || database[0] > '9' ||
      (database[0] == '0' && database[1] != '.')) return false;
  int64_t account = 0;
  for (const char *digit = database; *digit != '.'; ++digit) {
    if (*digit < '0' || *digit > '9') return false;
    account = account * 10 + (*digit - '0');
    if (account > INT32_MAX) return false;
  }
  return true;
}

static int32_t cqValidateBindings(const SCqDefinition *definition) {
  size_t bindingCount = taosArrayGetSize(definition->sourceBindings);
  size_t databaseCount = taosArrayGetSize(definition->databaseDependencies);
  if (bindingCount > CQ_MAX_SOURCE_BINDINGS || databaseCount > bindingCount ||
      (definition->sourceBindings != NULL && definition->sourceBindings->elemSize != sizeof(SCqSourceBinding)) ||
      (definition->databaseDependencies != NULL &&
       definition->databaseDependencies->elemSize != sizeof(SCqDatabaseDependency))) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (size_t databaseIndex = 0; databaseIndex < databaseCount; ++databaseIndex) {
    const SCqDatabaseDependency *dependency = taosArrayGet(definition->databaseDependencies, databaseIndex);
    if (!cqValidText(dependency->database, sizeof(dependency->database), true) || dependency->dbUid == 0 ||
        strchr(dependency->database, '.') == NULL) {
      return TSDB_CODE_INVALID_MSG;
    }
    bool used = false;
    for (size_t bindingIndex = 0; bindingIndex < bindingCount; ++bindingIndex) {
      const SCqSourceBinding *binding = taosArrayGet(definition->sourceBindings, bindingIndex);
      if ((binding->sourceKind == CQ_SOURCE_LOCAL_TABLE || binding->sourceKind == CQ_SOURCE_LOCAL_VIEW) &&
          binding->dbUid == dependency->dbUid &&
          strncmp(binding->database, dependency->database, sizeof(binding->database)) == 0) {
        used = true;
      }
    }
    if (!used) return TSDB_CODE_INVALID_MSG;
    for (size_t previous = 0; previous < databaseIndex; ++previous) {
      const SCqDatabaseDependency *other = taosArrayGet(definition->databaseDependencies, previous);
      if (dependency->dbUid == other->dbUid || strcmp(dependency->database, other->database) == 0) {
        return TSDB_CODE_INVALID_MSG;
      }
    }
  }
  const SCqSourceBinding *firstLocal = NULL;
  for (size_t bindingIndex = 0; bindingIndex < bindingCount; ++bindingIndex) {
    const SCqSourceBinding *binding = taosArrayGet(definition->sourceBindings, bindingIndex);
    if (binding->bindingId <= 0 || binding->parentBindingId < 0 ||
        !cqValidText(binding->syntaxPath, sizeof(binding->syntaxPath), true) ||
        !cqValidText(binding->originalName, sizeof(binding->originalName), true) ||
        !cqValidText(binding->database, sizeof(binding->database), false) ||
        !cqValidText(binding->schema, sizeof(binding->schema), false) ||
        !cqValidText(binding->table, sizeof(binding->table), true) ||
        !cqValidText(binding->sourceName, sizeof(binding->sourceName), false) ||
        binding->syntaxPath[0] == '/' || strstr(binding->syntaxPath, "//") != NULL ||
        binding->syntaxPath[strlen(binding->syntaxPath) - 1] == '/') {
      return TSDB_CODE_INVALID_MSG;
    }
    bool foundParent = binding->parentBindingId == 0;
    for (size_t previous = 0; previous < bindingIndex; ++previous) {
      const SCqSourceBinding *other = taosArrayGet(definition->sourceBindings, previous);
      if (binding->bindingId == other->bindingId || strcmp(binding->syntaxPath, other->syntaxPath) == 0) {
        return TSDB_CODE_INVALID_MSG;
      }
      if (binding->parentBindingId == other->bindingId) {
        size_t parentLength = strlen(other->syntaxPath);
        foundParent = strncmp(binding->syntaxPath, other->syntaxPath, parentLength) == 0 &&
                      binding->syntaxPath[parentLength] == '/';
      }
    }
    if (!foundParent) return TSDB_CODE_INVALID_MSG;
    if (binding->sourceKind == CQ_SOURCE_EXTERNAL_TABLE) {
      if (binding->sourceName[0] == '\0' || binding->sourceInstanceId == 0 || binding->dbUid != 0 ||
          binding->tableUid != 0 || binding->suid != 0 || binding->tableType != 0) {
        return TSDB_CODE_INVALID_MSG;
      }
      continue;
    }
    if (binding->sourceKind == CQ_SOURCE_SYSTEM_TABLE) {
      if (!cqCanonicalSystemDatabase(binding->database) || binding->tableType != TSDB_SYSTEM_TABLE ||
          binding->dbUid != 0 || binding->tableUid != 0 || binding->suid != 0 || binding->sourceInstanceId != 0 ||
          binding->sourceName[0] != '\0' || binding->schema[0] != '\0') {
        return TSDB_CODE_INVALID_MSG;
      }
      continue;
    }
    if ((binding->sourceKind != CQ_SOURCE_LOCAL_TABLE && binding->sourceKind != CQ_SOURCE_LOCAL_VIEW) ||
        cqSystemDatabaseDomain(binding->database) ||
        binding->sourceName[0] != '\0' || binding->schema[0] != '\0' || binding->sourceInstanceId != 0 ||
        binding->dbUid == 0 ||
        binding->tableUid == 0 ||
        (binding->sourceKind == CQ_SOURCE_LOCAL_VIEW && binding->tableType != TSDB_VIEW_TABLE) ||
        (binding->sourceKind == CQ_SOURCE_LOCAL_TABLE && binding->tableType != TSDB_SUPER_TABLE &&
         binding->tableType != TSDB_CHILD_TABLE && binding->tableType != TSDB_NORMAL_TABLE &&
         binding->tableType != TSDB_VIRTUAL_NORMAL_TABLE && binding->tableType != TSDB_VIRTUAL_CHILD_TABLE) ||
        ((binding->tableType == TSDB_CHILD_TABLE || binding->tableType == TSDB_VIRTUAL_CHILD_TABLE) &&
         binding->suid == 0)) {
      return TSDB_CODE_INVALID_MSG;
    }
    bool foundDatabase = false;
    for (size_t databaseIndex = 0; databaseIndex < databaseCount; ++databaseIndex) {
      const SCqDatabaseDependency *dependency = taosArrayGet(definition->databaseDependencies, databaseIndex);
      if (binding->dbUid == dependency->dbUid && strcmp(binding->database, dependency->database) == 0) {
        foundDatabase = true;
        break;
      }
    }
    if (!foundDatabase) return TSDB_CODE_INVALID_MSG;
    if (firstLocal == NULL) firstLocal = binding;
  }
  if (firstLocal == NULL) {
    return definition->ownerDb[0] == '\0' && definition->ownerDbUid == 0 ? 0 : TSDB_CODE_INVALID_MSG;
  }
  return strcmp(definition->ownerDb, firstLocal->database) == 0 && definition->ownerDbUid == firstLocal->dbUid
             ? 0
             : TSDB_CODE_INVALID_MSG;
}

int32_t cqValidateDefinitionStructure(const SCqDefinition *definition) {
  if (definition == NULL) return cqDefinitionError(__func__, TSDB_CODE_INVALID_PARA);
  if (definition->protocolVersion != CQ_PROTOCOL_VERSION || definition->sqlVersion != CQ_SQL_VERSION) {
    return cqDefinitionError(__func__, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
  }
  if (!cqValidText(definition->creationDb, sizeof(definition->creationDb), false) ||
      !cqValidText(definition->externalSource, sizeof(definition->externalSource), false) ||
      !cqValidText(definition->externalNs1, sizeof(definition->externalNs1), false) ||
      !cqValidText(definition->externalNs2, sizeof(definition->externalNs2), false) ||
      ((definition->externalNs1[0] != '\0' || definition->externalNs2[0] != '\0') &&
       definition->externalSource[0] == '\0') ||
      !cqValidText(definition->timezoneName, sizeof(definition->timezoneName), true) ||
      !cqValidText(definition->charset, sizeof(definition->charset), true) ||
      !cqValidText(definition->ownerDb, sizeof(definition->ownerDb), false) ||
      !cqValidText(definition->querySql, CQ_MAX_SQL_TEXT_BYTES, true) || definition->firstDayOfWeek < 0 ||
      definition->firstDayOfWeek > 6 || (!definition->hasEnd && definition->end != 0)) {
    return cqDefinitionError(__func__, TSDB_CODE_INVALID_MSG);
  }
  SCqTimeConfig config;
  cqCopyTimeConfig(definition, NULL, &config);
  int32_t code = cqValidateTimeConfigValues(&config);
  if (code == 0) code = cqValidateBindings(definition);
  return code == 0 ? 0 : cqDefinitionError(__func__, code);
}

int32_t cqDefinitionToTimeConfig(const SCqDefinition *definition, timezone_t timezone, SCqTimeConfig *config) {
  if (config == NULL) return cqDefinitionError(__func__, TSDB_CODE_INVALID_PARA);
  TAOS_CHECK_RETURN(cqValidateDefinitionStructure(definition));
  SCqTimeConfig temporary;
  cqCopyTimeConfig(definition, timezone, &temporary);
  TAOS_CHECK_RETURN(cqValidateTimeConfig(&temporary));
  *config = temporary;
  return 0;
}

int32_t cqValidateDefinition(const SCqDefinition *definition, timezone_t timezone) {
  SCqTimeConfig config;
  return cqDefinitionToTimeConfig(definition, timezone, &config);
}

int32_t cqCloneDefinition(const SCqDefinition *source, SCqDefinition *destination) {
  if (destination == NULL) return cqDefinitionError(__func__, TSDB_CODE_INVALID_PARA);
  TAOS_CHECK_RETURN(cqValidateDefinitionStructure(source));
  if (source == destination) return 0;
  SCqDefinition temporary = *source;
  temporary.querySql = taosStrdup(source->querySql);
  temporary.sourceBindings = source->sourceBindings == NULL ? NULL : taosArrayDup(source->sourceBindings, NULL);
  temporary.databaseDependencies =
      source->databaseDependencies == NULL ? NULL : taosArrayDup(source->databaseDependencies, NULL);
  if (temporary.querySql == NULL || (source->sourceBindings != NULL && temporary.sourceBindings == NULL) ||
      (source->databaseDependencies != NULL && temporary.databaseDependencies == NULL)) {
    cqDestroyDefinition(&temporary);
    return cqDefinitionError(__func__, TSDB_CODE_OUT_OF_MEMORY);
  }
  cqDestroyDefinition(destination);
  *destination = temporary;
  uDebug("%s cloned bindings:%zu", __func__, taosArrayGetSize(source->sourceBindings));
  return 0;
}

static int32_t cqDecodeText(SDecoder *decoder, char *destination, size_t capacity, char **allocated) {
  uint8_t *bytes = NULL;
  uint32_t length = 0;
  TAOS_CHECK_RETURN(tDecodeBinary(decoder, &bytes, &length));
  if (length == 0 || length > capacity || bytes[length - 1] != '\0' || memchr(bytes, '\0', length - 1) != NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (allocated != NULL) {
    *allocated = taosMemoryMalloc(length);
    if (*allocated == NULL) return TSDB_CODE_OUT_OF_MEMORY;
    destination = *allocated;
  }
  memcpy(destination, bytes, length);
  return 0;
}

int32_t tEncodeSCqDefinition(SEncoder *encoder, const SCqDefinition *definition) {
  if (encoder == NULL) return TSDB_CODE_INVALID_PARA;
  TAOS_CHECK_RETURN(cqValidateDefinitionStructure(definition));
  TAOS_CHECK_RETURN(tStartEncode(encoder));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, definition->protocolVersion));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, definition->sqlVersion));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, definition->precision));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, definition->start));
  TAOS_CHECK_RETURN(tEncodeBool(encoder, definition->hasEnd));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, definition->end));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, definition->delayTicks));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, definition->intervalValue));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, definition->intervalUnit));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->creationDb));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->externalSource));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->externalNs1));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->externalNs2));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->timezoneName));
  TAOS_CHECK_RETURN(tEncodeI8(encoder, definition->firstDayOfWeek));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->charset));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->querySql));
  int32_t bindingCount = taosArrayGetSize(definition->sourceBindings);
  TAOS_CHECK_RETURN(tEncodeI32(encoder, bindingCount));
  for (int32_t index = 0; index < bindingCount; ++index) {
    const SCqSourceBinding *binding = taosArrayGet(definition->sourceBindings, index);
    TAOS_CHECK_RETURN(tEncodeI32(encoder, binding->bindingId));
    TAOS_CHECK_RETURN(tEncodeI32(encoder, binding->parentBindingId));
    TAOS_CHECK_RETURN(tEncodeI8(encoder, binding->sourceKind));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, binding->syntaxPath));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, binding->originalName));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, binding->database));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, binding->schema));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, binding->table));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, binding->sourceName));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, binding->dbUid));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, binding->tableUid));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, binding->suid));
    TAOS_CHECK_RETURN(tEncodeI8(encoder, binding->tableType));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, binding->sourceInstanceId));
  }
  int32_t databaseCount = taosArrayGetSize(definition->databaseDependencies);
  TAOS_CHECK_RETURN(tEncodeI32(encoder, databaseCount));
  for (int32_t index = 0; index < databaseCount; ++index) {
    const SCqDatabaseDependency *dependency = taosArrayGet(definition->databaseDependencies, index);
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, dependency->database));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, dependency->dbUid));
  }
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, definition->ownerDb));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, definition->ownerDbUid));
  tEndEncode(encoder);
  uDebug("%s encoded bindings:%d, databases:%d", __func__, bindingCount, databaseCount);
  return 0;
}

static int32_t cqDecodeCount(SDecoder *decoder, int32_t *count, uint32_t minimumSize) {
  TAOS_CHECK_RETURN(tDecodeI32(decoder, count));
  if (*count < 0 || *count > CQ_MAX_SOURCE_BINDINGS || decoder->pos > decoder->size ||
      (uint32_t)*count > (decoder->size - decoder->pos) / minimumSize) {
    return TSDB_CODE_INVALID_MSG;
  }
  return 0;
}

int32_t tDecodeSCqDefinition(SDecoder *decoder, SCqDefinition *definition) {
  if (decoder == NULL || definition == NULL) return TSDB_CODE_INVALID_PARA;
  SCqDefinition temporary = {0};
  int32_t code = 0;
  int32_t lino = 0;
  int32_t bindingCount = 0;
  int32_t databaseCount = 0;
  uint8_t hasEnd = 0;
  int8_t intervalUnit = 0;
  TAOS_CHECK_EXIT(tStartDecode(decoder));
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &temporary.protocolVersion));
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &temporary.sqlVersion));
  if (temporary.protocolVersion != CQ_PROTOCOL_VERSION || temporary.sqlVersion != CQ_SQL_VERSION) {
    code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    goto _exit;
  }
  TAOS_CHECK_EXIT(tDecodeI32(decoder, &temporary.precision));
  TAOS_CHECK_EXIT(tDecodeI64(decoder, &temporary.start));
  TAOS_CHECK_EXIT(tDecodeU8(decoder, &hasEnd));
  if (hasEnd > 1) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  temporary.hasEnd = hasEnd != 0;
  TAOS_CHECK_EXIT(tDecodeI64(decoder, &temporary.end));
  TAOS_CHECK_EXIT(tDecodeI64(decoder, &temporary.delayTicks));
  TAOS_CHECK_EXIT(tDecodeI64(decoder, &temporary.intervalValue));
  TAOS_CHECK_EXIT(tDecodeI8(decoder, &intervalUnit));
  temporary.intervalUnit = (char)intervalUnit;
  TAOS_CHECK_EXIT(cqDecodeText(decoder, temporary.creationDb, sizeof(temporary.creationDb), NULL));
  TAOS_CHECK_EXIT(cqDecodeText(decoder, temporary.externalSource, sizeof(temporary.externalSource), NULL));
  TAOS_CHECK_EXIT(cqDecodeText(decoder, temporary.externalNs1, sizeof(temporary.externalNs1), NULL));
  TAOS_CHECK_EXIT(cqDecodeText(decoder, temporary.externalNs2, sizeof(temporary.externalNs2), NULL));
  TAOS_CHECK_EXIT(cqDecodeText(decoder, temporary.timezoneName, sizeof(temporary.timezoneName), NULL));
  TAOS_CHECK_EXIT(tDecodeI8(decoder, &temporary.firstDayOfWeek));
  TAOS_CHECK_EXIT(cqDecodeText(decoder, temporary.charset, sizeof(temporary.charset), NULL));
  TAOS_CHECK_EXIT(cqDecodeText(decoder, NULL, CQ_MAX_SQL_TEXT_BYTES, &temporary.querySql));
  TAOS_CHECK_EXIT(cqDecodeCount(decoder, &bindingCount, 54));
  if (bindingCount > 0) {
    temporary.sourceBindings = taosArrayInit(TMIN(bindingCount, 16), sizeof(SCqSourceBinding));
    if (temporary.sourceBindings == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }
  for (int32_t index = 0; index < bindingCount; ++index) {
    SCqSourceBinding binding = {0};
    TAOS_CHECK_EXIT(tDecodeI32(decoder, &binding.bindingId));
    TAOS_CHECK_EXIT(tDecodeI32(decoder, &binding.parentBindingId));
    TAOS_CHECK_EXIT(tDecodeI8(decoder, &binding.sourceKind));
    TAOS_CHECK_EXIT(cqDecodeText(decoder, binding.syntaxPath, sizeof(binding.syntaxPath), NULL));
    TAOS_CHECK_EXIT(cqDecodeText(decoder, binding.originalName, sizeof(binding.originalName), NULL));
    TAOS_CHECK_EXIT(cqDecodeText(decoder, binding.database, sizeof(binding.database), NULL));
    TAOS_CHECK_EXIT(cqDecodeText(decoder, binding.schema, sizeof(binding.schema), NULL));
    TAOS_CHECK_EXIT(cqDecodeText(decoder, binding.table, sizeof(binding.table), NULL));
    TAOS_CHECK_EXIT(cqDecodeText(decoder, binding.sourceName, sizeof(binding.sourceName), NULL));
    TAOS_CHECK_EXIT(tDecodeI64(decoder, &binding.dbUid));
    TAOS_CHECK_EXIT(tDecodeI64(decoder, &binding.tableUid));
    TAOS_CHECK_EXIT(tDecodeI64(decoder, &binding.suid));
    TAOS_CHECK_EXIT(tDecodeI8(decoder, &binding.tableType));
    TAOS_CHECK_EXIT(tDecodeI64(decoder, &binding.sourceInstanceId));
    if (taosArrayPush(temporary.sourceBindings, &binding) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }
  TAOS_CHECK_EXIT(cqDecodeCount(decoder, &databaseCount, 10));
  if (databaseCount > 0) {
    temporary.databaseDependencies = taosArrayInit(TMIN(databaseCount, 16), sizeof(SCqDatabaseDependency));
    if (temporary.databaseDependencies == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }
  for (int32_t index = 0; index < databaseCount; ++index) {
    SCqDatabaseDependency dependency = {0};
    TAOS_CHECK_EXIT(cqDecodeText(decoder, dependency.database, sizeof(dependency.database), NULL));
    TAOS_CHECK_EXIT(tDecodeI64(decoder, &dependency.dbUid));
    if (taosArrayPush(temporary.databaseDependencies, &dependency) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }
  TAOS_CHECK_EXIT(cqDecodeText(decoder, temporary.ownerDb, sizeof(temporary.ownerDb), NULL));
  TAOS_CHECK_EXIT(tDecodeI64(decoder, &temporary.ownerDbUid));
  if (!tDecodeIsEnd(decoder)) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  TAOS_CHECK_EXIT(cqValidateDefinitionStructure(&temporary));
  tEndDecode(decoder);
  cqDestroyDefinition(definition);
  *definition = temporary;
  uDebug("%s decoded bindings:%d, databases:%d", __func__, bindingCount, databaseCount);
  return 0;
_exit:
  cqDestroyDefinition(&temporary);
  return cqDefinitionError(__func__, code);
}

int32_t tSerializeSCqDefinition(void *buffer, int32_t length, const SCqDefinition *definition) {
  if (length < 0) return TSDB_CODE_INVALID_PARA;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, buffer, length);
  int32_t code = tEncodeSCqDefinition(&encoder, definition);
  int32_t result = code == 0 ? (int32_t)encoder.pos : code;
  tEncoderClear(&encoder);
  return result;
}

int32_t tDeserializeSCqDefinition(void *buffer, int32_t length, SCqDefinition *definition) {
  if (buffer == NULL || length <= 0 || definition == NULL) return TSDB_CODE_INVALID_PARA;
  SDecoder decoder = {0};
  SCqDefinition temporary = {0};
  tDecoderInit(&decoder, buffer, length);
  int32_t code = tDecodeSCqDefinition(&decoder, &temporary);
  if (code == 0 && !tDecodeIsEnd(&decoder)) code = TSDB_CODE_INVALID_MSG;
  tDecoderClear(&decoder);
  if (code != 0) {
    cqDestroyDefinition(&temporary);
    return cqDefinitionError(__func__, code);
  }
  cqDestroyDefinition(definition);
  *definition = temporary;
  return 0;
}
