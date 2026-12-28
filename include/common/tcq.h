#ifndef _TD_CQ_H_
#define _TD_CQ_H_

#include <stdbool.h>
#include <stdint.h>
#include <time.h>

#include "osTimezone.h"
#include "tarray.h"
#include "tencode.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef enum {
  CQ_TIME_INPUT_MILLISECONDS,
  CQ_TIME_INPUT_STRING,
} ECqTimeInputType;

typedef struct {
  ECqTimeInputType type;
  union {
    int64_t     milliseconds;
    const char *string;
  };
} SCqTimeInput;

typedef struct {
  int32_t    precision;
  int64_t    start;
  bool       hasEnd;
  int64_t    end;
  int64_t    intervalValue;
  char       intervalUnit;
  int64_t    delayTicks;
  timezone_t timezone;
} SCqTimeConfig;

typedef struct {
  int64_t start;
  int64_t end;
} SCqWindow;

typedef enum {
  CQ_WINDOW_WAIT,
  CQ_WINDOW_READY,
  CQ_WINDOW_COMPLETE,
} ECqWindowStatus;

int32_t cqParseTimeInput(const SCqTimeInput *input, int32_t precision, timezone_t timezone, int64_t *offset);
int32_t cqDelaySecondsToTicks(int64_t seconds, int32_t precision, int64_t *ticks);
int32_t cqValidateTimeConfig(const SCqTimeConfig *config);
int32_t cqValidateTimeConfigValues(const SCqTimeConfig *config);
int32_t cqComputeNextWindow(const SCqTimeConfig *config, int64_t readOffset, int64_t now, SCqWindow *window,
                            ECqWindowStatus *status);

#define CQ_PROTOCOL_VERSION 1
#define CQ_SQL_VERSION 1
#define CQ_MAX_SQL_TEXT_BYTES (64 * 1024 * 1024 + 1)
#define CQ_MAX_SOURCE_BINDINGS TSDB_MAX_COLUMNS
#define CQ_BINDING_ORIGINAL_NAME_LEN \
  (2 * (3 * (TSDB_DB_NAME_LEN - 1) + TSDB_TABLE_NAME_LEN - 1) + 4 * 2 + 3 + 1)
#define CQ_SYNTAX_PATH_LEN 4096

typedef enum {
  CQ_SOURCE_LOCAL_TABLE = 1,
  CQ_SOURCE_LOCAL_VIEW,
  CQ_SOURCE_EXTERNAL_TABLE,
  CQ_SOURCE_SYSTEM_TABLE,
} ECqSourceKind;

typedef struct {
  int32_t bindingId;
  int32_t parentBindingId;
  int8_t  sourceKind;
  char    syntaxPath[CQ_SYNTAX_PATH_LEN];
  char    originalName[CQ_BINDING_ORIGINAL_NAME_LEN];
  char    database[TSDB_DB_FNAME_LEN];
  char    schema[TSDB_DB_NAME_LEN];
  char    table[TSDB_TABLE_NAME_LEN];
  char    sourceName[TSDB_DB_FNAME_LEN];
  int64_t dbUid;
  int64_t tableUid;
  int64_t suid;
  int8_t  tableType;
  int64_t sourceInstanceId;
} SCqSourceBinding;

typedef struct {
  char    database[TSDB_DB_FNAME_LEN];
  int64_t dbUid;
} SCqDatabaseDependency;

typedef struct {
  int32_t protocolVersion;
  int32_t sqlVersion;
  int32_t precision;
  int64_t start;
  bool    hasEnd;
  int64_t end;
  int64_t delayTicks;
  int64_t intervalValue;
  char    intervalUnit;
  char    creationDb[TSDB_DB_FNAME_LEN];
  char    externalSource[TSDB_DB_NAME_LEN];
  char    externalNs1[TSDB_DB_NAME_LEN];
  char    externalNs2[TSDB_DB_NAME_LEN];
  char    timezoneName[TD_TIMEZONE_LEN];
  int8_t  firstDayOfWeek;
  char    charset[TD_CHARSET_LEN];
  char   *querySql;
  SArray *sourceBindings;
  SArray *databaseDependencies;
  char    ownerDb[TSDB_DB_FNAME_LEN];
  int64_t ownerDbUid;
} SCqDefinition;

void    cqInitDefinition(SCqDefinition *definition);
void    cqDestroyDefinition(SCqDefinition *definition);
int32_t cqCloneDefinition(const SCqDefinition *source, SCqDefinition *destination);
int32_t cqValidateDefinition(const SCqDefinition *definition, timezone_t timezone);
int32_t cqValidateDefinitionStructure(const SCqDefinition *definition);
int32_t cqDefinitionToTimeConfig(const SCqDefinition *definition, timezone_t timezone, SCqTimeConfig *config);
int32_t tEncodeSCqDefinition(SEncoder *encoder, const SCqDefinition *definition);
int32_t tDecodeSCqDefinition(SDecoder *decoder, SCqDefinition *definition);
int32_t tSerializeSCqDefinition(void *buffer, int32_t length, const SCqDefinition *definition);
int32_t tDeserializeSCqDefinition(void *buffer, int32_t length, SCqDefinition *definition);

#ifdef __cplusplus
}
#endif

#endif
