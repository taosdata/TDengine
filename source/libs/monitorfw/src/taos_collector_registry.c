/**
 * Copyright 2019-2020 DigitalOcean Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <pthread.h>
#include <regex.h>
#include <stdio.h>

// Public
#include "taos_alloc.h"
#include "taos_collector.h"
#include "taos_collector_registry.h"

// Private
#include "taos_test.h"
#include "taos_collector_registry_t.h"
#include "taos_collector_t.h"
#include "taos_errors.h"
#include "taos_log.h"
#include "taos_map_i.h"
#include "taos_metric_formatter_i.h"
#include "taos_metric_i.h"
#include "taos_metric_t.h"
#include "taos_string_builder_i.h"
#include "taos_metric_formatter_custom_i.h"

#define ALLOW_FORBID_FUNC
#include "tjson.h"

taos_collector_registry_t *TAOS_COLLECTOR_REGISTRY_DEFAULT;

taos_collector_registry_t *taos_collector_registry_new(const char *name) {
  int r = 0;

  taos_collector_registry_t *self = (taos_collector_registry_t *)taos_malloc(sizeof(taos_collector_registry_t));

  self->disable_process_metrics = false;

  self->name = taos_strdup(name);
  self->collectors = taos_map_new();
  if (taos_map_set_free_value_fn(self->collectors, &taos_collector_free_generic) != 0) return NULL;
  if (taos_map_set(self->collectors, "default", taos_collector_new("default")) != 0) return NULL;

  self->metric_formatter = taos_metric_formatter_new();
  self->string_builder = taos_string_builder_new();
  self->string_builder_batch = taos_string_builder_new();
  self->lock = (TdThreadRwlock *)taos_calloc(1, sizeof(TdThreadRwlock));
  r = taosThreadRwlockInit(self->lock, NULL);
  if (r) {
    TAOS_LOG("failed to initialize rwlock");
    taos_free(self);
    return NULL;
  }
  return self;
}

void taos_collector_registry_default_init(void) {
  if (TAOS_COLLECTOR_REGISTRY_DEFAULT != NULL) return;

  TAOS_COLLECTOR_REGISTRY_DEFAULT = taos_collector_registry_new("default");
  //if (TAOS_COLLECTOR_REGISTRY_DEFAULT) {
  //  return taos_collector_registry_enable_process_metrics(TAOS_COLLECTOR_REGISTRY_DEFAULT);
  //}
  return;
}

int taos_collector_registry_destroy(taos_collector_registry_t *self) {
  if (self == NULL) return 0;

  int r = 0;
  int ret = 0;

  r = taos_map_destroy(self->collectors);
  self->collectors = NULL;
  if (r) ret = r;

  taos_metric_formatter_destroy(self->metric_formatter);
  self->metric_formatter = NULL;

  taos_string_builder_destroy(self->string_builder);
  self->string_builder = NULL;

  taos_string_builder_destroy(self->string_builder_batch);
  self->string_builder_batch = NULL;

  r = taosThreadRwlockDestroy(self->lock);
  taos_free(self->lock);
  self->lock = NULL;
  if (r) ret = r;

  taos_free((char *)self->name);
  self->name = NULL;

  taos_free(self);
  self = NULL;

  return ret;
}

int taos_collector_registry_register_metric(taos_metric_t *metric) {
  TAOS_TEST_PARA(metric != NULL);

  taos_collector_t *default_collector =
      (taos_collector_t *)taos_map_get(TAOS_COLLECTOR_REGISTRY_DEFAULT->collectors, "default");

  if (default_collector == NULL) {
    return 1;
  }

  return taos_collector_add_metric(default_collector, metric);
}

int taos_collector_registry_deregister_metric(const char *key) {
  TAOS_TEST_PARA(key != NULL);

  taos_collector_t *default_collector =
      (taos_collector_t *)taos_map_get(TAOS_COLLECTOR_REGISTRY_DEFAULT->collectors, "default");

  if (default_collector == NULL) {
    return 1;
  }

  return taos_collector_remove_metric(default_collector, key);
}

taos_metric_t *taos_collector_registry_get_metric(char* metric_name){
  TAOS_TEST_PARA_NULL(metric_name != NULL);

  taos_collector_t *default_collector =
      (taos_collector_t *)taos_map_get(TAOS_COLLECTOR_REGISTRY_DEFAULT->collectors, "default");

  if (default_collector == NULL) {
    return NULL;
  }

  return taos_collector_get_metric(default_collector, metric_name);
}

taos_metric_t *taos_collector_registry_must_register_metric(taos_metric_t *metric) {
  int err = taos_collector_registry_register_metric(metric);
  if (err != 0) {
    //exit(err);
    return NULL;
  }
  return metric;
}

int taos_collector_registry_register_collector(taos_collector_registry_t *self, taos_collector_t *collector) {
  TAOS_TEST_PARA(self != NULL);
  if (self == NULL) return 1;

  int r = 0;

  r = taosThreadRwlockWrlock(self->lock);
  if (r) {
    TAOS_LOG(TAOS_PTHREAD_RWLOCK_LOCK_ERROR);
    return 1;
  }
  if (taos_map_get(self->collectors, collector->name) != NULL) {
    TAOS_LOG("the given taos_collector_t* is already registered");
    int rr = taosThreadRwlockUnlock(self->lock);
    if (rr) {
      TAOS_LOG(TAOS_PTHREAD_RWLOCK_UNLOCK_ERROR);
      return rr;
    } else {
      return 1;
    }
  }
  r = taos_map_set(self->collectors, collector->name, collector);
  if (r) {
    int rr = taosThreadRwlockUnlock(self->lock);
    if (rr) {
      TAOS_LOG(TAOS_PTHREAD_RWLOCK_UNLOCK_ERROR);
      return rr;
    } else {
      return r;
    }
  }
  r = taosThreadRwlockUnlock(self->lock);
  if (r) {
    TAOS_LOG(TAOS_PTHREAD_RWLOCK_UNLOCK_ERROR);
    return 1;
  }
  return 0;
}

int taos_collector_registry_validate_metric_name(taos_collector_registry_t *self, const char *metric_name) {
  regex_t r;
  int ret = 0;
  ret = regcomp(&r, "^[a-zA-Z_:][a-zA-Z0-9_:]*$", REG_EXTENDED);
  if (ret) {
    TAOS_LOG(TAOS_REGEX_REGCOMP_ERROR);
    regfree(&r);
    return ret;
  }

  ret = regexec(&r, metric_name, 0, NULL, 0);
  if (ret) {
    TAOS_LOG(TAOS_REGEX_REGEXEC_ERROR);
    regfree(&r);
    return ret;
  }
  regfree(&r);
  return 0;
}
/*
const char *taos_collector_registry_bridge(taos_collector_registry_t *self, char *ts, char *format) {
  taos_metric_formatter_clear(self->metric_formatter);
  taos_metric_formatter_load_metrics(self->metric_formatter, self->collectors, ts, format);
  char *out = taos_metric_formatter_dump(self->metric_formatter);

  int r = 0;
  r = taos_string_builder_add_str(self->string_builder_batch, out);
  if (r) return NULL;
  taos_free(out);

  return taos_string_builder_str(self->string_builder_batch);
}
*/
int taos_collector_registry_clear_batch(taos_collector_registry_t *self){
  return taos_string_builder_clear(self->string_builder_batch);
}

const char *taos_collector_registry_bridge_new(taos_collector_registry_t *self, char *ts, char *format, char** prom_str) {
  if (taos_metric_formatter_clear(self->metric_formatter) != 0) return NULL;

  SJson* pJson = tjsonCreateArray();
  SJson* item = tjsonCreateObject();
  if ((terrno = tjsonAddItemToArray(pJson, item)) != 0) {
    tjsonDelete(pJson);
    return NULL;
  }
  if ((terrno = tjsonAddStringToObject(item, "ts", ts)) != 0) {
    tjsonDelete(pJson);
    return NULL;
  }
  if ((terrno = tjsonAddDoubleToObject(item, "protocol", 2)) != 0) {
    tjsonDelete(pJson);
    return NULL;
  }
  SJson *array = tjsonCreateArray();
  if ((terrno = tjsonAddItemToObject(item, "tables", array)) != 0) {
    tjsonDelete(pJson);
    return NULL;
  }

  if ((terrno = taos_metric_formatter_load_metrics_new(self->metric_formatter, self->collectors, ts, format, array)) !=
      0) {
    TAOS_LOG("failed to load metrics");
    tjsonDelete(pJson);
    return NULL;
  }

  if(tjsonGetArraySize(array) == 0){
    terrno = TSDB_CODE_UTIL_NO_METRIC_EXIST;
    tjsonDelete(pJson);
    return NULL;
  }

  //caller free this
  //generate prom protocol for debug
  if(prom_str != NULL){
    *prom_str = taos_metric_formatter_dump(self->metric_formatter);
  }

  //add this result to batch cache, format in batch cache is {},{}
  int r = 0;
  char* old_str = taos_string_builder_str(self->string_builder_batch);
  if(old_str[0] != '\0'){
    r = taos_string_builder_add_str(self->string_builder_batch, ",");
    if (r) goto _OVER;
  }
  char * item_str = tjsonToString(item);
  r = taos_string_builder_add_str(self->string_builder_batch, item_str);
  taos_free(item_str);
  if (r) goto _OVER;;
  
  //generate final array format result, ie, add [] to str in batch cache
  taos_string_builder_t* tmp_builder = taos_string_builder_new();

  r = taos_string_builder_add_str(tmp_builder, "[");
  if (r) goto _OVER;;

  r = taos_string_builder_add_str(tmp_builder, taos_string_builder_str(self->string_builder_batch));
  if (r) goto _OVER;;

  r = taos_string_builder_add_str(tmp_builder, "]");
  if (r) goto _OVER;;

  //caller free this
  char *data = taos_string_builder_dump(tmp_builder);
  if (data == NULL) goto _OVER;;
  r = taos_string_builder_clear(tmp_builder);
  if (r) goto _OVER;;

  taos_string_builder_destroy(tmp_builder);
  tmp_builder = NULL;

  tjsonDelete(pJson);
  return data;

_OVER:
  tjsonDelete(pJson);
  if(tmp_builder != NULL){
    taos_string_builder_destroy(tmp_builder);
  }
  terrno = r;

  return NULL;
}
