/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

#ifndef _TD_EXECUTOR_SUBQ_CACHE_H_
#define _TD_EXECUTOR_SUBQ_CACHE_H_

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define SUBQ_CACHE_DEFAULT_MAX_BYTES (INT64_C(256) * 1024 * 1024)

typedef struct SSubQResultCache SSubQResultCache;
typedef struct SSubQQueryScope  SSubQQueryScope;
typedef struct SSubQCacheEntry  SSubQCacheEntry;

/*
 * Create a dnode-wide cache for non-scalar subquery results
 * (REMOTE_VALUE_LIST and REMOTE_TABLE). maxBytes <= 0 uses the default 256MB
 * soft budget. No background thread or timer is created.
 */
int32_t qSubQCacheCreate(int64_t maxBytes, SSubQResultCache** ppCache);

/*
 * Mark the cache as closing, reject new lookups/inserts, fail all in-flight
 * entries with TSDB_CODE_APP_IS_STOPPING, and wake every waiting task.
 * Safe to call multiple times and safe with NULL.
 * Must be called BEFORE dmCleanupClient() drains DNODE-CLI callbacks.
 */
void qSubQCacheClose(SSubQResultCache* pCache);

/*
 * Destroy the cache instance after all DNODE-CLI callbacks and task references
 * have drained. Safe with NULL.
 * Must be called AFTER dmCleanupClient().
 */
void qSubQCacheDestroy(SSubQResultCache* pCache);

/*
 * Register one active task with subqueries under the query scope
 * (rootQueryId, rootClientId) on this dnode. Creates the scope if absent and
 * increments activeTaskCnt. Caller must pair with qSubQCacheDetachQueryScope().
 */
int32_t qSubQCacheAttachQueryScope(SSubQResultCache* pCache, uint64_t rootQueryId,
                                   uint64_t rootClientId, SSubQQueryScope** ppScope);

/*
 * Unregister one task from its query scope. When activeTaskCnt reaches 0,
 * atomically detaches all cached entries belonging to that scope from the
 * cache map and releases their map references outside the cache lock.
 * Safe with NULL.
 */
void qSubQCacheDetachQueryScope(SSubQQueryScope* pScope);

/*
 * Release one consumer task reference to a cached entry.
 * If the entry is marked noScopeHold and consumerRefs reaches 0, evicts it
 * immediately. Destroys entry->pResult when refCnt reaches 0. Safe with NULL.
 */
void qSubQCacheReleaseEntry(SSubQCacheEntry* pEntry);

#ifdef __cplusplus
}
#endif

#endif /* _TD_EXECUTOR_SUBQ_CACHE_H_ */
