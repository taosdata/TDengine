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

#ifndef _TD_EXECUTOR_SUBQ_CACHE_INT_H_
#define _TD_EXECUTOR_SUBQ_CACHE_INT_H_

#include "executil.h"
#include "nodes.h"
#include "subqcache.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SSubQCacheStat {
  volatile int64_t hitReady;
  volatile int64_t hitCoalesced;
  volatile int64_t missFetch;
  volatile int64_t peekHit;
  volatile int64_t scopeCleaned;
  volatile int64_t evictLarge;
  volatile int64_t abortNoWaiter;
} SSubQCacheStat;

/*
 * Non-scalar single-flight fetch & result sharing entry point for
 * QUERY_NODE_REMOTE_VALUE_LIST and QUERY_NODE_REMOTE_TABLE.
 * Binds the shared entry into pCtx->subCacheEntries[subQIdx] (or
 * pCtx->extraCacheEntries if the same subQIdx was already bound to another
 * targetType) and performs zero-copy remoteNodeCopy() into pRes.
 */
int32_t qSubQCacheFetch(STaskSubJobCtx* pCtx, int32_t subQIdx, SNode* pRes);

/*
 * Non-blocking pre-warm lookup inside pCtx->pSubQScope for
 * QUERY_NODE_REMOTE_VALUE_LIST. If a unique READY entry matches pSource of
 * subQIdx, binds a consumer reference to pCtx->subCacheEntries[subQIdx] and
 * returns its immutable pResult; otherwise returns NULL.
 */
const SNode* qSubQCachePeek(STaskSubJobCtx* pCtx, int32_t subQIdx);

/* Return the immutable cached SNode* of a READY entry (or NULL if pEntry is NULL). */
const SNode* qSubQCacheEntryResult(const SSubQCacheEntry* pEntry);

#if defined(BUILD_TEST)
typedef int32_t (*FSubQCacheSendHook)(void* pTransporter, SEpSet* pEpSet, int64_t* pTransId,
                                       SMsgSendInfo* pInfo);

void    qSubQCacheTestSetSendHook(FSubQCacheSendHook hook);
void    qSubQCacheTestGetStat(const SSubQResultCache* pCache, SSubQCacheStat* pOut);
int32_t qSubQCacheTestGetMapSize(SSubQResultCache* pCache);
int32_t qSubQCacheTestGetScopeSize(SSubQResultCache* pCache);
int32_t qSubQCacheTestGetActiveEntries(const SSubQResultCache* pCache);
int64_t qSubQCacheTestGetTotalBytes(SSubQResultCache* pCache);
int64_t qSubQCacheTestGetConsumerOnlyBytes(SSubQResultCache* pCache);
void    qSubQCacheTestSetWaitConfig(int64_t sliceMs, int32_t maxSlices);
#endif

#ifdef __cplusplus
}
#endif

#endif /* _TD_EXECUTOR_SUBQ_CACHE_INT_H_ */
