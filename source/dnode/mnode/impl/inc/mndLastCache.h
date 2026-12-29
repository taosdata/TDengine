#ifndef _TD_MND_LAST_CACHE_H_
#define _TD_MND_LAST_CACHE_H_

#include "mndInt.h"

#ifdef __cplusplus
extern "C" {
#endif

int32_t mndInitLastCache(SMnode *pMnode);
void    mndCleanupLastCache(SMnode *pMnode);
int32_t mndProcessRebuildLastCacheReq(SRpcMsg *pReq);
int32_t mndProcessKillLastCacheReq(SRpcMsg *pReq);
int32_t mndProcessLastCacheTimer(SRpcMsg *pReq);

#ifdef __cplusplus
}
#endif

#endif
