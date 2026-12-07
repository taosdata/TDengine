/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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


#define _DEFAULT_SOURCE
#include "dmMgmt.h"
#include "dmUtil.h"
#include "tencrypt.h"
#include "tglobal.h"
#include "tmisce.h"

#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)

#define DM_KEY_SYNC_MAX_SOURCES 16
#define DM_KEY_SYNC_RETRY_MS    1000

// The authority is dnode 1, i.e. the node first created (firstEp). A node that has not joined yet
// (dnodeId 0) is the authority when firstEp points to itself.
static bool dmIsKeyAuthority(SDnodeData *pData) {
  if (pData->dnodeId == 1) return true;
  if (pData->dnodeId == 0) {
    SEp ep = {0};
    if (taosGetFqdnPortFromEp(tsFirst, &ep) == 0 && strcmp(ep.fqdn, tsLocalFqdn) == 0 && ep.port == tsServerPort) {
      return true;
    }
  }
  return false;
}

static bool dmSameEp(const SEp *a, const SEp *b) { return a->port == b->port && strcmp(a->fqdn, b->fqdn) == 0; }

// Sources in priority order: firstEp (the authority) first, then the other known dnodes, which answer
// only if they hold confirmed keys themselves. This node is never its own source.
static int32_t dmBuildKeySyncSources(SDnodeData *pData, SEp *eps, int32_t maxEps, bool *pFirstIsAuthority) {
  int32_t num = 0;
  *pFirstIsAuthority = false;
  SEp     self = {0};
  tstrncpy(self.fqdn, tsLocalFqdn, sizeof(self.fqdn));
  self.port = tsServerPort;

  SEp first = {0};
  if (taosGetFqdnPortFromEp(tsFirst, &first) == 0 && !dmSameEp(&first, &self)) {
    eps[num++] = first;
    *pFirstIsAuthority = true;
  }

  (void)taosThreadRwlockRdlock(&pData->lock);
  int32_t n = (int32_t)taosArrayGetSize(pData->dnodeEps);
  for (int32_t i = 0; i < n && num < maxEps; ++i) {
    SDnodeEp *pEp = taosArrayGet(pData->dnodeEps, i);
    if (pEp == NULL || dmSameEp(&pEp->ep, &self)) continue;
    bool dup = false;
    for (int32_t k = 0; k < num; ++k) {
      if (dmSameEp(&eps[k], &pEp->ep)) {
        dup = true;
        break;
      }
    }
    if (!dup) eps[num++] = pEp->ep;
  }
  (void)taosThreadRwlockUnlock(&pData->lock);
  return num;
}

static int32_t dmKeySyncOnce(SDnode *pDnode, const SEp *pEp, const SKeySyncReq *pReq, SKeySyncRsp *pRsp) {
  int32_t contLen = tSerializeSKeySyncReq(NULL, 0, (SKeySyncReq *)pReq);
  if (contLen < 0) return contLen;
  void *pHead = rpcMallocCont(contLen);
  if (pHead == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  contLen = tSerializeSKeySyncReq(pHead, contLen, (SKeySyncReq *)pReq);
  if (contLen < 0) {
    rpcFreeCont(pHead);
    return contLen;
  }

  SRpcMsg rpcMsg = {.pCont = pHead, .contLen = contLen, .msgType = TDMT_DND_KEY_SYNC};
  rpcMsg.info.notFreeAhandle = 1;
  SRpcMsg rpcRsp = {0};
  SEpSet  epSet = {.inUse = 0, .numOfEps = 1};
  epSet.eps[0] = *pEp;
  int8_t epUpdated = 0;

  int32_t code =
      rpcSendRecvWithTimeout(pDnode->trans.statusRpc, &epSet, &rpcMsg, &rpcRsp, &epUpdated, tsStatusSRTimeoutMs);
  if (code == 0) code = rpcRsp.code;
  if (code == 0) {
    if (rpcRsp.pCont == NULL || rpcRsp.contLen <= 0) {
      code = TSDB_CODE_INVALID_MSG;
    } else {
      code = tDeserializeSKeySyncRsp(rpcRsp.pCont, rpcRsp.contLen, pRsp);
    }
  }
  if (rpcRsp.pCont != NULL) rpcFreeCont(rpcRsp.pCont);
  return code;
}

// Startup key sync. Runs after the local keys are loaded and BEFORE any node (mnode, vnode, ...) is
// opened, so that files are never opened with keys that are replaced afterwards.
//   authority (dnode 1)  : confirm own keys, no sync
//   others               : compare the key fingerprint with the authority, ignoring keyVersion;
//                          on mismatch back up the local key files and overwrite them
//   authority unreachable: keep going with local keys only if they were confirmed before, else retry
//                          until keySyncStartupTimeout and fail
int32_t dmStartupKeySync(SDnode *pDnode) {
  SDnodeData *pData = &pDnode->data;
  if (atomic_load_32(&tsEncryptKeysStatus) != TSDB_ENCRYPT_KEY_STAT_LOADED) {
    return 0;  // no local keys: the regular key sync thread fetches them from the cluster
  }

  char localFp[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  char markerFp[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  taosCalcKeyFingerprint(localFp);
  bool hasMarker = (taosReadKeyConfirmed(markerFp) == 0);

  if (dmIsKeyAuthority(pData)) {
    // The authority's keys define the cluster keys, so it cannot be refused: an offline key update
    // (taosk --update-svrkey) legitimately changes them. But a changed fingerprint is exactly what a
    // swapped key file looks like, and it will be handed to every other node, so make it visible.
    if (hasMarker && strcmp(markerFp, localFp) != 0) {
      dWarn("key authority: local keys (fingerprint:%.8s) differ from the previously confirmed ones (%.8s); "
            "they become the cluster keys and will overwrite the other nodes at their next start. If the key "
            "files were not changed on purpose, stop now and restore them from the .bak files",
            localFp, markerFp);
    }
    int32_t code = taosEnsureKeyConfirmed();
    if (code != 0) dWarn("failed to write key confirmed marker since %s", tstrerror(code));
    dInfo("this dnode is the key authority, keys confirmed, fingerprint:%.8s", localFp);
    return 0;
  }

  if (hasMarker && strcmp(markerFp, localFp) != 0) {
    // keys were replaced behind the cluster's back; trust the authority if it can be reached
    dWarn("local encryption keys (fingerprint:%.8s) differ from the confirmed ones (%.8s)", localFp, markerFp);
  }

  SEp     sources[DM_KEY_SYNC_MAX_SOURCES];
  bool    firstIsAuthority = false;
  int32_t numSources = dmBuildKeySyncSources(pData, sources, DM_KEY_SYNC_MAX_SOURCES, &firstIsAuthority);

  SKeySyncReq req = {.dnodeId = pData->dnodeId, .keyVersion = tsLocalKeyVersion, .force = 1};
  tstrncpy(req.fingerprint, localFp, sizeof(req.fingerprint));

  int64_t startMs = taosGetTimestampMs();
  bool    legacyPeer = false;  // a peer answered that it does not know TDMT_DND_KEY_SYNC (older version)
  while (1) {
    for (int32_t i = 0; i < numSources; ++i) {
      SKeySyncRsp rsp = {0};
      int32_t     code = dmKeySyncOnce(pDnode, &sources[i], &req, &rsp);
      if (code != 0) {
        if (code == TSDB_CODE_MSG_NOT_PROCESSED || code == TSDB_CODE_INVALID_MSG) {
          legacyPeer = true;
        }
        dWarn("startup key sync with %s:%u failed since %s", sources[i].fqdn, sources[i].port, tstrerror(code));
        continue;
      }
      if (rsp.encryptionKeyStatus != TSDB_ENCRYPT_KEY_STAT_LOADED) {
        dWarn("startup key sync: %s:%u holds no encryption keys", sources[i].fqdn, sources[i].port);
        continue;
      }
      // Only a peer that vouches for its keys is a source. Peers too old to know this message never get
      // here (they answer MSG_NOT_PROCESSED), and a fingerprint-less answer cannot vouch for key content.
      if (!rsp.confirmed) continue;

      if (!rsp.needUpdate) {
        int32_t cfCode = taosEnsureKeyConfirmed();
        if (cfCode != 0) dWarn("failed to write key confirmed marker since %s", tstrerror(cfCode));
        dInfo("startup key sync with %s:%u done, keys match, fingerprint:%.8s", sources[i].fqdn, sources[i].port,
              localFp);
        return 0;
      }

      // Differing keys are taken only from the authority (index 0 is firstEp), never from a backup source:
      // another dnode may still hold keys the authority has since replaced.
      if (i != 0 || !firstIsAuthority) continue;
      int32_t applyCode = dmApplyKeySyncRsp(&rsp);
      if (applyCode != 0) {
        dError("startup key sync failed to apply the cluster keys since %s", tstrerror(applyCode));
        return applyCode;
      }
      int32_t encCode = taosEncryptExistingCfgFiles(tsDataDir);
      if (encCode != 0) dWarn("failed to encrypt existing config files since %s", tstrerror(encCode));
      dInfo("startup key sync with %s:%u done, local keys replaced by the cluster keys", sources[i].fqdn,
            sources[i].port);
      return 0;
    }

    // no usable source answered
    if (hasMarker && strcmp(markerFp, localFp) == 0) {
      dWarn("no key source reachable, start with the previously confirmed local keys (fingerprint:%.8s); "
            "the key sync thread keeps checking in the background",
            localFp);
      return 0;
    }
    if (legacyPeer && !hasMarker) {
      // Rolling upgrade: the peers are still running a version without the dnode-level key sync, so they can
      // neither confirm nor hand out keys. Do not block the upgrade; keep the local keys, as older versions
      // did. The mnode based key sync thread keeps checking, and the marker is written once a confirmed
      // source is available (or this dnode is the authority).
      dWarn("peer dnode does not support startup key sync (older version), start with local keys "
            "(fingerprint:%.8s); upgrade and restart the first dnode to complete key confirmation",
            localFp);
      return 0;
    }
    if (hasMarker) {
      dError("no key source reachable and the local keys differ from the confirmed ones, refuse to start");
      return TSDB_CODE_DNODE_KEY_FILE_TAMPERED;
    }
    if (taosGetTimestampMs() - startMs >= (int64_t)tsKeySyncStartupTimeout * 1000) {
      dError("startup key sync failed within %d seconds and the local keys were never confirmed by the cluster, "
             "make sure the first dnode is running",
             tsKeySyncStartupTimeout);
      return TSDB_CODE_DNODE_KEY_SYNC_TIMEOUT;
    }
    if (pDnode->stop) return TSDB_CODE_APP_IS_STOPPING;
    taosMsleep(DM_KEY_SYNC_RETRY_MS);
  }
}

#else

int32_t dmStartupKeySync(SDnode *pDnode) { return 0; }

#endif
