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

#include <stdint.h>
#include "audit.h"
#include "cos.h"
#include "libs/new-stream/stream.h"
#include "meta.h"
#include "monitor.h"
#include "taoserror.h"
#include "tarray.h"
#include "tcompare.h"
#include "tconv.h"
#include "tencode.h"
#include "tglobal.h"
#include "thash.h"
#include "tlrucache.h"
#include "tmsg.h"
#include "tmsgcb.h"
#include "tsdb.h"
#include "tstrbuild.h"
#include "ttypes.h"
#include "tutil.h"
#include "tworker.h"
#include "vnd.h"
#include "vnode.h"
#include "vnodeInt.h"

extern taos_counter_t *tsInsertCounter;

extern int32_t vnodeProcessScanVnodeReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
extern int32_t vnodeQueryScanProgress(SVnode *pVnode, SRpcMsg *pMsg);

static int32_t vnodeProcessCreateStbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessAlterStbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessDropStbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp, SRpcMsg *pOriginRpc);
static int32_t vnodeProcessCreateTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                       SRpcMsg *pOriginRpc);
// Validate all regex operations before mutating any tag or transaction state.
static int32_t vnodeCheckTagRegex(SArray *tags, const char *charset) {
  for (int32_t i = 0; i < taosArrayGetSize(tags); ++i) {
    SUpdatedTagVal *tag = taosArrayGet(tags, i);
    if (tag->regexp == NULL) continue;
    if (charset == NULL || charset[0] == 0) return TSDB_CODE_CHARSET_CONVERT_ERROR;
    void *charsetCxt = taosConvInit(charset);
    if (charsetCxt == NULL) return TSDB_CODE_CHARSET_CONVERT_ERROR;
    int32_t code = taosCheckRegexLocale(charsetCxt);
    if (code == 0) code = taosCheckRegexCharset(tag->regexp, charsetCxt);
    if (code != 0) return code;
  }
  return 0;
}

static int32_t vnodeProcessAlterTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessDropTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                     SRpcMsg *pOriginRpc);
static int32_t vnodeProcessSubmitReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                     SRpcMsg *pOriginalMsg);
static int32_t vnodeProcessAuditRecordReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pOriginalMsg);
static int32_t vnodeProcessAlterConfirmReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessAlterConfigReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessDropTtlTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessTrimReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessDeleteReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                     SRpcMsg *pOriginalMsg);
static int32_t vnodeProcessBatchDeleteReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessCreateIndexReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessDropIndexReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessCompactVnodeReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessConfigChangeReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessArbCheckSyncReq(SVnode *pVnode, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessDropTSmaCtbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                          SRpcMsg *pOriginRpc);
static int32_t vnodeProcessCreateRsmaReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessDropRsmaReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessAlterRsmaReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);

static int32_t vnodeAdmitStreamResult(SVnode *vnode, SRpcMsg *msg, SQueueInfo *queue);
static int32_t vnodeCheckState(SVnode *pVnode);
static int32_t vnodeCheckToken(SVnode *pVnode, char *member0Token, char *member1Token);
static int32_t vnodeCheckSyncd(SVnode *pVnode, char *member0Token, char *member1Token);
static int32_t vnodeProcessFetchTtlExpiredTbs(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);

extern int32_t vnodeProcessKillCompactReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
extern int32_t vnodeQueryCompactProgress(SVnode *pVnode, SRpcMsg *pMsg);

extern int32_t vnodeProcessKillRetentionReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
extern int32_t vnodeQueryRetentionProgress(SVnode *pVnode, SRpcMsg *pMsg);

extern int32_t vnodeProcessKillScanReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
extern int32_t vnodeProcessRebuildLastCacheReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
extern int32_t vnodeProcessKillLastCacheReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
extern int32_t vnodeQueryLastCacheProgress(SVnode *pVnode, SRpcMsg *pMsg);
extern int32_t vnodeRebuildLastCache(SVnode *pVnode, SRpcMsg *pMsg);
extern int32_t vnodeKillLastCache(SVnode *pVnode, SRpcMsg *pMsg);

extern int32_t vnodeListSsMigrateFileSets(SVnode *pVnode, SRpcMsg *pMsg);
static int32_t vnodeProcessSsMigrateFileSetReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
extern int32_t vnodeQuerySsMigrateProgress(SVnode *pVnode, SRpcMsg *pMsg);
static int32_t vnodeProcessFollowerSsMigrateReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);
static int32_t vnodeProcessKillSsMigrateReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);

static int32_t vnodePreprocessCreateTableReq(SVnode *pVnode, SDecoder *pCoder, int64_t btime, int64_t *pUid) {
  int32_t code = 0;
  int32_t lino = 0;

  if (tStartDecode(pCoder) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // flags
  if (tDecodeI32v(pCoder, NULL) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // name: the wire payload must carry its NUL terminator. name below is used as a C string
  // (metaGetTableEntryUidByName() -> strlen; the %s trace), so a length-prefixed payload
  // without '\0' would make those walk past the end of the RPC buffer (CWE-125).
  char    *name = NULL;
  uint32_t nameLen = 0;
  if (tDecodeCStrAndLen(pCoder, &name, &nameLen) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  if (nameLen == 0 || name[nameLen] != '\0') {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // uid and btime are patched in place right after the name; make sure both fit
  if (pCoder->pos > pCoder->size || pCoder->size - pCoder->pos < 2 * sizeof(int64_t)) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // uid
  int64_t uid = metaGetTableEntryUidByName(pVnode->pMeta, name);
  if (uid == 0) {
    uid = tGenIdPI64();
  }
  taosSetInt64Aligned((int64_t *)(pCoder->data + pCoder->pos), uid);

  // btime
  taosSetInt64Aligned((int64_t *)(pCoder->data + pCoder->pos + 8), btime);

  tEndDecode(pCoder);

_exit:
  if (code) {
    vError("vgId:%d %s failed at line %d since %s", TD_VID(pVnode), __func__, lino, tstrerror(code));
  } else {
    vTrace("vgId:%d %s done, table:%s uid generated:%" PRId64, TD_VID(pVnode), __func__, name, uid);
    if (pUid) *pUid = uid;
  }
  return code;
}
static int32_t vnodePreProcessCreateTableMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t code = 0;
  int32_t lino = 0;

  int64_t  btime = taosGetTimestampMs();
  SDecoder dc = {0};
  int32_t  nReqs;

  tDecoderInit(&dc, (uint8_t *)pMsg->pCont + sizeof(SMsgHead), pMsg->contLen - sizeof(SMsgHead));
  if (tStartDecode(&dc) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    return code;
  }

  if (tDecodeI32v(&dc, &nReqs) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  for (int32_t iReq = 0; iReq < nReqs; iReq++) {
    code = vnodePreprocessCreateTableReq(pVnode, &dc, btime, NULL);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  tEndDecode(&dc);

_exit:
  tDecoderClear(&dc);
  if (code) {
    vError("vgId:%d, %s:%d failed to preprocess submit request since %s, msg type:%s", TD_VID(pVnode), __func__, lino,
           tstrerror(code), TMSG_INFO(pMsg->msgType));
  }
  return code;
}

static int32_t vnodePreProcessAlterTableMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t code = TSDB_CODE_INVALID_MSG;
  int32_t lino = 0;

  if (pVnode->config.isAudit) {
    return TSDB_CODE_PAR_PERMISSION_DENIED;
  }

  SDecoder dc = {0};
  tDecoderInit(&dc, (uint8_t *)pMsg->pCont + sizeof(SMsgHead), pMsg->contLen - sizeof(SMsgHead));

  SVAlterTbReq vAlterTbReq = {0};
  int64_t      ctimeMs = taosGetTimestampMs();
  code = tDecodeSVAlterTbReqSetCtime(&dc, &vAlterTbReq, ctimeMs);

  destroyAlterTbReq(&vAlterTbReq);

_exit:
  tDecoderClear(&dc);
  if (code) {
    vError("vgId:%d %s failed at line %d since %s", TD_VID(pVnode), __func__, lino, tstrerror(code));
  } else {
    vTrace("vgId:%d %s done, table:%s ctimeMs generated:%" PRId64, TD_VID(pVnode), __func__, vAlterTbReq.tbName,
           ctimeMs);
  }
  return code;
}

static int32_t vnodePreProcessDropTtlMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t code = TSDB_CODE_INVALID_MSG;
  int32_t lino = 0;

  SMsgHead *pContOld = pMsg->pCont;
  int32_t   reqLenOld = pMsg->contLen - sizeof(SMsgHead);

  SArray *tbUids = NULL;
  int64_t timestampMs = 0;

  SVDropTtlTableReq ttlReq = {0};
  if (tDeserializeSVDropTtlTableReq((char *)pContOld + sizeof(SMsgHead), reqLenOld, &ttlReq) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  {  // find expired uids
    tbUids = taosArrayInit(8, sizeof(tb_uid_t));
    if (tbUids == NULL) {
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    timestampMs = (int64_t)ttlReq.timestampSec * 1000;
    code = metaTtlFindExpired(pVnode->pMeta, timestampMs, tbUids, ttlReq.ttlDropMaxCount);
    if (code != 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    ttlReq.nUids = taosArrayGetSize(tbUids);
    ttlReq.pTbUids = tbUids;
  }

  if (ttlReq.nUids == 0) {
    code = TSDB_CODE_MSG_PREPROCESSED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  {  // prepare new content
    int32_t reqLenNew = tSerializeSVDropTtlTableReq(NULL, 0, &ttlReq);
    int32_t contLenNew = reqLenNew + sizeof(SMsgHead);

    SMsgHead *pContNew = rpcMallocCont(contLenNew);
    if (pContNew == NULL) {
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    if (tSerializeSVDropTtlTableReq((char *)pContNew + sizeof(SMsgHead), reqLenNew, &ttlReq) != 0) {
      vError("vgId:%d %s:%d failed to serialize drop ttl request", TD_VID(pVnode), __func__, lino);
    }
    pContNew->contLen = htonl(reqLenNew);
    pContNew->vgId = pContOld->vgId;

    rpcFreeCont(pContOld);
    pMsg->pCont = pContNew;
    pMsg->contLen = contLenNew;
  }

  code = 0;

_exit:
  taosArrayDestroy(tbUids);

  if (code && code != TSDB_CODE_MSG_PREPROCESSED) {
    vError("vgId:%d, %s:%d failed to preprocess drop ttl request since %s, msg type:%s", TD_VID(pVnode), __func__, lino,
           tstrerror(code), TMSG_INFO(pMsg->msgType));
  } else {
    vTrace("vgId:%d, %s done, timestampSec:%d, nUids:%d", TD_VID(pVnode), __func__, ttlReq.timestampSec, ttlReq.nUids);
  }

  return code;
}

extern int64_t tsMaxKeyByPrecision[];
// pArchiveUid is NULL for ordinary submits. For archive submits it holds the uid shared by every table
// data block, 0 until the first block is seen.
static int32_t vnodePreProcessSubmitTbData(SVnode *pVnode, SDecoder *pCoder, int64_t btimeMs, int64_t ctimeMs,
                                           int64_t filterCutoff, bool *pExpiredPrefix, int64_t *pArchiveUid) {
  int32_t code = 0;
  int32_t lino = 0;

  if (tStartDecode(pCoder) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  SSubmitTbData submitTbData;
  uint8_t       version;
  if (tDecodeI32v(pCoder, &submitTbData.flags) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  version = (submitTbData.flags >> 8) & 0xff;
  submitTbData.flags = submitTbData.flags & 0xff;

  if (pArchiveUid != NULL && (submitTbData.flags & (SUBMIT_REQ_AUTO_CREATE_TABLE | SUBMIT_REQ_ONLY_CREATE_TABLE))) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int64_t uid;
  if (submitTbData.flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
    code = vnodePreprocessCreateTableReq(pVnode, pCoder, btimeMs, &uid);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // submit data
  if (tDecodeI64(pCoder, &submitTbData.suid) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  if (submitTbData.flags & SUBMIT_REQ_AUTO_CREATE_TABLE) {
    if (pCoder->pos > pCoder->size || pCoder->size - pCoder->pos < sizeof(int64_t)) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    taosSetInt64Aligned((int64_t *)(pCoder->data + pCoder->pos), uid);
    pCoder->pos += sizeof(int64_t);
  } else {
    if (tDecodeI64(pCoder, &submitTbData.uid) < 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  if (pArchiveUid != NULL) {
    if (submitTbData.suid == 0 || submitTbData.uid == 0 ||
        (*pArchiveUid != 0 && *pArchiveUid != submitTbData.uid)) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    *pArchiveUid = submitTbData.uid;
  }

  if (tDecodeI32v(pCoder, &submitTbData.sver) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // scan and check
  TSKEY now = btimeMs;
  if (pVnode->config.tsdbCfg.precision == TSDB_TIME_PRECISION_MICRO) {
    now *= 1000;
  } else if (pVnode->config.tsdbCfg.precision == TSDB_TIME_PRECISION_NANO) {
    now *= 1000000;
  }

  int32_t keep = pVnode->config.tsdbCfg.keep2;

  TSKEY minKey = now - tsTickPerMin[pVnode->config.tsdbCfg.precision] * keep;
  TSKEY maxKey = tsMaxKeyByPrecision[pVnode->config.tsdbCfg.precision];
  TSKEY iTsKey = 0;
  if (submitTbData.flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
    uint64_t nColData;
    if (tDecodeU64v(pCoder, &nColData) < 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    SColData colData = {0};
    code = tDecodeColData(version, pCoder, &colData, false);
    if (code) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    if (colData.flag != HAS_VALUE) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    // The first column of a column-format submit must be the primary timestamp column: the loop
    // below reads it as TSKEY[nVal]. A forged type (e.g. TINYINT) makes the decoded value area
    // only TYPE_BYTES[type] * nVal bytes, so the TSKEY reads run past it (CWE-125).
    if (colData.cid != PRIMARYKEY_TIMESTAMP_COL_ID || colData.type != TSDB_DATA_TYPE_TIMESTAMP ||
        (int64_t)colData.nData < (int64_t)colData.nVal * (int64_t)sizeof(TSKEY)) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    for (uint32_t iRow = 0; iRow < colData.nVal; iRow++) {
      if (((TSKEY *)colData.pData)[iRow] < minKey || ((TSKEY *)colData.pData)[iRow] > maxKey) {
        iTsKey = ((TSKEY *)colData.pData)[iRow];
        code = TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE;
        TSDB_CHECK_CODE(code, lino, _exit);
      }
    }

    for (uint64_t i = 1; i < nColData; i++) {
      code = tDecodeColData(version, pCoder, &colData, true);
      if (code) {
        code = TSDB_CODE_INVALID_MSG;
        TSDB_CHECK_CODE(code, lino, _exit);
      }
    }
  } else {
    uint64_t nRow;
    if (tDecodeU64v(pCoder, &nRow) < 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    for (uint32_t iRow = 0; iRow < nRow; ++iRow) {
      // the SRow header and the whole row must lie inside the remaining payload
      if (pCoder->pos > pCoder->size || pCoder->size - pCoder->pos < sizeof(SRow)) {
        code = TSDB_CODE_INVALID_MSG;
        TSDB_CHECK_CODE(code, lino, _exit);
      }
      SRow *pRow = (SRow *)(pCoder->data + pCoder->pos);
      if (pRow->len < sizeof(SRow) || pRow->len > pCoder->size - pCoder->pos) {
        code = TSDB_CODE_INVALID_MSG;
        TSDB_CHECK_CODE(code, lino, _exit);
      }
      pCoder->pos += pRow->len;
      // Only an existing single-table stream submit may request filtering.
      // The ordinary scan handles valid batches without allocating row arrays.
      if (pExpiredPrefix != NULL && iRow == 0 &&
          submitTbData.flags == SUBMIT_REQ_SCHEMA_RES &&
          submitTbData.uid != 0 && submitTbData.suid != 0 &&
          taosGetInt64Aligned(&pRow->ts) < filterCutoff) {
        *pExpiredPrefix = true;
        goto _exit;
      }
#ifndef NO_UNALIGNED_ACCESS
      if (pRow->ts < minKey || pRow->ts > maxKey) {
        iTsKey = pRow->ts;
#else
      TSKEY ts = taosGetInt64Aligned(&pRow->ts);
      if (ts < minKey || ts > maxKey) {
        iTsKey = ts;
#endif
        code = TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE;
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      // Check pRow->sver
      if (pRow->sver != submitTbData.sver) {
        code = TSDB_CODE_INVALID_DATA_FMT;
        TSDB_CHECK_CODE(code, lino, _exit);
      }
    }
  }

  if (!tDecodeIsEnd(pCoder)) {
    if (pCoder->pos > pCoder->size || pCoder->size - pCoder->pos < sizeof(int64_t)) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    taosSetInt64Aligned((int64_t *)(pCoder->data + pCoder->pos), ctimeMs);
    pCoder->pos += sizeof(int64_t);
  }

  tEndDecode(pCoder);

_exit:
  if (code) {
    vError("vgId:%d, %s:%d failed to vnodePreProcessSubmitTbData submit request, ts:%"PRId64" since %s", TD_VID(pVnode), __func__,
           lino, iTsKey, tstrerror(code));
  }
  return code;
}
static int32_t vnodeFilterBoundStreamOutput(SVnode *vnode, SRpcMsg *msg,
                                            int64_t cutoff, int8_t precision);

static int32_t vnodePreProcessSubmitMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t code = 0;
  int32_t lino = 0;

  if (tsBypassFlag & TSDB_BYPASS_RA_RPC_RECV_SUBMIT) {
    return TSDB_CODE_MSG_PREPROCESSED;
  }

  SDecoder *pCoder = &(SDecoder){0};

  if (pMsg->pCont == NULL || pMsg->contLen < (int32_t)sizeof(SSubmitReq2Msg)) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int64_t btimeMs = taosGetTimestampMs();
  int64_t submitVersion = taosHton64(((SSubmitReq2Msg *)pMsg->pCont)->version);
  bool     archive = (submitVersion == SUBMIT_REQ_MSG_VERSION_ARCHIVE);
  int64_t  archiveUid = 0;
  int64_t *pArchiveUid = archive ? &archiveUid : NULL;
  bool boundOutput = submitVersion >= STREAM_BOUND_OUTPUT_SUBMIT_VERSION &&
                     submitVersion <= STREAM_BOUND_OUTPUT_SUBMIT_VERSION + TSDB_MAX_PRECISION;
  int64_t filterCutoff = 0;
  if (boundOutput) {
    ((SSubmitReq2Msg *)pMsg->pCont)->version = htobe64(1);
    int8_t precision = submitVersion - STREAM_BOUND_OUTPUT_SUBMIT_VERSION;
    boundOutput = pVnode->config.syncCfg.replicaNum == 1 &&
                  pVnode->config.syncCfg.totalReplicaNum == 1 &&
                  precision == pVnode->config.tsdbCfg.precision &&
                  pVnode->config.tsdbCfg.keep2 > 0 &&
                  pVnode->config.tsdbCfg.keep2 <= INT64_MAX / tsTickPerMin[precision];
    if (boundOutput) {
      // Match apply's timestamp units without truncating sub-millisecond time.
      // Candidate detection and filtering must use this same admission boundary.
      int64_t now = taosGetTimestamp(precision);
      boundOutput = now >= 0;
      if (boundOutput) filterCutoff = now - tsTickPerMin[precision] * pVnode->config.tsdbCfg.keep2;
    }
  }
  if (taosHton64(((SSubmitReq2Msg *)pMsg->pCont)->version) != 1 && !archive) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

_scan:
  tDecoderInit(pCoder, (uint8_t *)pMsg->pCont + sizeof(SSubmitReq2Msg), pMsg->contLen - sizeof(SSubmitReq2Msg));

  if (tStartDecode(pCoder) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  uint64_t nSubmitTbData;
  if (tDecodeU64v(pCoder, &nSubmitTbData) < 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int64_t ctimeMs = btimeMs;
  if (archive && nSubmitTbData == 0) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  for (uint64_t i = 0; i < nSubmitTbData; i++) {
    bool expiredPrefix = false;
    code = vnodePreProcessSubmitTbData(pVnode, pCoder, btimeMs, ctimeMs, filterCutoff,
                                       boundOutput && nSubmitTbData == 1 ? &expiredPrefix : NULL, pArchiveUid);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (expiredPrefix) {
      // Release the decoder before filtering can replace its backing message.
      tDecoderClear(pCoder);
      code = vnodeFilterBoundStreamOutput(pVnode, pMsg, filterCutoff,
                                         submitVersion - STREAM_BOUND_OUTPUT_SUBMIT_VERSION);
      TSDB_CHECK_CODE(code, lino, _exit);
      boundOutput = false;
      goto _scan;
    }
  }

  tEndDecode(pCoder);

_exit:
  tDecoderClear(pCoder);
  if (code) {
    vError("vgId:%d, %s:%d failed to preprocess submit request since %s, msg type:%s", TD_VID(pVnode), __func__, lino,
           tstrerror(code), TMSG_INFO(pMsg->msgType));
  }
  return code;
}

// Encodes a single-point old-shape SDeleteRes (one uid, skey==ekey) and proposes it as an
// independent write, with no client response attached (info.noResp). Used by
// vnodePreProcessDeleteMsg to fan a column-filter DELETE's N matched rows out into N
// independent Raft-committed point-deletes, so every consumer of the WAL -- apply, the stream
// engine's WAL reader, TMQ, taosX raw replay -- only ever sees exact single-point delete ranges,
// with no protocol extension and no changes required in any of them.
static int32_t vnodeProposeSplitDeletePoint(SVnode *pVnode, const SDeleteRes *pBase, uint64_t uid, int64_t skey,
                                            int64_t ekey, int64_t affectedRows) {
  int32_t    code = 0;
  int32_t    size, ret;
  SEncoder   coder = {0};
  SDeleteRes sub = *pBase;
  sub.pSplitPoints = NULL;
  sub.skey = skey;
  sub.ekey = ekey;
  sub.affectedRows = affectedRows;

  SArray *oneUid = taosArrayInit(1, sizeof(uint64_t));
  if (NULL == oneUid) return terrno;
  if (NULL == taosArrayPush(oneUid, &uid)) {
    code = terrno;
    taosArrayDestroy(oneUid);
    return code;
  }
  sub.uidList = oneUid;

  tEncodeSize(tEncodeDeleteRes, &sub, size, ret);
  uint8_t *pCont = rpcMallocCont(size + sizeof(SMsgHead));
  if (NULL == pCont) {
    taosArrayDestroy(oneUid);
    return terrno;
  }
  ((SMsgHead *)pCont)->contLen = size + sizeof(SMsgHead);
  ((SMsgHead *)pCont)->vgId = TD_VID(pVnode);

  tEncoderInit(&coder, pCont + sizeof(SMsgHead), size);
  if (tEncodeDeleteRes(&coder, &sub) != 0) {
    vError("vgId:%d %s failed to encode split delete point uid:%" PRIu64, TD_VID(pVnode), __func__, uid);
    tEncoderClear(&coder);
    taosArrayDestroy(oneUid);
    rpcFreeCont(pCont);
    return terrno != 0 ? terrno : TSDB_CODE_INTERNAL_ERROR;
  }
  tEncoderClear(&coder);
  taosArrayDestroy(oneUid);

  SRpcMsg subMsg = {0};
  subMsg.msgType = TDMT_VND_DELETE;
  subMsg.contLen = size + sizeof(SMsgHead);
  subMsg.pCont = pCont;
  subMsg.info.noResp = 1;

  bool isWeak = false;
  if (vnodeProposeMsg(pVnode, &subMsg, isWeak) < 0) {
    code = (terrno != 0) ? terrno : TSDB_CODE_INTERNAL_ERROR;
  }
  rpcFreeCont(subMsg.pCont);
  return code;
}

static int32_t vnodePreProcessDeleteMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t code = 0;

  int32_t    size;
  int32_t    ret;
  uint8_t   *pCont;
  SEncoder  *pCoder = &(SEncoder){0};
  SDeleteRes res = {0};

  SReadHandle handle = {0};
  handle.vnode = pVnode;
  handle.pMsgCb = &pVnode->msgCb;
  handle.skipRollup = 1;
  initStorageAPI(&handle.api);

  code = qWorkerProcessDeleteMsg(&handle, pVnode->pQuery, pMsg, &res);
  if (code) goto _exit;

  res.ctimeMs = taosGetTimestampMs();

  // Nothing matched in this vgroup, so there is nothing to replicate: vnodeProcessDeleteReq gates
  // its whole body on affectedRows > 0, making the proposal a Raft round and a WAL entry that
  // apply would walk straight past. A DELETE on a super table fans out to every vgroup of the
  // database while typically only one holds the targeted child tables, so without this the empty
  // vgroups each pay for a full no-op write round.
  //
  // Returning TSDB_CODE_MSG_PREPROCESSED makes vnodeProposeWriteMsg skip the propose and hand the
  // message to vnodeHandleProposeError, which answers the client with a bodyless success. The
  // transport fills the response type in from info.msgType + 1 (== TDMT_VND_DELETE_RSP) and the
  // scheduler treats a DELETE response with no body as zero affected rows, which is exactly what
  // this case means. Note the batched propose path (BATCH_ENABLE) drops preprocess failures
  // without answering the client, so this must stay in step with whichever path is compiled in.
  if (0 == res.affectedRows && 0 == taosArrayGetSize(res.pSplitPoints)) {
    // Only the sync leader may conclude that there is nothing to delete: this runs before
    // vnodeProposeMsg, whose syncPropose is the only place leadership is validated, and answering
    // MSG_PREPROCESSED here would skip the redirect that forwards the original request to the
    // current leader. A follower's local scan can come up empty just because its replication
    // lags, so on a follower fall through to the normal propose path and let syncPropose
    // redirect. vnodeIsLeader also rejects a stopping or not-yet-restored vnode, whose scan
    // cannot be trusted to cover everything committed either.
    if (vnodeIsLeader(pVnode)) {
      vDebug("vgId:%d, %s delete matched no rows, skip proposing an empty write", TD_VID(pVnode), __func__);
      taosArrayDestroy(res.uidList);
      taosArrayDestroy(res.pSplitPoints);
      return TSDB_CODE_MSG_PREPROCESSED;
    }
  }

  // A DELETE with an ordinary column filter arrives here as N matched-row points
  // (res.pSplitPoints), computed once by the scan above. Split it into N independent, old-shape
  // SDeleteRes proposals -- one Raft-committed point-delete per matched row -- instead of bundling
  // all N into one message. The first N-1 points are proposed here directly (best-effort: log and
  // move on if one fails, partial completion is accepted); the last point rides through the
  // existing single-proposal path below. affectedRows on that final message is the count of points
  // actually proposed successfully (including the last one itself), not the naive total, so a
  // partial failure is reflected in what the client sees rather than silently overreported.
  int32_t numSplitPoints = taosArrayGetSize(res.pSplitPoints);
  if (numSplitPoints > 0) {
    int64_t succeededPoints = 1;  // the last point always rides through below; count it up front
    for (int32_t i = 0; i < numSplitPoints - 1; i++) {
      SDeleteInterval *pPt = (SDeleteInterval *)taosArrayGet(res.pSplitPoints, i);
      int32_t subCode = vnodeProposeSplitDeletePoint(pVnode, &res, pPt->uid, pPt->skey, pPt->ekey, 1);
      if (subCode) {
        vError("vgId:%d %s failed to propose split delete point %d/%d uid:%" PRIu64 " skey:%" PRId64
               " ekey:%" PRId64 " since %s",
               TD_VID(pVnode), __func__, i + 1, numSplitPoints, pPt->uid, pPt->skey, pPt->ekey, tstrerror(subCode));
      } else {
        succeededPoints++;
      }
    }

    SDeleteInterval *pLast = (SDeleteInterval *)taosArrayGetLast(res.pSplitPoints);
    SArray          *lastUid = taosArrayInit(1, sizeof(uint64_t));
    if (NULL == lastUid || NULL == taosArrayPush(lastUid, &pLast->uid)) {
      code = terrno;
      taosArrayDestroy(lastUid);
      taosArrayDestroy(res.uidList);
      taosArrayDestroy(res.pSplitPoints);
      goto _exit;
    }
    taosArrayDestroy(res.uidList);
    res.uidList = lastUid;
    res.skey = pLast->skey;
    res.ekey = pLast->ekey;
    res.affectedRows = succeededPoints;
  }

  // malloc and encode
  tEncodeSize(tEncodeDeleteRes, &res, size, ret);
  pCont = rpcMallocCont(size + sizeof(SMsgHead));

  ((SMsgHead *)pCont)->contLen = size + sizeof(SMsgHead);
  ((SMsgHead *)pCont)->vgId = TD_VID(pVnode);

  tEncoderInit(pCoder, pCont + sizeof(SMsgHead), size);
  if (tEncodeDeleteRes(pCoder, &res) != 0) {
    vError("vgId:%d %s failed to encode delete response", TD_VID(pVnode), __func__);
  }
  tEncoderClear(pCoder);

  rpcFreeCont(pMsg->pCont);
  pMsg->pCont = pCont;
  pMsg->contLen = size + sizeof(SMsgHead);

  taosArrayDestroy(res.uidList);
  taosArrayDestroy(res.pSplitPoints);

_exit:
  return code;
}

static int32_t vnodePreProcessBatchDeleteMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t code = 0;
  int32_t lino = 0;

  int64_t         ctimeMs = taosGetTimestampMs();
  SBatchDeleteReq pReq = {0};
  SDecoder       *pCoder = &(SDecoder){0};

  tDecoderInit(pCoder, (uint8_t *)pMsg->pCont + sizeof(SMsgHead), pMsg->contLen - sizeof(SMsgHead));

  if (tDecodeSBatchDeleteReqSetCtime(pCoder, &pReq, ctimeMs) < 0) {
    code = TSDB_CODE_INVALID_MSG;
  }

  tDecoderClear(pCoder);
  taosArrayDestroy(pReq.deleteReqs);

  if (code) {
    vError("vgId:%d %s failed at line %d since %s", TD_VID(pVnode), __func__, lino, tstrerror(code));
  } else {
    vTrace("vgId:%d %s done, ctimeMs generated:%" PRId64, TD_VID(pVnode), __func__, ctimeMs);
  }
  return code;
}

static int32_t vnodePreProcessArbCheckSyncMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t ret = 0;
  if ((ret = vnodeCheckState(pVnode)) != 0) {
    vDebug("vgId:%d, failed to preprocess vnode-arb-check-sync request since %s", TD_VID(pVnode), tstrerror(ret));
    return 0;
  }

  SVArbCheckSyncReq syncReq = {0};

  if (tDeserializeSVArbCheckSyncReq((char *)pMsg->pCont + sizeof(SMsgHead), pMsg->contLen - sizeof(SMsgHead),
                                    &syncReq) != 0) {
    return TSDB_CODE_INVALID_MSG;
  }

  ret = vnodeCheckToken(pVnode, syncReq.member0Token, syncReq.member1Token);
  if (ret != 0) {
    vError("vgId:%d, failed to preprocess vnode-arb-check-sync request since %s", TD_VID(pVnode), tstrerror(ret));
  }

  int32_t code = terrno;
  tFreeSVArbCheckSyncReq(&syncReq);

  return code;
}

// Replace the body that follows the SMsgHead of pMsg with pBody. The rebuilt body may be larger than the received
// one (e.g. optional trailing fields are always re-encoded while older senders omit them), so a bigger buffer is
// swapped in when needed instead of writing past the RPC buffer. pBody must not point into pMsg->pCont, and any
// pointer into the old pMsg->pCont is invalid once this returns.
int32_t vnodeRefillMsgBody(SRpcMsg *pMsg, const void *pBody, int32_t bodyLen) {
  if (pMsg == NULL || pMsg->pCont == NULL || pMsg->contLen < (int32_t)sizeof(SMsgHead) || bodyLen < 0 ||
      (pBody == NULL && bodyLen > 0) || bodyLen > INT32_MAX - (int32_t)sizeof(SMsgHead)) {
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t newContLen = (int32_t)sizeof(SMsgHead) + bodyLen;
  if (newContLen > pMsg->contLen) {
    void *pNewCont = rpcMallocCont(newContLen);
    if (pNewCont == NULL) {
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    (void)memcpy(pNewCont, pMsg->pCont, sizeof(SMsgHead));
    rpcFreeCont(pMsg->pCont);
    pMsg->pCont = pNewCont;
  }
  pMsg->contLen = newContLen;
  if (bodyLen > 0) {
    (void)memcpy(POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead)), pBody, bodyLen);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t vnodePreProcessDropTbMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  int32_t          size = 0;
  SDecoder         dc = {0};
  SEncoder         ec = {0};
  SVDropTbBatchReq receivedBatchReqs = {0};
  SVDropTbBatchReq sentBatchReqs = {0};
  uint8_t         *pBuf = NULL;

  if (pVnode->config.isAudit) {
    return TSDB_CODE_PAR_PERMISSION_DENIED;
  }

  if (pMsg->pCont == NULL || pMsg->contLen < (int32_t)sizeof(SMsgHead)) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  tDecoderInit(&dc, POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead)), pMsg->contLen - sizeof(SMsgHead));

  code = tDecodeSVDropTbBatchReq(&dc, &receivedBatchReqs);
  if (code < 0) {
    terrno = code;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  sentBatchReqs.pArray = taosArrayInit(receivedBatchReqs.nReqs, sizeof(SVDropTbReq));
  if (!sentBatchReqs.pArray) {
    code = terrno;
    goto _exit;
  }

  for (int32_t i = 0; i < receivedBatchReqs.nReqs; ++i) {
    SVDropTbReq *pReq = receivedBatchReqs.pReqs + i;
    tb_uid_t     uid = 0;
    if (pReq->requireUidMatch) {
      code = metaGetNameIdxUid(pVnode->pMeta, pReq->name, &uid);
      if (code == TSDB_CODE_TDB_TABLE_NOT_EXIST || code == TSDB_CODE_NOT_FOUND) {
        code = TSDB_CODE_SUCCESS;
      } else {
        TSDB_CHECK_CODE(code, lino, _exit);
      }
    } else {
      uid = metaGetTableEntryUidByName(pVnode->pMeta, pReq->name);
    }
    if (uid == 0) {
      vWarn("vgId:%d, preprocess drop ctb: %s not found", TD_VID(pVnode), pReq->name);
      continue;
    }
    if (pReq->requireUidMatch && pReq->uid != uid) {
      vDebug("vgId:%d, drop table:%s skipped, expected uid:%" PRId64 " actual uid:%" PRId64, TD_VID(pVnode),
             pReq->name, pReq->uid, uid);
      continue;
    }
    pReq->uid = uid;
    vDebug("vgId:%d %s for: %s, uid: %" PRId64, TD_VID(pVnode), __func__, pReq->name, pReq->uid);
    if (taosArrayPush(sentBatchReqs.pArray, pReq) == NULL) {
      code = terrno;
      goto _exit;
    }
  }
  sentBatchReqs.nReqs = sentBatchReqs.pArray->size;

  tEncodeSize(tEncodeSVDropTbBatchReq, &sentBatchReqs, size, code);
  // Encode into a scratch buffer first: decoded names alias the original buffer.
  pBuf = taosMemoryMalloc(size > 0 ? size : 1);
  if (pBuf == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  tEncoderInit(&ec, pBuf, size);
  code = tEncodeSVDropTbBatchReq(&ec, &sentBatchReqs);
  tEncoderClear(&ec);
  if (code != TSDB_CODE_SUCCESS) {
    vError("vgId:%d %s failed to encode drop tb batch req: %s", TD_VID(pVnode), __func__, tstrerror(code));
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  code = vnodeRefillMsgBody(pMsg, pBuf, size);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  taosMemoryFree(pBuf);
  tDecoderClear(&dc);
  if (sentBatchReqs.pArray) {
    taosArrayDestroy(sentBatchReqs.pArray);
  }
  return code;
}

int32_t vnodePreProcessSsMigrateFileSetReq(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t              code = TSDB_CODE_SUCCESS, lino = 0;
  SSsMigrateFileSetReq req = {0};

  code = tDeserializeSSsMigrateFileSetReq(POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead)),
                                          pMsg->contLen - sizeof(SMsgHead), &req);
  if (code < 0) {
    terrno = code;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  req.nodeId = vnodeNodeId(pVnode);
  TAOS_UNUSED(tSerializeSSsMigrateFileSetReq(POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead)),
                                             pMsg->contLen - sizeof(SMsgHead), &req));

_exit:
  return code;
}

// Extract txnId from the encoded message body so that walWriteImpl can mark the WAL
// entry with WAL_IS_TXN_MSG.  SRpcHandleInfo.txnId is NOT transmitted over the RPC
// wire  -  only STransMsgHead fields (traceId, qid, seqNum, ...) are.  We must read
// txnId from the message body before handing the message to syncPropose / WAL.
// This runs before Raft consensus, so overhead (< 1 micros per DDL) is negligible compared
// to the Raft round-trip (milliseconds).
static txn_id_t vnodeExtractTxnId(SRpcMsg *pMsg) {
  void    *body    = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  int32_t  bodyLen = pMsg->contLen - (int32_t)sizeof(SMsgHead);
  if (bodyLen <= 0) return 0;

  switch (pMsg->msgType) {
    case TDMT_VND_TXN_COMMIT: {
      SVTxnCommitReq req = {0};
      if (tDeserializeSVTxnCommitReq(body, bodyLen, &req) >= 0) return req.txnId;
      break;
    }
    case TDMT_VND_TXN_ROLLBACK: {
      SVTxnRollbackReq req = {0};
      if (tDeserializeSVTxnRollbackReq(body, bodyLen, &req) >= 0) return req.txnId;
      break;
    }
    case TDMT_VND_CREATE_STB:
    case TDMT_VND_ALTER_STB: {
      SVCreateStbReq req  = {0};
      SDecoder       coder = {0};
      tDecoderInit(&coder, body, bodyLen);
      txn_id_t txnId = 0;
      if (tDecodeSVCreateStbReq(&coder, &req) >= 0) txnId = req.txnId;
      tDecoderClear(&coder);  // frees all decoder-pool allocations (pSchema etc.)
      return txnId;
    }
    case TDMT_VND_DROP_STB: {
      SVDropStbReq req  = {0};
      SDecoder     coder = {0};
      tDecoderInit(&coder, body, bodyLen);
      txn_id_t txnId = 0;
      if (tDecodeSVDropStbReq(&coder, &req) >= 0) txnId = req.txnId;
      tDecoderClear(&coder);  // SVDropStbReq has no separate heap fields
      return txnId;
    }
    case TDMT_VND_CREATE_TABLE: {
      SVCreateTbBatchReq req  = {0};
      SDecoder           coder = {0};
      tDecoderInit(&coder, body, bodyLen);
      txn_id_t txnId = 0;
      if (tDecodeSVCreateTbBatchReq(&coder, &req) >= 0 && req.nReqs > 0) {
        txnId = req.pReqs[0].txnId;
      }
      tDeleteSVCreateTbBatchReq(&req);  // free heap fields before decoder pool (matches apply handler pattern)
      tDecoderClear(&coder);
      return txnId;
    }
    case TDMT_VND_ALTER_TABLE: {
      SVAlterTbReq req  = {0};
      SDecoder     coder = {0};
      tDecoderInit(&coder, body, bodyLen);
      txn_id_t txnId = 0;
      if (tDecodeSVAlterTbReq(&coder, &req) >= 0) txnId = req.txnId;
      destroyAlterTbReq(&req);
      tDecoderClear(&coder);
      return txnId;
    }
    case TDMT_VND_DROP_TABLE: {
      SVDropTbBatchReq req  = {0};
      SDecoder         coder = {0};
      tDecoderInit(&coder, body, bodyLen);
      txn_id_t txnId = 0;
      if (tDecodeSVDropTbBatchReq(&coder, &req) >= 0 && req.nReqs > 0) {
        txnId = req.pReqs[0].txnId;
      }
      tDecoderClear(&coder);  // pReqs freed here via tDecoderMalloc pool
      return txnId;
    }
    case TDMT_VND_STREAM_NOTIFY_OBJECT: {
      SStreamNotifyObjectReq req  = {0};
      SDecoder               coder = {0};
      tDecoderInit(&coder, body, bodyLen);
      txn_id_t txnId = 0;
      if (tDecodeSStreamNotifyObjectReq(&coder, &req) >= 0) txnId = req.txnId;
      tdDestroySStreamNotifyObjectReq(&req);  // strings + tag blob are heap-allocated
      tDecoderClear(&coder);
      return txnId;
    }
    default:
      break;
  }
  return 0;
}

int32_t vnodePreProcessWriteMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t code = 0;

  if (pVnode->mounted) {
    vError("vgId:%d, mountVgId:%d, skip write msg:%s", TD_VID(pVnode), pVnode->config.mountVgId,
           TMSG_INFO(pMsg->msgType));
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }

  switch (pMsg->msgType) {
    case TDMT_VND_CREATE_TABLE: {
      code = vnodePreProcessCreateTableMsg(pVnode, pMsg);
    } break;
    case TDMT_VND_ALTER_TABLE: {
      code = vnodePreProcessAlterTableMsg(pVnode, pMsg);
    } break;
    case TDMT_VND_FETCH_TTL_EXPIRED_TBS:
    case TDMT_VND_DROP_TTL_TABLE: {
      code = vnodePreProcessDropTtlMsg(pVnode, pMsg);
    } break;
    case TDMT_VND_SUBMIT: {
      METRICS_TIMING_BLOCK(pVnode->writeMetrics.preprocess_time, METRIC_LEVEL_LOW,
                           { code = vnodePreProcessSubmitMsg(pVnode, pMsg); });
    } break;
    case TDMT_VND_DELETE: {
      code = vnodePreProcessDeleteMsg(pVnode, pMsg);
    } break;
    case TDMT_VND_BATCH_DEL: {
      code = vnodePreProcessBatchDeleteMsg(pVnode, pMsg);
    } break;
    case TDMT_VND_ARB_CHECK_SYNC: {
      code = vnodePreProcessArbCheckSyncMsg(pVnode, pMsg);
    } break;
    case TDMT_VND_DROP_TABLE: {
      code = vnodePreProcessDropTbMsg(pVnode, pMsg);
    } break;
#ifdef TD_ENTERPRISE
    case TDMT_VND_SSMIGRATE_FILESET: {
      code = vnodePreProcessSsMigrateFileSetReq(pVnode, pMsg);
    } break;
#endif
    case TDMT_VND_AUDIT_RECORD: {
      vTrace("vgId:%d, pre process TDMT_VND_AUDIT_RECORD", TD_VID(pVnode));
    } break;
    default:
      break;
  }

  if (code && code != TSDB_CODE_MSG_PREPROCESSED) {
    vError("vgId:%d, failed to preprocess write request since %s, msg type:%s", TD_VID(pVnode), tstrerror(code),
           TMSG_INFO(pMsg->msgType));
  } else {
    // Restore txnId from message body into pMsg->info.txnId so that syncPropose
    // carries it into the WAL entry (WAL_IS_TXN_MSG flag + .txn file write).
    // SRpcHandleInfo.txnId is NOT transmitted over the RPC wire; we must re-derive it.
    if (pMsg->info.txnId == 0 && IS_META_MSG(pMsg->msgType)) {
      pMsg->info.txnId = vnodeExtractTxnId(pMsg);
    }
  }
  return code;
}

// Validates that the 8-byte blob sequence slot written back at dataOffset lies
// inside the row's value area (rowDataLen bytes starting at row->data).
int32_t vnodeCheckBlobSeqSlot(int64_t dataLen, uint64_t dataOffset) {
  if (dataLen < (int64_t)BSE_SEQUECE_SIZE || dataOffset > (uint64_t)dataLen - BSE_SEQUECE_SIZE) {
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

// The offset/len of every blob value were checked against the payload when the blob set was decoded (tDecodeBlobSet).
static int32_t inline vnodeSubmitSubRowBlobData(SVnode *pVnode, SSubmitTbData *pSubmitTbData) {
  int32_t code = 0;
  int32_t lino = 0;

  int64_t   st = taosGetTimestampUs();
  SBlobSet *pBlobSet = pSubmitTbData->pBlobSet;
  // initialized before any validation can jump to _exit, which reads both
  SBseBatch *pBatch = NULL;
  bool       batchHandedOff = false;

  // flags carry SUBMIT_REQ_WITH_BLOB but the decoder only reads the blob set when the
  // message has trailing bytes left (tDecodeSSubmitTbData): a crafted message without the
  // trailing set reaches here with a NULL pBlobSet
  if (pBlobSet == NULL || pBlobSet->pSeqTable == NULL) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int32_t sz = taosArrayGetSize(pBlobSet->pSeqTable);

  // the blob set must carry exactly one entry per row (the encoder pairs them by
  // position): fewer entries would leave the remaining rows' blob cells holding their raw
  // wire bytes as the bse seq
  if (taosArrayGetSize(pSubmitTbData->aRowP) != sz) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  code = bseBatchInit(pVnode->pBse, &pBatch, sz);
  TSDB_CHECK_CODE(code, lino, _exit);

  for (int32_t i = 0; i < sz; i++) {
    int64_t     seq = 0;
    SBlobValue *p = taosArrayGet(pBlobSet->pSeqTable, i);
    if (p == NULL) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    if (p->type == TSDB_DATA_BLOB_EMPTY_VALUE || p->type == TSDB_DATA_BLOB_NULL_VALUE) {
      // skip empty or null blob
      continue;
    }

    // the submit message is decoded from the wire: never trust the blob entry's offset/len,
    // a crafted pair would turn bseBatchPut into an arbitrary out-of-bounds read whose
    // bytes get persisted and served back through queries
    // p->offset is uint64_t and pBlobSet->len is int64_t: mixing them lets a
    // negative length wrap to a huge unsigned value and pass the check. Validate
    // the length first, then do the whole range check in unsigned arithmetic.
    int64_t blobLen = pBlobSet->len;
    if (blobLen < 0 || pBlobSet->data == NULL || p->offset > (uint64_t)blobLen ||
        (uint64_t)p->len > (uint64_t)blobLen - p->offset) {
      vError("vgId:%d %s invalid blob entry %d: offset:%" PRIu64 " len:%" PRIu32 " blobLen:%" PRId64,
             TD_VID(pVnode), __func__, i, p->offset, p->len, blobLen);
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    // validate the row and its seq slot BEFORE allocating a bse seq, so a malformed
    // message does not write entries that are immediately recycled
    SRow *row = taosArrayGetP(pSubmitTbData->aRowP, i);
    if (row == NULL || row->len < (int32_t)sizeof(SRow)) {
      // a value entry without a valid row is a malformed message, not a partial-drop case
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    code = vnodeCheckBlobSeqSlot((int64_t)row->len - (int64_t)sizeof(SRow), p->dataOffset);
    TSDB_CHECK_CODE(code, lino, _exit);

    code = bseBatchPut(pBatch, &seq, pBlobSet->data + p->offset, p->len);
    TSDB_CHECK_CODE(code, lino, _exit);

    if (tPutU64(row->data + p->dataOffset, seq) < 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  batchHandedOff = true;  // set before the call on purpose: bseCommitBatch owns pBatch from here and may recycle it
  code = bseCommitBatch(pVnode->pBse, pBatch);
  TSDB_CHECK_CODE(code, lino, _exit);

  int64_t cost = taosGetTimestampUs() - st;
  if (cost >= 500) {
    vDebug("vgId:%d, %s, cost:%" PRId64 "us, rows:%d, size:%" PRId64 "", TD_VID(pVnode), __func__, cost, sz,
           pBlobSet->len);
  }
_exit:
  if (code != 0) {
    // an uncommitted batch stays queued and would block every later blob batch of this vnode
    if (pBatch != NULL && !batchHandedOff) {
      (void)bseRecycleBatch(pVnode->pBse, pBatch);
    }
    vError("vgId:%d %s failed at line %d since %s", TD_VID(pVnode), __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t inline vnodeSubmitSubColBlobData(SVnode *pVnode, SSubmitTbData *pSubmitTbData) {
  int32_t code = 0;
  int32_t lino = 0;

  int32_t   blobColIdx = 0;
  SColData *pBlobCol = NULL;
  int64_t   st = taosGetTimestampUs();
  SBlobSet *pBlobSet = pSubmitTbData->pBlobSet;
  // initialized before any validation can jump to _exit, which reads both
  SBseBatch *pBatch = NULL;
  bool       batchHandedOff = false;

  // flags carry SUBMIT_REQ_WITH_BLOB but the decoder only reads the blob set when the
  // message has trailing bytes left (tDecodeSSubmitTbData): a crafted message without the
  // trailing set reaches here with a NULL pBlobSet
  if (pBlobSet == NULL || pBlobSet->pSeqTable == NULL) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int32_t sz = taosArrayGetSize(pBlobSet->pSeqTable);

  if (pSubmitTbData->aCol == NULL) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  SColData *p = (SColData *)TARRAY_DATA(pSubmitTbData->aCol);
  for (int32_t i = 0; i < TARRAY_SIZE(pSubmitTbData->aCol); i++) {
    if (IS_STR_DATA_BLOB(p[i].type)) {
      pBlobCol = &p[i];
      break;
    }
  }
  if (pBlobCol == NULL) {
    vError("vgId:%d %s failed to find blob column in submit data", TD_VID(pVnode), __func__);
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  // the blob set must carry exactly one entry per value cell of the blob column (the
  // encoder pairs them by position): fewer entries would leave the trailing cells holding
  // their raw wire bytes as the bse seq, more would overflow pBlobCol->pData
  if (pBlobCol->nVal != sz) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  code = bseBatchInit(pVnode->pBse, &pBatch, sz);
  TSDB_CHECK_CODE(code, lino, _exit);

  int32_t offset = 0;
  for (int32_t i = 0; i < sz; i++) {
    int64_t     seq = 0;
    SBlobValue *p = taosArrayGet(pBlobSet->pSeqTable, i);
    if (p == NULL) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    if (p->type == TSDB_DATA_BLOB_EMPTY_VALUE || p->type == TSDB_DATA_BLOB_NULL_VALUE) {
      // skip empty or null blob
      continue;
    }

    // decoded from the wire: an unchecked offset/len pair is an out-of-bounds read into bse
    int64_t blobLen = pBlobSet->len;
    if (blobLen < 0 || pBlobSet->data == NULL || p->offset > (uint64_t)blobLen ||
        (uint64_t)p->len > (uint64_t)blobLen - p->offset) {
      vError("vgId:%d %s invalid blob entry %d: offset:%" PRIu64 " len:%" PRIu32 " blobLen:%" PRId64,
             TD_VID(pVnode), __func__, i, p->offset, p->len, blobLen);
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    // the submit message is decoded from the wire: more value entries than the blob column
    // holds would write past the end of pBlobCol->pData; validate the slot BEFORE
    // allocating a bse seq for the value
    code = vnodeCheckBlobSeqSlot(pBlobCol->nData, (uint64_t)offset);
    TSDB_CHECK_CODE(code, lino, _exit);

    code = bseBatchPut(pBatch, &seq, pBlobSet->data + p->offset, p->len);
    TSDB_CHECK_CODE(code, lino, _exit);

    memcpy(pBlobCol->pData + offset, (void *)&seq, BSE_SEQUECE_SIZE);
    offset += BSE_SEQUECE_SIZE;
  }

  batchHandedOff = true;  // set before the call on purpose: bseCommitBatch owns pBatch from here and may recycle it
  code = bseCommitBatch(pVnode->pBse, pBatch);
  TSDB_CHECK_CODE(code, lino, _exit);

  int64_t cost = taosGetTimestampUs() - st;
  if (cost >= 500) {
    vDebug("vgId:%d, %s, cost:%" PRId64 "us, rows:%d, size:%" PRId64 "", TD_VID(pVnode), __func__, cost, sz,
           pBlobSet->len);
  }
_exit:
  if (code != 0) {
    // an uncommitted batch stays queued and would block every later blob batch of this vnode
    if (pBatch != NULL && !batchHandedOff) {
      (void)bseRecycleBatch(pVnode->pBse, pBatch);
    }
    vError("vgId:%d %s failed at line %d since %s", TD_VID(pVnode), __func__, lino, tstrerror(code));
  }
  return code;
}
static int32_t inline vnodeSubmitBlobData(SVnode *pVnode, SSubmitTbData *pData) {
  int32_t code = 0;
  if (pData->flags & SUBMIT_REQ_WITH_BLOB) {
    if (pData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
      code = vnodeSubmitSubColBlobData(pVnode, pData);
    } else {
      code = vnodeSubmitSubRowBlobData(pVnode, pData);
    }
  }

  return code;
}

static int32_t vnodeProcessWriteMsgImpl(SVnode *pVnode, SRpcMsg *pMsg, int64_t ver, SRpcMsg *pRsp);

int32_t vnodeProcessWriteMsg(SVnode *pVnode, SRpcMsg *pMsg, int64_t ver, SRpcMsg *pRsp) {
  // Check the gate and count the write in the same critical section (the one lock main took here as well): a meta
  // compact sets disableWrite under this mutex, then waits for writing == 0, so it sees every write admitted before it.
  (void)taosThreadMutexLock(&pVnode->mutex);
  if (pVnode->disableWrite) {
    (void)taosThreadMutexUnlock(&pVnode->mutex);
    // callers retry every 200ms, so keep this out of the error log
    vDebug("vgId:%d write is disabled for snapshot or meta compact, version:%" PRId64, TD_VID(pVnode), ver);
    return TSDB_CODE_VND_WRITE_DISABLED;
  }
  (void)atomic_add_fetch_32(&pVnode->writing, 1);
  (void)taosThreadMutexUnlock(&pVnode->mutex);

  int32_t code = vnodeProcessWriteMsgImpl(pVnode, pMsg, ver, pRsp);

  // no lock: the compact only polls the count, and the atomic gives its read the changes made by this write
  (void)atomic_sub_fetch_32(&pVnode->writing, 1);
  return code;
}

static int32_t vnodeProcessWriteMsgImpl(SVnode *pVnode, SRpcMsg *pMsg, int64_t ver, SRpcMsg *pRsp) {
  int32_t code = 0;
  int32_t lino = 0;
  void   *ptr = NULL;
  void   *pReq;
  int32_t len;

  if (ver <= pVnode->state.applied) {
    vError("vgId:%d, duplicate write request. ver: %" PRId64 ", applied: %" PRId64, TD_VID(pVnode), ver,
           pVnode->state.applied);
    return terrno = TSDB_CODE_VND_DUP_REQUEST;
  }

  vGDebug(&pMsg->info.traceId,
          "vgId:%d, index:%" PRId64 ", process write request:%s, applied:%" PRId64 ", state.applyTerm:%" PRId64
          ", conn.applyTerm:%" PRId64 ", contLen:%d",
          TD_VID(pVnode), ver, TMSG_INFO(pMsg->msgType), pVnode->state.applied, pVnode->state.applyTerm,
          pMsg->info.conn.applyTerm, pMsg->contLen);

  if (!(pVnode->state.applyTerm <= pMsg->info.conn.applyTerm)) {
    vError("vgId:%d, applyTerm mismatch, expected: %" PRId64 ", received: %" PRId64, TD_VID(pVnode),
           pVnode->state.applyTerm, pMsg->info.conn.applyTerm);
    return terrno = TSDB_CODE_INTERNAL_ERROR;
  }

  if (!(pVnode->state.applied + 1 == ver)) {
    vError("vgId:%d, mountVgId:%d, ver mismatch, expected: %" PRId64 ", received: %" PRId64, TD_VID(pVnode),
           pVnode->config.mountVgId, pVnode->state.applied + 1, ver);
    return terrno = TSDB_CODE_INTERNAL_ERROR;
  }

  atomic_store_64(&pVnode->state.applied, ver);
  atomic_store_64(&pVnode->state.applyTerm, pMsg->info.conn.applyTerm);

  if (!syncUtilUserCommit(pMsg->msgType)) goto _exit;

  // skip header
  pReq = POINTER_SHIFT(pMsg->pCont, sizeof(SMsgHead));
  len = pMsg->contLen - sizeof(SMsgHead);
  bool needCommit = false;
  bool forceTrimWal = false;

  switch (pMsg->msgType) {
    /* META */
    case TDMT_VND_CREATE_STB:
      code = vnodeProcessCreateStbReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_ALTER_STB:
      code = vnodeProcessAlterStbReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_DROP_STB:
      code = vnodeProcessDropStbReq(pVnode, ver, pReq, len, pRsp, pMsg);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_CREATE_TABLE:
      code = vnodeProcessCreateTbReq(pVnode, ver, pReq, len, pRsp, pMsg);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_ALTER_TABLE:
      code = vnodeProcessAlterTbReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_DROP_TABLE:
    case TDMT_VND_SNODE_DROP_TABLE:
      code = vnodeProcessDropTbReq(pVnode, ver, pReq, len, pRsp, pMsg);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_STREAM_NOTIFY_OBJECT:
      code = vnodeProcessStreamNotifyObjectReq(pVnode, ver, pReq, len, pRsp, pMsg);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_CREATE_RSMA:
      code = vnodeProcessCreateRsmaReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_DROP_RSMA:
      code = vnodeProcessDropRsmaReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_ALTER_RSMA:
      code = vnodeProcessAlterRsmaReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_DROP_TTL_TABLE:
      code = vnodeProcessDropTtlTbReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_FETCH_TTL_EXPIRED_TBS:
      code = vnodeProcessFetchTtlExpiredTbs(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_TRIM:
      code = vnodeProcessTrimReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
      case TDMT_VND_TRIM_WAL:
        needCommit = true;
        forceTrimWal = true;
        break;
#ifdef TD_ENTERPRISE
    case TDMT_VND_SSMIGRATE_FILESET:
      if (vnodeProcessSsMigrateFileSetReq(pVnode, ver, pReq, len, pRsp) < 0) goto _err;
      break;
    case TDMT_VND_FOLLOWER_SSMIGRATE:
      if (vnodeProcessFollowerSsMigrateReq(pVnode, ver, pReq, len, pRsp) < 0) goto _err;
      break;
    case TDMT_VND_KILL_SSMIGRATE:
      if (vnodeProcessKillSsMigrateReq(pVnode, ver, pReq, len, pRsp) < 0) goto _err;
      break;
#endif

    /* BATCH META TXN */
    case TDMT_VND_TXN_COMMIT:
      code = vnodeProcessTxnCommitReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_TXN_ROLLBACK:
      code = vnodeProcessTxnRollbackReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;

    /* TSDB */
    case TDMT_VND_SUBMIT: {
      METRICS_TIMING_BLOCK(pVnode->writeMetrics.apply_time, METRIC_LEVEL_LOW, {
        if (vnodeProcessSubmitReq(pVnode, ver, pMsg->pCont, pMsg->contLen, pRsp, pMsg) < 0) goto _err;
      });
      METRICS_UPDATE(pVnode->writeMetrics.apply_bytes, METRIC_LEVEL_LOW, (int64_t)pMsg->contLen);
      break;
    }
    case TDMT_VND_DELETE:
      code = vnodeProcessDeleteReq(pVnode, ver, pReq, len, pRsp, pMsg);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_BATCH_DEL:
      code = vnodeProcessBatchDeleteReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
      /* TQ */
#if defined(USE_TQ) || defined(USE_STREAM)
    case TDMT_VND_TMQ_SUBSCRIBE:
      // if (!pVnode->restored) {
      //   vWarn("vgId:%d, skip tmq subscribe during restore, ver:%" PRId64, TD_VID(pVnode), ver);
      //   break;
      // }
      code = tqProcessSubscribeReq(pVnode->pTq, ver, pReq, len);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_TMQ_DELETE_SUB:
      // if (!pVnode->restored) {
      //   vWarn("vgId:%d, skip tmq subscribe during restore, ver:%" PRId64, TD_VID(pVnode), ver);
      //   break;
      // }
      code = tqProcessDeleteSubReq(pVnode->pTq, ver, pMsg->pCont, pMsg->contLen);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_TMQ_COMMIT_OFFSET:
      code = tqProcessOffsetCommitReq(pVnode->pTq, ver, pReq, len);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_TMQ_COMMIT_CURSOR:
      code = tqProcessCursorCommitReq(pVnode->pTq, ver, pReq, len);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
#endif
    case TDMT_VND_ALTER_CONFIRM:
      needCommit = pVnode->config.hashChange;
      code = vnodeProcessAlterConfirmReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_ALTER_CONFIG:
      vnodeProcessAlterConfigReq(pVnode, ver, pReq, len, pRsp);
      break;
    case TDMT_VND_COMMIT:
      needCommit = true;
      break;
#ifdef TD_ENTERPRISE
    case TDMT_VND_SYNC_COMMIT:
      code = vnodeProcessSyncCommitReq(pVnode, pMsg);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
#endif
    case TDMT_VND_CREATE_INDEX:
      code = vnodeProcessCreateIndexReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_DROP_INDEX:
      code = vnodeProcessDropIndexReq(pVnode, ver, pReq, len, pRsp);
      TSDB_CHECK_CODE(code, lino, _err);
      break;
    case TDMT_VND_COMPACT:
      vnodeProcessCompactVnodeReq(pVnode, ver, pReq, len, pRsp);
      goto _exit;
    case TDMT_VND_SCAN:
      vnodeProcessScanVnodeReq(pVnode, ver, pReq, len, pRsp);
      goto _exit;
    case TDMT_SYNC_CONFIG_CHANGE:
      vnodeProcessConfigChangeReq(pVnode, ver, pReq, len, pRsp);
      break;
#ifdef TD_ENTERPRISE
    case TDMT_VND_KILL_COMPACT:
      vnodeProcessKillCompactReq(pVnode, ver, pReq, len, pRsp);
      break;
#endif
    case TDMT_VND_KILL_SCAN:
      vnodeProcessKillScanReq(pVnode, ver, pReq, len, pRsp);
      break;
    case TDMT_VND_KILL_TRIM:
      vnodeProcessKillRetentionReq(pVnode, ver, pReq, len, pRsp);
      break;
    /* ARB */
    case TDMT_VND_ARB_CHECK_SYNC:
      vnodeProcessArbCheckSyncReq(pVnode, pReq, len, pRsp);
      break;
    case TDMT_VND_AUDIT_RECORD:
      vTrace("vgId:%d, processed audit msg", TD_VID(pVnode));
      code = vnodeProcessAuditRecordReq(pVnode, ver, pReq, len, pMsg);
      pRsp->code = code;
      pRsp->msgType = TDMT_VND_AUDIT_RECORD_RSP;
      pRsp->pCont = NULL;
      pRsp->contLen = 0;
      if (code) {
        goto _err;
      }
      break;
    default:
      vError("vgId:%d, unprocessed msg, %d", TD_VID(pVnode), pMsg->msgType);
      return TSDB_CODE_INVALID_MSG;
  }

  vGDebug(&pMsg->info.traceId, "vgId:%d, index:%" PRId64 ", msg processed, code:0x%x", TD_VID(pVnode), ver, pRsp->code);

  walApplyVer(pVnode->pWal, ver);

  // commit if need
  if (needCommit) {
    vInfo("vgId:%d, commit at version %" PRId64, TD_VID(pVnode), ver);
    code = vnodeAsyncCommit(pVnode, forceTrimWal);
    if (code) {
      vError("vgId:%d, failed to vnode async commit since %s.", TD_VID(pVnode), tstrerror(terrno));
      goto _err;
    }

    // start a new one
    METRICS_TIMING_BLOCK(pVnode->writeMetrics.memtable_wait_time, METRIC_LEVEL_LOW, {
      code = vnodeBegin(pVnode);
      if (code) {
        vError("vgId:%d, failed to begin vnode since %s.", TD_VID(pVnode), tstrerror(terrno));
        goto _err;
      }
    });
  }

_exit:
  return 0;

_err:
  if (code == TSDB_CODE_TDB_TABLE_ALREADY_EXIST) {
    vInfo("vgId:%d, process %s request failed since %s, lino 1:%d ver:%" PRId64, TD_VID(pVnode),
          TMSG_INFO(pMsg->msgType), tstrerror(code), lino, ver);
  } else if (code) {
    vError("vgId:%d, process %s request failed since %s, lino 2:%d ver:%" PRId64, TD_VID(pVnode),
           TMSG_INFO(pMsg->msgType), tstrerror(code), lino, ver);
  }

  return code;
}

int32_t vnodePreprocessQueryMsg(SVnode *pVnode, SRpcMsg *pMsg) {
  if (TDMT_SCH_QUERY != pMsg->msgType && TDMT_SCH_MERGE_QUERY != pMsg->msgType &&
      TDMT_SCH_CQ_QUERY != pMsg->msgType) {
    return 0;
  }

  int32_t qType = 0;
  bool    chkGrant = (TDMT_SCH_QUERY == pMsg->msgType);
  if (TDMT_SCH_CQ_QUERY == pMsg->msgType) {
    SSubQueryMsg queryMsg = {0};
    if (tDeserializeSSubQueryMsg(pMsg->pCont, pMsg->contLen, &queryMsg) < 0) {
      return TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
    chkGrant = (TDMT_SCH_QUERY == queryMsg.cqOriginalMsgType);
    tFreeSSubQueryMsg(&queryMsg);
  }
  return qWorkerPreprocessQueryMsg(pVnode->pQuery, pMsg, chkGrant, &qType);
}

static bool vnodeAllowFollowerRead(SVnode *pVnode, SRpcMsg *pMsg) {
  if (!tsEnableFollowerRead || !syncIsReadyForReplicaRead(pVnode->sync)) {
    return false;
  }

  SSubQueryMsg queryMsg = {0};
  if (tDeserializeSSubQueryMsgExt(pMsg->pCont, pMsg->contLen, &queryMsg, TSDB_SUBQ_DEC_SKIP_ALL) < 0) {
    return false;
  }

  bool allow = queryMsg.allowFollowerRead;
  tFreeSSubQueryMsg(&queryMsg);
  return allow;
}

static bool vnodeAllowFollowerFetch(SVnode *pVnode, SRpcMsg *pMsg) {
  if (!tsEnableFollowerRead || !syncIsReadyForReplicaRead(pVnode->sync)) {
    return false;
  }

  SResFetchReq fetchReq = {0};
  if (tDeserializeSResFetchReq(pMsg->pCont, pMsg->contLen, &fetchReq) < 0) {
    return false;
  }

  bool allow = fetchReq.allowFollowerRead;
  tDestroySResFetchReq(&fetchReq);
  return allow;
}

int32_t vnodeProcessQueryMsg(SVnode *pVnode, SRpcMsg *pMsg, SQueueInfo *pInfo) {
  const STraceId *trace = &pMsg->info.traceId;
  vDebug("vgId:%d, msg:%s, %p in vnode query queue is processing, %" PRIx64 ":%" PRIx64,
    pVnode->config.vgId, TMSG_INFO(pMsg->msgType), pMsg, TRACE_GET_ROOTID(trace), TRACE_GET_MSGID(trace));

  if (pMsg->msgType == TDMT_VND_SUBMIT) return vnodeAdmitStreamResult(pVnode, pMsg, pInfo);

  SReadHandle handle = {0};
  handle.vnode = pVnode;
  handle.pMsgCb = &pVnode->msgCb;
  handle.pWorkerCb = pInfo->workerCb;
  initStorageAPI(&handle.api);
  int32_t code = TSDB_CODE_SUCCESS;
  bool    redirected = false;

  switch (pMsg->msgType) {
    case TDMT_SCH_CQ_QUERY_CAPABILITY:
      return qWorkerProcessCqCapabilityMsg(pVnode, pVnode->pQuery, pMsg, CQ_WORKER_NODE_VNODE,
                                           pVnode->config.vgId);
    case TDMT_SCH_QUERY:
      if (!syncIsReadyForRead(pVnode->sync) && !vnodeAllowFollowerRead(pVnode, pMsg)) {
        pMsg->code = (terrno) ? terrno : TSDB_CODE_SYN_NOT_LEADER;
        redirected = true;
      }
      code = qWorkerProcessQueryMsg(&handle, pVnode->pQuery, pMsg, 0);
      if (redirected) {
        vnodeRedirectRpcMsg(pVnode, pMsg, pMsg->code);
        return 0;
      }

      return code;
    case TDMT_SCH_CQ_QUERY: {
      SSubQueryMsg queryMsg = {0};
      if (tDeserializeSSubQueryMsg(pMsg->pCont, pMsg->contLen, &queryMsg) < 0) {
        return TSDB_CODE_TMQ_CQ_STALE_STATE;
      }
      bool dataQuery = (TDMT_SCH_QUERY == queryMsg.cqOriginalMsgType);
      tFreeSSubQueryMsg(&queryMsg);
      if (dataQuery && !syncIsReadyForRead(pVnode->sync) && !vnodeAllowFollowerRead(pVnode, pMsg)) {
        pMsg->code = (terrno) ? terrno : TSDB_CODE_SYN_NOT_LEADER;
        redirected = true;
      }
      code = qWorkerProcessQueryMsg(&handle, pVnode->pQuery, pMsg, 0);
      if (redirected && code == TSDB_CODE_SUCCESS) {
        vnodeRedirectRpcMsg(pVnode, pMsg, pMsg->code);
        return 0;
      }
      return code;
    }
    case TDMT_SCH_MERGE_QUERY:
      return qWorkerProcessQueryMsg(&handle, pVnode->pQuery, pMsg, 0);
    case TDMT_SCH_QUERY_CONTINUE:
      return qWorkerProcessCQueryMsg(&handle, pVnode->pQuery, pMsg, 0);
    case TDMT_VND_TMQ_CONSUME:
      return tqProcessPollReq(pVnode->pTq, pMsg);
    case TDMT_VND_VTABLE_REF_RESOLVE:
      return vnodeProcessVTableRefResolveReq(pVnode, pMsg);
    default:
      vError("unknown msg type:%d in query queue", pMsg->msgType);
      return TSDB_CODE_APP_ERROR;
  }
}

// Called after receipt of the complete submit. Reader requests run on the separate
// stream reader pool, including when the result and source vgroups share a dnode.
static int32_t vnodeAdmitStreamResult(SVnode *vnode, SRpcMsg *msg, SQueueInfo *queue) {
  const int32_t tailSize = STREAM_RESULT_ADMISSION_WIRE_SIZE;
  if (!msg->pCont || msg->contLen <= (int32_t)(sizeof(SSubmitReq2Msg) + sizeof(int32_t)) + tailSize)
    return TSDB_CODE_INVALID_MSG;
  SSubmitReq2Msg *submit = msg->pCont;
  const int32_t   submitLen = msg->contLen - tailSize;
  int32_t         frameLen = 0;
  memcpy(&frameLen, submit->data, sizeof(frameLen));
  if (submit->header.vgId != TD_VID(vnode) || submit->header.contLen != msg->contLen ||
      be64toh(submit->version) != STREAM_CONDITIONAL_SUBMIT_VERSION ||
      frameLen != submitLen - (int32_t)sizeof(*submit) - (int32_t)sizeof(frameLen))
    return TSDB_CODE_INVALID_MSG;
  void                  *tail = POINTER_SHIFT(msg->pCont, submitLen);
  SStreamResultAdmission admission = {0};
  TAOS_CHECK_RETURN(tDeserializeStreamResultAdmission(tail, tailSize, &admission));

  SEpSet ep = {.numOfEps = 1};
  if (!vnode->msgCb.getDnodeEpFp || !vnode->msgCb.clientRpc) return TSDB_CODE_NEED_RETRY;
  vnode->msgCb.getDnodeEpFp(vnode->msgCb.data, admission.triggerDnodeId, NULL, ep.eps[0].fqdn, &ep.eps[0].port);
  if (!ep.eps[0].fqdn[0] || !ep.eps[0].port) return TSDB_CODE_NEED_RETRY;

  SRpcMsg check = {.msgType = TDMT_STREAM_VALIDATE_RESULT, .contLen = sizeof(SMsgHead) + tailSize};
  check.pCont = rpcMallocCont(check.contLen);
  if (!check.pCont) return terrno;
  SMsgHead *head = check.pCont;
  head->vgId = htonl(SNODE_HANDLE);
  head->contLen = htonl(check.contLen);
  memcpy(head + 1, tail, tailSize);

  // Release the query execution slot during the RPC. Bound replacement workers
  // per dnode even if every source is unavailable and more batches keep arriving.
  static int32_t           activeChecks = 0;
  SQueryAutoQWorkerPoolCB *worker = queue->workerCb;
  int32_t                  code = TSDB_CODE_NEED_RETRY;
  SRpcMsg                  reply = {0};
  if (atomic_add_fetch_32(&activeChecks, 1) <= queue->threadNum && worker && !worker->beforeBlocking(worker->pPool)) {
    code =
        rpcSendRecvWithTimeout(vnode->msgCb.clientRpc, &ep, &check, &reply, NULL, STREAM_RESULT_ADMISSION_TIMEOUT_MS);
    int32_t recovered = worker->afterRecoverFromBlocking(worker->pPool);
    if (!code) code = recovered;
  } else {
    rpcFreeCont(check.pCont);
  }
  atomic_sub_fetch_32(&activeChecks, 1);
  rpcFreeCont(reply.pCont);
  if (code) return TSDB_CODE_NEED_RETRY;
  if (reply.code == TSDB_CODE_STREAM_EXEC_CANCELLED) return reply.code;
  if (reply.code) return TSDB_CODE_NEED_RETRY;
  if (reply.msgType != TDMT_STREAM_VALIDATE_RESULT_RSP || reply.contLen != 0) return TSDB_CODE_INVALID_MSG;

  // Preserve the original payload, destination and submitter when re-entering the normal write queue.
  submit->header.contLen = submitLen;
  submit->version = htobe64(1);
  msg->contLen = submitLen;
  // The queue callback consumes the buffer and tmsgPutToQueue replies on enqueue failure.
  TAOS_UNUSED(tmsgPutToQueue(&vnode->msgCb, WRITE_QUEUE, msg));
  return 0;
}

int32_t vnodeProcessFetchMsg(SVnode *pVnode, SRpcMsg *pMsg, SQueueInfo *pInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  const STraceId *trace = &pMsg->info.traceId;
  vDebug("vgId:%d, msg:%s, %p in fetch queue is processing, %" PRIx64 ":%" PRIx64, 
    pVnode->config.vgId, TMSG_INFO(pMsg->msgType), pMsg, TRACE_GET_ROOTID(trace), TRACE_GET_MSGID(trace));
  if ((pMsg->msgType == TDMT_SCH_FETCH || pMsg->msgType == TDMT_SCH_CQ_FETCH ||
       pMsg->msgType == TDMT_VND_TABLE_META || pMsg->msgType == TDMT_VND_TABLE_CFG ||
       pMsg->msgType == TDMT_VND_BATCH_META || pMsg->msgType == TDMT_VND_TABLE_NAME ||
       pMsg->msgType == TDMT_VND_VSUBTABLES_META || pMsg->msgType == TDMT_VND_VSTB_REF_DBS ||
       pMsg->msgType == TDMT_VND_CHECK_HAS_CTB ||
       pMsg->msgType == TDMT_VND_CHECK_STB_ALTER_NAME ||
      pMsg->msgType == TDMT_VND_VTB_TAG_COND) &&
      !syncIsReadyForRead(pVnode->sync) &&
      !((pMsg->msgType == TDMT_SCH_FETCH || pMsg->msgType == TDMT_SCH_CQ_FETCH) &&
        vnodeAllowFollowerFetch(pVnode, pMsg))) {
    vnodeRedirectRpcMsg(pVnode, pMsg, terrno);
    return 0;
  }

  switch (pMsg->msgType) {
    case TDMT_SCH_FETCH:
    case TDMT_SCH_MERGE_FETCH:
    case TDMT_SCH_CQ_FETCH:
      return qWorkerProcessFetchMsg(pVnode, pVnode->pQuery, pMsg, 0);
    case TDMT_SCH_FETCH_RSP:
      return qWorkerProcessRspMsg(pVnode, pVnode->pQuery, pMsg, NULL, 0);
    // case TDMT_SCH_CANCEL_TASK:
    //   return qWorkerProcessCancelMsg(pVnode, pVnode->pQuery, pMsg, 0);
    case TDMT_SCH_DROP_TASK:
      return qWorkerProcessDropMsg(pVnode, pVnode->pQuery, pMsg, 0);
    case TDMT_SCH_TASK_NOTIFY:
      return qWorkerProcessNotifyMsg(pVnode, pVnode->pQuery, pMsg, 0);
    case TDMT_SCH_QUERY_HEARTBEAT:
      return qWorkerProcessHbMsg(pVnode, pVnode->pQuery, pMsg, 0);
    // pVnode->pMeta may be replaced by "compact ... meta_only" (vnodeCompactMetaCommit holds metaRWLock for write),
    // so the meta fetches below must hold the read lock.
    case TDMT_VND_TABLE_META:
    case TDMT_VND_TABLE_NAME:
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      code = vnodeGetTableMeta(pVnode, pMsg, true);
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      return code;
    case TDMT_VND_TABLE_CFG:
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      code = vnodeGetTableCfg(pVnode, pMsg, true);
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      return code;
    case TDMT_VND_BATCH_META: {
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      METRICS_TIMING_BLOCK(pVnode->writeMetrics.fetch_batch_meta_time, METRIC_LEVEL_LOW,
                           { code = vnodeGetBatchMeta(pVnode, pMsg); });
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      METRICS_UPDATE(pVnode->writeMetrics.fetch_batch_meta_count, METRIC_LEVEL_LOW, 1);
      return code;
    }
    case TDMT_VND_VSUBTABLES_META:
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      code = vnodeGetVSubtablesMeta(pVnode, pMsg);
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      return code;
    case TDMT_VND_VSTB_REF_DBS:
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      code = vnodeGetVStbRefDbs(pVnode, pMsg);
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      return code;
    case TDMT_VND_CHECK_HAS_CTB:
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      code = vnodeProcessCheckHasCtbReq(pVnode, pMsg);
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      return code;
    case TDMT_VND_CHECK_STB_ALTER_NAME:
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      code = vnodeProcessCheckStbAlterNameReq(pVnode, pMsg);
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      return code;
    case TDMT_VND_VTB_TAG_COND:
      (void)taosThreadRwlockRdlock(&pVnode->metaRWLock);
      code = vnodeGetVTbTagCond(pVnode, pMsg, true);
      (void)taosThreadRwlockUnlock(&pVnode->metaRWLock);
      return code;
    case TDMT_VND_QUERY_SCAN_PROGRESS:
      return vnodeQueryScanProgress(pVnode, pMsg);
    case TDMT_VND_QUERY_LAST_CACHE_PROGRESS:
      return vnodeQueryLastCacheProgress(pVnode, pMsg);
    case TDMT_VND_REBUILD_LAST_CACHE:
      return vnodeRebuildLastCache(pVnode, pMsg);
    case TDMT_VND_KILL_LAST_CACHE:
      return vnodeKillLastCache(pVnode, pMsg);
#ifdef TD_ENTERPRISE
    case TDMT_VND_QUERY_COMPACT_PROGRESS:
      return vnodeQueryCompactProgress(pVnode, pMsg);

    case TDMT_VND_LIST_SSMIGRATE_FILESETS:
      return vnodeListSsMigrateFileSets(pVnode, pMsg);

    case TDMT_VND_QUERY_SSMIGRATE_PROGRESS:
      return vnodeQuerySsMigrateProgress(pVnode, pMsg);
#endif
    case TDMT_VND_QUERY_TRIM_PROGRESS:
      return vnodeQueryRetentionProgress(pVnode, pMsg);
      //    case TDMT_VND_TMQ_CONSUME:
      //      return tqProcessPollReq(pVnode->pTq, pMsg);
#ifdef USE_TQ
    case TDMT_VND_TMQ_VG_WALINFO:
      return tqProcessVgWalInfoReq(pVnode->pTq, pMsg);
    case TDMT_VND_TMQ_VG_COMMITTEDINFO:
      return tqProcessVgCommittedInfoReq(pVnode->pTq, pMsg);
#endif
    default:
      vError("unknown msg type:%d in fetch queue", pMsg->msgType);
      return TSDB_CODE_APP_ERROR;
  }
}

void vnodeUpdateMetaRsp(SVnode *pVnode, STableMetaRsp *pMetaRsp) {
  if (NULL == pMetaRsp) {
    return;
  }

  tstrncpy(pMetaRsp->dbFName, pVnode->config.dbname, TSDB_DB_FNAME_LEN);
  pMetaRsp->dbId = pVnode->config.dbId;
  pMetaRsp->vgId = TD_VID(pVnode);
  pMetaRsp->precision = pVnode->config.tsdbCfg.precision;
}

extern int32_t vnodeAsyncRetention(SVnode *pVnode, STimeWindow tw, int8_t optrType, int8_t triggerType);

static int32_t vnodeProcessTrimReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  if (!pVnode->restored) {
    vInfo("vgId:%d, ignore trim req during restoring. ver:%" PRId64, TD_VID(pVnode), ver);
    return 0;
  }

  int32_t     code = 0;
  SVTrimDbReq trimReq = {0};

  // decode
  if (tDeserializeSVTrimDbReq(pReq, len, &trimReq) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  vInfo("vgId:%d, process trim vnode request, time:%" PRIi64 ",%" PRIi64 ", optr:%d, trigger:%d", pVnode->config.vgId,
        trimReq.tw.skey, trimReq.tw.ekey, (int32_t)trimReq.optrType, (int32_t)trimReq.triggerType);

  code = vnodeAsyncRetention(pVnode, trimReq.tw, (int8_t)trimReq.optrType, (int8_t)trimReq.triggerType);

_exit:
  return code;
}

extern int32_t vnodeAsyncSsMigrateFileSet(SVnode *pVnode, SSsMigrateFileSetReq *pReq);

extern int32_t vnodeAsyncS3Migrate(SVnode *pVnode, int64_t now);

static int32_t vnodeProcessSsMigrateFileSetReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t code = 0;

  SSsMigrateFileSetReq req = {0};
  SSsMigrateFileSetRsp rsp = {0};
  pRsp->msgType = TDMT_VND_SSMIGRATE_FILESET_RSP;
  pRsp->code = 0;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  if (tDeserializeSSsMigrateFileSetReq(pReq, len, &req) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  vInfo("vgId:%d, ssmigrate:%d, fid:%d, process ssmigrate fileset request, time:%" PRId64, pVnode->config.vgId,
        req.ssMigrateId, req.fid, req.startTimeSec);
  rsp.ssMigrateId = req.ssMigrateId;
  rsp.vgId = TD_VID(pVnode);
  rsp.nodeId = req.nodeId;
  rsp.fid = req.fid;

  code = vnodeAsyncSsMigrateFileSet(pVnode, &req);
  if (code != TSDB_CODE_SUCCESS) {
    vError("vgId:%d, failed to async ssmigrate since %s", TD_VID(pVnode), tstrerror(code));
    pRsp->code = code;
    goto _exit;
  }

  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->contLen = tSerializeSSsMigrateFileSetRsp(NULL, 0, &rsp);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  if (pRsp->pCont == NULL) {
    vError("vgId:%d, failed to allocate memory for ssmigrate fileset response", TD_VID(pVnode));
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  TAOS_UNUSED(tSerializeSSsMigrateFileSetRsp(pRsp->pCont, pRsp->contLen, &rsp));

_exit:
  pRsp->code = code;
  return code;
}

extern int32_t vnodeFollowerSsMigrate(SVnode *pVnode, SSsMigrateProgress *pReq);

static int32_t vnodeProcessFollowerSsMigrateReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t            code = 0;
  SSsMigrateProgress req = {0};

  // decode
  if (tDeserializeSSsMigrateProgress(pReq, len, &req) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  code = vnodeFollowerSsMigrate(pVnode, &req);

_exit:
  pRsp->code = code;
  return code;
}

extern int32_t vnodeKillSsMigrate(SVnode *pVnode, SVnodeKillSsMigrateReq *pReq);

static int32_t vnodeProcessKillSsMigrateReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t          code = 0;
  SVnodeKillSsMigrateReq req = {0};

  // decode
  if (tDeserializeSVnodeKillSsMigrateReq(pReq, len, &req) != 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  code = vnodeKillSsMigrate(pVnode, &req);

_exit:
  pRsp->code = code;
  return code;
}

static int32_t vnodeProcessDropTtlTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int               ret = 0;
  SVDropTtlTableReq ttlReq = {0};
  if (tDeserializeSVDropTtlTableReq(pReq, len, &ttlReq) != 0) {
    ret = TSDB_CODE_INVALID_MSG;
    goto end;
  }

  if (ttlReq.nUids != taosArrayGetSize(ttlReq.pTbUids)) {
    ret = TSDB_CODE_INVALID_MSG;
    goto end;
  }

  if (ttlReq.nUids != 0) {
    vInfo("vgId:%d, process drop ttl table request, time:%d, ntbUids:%d", pVnode->config.vgId, ttlReq.timestampSec,
          ttlReq.nUids);
  }

  if (ttlReq.nUids > 0) {
    int32_t code = metaDropMultipleTables(pVnode->pMeta, ver, ttlReq.pTbUids);
    if (code) return code;

    code = tqDeleteTbUidList(pVnode->pTq, ttlReq.pTbUids);
    if (code) {
      vError("vgId:%d, failed to delete tbUid list since %s", TD_VID(pVnode), tstrerror(code));
    }
  }

end:
  taosArrayDestroy(ttlReq.pTbUids);
  return ret;
}

static int32_t vnodeProcessFetchTtlExpiredTbs(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t                 code = -1;
  SMetaReader             mr = {0};
  SVDropTtlTableReq       ttlReq = {0};
  SVFetchTtlExpiredTbsRsp rsp = {0};
  SEncoder                encoder = {0};
  SArray                 *pNames = NULL;
  pRsp->msgType = TDMT_VND_FETCH_TTL_EXPIRED_TBS_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  if (tDeserializeSVDropTtlTableReq(pReq, len, &ttlReq) != 0) {
    terrno = TSDB_CODE_INVALID_MSG;
    goto _end;
  }

  if (!(ttlReq.nUids == taosArrayGetSize(ttlReq.pTbUids))) {
    terrno = TSDB_CODE_INVALID_MSG;
    goto _end;
  }

  tb_uid_t    suid;
  char        ctbName[TSDB_TABLE_NAME_LEN];
  SVDropTbReq expiredTb = {.igNotExists = true};
  metaReaderDoInit(&mr, pVnode->pMeta, 0, 0);
  rsp.vgId = TD_VID(pVnode);
  rsp.pExpiredTbs = taosArrayInit(ttlReq.nUids, sizeof(SVDropTbReq));
  if (!rsp.pExpiredTbs) goto _end;

  pNames = taosArrayInit(ttlReq.nUids, TSDB_TABLE_NAME_LEN);
  if (!pNames) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    goto _end;
  }
  char buf[TSDB_TABLE_NAME_LEN];
  for (int32_t i = 0; i < ttlReq.nUids; ++i) {
    tb_uid_t *uid = taosArrayGet(ttlReq.pTbUids, i);
    expiredTb.suid = *uid;
    terrno = metaReaderGetTableEntryByUid(&mr, *uid);
    if (terrno < 0) goto _end;
    tstrncpy(buf, mr.me.name, TSDB_TABLE_NAME_LEN);
    void *p = taosArrayPush(pNames, buf);
    if (p == NULL) {
      goto _end;
    }

    expiredTb.name = p;
    if (mr.me.type == TSDB_CHILD_TABLE) {
      expiredTb.suid = mr.me.ctbEntry.suid;
    }

    if (taosArrayPush(rsp.pExpiredTbs, &expiredTb) == NULL) {
      goto _end;
    }
  }

  int32_t ret = 0;
  tEncodeSize(tEncodeVFetchTtlExpiredTbsRsp, &rsp, pRsp->contLen, ret);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  if (pRsp->pCont == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    code = -1;
    goto _end;
  }
  tEncoderInit(&encoder, pRsp->pCont, pRsp->contLen);
  terrno = tEncodeVFetchTtlExpiredTbsRsp(&encoder, &rsp);
  tEncoderClear(&encoder);

  if (terrno == 0) code = 0;
_end:
  metaReaderClear(&mr);
  tFreeFetchTtlExpiredTbsRsp(&rsp);
  taosArrayDestroy(ttlReq.pTbUids);
  if (pNames) taosArrayDestroy(pNames);
  pRsp->code = terrno;
  return code;
}

static int32_t vnodeProcessCreateStbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t        code = 0;
  SVCreateStbReq req = {0};
  SDecoder       coder;

  pRsp->msgType = TDMT_VND_CREATE_STB_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  // decode and process req
  tDecoderInit(&coder, pReq, len);

  code = tDecodeSVCreateStbReq(&coder, &req);
  if (code) {
    pRsp->code = code;
    goto _err;
  }

  // batch-meta-txn: lock/conflict check BEFORE meta operation
  if (req.txnId != 0) {
    int32_t ensureCode = req.preserveTxnAcrossTerms ? vnodeTxnEnsureNotifyEntry(pVnode, req.txnId, ver)
                                                   : vnodeTxnEnsureEntry(pVnode, req.txnId, ver);
    if (ensureCode != 0) {
      pRsp->code = ensureCode;
      goto _err;
    }

    // pre-track table for ROLLBACK cleanup
    int32_t trackCode = vnodeTxnTrackTable(pVnode, req.txnId, req.suid);
    if (trackCode != 0) {
      vError("vgId:%d, stb:%s uid:%" PRId64 " vnodeTxnTrackTable failed, code:0x%x", TD_VID(pVnode), req.name, req.suid,
             trackCode);
      pRsp->code = trackCode;
      goto _err;
    }

    // Acquire table-level lock to detect cross-txn conflicts
    {
      char stbNameFull[TSDB_TABLE_FNAME_LEN];
      (void)snprintf(stbNameFull, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, req.name);
      int32_t lockCode = vnodeTxnLockTable(pVnode, stbNameFull, req.txnId);
      if (lockCode != TSDB_CODE_SUCCESS) {
        pRsp->code = lockCode;
        goto _err;
      }
    }
  } else {
    // Non-txn path: check if STB name conflicts with active txn shadow
    int32_t conflictCode = vnodeTxnCheckConflict(pVnode, req.name, TXN_CONFLICT_OP_CREATE);
    if (conflictCode != TSDB_CODE_SUCCESS) {
      pRsp->code = conflictCode;
      goto _err;
    }
  }

  code = metaCreateSuperTable(pVnode->pMeta, ver, &req);
  if (code) {
    pRsp->code = code;
    goto _err;
  }

  // batch-meta-txn: STB is already tracked
  if (req.txnId != 0) {
    vInfo("vgId:%d, stb:%s uid:%" PRId64 " created and tracked in txn %" PRIu64, TD_VID(pVnode), req.name, req.suid,
          req.txnId);
  }

  tDecoderClear(&coder);
  return 0;

_err:
  tDecoderClear(&coder);
  return code;
}

static int32_t vnodeProcessStreamNotifyObjectCreate(SVnode *pVnode, int64_t ver, SStreamNotifyObjectReq *pReq,
                                                    SStreamNotifyObjectRsp *pRsp) {
  int32_t decision = metaCheckStreamNotifyCreateReq(pVnode->pMeta, pReq);
  if (decision == META_NOTIFY_CREATE_PREPARED_REPLAY) {
    int32_t code = vnodeTxnEnsureNotifyEntry(pVnode, pReq->txnId, ver);
    if (code == TSDB_CODE_SUCCESS) code = vnodeTxnTrackTable(pVnode, pReq->txnId, pReq->ctbUid);
    if (code == TSDB_CODE_SUCCESS) {
      char fullName[TSDB_TABLE_FNAME_LEN];
      (void)snprintf(fullName, sizeof(fullName), "%s.%s", pVnode->config.dbname, pReq->ctbName);
      code = vnodeTxnLockTable(pVnode, fullName, pReq->txnId);
    }
    if (code == TSDB_CODE_SUCCESS) {
      code = metaTxnIdxUpsert(pVnode->pMeta, pReq->ctbUid, pReq->txnId, META_TXN_PRE_CREATE, -1);
    }
    if (code == TSDB_CODE_SUCCESS) code = vnodeTxnTrackCreate(pVnode, pReq->txnId, pReq->ctbUid);
    pRsp->action = code == TSDB_CODE_SUCCESS ? STREAM_NOTIFY_ACT_REPLAYED : STREAM_NOTIFY_ACT_NONE;
    pRsp->code = code;
    vDebug("vgId:%d, repair notification prepare replay, txn:%" PRId64 " uid:%" PRId64 ", code:%s",
           TD_VID(pVnode), pReq->txnId, pReq->ctbUid, tstrerror(code));
    return code == TSDB_CODE_SUCCESS ? 0 : -1;
  }
  if (decision != META_NOTIFY_CREATE_PROCEED) {
    if (decision == META_NOTIFY_CREATE_REPLAY) {
      pRsp->action = STREAM_NOTIFY_ACT_REPLAYED;
      pRsp->code = TSDB_CODE_SUCCESS;
    } else if (decision == META_NOTIFY_CREATE_CONFLICT) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = TSDB_CODE_TXN_RESOURCE_BUSY;
    } else if (decision == META_NOTIFY_CREATE_REJECT) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = TSDB_CODE_TDB_TABLE_ALREADY_EXIST;
    } else {
      // internal error surfaced by metaGetNameIdxUid
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = decision;
    }
    return pRsp->code == TSDB_CODE_SUCCESS ? 0 : -1;
  }

  SVCreateTbReq createReq = {0};
  createReq.name = pReq->ctbName;
  createReq.uid = pReq->ctbUid;
  createReq.btime = pReq->btime;
  createReq.type = pReq->type;
  createReq.ctb.stbName = pReq->stbName;
  createReq.ctb.suid = pReq->stbUid;
  createReq.ctb.tagNum = pReq->tagNum;
  createReq.ctb.pTag = pReq->pTag;
  createReq.txnId = pReq->txnId;

  int32_t        code = TSDB_CODE_SUCCESS;
  STableMetaRsp *pMetaRsp = NULL;

  if (pReq->txnId != 0) {
    code = vnodeTxnEnsureNotifyEntry(pVnode, pReq->txnId, ver);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
    code = vnodeTxnTrackTable(pVnode, pReq->txnId, pReq->ctbUid);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
    char fullName[TSDB_TABLE_FNAME_LEN];
    (void)snprintf(fullName, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, pReq->ctbName);
    code = vnodeTxnLockTable(pVnode, fullName, pReq->txnId);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
  } else {
    code = vnodeTxnCheckConflict(pVnode, pReq->ctbName, TXN_CONFLICT_OP_CREATE);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
  }

  code = metaCreateTable2(pVnode->pMeta, ver, &createReq, &pMetaRsp);
  if (code != TSDB_CODE_SUCCESS) {
    if (pMetaRsp != NULL) {
      tFreeSTableMetaRsp(pMetaRsp);
      taosMemoryFree(pMetaRsp);
      pMetaRsp = NULL;
    }
    pRsp->action = STREAM_NOTIFY_ACT_NONE;
    pRsp->code = terrno != 0 ? terrno : code;
    return -1;
  }

  if (pMetaRsp != NULL) {
    vnodeUpdateMetaRsp(pVnode, pMetaRsp);
    tFreeSTableMetaRsp(pMetaRsp);
    taosMemoryFree(pMetaRsp);
    pMetaRsp = NULL;
  }

  if (pReq->txnId != 0) {
    code = metaTxnIdxUpsert(pVnode->pMeta, pReq->ctbUid, pReq->txnId, META_TXN_PRE_CREATE, -1);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
    code = vnodeTxnTrackCreate(pVnode, pReq->txnId, pReq->ctbUid);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
  }

  SArray *tbUids = taosArrayInit(1, sizeof(int64_t));
  if (tbUids == NULL) {
    pRsp->action = STREAM_NOTIFY_ACT_NONE;
    pRsp->code = TSDB_CODE_OUT_OF_MEMORY;
    return -1;
  }
  if (taosArrayPush(tbUids, &pReq->ctbUid) == NULL) {
    taosArrayDestroy(tbUids);
    pRsp->action = STREAM_NOTIFY_ACT_NONE;
    pRsp->code = TSDB_CODE_OUT_OF_MEMORY;
    return -1;
  }
  tqAddTbUidListForQuerySub(pVnode->pTq, tbUids);
  taosArrayDestroy(tbUids);

  pRsp->action = STREAM_NOTIFY_ACT_CREATED;
  pRsp->code = TSDB_CODE_SUCCESS;
  return 0;
}

static int32_t vnodeProcessStreamNotifyObjectDrop(SVnode *pVnode, int64_t ver, SStreamNotifyObjectReq *pReq,
                                                  SStreamNotifyObjectRsp *pRsp) {
  int32_t decision = metaCheckStreamNotifyDropReq(pVnode->pMeta, pReq);
  if (decision == META_NOTIFY_DROP_SKIP_MISSING || decision == META_NOTIFY_DROP_SKIP_REPLACED) {
    pRsp->action = STREAM_NOTIFY_ACT_SKIPPED;
    pRsp->code = TSDB_CODE_SUCCESS;
    return 0;
  }
  if (decision != META_NOTIFY_DROP_DELETE) {
    // internal error from metaGetNameIdxUid: surface, never map to "skipped"
    pRsp->action = STREAM_NOTIFY_ACT_NONE;
    pRsp->code = decision;
    return -1;
  }

  SVDropTbReq dropReq = {0};
  dropReq.name = pReq->ctbName;
  dropReq.uid = pReq->ctbUid;
  dropReq.txnId = pReq->txnId;
  dropReq.suid = pReq->stbUid;
  dropReq.requireUidMatch = 1;

  int32_t code = TSDB_CODE_SUCCESS;

  if (pReq->txnId != 0) {
    code = vnodeTxnEnsureNotifyEntry(pVnode, pReq->txnId, ver);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
    code = vnodeTxnTrackTable(pVnode, pReq->txnId, pReq->ctbUid);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
    char fullName[TSDB_TABLE_FNAME_LEN];
    (void)snprintf(fullName, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, pReq->ctbName);
    code = vnodeTxnLockTable(pVnode, fullName, pReq->txnId);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
  } else {
    code = vnodeTxnCheckConflict(pVnode, pReq->ctbName, TXN_CONFLICT_OP_DROP);
    if (code != TSDB_CODE_SUCCESS) {
      vDebug("vgId:%d, notification table:%s uid:%" PRId64 " drop conflicts with a transaction since %s",
             TD_VID(pVnode), pReq->ctbName, pReq->ctbUid, tstrerror(code));
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
  }

  code = metaDropTable2(pVnode->pMeta, ver, &dropReq);
  if (code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
    pRsp->action = STREAM_NOTIFY_ACT_SKIPPED;
    pRsp->code = TSDB_CODE_SUCCESS;
    return 0;
  }
  if (code != TSDB_CODE_SUCCESS) {
    pRsp->action = STREAM_NOTIFY_ACT_NONE;
    pRsp->code = terrno != 0 ? terrno : code;
    return -1;
  }

  if (pReq->txnId != 0) {
    code = vnodeTxnTrackDrop(pVnode, pReq->txnId, pReq->ctbUid);
    if (code != TSDB_CODE_SUCCESS) {
      pRsp->action = STREAM_NOTIFY_ACT_NONE;
      pRsp->code = code;
      return -1;
    }
  }

  pRsp->action = STREAM_NOTIFY_ACT_DROPPED;
  pRsp->code = TSDB_CODE_SUCCESS;
  return 0;
}

int32_t vnodeProcessStreamNotifyObjectReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                          SRpcMsg *pOriginRpc) {
  SDecoder                decoder = {0};
  SEncoder                encoder = {0};
  SStreamNotifyObjectReq  req = {0};
  SStreamNotifyObjectRsp  rsp = {0};
  int32_t                 rcode = 0;
  int32_t                 ret = 0;

  pRsp->msgType = TDMT_VND_STREAM_NOTIFY_OBJECT_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  tDecoderInit(&decoder, pReq, len);
  if (tDecodeSStreamNotifyObjectReq(&decoder, &req) < 0) {
    rcode = -1;
    terrno = TSDB_CODE_INVALID_MSG;
    rsp.action = STREAM_NOTIFY_ACT_NONE;
    rsp.code = terrno;
    goto _encode;
  }

  if (req.op == STREAM_NOTIFY_OP_CREATE) {
    rcode = vnodeProcessStreamNotifyObjectCreate(pVnode, ver, &req, &rsp);
  } else if (req.op == STREAM_NOTIFY_OP_DROP) {
    rcode = vnodeProcessStreamNotifyObjectDrop(pVnode, ver, &req, &rsp);
  } else {
    rcode = -1;
    rsp.action = STREAM_NOTIFY_ACT_NONE;
    rsp.code = TSDB_CODE_INVALID_MSG;
  }

_encode:
  tEncodeSize(tEncodeSStreamNotifyObjectRsp, &rsp, pRsp->contLen, ret);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  if (pRsp->pCont == NULL) {
    rcode = -1;
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    pRsp->code = terrno;
    pRsp->contLen = 0;
    pRsp->pCont = NULL;
    goto _exit;
  }
  tEncoderInit(&encoder, pRsp->pCont, pRsp->contLen);
  if (tEncodeSStreamNotifyObjectRsp(&encoder, &rsp) != 0) {
    vError("vgId:%d, failed to encode stream notify object response", TD_VID(pVnode));
  }
  if (rcode != 0) {
    pRsp->code = rsp.code;
    vError("vgId:%d, stream notify object op:%d failed, code:%s", TD_VID(pVnode), (int32_t)req.op,
           tstrerror(rsp.code));
  }

_exit:
  tdDestroySStreamNotifyObjectReq(&req);
  tDecoderClear(&decoder);
  tEncoderClear(&encoder);
  TAOS_RETURN(pRsp->code);
}

static int32_t vnodeProcessCreateTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                       SRpcMsg *pOriginRpc) {
  SDecoder           decoder = {0};
  SEncoder           encoder = {0};
  int32_t            rcode = 0;
  SVCreateTbBatchReq req = {0};
  SVCreateTbReq     *pCreateReq;
  SVCreateTbBatchRsp rsp = {0};
  SVCreateTbRsp      cRsp = {0};
  char               tbName[TSDB_TABLE_FNAME_LEN];
  SArray            *tbUids = NULL;
  SArray            *tbNames = NULL;
  int64_t            tss = taosGetTimestampMs();

  pRsp->msgType = TDMT_VND_CREATE_TABLE_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  // decode
  tDecoderInit(&decoder, pReq, len);
  if (tDecodeSVCreateTbBatchReq(&decoder, &req) < 0) {
    rcode = -1;
    terrno = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  rsp.pArray = taosArrayInit(req.nReqs, sizeof(cRsp));
  tbUids = taosArrayInit(req.nReqs, sizeof(int64_t));
  tbNames = taosArrayInit(req.nReqs, sizeof(char *));
  if (rsp.pArray == NULL || tbUids == NULL || tbNames == NULL) {
    rcode = -1;
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  // loop to create table
  for (int32_t iReq = 0; iReq < req.nReqs; iReq++) {
    pCreateReq = req.pReqs + iReq;
    memset(&cRsp, 0, sizeof(cRsp));

    if (tsEnableAudit && tsEnableAuditCreateTable && tsAuditLevel >= AUDIT_LEVEL_CHILDTABLE) {
      char *str = taosMemoryCalloc(1, TSDB_TABLE_FNAME_LEN);
      if (str == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        rcode = -1;
        goto _exit;
      }
      tstrncpy(str, pCreateReq->name, TSDB_TABLE_FNAME_LEN);
      if (taosArrayPush(tbNames, &str) == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        rcode = -1;
        goto _exit;
      }
    }

    // validate hash
    (void)snprintf(tbName, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, pCreateReq->name);
    if (vnodeValidateTableHash(pVnode, tbName) < 0) {
      cRsp.code = TSDB_CODE_VND_HASH_MISMATCH;
      if (taosArrayPush(rsp.pArray, &cRsp) == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        rcode = -1;
        goto _exit;
      }
      vError("vgId:%d create-table:%s failed due to hash value mismatch", TD_VID(pVnode), tbName);
      continue;
    }

    // Batch meta txn: write to B+ tree with PRE_CREATE status (shadow-in-B+tree model).
    // The entry is physically created but invisible to non-txn queries (filtered by txnStatus).
    // COMMIT clears txnId/txnStatus  ->  visible. ROLLBACK deletes entry.
    if (pCreateReq->txnId != 0) {
      // Register txn entry in VNode (for tracking, table locking, etc.)
      int32_t ensureCode = (pCreateReq->flags & TD_CREATE_PRESERVE_TXN_TERM)
                               ? vnodeTxnEnsureNotifyEntry(pVnode, pCreateReq->txnId, ver)
                               : vnodeTxnEnsureEntry(pVnode, pCreateReq->txnId, ver);
      if (ensureCode != 0) {
        cRsp.code = ensureCode;
        if (taosArrayPush(rsp.pArray, &cRsp) == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          rcode = -1;
          goto _exit;
        }
        continue;
      }

      int32_t trackCode = vnodeTxnTrackTable(pVnode, pCreateReq->txnId, pCreateReq->uid);
      if (trackCode != 0) {
        cRsp.code = trackCode;
        if (taosArrayPush(rsp.pArray, &cRsp) == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          rcode = -1;
          goto _exit;
        }
        continue;
      }

      // Acquire table-level lock to detect cross-txn conflicts
      int32_t lockCode = vnodeTxnLockTable(pVnode, tbName, pCreateReq->txnId);
      if (lockCode != TSDB_CODE_SUCCESS) {
        cRsp.code = lockCode;
        if (taosArrayPush(rsp.pArray, &cRsp) == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          rcode = -1;
          goto _exit;
        }
        continue;
      }

      // Write to meta with PRE_CREATE status (txnId is carried in pCreateReq)
      if (metaCreateTable2(pVnode->pMeta, ver, pCreateReq, &cRsp.pMeta) < 0) {
        cRsp.code = terrno;
        vWarn("vgId:%d, txn create table %s failed, txnId:%" PRId64 ", code:0x%x", TD_VID(pVnode), tbName,
              pCreateReq->txnId, terrno);
      } else {
        cRsp.code = TSDB_CODE_SUCCESS;
        // Use txnStatus from message if set (snapshot replication may carry PRE_DROP/PRE_ALTER),
        // otherwise default to PRE_CREATE for normal WAL/DDL path.
        int8_t effectiveTxnStatus = pCreateReq->txnStatus > 0 ? pCreateReq->txnStatus : META_TXN_PRE_CREATE;
        // NOTE: txnOrigVer is intentionally set to -1 here. For snapshot-replicated PRE_ALTER
        // entries, the old-version pTbDb entry is NOT available on the target (TMQ snapshot only
        // sends the latest version). Passing -1 ensures ROLLBACK hits the safe fallback path
        // (clears txnStatus, keeps current schema) rather than attempting metaRollbackAlterTable
        // which would corrupt pUidIdx by pointing to a non-existent old version.
        // Phase 2 fix: extend SVCreateTbReq with txnOrigVer + send old-version entry via snapshot.
        int32_t idxCode = metaTxnIdxUpsert(pVnode->pMeta, pCreateReq->uid, pCreateReq->txnId, effectiveTxnStatus, -1);
        if (idxCode != 0) {
          vError("vgId:%d, txn create table %s: metaTxnIdxUpsert failed, code:0x%x", TD_VID(pVnode), tbName, idxCode);
          cRsp.code = idxCode;
        }
        // For snapshot PRE_DROP/PRE_ALTER: mark the entry after creation
        if (effectiveTxnStatus != META_TXN_PRE_CREATE) {
          int32_t markCode =
              metaMarkTableTxnStatus(pVnode->pMeta, pCreateReq->uid, pCreateReq->txnId, effectiveTxnStatus, -1);
          if (markCode != 0) {
            vError("vgId:%d, txn create table %s: metaMarkTableTxnStatus failed, code:0x%x", TD_VID(pVnode), tbName,
                   markCode);
            cRsp.code = markCode;
          }
        }
        vnodeUpdateMetaRsp(pVnode, cRsp.pMeta);
        // Track created UID for TMQ notification at COMMIT (skip snapshot entries)
        if (effectiveTxnStatus == META_TXN_PRE_CREATE) {
          int32_t trackCode = vnodeTxnTrackCreate(pVnode, pCreateReq->txnId, pCreateReq->uid);
          if (trackCode != 0) {
            vError("vgId:%d, txn create table %s: vnodeTxnTrackCreate failed, code:0x%x", TD_VID(pVnode), tbName,
                   trackCode);
            cRsp.code = trackCode;
          }
        }
      }
      if (taosArrayPush(rsp.pArray, &cRsp) == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        rcode = -1;
        goto _exit;
      }
      continue;
    }

    // do create table (non-transactional path)
    // First check if table name conflicts with any active txn shadow
    {
      int32_t conflictCode = vnodeTxnCheckConflict(pVnode, pCreateReq->name, TXN_CONFLICT_OP_CREATE);
      if (conflictCode != TSDB_CODE_SUCCESS) {
        cRsp.code = conflictCode;
        if (taosArrayPush(rsp.pArray, &cRsp) == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          rcode = -1;
          goto _exit;
        }
        continue;
      }
    }
    if (metaCreateTable2(pVnode->pMeta, ver, pCreateReq, &cRsp.pMeta) < 0) {
      if (pCreateReq->flags & TD_CREATE_IF_NOT_EXISTS && terrno == TSDB_CODE_TDB_TABLE_ALREADY_EXIST) {
        cRsp.code = TSDB_CODE_SUCCESS;
      } else {
        cRsp.code = terrno;
      }
    } else {
      cRsp.code = TSDB_CODE_SUCCESS;
      if (taosArrayPush(tbUids, &pCreateReq->uid) == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        rcode = -1;
        goto _exit;
      }
      vnodeUpdateMetaRsp(pVnode, cRsp.pMeta);
    }

    if (taosArrayPush(rsp.pArray, &cRsp) == NULL) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      rcode = -1;
      goto _exit;
    }
  }

  vTrace("vgId:%d, add %d new created tables into query table list", TD_VID(pVnode), (int32_t)taosArrayGetSize(tbUids));
  if (tqAddTbUidListForQuerySub(pVnode->pTq, tbUids) < 0) {
    vError("vgId:%d, failed to add tbUid list since %s", TD_VID(pVnode), tstrerror(terrno));
  }

  // prepare rsp
  int32_t ret = 0;
  tEncodeSize(tEncodeSVCreateTbBatchRsp, &rsp, pRsp->contLen, ret);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  if (pRsp->pCont == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    rcode = -1;
    goto _exit;
  }
  tEncoderInit(&encoder, pRsp->pCont, pRsp->contLen);
  if (tEncodeSVCreateTbBatchRsp(&encoder, &rsp) != 0) {
    vError("vgId:%d, failed to encode create table batch response", TD_VID(pVnode));
  }
  if (req.nReqs == 1 && (req.pReqs[0].flags & TD_CREATE_SINGLE_TABLE_STATUS) != 0) {
    const SVCreateTbRsp *pTableRsp = taosArrayGet(rsp.pArray, 0);
    pRsp->code = pTableRsp == NULL ? TSDB_CODE_INVALID_MSG : pTableRsp->code;
    vDebug("vgId:%d, stream result table prepare response, code:%s", TD_VID(pVnode), tstrerror(pRsp->code));
  }

  if (tsEnableAudit && tsEnableAuditCreateTable && tsAuditLevel >= AUDIT_LEVEL_CHILDTABLE) {
    int64_t clusterId = pVnode->config.syncCfg.nodeInfo[0].clusterId;

    SName name = {0};
    if (tNameFromString(&name, pVnode->config.dbname, T_NAME_ACCT | T_NAME_DB) < 0) {
      vError("vgId:%d, failed to get name from string", TD_VID(pVnode));
    }

    SStringBuilder sb = {0};
    for (int32_t i = 0; i < tbNames->size; i++) {
      char **key = (char **)taosArrayGet(tbNames, i);
      taosStringBuilderAppendStringLen(&sb, *key, strlen(*key));
      if (i < tbNames->size - 1) {
        taosStringBuilderAppendChar(&sb, ',');
      }
      // taosMemoryFreeClear(*key);
    }

    size_t len = 0;
    char  *keyJoined = taosStringBuilderGetResult(&sb, &len);

    if (strlen(RPC_MSG_USER(pOriginRpc)) > 0) {
      int64_t tse = taosGetTimestampMs();
      double  duration = (double)(tse - tss);
      duration = duration / 1000;
      auditAddRecord(pOriginRpc, clusterId, "createTable", name.dbname, "", keyJoined, len, duration, 0);
    }

    taosStringBuilderDestroy(&sb);
  }

_exit:
  tDeleteSVCreateTbBatchReq(&req);
  taosArrayDestroyEx(rsp.pArray, tFreeSVCreateTbRsp);
  taosArrayDestroy(tbUids);
  tDecoderClear(&decoder);
  tEncoderClear(&encoder);
  taosArrayDestroyP(tbNames, NULL);
  return rcode;
}

static int32_t vnodeProcessAlterStbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t        code = 0;
  SVCreateStbReq req = {0};
  SDecoder       dc = {0};

  pRsp->msgType = TDMT_VND_ALTER_STB_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  tDecoderInit(&dc, pReq, len);

  // decode req
  code = tDecodeSVCreateStbReq(&dc, &req);
  if (code) {
    tDecoderClear(&dc);
    return code;
  }

  // batch-meta-txn: full transactional ALTER STB support
  if (req.txnId != 0) {
    int32_t ensureCode = vnodeTxnEnsureEntry(pVnode, req.txnId, ver);
    if (ensureCode != 0) {
      pRsp->code = ensureCode;
      tDecoderClear(&dc);
      return ensureCode;
    }

    // Acquire table-level lock to detect cross-txn conflicts
    {
      char stbNameFull[TSDB_TABLE_FNAME_LEN];
      (void)snprintf(stbNameFull, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, req.name);
      int32_t lockCode = vnodeTxnLockTable(pVnode, stbNameFull, req.txnId);
      if (lockCode != TSDB_CODE_SUCCESS) {
        pRsp->code = lockCode;
        tDecoderClear(&dc);
        return lockCode;
      }
    }

    // Save old version for rollback tracking.
    // metaRLock around the tdb lookup: the async vacuum thread can hold metaWLock
    // and concurrently mutate pNameIdx/pTbDb, which corrupts unlocked readers.
    {
      SMetaEntry *pOldEntry = NULL;
      metaRLock(pVnode->pMeta);
      int32_t fetchCode = metaFetchEntryByName(pVnode->pMeta, req.name, &pOldEntry);
      metaULock(pVnode->pMeta);
      if (fetchCode == 0 && pOldEntry != NULL) {
        int32_t trackCode = vnodeTxnTrackAlter(pVnode, req.txnId, pOldEntry->uid, pOldEntry->version);
        metaFetchEntryFree(&pOldEntry);
        if (trackCode != 0) {
          vError("vgId:%d, stb:%s ALTER vnodeTxnTrackAlter failed, code:0x%x", TD_VID(pVnode), req.name, trackCode);
          pRsp->code = trackCode;
          tDecoderClear(&dc);
          return trackCode;
        }
      }
    }

    // metaAlterSuperTable handles txn markers internally (PRE_ALTER + txn.idx)
    code = metaAlterSuperTable(pVnode->pMeta, ver, &req);
    if (code) {
      pRsp->code = code;
    } else {
      code = vnodeTxnTrackTable(pVnode, req.txnId, req.suid);
      if (code != 0) {
        vError("vgId:%d, stb:%s uid:%" PRId64 " ALTER vnodeTxnTrackTable failed, code:0x%x", TD_VID(pVnode), req.name,
               req.suid, code);
        pRsp->code = code;
      } else {
        vInfo("vgId:%d, stb:%s uid:%" PRId64 " ALTER tracked in txn %" PRIu64, TD_VID(pVnode), req.name, req.suid,
              req.txnId);
      }
    }
    tDecoderClear(&dc);
    return code;
  }

  // Non-txn path: check for conflict with active txn shadow
  {
    int32_t conflictCode = vnodeTxnCheckConflict(pVnode, req.name, TXN_CONFLICT_OP_ALTER);
    if (conflictCode != TSDB_CODE_SUCCESS) {
      pRsp->code = conflictCode;
      tDecoderClear(&dc);
      return conflictCode;
    }
  }

  code = metaAlterSuperTable(pVnode->pMeta, ver, &req);
  if (code) {
    pRsp->code = code;
    tDecoderClear(&dc);
    return code;
  }

  tDecoderClear(&dc);

  return 0;
}

static int32_t vnodeProcessDropStbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp, SRpcMsg *pOriginRpc) {
  SVDropStbReq req = {0};
  int32_t      rcode = TSDB_CODE_SUCCESS;
  SDecoder     decoder = {0};
  SArray      *tbUidList = NULL;
  STraceId    *trace = &(pOriginRpc->info.traceId);

  pRsp->msgType = TDMT_VND_DROP_STB_RSP;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  // decode request
  tDecoderInit(&decoder, pReq, len);
  if (tDecodeSVDropStbReq(&decoder, &req) < 0) {
    rcode = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  vInfo("vgId:%d, start to process vnode-drop-stb, QID:0x%" PRIx64 ":0x%" PRIx64 ", drop stb:%s txnId:%" PRIu64,
        TD_VID(pVnode), trace ? trace->rootId : 0, trace ? trace->msgId : 0, req.name, req.txnId);

  // batch-meta-txn: transactional DROP STB
  if (req.txnId != 0) {
    int32_t ensureCode = vnodeTxnEnsureEntry(pVnode, req.txnId, ver);
    if (ensureCode != 0) {
      rcode = ensureCode;
      goto _exit;
    }

    int32_t trackCode = vnodeTxnTrackTable(pVnode, req.txnId, req.suid);
    if (trackCode != 0) {
      rcode = trackCode;
      goto _exit;
    }

    // Acquire table-level lock to detect cross-txn conflicts
    {
      char stbNameFull[TSDB_TABLE_FNAME_LEN];
      (void)snprintf(stbNameFull, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, req.name);
      int32_t lockCode = vnodeTxnLockTable(pVnode, stbNameFull, req.txnId);
      if (lockCode != TSDB_CODE_SUCCESS) {
        rcode = lockCode;
        goto _exit;
      }
    }

    // metaDropSuperTable handles txn internally (PRE_DROP + txn.idx, or same-txn undo).
    // Children are NOT individually marked PRE_DROP here. Instead:
    //   - COMMIT: metaHandleEntry2(-TSDB_SUPER_TABLE) cascades all children internally.
    //   - ROLLBACK: children were never touched; restoring STB to NORMAL is sufficient.
    // This avoids enumerating and marking N children at request time, which would
    // OOM or hang the request handler for super tables with millions of children.
    if (metaDropSuperTable(pVnode->pMeta, ver, &req) < 0) {
      rcode = terrno;
    } else {
      vInfo("vgId:%d, stb:%s uid:%" PRId64 " DROP tracked in txn %" PRIu64, TD_VID(pVnode), req.name, req.suid,
            req.txnId);
      int32_t trackCode = vnodeTxnTrackDrop(pVnode, req.txnId, req.suid);
      if (trackCode != 0) {
        vError("vgId:%d, txn drop stb %s: vnodeTxnTrackDrop failed, code:0x%x", TD_VID(pVnode), req.name, trackCode);
        rcode = trackCode;
        goto _exit;
      }

      // Check if any children exist with an O(log N) cursor peek (no full scan).
      // If yes, force the lazy/vacuum COMMIT path so the cascade inside
      // metaHandleEntry2(-TSDB_SUPER_TABLE) runs in the background thread.
      SMCtbCursor *pCtbCur = metaOpenCtbCursor(pVnode, req.suid, 0, 0);
      if (pCtbCur != NULL) {
        if (metaCtbCursorNext(pCtbCur) != 0) {
          trackCode = vnodeTxnMarkBulkDrop(pVnode, req.txnId);
          if (trackCode != 0) {
            vError("vgId:%d, txn drop stb %s: vnodeTxnMarkBulkDrop failed, code:0x%x", TD_VID(pVnode), req.name,
                   trackCode);
            metaCloseCtbCursor(pCtbCur);
            rcode = trackCode;
            goto _exit;
          }
        }
        metaCloseCtbCursor(pCtbCur);
      }
    }
    goto _exit;
  }

  // Non-txn path: check for conflict with active txn shadow
  {
    int32_t conflictCode = vnodeTxnCheckConflict(pVnode, req.name, TXN_CONFLICT_OP_DROP);
    if (conflictCode != TSDB_CODE_SUCCESS) {
      rcode = conflictCode;
      goto _exit;
    }
  }

  // process request (non-txn physical drop)
  tbUidList = taosArrayInit(8, sizeof(int64_t));
  if (tbUidList == NULL) goto _exit;
  if (vnodeGetCtbIdList(pVnode, req.suid, tbUidList) != 0){
    rcode = terrno;
    goto _exit;
  }
  if (metaDropSuperTable(pVnode->pMeta, ver, &req) < 0) {
    rcode = terrno;
    goto _exit;
  }
  if (tqDeleteTbUidList(pVnode->pTq, tbUidList) < 0) {
    rcode = terrno;
    goto _exit;
  }

  // return rsp
_exit:
  vInfo("vgId:%d, finished to process vnode-drop-stb, QID:0x%" PRIx64 ":0x%" PRIx64 ", drop stb:%s", TD_VID(pVnode), trace ? trace->rootId : 0, 
              trace ? trace->msgId : 0, req.name);
  if (tbUidList) taosArrayDestroy(tbUidList);
  pRsp->code = rcode;
  tDecoderClear(&decoder);
  return 0;
}

static SArray* getCidList(const SArray* tags) {
  int32_t       code = 0;
  int32_t       lino = 0;
  SArray* cidList = taosArrayInit(taosArrayGetSize(tags), sizeof(col_id_t));
  QUERY_CHECK_NULL(cidList, code, lino, end, terrno);
  for (int32_t i = 0; i < taosArrayGetSize(tags); i++) {
    SUpdatedTagVal *pTagVal = taosArrayGet(tags, i);
    QUERY_CHECK_NULL(pTagVal, code, lino, end, terrno);
    col_id_t cid = pTagVal->colId;
    QUERY_CHECK_NULL(taosArrayPush(cidList, &cid), code, lino, end, terrno);
  }

end:
  if (code != 0) {
    taosArrayDestroy(cidList);
    return NULL;
  }
  return cidList;
}

int32_t getCidInfo(const SArray* tags, const SArray* tagsArray, SArray** cidList, SArray** cidListArray) {
  int32_t       code = 0;
  int32_t       lino = 0;
  SArray*       cids  = NULL;

  if (tags != NULL){
    *cidList = getCidList(tags);
    QUERY_CHECK_NULL(*cidList, code, lino, end, terrno);
  }

  if (tagsArray != NULL) {
    *cidListArray = taosArrayInit(taosArrayGetSize(tagsArray), sizeof(SArray*));
    QUERY_CHECK_NULL(*cidListArray, code, lino, end, terrno);

    for (int32_t i = 0; i < taosArrayGetSize(tagsArray); i++) {
      SArray   *obj = taosArrayGetP(tagsArray, i);
      cids  = getCidList(obj);
      QUERY_CHECK_NULL(cids, code, lino, end, terrno);
      QUERY_CHECK_NULL(taosArrayPush(*cidListArray, &cids), code, lino, end, terrno);
      cids = NULL;
    }
  }

end:
  taosArrayDestroy(cids);
  return code;
}

// the elements in tbUidList and tagsArray are one-to-one correspondence
void vnodeAlterTagForQuerySub(SVnode *pVnode, const SArray* tbUidList, const SArray* tags, const SArray* tagsArray) {
  int32_t       code = 0;
  int32_t       lino = 0;
  SArray*       cidList = NULL;
  SArray*       cidListArray = NULL;

  code = getCidInfo(tags, tagsArray, &cidList, &cidListArray);
  QUERY_CHECK_CODE(code, lino, end);

  vDebug("vgId:%d, try to add %d tables in query table list, cidList size:%"PRIzu,
         TD_VID(pVnode), (int32_t)taosArrayGetSize(tbUidList), taosArrayGetSize(cidList));
  code = tqUpdateTbUidListForQuerySub(pVnode->pTq, tbUidList, cidList, cidListArray);
  QUERY_CHECK_CODE(code, lino, end);

end:
  if (code != 0) {
    qError("vgId:%d, failed to alter tags for %d tables since %s",
           TD_VID(pVnode), (int32_t)taosArrayGetSize(tbUidList), tstrerror(code));
  }
  taosArrayDestroy(cidList);
  taosArrayDestroyP(cidListArray, (FDelete)taosArrayDestroy);
}

static int32_t vnodeProcessAlterTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  SVAlterTbReq  vAlterTbReq = {0};
  SVAlterTbRsp  vAlterTbRsp = {0};
  SDecoder      dc = {0};
  int32_t       code = 0;
  int32_t       lino = 0;
  int32_t       ret;
  SEncoder      ec = {0};
  STableMetaRsp vMetaRsp = {0};

  pRsp->msgType = TDMT_VND_ALTER_TABLE_RSP;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;
  pRsp->code = TSDB_CODE_SUCCESS;

  tDecoderInit(&dc, pReq, len);

  // decode
  if (tDecodeSVAlterTbReq(&dc, &vAlterTbReq) < 0) {
    vAlterTbRsp.code = TSDB_CODE_INVALID_MSG;
    tDecoderClear(&dc);
    goto _exit;
  }

  code = vnodeCheckTagRegex(vAlterTbReq.pMultiTag, vAlterTbReq.charset);
  for (int32_t i = 0; code == 0 && i < taosArrayGetSize(vAlterTbReq.tables); ++i) {
    SUpdateTableTagVal *table = taosArrayGet(vAlterTbReq.tables, i);
    code = vnodeCheckTagRegex(table->tags, vAlterTbReq.charset);
  }
  if (code != 0) {
    vAlterTbRsp.code = code;
    tDecoderClear(&dc);
    goto _exit;
  }

  // Batch meta txn: write ALTER to B+ tree with PRE_ALTER status (shadow-in-B+tree model).
  // The ALTER creates a new version of the entry. On COMMIT, clear status  ->  visible.
  // On ROLLBACK, restore old version.
  if (vAlterTbReq.txnId != 0) {
    int32_t ensureCode = vnodeTxnEnsureEntry(pVnode, vAlterTbReq.txnId, ver);
    if (ensureCode != 0) {
      vAlterTbRsp.code = ensureCode;
      tDecoderClear(&dc);
      goto _exit;
    }

    // Lock and track affected tables.
    // For MULTI_TABLE_TAG_VAL, vAlterTbReq.tbName is empty  -  the actual child tables
    // are in vAlterTbReq.tables[]. We must lock/track/mark each child individually.
    tb_uid_t alterUid = 0;
    int64_t  alterPrevVer = -1;
    SArray  *pAffectedUids = NULL;
    SArray  *pAffectedVers = NULL;
    SArray  *pAffectedNames = NULL;

    if (vAlterTbReq.action == TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL) {
      int32_t nTables = taosArrayGetSize(vAlterTbReq.tables);
      pAffectedUids = taosArrayInit(nTables, sizeof(tb_uid_t));
      pAffectedVers = taosArrayInit(nTables, sizeof(int64_t));
      if (pAffectedUids == NULL || pAffectedVers == NULL) {
        vAlterTbRsp.code = terrno;
        taosArrayDestroy(pAffectedUids);
        taosArrayDestroy(pAffectedVers);
        tDecoderClear(&dc);
        goto _exit;
      }
      for (int32_t i = 0; i < nTables; i++) {
        SUpdateTableTagVal *pTable = taosArrayGet(vAlterTbReq.tables, i);
        // Lock each child table
        char tbNameFull[TSDB_TABLE_FNAME_LEN];
        (void)snprintf(tbNameFull, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, pTable->tbName);
        int32_t lockCode = vnodeTxnLockTable(pVnode, tbNameFull, vAlterTbReq.txnId);
        if (lockCode != TSDB_CODE_SUCCESS) {
          vAlterTbRsp.code = lockCode;
          taosArrayDestroy(pAffectedUids);
          taosArrayDestroy(pAffectedVers);
          tDecoderClear(&dc);
          goto _exit;
        }
        // Get old entry for rollback tracking
        SMetaEntry *pOldEntry = NULL;
        metaRLock(pVnode->pMeta);
        int32_t fetchCode = metaFetchEntryByName(pVnode->pMeta, pTable->tbName, &pOldEntry);
        metaULock(pVnode->pMeta);
        if (fetchCode == 0 && pOldEntry != NULL) {
          tb_uid_t uid = pOldEntry->uid;
          int64_t  prevVer = pOldEntry->version;
          // Preserve the ORIGINAL pre-txn version across repeated SET TAG on the same table
          // within one txn: if the entry is already PRE_ALTER from this txn, pOldEntry->version
          // is an intermediate in-txn version. Reuse the recorded original txnOrigVer so outside
          // readers and rollback see the pre-txn value, not the previous in-txn alter.
          if (pOldEntry->txnStatus == META_TXN_PRE_ALTER && pOldEntry->txnId == vAlterTbReq.txnId &&
              pOldEntry->txnOrigVer >= 0) {
            prevVer = pOldEntry->txnOrigVer;
          }
          int32_t  trackCode = vnodeTxnTrackAlter(pVnode, vAlterTbReq.txnId, uid, prevVer);
          metaFetchEntryFree(&pOldEntry);
          if (trackCode != 0) {
            vError("vgId:%d, txn alter table %s: vnodeTxnTrackAlter failed, code:0x%x", TD_VID(pVnode), pTable->tbName,
                   trackCode);
            vAlterTbRsp.code = trackCode;
            taosArrayDestroy(pAffectedUids);
            taosArrayDestroy(pAffectedVers);
            tDecoderClear(&dc);
            goto _exit;
          }
          if (taosArrayPush(pAffectedUids, &uid) == NULL || taosArrayPush(pAffectedVers, &prevVer) == NULL) {
            vError("vgId:%d, txn alter table %s: taosArrayPush failed", TD_VID(pVnode), pTable->tbName);
            vAlterTbRsp.code = terrno;
            taosArrayDestroy(pAffectedUids);
            taosArrayDestroy(pAffectedVers);
            tDecoderClear(&dc);
            goto _exit;
          }
        }
      }
    } else if (vAlterTbReq.action == TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL) {
      // Child table tag update via WHERE clause: pre-scan affected children
      pAffectedUids = taosArrayInit(16, sizeof(tb_uid_t));
      pAffectedVers = taosArrayInit(16, sizeof(int64_t));
      pAffectedNames = taosArrayInit(16, TSDB_TABLE_NAME_LEN);
      if (pAffectedUids == NULL || pAffectedVers == NULL || pAffectedNames == NULL) {
        vAlterTbRsp.code = terrno;
        taosArrayDestroy(pAffectedUids);
        taosArrayDestroy(pAffectedVers);
        taosArrayDestroy(pAffectedNames);
        tDecoderClear(&dc);
        goto _exit;
      }
      int32_t scanCode =
          metaPreScanChildTableTagUpdate(pVnode->pMeta, &vAlterTbReq, pAffectedUids, pAffectedVers, pAffectedNames);
      if (scanCode != 0) {
        vError("vgId:%d, txn alter child table tags: metaPreScanChildTableTagUpdate failed, code:0x%x", TD_VID(pVnode),
               scanCode);
        vAlterTbRsp.code = scanCode;
        taosArrayDestroy(pAffectedUids);
        taosArrayDestroy(pAffectedVers);
        taosArrayDestroy(pAffectedNames);
        tDecoderClear(&dc);
        goto _exit;
      }
      // Lock and track each affected child table.
      // The lock must be taken for every matched child, exactly as the MULTI_TABLE_TAG_VAL
      // path above does: without it two txns can both mark the same children PRE_ALTER and
      // overwrite each other's recorded pre-txn version, making the rollback value
      // indeterminate. Any child held by another txn fails the whole statement; locks
      // already taken here stay with this txn and are released when it ends.
      int32_t nAffected = taosArrayGetSize(pAffectedUids);
      // Report the real reach back to the client so it can charge txnDdlCount per object;
      // the client charges 1 for this statement until it sees this value.
      //
      // Contract: numTouched is only meaningful when vAlterTbRsp.code == TSDB_CODE_SUCCESS.
      // It is assigned here, before the lock/track loop and before metaAlterTable, so a failure
      // raised in that loop leaves it holding the pre-scan count even though nothing was
      // applied. The sole consumer (schRemote.c, TDMT_VND_ALTER_TABLE_RSP) checks rsp.code
      // before accumulating, so the stale value is never read today. Do not "fix" this by
      // zeroing on failure: a failure in the mark/upsert loop further down happens AFTER
      // metaAlterTable succeeded, where nAffected is the accurate figure.
      vAlterTbRsp.numTouched = nAffected;
      for (int32_t i = 0; i < nAffected; i++) {
        tb_uid_t    uid = *(tb_uid_t *)TARRAY_GET_ELEM(pAffectedUids, i);
        int64_t     prevVer = *(int64_t *)taosArrayGet(pAffectedVers, i);
        const char *childName = (const char *)taosArrayGet(pAffectedNames, i);

        char childNameFull[TSDB_TABLE_FNAME_LEN];
        int32_t nameLen = snprintf(childNameFull, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, childName);
        if (nameLen < 0 || nameLen >= TSDB_TABLE_FNAME_LEN) {
          // Truncation would silently lock a wrong (prefix-colliding) name; fail the
          // statement instead of proceeding with a corrupted lock key.
          vError("vgId:%d, txn alter child table name too long: %s (db:%s)", TD_VID(pVnode), childName,
                 pVnode->config.dbname);
          vAlterTbRsp.code = TSDB_CODE_INVALID_MSG;
          taosArrayDestroy(pAffectedUids);
          taosArrayDestroy(pAffectedVers);
          taosArrayDestroy(pAffectedNames);
          tDecoderClear(&dc);
          goto _exit;
        }
        int32_t lockCode = vnodeTxnLockTable(pVnode, childNameFull, vAlterTbReq.txnId);
        if (lockCode != TSDB_CODE_SUCCESS) {
          vError("vgId:%d, txn alter child table %s: vnodeTxnLockTable failed, code:0x%x", TD_VID(pVnode), childName,
                 lockCode);
          vAlterTbRsp.code = lockCode;
          taosArrayDestroy(pAffectedUids);
          taosArrayDestroy(pAffectedVers);
          taosArrayDestroy(pAffectedNames);
          tDecoderClear(&dc);
          goto _exit;
        }

        int32_t trackCode = vnodeTxnTrackAlter(pVnode, vAlterTbReq.txnId, uid, prevVer);
        if (trackCode != 0) {
          vError("vgId:%d, txn alter child table uid:%" PRId64 ": vnodeTxnTrackAlter failed, code:0x%x", TD_VID(pVnode),
                 uid, trackCode);
          vAlterTbRsp.code = trackCode;
          taosArrayDestroy(pAffectedUids);
          taosArrayDestroy(pAffectedVers);
          taosArrayDestroy(pAffectedNames);
          tDecoderClear(&dc);
          goto _exit;
        }
      }
    } else {
      // Single-table action (ADD/DROP COLUMN, UPDATE_TAG_VAL on single table, etc.)
      char alterTbNameFull[TSDB_TABLE_FNAME_LEN];
      (void)snprintf(alterTbNameFull, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, vAlterTbReq.tbName);
      int32_t lockCode = vnodeTxnLockTable(pVnode, alterTbNameFull, vAlterTbReq.txnId);
      if (lockCode != TSDB_CODE_SUCCESS) {
        vAlterTbRsp.code = lockCode;
        tDecoderClear(&dc);
        goto _exit;
      }
      SMetaEntry *pOldEntry = NULL;
      metaRLock(pVnode->pMeta);
      int32_t fetchCode = metaFetchEntryByName(pVnode->pMeta, vAlterTbReq.tbName, &pOldEntry);
      metaULock(pVnode->pMeta);
      if (fetchCode == 0 && pOldEntry != NULL) {
        alterUid = pOldEntry->uid;
        alterPrevVer = pOldEntry->version;
        // Preserve the ORIGINAL pre-txn version across repeated ALTERs of the same table within
        // one txn: if the entry is already PRE_ALTER from this txn, pOldEntry->version is an
        // intermediate in-txn version. Reuse the recorded original txnOrigVer so outside readers
        // and rollback see the pre-txn value, not the previous in-txn alter.
        if (pOldEntry->txnStatus == META_TXN_PRE_ALTER && pOldEntry->txnId == vAlterTbReq.txnId &&
            pOldEntry->txnOrigVer >= 0) {
          alterPrevVer = pOldEntry->txnOrigVer;
        }
        int32_t trackCode = vnodeTxnTrackAlter(pVnode, vAlterTbReq.txnId, alterUid, alterPrevVer);
        metaFetchEntryFree(&pOldEntry);
        if (trackCode != 0) {
          vError("vgId:%d, txn alter table %s: vnodeTxnTrackAlter failed, code:0x%x", TD_VID(pVnode),
                 vAlterTbReq.tbName, trackCode);
          vAlterTbRsp.code = trackCode;
          tDecoderClear(&dc);
          goto _exit;
        }
      }
    }

    // Execute ALTER normally (writes new version to B+ tree)
    if (metaAlterTable(pVnode->pMeta, ver, &vAlterTbReq, &vMetaRsp) < 0) {
      vAlterTbRsp.code = terrno;
    } else {
      // Mark affected entries with PRE_ALTER, persist prevVersion for rollback
      if (pAffectedUids != NULL) {
        // Multi-table tag update: mark each child table
        int32_t nAffected = taosArrayGetSize(pAffectedUids);
        for (int32_t i = 0; i < nAffected; i++) {
          tb_uid_t uid = *(tb_uid_t *)taosArrayGet(pAffectedUids, i);
          int64_t  prevVer = *(int64_t *)taosArrayGet(pAffectedVers, i);
          int32_t markCode = metaMarkTableTxnStatus(pVnode->pMeta, uid, vAlterTbReq.txnId, META_TXN_PRE_ALTER, prevVer);
          if (markCode != 0) {
            vError("vgId:%d, txn alter table uid:%" PRId64 ": metaMarkTableTxnStatus failed, code:0x%x", TD_VID(pVnode),
                   uid, markCode);
            vAlterTbRsp.code = markCode;
          }
          int32_t idxCode = metaTxnIdxUpsert(pVnode->pMeta, uid, vAlterTbReq.txnId, META_TXN_PRE_ALTER, prevVer);
          if (idxCode != 0) {
            vError("vgId:%d, txn alter table uid:%" PRId64 ": metaTxnIdxUpsert failed, code:0x%x", TD_VID(pVnode), uid,
                   idxCode);
            vAlterTbRsp.code = idxCode;
          }
        }
      } else if (alterUid != 0) {
        // Single-table case
        int32_t markCode =
            metaMarkTableTxnStatus(pVnode->pMeta, alterUid, vAlterTbReq.txnId, META_TXN_PRE_ALTER, alterPrevVer);
        if (markCode != 0) {
          vError("vgId:%d, txn alter table %s: metaMarkTableTxnStatus failed, code:0x%x", TD_VID(pVnode),
                 vAlterTbReq.tbName, markCode);
          vAlterTbRsp.code = markCode;
        }
        int32_t idxCode =
            metaTxnIdxUpsert(pVnode->pMeta, alterUid, vAlterTbReq.txnId, META_TXN_PRE_ALTER, alterPrevVer);
        if (idxCode != 0) {
          vError("vgId:%d, txn alter table %s: metaTxnIdxUpsert failed, code:0x%x", TD_VID(pVnode), vAlterTbReq.tbName,
                 idxCode);
          vAlterTbRsp.code = idxCode;
        }
      }
    }
    taosArrayDestroy(pAffectedUids);
    taosArrayDestroy(pAffectedVers);
    taosArrayDestroy(pAffectedNames);
    // Return new schema to client for same-txn visibility (pTxnTableMeta update)
    if (NULL != vMetaRsp.pSchemas) {
      vnodeUpdateMetaRsp(pVnode, &vMetaRsp);
      vAlterTbRsp.pMeta = &vMetaRsp;
    }
    tDecoderClear(&dc);
    goto _exit;
  }

  // process (non-transactional path)
  // Check for conflict with active txn shadow
  {
    int32_t conflictCode = TSDB_CODE_SUCCESS;
    if (vAlterTbReq.action == TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL) {
      // tbName is empty for MULTI_TABLE_TAG_VAL; check each child table individually
      int32_t nTables = taosArrayGetSize(vAlterTbReq.tables);
      for (int32_t i = 0; i < nTables && conflictCode == TSDB_CODE_SUCCESS; i++) {
        SUpdateTableTagVal *pTable = taosArrayGet(vAlterTbReq.tables, i);
        conflictCode = vnodeTxnCheckConflict(pVnode, pTable->tbName, TXN_CONFLICT_OP_ALTER);
      }
    } else {
      // Known gap for TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL (SET TAG ... WHERE):
      // tbName is the SUPER table, so this checks the super table's own txn status and
      // not the children the statement actually rewrites. A non-txn bulk WHERE update
      // therefore still slips past a txn holding those children. Naming a child
      // directly IS blocked (the txn locks each matched child), so the exposure is
      // limited to bulk-vs-bulk. Resolving it needs the conflict check to run against
      // the pre-scanned child set on this path too; deferred rather than done here
      // because the pre-scan resolves the predicate against uncommitted shadow state
      // and would need the same visibility rules as the read path.
      conflictCode = vnodeTxnCheckConflict(pVnode, vAlterTbReq.tbName, TXN_CONFLICT_OP_ALTER);
    }
    if (conflictCode != TSDB_CODE_SUCCESS) {
      vAlterTbRsp.code = conflictCode;
      tDecoderClear(&dc);
      goto _exit;
    }
  }
  if (metaAlterTable(pVnode->pMeta, ver, &vAlterTbReq, &vMetaRsp) < 0) {
    vAlterTbRsp.code = terrno;
    tDecoderClear(&dc);
    goto _exit;
  }
  tDecoderClear(&dc);

  if (NULL != vMetaRsp.pSchemas) {
    vnodeUpdateMetaRsp(pVnode, &vMetaRsp);
    vAlterTbRsp.pMeta = &vMetaRsp;
  }

_exit:
  destroyAlterTbReq(&vAlterTbReq);
  tEncodeSize(tEncodeSVAlterTbRsp, &vAlterTbRsp, pRsp->contLen, ret);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  tEncoderInit(&ec, pRsp->pCont, pRsp->contLen);
  if (tEncodeSVAlterTbRsp(&ec, &vAlterTbRsp) != 0) {
    vError("vgId:%d, failed to encode alter table response", TD_VID(pVnode));
  }

  tEncoderClear(&ec);
  tFreeSTableMetaRsp(&vMetaRsp);
  return 0;
}

static int32_t vnodeProcessDropTbReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                     SRpcMsg *pOriginRpc) {
  SVDropTbBatchReq req = {0};
  SVDropTbBatchRsp rsp = {0};
  SDecoder         decoder = {0};
  SEncoder         encoder = {0};
  int32_t          ret;
  SArray          *tbUids = NULL;
  SArray          *tbNames = NULL;
  int64_t          tss = taosGetTimestampMs();

  pRsp->msgType = ((SRpcMsg *)pReq)->msgType + 1;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;
  pRsp->code = TSDB_CODE_SUCCESS;

  // decode req
  tDecoderInit(&decoder, pReq, len);
  ret = tDecodeSVDropTbBatchReq(&decoder, &req);
  if (ret < 0) {
    terrno = TSDB_CODE_INVALID_MSG;
    pRsp->code = terrno;
    goto _exit;
  }

  // process req
  tbUids = taosArrayInit(req.nReqs, sizeof(int64_t));
  rsp.pArray = taosArrayInit(req.nReqs, sizeof(SVDropTbRsp));
  tbNames = taosArrayInit(req.nReqs, sizeof(char *));
  if (tbUids == NULL || rsp.pArray == NULL || tbNames == NULL) goto _exit;

  for (int32_t iReq = 0; iReq < req.nReqs; iReq++) {
    SVDropTbReq *pDropTbReq = req.pReqs + iReq;
    SVDropTbRsp  dropTbRsp = {0};
    tb_uid_t     tbUid = 0;

    // Batch meta txn: mark entry PRE_DROP in B+ tree (shadow-in-B+tree model).
    // The table remains visible (snapshot isolation) but INSERT fails.
    // COMMIT physically deletes. ROLLBACK clears back to NORMAL.
    if (pDropTbReq->txnId != 0) {
      int32_t ensureCode = vnodeTxnEnsureEntry(pVnode, pDropTbReq->txnId, ver);
      if (ensureCode != 0) {
        dropTbRsp.code = ensureCode;
        if (taosArrayPush(rsp.pArray, &dropTbRsp) == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          pRsp->code = terrno;
          goto _exit;
        }
        continue;
      }

      int32_t trackCode = vnodeTxnTrackTable(pVnode, pDropTbReq->txnId, pDropTbReq->uid);
      if (trackCode != 0) {
        dropTbRsp.code = trackCode;
        if (taosArrayPush(rsp.pArray, &dropTbRsp) == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          pRsp->code = terrno;
          goto _exit;
        }
        continue;
      }

      // Acquire table-level lock to detect cross-txn conflicts
      {
        char dropTbNameFull[TSDB_TABLE_FNAME_LEN];
        (void)snprintf(dropTbNameFull, TSDB_TABLE_FNAME_LEN, "%s.%s", pVnode->config.dbname, pDropTbReq->name);
        int32_t lockCode = vnodeTxnLockTable(pVnode, dropTbNameFull, pDropTbReq->txnId);
        if (lockCode != TSDB_CODE_SUCCESS) {
          dropTbRsp.code = lockCode;
          if (taosArrayPush(rsp.pArray, &dropTbRsp) == NULL) {
            terrno = TSDB_CODE_OUT_OF_MEMORY;
            pRsp->code = terrno;
            goto _exit;
          }
          continue;
        }
      }

      // metaDropTable2 handles txnId internally:
      //   - Same-txn undo (CREATE -> DROP or CREATE -> ALTER -> DROP): physically delete + cleanup txn.idx
      //   - Normal txn DROP: mark PRE_DROP + update txn.idx
      ret = metaDropTable2(pVnode->pMeta, ver, pDropTbReq);
      if (ret < 0) {
        dropTbRsp.code = terrno;
        vWarn("vgId:%d, txn drop table %s failed, txnId:%" PRId64 ", code:0x%x", TD_VID(pVnode), pDropTbReq->name,
              pDropTbReq->txnId, terrno);
      } else {
        // Track dropped UID for TMQ notification at COMMIT.
        // vnodeTxnTrackDrop reconciles same-txn CREATE -> DROP (removes from created list).
        int32_t trackCode = vnodeTxnTrackDrop(pVnode, pDropTbReq->txnId, pDropTbReq->uid);
        if (trackCode != 0) {
          vError("vgId:%d, txn drop table %s: vnodeTxnTrackDrop failed, code:0x%x", TD_VID(pVnode), pDropTbReq->name,
                 trackCode);
          dropTbRsp.code = trackCode;
        } else {
          dropTbRsp.code = TSDB_CODE_SUCCESS;
        }
      }
      if (taosArrayPush(rsp.pArray, &dropTbRsp) == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        pRsp->code = terrno;
        goto _exit;
      }
      continue;
    }

    /* non-transactional path */
    // Check for conflict with active txn shadow
    {
      int32_t conflictCode = vnodeTxnCheckConflict(pVnode, pDropTbReq->name, TXN_CONFLICT_OP_DROP);
      if (conflictCode != TSDB_CODE_SUCCESS) {
        dropTbRsp.code = conflictCode;
        if (taosArrayPush(rsp.pArray, &dropTbRsp) == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          pRsp->code = terrno;
          goto _exit;
        }
        continue;
      }
    }
    ret = metaDropTable2(pVnode->pMeta, ver, pDropTbReq);
    if (ret < 0) {
      if (pDropTbReq->igNotExists && terrno == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
        dropTbRsp.code = TSDB_CODE_SUCCESS;
      } else {
        dropTbRsp.code = terrno;
      }
    } else {
      dropTbRsp.code = TSDB_CODE_SUCCESS;
    }

    if (taosArrayPush(rsp.pArray, &dropTbRsp) == NULL) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      pRsp->code = terrno;
      goto _exit;
    }

    if (taosArrayPush(tbUids, &pDropTbReq->uid) == NULL) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      pRsp->code = terrno;
      goto _exit;
    }

    if (tsEnableAudit && tsEnableAuditCreateTable && tsAuditLevel >= AUDIT_LEVEL_CHILDTABLE) {
      char *str = taosMemoryCalloc(1, TSDB_TABLE_FNAME_LEN);
      if (str == NULL) {
        pRsp->code = terrno;
        goto _exit;
      }
      tstrncpy(str, pDropTbReq->name, TSDB_TABLE_FNAME_LEN);
      if (taosArrayPush(tbNames, &str) == NULL) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        pRsp->code = terrno;
        goto _exit;
      }
    }
  }

  if (tqDeleteTbUidList(pVnode->pTq, tbUids) < 0) {
    vError("vgId:%d, failed to update tbUid list since %s", TD_VID(pVnode), tstrerror(terrno));
  }

  if (tsEnableAudit && tsEnableAuditCreateTable && tsAuditLevel >= AUDIT_LEVEL_CHILDTABLE) {
    int64_t clusterId = pVnode->config.syncCfg.nodeInfo[0].clusterId;

    SName name = {0};
    if (tNameFromString(&name, pVnode->config.dbname, T_NAME_ACCT | T_NAME_DB) != 0) {
      vError("vgId:%d, failed to get name from string", TD_VID(pVnode));
    }

    SStringBuilder sb = {0};
    for (int32_t iReq = 0; iReq < req.nReqs; iReq++) {
      char **key = (char **)taosArrayGet(tbNames, iReq);
      taosStringBuilderAppendStringLen(&sb, *key, strlen(*key));
      if (iReq < req.nReqs - 1) {
        taosStringBuilderAppendChar(&sb, ',');
      }
      taosMemoryFreeClear(*key);
    }

    size_t len = 0;
    char  *keyJoined = taosStringBuilderGetResult(&sb, &len);

    if (strlen(RPC_MSG_USER(pOriginRpc)) > 0) {
      int64_t tse = taosGetTimestampMs();
      double  duration = (double)(tse - tss);
      duration = duration / 1000;
      auditAddRecord(pOriginRpc, clusterId, "dropTable", name.dbname, "", keyJoined, len, duration, 0);
    }

    taosStringBuilderDestroy(&sb);
  }

_exit:
  taosArrayDestroy(tbUids);
  tDecoderClear(&decoder);
  tEncodeSize(tEncodeSVDropTbBatchRsp, &rsp, pRsp->contLen, ret);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  tEncoderInit(&encoder, pRsp->pCont, pRsp->contLen);
  if (tEncodeSVDropTbBatchRsp(&encoder, &rsp) != 0) {
    vError("vgId:%d, failed to encode drop table batch response", TD_VID(pVnode));
  }
  tEncoderClear(&encoder);
  taosArrayDestroy(rsp.pArray);
  taosArrayDestroy(tbNames);
  return 0;
}

static int32_t vnodeProcessCreateRsmaReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t         code = 0, lino = 0;
  SVCreateRsmaReq req = {0};
  TAOS_CHECK_EXIT(tDeserializeSVCreateRsmaReq(pReq, len, &req));
  TAOS_CHECK_EXIT(metaCreateRsma(pVnode->pMeta, ver, &req));
_exit:
  pRsp->msgType = TDMT_VND_CREATE_RSMA_RSP;
  pRsp->pCont = NULL;
  pRsp->code = code;
  pRsp->contLen = 0;
  tFreeSVCreateRsmaReq(&req);
  return code;
}

static int32_t vnodeProcessDropRsmaReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t       code = 0, lino = 0;
  SVDropRsmaReq req = {0};
  TAOS_CHECK_EXIT(tDeserializeSVDropRsmaReq(pReq, len, &req));
  TAOS_CHECK_EXIT(metaDropRsma(pVnode->pMeta, ver, &req));
_exit:
  pRsp->msgType = TDMT_VND_DROP_RSMA_RSP;
  pRsp->pCont = NULL;
  pRsp->code = code;
  pRsp->contLen = 0;
  return 0;
}

static int32_t vnodeProcessAlterRsmaReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t         code = 0, lino = 0;
  SVAlterRsmaReq req = {0};
  TAOS_CHECK_EXIT(tDeserializeSVAlterRsmaReq(pReq, len, &req));
  TAOS_CHECK_EXIT(metaAlterRsma(pVnode->pMeta, ver, &req));
_exit:
  pRsp->msgType = TDMT_VND_ALTER_RSMA_RSP;
  pRsp->pCont = NULL;
  pRsp->code = code;
  pRsp->contLen = 0;
  tFreeSVAlterRsmaReq(&req);
  return code;
}

#ifdef BUILD_NO_CALL
static int32_t vnodeDebugPrintSingleSubmitMsg(SMeta *pMeta, SSubmitBlk *pBlock, SSubmitMsgIter *msgIter,
                                              const char *tags) {
  SSubmitBlkIter blkIter = {0};
  STSchema      *pSchema = NULL;
  tb_uid_t       suid = 0;
  STSRow        *row = NULL;
  int32_t        rv = -1;

  tInitSubmitBlkIter(msgIter, pBlock, &blkIter);
  if (blkIter.row == NULL) return 0;

  int32_t code = metaGetTbTSchemaNotNull(pMeta, msgIter->suid, TD_ROW_SVER(blkIter.row), 1,
                                         &pSchema);  // TODO: use the real schema
  if (TSDB_CODE_SUCCESS != code) {
    printf("%s:%d no valid schema\n", tags, __LINE__);
    return code;
  }

  suid = msgIter->suid;
  rv = TD_ROW_SVER(blkIter.row);

  char __tags[128] = {0};
  snprintf(__tags, 128, "%s: uid %" PRIi64 " ", tags, msgIter->uid);
  while ((row = tGetSubmitBlkNext(&blkIter))) {
    tdSRowPrint(row, pSchema, __tags);
  }

  taosMemoryFreeClear(pSchema);

  return TSDB_CODE_SUCCESS;
}
#endif
typedef struct SSubmitReqConvertCxt {
  SSubmitMsgIter msgIter;
  SSubmitBlk    *pBlock;
  SSubmitBlkIter blkIter;
  STSRow        *pRow;
  STSRowIter     rowIter;
  SSubmitTbData *pTbData;
  STSchema      *pTbSchema;
  SArray        *pColValues;
} SSubmitReqConvertCxt;

static int32_t vnodeResetTableCxt(SMeta *pMeta, SSubmitReqConvertCxt *pCxt) {
  taosMemoryFreeClear(pCxt->pTbSchema);
  int32_t code = metaGetTbTSchemaNotNull(pMeta, pCxt->msgIter.suid > 0 ? pCxt->msgIter.suid : pCxt->msgIter.uid,
                                         pCxt->msgIter.sversion, 1, &pCxt->pTbSchema);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  tdSTSRowIterInit(&pCxt->rowIter, pCxt->pTbSchema);

  tDestroySubmitTbData(pCxt->pTbData, TSDB_MSG_FLG_ENCODE);
  if (NULL == pCxt->pTbData) {
    pCxt->pTbData = taosMemoryCalloc(1, sizeof(SSubmitTbData));
    if (NULL == pCxt->pTbData) {
      return terrno;
    }
  }
  pCxt->pTbData->flags = 0;
  pCxt->pTbData->suid = pCxt->msgIter.suid;
  pCxt->pTbData->uid = pCxt->msgIter.uid;
  pCxt->pTbData->sver = pCxt->msgIter.sversion;
  pCxt->pTbData->pCreateTbReq = NULL;
  pCxt->pTbData->aRowP = taosArrayInit(128, POINTER_BYTES);
  if (NULL == pCxt->pTbData->aRowP) {
    return terrno;
  }

  taosArrayDestroy(pCxt->pColValues);
  pCxt->pColValues = taosArrayInit(pCxt->pTbSchema->numOfCols, sizeof(SColVal));
  if (NULL == pCxt->pColValues) {
    return terrno;
  }
  for (int32_t i = 0; i < pCxt->pTbSchema->numOfCols; ++i) {
    SColVal val = COL_VAL_NONE(pCxt->pTbSchema->columns[i].colId, pCxt->pTbSchema->columns[i].type);
    if (taosArrayPush(pCxt->pColValues, &val) == NULL) {
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static void vnodeDestroySubmitReqConvertCxt(SSubmitReqConvertCxt *pCxt) {
  taosMemoryFreeClear(pCxt->pTbSchema);
  tDestroySubmitTbData(pCxt->pTbData, TSDB_MSG_FLG_ENCODE);
  taosMemoryFreeClear(pCxt->pTbData);
  taosArrayDestroy(pCxt->pColValues);
}

static int32_t vnodeCellValConvertToColVal(STColumn *pCol, SCellVal *pCellVal, SColVal *pColVal) {
  if (tdValTypeIsNone(pCellVal->valType)) {
    pColVal->flag = CV_FLAG_NONE;
    return TSDB_CODE_SUCCESS;
  }

  if (tdValTypeIsNull(pCellVal->valType)) {
    pColVal->flag = CV_FLAG_NULL;
    return TSDB_CODE_SUCCESS;
  }

  if (IS_VAR_DATA_TYPE(pCol->type)) {
    if (IS_STR_DATA_BLOB(pCol->type)) {
      pColVal->value.nData = blobDataLen(pCellVal->val);
      pColVal->value.pData = (uint8_t *)blobDataVal(pCellVal->val);

    } else {
      pColVal->value.nData = varDataLen(pCellVal->val);
      pColVal->value.pData = (uint8_t *)varDataVal(pCellVal->val);
    }
  } else if (TSDB_DATA_TYPE_FLOAT == pCol->type) {
    float f = GET_FLOAT_VAL(pCellVal->val);
    valueSetDatum(&pColVal->value, pCol->type, &f, sizeof(f));
  } else if (TSDB_DATA_TYPE_DOUBLE == pCol->type) {
    taosSetPInt64Aligned(&pColVal->value.val, (int64_t *)pCellVal->val);
  } else {
    valueSetDatum(&pColVal->value, pCol->type, pCellVal->val, tDataTypes[pCol->type].bytes);
  }

  pColVal->flag = CV_FLAG_VALUE;
  return TSDB_CODE_SUCCESS;
}

static int32_t vnodeTSRowConvertToColValArray(SSubmitReqConvertCxt *pCxt) {
  int32_t code = TSDB_CODE_SUCCESS;
  tdSTSRowIterReset(&pCxt->rowIter, pCxt->pRow);
  for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < pCxt->pTbSchema->numOfCols; ++i) {
    STColumn *pCol = pCxt->pTbSchema->columns + i;
    SCellVal  cellVal = {0};
    if (!tdSTSRowIterFetch(&pCxt->rowIter, pCol->colId, pCol->type, &cellVal)) {
      break;
    }
    code = vnodeCellValConvertToColVal(pCol, &cellVal, (SColVal *)taosArrayGet(pCxt->pColValues, i));
  }
  return code;
}

static int32_t vnodeDecodeCreateTbReq(SSubmitReqConvertCxt *pCxt) {
  if (pCxt->msgIter.schemaLen <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  pCxt->pTbData->pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
  if (NULL == pCxt->pTbData->pCreateTbReq) {
    return terrno;
  }

  SDecoder decoder = {0};
  tDecoderInit(&decoder, (uint8_t *)pCxt->pBlock->data, pCxt->msgIter.schemaLen);
  int32_t code = tDecodeSVCreateTbReq(&decoder, pCxt->pTbData->pCreateTbReq);
  tDecoderClear(&decoder);

  return code;
}

static int32_t vnodeSubmitReqConvertToSubmitReq2(SVnode *pVnode, SSubmitReq *pReq, SSubmitReq2 *pReq2) {
  pReq2->aSubmitTbData = taosArrayInit(128, sizeof(SSubmitTbData));
  if (NULL == pReq2->aSubmitTbData) {
    return terrno;
  }

  SSubmitReqConvertCxt cxt = {0};

  int32_t code = tInitSubmitMsgIter(pReq, &cxt.msgIter);
  while (TSDB_CODE_SUCCESS == code) {
    code = tGetSubmitMsgNext(&cxt.msgIter, &cxt.pBlock);
    if (TSDB_CODE_SUCCESS == code) {
      if (NULL == cxt.pBlock) {
        break;
      }
      code = vnodeResetTableCxt(pVnode->pMeta, &cxt);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tInitSubmitBlkIter(&cxt.msgIter, cxt.pBlock, &cxt.blkIter);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = vnodeDecodeCreateTbReq(&cxt);
    }
    while (TSDB_CODE_SUCCESS == code && (cxt.pRow = tGetSubmitBlkNext(&cxt.blkIter)) != NULL) {
      code = vnodeTSRowConvertToColValArray(&cxt);
      if (TSDB_CODE_SUCCESS == code) {
        SRow **pNewRow = taosArrayReserve(cxt.pTbData->aRowP, 1);

        SRowBuildScanInfo sinfo = {0};
        code = tRowBuild(cxt.pColValues, cxt.pTbSchema, pNewRow, &sinfo);
      }
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = (NULL == taosArrayPush(pReq2->aSubmitTbData, cxt.pTbData) ? terrno : TSDB_CODE_SUCCESS);
    }
    if (TSDB_CODE_SUCCESS == code) {
      taosMemoryFreeClear(cxt.pTbData);
    }
  }

  vnodeDestroySubmitReqConvertCxt(&cxt);
  return code;
}

static int32_t vnodeRebuildSubmitReqMsg(SSubmitReq2 *pSubmitReq, void **ppMsg) {
  int32_t  code = TSDB_CODE_SUCCESS;
  char    *pMsg = NULL;
  uint32_t msglen = 0;
  tEncodeSize(tEncodeSubmitReq, pSubmitReq, msglen, code);
  if (TSDB_CODE_SUCCESS == code) {
    pMsg = taosMemoryMalloc(msglen);
    if (NULL == pMsg) {
      code = terrno;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    SEncoder encoder;
    tEncoderInit(&encoder, (uint8_t *)pMsg, msglen);
    code = tEncodeSubmitReq(&encoder, pSubmitReq);
    tEncoderClear(&encoder);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *ppMsg = pMsg;
  }
  return code;
}

static int32_t fillExistTableSchemaExt(const SSchemaWrapper *pSchema, const SColCmprWrapper *pColCmpr,
                                       const SExtSchema *pExtSchemas, SSchemaExt **ppSchemaExt) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pSchema == NULL || pSchema->nCols <= 0 || ppSchemaExt == NULL) {
    return code;
  }

  *ppSchemaExt = taosMemoryCalloc(pSchema->nCols, sizeof(SSchemaExt));
  if (*ppSchemaExt == NULL) {
    return terrno;
  }

  for (int32_t i = 0; i < pSchema->nCols; ++i) {
    (*ppSchemaExt)[i].colId = pSchema->pSchema[i].colId;
    if (pExtSchemas != NULL) {
      (*ppSchemaExt)[i].typeMod = pExtSchemas[i].typeMod;
    }
  }

  if (pColCmpr != NULL && pColCmpr->pColCmpr != NULL) {
    if (pColCmpr->nCols != pSchema->nCols) {
      taosMemoryFreeClear(*ppSchemaExt);
      return TSDB_CODE_APP_ERROR;
    }

    for (int32_t i = 0; i < pColCmpr->nCols; ++i) {
      SColCmpr *pCmpr = &pColCmpr->pColCmpr[i];
      (*ppSchemaExt)[i].colId = pCmpr->id;
      (*ppSchemaExt)[i].compress = pCmpr->alg;
    }
  }

  return code;
}

static int32_t buildExistSubTableRsp(SVnode *pVnode, SSubmitTbData *pSubmitTbData, STableMetaRsp **ppRsp) {
  int32_t code = 0;
  int32_t lino = 0;

  SMetaEntry *pEntry = NULL;
  code = metaFetchEntryByUid(pVnode->pMeta, pSubmitTbData->suid, &pEntry);
  if (code) {
    vError("vgId:%d, table uid:%" PRId64 " does not exist, line:%d", TD_VID(pVnode), pSubmitTbData->uid, __LINE__);
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  if (pEntry->type != TSDB_SUPER_TABLE) {
    vError("vgId:%d, table uid:%" PRId64 " exists, but is not super table, line:%d", TD_VID(pVnode), pSubmitTbData->uid,
           __LINE__);
    code = TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  *ppRsp = taosMemoryCalloc(1, sizeof(STableMetaRsp));
  if (NULL == *ppRsp) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }
  (*ppRsp)->suid = pSubmitTbData->suid;
  (*ppRsp)->tuid = pSubmitTbData->uid;
  (*ppRsp)->sversion = pEntry->stbEntry.schemaRow.version;
  (*ppRsp)->vgId = pVnode->config.vgId;
  (*ppRsp)->numOfColumns = pEntry->stbEntry.schemaRow.nCols;
  (*ppRsp)->numOfTags = pEntry->stbEntry.schemaTag.nCols;
  (*ppRsp)->pSchemas =
      taosMemoryCalloc(pEntry->stbEntry.schemaRow.nCols + pEntry->stbEntry.schemaTag.nCols, sizeof(SSchema));
  if (NULL == (*ppRsp)->pSchemas) {
    taosMemoryFree(*ppRsp);
    *ppRsp = NULL;
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }
  memcpy((*ppRsp)->pSchemas, pEntry->stbEntry.schemaRow.pSchema, pEntry->stbEntry.schemaRow.nCols * sizeof(SSchema));
  memcpy((*ppRsp)->pSchemas + pEntry->stbEntry.schemaRow.nCols, pEntry->stbEntry.schemaTag.pSchema,
         pEntry->stbEntry.schemaTag.nCols * sizeof(SSchema));
  if (pEntry->pExtSchemas != NULL) {
    code = fillExistTableSchemaExt(&pEntry->stbEntry.schemaRow, &pEntry->colCmpr, pEntry->pExtSchemas,
                                   &(*ppRsp)->pSchemaExt);
    if (code) {
      taosMemoryFree((*ppRsp)->pSchemas);
      taosMemoryFree(*ppRsp);
      *ppRsp = NULL;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  // RECORD_RECV_TIME: align with the other meta exits. The hidden receive-time column (always last) is internal, strip
  // it and report it through recordRecvTime. pSchemaExt keeps its full size, only the reported column count shrinks.
  if (HAS_RECV_TIME_COL((*ppRsp)->pSchemas, (*ppRsp)->numOfColumns)) {
    if ((*ppRsp)->numOfTags > 0) {
      (void)memmove(&(*ppRsp)->pSchemas[(*ppRsp)->numOfColumns - 1], &(*ppRsp)->pSchemas[(*ppRsp)->numOfColumns],
                    sizeof(SSchema) * (*ppRsp)->numOfTags);
    }
    (*ppRsp)->numOfColumns--;
    (*ppRsp)->recordRecvTime = 1;
  }

  if (pEntry->stbEntry.schemaRow.version != pSubmitTbData->sver) {
    TSDB_CHECK_CODE(code = TSDB_CODE_TDB_TABLE_ALREADY_EXIST, lino, _exit);
  }
_exit:
  metaFetchEntryFree(&pEntry);
  if (code != TSDB_CODE_SUCCESS) {
    vError("vgId:%d, failed to build exist sub table response, code:0x%0x, line:%d", TD_VID(pVnode), code, lino);
  }
  return code;
}

static int32_t buildExistNormalTalbeRsp(SVnode *pVnode, int64_t uid, STableMetaRsp **ppRsp) {
  int32_t code = 0;
  int32_t lino = 0;

  SMetaEntry *pEntry = NULL;
  code = metaFetchEntryByUid(pVnode->pMeta, uid, &pEntry);
  if (code) {
    vError("vgId:%d, table uid:%" PRId64 " does not exist, line:%d", TD_VID(pVnode), uid, __LINE__);
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  if (pEntry->type != TSDB_NORMAL_TABLE) {
    vError("vgId:%d, table uid:%" PRId64 " exists, but is not normal table, line:%d", TD_VID(pVnode), uid, __LINE__);
    code = TSDB_CODE_STREAM_INSERT_SCHEMA_NOT_MATCH;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  *ppRsp = taosMemoryCalloc(1, sizeof(STableMetaRsp));
  if (NULL == *ppRsp) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  (*ppRsp)->tuid = pEntry->uid;
  (*ppRsp)->vgId = pVnode->config.vgId;
  (*ppRsp)->sversion = pEntry->ntbEntry.schemaRow.version;
  (*ppRsp)->numOfColumns = pEntry->ntbEntry.schemaRow.nCols;
  (*ppRsp)->pSchemas = taosMemoryCalloc(pEntry->ntbEntry.schemaRow.nCols, sizeof(SSchema));
  if (NULL == (*ppRsp)->pSchemas) {
    taosMemoryFree(*ppRsp);
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }
  memcpy((*ppRsp)->pSchemas, pEntry->ntbEntry.schemaRow.pSchema, pEntry->ntbEntry.schemaRow.nCols * sizeof(SSchema));
  if (pEntry->pExtSchemas != NULL) {
    code = fillExistTableSchemaExt(&pEntry->ntbEntry.schemaRow, &pEntry->colCmpr, pEntry->pExtSchemas,
                                   &(*ppRsp)->pSchemaExt);
    if (code) {
      taosMemoryFree((*ppRsp)->pSchemas);
      taosMemoryFree(*ppRsp);
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  // RECORD_RECV_TIME: align with the other meta exits. The hidden receive-time column (always last) is internal, strip
  // it and report it through recordRecvTime. pSchemaExt keeps its full size, only the reported column count shrinks.
  if (HAS_RECV_TIME_COL((*ppRsp)->pSchemas, (*ppRsp)->numOfColumns)) {
    (*ppRsp)->numOfColumns--;
    (*ppRsp)->recordRecvTime = 1;
  }

_exit:
  metaFetchEntryFree(&pEntry);
  if (code != TSDB_CODE_SUCCESS) {
    vError("vgId:%d, failed to build exist normal table response, code:%d, line:%d", TD_VID(pVnode), code, lino);
  }
  return code;
}

static int32_t buildExistTableInStreamRsp(SVnode *pVnode, SSubmitTbData *pSubmitTbData, SVCreateTbRsp *pCreateTbRsp) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pSubmitTbData->pCreateTbReq->flags & TD_CREATE_NORMAL_TB_IN_STREAM) {
    code = buildExistNormalTalbeRsp(pVnode, pSubmitTbData->uid, &pCreateTbRsp->pMeta);
    if (code) {
      vError("vgId:%d, table uid:%" PRId64 " does not exist, line:%d", TD_VID(pVnode), pSubmitTbData->uid, __LINE__);
      return code;
    }
    pCreateTbRsp->code = TSDB_CODE_TDB_TABLE_ALREADY_EXIST;
    return TSDB_CODE_SUCCESS;
  } else if (pSubmitTbData->pCreateTbReq->flags & TD_CREATE_SUB_TB_IN_STREAM) {
    return buildExistSubTableRsp(pVnode, pSubmitTbData, &pCreateTbRsp->pMeta);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t vnodeHandleAutoCreateTable(SVnode      *pVnode,    // vnode
                                          int64_t      version,   // version
                                          SSubmitReq2 *pRequest,  // request
                                          SSubmitRsp2 *pResponse  // response
) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numTbData = taosArrayGetSize(pRequest->aSubmitTbData);
  SArray *newTbUids = NULL;

  for (int32_t i = 0; i < numTbData; ++i) {
    SSubmitTbData *pTbData = taosArrayGet(pRequest->aSubmitTbData, i);

    if (pTbData->pCreateTbReq == NULL) {
      continue;
    }

    pTbData->uid = pTbData->pCreateTbReq->uid;

    // Alloc necessary resources
    if (pResponse->aCreateTbRsp == NULL) {
      pResponse->aCreateTbRsp = taosArrayInit(numTbData, sizeof(SVCreateTbRsp));
      if (pResponse->aCreateTbRsp == NULL) {
        code = terrno;
        vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
               tstrerror(code), version);
        taosArrayDestroy(newTbUids);
        return code;
      }
    }

    bool streamBatch = numTbData > 1 && (pTbData->flags & SUBMIT_REQ_ONLY_CREATE_TABLE) &&
                       (pTbData->pCreateTbReq->flags & (TD_CREATE_SUB_TB_IN_STREAM | TD_CREATE_NORMAL_TB_IN_STREAM));
    // Reserve the whole list before confirming any existing table or writing a new one.
    if (streamBatch && !newTbUids) {
      newTbUids = taosArrayInit(numTbData, sizeof(int64_t));
      if (!newTbUids) return terrno;
      if (pTbData->pCreateTbReq->flags & TD_CREATE_SUB_TB_IN_STREAM) {
        code = metaTrackStreamCreateBatch(pVnode->pMeta, version);
        if (code) {
          taosArrayDestroy(newTbUids);
          return code;
        }
      }
    }

    // Do create table
    vDebug("vgId:%d start to handle auto create table, version:%" PRId64, TD_VID(pVnode), version);

    SVCreateTbRsp *pCreateTbRsp = taosArrayReserve(pResponse->aCreateTbRsp, 1);
    pCreateTbRsp->index = i;
    code = metaCreateTable2(pVnode->pMeta, version, pTbData->pCreateTbReq, &pCreateTbRsp->pMeta);
    if (code == TSDB_CODE_SUCCESS) {
      // Allocate necessary resources
      if (newTbUids == NULL) {
        newTbUids = taosArrayInit(numTbData, sizeof(int64_t));
        if (newTbUids == NULL) {
          code = terrno;
          vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
                 tstrerror(code), version);
          return code;
        }
      }

      if (taosArrayPush(newTbUids, &pTbData->uid) == NULL) {
        code = terrno;
        vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
               tstrerror(code), version);
        taosArrayDestroy(newTbUids);
        return code;
      }

      if (pCreateTbRsp->pMeta) {
        vnodeUpdateMetaRsp(pVnode, pCreateTbRsp->pMeta);
      }
    } else if (code == TSDB_CODE_TDB_TABLE_ALREADY_EXIST) {
      code = terrno = 0;
      pTbData->uid = pTbData->pCreateTbReq->uid;  // update uid if table exist for using below

      // stream: get sver from meta, write to pCreateTbRsp, and need to check crateTbReq is same as meta.
      code = buildExistTableInStreamRsp(pVnode, pTbData, pCreateTbRsp);
      if (streamBatch && (pTbData->pCreateTbReq->flags & TD_CREATE_SUB_TB_IN_STREAM) &&
          code == TSDB_CODE_TDB_TABLE_ALREADY_EXIST && pCreateTbRsp->pMeta) {
        // The Runner checks this existing child's full schema independently of the other creates.
        pCreateTbRsp->code = code;
        code = terrno = 0;
        continue;
      }
      if (code) {
        vInfo("vgId:%d failed to create table in stream:%s, code(0x%0x):%s", TD_VID(pVnode),
              pTbData->pCreateTbReq->name, code, tstrerror(code));
      }
    } else {
      code = terrno;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
             tstrerror(code), version);
    }
    if (code) {
      // A failed create-only batch leaves its successful prefix in meta. Publish those UIDs before returning.
      if (pTbData->flags & SUBMIT_REQ_ONLY_CREATE_TABLE) {
        // Metadata can be populated before its write fails. Never acknowledge that table by UID alone.
        if (streamBatch) pCreateTbRsp->code = code;
        break;
      }
      taosArrayDestroy(newTbUids);
      return code;
    }
  }

  // Update the affected table uid list
  if (taosArrayGetSize(newTbUids) > 0) {
    vDebug("vgId:%d, add %d table into query table list in handling submit", TD_VID(pVnode),
           (int32_t)taosArrayGetSize(newTbUids));
    if (tqAddTbUidListForQuerySub(pVnode->pTq, newTbUids) != 0) {
      vError("vgId:%d, failed to update tbUid list", TD_VID(pVnode));
    }
  }

  vDebug("vgId:%d, handle auto create table done, version:%" PRId64, TD_VID(pVnode), version);

  taosArrayDestroy(newTbUids);
  return code;
}

#ifdef BUILD_TEST
int32_t vnodeTestHandleAutoCreateTable(SVnode *vnode, SSubmitReq2 *req, SSubmitRsp2 *rsp) {
  return vnodeHandleAutoCreateTable(vnode, 1, req, rsp);
}
#endif

static void addExistTableInfoIntoRes(SVnode *pVnode, SSubmitReq2 *pRequest, SSubmitRsp2 *pResponse,
                                     SSubmitTbData *pTbData, int32_t index) {
  int32_t code = 0;
  int32_t lino = 0;
  if ((pTbData->flags & SUBMIT_REQ_SCHEMA_RES) == 0) {
    return;
  }
  if (!pResponse->aCreateTbRsp) {
    pResponse->aCreateTbRsp = taosArrayInit(index, sizeof(SVCreateTbRsp));
    if (pResponse->aCreateTbRsp == NULL) {
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }
  SVCreateTbRsp *pCreateTbRsp = taosArrayReserve(pResponse->aCreateTbRsp, 1);
  pCreateTbRsp->index = index;
  if (pCreateTbRsp == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  if (pTbData->suid == 0) {
    code = buildExistNormalTalbeRsp(pVnode, pTbData->uid, &pCreateTbRsp->pMeta);
    if (code) {
      vError("vgId:%d, table uid:%" PRId64 " does not exist, line:%d", TD_VID(pVnode), pTbData->uid, __LINE__);
    }
  } else {
    code = buildExistSubTableRsp(pVnode, pTbData, &pCreateTbRsp->pMeta);
  }

  TSDB_CHECK_CODE(code, lino, _exit);
_exit:
  if (code != TSDB_CODE_SUCCESS) {
    vError("vgId:%d, failed to add exist table info into response, code:0x%0x, line:%d", TD_VID(pVnode), code, lino);
  }
  return;
}

// RECORD_RECV_TIME: client rows are built against the schema without the hidden receive-time column (always the last
// column). Returns a copy of pFull without that column, with flen/tlen recomputed, for validating and reading client
// rows. The caller owns the result.
static STSchema *vnodeMakeUserViewSchema(const STSchema *pFull) {
  if (pFull == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  int32_t n = pFull->numOfCols - 1;
  if (n < 1) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  STSchema *p = taosMemoryCalloc(1, sizeof(STSchema) + sizeof(STColumn) * n);
  if (p == NULL) return NULL;  // terrno is set by the allocator
  memcpy(p, pFull, sizeof(STSchema) + sizeof(STColumn) * n);
  int32_t hiddenBytes = TYPE_BYTES[pFull->columns[n].type];
  p->numOfCols = n;
  p->flen = pFull->flen - hiddenBytes;
  p->tlen = pFull->tlen - hiddenBytes - ((int32_t)TD_BITMAP_BYTES(pFull->numOfCols) - (int32_t)TD_BITMAP_BYTES(n));
  return p;
}

// Schema of the table (of the super table for child tables) a submit request is currently working on. Most tables of
// one request share the same super table, so the last resolved schema (or the failure to resolve it) is reused instead
// of hitting meta per table. The cache is owned by the request handler and shared by the scan and the write phase, so
// the schema is fetched, and the hidden receive-time column detected, once per run of tables of one super table.
typedef struct {
  bool      valid;
  bool      exists;     // key has a meta entry
  bool      loaded;     // the schema of skmVer was looked up, pFull stays NULL when that failed
  bool      hasHidden;  // pFull ends with the hidden RECORD_RECV_TIME column
  tb_uid_t  key;        // suid for child tables, uid otherwise
  int32_t   skmVer;     // its current schema version
  int32_t   loadCode;   // 0, TSDB_CODE_NOT_FOUND when there is no schema, TSDB_CODE_OUT_OF_MEMORY when a copy failed
  STSchema *pFull;      // schema of skmVer, fetched on first use
  STSchema *pUser;      // pFull without the hidden column, only when hasHidden
} SSubmitSchemaCache;

static void vnodeSubmitSchemaCacheClear(SSubmitSchemaCache *pCache) {
  taosMemoryFree(pCache->pFull);
  taosMemoryFree(pCache->pUser);
  *pCache = (SSubmitSchemaCache){0};
}

// Point the cache at the table of pTbData, looking its meta entry up only when the table changes.
static int32_t vnodeSubmitSchemaCacheSeek(SVnode *pVnode, const SSubmitTbData *pTbData, SSubmitSchemaCache *pCache) {
  if (pVnode == NULL || pTbData == NULL || pCache == NULL) return TSDB_CODE_INVALID_PARA;
  tb_uid_t key = pTbData->suid != 0 ? pTbData->suid : pTbData->uid;
  if (pCache->valid && pCache->key == key) return 0;
  vnodeSubmitSchemaCacheClear(pCache);
  SMetaInfo info = {0};
  pCache->exists = (metaGetInfo(pVnode->pMeta, key, &info, NULL) == 0);
  pCache->skmVer = info.skmVer;
  pCache->valid = true;
  pCache->key = key;
  return 0;
}

// Fetch the schema of the current version once, and derive from it whether the table has the hidden column.
// Returns TSDB_CODE_OUT_OF_MEMORY when a copy could not be made, TSDB_CODE_NOT_FOUND when there is no schema (pFull
// stays NULL, the write path reports it), 0 otherwise. The result is remembered, a failure is not retried.
static int32_t vnodeSubmitSchemaCacheLoad(SVnode *pVnode, const SSubmitTbData *pTbData, SSubmitSchemaCache *pCache) {
  if (pVnode == NULL || pTbData == NULL || pCache == NULL) return TSDB_CODE_INVALID_PARA;
  if (pCache->loaded) return pCache->loadCode;
  pCache->loaded = true;

  STSchema *pFull = NULL;
  int32_t   code = metaGetTbTSchemaEx(pVnode->pMeta, pTbData->suid, pTbData->uid, pCache->skmVer, &pFull);
  if (code != 0 || pFull == NULL) {
    taosMemoryFree(pFull);
    pCache->loadCode = (code == TSDB_CODE_OUT_OF_MEMORY) ? code : TSDB_CODE_NOT_FOUND;
    return pCache->loadCode;
  }
  pCache->pFull = pFull;
  if (HAS_RECV_TIME_COL(pFull->columns, pFull->numOfCols)) {
    pCache->hasHidden = true;
    pCache->pUser = vnodeMakeUserViewSchema(pFull);
    if (pCache->pUser == NULL) pCache->loadCode = TSDB_CODE_OUT_OF_MEMORY;
  }
  return pCache->loadCode;
}

// The schema client rows are built against: the user view when the table has the hidden column.
static FORCE_INLINE STSchema *vnodeSubmitSchemaCacheUser(const SSubmitSchemaCache *pCache) {
  if (pCache == NULL) return NULL;
  return pCache->hasHidden ? pCache->pUser : pCache->pFull;
}

// State to undo vnodeFillRecvTime after the table data was written.
typedef struct {
  SArray      *pSavedRows;  // the client rows, put back after the write
  STdMemArena *pArena;      // owns the rebuilt rows, they are never freed one by one
  bool         addedCol;    // column format: the appended column data
} SRecvTimeFill;

// RECORD_RECV_TIME: when the table schema carries the hidden receive-time column (always the last column, reserved
// column id), fill it for every row of this table data before it enters the memtable. The value is the leader's
// ctimeMs, written during preprocessing and replicated through the WAL, so every replica fills the same value.
// Client rows are built against the schema without the hidden column, so only the user columns are read from them.
// Undo vnodeFillRecvTime after the table data was written: release the rebuilt rows with their arena and restore the
// original array, or pop and destroy the appended column data.
static void vnodeFillRecvTimeRestore(SSubmitTbData *pTbData, SRecvTimeFill *pFill) {
  if (pFill == NULL) return;
  if (pTbData != NULL && pFill->addedCol) {
    SColData *pLast = (SColData *)taosArrayPop(pTbData->aCol);
    if (pLast) tColDataDestroy(pLast);
  }
  if (pTbData != NULL && pFill->pSavedRows != NULL) {
    taosArrayDestroy(pTbData->aRowP);  // the rows themselves live in the arena
    pTbData->aRowP = pFill->pSavedRows;
  }
  taosMemArenaDestroy(pFill->pArena);
  *pFill = (SRecvTimeFill){0};
}

// Rebuilt rows are a little larger than the client rows (one more column), carve them out of one arena per table.
#define RECV_TIME_ARENA_MIN_CHUNK (4 * 1024)
#define RECV_TIME_ARENA_MAX_CHUNK (1024 * 1024)

static int32_t vnodeFillRecvTime(SVnode *pVnode, SSubmitTbData *pTbData, SSubmitSchemaCache *pCache,
                                 SRecvTimeFill *pFill) {
  if (pFill == NULL) return TSDB_CODE_INVALID_PARA;
  *pFill = (SRecvTimeFill){0};
  if (pVnode == NULL || pTbData == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t            code = 0;
  int32_t            lino = 0;
  SArray            *aNewRows = NULL;
  SArray            *aVals = NULL;
  SSubmitSchemaCache localCache = {0};
  if (pCache == NULL) pCache = &localCache;  // a caller without a scan phase (audit) may pass no cache

  bool colFmt = (pTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) != 0;

  // The table exists and its row sver was checked against the current schema version by vnodeHandleDataWrite (column
  // format data is self-describing), so the current schema is the one to use.
  // A negative entry left by the scan phase is stale for a normal table this request has just created.
  if (pCache->valid && !pCache->exists) vnodeSubmitSchemaCacheClear(pCache);
  code = vnodeSubmitSchemaCacheSeek(pVnode, pTbData, pCache);
  if (code) {
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  if (!pCache->exists) goto _exit;  // reported by the write path
  code = vnodeSubmitSchemaCacheLoad(pVnode, pTbData, pCache);
  if (code == TSDB_CODE_OUT_OF_MEMORY) {
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  code = 0;
  // schema not found: leave the data as is, the write path reports the error it already reports
  if (pCache->pFull == NULL) goto _exit;
  if (!pCache->hasHidden) goto _exit;  // hidden column not enabled for this table
  const STSchema *pTSchema = pCache->pFull;
  int32_t         nCols = pTSchema->numOfCols;
  // hasHidden already means the hidden column is the last one; keep the invariant explicit so a schema that stops
  // reporting it is an error rather than a silent fill of the wrong column.
  if (!HAS_RECV_TIME_COL(pTSchema->columns, nCols)) {
    code = TSDB_CODE_INTERNAL_ERROR;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int64_t recv = pTbData->ctimeMs;
  if (pVnode->config.tsdbCfg.precision == TSDB_TIME_PRECISION_MICRO) {
    recv *= 1000;
  } else if (pVnode->config.tsdbCfg.precision == TSDB_TIME_PRECISION_NANO) {
    recv *= 1000000;
  }
  // the value of the hidden column is the same for every row of this table data
  SColVal hv;
  if (pTbData->ctimeMs > 0) {
    SValue sv = {.type = TSDB_DATA_TYPE_TIMESTAMP};
    VALUE_SET_TRIVIAL_DATUM(&sv, recv);
    hv = COL_VAL_VALUE(TSDB_RECV_TIME_COL_ID, sv);
  } else {
    hv = COL_VAL_NONE(TSDB_RECV_TIME_COL_ID, TSDB_DATA_TYPE_TIMESTAMP);
  }

  if (colFmt) {
    int32_t nColData = taosArrayGetSize(pTbData->aCol);
    if (nColData <= 0) goto _exit;
    SColData *pFirst = (SColData *)taosArrayGet(pTbData->aCol, 0);
    if (pFirst == NULL) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    int32_t   nRows = pFirst->nVal;
    SColData  cd = {0};
    tColDataInit(&cd, TSDB_RECV_TIME_COL_ID, TSDB_DATA_TYPE_TIMESTAMP, 0);
    for (int32_t i = 0; i < nRows; ++i) {
      code = tColDataAppendValue(&cd, &hv);
      if (code) {
        tColDataDestroy(&cd);
        TSDB_CHECK_CODE(code, lino, _exit);
      }
    }
    if (taosArrayPush(pTbData->aCol, &cd) == NULL) {
      tColDataDestroy(&cd);
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    pFill->addedCol = true;
    goto _exit;
  }

  STSchema *pUser = pCache->pUser;
  if (pUser == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int32_t nRows = taosArrayGetSize(pTbData->aRowP);
  if (nRows <= 0) goto _exit;

  SRow **ppFirst = (SRow **)TARRAY_DATA(pTbData->aRowP);
  if (ppFirst == NULL || *ppFirst == NULL) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  int64_t chunk = (int64_t)nRows * ((int64_t)(*ppFirst)->len + 32);
  chunk = TMAX(chunk, RECV_TIME_ARENA_MIN_CHUNK);
  chunk = TMIN(chunk, RECV_TIME_ARENA_MAX_CHUNK);
  pFill->pArena = taosMemArenaCreate(chunk, RECV_TIME_ARENA_MAX_CHUNK);
  aNewRows = taosArrayInit(nRows, sizeof(SRow *));
  aVals = taosArrayInit(nCols, sizeof(SColVal));
  if (pFill->pArena == NULL || aNewRows == NULL || aVals == NULL || taosArrayReserve(aVals, nCols) == NULL) {
    code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  SColVal *pVals = (SColVal *)TARRAY_DATA(aVals);
  pVals[nCols - 1] = hv;

  for (int32_t r = 0; r < nRows; ++r) {
    SRow *pRow = *(SRow **)TARRAY_GET_ELEM(pTbData->aRowP, r);
    if (pRow == NULL) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    for (int32_t c = 0; c < nCols - 1; ++c) {  // user columns only, read through the user view schema
      pVals[c] = (SColVal){0};
      code = tRowGet(pRow, pUser, c, &pVals[c]);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    SRow             *pNewRow = NULL;
    // rows read back from a blob table carry the 8-byte sequence; the payload stays in the blob set untouched
    SRowBuildScanInfo sinfo = {.pArena = pFill->pArena, .hasBlob = (pTbData->flags & SUBMIT_REQ_WITH_BLOB) ? 1 : 0};
    code = tRowBuild(aVals, pTSchema, &pNewRow, &sinfo);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (pNewRow == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    if (taosArrayPush(aNewRows, &pNewRow) == NULL) {
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  // Swap in the rebuilt rows. The old rows are not owned here (decoded rows point into the message buffer), so keep
  // the old array for the caller, which restores it after the write and frees the rebuilt rows with their arena.
  pFill->pSavedRows = pTbData->aRowP;
  pTbData->aRowP = aNewRows;
  aNewRows = NULL;

_exit:
  taosArrayDestroy(aNewRows);  // rows are owned by the arena
  taosArrayDestroy(aVals);
  vnodeSubmitSchemaCacheClear(&localCache);  // no-op unless the caller passed no cache
  if (code || pFill->pSavedRows == NULL) {
    taosMemArenaDestroy(pFill->pArena);
    pFill->pArena = NULL;
  }
  if (code) {
    vError("vgId:%d, %s failed at line %d since %s, uid:%" PRId64, TD_VID(pVnode), __func__, lino, tstrerror(code),
           pTbData->uid);
  }
  return code;
}

static int32_t vnodeHandleDataWrite(SVnode *pVnode, int64_t version, SSubmitReq2 *pRequest, SSubmitRsp2 *pResponse,
                                    SSubmitSchemaCache *pSchemaCache) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numTbData = taosArrayGetSize(pRequest->aSubmitTbData);
  int8_t  hasBlob = 0;

  // Scan submit data
  for (int32_t i = 0; i < numTbData; ++i) {
    SMetaInfo      info = {0};
    SSubmitTbData *pTbData = taosArrayGet(pRequest->aSubmitTbData, i);

    if (pTbData->flags & SUBMIT_REQ_WITH_BLOB) {
      hasBlob = 1;
    }
    if (pTbData->flags & SUBMIT_REQ_ONLY_CREATE_TABLE) {
      continue;  // skip only crate table request
    }

    code = metaGetInfo(pVnode->pMeta, pTbData->uid, &info, NULL);
    if (code) {
      code = TSDB_CODE_TDB_TABLE_NOT_EXIST;
      vWarn("vgId:%d, error occurred at %s:%d since %s, version:%" PRId64 " uid:%" PRId64, TD_VID(pVnode), __FILE__,
            __LINE__, tstrerror(code), version, pTbData->uid);
      return code;
    }

    // batch meta txn: block INSERT only on PRE_CREATE (invisible tables)
    // PRE_DROP tables allow INSERT  -  snapshot isolation: table still visible until COMMIT.
    // If the txn commits (DROP finalized), this INSERT data is deleted with the table.
    // If the txn rolls back, the table and INSERT data are both preserved.
    if (metaHasPendingTxnEntries(pVnode->pMeta)) {
      void   *pTxnVal = NULL;
      int32_t txnValLen = 0;
      // Serialize with async vacuum thread which holds metaWLock while writing
      // pTxnIdx / pTbDb pages  -  without metaRLock here, a concurrent tdb page split
      // or rebalance from vacuum could leave us reading torn pager state (s106 race).
      metaRLock(pVnode->pMeta);
      int32_t getRc = tdbTbGet(pVnode->pMeta->pTxnIdx, &pTbData->uid, sizeof(pTbData->uid), &pTxnVal, &txnValLen);
      metaULock(pVnode->pMeta);
      if (getRc == 0) {
        STxnIdxVal txnVal       = *(const STxnIdxVal *)pTxnVal;
        int8_t     idxTxnStatus = txnVal.txnStatus;
        int64_t    idxTxnId     = txnVal.txnId;
        tdbFree(pTxnVal);
        if (idxTxnStatus == META_TXN_PRE_CREATE) {
          code = TSDB_CODE_TDB_TABLE_NOT_EXIST;
          vWarn("vgId:%d, INSERT blocked: table uid:%" PRId64 " is pending CREATE in txn %" PRId64
                " (invisible), version:%" PRId64,
                TD_VID(pVnode), pTbData->uid, idxTxnId, version);
          return code;
        }
      }
    }  // metaHasPendingTxnEntries

    if (info.suid != pTbData->suid) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " uid:%" PRId64 " suid:%" PRId64
             " info.suid:%" PRId64,
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), version, pTbData->uid, pTbData->suid,
             info.suid);
      return code;
    }

    // Column-format data is self-describing by column ID and type. Child identity and its
    // parent suid have already been validated, so no parent-meta lookup or sver check is needed.
    if (pTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
      continue;
    }

    if (info.suid) {
      code = metaGetInfo(pVnode->pMeta, info.suid, &info, NULL);
      if (code) {
        code = TSDB_CODE_INTERNAL_ERROR;
        vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " suid:%" PRId64, TD_VID(pVnode), __func__,
               __FILE__, __LINE__, tstrerror(code), version, info.suid);
        return code;
      }
    }

    if (pTbData->sver != info.skmVer) {
      code = TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
      addExistTableInfoIntoRes(pVnode, pRequest, pResponse, pTbData, i);
      vDebug("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " uid:%" PRId64
             " sver:%d"
             " info.skmVer:%d",
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), version, pTbData->uid, pTbData->sver,
             info.skmVer);
      return code;
    }
  }

  // Do write data
  vDebug("vgId:%d start to handle data write, version:%" PRId64, TD_VID(pVnode), version);

  for (int32_t i = 0; i < numTbData; ++i) {
    int32_t        affectedRows = 0;
    SSubmitTbData *pTbData = taosArrayGet(pRequest->aSubmitTbData, i);

    if (pTbData->flags & SUBMIT_REQ_ONLY_CREATE_TABLE) {
      continue;
    }

    if (hasBlob) {
      code = vnodeSubmitBlobData(pVnode, pTbData);
      if (code) {
        vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " uid:%" PRId64, TD_VID(pVnode), __func__,
               __FILE__, __LINE__, tstrerror(code), version, pTbData->uid);
        return code;
      }
    }

    SRecvTimeFill fill = {0};
    code = vnodeFillRecvTime(pVnode, pTbData, pSchemaCache, &fill);
    if (code) {
      return code;
    }

    code = tsdbInsertTableData(pVnode->pTsdb, version, pTbData, &affectedRows);
    vnodeFillRecvTimeRestore(pTbData, &fill);
    if (code) {
      vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " uid:%" PRId64, TD_VID(pVnode), __func__,
             __FILE__, __LINE__, tstrerror(code), version, pTbData->uid);
      return code;
    }

    code = metaUpdateChangeTimeWithLock(pVnode->pMeta, pTbData->uid, pTbData->ctimeMs);
    if (code) {
      vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " uid:%" PRId64, TD_VID(pVnode), __func__,
             __FILE__, __LINE__, tstrerror(code), version, pTbData->uid);
      return code;
    }
    pResponse->affectedRows += affectedRows;
  }

  vDebug("vgId:%d, handle data write done, version:%" PRId64 ", affectedRows:%d", TD_VID(pVnode), version,
         pResponse->affectedRows);
  return code;
}

static int32_t vnodeScanColumnData(SVnode *pVnode, SSubmitTbData *pTbData, TSKEY minKey, TSKEY maxKey) {
  int32_t code = 0;

  int32_t   numCols = taosArrayGetSize(pTbData->aCol);
  SColData *aColData = (SColData *)TARRAY_DATA(pTbData->aCol);

  if (numCols <= 0) {
    code = TSDB_CODE_INVALID_MSG;
    vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " numCols:%d", TD_VID(pVnode), __func__,
           __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, numCols);
    return code;
  }

  if (aColData[0].cid != PRIMARYKEY_TIMESTAMP_COL_ID || aColData[0].type != TSDB_DATA_TYPE_TIMESTAMP ||
      aColData[0].nVal <= 0) {
    code = TSDB_CODE_INVALID_MSG;
    vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64
           " first column is not primary key timestamp, cid:%d type:%d nVal:%d",
           TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, aColData[0].cid,
           aColData[0].type, aColData[0].nVal);
    return code;
  }

  if (aColData[0].nData != aColData[0].nVal * sizeof(int64_t)) {
    code = TSDB_CODE_INVALID_MSG;
    vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64
           " first column data length:%d is not equal to nVal:%d * bytes of type:%d flag:%" PRIi8,
           TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid,
           aColData[0].nData, aColData[0].nVal, aColData[0].type, aColData[0].flag);
    return code;
  }

  // A column-format submit may flag at most TD_MAX_PK_COLS columns (besides the timestamp) as primary keys.
  int32_t numKeyCols = 0;
  for (int32_t i = 1; i < numCols; ++i) {
    if (aColData[i].nVal != aColData[0].nVal) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64
             " column cid:%d type:%d nVal:%d is not equal to primary key timestamp nVal:%d",
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid,
             aColData[i].cid, aColData[i].type, aColData[i].nVal, aColData[0].nVal);
      return code;
    }

    if ((aColData[i].cflag & COL_IS_KEY) && (++numKeyCols > TD_MAX_PK_COLS)) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " more than %d primary key columns",
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid,
             TD_MAX_PK_COLS);
      return code;
    }
  }

  SRowKey *pLastKey = NULL;
  SRowKey  lastKey = {0};
  for (int32_t i = 0; i < aColData[0].nVal; ++i) {
    SRowKey key = {0};

    tColDataArrGetRowKey(aColData, numCols, i, &key);

    if (key.ts < minKey || key.ts > maxKey) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " row[%d] key:%" PRId64
             " is out of range [%" PRId64 ", %" PRId64 "]",
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, i, key.ts,
             minKey, maxKey);
      return code;
    }

    if (pLastKey && tRowKeyCompare(pLastKey, &key) >= 0) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " row[%d] key:%" PRId64
             " is not in order, lastKey:%" PRId64,
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, i, key.ts,
             pLastKey->ts);
      return code;
    } else if (pLastKey == NULL) {
      pLastKey = &lastKey;
    }

    *pLastKey = key;
  }

  return code;
}

static int32_t vnodeScanSubmitRowDataImpl(SVnode *pVnode, SSubmitTbData *pTbData, STSchema *pTSchema, TSKEY minKey,
                                          TSKEY maxKey) {
  int32_t code = 0;

  int32_t numRows = taosArrayGetSize(pTbData->aRowP);
  SRow  **aRow = (SRow **)TARRAY_DATA(pTbData->aRowP);

  if (numRows <= 0 && (pTbData->flags & SUBMIT_REQ_ONLY_CREATE_TABLE) == 0) {
    code = TSDB_CODE_INVALID_MSG;
    vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " numRows:%d", TD_VID(pVnode), __func__,
           __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, numRows);
    return code;
  }

  SRowKey *pLastKey = NULL;
  SRowKey  lastKey = {0};
  for (int32_t i = 0; i < numRows; ++i) {
    SRow *pRow = aRow[i];
    if (pTSchema != NULL && pTSchema->version == pRow->sver) {
      code = tRowValidate(pRow, pTSchema, pTbData->pBlobSet != NULL);
      if (code) {
        vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " row[%d] is malformed", TD_VID(pVnode),
               __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, i);
        return code;
      }
    }
    if (pRow->sver != pTbData->sver) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " row[%d] sver:%d pTbData->sver:%d",
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, i, pRow->sver,
             pTbData->sver);
      return code;
    }

    SRowKey key = {0};
    tRowGetKey(pRow, &key);
    if (key.ts < minKey || key.ts > maxKey) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " row[%d] key:%" PRId64
             " is out of range [%" PRId64 ", %" PRId64 "]",
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, i, key.ts,
             minKey, maxKey);
      return code;
    }

    if (pLastKey && tRowKeyCompare(pLastKey, &key) >= 0) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%d uid:%" PRId64 " row[%d] key:%" PRId64
             " is not in order, lastKey:%" PRId64,
             TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code), pTbData->sver, pTbData->uid, i, key.ts,
             pLastKey->ts);
      return code;
    } else if (pLastKey == NULL) {
      pLastKey = &lastKey;
    }

    *pLastKey = key;
  }

  return code;
}

// Rows are validated only against the schema version the write path accepts: the current one of an existing table, or
// the one in the create request of a normal table that does not exist yet. A table that exists ignores its create
// request (a stream writing into a pre-created table sends one with its own column list and version 1). Otherwise
// *ppTSchema is left NULL and the rows are not validated here, on purpose: vnodeHandleDataWrite rejects every such
// request before tsdbInsertTableData reads a row field, with the codes the clients act on - TSDB_CODE_TDB_TABLE_NOT_EXIST
// (drop the cached table meta and retry) and TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER (refresh it and retry) - or
// TSDB_CODE_INVALID_MSG when suid or the row sver contradict the request. Rows of a stale sver may well not fit the
// schema of that old version either (they can carry columns added later), so validating them, or failing here with
// TSDB_CODE_INVALID_MSG, would turn those two retryable cases into hard errors.
static int32_t vnodeGetSubmitSchema(SVnode *pVnode, SSubmitTbData *pTbData, SSubmitSchemaCache *pCache,
                                    STSchema **ppTSchema) {
  if (ppTSchema == NULL) return TSDB_CODE_INVALID_PARA;
  *ppTSchema = NULL;
  if (pVnode == NULL || pTbData == NULL || pCache == NULL) return TSDB_CODE_INVALID_PARA;
  if (taosArrayGetSize(pTbData->aRowP) <= 0) return 0;

  int32_t code = vnodeSubmitSchemaCacheSeek(pVnode, pTbData, pCache);
  if (code) return code;
  if (pCache->exists) {
    if (pCache->skmVer != pTbData->sver) return 0;  // stale rows, rejected as such by vnodeHandleDataWrite
    code = vnodeSubmitSchemaCacheLoad(pVnode, pTbData, pCache);
    // a missing schema leaves the rows unvalidated here, the write path reports it; a failed copy is a hard error
    if (code == TSDB_CODE_OUT_OF_MEMORY) return code;
    // rows are validated before the hidden column is filled, so validate them against the user view of the schema
    *ppTSchema = vnodeSubmitSchemaCacheUser(pCache);
    return 0;
  }

  // a normal table created by this very request has no meta entry yet, its schema travels in the create request
  SVCreateTbReq *pCreate = pTbData->pCreateTbReq;
  if (pTbData->suid == 0 && pCreate != NULL && pCreate->type == TSDB_NORMAL_TABLE &&
      pCreate->ntb.schemaRow.pSchema != NULL && pCreate->ntb.schemaRow.nCols > 0 &&
      pCreate->ntb.schemaRow.version == pTbData->sver) {
    // the schema comes from the wire: tBuildTSchema indexes TYPE_BYTES[] with every column type
    for (int32_t i = 0; i < pCreate->ntb.schemaRow.nCols; i++) {
      int8_t type = pCreate->ntb.schemaRow.pSchema[i].type;
      if (IS_INVALID_TYPE(type) || type == TSDB_DATA_TYPE_NULL) {
        return TSDB_CODE_INVALID_MSG;
      }
    }
    // not cached: owned by the caller
    *ppTSchema = tBuildTSchema(pCreate->ntb.schemaRow.pSchema, pCreate->ntb.schemaRow.nCols,
                               pCreate->ntb.schemaRow.version);
    if (*ppTSchema == NULL) return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }
  return 0;
}

// A missing, changing or unsupported binding disables filtering. In particular,
// never create a table or accept a different UID/schema just to discard its rows.
static STSchema *vnodeBoundOutputSchema(SVnode *vnode, const SSubmitTbData *data) {
  SMetaReader reader = {0};
  STSchema *schema = NULL;
  metaRLock(vnode->pMeta);
  metaReaderDoInit(&reader, vnode->pMeta, META_READER_NOLOCK, 0);
  if (metaHasPendingTxnEntries(vnode->pMeta)) goto _end;
  if (metaReaderGetTableEntryByUid(&reader, data->uid) != 0 ||
      reader.me.type != TSDB_CHILD_TABLE || reader.me.txnId != 0 ||
      reader.me.ctbEntry.suid != data->suid) goto _end;
  metaReaderClear(&reader);
  metaReaderDoInit(&reader, vnode->pMeta, META_READER_NOLOCK, 0);
  if (metaReaderGetTableEntryByUid(&reader, data->suid) != 0 ||
      reader.me.type != TSDB_SUPER_TABLE || reader.me.txnId != 0) goto _end;
  const SSchemaWrapper *row = &reader.me.stbEntry.schemaRow;
  if (row->version != data->sver || row->nCols <= 0 ||
      HAS_RECV_TIME_COL(row->pSchema, row->nCols)) goto _end;
  schema = tBuildTSchema(row->pSchema, row->nCols, row->version);
_end:
  metaReaderClear(&reader);
  metaULock(vnode->pMeta);
  return schema;
}

// Only the leader's admitted payload is changed. WAL, replay and subscriptions
// see an ordinary submit containing exactly the retained rows, with no new flags.
static int32_t vnodeEncodeBoundStreamOutput(SRpcMsg *msg, SSubmitReq2 *req) {
  int32_t len = 0;
  int32_t code = 0;
  tEncodeSize(tEncodeSubmitReq, req, len, code);
  if (code != 0) return code;
  if (len > INT32_MAX - (int32_t)sizeof(SSubmitReq2Msg)) return TSDB_CODE_INVALID_MSG;
  int32_t total = len + sizeof(SSubmitReq2Msg);
  SSubmitReq2Msg *wire = rpcMallocCont(total);
  if (wire == NULL) return terrno;
  wire->header = ((SSubmitReq2Msg *)msg->pCont)->header;
  wire->header.contLen = total;
  wire->version = htobe64(1);
  SEncoder encoder = {0};
  tEncoderInit(&encoder, wire->data, len);
  code = tEncodeSubmitReq(&encoder, req);
  tEncoderClear(&encoder);
  if (code != 0) {
    rpcFreeCont(wire);
    return code;
  }
  rpcFreeCont(msg->pCont);
  msg->pCont = wire;
  msg->contLen = total;
  return 0;
}

static int32_t vnodeFilterBoundStreamOutput(SVnode *vnode, SRpcMsg *msg,
                                            int64_t cutoff, int8_t precision) {
  SDecoder decoder = {0};
  SSubmitReq2 req = {0};
  STSchema *schema = NULL;
  tDecoderInit(&decoder, POINTER_SHIFT(msg->pCont, sizeof(SSubmitReq2Msg)),
               msg->contLen - sizeof(SSubmitReq2Msg));
  int32_t code = tDecodeSubmitReq(&decoder, &req, NULL);
  if (code != 0) goto _end;
  if (taosArrayGetSize(req.aSubmitTbData) != 1) goto _normal;
  SSubmitTbData *data = taosArrayGet(req.aSubmitTbData, 0);
  if (data->flags != SUBMIT_REQ_SCHEMA_RES || data->pCreateTbReq != NULL ||
      data->pBlobSet != NULL || data->uid == 0 || data->suid == 0 ||
      taosArrayGetSize(data->aRowP) == 0) goto _normal;
  SRow *first = taosArrayGetP(data->aRowP, 0);
  // No expired prefix: ordinary preprocessing/apply owns validation. Do not
  // acquire metadata or validate the entire row structure a second time.
  if (taosGetInt64Aligned(&first->ts) >= cutoff) goto _normal;
  schema = vnodeBoundOutputSchema(vnode, data);
  if (schema == NULL) goto _normal;
  // Validate every row, including rows about to be discarded. Never turn a
  // malformed row, future timestamp or duplicate key into a successful no-op.
  code = vnodeScanSubmitRowDataImpl(vnode, data, schema, INT64_MIN, INT64_MAX);
  if (code != 0) goto _end;
  SRow *last = taosArrayGetP(data->aRowP, taosArrayGetSize(data->aRowP) - 1);
  if (taosGetInt64Aligned(&last->ts) > tsMaxKeyByPrecision[precision]) {
    code = TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE;
    goto _end;
  }
  int32_t count = taosArrayGetSize(data->aRowP);
  int32_t expired = 0;
  while (expired < count) {
    SRow *row = taosArrayGetP(data->aRowP, expired);
    if (taosGetInt64Aligned(&row->ts) >= cutoff) break;
    ++expired;
  }
  if (expired == 0) goto _normal;
  int64_t uid = data->uid;
  if (expired == count) {
    tDestroySubmitTbData(data, TSDB_MSG_FLG_DECODE);
    taosArrayClear(req.aSubmitTbData);
  } else {
    memmove(data->aRowP->pData, (SRow **)data->aRowP->pData + expired,
            (count - expired) * sizeof(SRow *));
    data->aRowP->size = count - expired;
  }
  code = vnodeEncodeBoundStreamOutput(msg, &req);
  if (code == 0) {
    vWarn("vgId:%d, stream output expired rows:%d retained:%d uid:%" PRId64
          " cutoff:%" PRId64 " precision:%d", TD_VID(vnode), expired,
          count - expired, uid, cutoff, precision);
  }
  goto _end;
_normal:
  ((SSubmitReq2Msg *)msg->pCont)->version = htobe64(1);
_end:
  taosMemoryFree(schema);
  tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
  tDecoderClear(&decoder);
  return code;
}

static int32_t vnodeScanSubmitRowData(SVnode *pVnode, SSubmitTbData *pTbData, SSubmitSchemaCache *pCache, TSKEY minKey,
                                      TSKEY maxKey) {
  // Structural validation of every row against its schema (tRowValidate)
  STSchema *pTSchema = NULL;
  int32_t   code = vnodeGetSubmitSchema(pVnode, pTbData, pCache, &pTSchema);
  if (code) {
    vError("vgId:%d, %s failed since the create request has an invalid schema, uid:%" PRId64, TD_VID(pVnode),
           __func__, pTbData->uid);
    return code;
  }

  code = vnodeScanSubmitRowDataImpl(pVnode, pTbData, pTSchema, minKey, maxKey);
  if (pTSchema != pCache->pFull && pTSchema != pCache->pUser) {
    taosMemoryFree(pTSchema);  // built from the create request, not owned by the cache
  }
  return code;
}

static int32_t vnodeScanSubmitReq(SVnode *pVnode, int64_t version, SSubmitReq2 *pRequest, SSubmitRsp2 *pResponse,
                                  SSubmitSchemaCache *pSchemaCache) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t numTbData = taosArrayGetSize(pRequest->aSubmitTbData);

  TSKEY now = taosGetTimestamp(pVnode->config.tsdbCfg.precision);
  TSKEY minKey = now - tsTickPerMin[pVnode->config.tsdbCfg.precision] * pVnode->config.tsdbCfg.keep2;
  TSKEY maxKey = tsMaxKeyByPrecision[pVnode->config.tsdbCfg.precision];
  for (int32_t i = 0; i < numTbData; i++) {
    SSubmitTbData *pTbData = taosArrayGet(pRequest->aSubmitTbData, i);

    if (pTbData->pCreateTbReq && pTbData->pCreateTbReq->uid == 0) {
      code = TSDB_CODE_INVALID_MSG;
      vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
             tstrerror(code), version);
      goto _exit;
    }

    if (pTbData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
      code = vnodeScanColumnData(pVnode, pTbData, minKey, maxKey);
      if (code) {
        vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " uid:%" PRId64, TD_VID(pVnode), __func__,
               __FILE__, __LINE__, tstrerror(code), version, pTbData->uid);
        goto _exit;
      }
    } else {
      code = vnodeScanSubmitRowData(pVnode, pTbData, pSchemaCache, minKey, maxKey);
      if (code) {
        vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " uid:%" PRId64, TD_VID(pVnode), __func__,
               __FILE__, __LINE__, tstrerror(code), version, pTbData->uid);
        goto _exit;
      }
    }
  }

_exit:
  return code;
}

static int32_t vnodeDecodeAuditRecord(const SJson *pJson, void *pObj) {
  SAuditRecord *record = (SAuditRecord *)pObj;
  int32_t       code = 0;

  tjsonGetNumberValue(pJson, "timestamp", record->curTime, code);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  code = tjsonGetStringValue2(pJson, "cluster_id", record->strClusterId, TSDB_CLUSTER_ID_LEN);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  code = tjsonGetStringValue2(pJson, "client_add", record->clientAddress, AUDIT_CLIENT_ADD_LEN);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  code = tjsonGetStringValue2(pJson, "user", record->user, TSDB_USER_LEN);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  code = tjsonGetStringValue2(pJson, "operation", record->operation, AUDIT_OPERATION_LEN);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  code = tjsonGetStringValue2(pJson, "db", record->target1, TSDB_DB_NAME_LEN);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  code = tjsonGetStringValue2(pJson, "resource", record->target2, TSDB_STREAM_NAME_LEN);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  record->detail = (char *)tjsonGetStringPointer(pJson, "details");
  if (record->detail == NULL) return TSDB_CODE_INVALID_JSON_FORMAT;
  code = tjsonGetDoubleValue(pJson, "duration", &record->duration);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  tjsonGetNumberValue(pJson, "affected_rows", record->affectedRows, code);
  if (code < 0) return TSDB_CODE_INVALID_JSON_FORMAT;

  return 0;
}

static int32_t vnodeBuildCreateTbReq(SVCreateTbReq *pTbReq, const char *tname, STag *pTag, int64_t suid,
                                     const char *sname, SArray *tagName, uint8_t tagNum, int32_t ttl) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (tname == NULL || sname == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  pTbReq->name = taosStrdup(tname);
  if (!pTbReq->name) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  pTbReq->ctb.stbName = taosStrdup(sname);
  if (!pTbReq->ctb.stbName) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  pTbReq->type = TD_CHILD_TABLE;
  pTbReq->ctb.suid = suid;
  pTbReq->ctb.tagNum = tagNum;
  pTbReq->ttl = ttl;
  pTbReq->commentLen = -1;
  pTbReq->ctb.tagName = tagName;
  pTbReq->ctb.pTag = (uint8_t *)pTag;

  return code;
_exit:
  if (code != 0) {
    if (pTbReq->name != NULL) {
      taosMemoryFreeClear(pTbReq->name);
    }
    if (pTbReq->ctb.stbName != NULL) {
      taosMemoryFreeClear(pTbReq->ctb.stbName);
    }
    vError("failed to build create tb at %d since %s", lino, tstrerror(code));
  }
  return code;
}

static int32_t vnodePrepareCreateTb(SVCreateTbReq *pTbReq, char *tbName, int64_t suid, SSchemaWrapper *pTagSchema,
                                    SAuditRecord *record) {
  int32_t code = 0;
  int32_t lino = 0;

  SArray *TagNames = NULL;
  SArray *pTagVals = NULL;
  STag   *pTag = NULL;

  SSchema *tSchema = &pTagSchema->pSchema[0];
  vTrace("schema name:%s", tSchema->name);

  TagNames = taosArrayInit(1, TSDB_COL_NAME_LEN);
  if (!TagNames) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  if (NULL == taosArrayPush(TagNames, tSchema->name)) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  STagVal tv = (STagVal){.cid = tSchema->colId,
                         .type = tSchema->type,
                         .nData = strlen(record->strClusterId),
                         .pData = record->strClusterId};  // address copy, no value
  if ((pTagVals = taosArrayInit(1, sizeof(STagVal))) == NULL) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }
  if (NULL == taosArrayPush(pTagVals, &tv)) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  // version hardcode to 1 according to other module
  code = tTagNew(pTagVals, 1, false, &pTag);
  if (code != TSDB_CODE_SUCCESS) {
    vError("failed to create tag, error:%s", tstrerror(code));
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  code = vnodeBuildCreateTbReq(pTbReq, tbName, pTag, suid, AUDIT_STABLE_NAME, TagNames, pTagSchema->nCols,
                               TSDB_DEFAULT_TABLE_TTL);
_exit:
  if (code != 0) {
    vError("failed to prepare create tb at %d since %s", lino, tstrerror(code));
    if (TagNames != NULL) {
      taosArrayDestroy(TagNames);
      TagNames = NULL;
      pTbReq->ctb.tagName = NULL;
    }
    if (pTag != NULL) {
      tTagFree(pTag);
      pTag = NULL;
      pTbReq->ctb.pTag = NULL;
    }
  }

  if (pTagVals != NULL) {
    taosArrayDestroy(pTagVals);
    pTagVals = NULL;
  }

  return code;
}

static SArray *vnodePrepareRow(SVnode *pVnode, STSchema *pSchema, SAuditRecord *record) {
  int32_t code = 0;
  int32_t lino = 0;

  SArray *aRows = NULL;
  SArray *pVals = NULL;
  SRow   *pRow = NULL;

  if (!(aRows = taosArrayInit(1, sizeof(SRow *)))) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  if ((pVals = taosArrayInit(1, sizeof(SColVal))) == NULL) {
    code = terrno;
    goto _exit;
  }

  for (int32_t k = 0; k < pSchema->numOfCols; ++k) {
    const STColumn *pCol = &pSchema->columns[k];
    vTrace("vgId:%d, schema column id:%d, type:%d", TD_VID(pVnode), pCol->colId, pCol->type);

    // colId is consistent with audit_columns in mndStb.c
    void *data = NULL;
    if (pCol->colId == 1) {
      data = &record->curTime;
    } else if (pCol->colId == 2) {
      data = record->detail;
    } else if (pCol->colId == 3) {
      data = record->user;
    } else if (pCol->colId == 4) {
      data = record->operation;
    } else if (pCol->colId == 5) {
      data = record->target1;
    } else if (pCol->colId == 6) {
      data = record->target2;
    } else if (pCol->colId == 7) {
      data = record->clientAddress;
    } else if (pCol->colId == 8) {
      data = &record->duration;
    } else if (pCol->colId == 9) {
      data = &record->affectedRows;
    } else {
      vError("the column id %" PRIi16 " is not defined in audit record table", pCol->colId);
      code = TSDB_CODE_APP_ERROR;
      TAOS_CHECK_GOTO(code, &lino, _exit);
    }

    switch (pCol->type) {
      case TSDB_DATA_TYPE_NCHAR:
      case TSDB_DATA_TYPE_VARBINARY:
      case TSDB_DATA_TYPE_VARCHAR: {
        // if (colDataIsNull_s(pColInfoData, j)) {
        //   SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);
        //   if (NULL == taosArrayPush(pVals, &cv)) {
        //     goto _end;
        //   }
        // } else {
        char   *str = data;
        int32_t len = strlen(str);
        vTrace("set svalue id:%d %s, len:%d, bytes:%d", pCol->colId, str, len, pCol->bytes);
        if (len > pCol->bytes - VARSTR_HEADER_SIZE) {
          vWarn("vgId:%d, audit record string field with colId %d is too long, truncated from %d to %d bytes",
                TD_VID(pVnode), pCol->colId, len, (int32_t)(pCol->bytes - VARSTR_HEADER_SIZE));
          len = pCol->bytes - VARSTR_HEADER_SIZE;
        }
        SValue sv = {0};
        sv.type = pCol->type;
        sv.nData = len;
        sv.pData = str;
        SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
        if (NULL == taosArrayPush(pVals, &cv)) {
          code = terrno;
          TAOS_CHECK_GOTO(code, &lino, _exit);
        }
        //}
        break;
      }
      case TSDB_DATA_TYPE_BLOB:
      case TSDB_DATA_TYPE_MEDIUMBLOB:
      case TSDB_DATA_TYPE_JSON: {
        vError("the column type %" PRIi16 " is defined but not implemented yet", pCol->type);
        code = TSDB_CODE_APP_ERROR;
        TAOS_CHECK_GOTO(code, &lino, _exit);
        break;
      }
      default: {
        /*
          if (colDataIsNull_s(pColInfoData, j)) {
            if (PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId) {
              qError("Primary timestamp column should not be null");
              terrno = TSDB_CODE_PAR_INCORRECT_TIMESTAMP_VAL;
              goto _end;
            }

            SColVal cv = COL_VAL_NULL(pCol->colId, pCol->type);  // should use pCol->type
            if (NULL == taosArrayPush(pVals, &cv)) {
              goto _end;
            }
          } else {
           */
        SValue sv = {0};
        sv.type = pCol->type;
        valueSetDatum(&sv, sv.type, data, pCol->bytes);
        SColVal cv = COL_VAL_VALUE(pCol->colId, sv);
        if (NULL == taosArrayPush(pVals, &cv)) {
          code = terrno;
          TAOS_CHECK_GOTO(code, &lino, _exit);
        }
        //}
        break;
      }
    }
  }

  SRowBuildScanInfo sinfo = {0};
  if ((code = tRowBuild(pVals, pSchema, &pRow, &sinfo)) < 0) {
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }
  if (NULL == taosArrayPush(aRows, &pRow)) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }
  taosArrayDestroy(pVals);
  pVals = NULL;

_exit:
  if (code != 0) {
    vError("vgId:%d, failed to prepare row at:%d since %s", TD_VID(pVnode), lino, tstrerror(code));
    taosArrayDestroy(pVals);
    tRowDestroy(pRow);
    taosArrayDestroy(aRows);
    terrno = code;
    aRows = NULL;
  }
  return aRows;
}

static SArray *vnodePrepareSubmitTb(SVnode *pVnode, SAuditRecord *record, STSchema *pSchema, SSchemaWrapper *pTagSchema,
                                    int64_t suid) {
  int32_t code = 0;
  int32_t lino = 0;

  SArray *aSubmitTbData = NULL;
  SSubmitTbData tbData = {0};

  if (!(aSubmitTbData = taosArrayInit(1, sizeof(SSubmitTbData)))) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  char tbName[TSDB_TABLE_NAME_LEN] = {0};
  (void)tsnprintf(tbName, TSDB_TABLE_NAME_LEN, "t_operations_%s", record->strClusterId);

  SMetaReader merTb = {0};
  metaReaderDoInit(&merTb, pVnode->pMeta, META_READER_LOCK, 0);
  if ((code = metaGetTableEntryByName(&merTb, tbName)) == 0) {
    vTrace("vgId:%d, get table entry, table:%s uid:%" PRId64 ", suid:% " PRId64 ", version:%" PRId64 ", api:%p",
           TD_VID(pVnode), tbName, merTb.me.uid, merTb.me.ctbEntry.suid, merTb.me.version, merTb.pAPI);
    tbData.uid = merTb.me.uid;
    metaReaderClear(&merTb);
  } else if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
    vTrace("vgId:%d, %s table does not exist", TD_VID(pVnode), tbName);

    tbData.uid = tGenIdPI64();
    tbData.flags |= SUBMIT_REQ_AUTO_CREATE_TABLE;

    tbData.pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));

    if (tbData.pCreateTbReq == NULL) {
      code = terrno;
      metaReaderClear(&merTb);
      TAOS_CHECK_GOTO(code, &lino, _exit);
    }

    tbData.pCreateTbReq->uid = tbData.uid;
    tbData.pCreateTbReq->btime = taosGetTimestampMs();

    code = vnodePrepareCreateTb(tbData.pCreateTbReq, tbName, suid, pTagSchema, record);

    metaReaderClear(&merTb);
    TAOS_CHECK_GOTO(code, &lino, _exit);
  } else {
    metaReaderClear(&merTb);
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  tbData.suid = suid;
  tbData.sver = pSchema->version;

  tbData.aRowP = vnodePrepareRow(pVnode, pSchema, record);
  if (tbData.aRowP == NULL) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  if (NULL == taosArrayPush(aSubmitTbData, &tbData)) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

_exit:
  if (code != 0) {
    vError("vgId:%d, failed to prepare submitTb at:%d since %s", TD_VID(pVnode), lino, tstrerror(code));
    tDestroySubmitTbData(&tbData, TSDB_MSG_FLG_ENCODE);
    if (aSubmitTbData != NULL) {
      taosArrayDestroy(aSubmitTbData);
    }
    terrno = code;
    aSubmitTbData = NULL;
  }
  return aSubmitTbData;
}

static int32_t vnodeSaveOneAuditRecord(SVnode *pVnode, int64_t ver, SJson *pJson, SSchemaWrapper *pTagSchema,
                                       int64_t suid, STSchema *pSchema, SRpcMsg *pOriginalMsg) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = 0;

  SAuditRecord record = {0};
  SSubmitReq2 *pSubmitReq = NULL;
  SSubmitRsp2 *pSubmitRsp = &(SSubmitRsp2){0};
  SSubmitSchemaCache schemaCache = {0};

  TAOS_CHECK_GOTO(vnodeDecodeAuditRecord(pJson, &record), &lino, _exit);

  vTrace("vgId:%d, start to audit operation:%s", TD_VID(pVnode), record.operation);

  if (!(pSubmitReq = taosMemoryCalloc(1, sizeof(SSubmitReq2)))) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  pSubmitReq->aSubmitTbData = vnodePrepareSubmitTb(pVnode, &record, pSchema, pTagSchema, suid);
  if (pSubmitReq->aSubmitTbData == NULL) {
    code = terrno;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  vTrace("vgId:%d, going to create table", TD_VID(pVnode));
  code = vnodeHandleAutoCreateTable(pVnode, ver, pSubmitReq, pSubmitRsp);
  if (code) {
    vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
           tstrerror(code), ver);
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  vTrace("vgId:%d, going to data write", TD_VID(pVnode));
  code = vnodeHandleDataWrite(pVnode, ver, pSubmitReq, pSubmitRsp, &schemaCache);
  if (code) {
    vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
           tstrerror(code), ver);
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  vTrace("vgId:%d, affectedRow:%d", TD_VID(pVnode), pSubmitRsp->affectedRows);

_exit:
  if (code != 0)
    vError("vgId:%d, failed to save one AuditRecord at line:%d, since %s", TD_VID(pVnode), lino, tstrerror(code));

  // update statistics
  (void)atomic_add_fetch_64(&pVnode->statis.nInsert, pSubmitRsp->affectedRows);
  (void)atomic_add_fetch_64(&pVnode->statis.nBatchInsert, 1);
  if (code == 0) {
    (void)atomic_add_fetch_64(&pVnode->statis.nInsertSuccess, pSubmitRsp->affectedRows);
    (void)atomic_add_fetch_64(&pVnode->statis.nBatchInsertSuccess, 1);
  }

  // update metrics
  METRICS_UPDATE(pVnode->writeMetrics.total_requests, METRIC_LEVEL_LOW, 1);
  METRICS_UPDATE(pVnode->writeMetrics.total_rows, METRIC_LEVEL_HIGH, pSubmitRsp->affectedRows);
  // METRICS_UPDATE(pVnode->writeMetrics.total_bytes, METRIC_LEVEL_LOW, pMsg->header.contLen);

  if (code == 0 && tsEnableMonitor && tsMonitorFqdn[0] != 0 && tsMonitorPort != 0 && pSubmitRsp->affectedRows > 0 &&
      strlen(RPC_MSG_USER(pOriginalMsg)) > 0 && tsInsertCounter != NULL) {
    const char *sample_labels[] = {VNODE_METRIC_TAG_VALUE_INSERT_AFFECTED_ROWS,
                                   pVnode->monitor.strClusterId,
                                   pVnode->monitor.strDnodeId,
                                   tsLocalEp,
                                   pVnode->monitor.strVgId,
                                   RPC_MSG_USER(pOriginalMsg),
                                   "Success"};
    int         tv = taos_counter_add(tsInsertCounter, pSubmitRsp->affectedRows, sample_labels);
    if (tv != 0) vError("vgId:%d, failed to taos counter add since return is %d", TD_VID(pVnode), tv);
  }

  // clear
  vnodeSubmitSchemaCacheClear(&schemaCache);
  if (pSubmitReq != NULL) {
    tDestroySubmitReq(pSubmitReq, TSDB_MSG_FLG_ENCODE);
    taosMemoryFree(pSubmitReq);
  }
  if (pSubmitRsp != NULL) {
    tDestroySSubmitRsp2(pSubmitRsp, TSDB_MSG_FLG_ENCODE);
  }

  return code;
}

static int32_t vnodeProcessAuditRecordReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pOriginalMsg) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = 0;

  SVAuditRecordReq req = {0};
  if (tDeserializeSVAuditRecordReq(pReq, len, &req) != 0) {
    vError("vgId:%d, failed to deserialize SVAuditRecordReq", TD_VID(pVnode));
    code = TSDB_CODE_INVALID_MSG;
    return code;
  }

  vTrace("vgId:%d, start to process AuditRecord Req", TD_VID(pVnode));

  SJson          *pJson = NULL;
  STSchema       *pSchema = NULL;
  SSchemaWrapper *pTagSchema = NULL;
  int64_t         suid = 0;

  pJson = tjsonParse(req.data);
  if (pJson == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  SMetaReader merStb = {0};
  metaReaderDoInit(&merStb, pVnode->pMeta, META_READER_LOCK, 0);
  code = metaGetTableEntryByName(&merStb, AUDIT_STABLE_NAME);
  if (code != 0) {
    metaReaderClear(&merStb);
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }
  vTrace("vgId:%d, get audit stable entry, uid:%" PRId64 ", suid:% " PRId64 ", version:%" PRId64 ", api:%p",
         TD_VID(pVnode), merStb.me.uid, merStb.me.ctbEntry.suid, merStb.me.version, merStb.pAPI);

  // Avoid a deadlock: META_READER_LOCK initializes merStb while holding the meta read lock, which is
  // released only by metaReaderClear. vnodeGetTableSchema creates another locked SMetaReader and, on a
  // cache miss, metaGetInfo upgrades its read lock to refresh the cache. If merStb still holds the outer
  // read lock in this thread, the write-lock request can never succeed because pthread_rwlock is not reentrant.
  // Only the supertable uid is needed here, so release merStb's read lock immediately to avoid lock nesting.
  int64_t stbUid = merStb.me.uid;
  metaReaderClear(&merStb);  // Release the meta read lock before vnodeGetTableSchema to avoid lock nesting.
  vTrace("vgId:%d, released audit stable meta reader lock before schema lookup, stbUid:%" PRId64, TD_VID(pVnode),
         stbUid);

  code = vnodeGetTableSchema(pVnode, stbUid, &pSchema, &suid, &pTagSchema);
  if (code != 0) {
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }
  vTrace("vgId:%d, get audit stable schema, version:%d, suid:%" PRId64, TD_VID(pVnode), pSchema->version, suid);
  // pSchema pTagSchema can be cached in the future

  SJson *pRecords = tjsonGetObjectItem(pJson, "records");
  if (pRecords == NULL) {
    TAOS_CHECK_GOTO(vnodeSaveOneAuditRecord(pVnode, ver, pJson, pTagSchema, suid, pSchema, pOriginalMsg), &lino, _exit);
  } else {
    int32_t size = tjsonGetArraySize(pRecords);
    vTrace("%d items in records", size);
    for (int32_t i = 0; i < size; ++i) {
      SJson *pRecord = tjsonGetArrayItem(pRecords, i);
      if (pRecord == NULL) {
        vError("vgId:%d, failed to get array item %d", TD_VID(pVnode), i);
        code = TSDB_CODE_INVALID_JSON_FORMAT;
        TAOS_CHECK_GOTO(code, &lino, _exit);
      }
      TAOS_CHECK_GOTO(vnodeSaveOneAuditRecord(pVnode, ver, pRecord, pTagSchema, suid, pSchema, pOriginalMsg), &lino,
                      _exit);
    }
  }

_exit:
  if (code != 0)
    vError("vgId:%d, failed to process AuditRecordReq at line:%d, since %s", TD_VID(pVnode), lino, tstrerror(code));

  // clear
  if (pSchema) taosMemoryFree(pSchema);
  if (pTagSchema) {
    taosMemoryFreeClear(pTagSchema->pSchema);
    taosMemoryFree(pTagSchema);
  }
  if (pJson != NULL) {
    cJSON_Delete(pJson);
    pJson = NULL;
  }
  tFreeSVAuditRecordReq(&req);

  return code;
}

static int32_t vnodeProcessSubmitReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                     SRpcMsg *pOriginalMsg) {
  int32_t code = 0;
  int32_t lino = 0;
  terrno = 0;

  SSubmitReq2 *pSubmitReq = &(SSubmitReq2){0};
  SSubmitRsp2 *pSubmitRsp = &(SSubmitRsp2){0};
  SSubmitSchemaCache schemaCache = {0};  // shared by the scan and the write phase
  int32_t      ret;
  SEncoder     ec = {0};

  pRsp->code = TSDB_CODE_SUCCESS;

  void           *pAllocMsg = NULL;
  SSubmitReq2Msg *pMsg = (SSubmitReq2Msg *)pReq;
  SDecoder        dc = {0};
  int64_t         msgVersion = 1;
  // the body may come from the raft log without preprocessing: validate the header before use
  if (pReq == NULL || len < (int32_t)sizeof(SSubmitReq2Msg)) {
    code = TSDB_CODE_INVALID_MSG;
    TSDB_CHECK_CODE(code, lino, _exit);
  }
  msgVersion = taosHton64(pMsg->version);
  if (0 == msgVersion) {
    // legacy layout: the embedded total length must be consistent with the received length
    int32_t legacyLen = (int32_t)ntohl(((SSubmitReq *)pMsg)->length);
    if (len < (int32_t)sizeof(SSubmitReq) || legacyLen < (int32_t)sizeof(SSubmitReq) || legacyLen > len) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    code = vnodeSubmitReqConvertToSubmitReq2(pVnode, (SSubmitReq *)pMsg, pSubmitReq);
    if (TSDB_CODE_SUCCESS == code) {
      code = vnodeRebuildSubmitReqMsg(pSubmitReq, &pReq);
    }
    if (TSDB_CODE_SUCCESS == code) {
      pAllocMsg = pReq;
    }
    TSDB_CHECK_CODE(code, lino, _exit);
  } else {
    // decode
    pReq = POINTER_SHIFT(pReq, sizeof(SSubmitReq2Msg));
    len -= sizeof(SSubmitReq2Msg);

    tDecoderInit(&dc, pReq, len);
    if (tDecodeSubmitReq(&dc, pSubmitReq, NULL) < 0) {
      code = TSDB_CODE_INVALID_MSG;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  // Scan the request
  code = vnodeScanSubmitReq(pVnode, ver, pSubmitReq, pSubmitRsp, &schemaCache);
  if (code) {
    vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
           tstrerror(code), ver);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  vGDebug(pOriginalMsg ? &pOriginalMsg->info.traceId : NULL, "vgId:%d, index:%" PRId64 ", submit block, rows:%d",
          TD_VID(pVnode), ver, (int32_t)taosArrayGetSize(pSubmitReq->aSubmitTbData));

  // Handle auto create table
  code = vnodeHandleAutoCreateTable(pVnode, ver, pSubmitReq, pSubmitRsp);
  if (code) {
    vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
           tstrerror(code), ver);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Handle data write
  code = vnodeHandleDataWrite(pVnode, ver, pSubmitReq, pSubmitRsp, &schemaCache);
  if (code) {
    vError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64, TD_VID(pVnode), __func__, __FILE__, __LINE__,
           tstrerror(code), ver);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

_exit:
  // message
  pRsp->code = code;
  tEncodeSize(tEncodeSSubmitRsp2, pSubmitRsp, pRsp->contLen, ret);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  tEncoderInit(&ec, pRsp->pCont, pRsp->contLen);
  if (tEncodeSSubmitRsp2(&ec, pSubmitRsp) < 0) {
    vError("vgId:%d, failed to encode submit response", TD_VID(pVnode));
  }
  tEncoderClear(&ec);

  // update statistics
  (void)atomic_add_fetch_64(&pVnode->statis.nInsert, pSubmitRsp->affectedRows);
  (void)atomic_add_fetch_64(&pVnode->statis.nInsertSuccess, pSubmitRsp->affectedRows);
  (void)atomic_add_fetch_64(&pVnode->statis.nBatchInsert, 1);

  // update metrics
  METRICS_UPDATE(pVnode->writeMetrics.total_requests, METRIC_LEVEL_LOW, 1);
  METRICS_UPDATE(pVnode->writeMetrics.total_rows, METRIC_LEVEL_HIGH, pSubmitRsp->affectedRows);
  METRICS_UPDATE(pVnode->writeMetrics.total_bytes, METRIC_LEVEL_LOW,
                 (pMsg != NULL && len >= (int32_t)sizeof(SMsgHead)) ? pMsg->header.contLen : 0);

  if (tsEnableMonitor && tsMonitorFqdn[0] != 0 && tsMonitorPort != 0 && pSubmitRsp->affectedRows > 0 &&
      strlen(RPC_MSG_USER(pOriginalMsg)) > 0 && tsInsertCounter != NULL) {
    const char *sample_labels[] = {VNODE_METRIC_TAG_VALUE_INSERT_AFFECTED_ROWS,
                                   pVnode->monitor.strClusterId,
                                   pVnode->monitor.strDnodeId,
                                   tsLocalEp,
                                   pVnode->monitor.strVgId,
                                   RPC_MSG_USER(pOriginalMsg),
                                   "Success"};
    int         tv = taos_counter_add(tsInsertCounter, pSubmitRsp->affectedRows, sample_labels);
    if (tv != 0) vError("vgId:%d, failed to taos counter add since return is %d", TD_VID(pVnode), tv);
  }

  if (code == 0) {
    (void)atomic_add_fetch_64(&pVnode->statis.nBatchInsertSuccess, 1);
  }

  // clear
  vnodeSubmitSchemaCacheClear(&schemaCache);
  tDestroySubmitReq(pSubmitReq, 0 == msgVersion ? TSDB_MSG_FLG_CMPT : TSDB_MSG_FLG_DECODE);
  tDestroySSubmitRsp2(pSubmitRsp, TSDB_MSG_FLG_ENCODE);

  if (code) {
    terrno = code;
    if (code == TSDB_CODE_TDB_TABLE_ALREADY_EXIST) {
      vInfo("vgId:%d, failed to process submit request since %s, lino:%d, version:%" PRId64, TD_VID(pVnode),
            tstrerror(code), lino, ver);

    } else {
      vError("vgId:%d, failed to process submit request since %s, lino:%d, version:%" PRId64, TD_VID(pVnode),
             tstrerror(code), lino, ver);
    }
  }

  taosMemoryFree(pAllocMsg);
  tDecoderClear(&dc);

  return code;
}

static int32_t vnodeConsolidateAlterHashRange(SVnode *pVnode, int64_t ver) {
  int32_t code = TSDB_CODE_SUCCESS;

  vInfo("vgId:%d, trim meta of tables per hash range [%" PRIu32 ", %" PRIu32 "]. apply-index:%" PRId64, TD_VID(pVnode),
        pVnode->config.hashBegin, pVnode->config.hashEnd, ver);

  // TODO: trim meta of tables from TDB per hash range [pVnode->config.hashBegin, pVnode->config.hashEnd]
  code = metaTrimTables(pVnode->pMeta, ver);

  return code;
}

static int32_t vnodeProcessAlterConfirmReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  vInfo("vgId:%d, vnode handle msgType:alter-confirm, alter confirm msg is processed", TD_VID(pVnode));
  int32_t code = TSDB_CODE_SUCCESS;
  if (!pVnode->config.hashChange) {
    goto _exit;
  }

  code = vnodeConsolidateAlterHashRange(pVnode, ver);
  if (code < 0) {
    vError("vgId:%d, failed to consolidate alter hashrange since %s. version:%" PRId64, TD_VID(pVnode), terrstr(), ver);
    goto _exit;
  }
  pVnode->config.hashChange = false;

_exit:
  pRsp->msgType = TDMT_VND_ALTER_CONFIRM_RSP;
  pRsp->code = code;
  // The alter-confirm is a sync write that only succeeds on the vgroup leader, so the vnode that
  // answers is the leader. Report its dnodeId so the mnode can stamp the vgroup's leader without
  // waiting for the next heartbeat. See mndTransProcessRsp / mndTransSendRpcRsp.
  if (code == TSDB_CODE_SUCCESS) {
    SAlterVnodeConfirmRsp rsp = {0};
    // Initialize up front so a serialization/allocation failure below never leaves pRsp->pCont
    // carrying an uninitialized value if the caller reused an SRpcMsg (see OpenCodeReview note).
    pRsp->pCont = NULL;
    pRsp->contLen = 0;
    // Report the LOCAL node's dnodeId (the vgroup leader that answered the sync-write confirm),
    // not nodeInfo[0]: nodeInfo[0] is merely the first replica in the sync config and is unrelated
    // to which node this vnode is. The local node's position is syncCfg.myIndex (see vnodeOpen.c).
    // Using nodeInfo[0] would mark the wrong replica as LEADER on replica>1 and leave the real
    // leader as FOLLOWER, so `show cluster alive` would still report 2 (see mndTransSendRpcRsp).
    // Guard myIndex against a corrupt/partial config: totalReplicaNum is the size of the nodeInfo
    // array (vnodeCfg.c:406), so an out-of-range myIndex would index nodeInfo out of bounds and
    // report a garbage dnodeId, making the mnode mark the wrong replica as LEADER. In that case we
    // send no dnodeId and let the mnode fall back to the next heartbeat.
    int32_t myIndex = pVnode->config.syncCfg.myIndex;
    if (myIndex < 0 || myIndex >= pVnode->config.syncCfg.totalReplicaNum) {
      vWarn("vgId:%d, invalid myIndex:%d (totalReplicaNum:%d) when reporting alter-confirm leader",
            TD_VID(pVnode), myIndex, pVnode->config.syncCfg.totalReplicaNum);
    } else {
      rsp.dnodeId = pVnode->config.syncCfg.nodeInfo[myIndex].nodeId;
      int32_t contLen = tSerializeSAlterVnodeConfirmRsp(NULL, 0, &rsp);
      if (contLen <= 0) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        vWarn("vgId:%d, failed to serialize alter-confirm rsp, len:%d", TD_VID(pVnode), contLen);
      } else {
        void *pBody = rpcMallocCont(contLen);
        if (pBody == NULL) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
        } else if (tSerializeSAlterVnodeConfirmRsp(pBody, contLen, &rsp) <= 0) {
          rpcFreeCont(pBody);
        } else {
          pRsp->pCont = pBody;
          pRsp->contLen = contLen;
        }
      }
    }
  } else {
    pRsp->pCont = NULL;
    pRsp->contLen = 0;
  }

  return code;
}

extern int32_t tsdbDisableAndCancelAllBgTask(STsdb *pTsdb);
extern void    tsdbEnableBgTask(STsdb *pTsdb);

static int32_t vnodeProcessAlterConfigReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  bool walChanged = false;
  bool tsdbChanged = false;

  SAlterVnodeConfigReq req = {0};
  if (tDeserializeSAlterVnodeConfigReq(pReq, len, &req) != 0) {
    terrno = TSDB_CODE_INVALID_MSG;
    return TSDB_CODE_INVALID_MSG;
  }

  vInfo("vgId:%d, start to alter vnode config, page:%d pageSize:%d buffer:%d szPage:%d szBuf:%" PRIu64
        " cacheLast:%d cacheLastSize:%d cacheLastShards:%d days:%d keep0:%d keep1:%d keep2:%d keepTimeOffset:%d ssKeepLocal:%d "
        "ssCompact:%d allowDrop:%d fsync:%d level:%d "
        "walRetentionPeriod:%d walRetentionSize:%d securityLevel:%d",
        TD_VID(pVnode), req.pages, req.pageSize, req.buffer, req.pageSize * 1024, (uint64_t)req.buffer * 1024 * 1024,
        req.cacheLast, req.cacheLastSize, req.cacheLastShardBits, req.daysPerFile, req.daysToKeep0, req.daysToKeep1, req.daysToKeep2,
        req.keepTimeOffset, req.ssKeepLocal, req.ssCompact, req.allowDrop, req.walFsyncPeriod, req.walLevel,
        req.walRetentionPeriod, req.walRetentionSize, req.securityLevel);

  if (pVnode->config.cacheLastSize != req.cacheLastSize) {
    pVnode->config.cacheLastSize = req.cacheLastSize;
    tsdbCacheSetCapacity(pVnode, (size_t)pVnode->config.cacheLastSize * 1024 * 1024);
  }

  if (pVnode->config.cacheLastShardBits != req.cacheLastShardBits) {
    vInfo("vgId:%d, cacheLastShardBits change from %d to %d, rebuilding last cache",
          TD_VID(pVnode), pVnode->config.cacheLastShardBits, req.cacheLastShardBits);

    int32_t code = tsdbRebuildLastCache(pVnode->pTsdb, req.cacheLastShardBits);

    if (code) {
      vError("vgId:%d, failed to rebuild last cache since %s", TD_VID(pVnode), tstrerror(code));
      return code;
    }

    pVnode->config.cacheLastShardBits = req.cacheLastShardBits;

    vInfo("vgId:%d, last cache rebuilt successfully (in-memory cache disabled)", TD_VID(pVnode));
  }

  if (pVnode->config.szBuf != req.buffer * 1024LL * 1024LL) {
    vInfo("vgId:%d, vnode buffer is changed from %" PRId64 " to %" PRId64, TD_VID(pVnode), pVnode->config.szBuf,
          (uint64_t)(req.buffer * 1024LL * 1024LL));
    pVnode->config.szBuf = req.buffer * 1024LL * 1024LL;
  }

  if (pVnode->config.szCache != req.pages) {
    if ((terrno = metaAlterCache(pVnode->pMeta, req.pages)) < 0) {
      vError("vgId:%d, failed to change vnode pages from %d to %d failed since %s", TD_VID(pVnode),
             pVnode->config.szCache, req.pages, tstrerror(terrno));
      return terrno;
    } else {
      vInfo("vgId:%d, vnode pages are changed from %d to %d", TD_VID(pVnode), pVnode->config.szCache, req.pages);
      pVnode->config.szCache = req.pages;
    }
  }

  if (pVnode->config.cacheLast != req.cacheLast) {
    vInfo("vgId:%d, cacheLast is changed from %d to %d", TD_VID(pVnode), pVnode->config.cacheLast, req.cacheLast);
    pVnode->config.cacheLast = req.cacheLast;
    /* writes made while the model was none never reached the LRU, and a model
     * change may also stop maintaining it: drop everything so no stale entry
     * is ever served. Entries are reloaded on demand. */
    tsdbCacheInvalidateAll(pVnode->pTsdb);
  }

  if (pVnode->config.walCfg.fsyncPeriod != req.walFsyncPeriod) {
    pVnode->config.walCfg.fsyncPeriod = req.walFsyncPeriod;
    walChanged = true;
  }

  if (pVnode->config.walCfg.level != req.walLevel) {
    if (pVnode->config.walCfg.level == 0) {
      pVnode->config.walCfg.clearFiles = 1;
    }
    pVnode->config.walCfg.level = req.walLevel;
    walChanged = true;
  }

  if (pVnode->config.walCfg.retentionPeriod != req.walRetentionPeriod) {
    pVnode->config.walCfg.retentionPeriod = req.walRetentionPeriod;
    walChanged = true;
  }

  if (pVnode->config.walCfg.retentionSize != req.walRetentionSize) {
    pVnode->config.walCfg.retentionSize = req.walRetentionSize;
    walChanged = true;
  }

  if (pVnode->config.tsdbCfg.keep0 != req.daysToKeep0) {
    pVnode->config.tsdbCfg.keep0 = req.daysToKeep0;
    tsdbChanged = true;
  }

  if (pVnode->config.tsdbCfg.keep1 != req.daysToKeep1) {
    pVnode->config.tsdbCfg.keep1 = req.daysToKeep1;
    tsdbChanged = true;
  }

  if (pVnode->config.tsdbCfg.keep2 != req.daysToKeep2) {
    pVnode->config.tsdbCfg.keep2 = req.daysToKeep2;
    tsdbChanged = true;
  }

  if (pVnode->config.tsdbCfg.keepTimeOffset != req.keepTimeOffset) {
    pVnode->config.tsdbCfg.keepTimeOffset = req.keepTimeOffset;
    tsdbChanged = true;
  }

  if (req.sttTrigger != -1 && req.sttTrigger != pVnode->config.sttTrigger) {
    if (req.sttTrigger > 1 && pVnode->config.sttTrigger > 1) {
      pVnode->config.sttTrigger = req.sttTrigger;
    } else {
      vnodeAWait(&pVnode->commitTask);

      int32_t ret = tsdbDisableAndCancelAllBgTask(pVnode->pTsdb);
      if (ret != 0) {
        vError("vgId:%d, failed to disable bg task since %s", TD_VID(pVnode), tstrerror(ERRNO));
      }

      pVnode->config.sttTrigger = req.sttTrigger;
      tsdbEnableBgTask(pVnode->pTsdb);
    }
  }

  if (req.minRows != -1 && req.minRows != pVnode->config.tsdbCfg.minRows) {
    pVnode->config.tsdbCfg.minRows = req.minRows;
  }

  if (req.maxRows != -1 && req.maxRows != pVnode->config.tsdbCfg.maxRows) {
    pVnode->config.tsdbCfg.maxRows = req.maxRows;
  }

  if (req.ssKeepLocal != -1 && req.ssKeepLocal != pVnode->config.ssKeepLocal) {
    pVnode->config.ssKeepLocal = req.ssKeepLocal;
  }
  if (req.ssCompact != -1 && req.ssCompact != pVnode->config.ssCompact) {
    pVnode->config.ssCompact = req.ssCompact;
  }
  if (req.allowDrop != pVnode->config.allowDrop) {
    pVnode->config.allowDrop = req.allowDrop;
  }
  if (req.securityLevel != pVnode->config.securityLevel) {
    pVnode->config.securityLevel = req.securityLevel;
  }
  if (req.secureDelete != pVnode->config.secureDelete) {
    pVnode->config.secureDelete = req.secureDelete;
  }

  if (walChanged) {
    if (walAlter(pVnode->pWal, &pVnode->config.walCfg) != 0) {
      vError("vgId:%d, failed to alter wal config since %s", TD_VID(pVnode), tstrerror(ERRNO));
    }
  }

  if (tsdbChanged) {
    tsdbSetKeepCfg(pVnode->pTsdb, &pVnode->config.tsdbCfg);
  }

  return 0;
}

static int32_t vnodeProcessBatchDeleteReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  SBatchDeleteReq deleteReq;
  SDecoder        decoder;
  tDecoderInit(&decoder, pReq, len);
  if (tDecodeSBatchDeleteReq(&decoder, &deleteReq) < 0) {
    tDecoderClear(&decoder);
    return terrno = TSDB_CODE_INVALID_MSG;
  }

  SMetaReader mr = {0};
  metaReaderDoInit(&mr, pVnode->pMeta, META_READER_NOLOCK, 0);
  STsdb *pTsdb = pVnode->pTsdb;

  int32_t sz = taosArrayGetSize(deleteReq.deleteReqs);
  for (int32_t i = 0; i < sz; i++) {
    SSingleDeleteReq *pOneReq = taosArrayGet(deleteReq.deleteReqs, i);
    char             *name = pOneReq->tbname;
    if (metaGetTableEntryByName(&mr, name) < 0) {
      vDebug("vgId:%d, stream delete msg, skip since no table: %s", pVnode->config.vgId, name);
      continue;
    }

    int64_t uid = mr.me.uid;

    // Check if table is in PREPARED_DROP shadow (DELETE vs PREPARED_DROP  ->  conflict)
    {
      int32_t conflictCode = vnodeTxnCheckConflict(pVnode, name, TXN_CONFLICT_OP_DROP);
      if (conflictCode != TSDB_CODE_SUCCESS) {
        vWarn("vgId:%d, batch delete conflict for table %s, code:0x%x", TD_VID(pVnode), name, conflictCode);
        tDecoderClear(&mr.coder);
        continue;
      }
    }

    int32_t code = tsdbDeleteTableData(pTsdb, ver, deleteReq.suid, uid, pOneReq->startTs, pOneReq->endTs, 0);
    if (code < 0) {
      terrno = code;
      vError("vgId:%d, delete error since %s, suid:%" PRId64 ", uid:%" PRId64 ", start ts:%" PRId64 ", end ts:%" PRId64,
             TD_VID(pVnode), terrstr(), deleteReq.suid, uid, pOneReq->startTs, pOneReq->endTs);
    }

    if (deleteReq.level == 0) {
      code = metaUpdateChangeTimeWithLock(pVnode->pMeta, uid, deleteReq.ctimeMs);
      if (code < 0) {
        terrno = code;
        vError("vgId:%d, update change time error since %s, suid:%" PRId64 ", uid:%" PRId64 ", start ts:%" PRId64
               ", end ts:%" PRId64,
               TD_VID(pVnode), terrstr(), deleteReq.suid, uid, pOneReq->startTs, pOneReq->endTs);
      }
    }
    tDecoderClear(&mr.coder);
  }
  metaReaderClear(&mr);
  taosArrayDestroy(deleteReq.deleteReqs);
  return 0;
}

static int32_t vnodeProcessDeleteReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp,
                                     SRpcMsg *pOriginalMsg) {
  int32_t     code = 0;
  SDecoder   *pCoder = &(SDecoder){0};
  SDeleteRes *pRes = &(SDeleteRes){0};

  pRsp->msgType = TDMT_VND_DELETE_RSP;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;
  pRsp->code = TSDB_CODE_SUCCESS;

  pRes->uidList = taosArrayInit(0, sizeof(tb_uid_t));
  if (pRes->uidList == NULL) {
    code = terrno;
    goto _err;
  }

  tDecoderInit(pCoder, pReq, len);
  code = tDecodeDeleteRes(pCoder, pRes);
  if (code) goto _err;

  if (pRes->affectedRows > 0) {
    for (int32_t iUid = 0; iUid < taosArrayGetSize(pRes->uidList); iUid++) {
      uint64_t uid = *(uint64_t *)taosArrayGet(pRes->uidList, iUid);

      // Check if table is in PREPARED_DROP shadow (DELETE vs PREPARED_DROP  ->  conflict)
      code = vnodeTxnCheckDeleteConflict(pVnode, uid);
      if (code) goto _err;

      // Merge runtime vnode(db-level) secureDelete to avoid stale client meta after ALTER DATABASE.
      int8_t secureDelete = pRes->secureDelete | pVnode->config.secureDelete;
      code = tsdbDeleteTableData(pVnode->pTsdb, ver, pRes->suid, uid, pRes->skey, pRes->ekey, secureDelete);
      if (code) goto _err;
      code = metaUpdateChangeTimeWithLock(pVnode->pMeta, uid, pRes->ctimeMs);
      if (code) goto _err;
    }
  }

  tDecoderClear(pCoder);
  // Null the pointer: the _err path below frees it too, and tEncodeSVDeleteRsp can still jump there.
  taosArrayDestroy(pRes->uidList);
  pRes->uidList = NULL;

  SVDeleteRsp rsp = {.affectedRows = pRes->affectedRows};
  int32_t     ret = 0;
  tEncodeSize(tEncodeSVDeleteRsp, &rsp, pRsp->contLen, ret);
  pRsp->pCont = rpcMallocCont(pRsp->contLen);
  SEncoder ec = {0};
  tEncoderInit(&ec, pRsp->pCont, pRsp->contLen);
  code = tEncodeSVDeleteRsp(&ec, &rsp);
  if (code) goto _err;
  tEncoderClear(&ec);
  return code;

_err:
  /*
  if(code == TSDB_CODE_SUCCESS){
    const char *batch_sample_labels[] = {VNODE_METRIC_TAG_VALUE_DELETE, pVnode->monitor.strClusterId,
                                        pVnode->monitor.strDnodeId, tsLocalEp, pVnode->monitor.strVgId,
                                        RPC_MSG_USER(pOriginalMsg), "Success"};
    taos_counter_inc(pVnode->monitor.insertCounter, batch_sample_labels);
  }
  else{
    const char *batch_sample_labels[] = {VNODE_METRIC_TAG_VALUE_DELETE, pVnode->monitor.strClusterId,
                                        pVnode->monitor.strDnodeId, tsLocalEp, pVnode->monitor.strVgId,
                                        RPC_MSG_USER(pOriginalMsg), "Failed"};
    taos_counter_inc(pVnode->monitor.insertCounter, batch_sample_labels);
  }
  */

  // vnodeHandleWriteMsg's single-replica fast path builds the client-facing response from the
  // global terrno, not from this function's return value (see vnodeProcessBatchDeleteReq's
  // "terrno = code" convention just above in this file for the same reason). Without this, any
  // failure here -- a txn conflict, a storage error -- silently turns into a success response
  // whenever the write completes synchronously instead of through the async commit callback.
  terrno = code;
  taosArrayDestroy(pRes->uidList);

  return code;
}
static int32_t vnodeProcessCreateIndexReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  SVCreateStbReq req = {0};
  SDecoder       dc = {0};
  int32_t        code = 0;

  pRsp->msgType = TDMT_VND_CREATE_INDEX_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  tDecoderInit(&dc, pReq, len);
  // decode req
  code = tDecodeSVCreateStbReq(&dc, &req);
  if (code < 0) {
    terrno = code;
    pRsp->code = code;
    tDecoderClear(&dc);
    return code;
  }

  code = metaAddIndexToSuperTable(pVnode->pMeta, ver, &req);
  if (code) {
    pRsp->code = code;
    goto _err;
  }
  tDecoderClear(&dc);
  return 0;

_err:
  tDecoderClear(&dc);
  return code;
}
static int32_t vnodeProcessDropIndexReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  SDropIndexReq req = {0};
  int32_t       code = 0;
  pRsp->msgType = TDMT_VND_DROP_INDEX_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  if ((code = tDeserializeSDropIdxReq(pReq, len, &req))) {
    terrno = code;
    pRsp->code = code;
    return code;
  }

  code = metaDropIndexFromSuperTable(pVnode->pMeta, ver, &req);
  if (code) {
    pRsp->code = code;
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

extern int32_t vnodeAsyncCompact(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp);

static int32_t vnodeProcessCompactVnodeReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  if (!pVnode->restored) {
    vInfo("vgId:%d, ignore compact req during restoring. ver:%" PRId64, TD_VID(pVnode), ver);
    return 0;
  }
  return vnodeAsyncCompact(pVnode, ver, pReq, len, pRsp);
}

static int32_t vnodeProcessConfigChangeReq(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) {
  if (syncCheckMember(pVnode->sync) != 0) {
    vError("vgId:%d, failed to check member", TD_VID(pVnode));
  }

  pRsp->msgType = TDMT_SYNC_CONFIG_CHANGE_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  return 0;
}

static int32_t vnodeCheckState(SVnode *pVnode) {
  SSyncState syncState = syncGetState(pVnode->sync);
  if (syncState.state != TAOS_SYNC_STATE_LEADER) {
    return terrno = TSDB_CODE_SYN_NOT_LEADER;
  }
  return 0;
}

static int32_t vnodeCheckToken(SVnode *pVnode, char *member0Token, char *member1Token) {
  char token[TSDB_ARB_TOKEN_SIZE] = {0};
  if (vnodeGetArbToken(pVnode, token) != 0) {
    return terrno = TSDB_CODE_NOT_FOUND;
  }

  if (strncmp(token, member0Token, TSDB_ARB_TOKEN_SIZE) != 0 &&
      strncmp(token, member1Token, TSDB_ARB_TOKEN_SIZE) != 0) {
    return terrno = TSDB_CODE_MND_ARB_TOKEN_MISMATCH;
  }

  terrno = TSDB_CODE_SUCCESS;
  return 0;
}

static int32_t vnodeCheckSyncd(SVnode *pVnode, char *member0Token, char *member1Token) {
  int32_t code = vnodeCheckToken(pVnode, member0Token, member1Token);
  if (code != 0) {
    return code;
  }

  return syncCheckSynced(pVnode->sync);
}

static int32_t vnodeProcessArbCheckSyncReq(SVnode *pVnode, void *pReq, int32_t len, SRpcMsg *pRsp) {
  int32_t code = 0;

  if ((code = vnodeCheckState(pVnode)) != 0) {
    vDebug("vgId:%d, failed to preprocess vnode-arb-check-sync request since %s", TD_VID(pVnode), tstrerror(code));
    return 0;
  }

  SVArbCheckSyncReq syncReq = {0};

  code = tDeserializeSVArbCheckSyncReq(pReq, len, &syncReq);
  if (code) {
    return code;
  }

  vInfo("vgId:%d, start to process vnode-arb-check-sync req QID:0x%" PRIx64 ":0x%" PRIx64 ", seqNum:%" PRIx64
        ", arbToken:%s, member0Token:%s, member1Token:%s, "
        "arbTerm:%" PRId64,
        TD_VID(pVnode), pRsp->info.traceId.rootId, pRsp->info.traceId.msgId, pRsp->info.seqNum, syncReq.arbToken,
        syncReq.member0Token, syncReq.member1Token, syncReq.arbTerm);

  pRsp->msgType = TDMT_VND_ARB_CHECK_SYNC_RSP;
  pRsp->code = TSDB_CODE_SUCCESS;
  pRsp->pCont = NULL;
  pRsp->contLen = 0;

  SVArbCheckSyncRsp syncRsp = {0};
  syncRsp.arbToken = syncReq.arbToken;
  syncRsp.member0Token = syncReq.member0Token;
  syncRsp.member1Token = syncReq.member1Token;
  syncRsp.vgId = TD_VID(pVnode);

  if ((syncRsp.errCode = vnodeCheckSyncd(pVnode, syncReq.member0Token, syncReq.member1Token)) != 0) {
    vError("vgId:%d, failed to check assigned log syncd since %s", TD_VID(pVnode), tstrerror(syncRsp.errCode));
  }

  if ((code = vnodeUpdateArbTerm(pVnode, syncReq.arbTerm)) != 0) {
    vError("vgId:%d, failed to update arb term since %s", TD_VID(pVnode), tstrerror(code));
    goto _OVER;
  }

  int32_t contLen = tSerializeSVArbCheckSyncRsp(NULL, 0, &syncRsp);
  if (contLen <= 0) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    code = -1;
    goto _OVER;
  }
  void *pHead = rpcMallocCont(contLen);
  if (!pHead) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    code = -1;
    goto _OVER;
  }

  if (tSerializeSVArbCheckSyncRsp(pHead, contLen, &syncRsp) <= 0) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    rpcFreeCont(pHead);
    code = -1;
    goto _OVER;
  }

  pRsp->pCont = pHead;
  pRsp->contLen = contLen;

  vInfo(
      "vgId:%d, successfully processed vnode-arb-check-sync req rsp.code:%s, arbToken:%s, member0Token:%s, "
      "member1Token:%s",
      TD_VID(pVnode), tstrerror(syncRsp.errCode), syncRsp.arbToken, syncRsp.member0Token, syncRsp.member1Token);

  code = TSDB_CODE_SUCCESS;

_OVER:
  if (code != 0) {
    vError("vgId:%d, failed to process arb check req rsp.code:%s since %s", TD_VID(pVnode), tstrerror(syncRsp.errCode),
           tstrerror(code));
  }
  tFreeSVArbCheckSyncReq(&syncReq);
  return code;
}

#ifndef TD_ENTERPRISE
int32_t vnodeAsyncCompact(SVnode *pVnode, int64_t ver, void *pReq, int32_t len, SRpcMsg *pRsp) { return 0; }
int32_t tsdbAsyncCompact(STsdb *tsdb, const STimeWindow *tw, ETsdbOpType type, bool force) { return 0; }
#endif
