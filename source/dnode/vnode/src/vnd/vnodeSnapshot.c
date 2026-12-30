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

#include "bse.h"
#include "sync.h"
#include "tencrypt.h"
#include "tsdb.h"
#include "vnd.h"
#include "tlogKeyOp.h"

static int32_t vnodeExtractSnapInfoDiff(void *buf, int32_t bufLen, TFileSetRangeArray **ppRanges) {
  int32_t            code = 0;
  STsdbFSetPartList *pList = tsdbFSetPartListCreate();
  if (pList == NULL) {
    code = terrno;
    goto _out;
  }

  code = tDeserializeTsdbFSetPartList(buf, bufLen, pList);
  if (code) goto _out;

  code = tsdbFSetPartListToRangeDiff(pList, ppRanges);
  if (code) goto _out;

_out:
  tsdbFSetPartListDestroy(&pList);
  return code;
}

// SVSnapReader ========================================================
struct SVSnapReader {
  SVnode *pVnode;
  int64_t sver;
  int64_t ever;
  int64_t index;
  int32_t destDnodeId;  // target follower dnodeId of this snapshot send, passed through to the tsdb reader for per-target bucketed stats
  // config
  int8_t cfgDone;
  // wal txn files
  int8_t             txnWalDone;
  SWalTxnSnapReader *pWalTxnReader;
  // txn.meta (section 44 lazy COMMIT/ROLLBACK durable transfer)
  int8_t txnMetaDone;
  // meta
  int8_t           metaDone;
  SMetaSnapReader *pMetaReader;
  // tsdb
  int8_t              tsdbDone;
  TFileSetRangeArray *pRanges;
  STsdbSnapReader    *pTsdbReader;
  // tsdb raw
  int8_t              tsdbRAWDone;
  STsdbSnapRAWReader *pTsdbRAWReader;
  // tsdb medium
  int8_t                   tsdbMEDIUMDone;
  STsdbSnapMediumReader   *pTsdbMEDIUMReader;

  // tq
  int8_t         tqHandleDone;
  STqSnapReader *pTqSnapReader;
  int8_t         tqOffsetDone;
  STqSnapReader *pTqOffsetReader;
  // rsma
  int8_t              rsmaDone;
  TFileSetRangeArray *pRsmaRanges[TSDB_RETENTION_L2];
  SRSmaSnapReader    *pRsmaReader;

  // bse
  int8_t          bseDone;
  SBseSnapReader *pBseReader;
};

static TFileSetRangeArray **vnodeSnapReaderGetTsdbRanges(SVSnapReader *pReader, int32_t tsdbTyp) {
  if (!(sizeof(pReader->pRsmaRanges) / sizeof(pReader->pRsmaRanges[0]) == 2)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  switch (tsdbTyp) {
    case SNAP_DATA_TSDB:
      return &pReader->pRanges;
    case SNAP_DATA_RSMA1:
      return &pReader->pRsmaRanges[0];
    case SNAP_DATA_RSMA2:
      return &pReader->pRsmaRanges[1];
    default:
      return NULL;
  }
}

static int32_t vnodeSnapReaderDealWithSnapInfo(SVSnapReader *pReader, SSnapshotParam *pParam) {
  int32_t code = 0;
  SVnode *pVnode = pReader->pVnode;

  if (pParam->data) {
    // decode
    SSyncTLV *datHead = (void *)pParam->data;
    if (datHead->typ != TDMT_SYNC_PREP_SNAPSHOT_REPLY) {
      code = TSDB_CODE_INVALID_DATA_FMT;
      terrno = code;
      goto _out;
    }

    STsdbRepOpts         tsdbOpts = {0};
    TFileSetRangeArray **ppRanges = NULL;
    int64_t              offset = 0;

    for (;;) {
      const SSyncTLV *subField = NULL;
      code = tsdbSnapTlvNext(datHead, &offset, &subField);
      if (code) {
        vError("vgId:%d, invalid snapshot param TLV since %s", TD_VID(pVnode), tstrerror(code));
        goto _out;
      }
      if (subField == NULL) break;
      void   *buf = (void *)subField->val;
      int32_t bufLen = subField->len;

      switch (subField->typ) {
        case SNAP_DATA_TSDB:
        case SNAP_DATA_RSMA1:
        case SNAP_DATA_RSMA2: {
          ppRanges = vnodeSnapReaderGetTsdbRanges(pReader, subField->typ);
          if (ppRanges == NULL) {
            vError("vgId:%d, unexpected subfield type in snapshot param. subtyp:%d", TD_VID(pVnode), subField->typ);
            code = TSDB_CODE_INVALID_DATA_FMT;
            goto _out;
          }
          code = vnodeExtractSnapInfoDiff(buf, bufLen, ppRanges);
          if (code) {
            vError("vgId:%d, failed to get range diff since %s", TD_VID(pVnode), terrstr());
            goto _out;
          }
        } break;
        case SNAP_DATA_RAW: {
          code = tDeserializeTsdbRepOpts(buf, bufLen, &tsdbOpts);
          if (code) {
            vError("vgId:%d, failed to deserialize tsdb rep opts since %s", TD_VID(pVnode), terrstr());
            goto _out;
          }
        } break;
        case SNAP_DATA_MEDIUM: {
          SMediumSnapFileList fileList = {0};
          code = tDeserializeSMediumSnapFileList(buf, bufLen, &fileList);
          if (code) {
            vError("vgId:%d, failed to deserialize medium file list since %s", TD_VID(pVnode), terrstr());
            goto _out;
          }
          code = tsdbSnapMediumReaderOpen(pReader->pVnode->pTsdb, pReader->ever,
                                          SNAP_DATA_MEDIUM, &fileList,
                                          pReader->sver, pReader->destDnodeId, &pReader->pTsdbMEDIUMReader);
          taosMemoryFreeClear(fileList.aFiles);
          if (code) goto _out;
        } break;
        default:
          vError("vgId:%d, unexpected subfield type of snap info. typ:%d", TD_VID(pVnode), subField->typ);
          code = TSDB_CODE_INVALID_DATA_FMT;
          goto _out;
      }
    }

    // toggle snap replication mode
    vInfo("vgId:%d, vnode snap reader supported tsdb rep of format:%d", TD_VID(pVnode), tsdbOpts.format);
    if (tsdbOpts.format == TSDB_SNAP_REP_FMT_MEDIUM) {
      pReader->tsdbDone = true;
      pReader->tsdbRAWDone = true;
      // MEDIUM reader opened above via SNAP_DATA_MEDIUM TLV
    } else if (pReader->sver == 0 && tsdbOpts.format == TSDB_SNAP_REP_FMT_RAW) {
      pReader->tsdbDone = true;
      pReader->tsdbMEDIUMDone = true;
    } else {
      pReader->tsdbRAWDone = true;
      pReader->tsdbMEDIUMDone = true;
    }

    vInfo("vgId:%d, vnode snap writer enabled replication mode: %s", TD_VID(pVnode),
          (pReader->tsdbDone && pReader->tsdbRAWDone ? "medium" : (pReader->tsdbDone ? "raw" : "normal")));
  }

_out:
  return code;
}

void vnodeSnapReaderClose(SVSnapReader *pReader);

static int32_t vnodeSnapReaderOpenImpl(SVnode *pVnode, SSnapshotParam *pParam, SVSnapReader **ppReader,
                                       const char *baseFileSets, int64_t baseVersion, char **fileSetsJson) {
  int32_t       code = 0;
  int64_t       sver = pParam->start;
  int64_t       ever = pParam->end;
  SVSnapReader *pReader = NULL;

  pReader = (SVSnapReader *)taosMemoryCalloc(1, sizeof(*pReader));
  if (pReader == NULL) {
    code = terrno;
    goto _exit;
  }
  pReader->pVnode = pVnode;
  pReader->sver = sver;
  pReader->ever = ever;

  // The reader keeps pMeta cursors open across many vnodeSnapRead() calls, so it must not overlap with a meta compact
  // (or a snapshot writer) that replaces pMeta. Refuse while disableWrite is held; the sender retries the snapshot.
  // Counted under the same mutex the compact claims disableWrite with, so no reader can slip in after the claim.
  (void)taosThreadMutexLock(&pVnode->mutex);
  if (pVnode->disableWrite) {
    (void)taosThreadMutexUnlock(&pVnode->mutex);
    vWarn("vgId:%d, meta is being replaced (meta compact or snapshot write), refuse to open snapshot reader",
          TD_VID(pVnode));
    taosMemoryFree(pReader);
    pReader = NULL;
    code = TSDB_CODE_VND_WRITE_DISABLED;
    goto _exit;
  }
  pVnode->snapReaders++;
  (void)taosThreadMutexUnlock(&pVnode->mutex);

  // Record the target dnodeId for use by all subsequent tsdb reader opens.
  // [Timing constraint] This assignment must precede vnodeSnapReaderDealWithSnapInfo: the MEDIUM reader is created inside that function
  // and reads pReader->destDnodeId; if this line is mistakenly reordered after it, the MEDIUM reader silently gets 0 (neither compilation nor the RAW path errors out).
  pReader->destDnodeId = pParam->destDnodeId;

  if (baseFileSets) {
    code = tsdbFSetJsonToRangeDiff(baseFileSets, &pReader->pRanges);
    if (code) goto _exit;
    pReader->tsdbRAWDone = true;
    pReader->tsdbMEDIUMDone = true;
    code = tsdbBackupSnapReaderOpen(pVnode->pTsdb, baseVersion + 1, ever, pReader->pRanges,
                                    &pReader->pTsdbReader, fileSetsJson);
    if (code) goto _exit;
  } else {
    code = vnodeSnapReaderDealWithSnapInfo(pReader, pParam);
    if (code) goto _exit;
  }

  // open tsdb snapshot raw reader
  if (!pReader->tsdbRAWDone) {
    code = tsdbSnapRAWReaderOpen(pVnode->pTsdb, ever, SNAP_DATA_RAW, pReader->destDnodeId, &pReader->pTsdbRAWReader);
    if (code) goto _exit;
  }

  // check snapshot ever
  SSnapshot snapshot = {0};
  code = vnodeGetSnapshot(pVnode, &snapshot);
  if (code) goto _exit;
  if (ever != snapshot.lastApplyIndex) {
    vError("vgId:%d, abort reader open due to vnode snapshot changed. ever:%" PRId64 ", commit ver:%" PRId64,
           TD_VID(pVnode), ever, snapshot.lastApplyIndex);
    code = TSDB_CODE_SYN_INTERNAL_ERROR;
    goto _exit;
  }

_exit:
  if (code) {
    vError("vgId:%d, vnode snapshot reader open failed since %s", TD_VID(pVnode), tstrerror(code));
    if (pReader != NULL) vnodeSnapReaderClose(pReader);
    if (fileSetsJson) taosMemoryFreeClear(*fileSetsJson);
    *ppReader = NULL;
  } else {
    vInfo(KEYOP("restore-dnode", "START") "vgId:%d, vnode snapshot reader opened, sver:%" PRId64 " ever:%" PRId64,
          TD_VID(pVnode), sver, ever);
    *ppReader = pReader;
  }
  return code;
}

int32_t vnodeSnapReaderOpen(SVnode *pVnode, SSnapshotParam *pParam, SVSnapReader **ppReader) {
  return vnodeSnapReaderOpenImpl(pVnode, pParam, ppReader, NULL, 0, NULL);
}

static int32_t vnodeBackupSnapReaderOpen(SVnode *pVnode, SSnapshotParam *pParam, bool isFull,
                                         const char *baseFileSets, int64_t baseVersion,
                                         SVSnapReader **ppReader, char **fileSetsJson) {
  int32_t code = vnodeSnapReaderOpenImpl(pVnode, pParam, ppReader, isFull ? NULL : baseFileSets,
                                         baseVersion, fileSetsJson);
  if (code != 0) return code;

  // Full backup uses RAW data; incremental backup uses normal logical TSDB data. Neither uses MEDIUM.
  (*ppReader)->tsdbDone = isFull;
  (*ppReader)->tsdbRAWDone = !isFull;
  (*ppReader)->tsdbMEDIUMDone = true;
  return 0;
}

static void vnodeSnapReaderDestroyTsdbRanges(SVSnapReader *pReader) {
  int32_t tsdbTyps[TSDB_RETENTION_MAX] = {SNAP_DATA_TSDB, SNAP_DATA_RSMA1, SNAP_DATA_RSMA2};
  for (int32_t j = 0; j < TSDB_RETENTION_MAX; ++j) {
    TFileSetRangeArray **ppRanges = vnodeSnapReaderGetTsdbRanges(pReader, tsdbTyps[j]);
    if (ppRanges == NULL) continue;
    tsdbTFileSetRangeArrayDestroy(ppRanges);
  }
}

void vnodeSnapReaderClose(SVSnapReader *pReader) {
  vInfo(KEYOP("restore-dnode", "END") "vgId:%d, close vnode snapshot reader", TD_VID(pReader->pVnode));
  vnodeSnapReaderDestroyTsdbRanges(pReader);
#ifdef USE_RSMA_ORIGIN
  if (pReader->pRsmaReader) {
    rsmaSnapReaderClose(&pReader->pRsmaReader);
  }
#endif

  if (pReader->pTsdbReader) {
    tsdbSnapReaderClose(&pReader->pTsdbReader);
  }

  if (pReader->pTsdbRAWReader) {
    tsdbSnapRAWReaderClose(&pReader->pTsdbRAWReader);
  }

  if (pReader->pTsdbMEDIUMReader) {
    tsdbSnapMediumReaderClose(&pReader->pTsdbMEDIUMReader);
  }

  if (pReader->pMetaReader) {
    metaSnapReaderClose(&pReader->pMetaReader);
  }

  if (pReader->pWalTxnReader) {
    walSnapTxnReaderClose(&pReader->pWalTxnReader);
  }
#ifdef USE_TQ
  if (pReader->pTqSnapReader) {
    tqSnapReaderClose(&pReader->pTqSnapReader);
  }

  if (pReader->pTqOffsetReader) {
    tqSnapReaderClose(&pReader->pTqOffsetReader);
  }

#endif

  if (pReader->pBseReader) {
    bseSnapReaderClose(&pReader->pBseReader);
  }

  // every reader that got here was counted in vnodeSnapReaderOpenImpl()
  (void)taosThreadMutexLock(&pReader->pVnode->mutex);
  pReader->pVnode->snapReaders--;
  (void)taosThreadMutexUnlock(&pReader->pVnode->mutex);
  taosMemoryFree(pReader);
}

static void vnodeCloseBackupSnapLocked(SVnode *pVnode) {
  if (pVnode->pBackupSnapReader != NULL) {
    vnodeSnapReaderClose(pVnode->pBackupSnapReader);
    pVnode->pBackupSnapReader = NULL;
  }
  pVnode->backupSnapChainId = 0;
  pVnode->backupSnapBackupId = 0;
  pVnode->backupSnapIndex = 0;
  pVnode->backupSnapLastActivityMs = 0;
  pVnode->backupSnapIncremental = false;
}

static bool vnodeBackupSnapTimedOut(const SVnode *pVnode, int64_t nowMs) {
  if (pVnode->backupSnapLastActivityMs == 0) {
    return true;
  }
  // Guard against a backwards wall-clock jump (e.g. NTP adjustment): a
  // negative delta must not be treated as "no time elapsed" forever.
  int64_t elapsedMs = nowMs - pVnode->backupSnapLastActivityMs;
  return elapsedMs < 0 || elapsedMs > SYNC_SNAP_TIMEOUT_MS;
}

void vnodeCloseBackupSnap(SVnode *pVnode) {
  (void)taosThreadMutexLock(&pVnode->backupSnapMutex);
  vnodeCloseBackupSnapLocked(pVnode);
  (void)taosThreadMutexUnlock(&pVnode->backupSnapMutex);
}

void vnodeCheckBackupSnapTimeout(SVnode *pVnode) {
  int64_t nowMs = taosGetTimestampMs();

  (void)taosThreadMutexLock(&pVnode->backupSnapMutex);
  if (pVnode->pBackupSnapReader != NULL && vnodeBackupSnapTimedOut(pVnode, nowMs)) {
    vWarn("vgId:%d, backup snapshot session timed out, last activity:%" PRId64, TD_VID(pVnode),
          pVnode->backupSnapLastActivityMs);
    vnodeCloseBackupSnapLocked(pVnode);
  }
  (void)taosThreadMutexUnlock(&pVnode->backupSnapMutex);
}

static int32_t vnodeBuildBackupSnapRsp(SRpcMsg *pMsg, const SBackupVnodeSnapRsp *pRsp) {
  int32_t contLen = tSerializeSBackupVnodeSnapRsp(NULL, 0, (SBackupVnodeSnapRsp *)pRsp);
  if (contLen < 0) return contLen;

  pMsg->info.rsp = rpcMallocCont(contLen);
  if (pMsg->info.rsp == NULL) return terrno;

  pMsg->info.rspLen = tSerializeSBackupVnodeSnapRsp(pMsg->info.rsp, contLen, (SBackupVnodeSnapRsp *)pRsp);
  if (pMsg->info.rspLen < 0) {
    int32_t code = pMsg->info.rspLen;
    rpcFreeCont(pMsg->info.rsp);
    pMsg->info.rsp = NULL;
    return code;
  }
  return 0;
}

static bool vnodeBackupSnapOwnerMatches(const SVnode *pVnode, const SBackupVnodeSnapReq *pReq) {
  return pVnode->backupSnapChainId == pReq->chainId && pVnode->backupSnapBackupId == pReq->backupId &&
         pVnode->backupSnapIncremental == !pReq->isFull;
}

int32_t vnodeProcessBackupSnapReq(SVnode *pVnode, SRpcMsg *pMsg) {
  int32_t             code = 0;
  SBackupVnodeSnapReq req = {0};
  SBackupVnodeSnapRsp rsp = {0};
  SSnapshot           snapshot = {0};
  SSnapshotParam      param = {0};
  uint8_t            *pData = NULL;
  uint32_t            dataLen = 0;
  int64_t             nowMs = 0;
  bool                snapOpened = false;

  if (pMsg->contLen < sizeof(SMsgHead) ||
      tDeserializeSBackupVnodeSnapReq((char *)pMsg->pCont + sizeof(SMsgHead), pMsg->contLen - sizeof(SMsgHead),
                                       &req) != 0) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (req.vgId != TD_VID(pVnode) || (req.isFull != 0 && req.isFull != 1) ||
      (!req.isFull && req.baseVersion < 0) ||
      req.op < BACKUP_VNODE_SNAP_BEGIN || req.op > BACKUP_VNODE_SNAP_RELEASE) {
    return TSDB_CODE_INVALID_MSG;
  }

  (void)taosThreadMutexLock(&pVnode->backupSnapMutex);
  rsp.vgId = req.vgId;
  nowMs = taosGetTimestampMs();
  if (pVnode->pBackupSnapReader != NULL && vnodeBackupSnapTimedOut(pVnode, nowMs)) {
    vWarn("vgId:%d, discard timed-out backup snapshot session before %s", TD_VID(pVnode),
          req.op == BACKUP_VNODE_SNAP_BEGIN ? "begin" : "request");
    vnodeCloseBackupSnapLocked(pVnode);
  }

  switch (req.op) {
    case BACKUP_VNODE_SNAP_BEGIN:
      if (pVnode->pBackupSnapReader != NULL) {
        code = TSDB_CODE_BACKUP_IN_PROGRESS;
        goto _exit;
      }
      code = vnodeGetSnapshot(pVnode, &snapshot);
      if (code != 0) goto _exit;
      if (!req.isFull && (req.baseVersion > snapshot.lastApplyIndex || req.baseVersion == INT64_MAX)) {
        vError("vgId:%d, backup base version:%" PRId64 " exceeds snapshot:%" PRId64, req.vgId,
               req.baseVersion, snapshot.lastApplyIndex);
        code = TSDB_CODE_INVALID_DATA_FMT;
        goto _exit;
      }
      if (!req.isFull) {
        if (req.fileSets == NULL || req.fileSetsLen <= 1 || req.fileSets[req.fileSetsLen - 1] != '\0' ||
            strlen((char *)req.fileSets) != req.fileSetsLen - 1) {
          vError("vgId:%d, invalid incremental backup fileset description", req.vgId);
          code = TSDB_CODE_INVALID_MSG;
          goto _exit;
        }
      }
      // Metadata and TQ remain full; TSDB uses the incremental base version.
      param.start = 0;
      param.end = snapshot.lastApplyIndex;
      char *fileSetsJson = NULL;
      code = vnodeBackupSnapReaderOpen(pVnode, &param, req.isFull, (char *)req.fileSets, req.baseVersion,
                                       &pVnode->pBackupSnapReader, &fileSetsJson);
      if (code != 0) goto _exit;
      snapOpened = true;

      if (req.isFull) {
        code = tsdbSnapRAWReaderFileSetsJson(pVnode->pBackupSnapReader->pTsdbRAWReader, &fileSetsJson);
        if (code != 0) goto _exit;
      }
      pData = (uint8_t *)fileSetsJson;
      size_t jsonLen = strlen((const char *)pData) + 1;
      if (jsonLen > INT32_MAX) {
        code = TSDB_CODE_INVALID_MSG;
        goto _exit;
      }
      rsp.data = pData;
      rsp.dataLen = (int32_t)jsonLen;
      pVnode->backupSnapChainId = req.chainId;
      pVnode->backupSnapBackupId = req.backupId;
      pVnode->backupSnapIndex = snapshot.lastApplyIndex;
      pVnode->backupSnapLastActivityMs = nowMs;
      pVnode->backupSnapIncremental = !req.isFull;
      rsp.snapshotIndex = snapshot.lastApplyIndex;
      break;

    case BACKUP_VNODE_SNAP_FETCH:
      if (pVnode->pBackupSnapReader == NULL) {
        code = TSDB_CODE_NOT_FOUND;
        goto _exit;
      }
      if (!vnodeBackupSnapOwnerMatches(pVnode, &req)) {
        // A stale or different backup coordinator must not tear down the
        // legitimate active session owned by another coordinator.
        taosMemoryFree(pData);
        (void)taosThreadMutexUnlock(&pVnode->backupSnapMutex);
        return TSDB_CODE_NOT_FOUND;
      }
      code = vnodeSnapRead(pVnode->pBackupSnapReader, &pData, &dataLen);
      if (code != 0) {
        goto _exit;
      }
      rsp.snapshotIndex = pVnode->backupSnapIndex;
      rsp.eof = pData == NULL;
      rsp.data = pData;
      rsp.dataLen = (int32_t)dataLen;
      pVnode->backupSnapLastActivityMs = nowMs;
      break;

    case BACKUP_VNODE_SNAP_RELEASE:
      if (!vnodeBackupSnapOwnerMatches(pVnode, &req)) {
        taosMemoryFree(pData);
        (void)taosThreadMutexUnlock(&pVnode->backupSnapMutex);
        return TSDB_CODE_NOT_FOUND;
      }
      rsp.snapshotIndex = pVnode->backupSnapIndex;
      rsp.eof = 1;
      vnodeCloseBackupSnapLocked(pVnode);
      break;
  }

  code = vnodeBuildBackupSnapRsp(pMsg, &rsp);

_exit:
  taosMemoryFree(pData);
  if (code != 0 && req.op == BACKUP_VNODE_SNAP_FETCH && pVnode->pBackupSnapReader != NULL) {
    vnodeCloseBackupSnapLocked(pVnode);
  } else if (code != 0 && snapOpened) {
    vnodeCloseBackupSnapLocked(pVnode);
  }
  (void)taosThreadMutexUnlock(&pVnode->backupSnapMutex);
  return code;
}

int32_t vnodeSnapRead(SVSnapReader *pReader, uint8_t **ppData, uint32_t *nData) {
  int32_t code = 0;
  int32_t lino;
  SVnode *pVnode = pReader->pVnode;
  int32_t vgId = TD_VID(pReader->pVnode);

  // CONFIG ==============
  // FIXME: if commit multiple times and the config changed?
  if (!pReader->cfgDone) {
    char    fName[TSDB_PATH_LEN];
    int32_t offset = 0;

    vnodeGetPrimaryPath(pVnode, false, fName, TSDB_PATH_LEN);
    offset = strlen(fName);
    snprintf(fName + offset, TSDB_PATH_LEN - offset - 1, "%s%s", TD_DIRSEP, VND_INFO_FNAME);

    TdFilePtr pFile = taosOpenFile(fName, TD_FILE_READ);
    if (NULL == pFile) {
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    int64_t size;
    code = taosFStatFile(pFile, &size, NULL);
    if (code != 0) {
      if (taosCloseFile(&pFile) != 0) {
        vError("vgId:%d, failed to close file", vgId);
      }
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    *ppData = taosMemoryMalloc(sizeof(SSnapDataHdr) + size + 1);
    if (*ppData == NULL) {
      if (taosCloseFile(&pFile) != 0) {
        vError("vgId:%d, failed to close file", vgId);
      }
      TSDB_CHECK_CODE(code = terrno, lino, _exit);
    }
    ((SSnapDataHdr *)(*ppData))->type = SNAP_DATA_CFG;
    ((SSnapDataHdr *)(*ppData))->size = size + 1;
    ((SSnapDataHdr *)(*ppData))->data[size] = '\0';

    if (taosReadFile(pFile, ((SSnapDataHdr *)(*ppData))->data, size) < 0) {
      taosMemoryFree(*ppData);
      if (taosCloseFile(&pFile) != 0) {
        vError("vgId:%d, failed to close file", vgId);
      }
      TSDB_CHECK_CODE(code = terrno, lino, _exit);
    }

    if (taosCloseFile(&pFile) != 0) {
      vError("vgId:%d, failed to close file", vgId);
    }

    pReader->cfgDone = 1;
    goto _exit;
  }

  // WAL_TXN ==============
  if (!pReader->txnWalDone) {
    if (pReader->pWalTxnReader == NULL) {
      code = walSnapTxnReaderOpen(pVnode->pWal, pReader->ever, &pReader->pWalTxnReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    uint8_t *pRaw   = NULL;
    uint32_t rawLen = 0;
    code = walSnapTxnRead(pReader->pWalTxnReader, &pRaw, &rawLen);
    TSDB_CHECK_CODE(code, lino, _exit);

    if (pRaw) {
      uint8_t *pBlock = taosMemoryMalloc(sizeof(SSnapDataHdr) + rawLen);
      if (pBlock == NULL) {
        taosMemoryFree(pRaw);
        TSDB_CHECK_CODE(code = terrno, lino, _exit);
      }
      ((SSnapDataHdr *)pBlock)->type = SNAP_DATA_TXN_WAL;
      ((SSnapDataHdr *)pBlock)->size = rawLen;
      (void)memcpy(((SSnapDataHdr *)pBlock)->data, pRaw, rawLen);
      taosMemoryFree(pRaw);
      *ppData = pBlock;
      goto _exit;
    } else {
      pReader->txnWalDone = 1;
      walSnapTxnReaderClose(&pReader->pWalTxnReader);
    }
  }

  // TXN_META ==============
  // section 44: replicate txn.meta so that a follower joining via full snapshot
  // resumes lazy vacuum of large-txn shadow entries instead of leaking PRE_*
  // status forever. Emitted AFTER WAL_TXN, BEFORE META entries.
  if (!pReader->txnMetaDone) {
    code = metaSnapTxnMetaRead(pReader->pVnode->pMeta, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);

    pReader->txnMetaDone = 1;  // single-shot: one block contains all entries
    if (*ppData) {
      goto _exit;
    }
    // empty txn.meta: fall through to meta stage
  }

  // META ==============
  if (!pReader->metaDone) {
    // open reader if not
    if (pReader->pMetaReader == NULL) {
      code = metaSnapReaderOpen(pReader->pVnode->pMeta, pReader->sver, pReader->ever, &pReader->pMetaReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    code = metaSnapRead(pReader->pMetaReader, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);

    if (*ppData) {
      goto _exit;
    } else {
      pReader->metaDone = 1;
      metaSnapReaderClose(&pReader->pMetaReader);
    }
  }

  // TSDB ==============
  if (!pReader->tsdbDone) {
    // open if not
    if (pReader->pTsdbReader == NULL) {
      // Pass in destDnodeId so the tsdb reader bucketizes send progress per target follower
      code = tsdbSnapReaderOpen(pReader->pVnode->pTsdb, pReader->sver, pReader->ever, SNAP_DATA_TSDB,
                                pReader->destDnodeId, pReader->pRanges, &pReader->pTsdbReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    code = tsdbSnapRead(pReader->pTsdbReader, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (*ppData) {
      goto _exit;
    } else {
      pReader->tsdbDone = 1;
      tsdbSnapReaderClose(&pReader->pTsdbReader);
    }
  }

  if (!pReader->tsdbRAWDone) {
    // open if not
    if (pReader->pTsdbRAWReader == NULL) {
      code = tsdbSnapRAWReaderOpen(pReader->pVnode->pTsdb, pReader->ever, SNAP_DATA_RAW, pReader->destDnodeId, &pReader->pTsdbRAWReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    code = tsdbSnapRAWRead(pReader->pTsdbRAWReader, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (*ppData) {
      goto _exit;
    } else {
      pReader->tsdbRAWDone = 1;
      tsdbSnapRAWReaderClose(&pReader->pTsdbRAWReader);
    }
  }

  // MEDIUM TSDB
  if (!pReader->tsdbMEDIUMDone) {
    if (pReader->pTsdbMEDIUMReader == NULL) {
      vError(
          "vgId:%d, tsdb snap medium reader is expected to be opened via SNAP_DATA_MEDIUM TLV, but it is not. abort "
          "reading medium snap data",
          vgId);
      code = -1;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    uint8_t *pData = NULL;
    code = tsdbSnapMediumRead(pReader->pTsdbMEDIUMReader, &pData);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (pData) {
      *ppData = pData;
      goto _exit;
    } else {
      pReader->tsdbMEDIUMDone = 1;
      tsdbSnapMediumReaderClose(&pReader->pTsdbMEDIUMReader);
    }
  }

  // TQ ================
#ifdef USE_TQ
  vDebug("vgId:%d tq transform start", vgId);
  if (!pReader->tqHandleDone) {
    if (pReader->pTqSnapReader == NULL) {
      code = tqSnapReaderOpen(pReader->pVnode->pTq, pReader->sver, pReader->ever, SNAP_DATA_TQ_HANDLE,
                              &pReader->pTqSnapReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    code = tqSnapRead(pReader->pTqSnapReader, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (*ppData) {
      goto _exit;
    } else {
      pReader->tqHandleDone = 1;
      tqSnapReaderClose(&pReader->pTqSnapReader);
    }
  }
  if (!pReader->tqOffsetDone) {
    if (pReader->pTqOffsetReader == NULL) {
      code = tqSnapReaderOpen(pReader->pVnode->pTq, pReader->sver, pReader->ever, SNAP_DATA_TQ_OFFSET,
                              &pReader->pTqOffsetReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    code = tqSnapRead(pReader->pTqOffsetReader, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (*ppData) {
      goto _exit;
    } else {
      pReader->tqOffsetDone = 1;
      tqSnapReaderClose(&pReader->pTqOffsetReader);
    }
  }
#endif
  // RSMA ==============
#ifdef USE_RSMA_ORIGIN
  if (VND_IS_RSMA(pReader->pVnode) && !pReader->rsmaDone) {
    // open if not
    if (pReader->pRsmaReader == NULL) {
      code = rsmaSnapReaderOpen(pReader->pVnode->pSma, pReader->sver, pReader->ever, &pReader->pRsmaReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    code = rsmaSnapRead(pReader->pRsmaReader, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (*ppData) {
      goto _exit;
    } else {
      pReader->rsmaDone = 1;
      rsmaSnapReaderClose(&pReader->pRsmaReader);
    }
  }
#endif

  if (!pReader->bseDone) {
    if (pReader->pBseReader == NULL) {
      code = bseSnapReaderOpen(pReader->pVnode->pBse, pReader->sver, pReader->ever, &pReader->pBseReader);
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    code = bseSnapReaderRead(pReader->pBseReader, ppData);
    TSDB_CHECK_CODE(code, lino, _exit);
    if (*ppData) {
      goto _exit;
    } else {
      pReader->bseDone = 1;
      bseSnapReaderClose(&pReader->pBseReader);
    }
  }

  *ppData = NULL;
  *nData = 0;

_exit:
  if (code) {
    *ppData = NULL;
    *nData = 0;
    vError("vgId:%d, vnode snapshot read failed at %s:%d since %s", vgId, __FILE__, lino, tstrerror(code));
  } else {
    if (*ppData) {
      SSnapDataHdr *pHdr = (SSnapDataHdr *)(*ppData);

      pReader->index++;
      *nData = sizeof(SSnapDataHdr) + pHdr->size;
      pHdr->index = pReader->index;
      vDebug("vgId:%d, vnode snapshot read data, index:%" PRId64 " type:%d blockLen:%d ", vgId, pReader->index,
             pHdr->type, *nData);
    } else {
      vInfo("vgId:%d, vnode snapshot read data end, index:%" PRId64, vgId, pReader->index);
    }
  }
  return code;
}

// SVSnapWriter ========================================================
struct SVSnapWriter {
  SVnode *pVnode;
  int64_t sver;
  int64_t ever;
  int64_t commitID;
  int64_t index;
  // config
  SVnodeInfo info;
  // meta
  SMetaSnapWriter *pMetaSnapWriter;
  // tsdb
  TFileSetRangeArray *pRanges;
  STsdbSnapWriter    *pTsdbSnapWriter;
  // tsdb raw
  STsdbSnapRAWWriter *pTsdbSnapRAWWriter;
  // tsdb medium
  STsdbSnapMediumWriter *pTsdbSnapMEDIUMWriter;
  // tq
  STqSnapWriter *pTqSnapHandleWriter;
  STqSnapWriter *pTqSnapOffsetWriter;
  // rsma
  TFileSetRangeArray *pRsmaRanges[TSDB_RETENTION_L2];
  SRSmaSnapWriter    *pRsmaSnapWriter;

  // bse
  SBseSnapWriter *pBseSnapWriter;
};

TFileSetRangeArray **vnodeSnapWriterGetTsdbRanges(SVSnapWriter *pWriter, int32_t tsdbTyp) {
  switch (tsdbTyp) {
    case SNAP_DATA_TSDB:
      return &pWriter->pRanges;
    case SNAP_DATA_RSMA1:
      return &pWriter->pRsmaRanges[0];
    case SNAP_DATA_RSMA2:
      return &pWriter->pRsmaRanges[1];
    default:
      return NULL;
  }
}

static int32_t vnodeSnapWriterDealWithSnapInfo(SVSnapWriter *pWriter, SSnapshotParam *pParam) {
  SVnode *pVnode = pWriter->pVnode;
  int32_t code = 0;
  int32_t lino;

  if (pParam->data) {
    SSyncTLV *datHead = (void *)pParam->data;
    if (datHead->typ != TDMT_SYNC_PREP_SNAPSHOT_REPLY) {
      TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_DATA_FMT, lino, _exit);
    }

    STsdbRepOpts         tsdbOpts = {0};
    TFileSetRangeArray **ppRanges = NULL;
    int64_t              offset = 0;

    for (;;) {
      const SSyncTLV *subField = NULL;
      code = tsdbSnapTlvNext(datHead, &offset, &subField);
      if (code) {
        vError("vgId:%d, invalid snapshot param TLV since %s", TD_VID(pVnode), tstrerror(code));
        TSDB_CHECK_CODE(code, lino, _exit);
      }
      if (subField == NULL) break;
      void   *buf = (void *)subField->val;
      int32_t bufLen = subField->len;

      switch (subField->typ) {
        case SNAP_DATA_TSDB:
        case SNAP_DATA_RSMA1:
        case SNAP_DATA_RSMA2: {
          ppRanges = vnodeSnapWriterGetTsdbRanges(pWriter, subField->typ);
          if (ppRanges == NULL) {
            vError("vgId:%d, unexpected subfield type in snapshot param. subtyp:%d", TD_VID(pVnode), subField->typ);
            TSDB_CHECK_CODE(code = terrno, lino, _exit);
          }

          code = vnodeExtractSnapInfoDiff(buf, bufLen, ppRanges);
          TSDB_CHECK_CODE(code, lino, _exit);
        } break;
        case SNAP_DATA_RAW: {
          code = tDeserializeTsdbRepOpts(buf, bufLen, &tsdbOpts);
          TSDB_CHECK_CODE(code, lino, _exit);
        } break;
        case SNAP_DATA_MEDIUM: {
          // file list for MEDIUM mode  -  writer does not need it
        } break;
        default:
          vError("vgId:%d, unexpected subfield type of snap info. typ:%d", TD_VID(pVnode), subField->typ);
          TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_DATA_FMT, lino, _exit);
          goto _exit;
      }
    }

    vInfo("vgId:%d, vnode snap writer supported tsdb rep of format:%d", TD_VID(pVnode), tsdbOpts.format);
  }

_exit:
  if (code) {
    vError("vgId:%d %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
  }
  return code;
}

extern int32_t tsdbDisableAndCancelAllBgTask(STsdb *pTsdb);
extern void    tsdbEnableBgTask(STsdb *pTsdb);

static int32_t vnodeCancelAndDisableAllBgTask(SVnode *pVnode) {
  TAOS_CHECK_RETURN(tsdbDisableAndCancelAllBgTask(pVnode->pTsdb));
  TAOS_CHECK_RETURN(vnodeSyncCommit(pVnode));
  return 0;
}

static int32_t vnodeEnableBgTask(SVnode *pVnode) {
  tsdbEnableBgTask(pVnode->pTsdb);
  return 0;
}

int32_t vnodeSnapWriterOpen(SVnode *pVnode, SSnapshotParam *pParam, SVSnapWriter **ppWriter) {
  int32_t       code = 0;
  int32_t       lino;
  SVSnapWriter *pWriter = NULL;
  int64_t       sver = pParam->start;
  int64_t       ever = pParam->end;

  // Take the write block. A meta compact ("compact ... meta_only") runs in the COMPACT_TASK_ASYNC pool and keeps
  // disableWrite set until it has replaced pMeta, so setting the flag here would let the two pMeta replacements
  // overlap and would let either side clear the other's block while releasing its own.
  //
  // Refuse instead of waiting: this function runs in the vnode-sync thread (the receiver handles the BEGIN message),
  // and a wait as long as a meta compact would stall every other sync message of the vnode (heartbeats, append
  // entries) behind it. The sender gets the error in the reply, stops the snapshot and starts a new one with the next
  // replication heartbeat, the same as when its snapshot reader is refused while disableWrite is set.
  // metaCompacting is set only together with disableWrite; in every other case take disableWrite over as before,
  // including a flag left behind by a snapshot writer whose close failed.
  (void)taosThreadMutexLock(&pVnode->mutex);
  if (pVnode->metaCompacting) {
    (void)taosThreadMutexUnlock(&pVnode->mutex);
    vWarn("vgId:%d, a meta compact is running, refuse to open the snapshot writer, the sender will retry", TD_VID(pVnode));
    *ppWriter = NULL;
    return TSDB_CODE_VND_WRITE_DISABLED;
  }
  pVnode->disableWrite = true;
  (void)taosThreadMutexUnlock(&pVnode->mutex);

  code = vnodeCancelAndDisableAllBgTask(pVnode);
  TSDB_CHECK_CODE(code, lino, _exit);

  // alloc
  pWriter = (SVSnapWriter *)taosMemoryCalloc(1, sizeof(*pWriter));
  if (pWriter == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }
  pWriter->pVnode = pVnode;
  pWriter->sver = sver;
  pWriter->ever = ever;

  // inc commit ID
  pWriter->commitID = ++pVnode->state.commitID;

  // snapshot info
  code = vnodeSnapWriterDealWithSnapInfo(pWriter, pParam);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  if (code) {
    vError("vgId:%d, vnode snapshot writer open failed since %s", TD_VID(pVnode), tstrerror(code));
    if (pWriter) taosMemoryFreeClear(pWriter);
    *ppWriter = NULL;
    // Nobody will call vnodeSnapWriterClose() for a writer that was never handed out, so release here what this call
    // took: the write block and the disabled background tasks. Leaving them set would block every later write.
    if (vnodeEnableBgTask(pVnode) != 0) {
      tsdbError("vgId:%d, failed to enable bg task", TD_VID(pVnode));
    }
    (void)taosThreadMutexLock(&pVnode->mutex);
    pVnode->disableWrite = false;
    (void)taosThreadMutexUnlock(&pVnode->mutex);
  } else {
    vInfo(KEYOP("restore-dnode", "START")
              "vgId:%d, vnode snapshot writer opened, sver:%" PRId64 " ever:%" PRId64 " commit id:%" PRId64,
          TD_VID(pVnode), sver, ever, pWriter->commitID);
    *ppWriter = pWriter;
  }
  return code;
}

int32_t vnodeBackupSnapWriterOpen(SVnode *pVnode, SSnapshotParam *pParam, const char *baseFileSets,
                                  SVSnapWriter **ppWriter) {
  if (pVnode == NULL || pParam == NULL || pParam->data != NULL || ppWriter == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppWriter = NULL;
  TFileSetRangeArray *pRanges = NULL;
  int32_t code = 0;
  if (baseFileSets != NULL) {
    code = tsdbFSetJsonToRangeDiff(baseFileSets, &pRanges);
    if (code != 0) return code;
  }

  code = vnodeSnapWriterOpen(pVnode, pParam, ppWriter);
  if (code != 0) {
    tsdbTFileSetRangeArrayDestroy(&pRanges);
    return code;
  }
  TFileSetRangeArray **ppWriterRanges = vnodeSnapWriterGetTsdbRanges(*ppWriter, SNAP_DATA_TSDB);
  tsdbTFileSetRangeArrayDestroy(ppWriterRanges);
  ppWriterRanges[0] = pRanges;
  return 0;
}

static void vnodeSnapWriterDestroyTsdbRanges(SVSnapWriter *pWriter) {
  int32_t tsdbTyps[TSDB_RETENTION_MAX] = {SNAP_DATA_TSDB, SNAP_DATA_RSMA1, SNAP_DATA_RSMA2};
  for (int32_t j = 0; j < TSDB_RETENTION_MAX; ++j) {
    TFileSetRangeArray **ppRanges = vnodeSnapWriterGetTsdbRanges(pWriter, tsdbTyps[j]);
    if (ppRanges == NULL) continue;
    tsdbTFileSetRangeArrayDestroy(ppRanges);
  }
}

int32_t vnodeSnapWriterClose(SVSnapWriter *pWriter, int8_t rollback, SSnapshot *pSnapshot) {
  int32_t code = 0;
  int32_t bseCloseCode = 0;
  SVnode *pVnode = pWriter->pVnode;

  vnodeSnapWriterDestroyTsdbRanges(pWriter);

  // prepare
  if (pWriter->pTsdbSnapWriter) {
    code = tsdbSnapWriterPrepareClose(pWriter->pTsdbSnapWriter, rollback);
    if (code) goto _exit;
  }

  if (pWriter->pTsdbSnapRAWWriter) {
    code = tsdbSnapRAWWriterPrepareClose(pWriter->pTsdbSnapRAWWriter);
    if (code) goto _exit;
  }

  if (pWriter->pTsdbSnapMEDIUMWriter) {
    code = tsdbSnapMediumWriterPrepareClose(pWriter->pTsdbSnapMEDIUMWriter);
    if (code) goto _exit;
  }
#ifdef USE_RSMA_ORIGIN
  if (pWriter->pRsmaSnapWriter) {
    code = rsmaSnapWriterPrepareClose(pWriter->pRsmaSnapWriter, rollback);
    if (code) goto _exit;
  }
#endif
  // commit json
  if (!rollback) {
    // last.db describes the data files that are about to be replaced. Drop it before anything is
    // committed, so that a crash halfway cannot bring the old values back.
    code = tsdbLastStoreReset(pVnode->pTsdb);
    if (code) goto _exit;

    pWriter->info.state.committed = pWriter->ever;
    pVnode->config = pWriter->info.config;
    // vnode.json and the tsdb runtime keep cache must be updated together.
    // Do this only after the snapshot has been accepted so a rollback keeps
    // the old runtime configuration intact.
    tsdbSetKeepCfg(pVnode->pTsdb, &pVnode->config.tsdbCfg);
    pVnode->state = (SVState){.committed = pWriter->info.state.committed,
                              .applied = pWriter->info.state.committed,
                              .commitID = pWriter->commitID,
                              .commitTerm = pWriter->info.state.commitTerm,
                              .applyTerm = pWriter->info.state.commitTerm};
    pVnode->statis = pWriter->info.statis;
    char dir[TSDB_PATH_LEN] = {0};
    vnodeGetPrimaryPath(pVnode, false, dir, TSDB_PATH_LEN);

    code = vnodeCommitInfo(dir);
    if (code) goto _exit;

  } else {
    vnodeRollback(pWriter->pVnode);
  }

  // commit/rollback sub-system
  if (pWriter->pMetaSnapWriter) {
    code = metaSnapWriterClose(&pWriter->pMetaSnapWriter, rollback);
    if (code) goto _exit;
  }

  if (pWriter->pTsdbSnapWriter) {
    code = tsdbSnapWriterClose(&pWriter->pTsdbSnapWriter, rollback);
    if (code) goto _exit;
  }

  if (pWriter->pTsdbSnapRAWWriter) {
    code = tsdbSnapRAWWriterClose(&pWriter->pTsdbSnapRAWWriter, rollback);
    if (code) goto _exit;
  }

  if (pWriter->pTsdbSnapMEDIUMWriter) {
    code = tsdbSnapMediumWriterClose(&pWriter->pTsdbSnapMEDIUMWriter, rollback);
    if (code) goto _exit;
  }

  if (!rollback) {
    // A rebuild started since the first reset may have read the old files; this invalidates it.
    code = tsdbLastStoreReset(pVnode->pTsdb);
    if (code) goto _exit;
  }
#ifdef USE_TQ
  if (pWriter->pTqSnapHandleWriter) {
    code = tqSnapWriterClose(&pWriter->pTqSnapHandleWriter, rollback);
    if (code) goto _exit;
  }

  if (pWriter->pTqSnapOffsetWriter) {
    code = tqSnapWriterClose(&pWriter->pTqSnapOffsetWriter, rollback);
    if (code) goto _exit;
  }
#endif
#ifdef USE_RSMA_ORIGIN
  if (pWriter->pRsmaSnapWriter) {
    code = rsmaSnapWriterClose(&pWriter->pRsmaSnapWriter, rollback);
    if (code) goto _exit;
  }
#endif

  if (pWriter->pBseSnapWriter) {
    bseCloseCode = bseSnapWriterClose(&pWriter->pBseSnapWriter, rollback);
    if (bseCloseCode) {
      // Do NOT skip the reload below: the snapshot blocks were written directly into the BSE dir
      // under their live file names (CURRENT included), so the on-disk state has already been
      // replaced by the snapshot. Leaving the in-memory tables on the pre-snapshot state would
      // make the next commit serialize the stale file list into CURRENT, dropping the snapshot
      // data. The close/fsync failure is only logged (durability warning) and applying continues.
      vError("vgId:%d, failed to close bse snapshot writer since %s, continue applying the snapshot",
             TD_VID(pVnode), tstrerror(bseCloseCode));
    }
    if (!rollback) {
      // The BSE files were replaced by the snapshot, so the in-memory tables must be rebuilt from
      // them; a failure here leaves BSE only partially recovered.
      code = bseReload(pVnode->pBse);
      if (code) {
        vError("vgId:%d, failed to reload bse after applying the snapshot since %s", TD_VID(pVnode),
               tstrerror(code));
        goto _exit;
      }
    }
  }

  code = vnodeBegin(pVnode);
  if (code) goto _exit;

  // After snapshot apply, reset in-memory txn state and rebuild from the new
  // B+ tree content.  txn.idx was populated during metaSnapWrite; txn.meta
  // was written by metaSnapTxnMetaWrite.  The old in-memory state (from before
  // the snapshot) is now stale and must be replaced.
  if (!rollback) {
    code = vnodeTxnResetForSnapshot(pVnode);
    if (code) goto _exit;
  }

  // Enable the background tasks before releasing disableWrite: a meta compact waits for disableWrite, then disables
  // and cancels the background tasks before it replaces pMeta. Enabling them after the release could switch them back
  // on in the middle of that compact.
  if (vnodeEnableBgTask(pVnode) != 0) {
    tsdbError("vgId:%d, failed to enable bg task", TD_VID(pVnode));
  }
  (void)taosThreadMutexLock(&pVnode->mutex);
  pVnode->disableWrite = false;
  (void)taosThreadMutexUnlock(&pVnode->mutex);

  // bse snapshot writer close/fsync failure was logged above and is not returned: the
  // snapshot files are in place and the vnode is recovered, and returning an error would make
  // the sync receiver close pWriter a second time in rollback mode (vnodeRollback + vnodeBegin
  // on the already applied snapshot).

_exit:
  if (code) {
    vError("vgId:%d, vnode snapshot writer close failed since %s", TD_VID(pWriter->pVnode), tstrerror(code));
    // disableWrite stays set unless the failure happened after the BSE/files were already
    // replaced and the recovery above succeeded, so no meta compact can be running: enabling
    // the tasks here is safe
    if (vnodeEnableBgTask(pVnode) != 0) {
      tsdbError("vgId:%d, failed to enable bg task", TD_VID(pVnode));
    }
  } else {
    vInfo(KEYOP("restore-dnode", "END") "vgId:%d, vnode snapshot writer closed, rollback:%d", TD_VID(pVnode),
          rollback);
    taosMemoryFree(pWriter);
  }
  return code;
}

static int32_t vnodeSnapWriteInfo(SVSnapWriter *pWriter, uint8_t *pData, uint32_t nData) {
  int32_t       code = 0;
  int32_t       lino;
  SVnode       *pVnode = pWriter->pVnode;
  SSnapDataHdr *pHdr = (SSnapDataHdr *)pData;

  if (taosWaitCfgKeyLoaded() != 0) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  // decode info
  code = vnodeDecodeInfo(pHdr->data, &pWriter->info);
  TSDB_CHECK_CODE(code, lino, _exit);

  // change some value
  pWriter->info.state.commitID = pWriter->commitID;

  // modify info as needed
  char dir[TSDB_PATH_LEN] = {0};
  vnodeGetPrimaryPath(pVnode, false, dir, TSDB_PATH_LEN);

  // Keep the target vnode identity and replication topology local.  All other
  // persisted vnode settings come from the snapshot leader, including the
  // database retention settings (keep0/keep1/keep2/keepTimeOffset).
  int32_t  vgId = pVnode->config.vgId;
  int32_t  mountVgId = pVnode->config.mountVgId;
  uint64_t dbId = pVnode->config.dbId;
  char     dbname[TSDB_DB_FNAME_LEN] = {0};
  SSyncCfg syncCfg = pVnode->config.syncCfg;
  tstrncpy(dbname, pVnode->config.dbname, sizeof(dbname));

  pWriter->info.config.vgId = vgId;
  pWriter->info.config.mountVgId = mountVgId;
  pWriter->info.config.dbId = dbId;
  tstrncpy(pWriter->info.config.dbname, dbname, sizeof(pWriter->info.config.dbname));
  pWriter->info.config.syncCfg = syncCfg;

  vInfo("vgId:%d, saved snapshot config, keep0:%d keep1:%d keep2:%d keepTimeOffset:%d", pVnode->config.vgId,
        pWriter->info.config.tsdbCfg.keep0, pWriter->info.config.tsdbCfg.keep1, pWriter->info.config.tsdbCfg.keep2,
        pWriter->info.config.tsdbCfg.keepTimeOffset);
  code = vnodeSaveInfo(dir, &pWriter->info);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  return code;
}

int32_t vnodeSnapWrite(SVSnapWriter *pWriter, uint8_t *pData, uint32_t nData) {
  int32_t       code = 0;
  int32_t       lino;
  SSnapDataHdr *pHdr = (SSnapDataHdr *)pData;
  SVnode       *pVnode = pWriter->pVnode;

  if (!(pHdr->size + sizeof(SSnapDataHdr) == nData)) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pHdr->index != pWriter->index + 1) {
    vError("vgId:%d, unexpected vnode snapshot msg. index:%" PRId64 ", expected index:%" PRId64, TD_VID(pVnode),
           pHdr->index, pWriter->index + 1);
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_MSG, lino, _exit);
  }

  pWriter->index = pHdr->index;

  vDebug("vgId:%d, vnode snapshot write data, index:%" PRId64 " type:%d blockLen:%d", TD_VID(pVnode), pHdr->index,
         pHdr->type, nData);

  switch (pHdr->type) {
    case SNAP_DATA_CFG: {
      code = vnodeSnapWriteInfo(pWriter, pData, nData);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    case SNAP_DATA_META: {
      // meta
      if (pWriter->pMetaSnapWriter == NULL) {
        code = metaSnapWriterOpen(pVnode->pMeta, pWriter->sver, pWriter->ever, &pWriter->pMetaSnapWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      code = metaSnapWrite(pWriter->pMetaSnapWriter, pData, nData);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    case SNAP_DATA_TXN_WAL: {
      code = walSnapTxnWrite(pVnode->pWal, pHdr->data, (uint32_t)pHdr->size);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    case SNAP_DATA_TXN_META: {
      // section 44: bulk-apply finalized-txn records into local txn.meta so
      // that follower-side vnodeTxnRebuildFromMeta Phase 2 can resume vacuum.
      // metaSnapTxnMetaWrite manages its own meta txn (begin/commit/abort).
      code = metaSnapTxnMetaWrite(pVnode->pMeta, pData, nData);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    case SNAP_DATA_TSDB:
    case SNAP_DATA_DEL: {
      // tsdb
      if (pWriter->pTsdbSnapWriter == NULL) {
        code = tsdbSnapWriterOpen(pVnode->pTsdb, pWriter->sver, pWriter->ever, pWriter->pRanges,
                                  &pWriter->pTsdbSnapWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      code = tsdbSnapWrite(pWriter->pTsdbSnapWriter, pHdr);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    case SNAP_DATA_RAW: {
      // tsdb
      if (pWriter->pTsdbSnapRAWWriter == NULL) {
        code = tsdbSnapRAWWriterOpen(pVnode->pTsdb, pWriter->ever, &pWriter->pTsdbSnapRAWWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      code = tsdbSnapRAWWrite(pWriter->pTsdbSnapRAWWriter, pHdr);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    case SNAP_DATA_MEDIUM: {
      if (pWriter->pTsdbSnapMEDIUMWriter == NULL) {
        code = tsdbSnapMediumWriterOpen(pVnode->pTsdb, pWriter->ever, &pWriter->pTsdbSnapMEDIUMWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      code = tsdbSnapMediumWrite(pWriter->pTsdbSnapMEDIUMWriter, pHdr);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
#ifdef USE_TQ
    case SNAP_DATA_TQ_HANDLE: {
      // tq handle
      if (pWriter->pTqSnapHandleWriter == NULL) {
        code = tqSnapWriterOpen(pVnode->pTq, pWriter->sver, pWriter->ever, &pWriter->pTqSnapHandleWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      code = tqSnapHandleWrite(pWriter->pTqSnapHandleWriter, pData, nData);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    case SNAP_DATA_TQ_OFFSET: {
      // tq offset
      if (pWriter->pTqSnapOffsetWriter == NULL) {
        code = tqSnapWriterOpen(pVnode->pTq, pWriter->sver, pWriter->ever, &pWriter->pTqSnapOffsetWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      code = tqSnapOffsetWrite(pWriter->pTqSnapOffsetWriter, pData, nData);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
#endif
#ifdef USE_RSMA_ORIGIN
    case SNAP_DATA_RSMA1:
    case SNAP_DATA_RSMA2:
    case SNAP_DATA_QTASK: {
      // rsma1/rsma2/qtask for rsma
      if (pWriter->pRsmaSnapWriter == NULL) {
        code = rsmaSnapWriterOpen(pVnode->pSma, pWriter->sver, pWriter->ever, (void **)pWriter->pRsmaRanges,
                                  &pWriter->pRsmaSnapWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      code = rsmaSnapWrite(pWriter->pRsmaSnapWriter, pData, nData);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
#endif
    case SNAP_DATA_BSE: {
      if (pWriter->pBseSnapWriter == NULL) {
        code = bseSnapWriterOpen(pVnode->pBse, pWriter->sver, pWriter->ever, &pWriter->pBseSnapWriter);
        TSDB_CHECK_CODE(code, lino, _exit);
      }
      code = bseSnapWriterWrite(pWriter->pBseSnapWriter, pData, nData);
      TSDB_CHECK_CODE(code, lino, _exit);
    } break;
    default:
      break;
  }
_exit:
  if (code) {
    vError("vgId:%d, vnode snapshot write failed since %s, index:%" PRId64 " type:%d nData:%d", TD_VID(pVnode),
           tstrerror(code), pHdr->index, pHdr->type, nData);
  }
  return code;
}

int32_t vnodeGetSnapSendProgress(SVnode *pVnode, int32_t dnodeId, SSnapSendVnodeInfo *pInfo) {
  if (pVnode == NULL || pInfo == NULL) return -1;

  STsdb *pTsdb = pVnode->pTsdb;
  if (pTsdb == NULL) return -1;

  (void)taosThreadRwlockRdlock(&pTsdb->snapStatLock);

  // Progress is already bucketed by target follower dnodeId in pSnapBuckets; here we aggregate all buckets and return to the upper-layer RPC.
  // If there are no buckets (no snapshot send in progress), return -1 to indicate there is no progress to report.
  if (pTsdb->pSnapBuckets == NULL || taosArrayGetSize(pTsdb->pSnapBuckets) == 0) {
    (void)taosThreadRwlockUnlock(&pTsdb->snapStatLock);
    return -1;
  }

  int32_t numBuckets      = (int32_t)taosArrayGetSize(pTsdb->pSnapBuckets);
  int32_t sumTotal        = 0;  // sum of totalFileSets across all buckets
  int32_t sumFinished     = 0;  // sum of finishedFileSets across all buckets
  int32_t sumFileSetCount = 0;  // sum of fileSetCount across all buckets (used to allocate the concatenated array)
  int64_t earliestStart   = 0;  // minimum of all non-zero startTime values; stays 0 if all are 0

  // First pass: aggregate scalars and count the total number of filesets to concatenate
  for (int32_t b = 0; b < numBuckets; b++) {
    SSnapSendTargetBucket *pBucket = (SSnapSendTargetBucket *)taosArrayGet(pTsdb->pSnapBuckets, b);
    if (pBucket == NULL || pBucket->pStat == NULL) continue;  // skip empty buckets
    SSnapSendVnodeStat *pStat = pBucket->pStat;
    sumTotal    += pStat->totalFileSets;
    sumFinished += pStat->finishedFileSets;
    sumFileSetCount += pStat->fileSetCount;
    if (pStat->startTime != 0 && (earliestStart == 0 || pStat->startTime < earliestStart)) {
      earliestStart = pStat->startTime;  // take the earliest non-zero start time
    }
  }

  pInfo->vgId             = TD_VID(pVnode);
  pInfo->dnodeId          = dnodeId;
  pInfo->totalFileSets    = sumTotal;
  pInfo->finishedFileSets = sumFinished;
  pInfo->startTime        = earliestStart;

  pInfo->fileSetCount  = 0;
  pInfo->pFileSetInfos = NULL;

  // Second pass: concatenate every bucket's fileset details into one contiguous array so the upper layer can show each fileset's transfer progress
  if (sumFileSetCount > 0) {
    pInfo->pFileSetInfos = taosMemoryCalloc(sumFileSetCount, sizeof(SSnapSendFileSetInfo));
    if (pInfo->pFileSetInfos != NULL) {
      pInfo->fileSetCount = sumFileSetCount;
      int32_t w = 0;  // write cursor for the destination array
      for (int32_t b = 0; b < numBuckets; b++) {
        SSnapSendTargetBucket *pBucket = (SSnapSendTargetBucket *)taosArrayGet(pTsdb->pSnapBuckets, b);
        if (pBucket == NULL || pBucket->pStat == NULL) continue;  // skip empty buckets
        SSnapSendVnodeStat *pStat = pBucket->pStat;
        if (pStat->pFileSetStats == NULL) continue;  // skip if there are no details
        for (int32_t i = 0; i < pStat->fileSetCount && w < sumFileSetCount; i++) {
          SSnapSendFileSetStat *pFs   = &pStat->pFileSetStats[i];
          SSnapSendFileSetInfo *pDest = &pInfo->pFileSetInfos[w++];
          pDest->fid               = pFs->fid;
          pDest->fileCount         = pFs->fileCount;
          pDest->finishedFileCount = pFs->finishedFileCount;
          pDest->totalSize         = pFs->totalSize;
          pDest->readSize          = pFs->readSize;
          pDest->startTime         = pFs->startTime;
          pDest->sver              = pFs->sver;
          pDest->ever              = pFs->ever;
          pDest->transferType      = pFs->transferType;
        }
      }
    } else {
      // Allocation failed: best-effort, return only scalar progress and leave details empty
      pInfo->fileSetCount  = 0;
      pInfo->pFileSetInfos = NULL;
    }
  }

  (void)taosThreadRwlockUnlock(&pTsdb->snapStatLock);

  // This RPC is on-demand / low-frequency, so an info-level log helps investigate "which target the progress is shown on" issues
  vInfo("vgId:%d, get snap send progress: numBuckets:%d totalFileSets:%d finishedFileSets:%d", TD_VID(pVnode),
        numBuckets, sumTotal, sumFinished);
  return 0;
}
