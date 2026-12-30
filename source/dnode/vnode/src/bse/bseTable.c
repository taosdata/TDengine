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
#include "bseCache.h"
#include "tencode.h"
#include "bseSnapshot.h"
#include "bseTable.h"
#include "bseTableMgt.h"
#include "crypt.h"
#include "osMemPool.h"
#include "vnodeInt.h"

// table footer func
static int32_t footerEncode(STableFooter *pFooter, char *buf);
static int32_t footerDecode(STableFooter *pFooter, char *buf);

// block handle func
static int32_t blkHandleEncode(SBlkHandle *pHandle, char *buf);
static int32_t blkHandleDecode(SBlkHandle *pHandle, char *buf);

// table meta func
static int32_t metaBlockEncode(SMetaBlock *pMeta, char *buf);
static int32_t metaBlockDecode(SMetaBlock *pMeta, char *buf);

static int32_t metaBlockAdd(SBlock *p, SMetaBlock *pMeta);
static int32_t metaBlockGet(SBlock *p, SMetaBlock *pMeta);

// table footer func
static int32_t footerEncode(STableFooter *pFooter, char *buf);
static int32_t footerDecode(STableFooter *pFooter, char *buf);

// block func
static int32_t blockCreate(int32_t cap, SBlock **pBlock);
static void    blockDestroy(SBlock *pBlock);
static int32_t blockPut(SBlock *pBlock, int64_t seq, uint8_t *value, int32_t len);
static int32_t blockAppendBatch(SBlock *p, uint8_t *value, int32_t len);
static int32_t blockEsimateSize(SBlock *pBlock, int32_t extra);
static void    blockClear(SBlock *pBlock);
static int32_t blockSeek(SBlock *p, int64_t seq, uint8_t **pValue, int32_t *len);
static int8_t  blockGetType(SBlock *p);

static int32_t blockSeekMeta(SBlock *p, int64_t seq, SMetaBlock *pMeta);
static int32_t blockGetAllMeta(SBlock *p, SArray *pResult);
static int32_t metaBlockAddIndex(SBlock *p, SBlkHandle *pInfo);

static int32_t tableMetaWriterInit(SBTableMeta *pMeta, char *name, SBtableMetaWriter **ppWriter);
static int32_t tableMetaWriterCommit(SBtableMetaWriter *pMeta);
static void    tableMetaWriterClose(SBtableMetaWriter *p);
static int32_t tableMetaWriteAppendRawBlock(SBtableMetaWriter *pMeta, SBlockWrapper *pBlock, SBlkHandle *pBlkHandle);

static int32_t tableMetaReaderInit(SBTableMeta *pMeta, char *name, SBtableMetaReader **ppReader);
static void    tableMetaReaderClose(SBtableMetaReader *p);
static int32_t tableMetaReaderLoadIndex(SBtableMetaReader *p);

static int32_t tableMetaOpenFile(SBtableMetaWriter *pMeta, int8_t read, char *name);

static int32_t tableMetaReaderOpenIter(SBtableMetaReader *pReader, SBtableMetaReaderIter **pIter);
static int32_t tableMetaReaderIterNext(SBtableMetaReaderIter *pIter, SBlockWrapper *pDataWrapper,
                                       SBlkHandle *dstHandle);
static void    tableMetaReaderIterClose(SBtableMetaReaderIter *p);

// STable builder func
static int32_t tableBuilderGetBlockSize(STableBuilder *p);
static int32_t tableBuilderLoadBlock(STableBuilder *p, SBlkHandle *pHandle, SBlockWrapper *pBlkWrapper);
static int32_t tableBuilderSeek(STableBuilder *p, SBlkHandle *pHandle, int64_t seq, uint8_t **pValue, int32_t *len);
static void    tableBuilderUpdateBlockRange(STableBuilder *p, SBlockItemInfo *pInfo);
static void    tableBuildUpdateTableRange(STableBuilder *p, SBlockItemInfo *pInfo);

// STable pReaderMgt func

static int32_t tableReaderInitMeta(STableReader *p, SBlock *pBlock);

static int32_t tableReaderLoadRawBlock(STableReader *p, SBlkHandle *pHandle, SBlockWrapper *pBlkWrapper);
static int32_t tableReaderLoadRawMeta(STableReader *p, SBlkHandle *pHandle, SBlockWrapper *blkWrapper);
static int32_t tableReaderLoadRawMetaIndex(STableReader *p, SBlockWrapper *blkWrapper);
static int32_t tableReaderLoadRawFooter(STableReader *p, SBlockWrapper *blkWrapper);

static int32_t tableOpenFile(char *name, int8_t read, TdFilePtr *pFile, int64_t *size);
static int32_t tableFlushBlock(TdFilePtr pFile, SBlkHandle *pHandle, SBlockWrapper *pBlk, int32_t *nWrite);
static int32_t tableLoadBlock(TdFilePtr pFile, SBlkHandle *pHandle, SBlockWrapper *pBlk);
static int32_t tableLoadRawBlock(TdFilePtr pFile, SBlkHandle *pHandle, SBlockWrapper *pBlk, int8_t checkSum);

/*---block formate----*/
//---datatype--|---len---|--data---|--rawdatasize---|--compressType---|---checksum---|
//- int8_t   |  int32_t | uint8_t[] |    int32_t     |      int8_t     |    TSCKSUM|
#define BLOCK_ROW_SIZE_OFFSET(p)      (sizeof(SBlock) + (p)->len)
#define BLOCK_ROW_SIZE(p)             BLOCK_ROW_SIZE_OFFSET(p)
#define BLOCK_COMPRESS_TYPE_OFFSET(p) (BLOCK_ROW_SIZE_OFFSET(p) + sizeof(int32_t))
#define BLOCK_CHECKSUM_OFFSET(p)      (BLOCK_COMPRESS_TYPE_OFFSET(p) + sizeof(int8_t))
#define BLOCK_TOTAL_SIZE(p)           (BLOCK_CHECKSUM_OFFSET(p) + sizeof(TSCKSUM))

#define BLOCK_SET_ROW_SIZE(p, size) *(int32_t *)((char *)(p) + BLOCK_ROW_SIZE_OFFSET(p)) = (size)
#define BLOCK_GET_ROW_SIZE(p)       *(int32_t *)((char *)(p) + BLOCK_ROW_SIZE_OFFSET(p))

#define BLOCK_SET_COMPRESS_TYPE(p, type) *(int8_t *)((char *)(p) + BLOCK_COMPRESS_TYPE_OFFSET(p)) = (type)
#define BLOCK_GET_COMPRESS_TYPE(p)       *(int8_t *)((char *)(p) + BLOCK_COMPRESS_TYPE_OFFSET(p))

#define BLOCK_TAIL_LEN (sizeof(int32_t) + sizeof(int8_t) + sizeof(TSCKSUM))

#define COMREPSS_DATA_SET_TYPE_AND_RAWLEN(p, len, type, rawLen) \
  do {                                                          \
    *(int32_t *)((char *)(p) + len) = (rawLen);                 \
    *(int8_t *)((char *)(p) + len + sizeof(int32_t)) = (type);  \
  } while (0);
#define COMPRESS_DATA_GET_TYPE_AND_RAWLEN(p, len, type, rawLen)                 \
  do {                                                                          \
    (rawLen) = *(int32_t *)((char *)(p) + len - BLOCK_TAIL_LEN);                \
    (type) = *(int8_t *)((char *)(p) + len - BLOCK_TAIL_LEN + sizeof(int32_t)); \
  } while (0);

int32_t tableBuilderSeek(STableBuilder *p, SBlkHandle *pHandle, int64_t seq, uint8_t **pValue, int32_t *len) {
  int32_t code = 0;
  int32_t lino = 0;

  SBlockWrapper blockWrapper = {0};

  code = tableBuilderLoadBlock(p, pHandle, &blockWrapper);
  TSDB_CHECK_CODE(code, lino, _error);

  code = blockSeek(blockWrapper.data, seq, pValue, len);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("failed to seek data from table builder at lino %d ince %s", lino, tstrerror(code));
  }
  blockWrapperCleanup(&blockWrapper);
  return code;
}

int32_t tableBuilderLoadBlock(STableBuilder *p, SBlkHandle *pHandle, SBlockWrapper *pBlkWrapper) {
  int32_t code = 0;
  int32_t lino = 0;
  code = blockWrapperInit(pBlkWrapper, pHandle->size);
  TSDB_CHECK_CODE(code, lino, _error);

  // Set pBse pointer for encryption/decryption
  pBlkWrapper->pBse = p->pBse;

  code = tableLoadBlock(p->pDataFile, pHandle, pBlkWrapper);
_error:
  if (code != 0) {
    bseError("failed to load block from table builder at lino %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableBuilderOpen(int64_t ts, STableBuilder **pBuilder, SBse *pBse) {
  int32_t code = 0;
  int32_t lino = 0;

  char name[TSDB_FILENAME_LEN] = {0};
  char path[TSDB_FILENAME_LEN] = {0};
  bseBuildDataName(ts, name);
  bseBuildFullName(pBse, name, path);

  STableBuilder *p = taosMemoryCalloc(1, sizeof(STableBuilder));
  if (p == NULL) {
    TSDB_CHECK_CODE(terrno, lino, _error);
  }
  p->timestamp = ts;
  memcpy(p->name, name, strlen(name));

  p->blockCap = BSE_BLOCK_SIZE(pBse);

  code = bseMemTableCreate(&p->pMemTable, BSE_BLOCK_SIZE(pBse));
  TSDB_CHECK_CODE(code, lino, _error);

  p->compressType = BSE_COMPRESS_TYPE(pBse);
  TSDB_CHECK_CODE(code, lino, _error);

  seqRangeReset(&p->tableRange);
  seqRangeReset(&p->blockRange);

  p->pBse = pBse;
  code = tableOpenFile(path, 0, &p->pDataFile, &p->offset);
  p->blockCap = BSE_BLOCK_SIZE(pBse);

  *pBuilder = p;
  p->pMemTable->pTableBuilder = p;

_error:
  if (code != 0) {
    (void)tableBuilderClose(p, 0);
    bseError("failed to open table builder at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableBuilderGetMetaBlock(STableBuilder *p, SArray **pMetaBlock) {
  return bseMemTablGetMetaBlock(p->pImmuMemTable, pMetaBlock);
}

int32_t tableBuilderAddMeta(STableBuilder *p, SBlkHandle *pHandle, int8_t immu) {
  int32_t code = 0;
  int32_t lino = 0;

  STableMemTable *pMemTable = immu ? p->pImmuMemTable : p->pMemTable;

  code = bseMemTableRef(pMemTable);
  TAOS_CHECK_GOTO(code, &lino, _error);

  code = bseMemTablePush(pMemTable, pHandle);
  TAOS_CHECK_GOTO(code, &lino, _error);

  seqRangeReset(&pMemTable->range);
_error:
  bseMemTableUnRef(pMemTable);
  return code;
}
int32_t tableBuilderSetBlockInfo(STableMemTable *pMemTable) {
  int32_t        code = 0;
  int32_t        lino = 0;
  SBlockWrapper *pWp = &pMemTable->pBlockWrapper;

  code = blockWrapperResize(pWp, BLOCK_TOTAL_SIZE((SBlock *)(pWp->data)) + pWp->kvSize);
  TSDB_CHECK_CODE(code, lino, _error);

  SBlock *pBlock = (SBlock *)pWp->data;

  pBlock->offset = pBlock->len;
  memcpy(pBlock->data + pBlock->len, pWp->kvBuffer, pWp->kvSize);
  pBlock->len += pWp->kvSize;
  pBlock->version = BSE_DATA_VER;
_error:
  return code;
}
// encrypt the data part of a block (everything before BLOCK_TAIL_LEN) into a new buffer,
// keeping the tail (raw size, compress type, checksum slot) in the clear so the reader can
// size its buffers before decrypting. When padMark is set, the pad region carries its own
// length in every pad byte (PKCS7-like, always 1..16 bytes) so the reader can recover the
// exact plaintext length - decompressors reject the trailing bytes that plain zero padding
// would leave behind. On success *ppEncrypted holds the new buffer (caller frees it) and
// *pEncryptedLen the new total length; both stay untouched when encryption is off
static int32_t tableBlockEncrypt(SBse *pBse, uint8_t *pWrite, int32_t len, int8_t padMark, uint8_t **ppEncrypted,
                                 int32_t *pEncryptedLen) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pBse == NULL || pBse->cfg.encryptKey[0] == '\0') {
    return 0;
  }

  // len must cover the unencrypted tail; a short len would make plainDataLen negative
  // and the memcpy below read out of bounds
  if (len <= BLOCK_TAIL_LEN || pWrite == NULL || ppEncrypted == NULL || pEncryptedLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t plainDataLen = len - BLOCK_TAIL_LEN;
  // padMark forces at least one pad byte, otherwise the pad length could not be recorded.
  // Note the double parentheses: ENCRYPTED_LEN does not parenthesize its argument
  int32_t cryptedLen = padMark ? ENCRYPTED_LEN((plainDataLen + 1)) : ENCRYPTED_LEN(plainDataLen);
  int32_t padLen = cryptedLen - plainDataLen;

  uint8_t *encryptBuf = taosMemoryMalloc(cryptedLen + BLOCK_TAIL_LEN);
  if (encryptBuf == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  (void)memset(encryptBuf, padMark ? padLen : 0, cryptedLen);
  (void)memcpy(encryptBuf, pWrite, plainDataLen);

  // Encrypt using CBC
  SCryptOpts opts = {0};
  opts.len = cryptedLen;
  opts.source = (char *)encryptBuf;
  opts.result = (char *)encryptBuf;  // Encrypt in place
  opts.unitLen = 16;
  opts.pOsslAlgrName = pBse->cfg.encryptAlgrName;
  tstrncpy((char *)opts.key, pBse->cfg.encryptKey, ENCRYPT_KEY_LEN + 1);

  int32_t count = CBC_Encrypt(&opts);
  if (count != opts.len) {
    taosMemoryFree(encryptBuf);
    // CBC_Encrypt does not guarantee terrno on short counts: with terrno left 0 the
    // function would return success with ppEncrypted unset and the caller would flush
    // the PLAINTEXT block to disk while the read side expects ciphertext. Default to
    // a corruption error explicitly.
    code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _error);
  }

  // Copy BLOCK_TAIL_LEN (compression info) unencrypted
  (void)memcpy(encryptBuf + cryptedLen, pWrite + plainDataLen, BLOCK_TAIL_LEN);

  *ppEncrypted = encryptBuf;
  *pEncryptedLen = cryptedLen + BLOCK_TAIL_LEN;

_error:
  return code;
}

int32_t tableBuilderFlush(STableBuilder *p, int8_t type, int8_t immutable) {
  int32_t code = 0;
  int32_t lino = 0;
  int8_t  inLock = 0;

  if (p == NULL) return code;
  STableMemTable *pMemTable = immutable ? p->pImmuMemTable : p->pMemTable;
  int32_t         valueLen = 0;
  int8_t          indexAppended = 0;

  SBlockWrapper wrapper = {0};
  uint8_t      *encryptBuf = NULL;
  code = bseMemTableRef(pMemTable);
  TSDB_CHECK_CODE(code, lino, _error);

  if (immutable) {
    taosWLockLatch(&pMemTable->latch);
    inLock = 1;
  }

  // tableBuilderSetBlockInfo appends the meta index (kvBuffer) right after the values and
  // grows pBlock->len by kvSize. An immutable flush that fails keeps the block wrapper so
  // the next retry re-flushes the same data, so remember the values-only length and roll
  // back the index append on failure - otherwise the retry appends the index a second time
  // and the block carries a duplicate, stale index
  valueLen = ((SBlock *)pMemTable->pBlockWrapper.data)->len;
  code = tableBuilderSetBlockInfo(pMemTable);
  TSDB_CHECK_CODE(code, lino, _error);
  indexAppended = 1;

  SBlock *pBlk = pMemTable->pBlockWrapper.data;
  if (pBlk->len == 0) {
    goto _error;
  }

  int8_t compressType = BSE_COMPRESS_TYPE(p->pBse);

  uint8_t *pWrite = (uint8_t *)pBlk;
  int32_t  len = BLOCK_TOTAL_SIZE(pBlk);

  pBlk->type = type;

  BLOCK_SET_COMPRESS_TYPE(pBlk, compressType);
  BLOCK_SET_ROW_SIZE(pBlk, BLOCK_ROW_SIZE(pBlk));

  if (compressType != kNoCompres) {
    code = blockWrapperInit(&wrapper, len + 16);
    TSDB_CHECK_CODE(code, lino, _error);

    int32_t compressSize = wrapper.cap;
    code = bseCompressData(compressType, pWrite, BLOCK_ROW_SIZE(pBlk), wrapper.data, &compressSize);
    if (code != 0) {
      bseWarn("failed to compress data since %s, not set compress", tstrerror(TSDB_CODE_THIRDPARTY_ERROR));

      blockWrapperCleanup(&wrapper);
      BLOCK_SET_COMPRESS_TYPE(pBlk, kNoCompres);
      BLOCK_SET_ROW_SIZE(pBlk, BLOCK_ROW_SIZE(pBlk));
    } else {
      int32_t rawSize = BLOCK_ROW_SIZE(pBlk);
      COMREPSS_DATA_SET_TYPE_AND_RAWLEN(wrapper.data, compressSize, compressType, rawSize);
      len = compressSize + BLOCK_TAIL_LEN;

      pWrite = (uint8_t *)wrapper.data;
    }
  }

  // encrypt the data part when at-rest encryption is on (before the checksum so the reader
  // can verify the encrypted bytes first): the builder read path (tableBuilderLoadBlock)
  // always decrypts with the cfg key, and writing plaintext here would both leave blob data
  // unencrypted on disk and make reads of uncommitted data fail with FILE_CORRUPTED.
  // padMark=1: data blocks may be compressed, and the reader needs the exact compressed
  // length to decompress, which zero padding would not preserve
  code = tableBlockEncrypt(p->pBse, pWrite, len, 1, &encryptBuf, &len);
  TSDB_CHECK_CODE(code, lino, _error);
  if (encryptBuf != NULL) {
    pWrite = encryptBuf;
  }

  code = taosCalcChecksumAppend(0, (uint8_t *)pWrite, len);
  TSDB_CHECK_CODE(code, lino, _error);

  SBlkHandle handle = {.size = len, .offset = p->offset, .range = pMemTable->range};

  bseDebug("bse flush at offset %" PRId64 " len: %d, block range sseq:%" PRId64 ", eseq:%" PRId64 "", p->offset, len,
           handle.range.sseq, handle.range.eseq);

  // writer side stays lseek+write: puts (apply worker) and commits (commit thread) both
  // take the builder-mgt rwlock in write mode for their whole flush (see
  // tableBuilderMgtPutBatch / tableBuilderMgtCommit), which serializes access to p->offset
  // and this fd - the single-writer contract alone would not cover the commit thread
  int64_t n = taosLSeekFile(p->pDataFile, handle.offset, SEEK_SET);
  if (n < 0) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  int64_t nwrite = taosWriteFile(p->pDataFile, (uint8_t *)pWrite, len);
  if (nwrite != len) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _error);
  }
  p->offset += len;

  code = tableBuilderAddMeta(p, &handle, immutable);

_error:
  if (code != 0) {
    bseError("failed to flush table builder at line %d since %s", lino, tstrerror(code));
  }

  if (pMemTable != NULL) {
    // clear after a successful immutable flush as well: a commit that fails AFTER the flush
    // (fsync or meta) is retried by tableBuilderMgtCommit, and a leftover block here would
    // be merged with its kv buffer a second time and rewritten as a duplicate block with a
    // duplicate handle. On failure keep it so the retry can re-flush the same data, but
    // drop the index append done above so the retry starts from the values-only block
    if (!immutable || code == 0) {
      blockWrapperClear(&pMemTable->pBlockWrapper);
    } else if (indexAppended && pMemTable->pBlockWrapper.data != NULL) {
      ((SBlock *)pMemTable->pBlockWrapper.data)->len = valueLen;
    }
    if (inLock) {
      taosWUnLockLatch(&pMemTable->latch);
    }
    bseMemTableUnRef(pMemTable);
  }
  blockWrapperCleanup(&wrapper);
  taosMemoryFree(encryptBuf);
  return code;
}

void tableBuildUpdateTableRange(STableBuilder *p, SBlockItemInfo *pInfo) {
  SSeqRange range = {.sseq = pInfo->seq, .eseq = pInfo->seq};
  seqRangeUpdate(&p->tableRange, &range);
}

void tableBuilderUpdateBlockRange(STableBuilder *p, SBlockItemInfo *pInfo) {
  SSeqRange range = {.sseq = pInfo->seq, .eseq = pInfo->seq};
  seqRangeUpdate(&p->blockRange, &range);
}
void memtableUpdateBlockRange(STableMemTable *p, SBlockItemInfo *pInfo) {
  SSeqRange range = {.sseq = pInfo->seq, .eseq = pInfo->seq};
  seqRangeUpdate(&p->range, &range);
  seqRangeUpdate(&p->tableRange, &range);
}

// table block data
// data1 data2 data3 data4 k1v1 k2v2, k3,v3 compresss size raw_size
//|seq len value|seq len value| seq len value| seq len value|
int32_t tableBuilderPut(STableBuilder *p, SBseBatch *pBatch) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t len = 0, offset = 0;
  int8_t  inLock = 0;

  code = bseMemTableRef(p->pMemTable);
  if (code != 0) {
    return code;
  }

  taosWLockLatch(&p->pMemTable->latch);
  inLock = 1;

  SBlockWrapper *pBlockWrapper = &p->pMemTable->pBlockWrapper;

  for (int32_t i = 0; i < taosArrayGetSize(pBatch->pSeq);) {
    SBlockItemInfo *pInfo = taosArrayGet(pBatch->pSeq, i);
    if (i == 0 || i == taosArrayGetSize(pBatch->pSeq) - 1) {
      tableBuildUpdateTableRange(p, pInfo);
      // Do NOT update the memtable range here: this item may not fit in the current
      // block and trigger a flush below.  The flushed block's handle takes its range
      // from pMemTable->range, so counting a not-yet-accepted item here makes that
      // handle claim the seq while its block does not contain it, and the seq becomes
      // unreadable.  The accept branch updates the range for the items it really takes.
    }

    // A single value can be larger than one BSE block (e.g. a 16MB BLOB against the
    // default 16MB block size).  In that case the block stays empty, so flushing it
    // makes no progress and the loop would spin forever.  Accept the oversized value
    // into its own block instead; blockWrapperResize() grows the buffer past blockCap.
    // Note the size test is required: an empty block must still reject values that
    // would overflow it together with the ones already accepted (len > 0).
    bool oversized =
        (pBlockWrapper->kvSize == 0 && len == 0 &&
         blockWrapperSize(pBlockWrapper, pInfo->size) >= tableBuilderGetBlockSize(p));

    if (atomic_load_8(&p->hasImmuMemTable) || oversized ||
        (blockWrapperSize(pBlockWrapper, len + pInfo->size) < tableBuilderGetBlockSize(p))) {
      i++;
      len += pInfo->size;
      tableBuilderUpdateBlockRange(p, pInfo);
      memtableUpdateBlockRange(p->pMemTable, pInfo);

      code = blockWrapperPushMeta(pBlockWrapper, pInfo->seq, NULL, pInfo->size);
      TSDB_CHECK_CODE(code, lino, _error);

      bseTrace("start to insert  bse table builder mem %p, idx %d", p->pMemTable, i);
    } else {
      if (len > 0) {
        offset += blockAppendBatch(pBlockWrapper->data, pBatch->buf + offset, len);
      }
      bseTrace("start to flush bse table builder mem %p", p->pMemTable);
      code = tableBuilderFlush(p, BSE_TABLE_DATA_TYPE, 0);
      TSDB_CHECK_CODE(code, lino, _error);
      len = 0;
    }
  }

  if (offset < pBatch->len) {
    int32_t size = pBatch->len - offset;
    if (size > 0) {
      code = blockWrapperResize(pBlockWrapper,
                                size + BLOCK_TOTAL_SIZE((SBlock *)(pBlockWrapper->data)) + pBlockWrapper->kvSize);
      TSDB_CHECK_CODE(code, lino, _error);
    }

    if (blockAppendBatch(pBlockWrapper->data, pBatch->buf + offset, size) != size) {
      code = TSDB_CODE_INVALID_PARA;
    }
  }
_error:
  if (code != 0) {
    bseError("failed to append batch since %s", tstrerror(code));
  }
  if (inLock) {
    taosWUnLockLatch(&p->pMemTable->latch);
  }

  bseMemTableUnRef(p->pMemTable);
  return code;
}

int32_t tableBuilderTruncFile(STableBuilder *p, int64_t size) {
  int32_t code = 0;
  int32_t lino = 0;

  if (p->pDataFile == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  code = taosFtruncateFile(p->pDataFile, size);
  TSDB_CHECK_CODE(code, lino, _error);
  // keep the write cursor consistent with the truncated file: handles are recorded at
  // p->offset, and leaving it at the pre-truncate size would point future writes and
  // lookups past the end of the file
  p->offset = size;

_error:
  if (code != 0) {
    bseError("failed to truncate file since %s", tstrerror(code));
  }
  return code;
}

int32_t compareFunc(const void *pLeft, const void *pRight) {
  SBlkHandle *p1 = (SBlkHandle *)pLeft;
  SBlkHandle *p2 = (SBlkHandle *)pRight;
  if (p1->range.sseq > p2->range.sseq) {
    return 1;
  } else if (p1->range.sseq < p2->range.sseq) {
    return -1;
  }
  return 0;
}
int32_t findTargetBlock(SArray *pMetaHandle, int64_t seq) {
  SBlkHandle handle = {.range = {.sseq = seq, .eseq = seq}};
  return taosArraySearchIdx(pMetaHandle, &handle, compareFunc, TD_LE);
}

int32_t findInMemtable(STableMemTable *p, int64_t seq, uint8_t **value, int32_t *len) {
  int32_t code = 0;
  int8_t  inBuf = 1;
  int32_t lino = 0;
  if (p == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }

  code = bseMemTableRef(p);
  if (code != 0) {
    return code;
  }

  // under the latch do only the range checks and copy the target handle out; the pread in
  // tableBuilderSeek runs AFTER the latch is released so disk IO never blocks writers or
  // other readers. The handle is a stack copy (the array may be reallocated by a flush once
  // the latch is dropped), the block bytes it points to never move, and the builder is kept
  // alive by the caller's bse rwlock
  SBlkHandle handle = {0};

  taosRLockLatch(&p->latch);

  if (!seqRangeContains(&p->tableRange, seq)) {
    // NOTE the assignment: TSDB_CHECK_CODE without `code =` only jumps, and returning the
    // untouched 0 turned "not found" into a FAKE SUCCESS with untouched out-params
    // (NULL value, len 0) - callers then skip the fallback lookup and hand empties up
    code = TSDB_CODE_NOT_FOUND;
    lino = __LINE__;
    goto _unlock;
  }

  if (taosArrayGetSize(p->pMetaHandle) > 0) {
    SBlkHandle *pHandle = taosArrayGetLast(p->pMetaHandle);
    if (!seqRangeIsGreater(&pHandle->range, seq)) {
      inBuf = 0;
      int32_t idx = findTargetBlock(p->pMetaHandle, seq);
      if (idx < 0) {
        code = TSDB_CODE_OUT_OF_RANGE;
        lino = __LINE__;
        goto _unlock;
      }
      handle = *(SBlkHandle *)taosArrayGet(p->pMetaHandle, idx);
    }
  }

  if (inBuf == 1) {
    code = blockWrapperSeek(&p->pBlockWrapper, seq, value, len);
    if (code != 0) {
      lino = __LINE__;
      bseInfo("mem table range [%" PRId64 ", %" PRId64 "]", p->tableRange.sseq, p->tableRange.eseq);
    }
  }

_unlock:
  taosRUnLockLatch(&p->latch);

  if (code == 0 && inBuf == 0) {
    code = tableBuilderSeek(p->pTableBuilder, &handle, seq, value, len);
    if (code != 0) {
      lino = __LINE__;
    }
  }

  bseMemTableUnRef(p);
  if (code != 0) {
    bseInfo("failed to find seq %" PRId64 " in memtable %p at line %d since %s", seq, p, lino, tstrerror(code));
  }
  return code;
}
int32_t tableBuilderGet(STableBuilder *p, int64_t seq, uint8_t **value, int32_t *len) {
  int32_t code = 0;
  if (p == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }

  code = findInMemtable(p->pMemTable, seq, value, len);
  if (code != 0) {
    code = findInMemtable(p->pImmuMemTable, seq, value, len);
  }
  return code;
}

static void updateTableRange(SBTableMeta *pTableMeta, SArray *pMetaBlock) {
  if (pMetaBlock == NULL) {
    return;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pMetaBlock); i++) {
    SMetaBlock *pMeta = taosArrayGet(pMetaBlock, i);
    seqRangeUpdate(&pTableMeta->range, &pMeta->range);
  }
}
// caller must hold pBuilder->pBuilderMgt->mutex (write): it mutates the builder's memtable
// pair, and taking the rwlock here would self-deadlock when the caller already holds it
int32_t tableBuilderClearImmuMemTable(STableBuilder *p) {
  int32_t code = 0;
  atomic_store_8(&p->hasImmuMemTable, 0);
  bseMemTableUnRef(p->pImmuMemTable);
  p->pImmuMemTable = NULL;
  return code;
}

// commit phase 1 (caller holds the builder-mgt write lock): flush the immutable memtable to
// the data file and capture the committed size. Once this succeeds the flushed blocks are
// visible to readers through the immutable memtable handles, so the slow phase 2 can run
// without the builder lock
int32_t tableBuilderCommitFlush(STableBuilder *p, int64_t *pCommitSize) {
  int32_t code = tableBuilderFlush(p, BSE_TABLE_DATA_TYPE, 1);
  if (code == 0) {
    *pCommitSize = p->offset;
  }
  return code;
}

// take ownership of the SMetaBlock array built from the immutable memtable's meta handles.
// The caller must pass *ppMetaBlock == NULL and is responsible for destroying the returned
// array; the handles are copied out so the immutable memtable can be consumed (cleared)
// without losing what this commit has to append to the table meta file.
int32_t tableBuilderCollectMeta(STableBuilder *p, SArray **ppMetaBlock) {
  int32_t code = 0;
  int32_t lino = 0;
  SArray *pBlock = NULL;

  if (p == NULL || ppMetaBlock == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  code = tableBuilderGetMetaBlock(p, &pBlock);
  TSDB_CHECK_CODE(code, lino, _error);

  if (*ppMetaBlock != NULL) {
    bseError("collect meta blocks called with a non-empty destination");
    TSDB_CHECK_CODE(code = TSDB_CODE_INVALID_PARA, lino, _error);
  }
  *ppMetaBlock = pBlock;
  pBlock = NULL;

_error:
  if (code != 0) {
    bseError("failed to collect table builder meta blocks at line %d since %s", lino, tstrerror(code));
  }
  taosArrayDestroy(pBlock);
  return code;
}

// commit phase 2 (no builder lock): fsync the data file and prepare the new meta file.
// Concurrent puts on the fresh active memtable are safe here: they append through the same
// data fd (positioned writes never disturb fsync, and committed block bytes never move) and
// never touch the immutable memtable or the live meta file (only a temp meta is written).
// commitSize was captured in phase 1, so a concurrent flush advancing p->offset can not leak
// uncommitted bytes into the committed size recorded in the live file info. The prepared
// temp meta is NOT renamed here: publishing (rename) runs under pBse->rwlock write together
// with the CURRENT rewrite so a snapshot iterator can never observe the new meta with the
// old CURRENT (and vice versa)
int32_t tableBuilderCommitPrepareMeta(STableBuilder *p, SArray *pMetaBlock, int64_t commitSize,
                                      SBseLiveFileInfo *pInfo) {
  int32_t code = 0;
  int32_t lino = 0;

  if (p == NULL || pInfo == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  code = taosFsyncFile(p->pDataFile);
  TSDB_CHECK_CODE(code, lino, _error);

  if (pMetaBlock == NULL || taosArrayGetSize(pMetaBlock) == 0) {
    bseDebug("no meta block to commit for table %s", p->name);
    return 0;  // nothing to commit, phase 3 still consumes the immu memtable
  }

  if (p->pTableMeta->pendingMeta) {
    bseError("table %s already has an unpublished meta commit", p->name);
    return TSDB_CODE_INVALID_CFG;
  }

  code = tableMetaCommitPrepare(p->pTableMeta, pMetaBlock);
  TSDB_CHECK_CODE(code, lino, _error);

  updateTableRange(p->pTableMeta, pMetaBlock);

  pInfo->level = 0;
  pInfo->range = p->pTableMeta->range;
  pInfo->timestamp = p->timestamp;
  pInfo->size = commitSize;
  p->pTableMeta->pendingInfo = *pInfo;
  ((STableMgt *)p->pBse->pTableMgt)->pPendingMeta = p->pTableMeta;

_error:
  if (code != 0) {
    bseError("failed to prepare table builder meta at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableBuilderGetBlockSize(STableBuilder *p) { return p->blockCap; }

void tableBuilderClose(STableBuilder *p, int8_t commited) {
  if (p == NULL) {
    return;
  }

  bseMemTableUnRef(p->pMemTable);
  bseMemTableUnRef(p->pImmuMemTable);

  if (taosCloseFile(&p->pDataFile) != 0) {
    bseError("failed to close table builder file %s since %s", p->name, tstrerror(terrno));
  }
  taosMemoryFree(p);
}

static void addSnapshotMetaToBlock(SBlockWrapper *pBlkWrapper, SSeqRange range, int8_t fileType, int8_t blockType,
                                   int64_t timestamp) {
  SBseSnapMeta *pSnapMeta = pBlkWrapper->data;

  pSnapMeta->range = range;
  pSnapMeta->fileType = fileType;
  pSnapMeta->blockType = blockType;
  pSnapMeta->timestamp = timestamp;
  return;
}

static void updateSnapshotMeta(SBlockWrapper *pBlkWrapper, SSeqRange range, int8_t fileType, int8_t blockType,
                               int64_t timestamp) {
  SBseSnapMeta *pSnapMeta = (SBseSnapMeta *)pBlkWrapper->data;
  pSnapMeta->timestamp = timestamp;
  return;
}
int32_t tableReaderLoadRawBlock(STableReader *p, SBlkHandle *pHandle, SBlockWrapper *blkWrapper) {
  int32_t code = 0;
  int32_t lino = 0;

  code = blockWrapperResize(blkWrapper, pHandle->size + sizeof(SBseSnapMeta));
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableLoadRawBlock(p->pDataFile, pHandle, blkWrapper, 1);
  TSDB_CHECK_CODE(code, lino, _error);

  addSnapshotMetaToBlock(blkWrapper, p->range, BSE_TABLE_SNAP, BSE_TABLE_DATA_TYPE, p->timestamp);

_error:
  if (code != 0) {
    bseError("table reader failed to load block at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableReaderLoadRawMeta(STableReader *p, SBlkHandle *pHandle, SBlockWrapper *blkWrapper) {
  int32_t code = 0;
  int32_t lino = 0;

  SBtableMetaReader *pReader = p->pMetaReader;

  code = blockWrapperResize(blkWrapper, pHandle->size + sizeof(SBseSnapMeta));
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableLoadRawBlock(pReader->pFile, pHandle, blkWrapper, 1);
  TSDB_CHECK_CODE(code, lino, _error);

  addSnapshotMetaToBlock(blkWrapper, p->range, BSE_TABLE_META_SNAP, BSE_TABLE_META_TYPE, p->timestamp);
_error:
  if (code != 0) {
    bseError("failed to load raw meta from table pReaderMgt at line %d lino since %s", lino, tstrerror(code));
  }
  return code;
}
int32_t tableReaderLoadRawMetaIndex(STableReader *p, SBlockWrapper *blkWrapper) {
  int32_t code = 0;
  int32_t lino = 0;

  SBtableMetaReader *pReader = p->pMetaReader;
  SBlkHandle        *pHandle = p->pMetaReader->footer.metaHandle;

  code = blockWrapperResize(blkWrapper, pHandle->size + sizeof(SBseSnapMeta));
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableLoadRawBlock(pReader->pFile, pHandle, blkWrapper, 1);
  TSDB_CHECK_CODE(code, lino, _error);

  addSnapshotMetaToBlock(blkWrapper, p->range, BSE_TABLE_META_SNAP, BSE_TABLE_META_INDEX_TYPE, p->timestamp);
_error:
  if (code != 0) {
    bseError("failed to load raw meta from table pReaderMgt at line %d lino since %s", lino, tstrerror(code));
  }
  return code;
}
int32_t tableReaderLoadRawFooter(STableReader *p, SBlockWrapper *blkWrapper) {
  int32_t code = 0;
  int32_t lino = 0;
  char    buf[kEncodeLen] = {0};

  SBtableMetaReader *pReader = p->pMetaReader;
  code = footerEncode(&pReader->footer, buf);
  int32_t len = sizeof(buf);

  int64_t n = taosLSeekFile(pReader->pFile, -kEncodeLen, SEEK_END);
  if (n < 0) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  if (taosReadFile(pReader->pFile, buf, sizeof(buf)) != len) {
    TSDB_CHECK_CODE(terrno, lino, _error);
  }

  code = blockWrapperResize(blkWrapper, len + sizeof(SBseSnapMeta));
  TSDB_CHECK_CODE(code, lino, _error);

  memcpy((uint8_t *)blkWrapper->data + sizeof(SBseSnapMeta), buf, sizeof(buf));
  blkWrapper->size = len + sizeof(SBseSnapMeta);

  addSnapshotMetaToBlock(blkWrapper, p->range, BSE_TABLE_META_SNAP, BSE_TABLE_FOOTER_TYPE, p->timestamp);
_error:
  if (code != 0) {
    bseError("failed to load raw footer from table pReaderMgt at lino %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableReaderOpen(int64_t timestamp, STableReader **pReader, void *pReaderMgt) {
  char data[TSDB_FILENAME_LEN] = {0};
  char meta[TSDB_FILENAME_LEN] = {0};

  char dataPath[TSDB_FILENAME_LEN] = {0};

  int32_t code = 0;
  int32_t lino = 0;
  int64_t size = 0;

  STableReaderMgt *pMgt = (STableReaderMgt *)pReaderMgt;
  if (pMgt == NULL) {
    return TSDB_CODE_INVALID_CFG;
  }

  SSubTableMgt *pMeta = pMgt->pMgt;

  STableReader *p = taosMemCalloc(1, sizeof(STableReader));
  if (p == NULL) {
    TSDB_CHECK_CODE(terrno, lino, _error);
  }

  bseBuildDataName(timestamp, data);

  p->timestamp = timestamp;
  p->blockCap = 1024;
  p->pReaderMgt = pReaderMgt;
  memcpy(p->name, data, strlen(data));

  bseBuildFullName(pMgt->pBse, data, dataPath);
  code = tableOpenFile(dataPath, 1, &p->pDataFile, &p->fileSize);
  TSDB_CHECK_CODE(code, lino, _error);

  code = blockWrapperInit(&p->blockWrapper, 1024);
  TSDB_CHECK_CODE(code, lino, _error);

  // Set pBse pointer for encryption/decryption
  p->blockWrapper.pBse = pMgt->pBse;

  bseBuildMetaName(timestamp, meta);
  code = tableMetaReaderInit(pMeta->pTableMetaMgt->pTableMeta, meta, &p->pMetaReader);
  TSDB_CHECK_CODE(code, lino, _error);

  *pReader = p;

_error:
  if (code != 0) {
    tableReaderClose(p);
    bseError("failed to open table pReaderMgt at line %d since %s", lino, tstrerror(code));
  }
  return code;
}
void tableReaderShouldPutToCache(STableReader *p, int8_t cache) { p->putInCache = cache; }

int32_t tableReaderGet(STableReader *p, int64_t seq, uint8_t **pValue, int32_t *len) {
  int32_t    lino = 0;
  int32_t    code = 0;
  SMetaBlock block = p->blockMeta;
  SBlockWrapper wrapper = {0};
  SBlockWithMeta *pIndexed = NULL;
  SCacheItem *pItem = NULL;

  STableReaderMgt   *pMgt = (STableReaderMgt *)p->pReaderMgt;
  SBtableMetaReader *pMeta = p->pMetaReader;

  if (block.size <= 0 || !seqRangeContains(&block.range, seq)) {
    code = tableMetaReaderLoadBlockMeta(pMeta, seq, &block);
    TSDB_CHECK_CODE(code, lino, _error);
    p->blockMeta = block;
  }

  SBlkHandle    blkhandle = {.offset = block.offset, .size = block.size, .range = block.range};

  code = blockCacheGet(pMgt->pBlockCache, &blkhandle.range, (void **)&pItem);
  if (code == TSDB_CODE_NOT_FOUND) {
    code = blockWrapperInit(&wrapper, block.size + 16);
    TSDB_CHECK_CODE(code, lino, _error);

    bseDebug("block size:%" PRId64 ", offset:%" PRId64 ", [sseq:%" PRId64 ", eseq:%" PRId64 "]", block.size,
             block.offset, block.range.sseq, block.range.eseq);

    code = tableLoadBlock(p->pDataFile, &blkhandle, &wrapper);
    TSDB_CHECK_CODE(code, lino, _error);

    code = blockWithMetaInit(wrapper.data, &pIndexed);
    TSDB_CHECK_CODE(code, lino, _error);
    // take the reference inside the cache lock so the block cannot be evicted before it is read
    code = blockCachePutRef(pMgt->pBlockCache, &block.range, pIndexed, &pItem);
    TSDB_CHECK_CODE(code, lino, _error);
    pIndexed = NULL;
    wrapper.data = NULL;
  }
  TSDB_CHECK_CODE(code, lino, _error);

  code = blockWithMetaSeek(pItem->pItem, seq, pValue, len);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (pItem != NULL) {
    bseCacheUnrefItem(pItem);
  }
  blockWithMetaCleanup(pIndexed);
  blockWrapperCleanup(&wrapper);
  if (code != 0) {
    bseError("failed to get table reader data at line %d since %s", lino, tstrerror(code));
  }
  return code;
}
int32_t tableReaderGetMeta(STableReader *p, SArray **pMeta) {
  int32_t code = 0;
  int32_t lino = 0;

  SArray *pMetaHandle = taosArrayInit(128, sizeof(SBlkHandle));
  if (pMetaHandle == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  code = tableMetaReaderLoadAllDataHandle(p->pMetaReader, pMetaHandle);
  TSDB_CHECK_CODE(code, lino, _error);

  *pMeta = pMetaHandle;

_error:
  if (code != 0) {
    bseError("failed to get table reader meta at lino %d since %s", lino, tstrerror(code));
  }
  return code;
}

void tableReaderClose(STableReader *p) {
  if (p == NULL) return;
  int32_t code = 0;

  taosArrayDestroy(p->pMetaHandle);

  if (taosCloseFile(&p->pDataFile) != 0) {
    bseError("failed to close table reader file %s since %s", p->name, tstrerror(terrno));
  }
  tableMetaReaderClose(p->pMetaReader);
  blockWrapperCleanup(&p->blockWrapper);

  taosMemoryFree(p);
}

int32_t blockCreate(int32_t cap, SBlock **p) {
  int32_t code = 0;
  SBlock *t = taosMemCalloc(1, cap);
  if (t == NULL) {
    return terrno;
  }
  *p = t;
  return code;
}

int32_t blockEsimateSize(SBlock *p, int32_t extra) { return BLOCK_TOTAL_SIZE(p) + extra; }

int32_t blockWrapperSize(SBlockWrapper *p, int32_t extra) {
  if (p == NULL || p->data == NULL) {
    return 0;
  }

  return p->kvSize + blockEsimateSize(p->data, extra) + 12;
}
int32_t blockAppendBatch(SBlock *p, uint8_t *value, int32_t len) {
  int32_t  code = 0;
  int32_t  offset = 0;
  uint8_t *data = (uint8_t *)p->data + p->len;
  memcpy(data, value, len);
  p->len += len;
  return len;
}
int32_t blockPut(SBlock *p, int64_t seq, uint8_t *value, int32_t len) {
  int32_t  code = 0;
  uint8_t *data = (uint8_t *)p->data + p->len;

  int32_t offset = taosEncodeVariantI64((void **)&data, seq);
  offset += taosEncodeVariantI32((void **)&data, len);
  offset += taosEncodeBinary((void **)&data, value, len);
  p->len += len;
  return offset;
}
void blockClear(SBlock *p) {
  p->len = 0;
  p->type = 0;
  p->data[0] = 0;
}

int32_t blockSeek(SBlock *p, int64_t seq, uint8_t **pValue, int32_t *len) {
  int8_t  found = 0;
  int32_t code = 0;
  int32_t offset = 0;

  uint8_t *p1 = (uint8_t *)p->data;
  uint8_t *p2 = p1 + p->offset;
  while (p2 - p1 < p->len) {
    int64_t k;
    int32_t v;
    p2 = taosDecodeVariantI64(p2, &k);
    p2 = taosDecodeVariantI32(p2, &v);

    if (seq == k) {
      *len = v;
      found = 1;
      *pValue = taosMemoryCalloc(1, v);
      if (*pValue == NULL) {
        return terrno;
      }
      memcpy(*pValue, (uint8_t *)p->data + offset, v);
      break;
    }
    offset += v;
  }
  if (found == 0) {
    code = TSDB_CODE_NOT_FOUND;
  }
  return code;
}

int32_t blockWrapperSeek(SBlockWrapper *p, int64_t tgt, uint8_t **pValue, int32_t *len) {
  int32_t code = 0;
  if (p == NULL || p->data == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }
  int32_t  offset = 0;
  uint8_t *p1 = p->kvBuffer;
  uint8_t *p2 = p1;
  SBlock  *pBlk = (SBlock *)p->data;
  while ((p2 - p1) < p->kvSize) {
    int64_t seq = 0;
    int32_t vlen = 0;
    p2 = taosDecodeVariantI64(p2, &seq);
    p2 = taosDecodeVariantI32(p2, &vlen);

    if (seq == tgt) {
      *len = vlen;
      *pValue = taosMemoryCalloc(1, vlen);
      if (*pValue == NULL) {
        return terrno;
      }
      uint8_t *pdata = (uint8_t *)pBlk->data + offset;
      memcpy(*pValue, pdata, vlen);
      return 0;
    }
    offset += vlen;
  }
  bseInfo("blockWrapperSeek not found seq:%" PRId64 ", tgt:%" PRId64 "", tgt, tgt);
  return TSDB_CODE_BLOB_SEQ_NOT_FOUND;
}

int8_t blockGetType(SBlock *p) { return p->type; }
void   blockDestroy(SBlock *pBlock) { taosMemoryFree(pBlock); }

int32_t metaBlockAddIndex(SBlock *p, SBlkHandle *pInfo) {
  int32_t  code = 0;
  uint8_t *data = (uint8_t *)p->data + p->len;
  int32_t  offset = blkHandleEncode(pInfo, (char *)data);
  p->len += offset;
  return offset;
}

int32_t blkHandleEncode(SBlkHandle *pHandle, char *buf) {
  char   *p = buf;
  int32_t tlen = 0;
  tlen += taosEncodeVariantU64((void **)&p, pHandle->offset);
  tlen += taosEncodeVariantU64((void **)&p, pHandle->size);
  tlen += taosEncodeVariantI64((void **)&p, pHandle->range.sseq);
  tlen += taosEncodeVariantI64((void **)&p, pHandle->range.eseq);
  return tlen;
}
int32_t blkHandleDecode(SBlkHandle *pHandle, char *buf) {
  char *p = buf;
  p = taosDecodeVariantU64(p, &pHandle->offset);
  p = taosDecodeVariantU64(p, &pHandle->size);
  p = taosDecodeVariantI64(p, &pHandle->range.sseq);
  p = taosDecodeVariantI64(p, &pHandle->range.eseq);
  return p - buf;
}

// | meta handle | index handle | padding | magic number high | magic number low |
int32_t footerEncode(STableFooter *pFooter, char *buf) {
  char   *p = buf;
  int32_t len = 0;
  len += blkHandleEncode(pFooter->metaHandle, p + len);
  len += blkHandleEncode(pFooter->indexHandle, p + len);

  p = buf + kEncodeLen - 8;
  len += taosEncodeFixedU32((void **)&p, kMagicNum);
  len += taosEncodeFixedU32((void **)&p, kMagicNum);
  return 0;
}
int32_t footerDecode(STableFooter *pFooter, char *buf) {
  int32_t  code = 0;
  char    *p = buf;
  char    *mp = buf + kEncodeLen - 8;
  uint32_t ml, mh;

  if (taosDecodeFixedU32(mp, &ml) == NULL) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  if (taosDecodeFixedU32(mp + 4, &mh) == NULL) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  if (ml != kMagicNum || mh != kMagicNum) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  int32_t len = blkHandleDecode(pFooter->metaHandle, buf);
  if (len < 0) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  len = blkHandleDecode(pFooter->indexHandle, buf + len);
  if (len < 0) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  return code;
}

int32_t blockSeekMeta(SBlock *pBlock, int64_t seq, SMetaBlock *pMeta) {
  int32_t  code = 0;
  int32_t  len = 0;
  uint8_t *p = (uint8_t *)pBlock->data;

  while (len < pBlock->len) {
    SMetaBlock meta = {0};
    int32_t    offset = metaBlockDecode(&meta, (char *)p);
    if (seqRangeContains(&meta.range, seq)) {
      memcpy(pMeta, &meta, sizeof(SMetaBlock));
      return 0;
    }
    len += offset;
    p += offset;
  }
  return TSDB_CODE_NOT_FOUND;
}
int32_t blockGetAllMeta(SBlock *pBlock, SArray *pMeta) {
  int32_t  code = 0;
  int32_t  len = 0;
  uint8_t *p = (uint8_t *)pBlock->data;

  while (len < pBlock->len) {
    SMetaBlock meta = {0};
    int32_t    offset = metaBlockDecode(&meta, (char *)p);
    if (taosArrayPush(pMeta, &meta) == NULL) {
      return terrno;
    }
    len += offset;
    p += offset;
  }

  return code;
}

int32_t metaBlockEncode(SMetaBlock *pMeta, char *buf) {
  char   *p = buf;
  int32_t len = 0;
  len += taosEncodeFixedI8((void **)&p, pMeta->type);
  len += taosEncodeFixedI8((void **)&p, pMeta->version);
  len += taosEncodeFixedI16((void **)&p, pMeta->reserve);
  len += taosEncodeVariantI64((void **)&p, pMeta->offset);
  len += taosEncodeVariantI64((void **)&p, pMeta->size);
  len += taosEncodeVariantI64((void **)&p, pMeta->range.sseq);
  len += taosEncodeVariantI64((void **)&p, pMeta->range.eseq);
  return len;
}
int32_t metaBlockDecode(SMetaBlock *pMeta, char *buf) {
  char   *p = buf;
  int32_t len = 0;
  p = taosDecodeFixedI8(p, &pMeta->type);
  p = taosDecodeFixedI8(p, &pMeta->version);
  p = taosDecodeFixedI16(p, &pMeta->reserve);
  p = taosDecodeVariantI64(p, &pMeta->offset);
  p = taosDecodeVariantI64(p, &pMeta->size);
  p = taosDecodeVariantI64(p, &pMeta->range.sseq);
  p = taosDecodeVariantI64(p, &pMeta->range.eseq);
  return p - buf;
}
int32_t metaBlockAdd(SBlock *p, SMetaBlock *pBlk) {
  int32_t  code = 0;
  uint8_t *data = (uint8_t *)p->data + p->len;
  int32_t  offset = metaBlockEncode(pBlk, (char *)data);
  p->len += offset;
  return offset;
}
int32_t metaBlockGet(SBlock *p, SMetaBlock *pBlk) {
  int32_t  code = 0;
  uint8_t *data = (uint8_t *)p->data + p->len;
  int32_t  offset = metaBlockDecode(pBlk, (char *)data);
  p->len += offset;
  return offset;
}

int32_t tableFlushBlock(TdFilePtr pFile, SBlkHandle *pHandle, SBlockWrapper *pBlkW, int32_t *nWrite) {
  int32_t code = 0;
  int32_t lino = 0;

  SBlock *pBlk = pBlkW->data;
  if (pBlk->len == 0) {
    return 0;
  }
  pBlk->version = BSE_META_VER;
  int8_t compressType = kNoCompres;

  SBlockWrapper wrapper = {0};
  uint8_t      *encryptBuf = NULL;

  uint8_t *pWrite = (uint8_t *)pBlk;
  int32_t  len = BLOCK_TOTAL_SIZE(pBlk);

  BLOCK_SET_COMPRESS_TYPE(pBlk, compressType);
  BLOCK_SET_ROW_SIZE(pBlk, BLOCK_ROW_SIZE(pBlk));

  if (compressType != kNoCompres) {
    code = blockWrapperInit(&wrapper, len + 4);
    TSDB_CHECK_CODE(code, lino, _error);

    int32_t compressSize = wrapper.cap;
    code = bseCompressData(compressType, pWrite, BLOCK_ROW_SIZE(pBlk), wrapper.data, &compressSize);
    if (code != 0) {
      bseWarn("failed to compress data since %s, not set compress", tstrerror(TSDB_CODE_THIRDPARTY_ERROR));

      blockWrapperCleanup(&wrapper);
      BLOCK_SET_COMPRESS_TYPE(pBlk, kNoCompres);
      BLOCK_SET_ROW_SIZE(pBlk, BLOCK_ROW_SIZE(pBlk));
    } else {
      int32_t rawSize = BLOCK_ROW_SIZE(pBlk);
      COMREPSS_DATA_SET_TYPE_AND_RAWLEN(wrapper.data, compressSize, compressType, rawSize);
      len = compressSize + BLOCK_TAIL_LEN;

      pWrite = (uint8_t *)wrapper.data;
    }
  }

  // Encrypt data if encryption is enabled (before checksum). padMark=0: meta blocks are
  // never compressed, so the reader never needs the exact plaintext length back
  code = tableBlockEncrypt((SBse *)pBlkW->pBse, pWrite, len, 0, &encryptBuf, &len);
  TSDB_CHECK_CODE(code, lino, _error);
  if (encryptBuf != NULL) {
    pWrite = encryptBuf;
  }

  code = taosCalcChecksumAppend(0, (uint8_t *)pWrite, len);
  TSDB_CHECK_CODE(code, lino, _error);

  int64_t n = taosLSeekFile(pFile, pHandle->offset, SEEK_SET);
  if (n < 0) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  int32_t nwrite = taosWriteFile(pFile, (uint8_t *)pWrite, len);
  if (nwrite != len) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _error);
  }
  *nWrite = nwrite;
_error:
  if (code != 0) {
    bseError("failed to flush table builder at line %d since %s", lino, tstrerror(code));
  } else {
    bseDebug("flush at offset %" PRId64 ", size %d", pHandle->offset, len);
  }
  // single cleanup point for every path (success falls through the label too):
  // checksum / seek / write failures after tableBlockEncrypt must not leak encryptBuf
  blockWrapperCleanup(&wrapper);
  taosMemoryFree(encryptBuf);
  return code;
}
int32_t tableLoadBlock(TdFilePtr pFile, SBlkHandle *pHandle, SBlockWrapper *pBlkW) {
  int32_t code = 0;
  int32_t lino = 0;

  code = blockWrapperResize(pBlkW, pHandle->size + 16);
  TSDB_CHECK_CODE(code, lino, _error);

  SBlock  *pBlk = pBlkW->data;
  uint8_t *pRead = (uint8_t *)pBlk;

  SBlockWrapper pHelp = {0};
  uint8_t      *decryptBuf = NULL;

  // a block handle must at least cover the unencrypted tail; a torn/corrupt handle whose
  // size does not would make the length arithmetic below underflow
  if (pHandle->size <= (uint64_t)BLOCK_TAIL_LEN) {
    TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
  }

  // pread: the builder variant of this helper reads the builder's data file, which is
  // shared by ALL concurrent bseGet readers of uncommitted data (multiple query threads);
  // a lseek+read pair from two readers can interleave their seeks and read from the wrong
  // offset, pread makes each read self-positioned
  int64_t nr = taosPReadFile(pFile, pRead, pHandle->size, pHandle->offset);
  if (nr != (int64_t)pHandle->size) {
    TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
  }

  if (taosCheckChecksumWhole((uint8_t *)pRead, pHandle->size) != 1) {
    TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
  }

  // Decrypt data if encryption is enabled
  SBse   *pBse = (SBse *)pBlkW->pBse;
  int32_t dataLen = pHandle->size;
  if (pBse != NULL && pBse->cfg.encryptKey[0] != '\0') {
    // Data is encrypted (excluding BLOCK_TAIL_LEN), decrypt it
    int32_t cryptedLen = pHandle->size - BLOCK_TAIL_LEN;
    decryptBuf = taosMemoryMalloc(cryptedLen);
    if (decryptBuf == NULL) {
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }

    // Decrypt using CBC
    SCryptOpts opts = {0};
    opts.len = cryptedLen;
    opts.source = (char *)pRead;
    opts.result = (char *)decryptBuf;
    opts.unitLen = 16;
    opts.pOsslAlgrName = pBse->cfg.encryptAlgrName;
    tstrncpy(opts.key, pBse->cfg.encryptKey, ENCRYPT_KEY_LEN + 1);

    int32_t count = CBC_Decrypt(&opts);
    if (count != cryptedLen) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
    }

    // Copy decrypted data back, BLOCK_TAIL_LEN remains unencrypted at the end
    (void)memcpy(pRead, decryptBuf, cryptedLen);
    // BLOCK_TAIL_LEN at pRead + cryptedLen is already in place (unencrypted)
  }

  uint8_t compressType = 0;
  int32_t rawSize = 0;

  // Get compression info from decrypted/plain data
  COMPRESS_DATA_GET_TYPE_AND_RAWLEN(pRead, dataLen, compressType, rawSize);

  if (compressType != kNoCompres) {
    code = blockWrapperInit(&pHelp, rawSize);
    TSDB_CHECK_CODE(code, lino, _error);

    int32_t srcLen = dataLen - BLOCK_TAIL_LEN;
    if (decryptBuf != NULL) {
      // encrypted data blocks carry the pad length in every pad byte (see tableBlockEncrypt
      // with padMark=1) so the exact compressed size survives the 16-byte encryption
      // alignment; decompressors reject the trailing pad bytes. Only data blocks are ever
      // compressed (meta blocks force kNoCompres), so this never touches a meta block
      if (srcLen <= 0) {
        // a torn/corrupt handle whose size does not even cover the unencrypted tail would
        // read before the wrapper buffer below
        TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
      }
      int32_t padLen = pRead[srcLen - 1];
      if (padLen < 1 || padLen > 16) {
        TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
      }
      srcLen -= padLen;
    }

    int32_t unCompressSize = pHelp.cap;
    code = bseDecompressData(compressType, pRead, srcLen, pHelp.data, &unCompressSize);
    if (code != 0) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
    }

    SBlock *p = pHelp.data;
    if (BLOCK_ROW_SIZE_OFFSET(p) != unCompressSize) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
    }
    blockWrapperCleanup(pBlkW);

    blockWrapperTransfer(pBlkW, &pHelp);

  } else {
    // For uncompressed data, use rawSize (which equals actual data size for no compression)
    // rawSize is stored in BLOCK_TAIL_LEN and is always correct even after encryption
    pBlk = pBlkW->data;
    int32_t expectedLen = rawSize - sizeof(SBlock);
    if (pBlk->len != expectedLen) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
    }
  }
_error:
  if (code != 0) {
    bseError("failed to load block at lino %d since %s, read at offset %" PRId64 ", size:%" PRId64 "", lino,
             tstrerror(code), pHandle->offset, pHandle->size);
  } else {
    bseDebug("read at offset %" PRId64 ", size %" PRId64 "", pHandle->offset, pHandle->size);
  }

  blockWrapperCleanup(&pHelp);
  taosMemoryFree(decryptBuf);
  return code;
}
int32_t tableLoadRawBlock(TdFilePtr pFile, SBlkHandle *pHandle, SBlockWrapper *pBlkW, int8_t checkSum) {
  int32_t code = 0;
  int32_t lino = 0;

  SBlock  *pBlk = pBlkW->data;
  uint8_t *pRead = (uint8_t *)pBlk + sizeof(SBseSnapMeta);

  int64_t n = taosLSeekFile(pFile, pHandle->offset, SEEK_SET);
  if (n < 0) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  int32_t nr = taosReadFile(pFile, pRead, pHandle->size);
  if (nr != pHandle->size) {
    TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
  }

  if (checkSum) {
    if (taosCheckChecksumWhole((uint8_t *)pRead, pHandle->size) != 1) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
    }
  }

  pBlkW->size = pHandle->size + sizeof(SBseSnapMeta);
_error:
  if (code != 0) {
    bseError("failed to load block at lino %d since %s", lino, tstrerror(code));
  }
  return code;
}

int8_t seqRangeContains(SSeqRange *p, int64_t seq) { return seq >= p->sseq && seq <= p->eseq; }

void seqRangeReset(SSeqRange *p) {
  p->sseq = -1;
  p->eseq = -1;
}

int8_t seqRangeIsGreater(SSeqRange *p, int64_t seq) { return seq > p->eseq; }

void seqRangeUpdate(SSeqRange *dst, SSeqRange *src) {
  if (dst->sseq == -1) {
    dst->sseq = src->sseq;
  }
  dst->eseq = src->eseq;
}

int32_t blockWrapperInit(SBlockWrapper *p, int32_t cap) {
  int32_t code = 0;
  int32_t lino = 0;
  p->data = taosMemoryCalloc(1, cap);
  if (p->data == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  p->kvSize = 0;
  p->kvCap = 128;
  p->kvBuffer = taosMemoryCalloc(1, p->kvCap);
  if (p->kvBuffer == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  SBlock *block = (SBlock *)p->data;
  block->offset = 0;
  block->version = 0;
  p->cap = cap;
_error:
  if (code != 0) {
    blockWrapperCleanup(p);
  }
  return code;
}
int32_t blockWrapperPushMeta(SBlockWrapper *p, int64_t seq, uint8_t *value, int32_t len) {
  int32_t code = 0;
  if ((p->kvSize + 12) > p->kvCap) {
    if (p->kvCap == 0) {
      p->kvCap = 128;
    } else {
      p->kvCap *= 2;
    }

    void *data = taosMemoryRealloc(p->kvBuffer, p->kvCap);
    if (data == NULL) {
      return terrno;
    }
    p->kvBuffer = data;
  }
  uint8_t *data = (uint8_t *)p->kvBuffer + p->kvSize;
  p->kvSize += taosEncodeVariantI64((void **)&data, seq);
  p->kvSize += taosEncodeVariantI32((void **)&data, len);
  return code;
}

void blockWrapperClearMeta(SBlockWrapper *p) {
  if (p->kvBuffer != NULL) {
    taosMemoryFree(p->kvBuffer);
  }
  p->kvSize = 0;
  p->kvCap = 0;
}

void blockWrapperCleanup(SBlockWrapper *p) {
  if (p->data != NULL) {
    taosMemoryFree(p->data);
    p->data = NULL;
  }
  p->kvSize = 0;
  taosMemoryFreeClear(p->kvBuffer);
  p->cap = 0;
}

void blockWrapperTransfer(SBlockWrapper *dst, SBlockWrapper *src) {
  if (dst == NULL || src == NULL) {
    return;
  }
  dst->data = src->data;
  dst->cap = src->cap;

  dst->kvBuffer = src->kvBuffer;
  dst->kvSize = src->kvSize;
  dst->kvCap = src->kvCap;

  src->kvBuffer = NULL;
  src->kvSize = 0;
  src->kvCap = 0;

  src->data = NULL;
  src->cap = 0;
}

int32_t blockWrapperResize(SBlockWrapper *p, int32_t newCap) {
  if (p->cap < newCap) {
    int32_t cap = p->cap;
    if (cap == 0) cap = 1024;
    while (cap < newCap) {
      cap = cap * 2;
    }
    void *data = taosMemoryRealloc(p->data, cap);
    if (data == NULL) {
      return terrno;
    }
    p->data = data;
    p->cap = cap;
  }
  return 0;
}

void blockWrapperClear(SBlockWrapper *p) {
  if (p->data == NULL) {
    return;
  }
  SBlock *block = (SBlock *)p->data;
  p->kvSize = 0;
  p->size = 0;
  blockClear(block);
}

void blockWrapperSetType(SBlockWrapper *p, int8_t type) {
  SBlock *block = (SBlock *)p->data;
  block->type = type;
}

int32_t tableReaderIterInit(int64_t timestamp, int8_t type, STableReaderIter **ppIter, SBse *pBse) {
  int32_t    code = 0;
  int32_t    lino = 0;
  STableMgt *pTableMgt = pBse->pTableMgt;

  STableReaderIter *p = taosMemCalloc(1, sizeof(STableReaderIter));
  if (p == NULL) {
    return terrno;
  }

  p->timestamp = timestamp;
  SSubTableMgt *retentionMgt = NULL;

  code = createSubTableMgt(timestamp, 1, pBse->pTableMgt, &retentionMgt);
  TSDB_CHECK_CODE(code, lino, _error);

  p->pSubMgt = retentionMgt;

  code = tableReaderOpen(timestamp, &p->pTableReader, retentionMgt->pReaderMgt);
  TSDB_CHECK_CODE(code, lino, _error);

  tableReaderShouldPutToCache(p->pTableReader, 0);

  p->blockIndex = 0;
  p->blockType = type;

  if (p->blockType == BSE_TABLE_DATA_TYPE) {
    code = tableReaderGetMeta(p->pTableReader, &p->pMetaHandle);
    TSDB_CHECK_CODE(code, lino, _error);

  } else if (p->blockType == BSE_TABLE_META_TYPE) {
    p->pMetaHandle = taosArrayInit(8, sizeof(SBlkHandle));
    if (p->pMetaHandle == NULL) {
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }
    code = tableMetaReaderLoadMetaHandle(p->pTableReader->pMetaReader, p->pMetaHandle);
  } else {
    p->isOver = 1;
  }
  *ppIter = p;

_error:
  if (code != 0) {
    bseError("failed to init table reader iter since %s", tstrerror(code));
    tableReaderIterDestroy(p);
  }
  return code;
}

int32_t tableReaderIterNext(STableReaderIter *pIter, uint8_t **pValue, int32_t *len) {
  int32_t      code = 0;
  int32_t      lino = 0;
  SBseSnapMeta snapMeta = {0};
  snapMeta.range.sseq = -1;
  snapMeta.range.eseq = -1;
  snapMeta.timestamp = pIter->timestamp;
  snapMeta.fileType = pIter->fileType;
  snapMeta.blockType = pIter->blockType;

  if (pIter->blockType == BSE_TABLE_DATA_TYPE) {
    SBlkHandle *pHandle = NULL;
    if (pIter->blockIndex >= taosArrayGetSize(pIter->pMetaHandle)) {
      taosArrayDestroy(pIter->pMetaHandle);
      pIter->pMetaHandle = NULL;
      pIter->blockIndex = 0;
      pIter->isOver = 1;
      return 0;
    } else {
      pHandle = taosArrayGet(pIter->pMetaHandle, pIter->blockIndex);
      bseDebug("file type %d, block type: %d,block index %d, offset %" PRId64 ", size %" PRId64 ", range [%" PRId64
               ", %" PRId64 "]",
               pIter->fileType, pIter->blockType, pIter->blockIndex, pHandle->offset, pHandle->size,
               pHandle->range.sseq, pHandle->range.eseq);
      code = tableReaderLoadRawBlock(pIter->pTableReader, pHandle, &pIter->blockWrapper);
      TSDB_CHECK_CODE(code, lino, _error);

      pIter->blockIndex++;
    }

  } else if (pIter->blockType == BSE_TABLE_META_TYPE) {
    SBlkHandle *pHandle = NULL;
    if (pIter->blockIndex >= taosArrayGetSize(pIter->pMetaHandle)) {
      taosArrayDestroy(pIter->pMetaHandle);
      pIter->pMetaHandle = NULL;
      pIter->blockIndex = 0;
      pIter->blockType = BSE_TABLE_META_INDEX_TYPE;
    } else {
      pHandle = taosArrayGet(pIter->pMetaHandle, pIter->blockIndex);

      bseDebug("file type %d, block type: %d,block index %d, offset %" PRId64 ", size %" PRId64 ", range [%" PRId64
               ", %" PRId64 "]",
               pIter->fileType, pIter->blockType, pIter->blockIndex, pHandle->offset, pHandle->size,
               pHandle->range.sseq, pHandle->range.eseq);
      code = tableReaderLoadRawMeta(pIter->pTableReader, pHandle, &pIter->blockWrapper);
      TSDB_CHECK_CODE(code, lino, _error);
      pIter->blockIndex++;
    }
  }

  if (pIter->blockType == BSE_TABLE_META_INDEX_TYPE) {
    code = tableReaderLoadRawMetaIndex(pIter->pTableReader, &pIter->blockWrapper);
    TSDB_CHECK_CODE(code, lino, _error);

    pIter->blockType = BSE_TABLE_FOOTER_TYPE;
  } else if (pIter->blockType == BSE_TABLE_FOOTER_TYPE) {
    code = tableReaderLoadRawFooter(pIter->pTableReader, &pIter->blockWrapper);
    TSDB_CHECK_CODE(code, lino, _error);

    pIter->blockType = BSE_TABLE_END_TYPE;
  } else if (pIter->blockType == BSE_TABLE_END_TYPE) {
    pIter->isOver = 1;
  }

_error:
  if (code != 0) {
    bseError("failed to load block since %s", tstrerror(code));
    pIter->isOver = 1;
  }
  SSeqRange range = {0};
  if (pIter->blockWrapper.data != NULL) {
    updateSnapshotMeta(&pIter->blockWrapper, range, pIter->fileType, pIter->blockType, snapMeta.timestamp);
    *pValue = pIter->blockWrapper.data;
    *len = pIter->blockWrapper.size;
  }
  return code;
}

int8_t tableReaderIterValid(STableReaderIter *pIter) { return pIter->isOver == 0; }

int32_t bseReadCurrentSnap(SBse *pBse, uint8_t **pValue, int32_t *len) {
  int32_t   code = 0;
  char      path[128] = {0};
  int32_t   lino = 0;
  TdFilePtr fd = NULL;
  int64_t   sz = 0;
  char      name[TSDB_FILENAME_LEN] = {0};

  uint8_t *pCurrent = NULL;

  bseBuildCurrentFullName(pBse, name);
  if (taosCheckExistFile(name) == 0) {
    bseInfo("vgId:%d, no current meta file found, skip recover", BSE_VGID(pBse));
    return 0;
  }
  code = taosStatFile(name, &sz, NULL, NULL);
  TSDB_CHECK_CODE(code, lino, _error);

  fd = taosOpenFile(name, TD_FILE_READ);
  if (fd == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }
  pCurrent = (uint8_t *)taosMemoryCalloc(1, sizeof(SBseSnapMeta) + sz);
  if (pCurrent == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  int64_t nread = taosReadFile(fd, pCurrent + sizeof(SBseSnapMeta), sz);
  if (nread != sz) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }
  if (taosCloseFile(&fd) != 0) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  SBseSnapMeta *pMeta = (SBseSnapMeta *)(pCurrent);
  pMeta->fileType = BSE_CURRENT_SNAP;

  *pValue = pCurrent;

  *len = sz + sizeof(SBseSnapMeta);
_error:
  if (code != 0) {
    bseError("vgId:%d, failed to read current at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
    if (taosCloseFile(&fd) != 0) {
      bseError("failed to close file %s since %s", name, tstrerror(terrno));
    }
    taosMemoryFree(pCurrent);
  }
  return code;
}

void tableReaderIterDestroy(STableReaderIter *pIter) {
  if (pIter == NULL) return;

  taosArrayDestroy(pIter->pMetaHandle);
  tableReaderClose(pIter->pTableReader);
  blockWrapperCleanup(&pIter->blockWrapper);
  destroySubTableMgt(pIter->pSubMgt);
  taosMemoryFree(pIter);
}

int32_t blockWithMetaInit(SBlock *pBlock, SBlockWithMeta **pMeta) {
  int32_t code = 0;
  int32_t lino = 0;
  SDecoder decoder = {0};

  *pMeta = NULL;
  if (pBlock->offset < 0 || pBlock->offset > pBlock->len) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  SBlockWithMeta *p = taosMemCalloc(1, sizeof(SBlockWithMeta));
  if (p == NULL) {
    return terrno;
  }
  p->pBlock = pBlock;
  p->pMeta = taosArrayInit(8, sizeof(SBlockIndexMeta));
  if (p->pMeta == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  // Payloads precede the packed (seq, length) index in the on-disk format.
  tDecoderInit(&decoder, (uint8_t *)pBlock->data + pBlock->offset, pBlock->len - pBlock->offset);
  int64_t offset = 0;
  int64_t lastSeq = 0;
  while (decoder.pos < decoder.size) {
    SBlockIndexMeta meta = {.offset = offset};
    code = tDecodeI64v(&decoder, &meta.seq);
    TSDB_CHECK_CODE(code, lino, _error);
    code = tDecodeI32v(&decoder, &meta.len);
    TSDB_CHECK_CODE(code, lino, _error);
    if (meta.seq <= lastSeq || meta.len < 0 || meta.len > pBlock->offset - offset) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
    }
    if (taosArrayPush(p->pMeta, &meta) == NULL) {
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }
    offset += meta.len;
    lastSeq = meta.seq;
  }
  if (offset != pBlock->offset) {
    TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
  }

  *pMeta = p;
_error:
  tDecoderClear(&decoder);
  if (code != 0) {
    bseError("failed to init block with meta since %s", tstrerror(code));
    blockWithMetaCleanup(p);
  }
  return code;
}

void blockWithMetaCleanup(SBlockWithMeta *p) {
  if (p == NULL) return;
  taosArrayDestroy(p->pMeta);
  taosMemoryFree(p);
  return;
}

int comprareFunc(const void *pLeft, const void *pRight) {
  SBlockIndexMeta *p1 = (SBlockIndexMeta *)pLeft;
  SBlockIndexMeta *p2 = (SBlockIndexMeta *)pRight;
  if (p1->seq > p2->seq) {
    return 1;
  } else if (p1->seq < p2->seq) {
    return -1;
  }
  return 0;
}

int32_t blockWithMetaSeek(SBlockWithMeta *p, int64_t seq, uint8_t **pValue, int32_t *len) {
  int32_t         code = 0;
  if (p == NULL || p->pBlock == NULL || p->pMeta == NULL || pValue == NULL || len == NULL) {
    bseError("failed to seek indexed block since %s", tstrerror(TSDB_CODE_INVALID_PARA));
    return TSDB_CODE_INVALID_PARA;
  }
  *pValue = NULL;
  *len = 0;
  SBlockIndexMeta key = {.seq = seq, .offset = 0};
  int32_t         idx = taosArraySearchIdx(p->pMeta, &key, comprareFunc, TD_EQ);
  if (idx < 0) {
    return TSDB_CODE_NOT_FOUND;
  }
  SBlockIndexMeta *pMeta = taosArrayGet(p->pMeta, idx);
  if (pMeta == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }

  if (p->pBlock->offset < 0 || p->pBlock->offset > p->pBlock->len ||
      pMeta->offset < 0 || pMeta->offset > p->pBlock->offset ||
      pMeta->len < 0 || pMeta->len > p->pBlock->offset - pMeta->offset) {
    bseError("failed to seek indexed block seq:%" PRId64 " since %s", seq,
             tstrerror(TSDB_CODE_FILE_CORRUPTED));
    return TSDB_CODE_FILE_CORRUPTED;
  }
  uint8_t *data = (uint8_t *)p->pBlock->data + pMeta->offset;

  *len = pMeta->len;
  *pValue = taosMemCalloc(1, TMAX(*len, 1));
  if (*pValue == NULL) {
    return terrno;
  }
  memcpy(*pValue, data, *len);

  return code;
}

int32_t tableMetaOpen(char *name, SBTableMeta **pMeta, void *pMetaMgt) {
  int32_t code = 0;
  int32_t lino = 0;

  SBTableMeta *p = taosMemCalloc(1, sizeof(SBTableMeta));
  if (p == NULL) {
    TSDB_CHECK_CODE(code, lino, _error);
  }

  if (name != NULL) {
    memcpy(p->name, name, strlen(name) + 1);
  }
  p->pBse = ((STableMetaMgt *)pMetaMgt)->pBse;

  p->blockCap = BSE_BLOCK_SIZE((SBse *)p->pBse);

  *pMeta = p;
_error:
  if (code != 0) {
    bseError("failed to open table meta %s at line %d since %s", name, lino, tstrerror(code));
    tableMetaClose(p);
  }

  return code;
}

// write the new meta file (old meta blocks copied + new block appended) to the temp path
// and fsync it; the live meta file is untouched until tableMetaCommitPublish renames it
int32_t tableMetaCommitPrepare(SBTableMeta *pMeta, SArray *pBlock) {
  int32_t                code = 0;
  int32_t                lino = 0;
  SBtableMetaWriter     *pWriter = NULL;
  SBtableMetaReader     *pReader = NULL;
  SBtableMetaReaderIter *pIter = NULL;

  char tempMetaName[TSDB_FILENAME_LEN] = {0};
  char metaName[TSDB_FILENAME_LEN] = {0};

  bseBuildTempMetaName(pMeta->timestamp, tempMetaName);
  bseBuildMetaName(pMeta->timestamp, metaName);

  code = tableMetaWriterInit(pMeta, tempMetaName, &pWriter);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableMetaReaderInit(pMeta, metaName, &pReader);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableMetaReaderOpenIter(pReader, &pIter);
  TSDB_CHECK_CODE(code, lino, _error);

  while (!pIter->isOver) {
    SBlkHandle    blkHandle = {0};
    SBlockWrapper wrapper;

    code = tableMetaReaderIterNext(pIter, &wrapper, &blkHandle);
    TSDB_CHECK_CODE(code, lino, _error);

    if (pIter->isOver) {
      break;
    }

    blockWrapperSetType(&wrapper, BSE_TABLE_META_TYPE);

    code = tableMetaWriteAppendRawBlock(pWriter, &wrapper, &blkHandle);
    TSDB_CHECK_CODE(code, lino, _error);

    seqRangeUpdate(&pMeta->range, &blkHandle.range);
  }

  code = tableMetaWriterAppendBlock(pWriter, pBlock);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableMetaWriterCommit(pWriter);
  TSDB_CHECK_CODE(code, lino, _error);

  // fsync the temp meta file before it is renamed over the live one: a crash between
  // rename and flush would otherwise leave a corrupt/empty meta file as the committed one
  code = taosFsyncFile(pWriter->pFile);
  TSDB_CHECK_CODE(code, lino, _error);

  pMeta->pendingMeta = 1;

_error:
  if (code != 0) {
    bseError("failed to prepare table meta %s at line %d since %s", pMeta->name, lino, tstrerror(code));
  }
  tableMetaReaderIterClose(pIter);
  tableMetaWriterClose(pWriter);
  tableMetaReaderClose(pReader);

  return code;
}

// publish a prepared temp meta: rename it over the live meta file and bump readerEpoch so
// cached readers reopen. Must run under pBse->rwlock write, in the same critical section as
// the CURRENT rewrite (see bseCommit / rotation), so snapshots see either the old pair or
// the new pair. On failure pendingMeta stays set and the caller may retry the publish.
int32_t tableMetaCommitPublish(SBTableMeta *pMeta) {
  int32_t code = 0;
  int32_t lino = 0;
  char    tempMetaName[TSDB_FILENAME_LEN] = {0};
  char    metaName[TSDB_FILENAME_LEN] = {0};
  char    tempMetaPath[TSDB_FILENAME_LEN] = {0};
  char    metaPath[TSDB_FILENAME_LEN] = {0};

  if (pMeta == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!pMeta->pendingMeta) {
    return 0;
  }

  bseBuildTempMetaName(pMeta->timestamp, tempMetaName);
  bseBuildMetaName(pMeta->timestamp, metaName);
  bseBuildFullName(pMeta->pBse, tempMetaName, tempMetaPath);
  bseBuildFullName(pMeta->pBse, metaName, metaPath);

  code = taosRenameFile(tempMetaPath, metaPath);
  TSDB_CHECK_CODE(code, lino, _error);
  (void)atomic_add_fetch_64(&pMeta->pBse->readerEpoch, 1);

  // make the rename itself durable, otherwise a crash may roll the directory back and the
  // CURRENT file would reference a meta file that no longer exists after restart. The
  // rename already took effect, so a dir-fsync failure is a durability concern only: warn
  // instead of failing, which would make the commit retry append the same handles twice
  int32_t fsyncCode = taosFsyncDirectory(pMeta->pBse->path);
  if (fsyncCode != 0 && fsyncCode != TSDB_CODE_OPS_NOT_SUPPORT) {
    bseWarn("failed to fsync dir after table meta rename since %s", tstrerror(fsyncCode));
  }

  pMeta->pendingMeta = 0;

_error:
  if (code != 0) {
    bseError("failed to publish table meta %s at line %d since %s", pMeta->name, lino, tstrerror(code));
  }
  return code;
}
int32_t tableMetaWriterAppendBlock(SBtableMetaWriter *pMeta, SArray *pBlock) {
  int32_t code = 0;
  if (taosArrayAddAll(pMeta->pBlock, pBlock) == NULL) {
    return terrno;
  }
  return code;
}

int32_t tableMetaWriterFlushBlock(SBtableMetaWriter *pMeta) {
  int32_t   code = 0;
  int32_t   lino = 0;
  SSeqRange range = {.sseq = -1, .eseq = -1};

  int64_t offset = 0;
  int32_t nWrite = 0;
  int32_t size = pMeta->blockCap;

  blockWrapperClear(&pMeta->blockWrapper);
  code = blockWrapperResize(&pMeta->blockWrapper, size);
  TSDB_CHECK_CODE(code, lino, _error);

  for (int32_t i = 0; i < taosArrayGetSize(pMeta->pBlock); i++) {
    SMetaBlock *pBlk = taosArrayGet(pMeta->pBlock, i);
    if (blockEsimateSize(pMeta->blockWrapper.data, sizeof(SMetaBlock)) >= pMeta->blockCap) {
      SBlkHandle handle = {.offset = pMeta->offset, .size = offset, .range = range};

      blockWrapperSetType(&pMeta->blockWrapper, BSE_TABLE_META_TYPE);

      code = tableFlushBlock(pMeta->pFile, &handle, &pMeta->blockWrapper, &nWrite);
      TSDB_CHECK_CODE(code, lino, _error);

      pMeta->offset += nWrite;
      handle.size = nWrite;

      blockWrapperClear(&pMeta->blockWrapper);
      code = blockWrapperResize(&pMeta->blockWrapper, size);
      TSDB_CHECK_CODE(code, lino, _error);

      if (taosArrayPush(pMeta->pBlkHandle, &handle) == NULL) {
        TSDB_CHECK_CODE(code = terrno, lino, _error);
      }
      range.sseq = -1;
      offset = 0;
    }

    offset += metaBlockAdd(pMeta->blockWrapper.data, pBlk);

    if (range.sseq == -1) {
      range.sseq = pBlk->range.sseq;
    }
    range.eseq = pBlk->range.eseq;
  }
  if (offset == 0) {
    return 0;
  }

  blockWrapperSetType(&pMeta->blockWrapper, BSE_TABLE_META_TYPE);

  SBlkHandle handle = {.offset = pMeta->offset, .size = offset, .range = range};
  code = tableFlushBlock(pMeta->pFile, &handle, &pMeta->blockWrapper, &nWrite);
  TSDB_CHECK_CODE(code, lino, _error);

  pMeta->offset += nWrite;
  handle.size = nWrite;

  if (taosArrayPush(pMeta->pBlkHandle, &handle) == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }
_error:
  if (code != 0) {
    bseError("failed to flush table meta %s at line %d since %s", pMeta->name, 0, tstrerror(code));
  }
  return code;
}

int32_t tableMetaWriterFlushIndex(SBtableMetaWriter *pMeta) {
  int32_t code = 0;
  int32_t lino = 0;

  int32_t nWrite = 0;
  int64_t lastOffset = pMeta->offset;
  int32_t blkHandleSize = 0;

  int32_t extra = 8;
  int32_t size = taosArrayGetSize(pMeta->pBlkHandle) * sizeof(SBlkHandle);

  SSeqRange range = {-1, -1};

  blockWrapperClear(&pMeta->blockWrapper);
  code = blockWrapperResize(&pMeta->blockWrapper, size + extra);
  TSDB_CHECK_CODE(code, lino, _error);

  for (int32_t i = 0; i < taosArrayGetSize(pMeta->pBlkHandle); i++) {
    SBlkHandle *pHandle = taosArrayGet(pMeta->pBlkHandle, i);
    if (pHandle == NULL) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
    }
    blkHandleSize += metaBlockAddIndex(pMeta->blockWrapper.data, pHandle);

    seqRangeUpdate(&range, &pHandle->range);
  }

  blockWrapperSetType(&pMeta->blockWrapper, BSE_TABLE_META_INDEX_TYPE);

  SBlkHandle handle = {.offset = lastOffset, .size = blkHandleSize, .range = range};
  code = tableFlushBlock(pMeta->pFile, &handle, &pMeta->blockWrapper, &nWrite);
  TSDB_CHECK_CODE(code, lino, _error);

  SBlkHandle metaHandle = {.offset = pMeta->offset, .size = nWrite, .range = range};
  SBlkHandle indexHandle = {.offset = pMeta->offset + nWrite, .size = 0, .range = range};
  pMeta->offset += nWrite;

  memcpy(pMeta->footer.metaHandle, &metaHandle, sizeof(SBlkHandle));
  memcpy(pMeta->footer.indexHandle, &metaHandle, sizeof(SBlkHandle));
_error:
  if (code != 0) {
    bseError("failed to build table meta index at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableMetaWriterFlushFooter(SBtableMetaWriter *p) {
  char buf[kEncodeLen] = {0};

  int32_t code = 0;
  int32_t lino = 0;

  code = footerEncode(&p->footer, buf);
  TSDB_CHECK_CODE(code, lino, _error);

  p->offset += sizeof(buf);

  int32_t nwrite = taosWriteFile(p->pFile, buf, sizeof(buf));
  if (nwrite != sizeof(buf)) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _error);
  }

_error:
  if (code != 0) {
    bseError("failed to add footer to table builder at line %d since %s", lino, tstrerror(code));
  }
  return code;
}
int32_t tableMetaWriterCommit(SBtableMetaWriter *pMeta) {
  int32_t code = 0;
  int32_t lino = 0;

  code = tableMetaWriterFlushBlock(pMeta);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableMetaWriterFlushIndex(pMeta);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableMetaWriterFlushFooter(pMeta);
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code != 0) {
    bseError("failed to commit table meta %s at line %d since %s", pMeta->name, lino, tstrerror(code));
    // Intentionally no tableMetaWriterClose here: lifetime is owned by the caller (tableMetaCommitPrepare).
  }
  return code;
}
int32_t tableMetaWriteAppendRawBlock(SBtableMetaWriter *pMeta, SBlockWrapper *pBlock, SBlkHandle *pBlkHandle) {
  int32_t code = 0;
  int32_t lino = 0;

  int32_t nwrite = 0;
  code = tableFlushBlock(pMeta->pFile, pBlkHandle, pBlock, &nwrite);
  TSDB_CHECK_CODE(code, lino, _error);

  SBlkHandle handle = {.offset = pMeta->offset, .size = nwrite, .range = pBlkHandle->range};
  if (taosArrayPush(pMeta->pBlkHandle, &handle) == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }
  pMeta->offset += nwrite;
_error:
  if (code != 0) {
    bseError("failed to append block to table meta %s at line %d since %s", pMeta->name, lino, tstrerror(code));
  }
  return code;
}

int32_t tableMetaReaderLoadFooter(SBtableMetaReader *pMeta) {
  int32_t code = 0;
  int32_t lino = 0;
  char    footer[kEncodeLen] = {0};

  if (pMeta->pFile == NULL) {
    return 0;
  }
  int64_t n = taosLSeekFile(pMeta->pFile, -kEncodeLen, SEEK_END);
  if (n < 0) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  if (taosReadFile(pMeta->pFile, footer, kEncodeLen) != kEncodeLen) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _error);
  }

  code = footerDecode(&pMeta->footer, footer);
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code != 0) {
    bseError("failed to load table meta footer %s at line %d since %s", pMeta->name, lino, tstrerror(code));
  }
  return code;
}

int32_t tableOpenFile(char *name, int8_t read, TdFilePtr *pFile, int64_t *size) {
  int32_t lino = 0;
  int32_t code = 0;
  int32_t opt = 0;

  TdFilePtr p = NULL;
  if (read) {
    opt = TD_FILE_READ;
  } else {
    opt = TD_FILE_READ | TD_FILE_WRITE | TD_FILE_CREATE | TD_FILE_APPEND;
  }

  if (!taosCheckExistFile(name)) {
    if (read) {
      return 0;
    }

    p = taosOpenFile(name, opt);
    if (p == NULL) {
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }

    *pFile = p;
    return code;
  }

  code = taosStatFile(name, size, NULL, NULL);
  TSDB_CHECK_CODE(code, lino, _error);
  if (*size <= 0) {
    TSDB_CHECK_CODE(code = TSDB_CODE_NOT_FOUND, lino, _error);
  }

  p = taosOpenFile(name, opt);
  if (p == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }
  *pFile = p;

_error:
  if (code != 0) {
    bseError("failed to open table meta %s at line %d since %s", name, lino, tstrerror(code));
  }
  return code;
}
int32_t tableMetaOpenFile(SBtableMetaWriter *pMeta, int8_t read, char *name) {
  int32_t code = 0;
  int32_t lino = 0;

  // the write path only ever opens the temp meta file, which is rewritten from scratch on
  // every commit: a leftover from a previously failed commit must be truncated away,
  // otherwise the new blocks, index and footer land behind stale bytes and every recorded
  // handle offset points into garbage
  int32_t opt = read ? TD_FILE_READ : (TD_FILE_READ | TD_FILE_WRITE | TD_FILE_CREATE | TD_FILE_TRUNC);

  TdFilePtr pFile = taosOpenFile(name, opt);
  if (pFile == NULL) {
    code = terrno;
    // a missing meta file is not an error on the read path: the first commit of a table
    // has no previous meta to merge in
    if (read && errorIsFileNotExist(code)) {
      return 0;
    }
    TSDB_CHECK_CODE(code, lino, _error);
  }
  pMeta->pFile = pFile;

_error:
  if (code != 0) {
    bseError("failed to open table meta %s at line %d since %s", pMeta->name, lino, tstrerror(code));
  }

  return code;
}

int32_t tableMetaReaderLoad(SBtableMetaReader *pMeta) {
  int32_t code = 0;
  int32_t lino = 0;

  code = tableMetaOpenFile(pMeta, 1, pMeta->name);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableMetaReaderLoadFooter(pMeta);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableMetaReaderLoadIndex(pMeta);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("failed to load table meta %s at line %d since %s", pMeta->name, lino, tstrerror(code));
  }
  return code;
}

void tableMetaClose(SBTableMeta *p) {
  if (p == NULL) return;
  taosMemoryFree(p);
}

int32_t tableMetaWriterInit(SBTableMeta *pMeta, char *name, SBtableMetaWriter **ppWriter) {
  int32_t code = 0;
  int32_t lino = 0;

  char path[TSDB_FILENAME_LEN] = {0};
  bseBuildFullName(pMeta->pBse, name, path);

  SBtableMetaWriter *p = taosMemCalloc(1, sizeof(SBtableMetaWriter));
  if (p == NULL) {
    return terrno;
  }
  p->pTableMeta = pMeta;

  p->blockCap = pMeta->blockCap;

  p->pBlkHandle = taosArrayInit(128, sizeof(SBlkHandle));
  if (p->pBlkHandle == NULL) {
    TSDB_CHECK_CODE(code, lino, _error);
  }

  p->pBlock = taosArrayInit(128, sizeof(SMetaBlock));
  if (p->pBlock == NULL) {
    TSDB_CHECK_CODE(code, lino, _error);
  }

  code = blockWrapperInit(&p->blockWrapper, 1024);
  TSDB_CHECK_CODE(code, lino, _error);

  // Set pBse pointer for encryption/decryption
  p->blockWrapper.pBse = pMeta->pBse;

  code = tableMetaOpenFile(p, 0, path);
  TSDB_CHECK_CODE(code, lino, _error);

  *ppWriter = p;
_error:
  if (code != 0) {
    bseError("failed to init table meta writer %s at line %d since %s", pMeta->name, lino, tstrerror(code));
    tableMetaWriterClose(p);
  }
  return code;
}

void tableMetaWriterClose(SBtableMetaWriter *p) {
  if (p == NULL) return;
  if (taosCloseFile(&p->pFile) != 0) {
    bseError("failed to close table meta writer file since %s", tstrerror(terrno));
  }
  taosArrayDestroy(p->pBlkHandle);
  taosArrayDestroy(p->pBlock);
  blockWrapperCleanup(&p->blockWrapper);
  taosMemoryFree(p);
}

int32_t tableMetaReaderInit(SBTableMeta *pMeta, char *name, SBtableMetaReader **ppReader) {
  int32_t code = 0;
  int32_t lino = 0;
  char    path[TSDB_FILENAME_LEN] = {0};
  bseBuildFullName(pMeta->pBse, name, path);

  SBtableMetaReader *p = taosMemCalloc(1, sizeof(SBtableMetaReader));
  if (p == NULL) {
    return terrno;
  }
  memcpy(p->name, path, sizeof(path));
  p->pTableMeta = pMeta;

  p->pBlkHandle = taosArrayInit(128, sizeof(SBlkHandle));
  if (p->pBlkHandle == NULL) {
    TSDB_CHECK_CODE(code, lino, _error);
  }

  code = blockWrapperInit(&p->blockWrapper, 1024);
  TSDB_CHECK_CODE(code, lino, _error);

  // Set pBse pointer for encryption/decryption
  p->blockWrapper.pBse = pMeta->pBse;

  code = tableMetaReaderLoad(p);
  TSDB_CHECK_CODE(code, lino, _error);

  *ppReader = p;
_error:
  if (code != 0) {
    bseError("failed to init table meta reader %s at line %d since %s", pMeta->name, lino, tstrerror(code));
    tableMetaReaderClose(p);
  }
  return code;
}

void tableMetaReaderClose(SBtableMetaReader *p) {
  if (p == NULL) return;
  if (taosCloseFile(&p->pFile) != 0) {
    bseError("failed to close table meta reader file since %s", tstrerror(terrno));
  }
  taosArrayDestroy(p->pBlkHandle);
  blockWrapperCleanup(&p->blockWrapper);
  taosMemoryFree(p);
}
int32_t tableMetaReaderLoadBlockMeta(SBtableMetaReader *p, int64_t seq, SMetaBlock *pMetaBlock) {
  int32_t            code = 0;
  int32_t            lino = 0;
  SBtableMetaReader *pMeta = p;
  SSeqRange          range = {.sseq = seq, .eseq = seq};

  SBlkHandle  handle = {.range = range};
  int32_t     index = taosArraySearchIdx(p->pBlkHandle, &handle, compareFunc, TD_LE);
  SBlkHandle *pHandle = taosArrayGet(p->pBlkHandle, index);
  if (pHandle == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }

  code = tableLoadBlock(p->pFile, pHandle, &p->blockWrapper);
  TSDB_CHECK_CODE(code, lino, _error);

  code = blockSeekMeta(p->blockWrapper.data, seq, pMetaBlock);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  return code;
}
int32_t tableMetaReaderLoadAllDataHandle(SBtableMetaReader *p, SArray *dataHandle) {
  int32_t lino = 0;
  int32_t code = 0;

  SArray *pMeta = taosArrayInit(8, sizeof(SMetaBlock));
  if (pMeta == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  for (int32_t i = 0; i < taosArrayGetSize(p->pBlkHandle); i++) {
    SBlkHandle *pHandle = taosArrayGet(p->pBlkHandle, i);
    if (pHandle == NULL) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _exit);
    }

    code = tableLoadBlock(p->pFile, pHandle, &p->blockWrapper);
    TSDB_CHECK_CODE(code, lino, _exit);

    taosArrayClear(pMeta);
    code = blockGetAllMeta(p->blockWrapper.data, pMeta);
    TSDB_CHECK_CODE(code, lino, _exit);

    if (taosArrayGetSize(pMeta) == 0) {
      TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _exit);
    }

    for (int32_t j = 0; j < taosArrayGetSize(pMeta); j++) {
      SMetaBlock *pBlk = taosArrayGet(pMeta, j);
      SBlkHandle  handle = {.offset = pBlk->offset, .size = pBlk->size, .range = pBlk->range};
      if (taosArrayPush(dataHandle, &handle) == NULL) {
        TSDB_CHECK_CODE(code = terrno, lino, _exit);
      }
    }
  }
_exit:
  taosArrayDestroy(pMeta);
  return code;
}

int32_t tableMetaReaderLoadMetaHandle(SBtableMetaReader *p, SArray *pMetaHandle) {
  int32_t code = 0;
  int32_t lino = 0;

  if (taosArrayGetSize(p->pBlkHandle) == 0) {
    return TSDB_CODE_NOT_FOUND;
  }

  for (int32_t i = 0; i < taosArrayGetSize(p->pBlkHandle); i++) {
    SBlkHandle *pHandle = taosArrayGet(p->pBlkHandle, i);
    if (pHandle == NULL) {
      return TSDB_CODE_FILE_CORRUPTED;
    }
    if (taosArrayPush(pMetaHandle, pHandle) == NULL) {
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }
  }
_error:
  return code;
}

int32_t tableMetaReaderLoadIndex(SBtableMetaReader *p) {
  int32_t code = 0;
  int32_t lino = 0;
  int32_t offset = 0;
  SBtableMetaReader *pMeta = p;

  if (pMeta->pFile == NULL) {
    return 0;
  }

  pMeta->blockWrapper.type = BSE_TABLE_META_TYPE;

  code = tableLoadBlock(pMeta->pFile, pMeta->footer.metaHandle, &pMeta->blockWrapper);
  TSDB_CHECK_CODE(code, lino, _error);

  if (blockGetType(p->blockWrapper.data) != BSE_TABLE_META_INDEX_TYPE) {
    TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
  }

  SBlock  *pBlk = (SBlock *)pMeta->blockWrapper.data;
  uint8_t *data = (uint8_t *)pBlk->data;

  do {
    SBlkHandle handle = {0};
    offset += blkHandleDecode(&handle, (char *)data + offset);
    if (taosArrayPush(pMeta->pBlkHandle, &handle) == NULL) {
      TSDB_CHECK_CODE(terrno, lino, _error);
    }
  } while (offset < pBlk->len);

_error:
  if (code != 0) {
    bseError("failed to load table meta blk handle %s at line %d since %s", pMeta->name, lino, tstrerror(code));
  }
  return code;
}

int32_t tableMetaReaderOpenIter(SBtableMetaReader *pReader, SBtableMetaReaderIter **pIter) {
  int32_t code = 0;
  int32_t lino = 0;

  SBtableMetaReaderIter *p = taosMemCalloc(1, sizeof(SBtableMetaReaderIter));
  if (p == NULL) {
    return terrno;
  }
  p->pReader = pReader;

  code = blockWrapperInit(&p->pBlockWrapper, 1024);
  if (code != 0) {
    return code;
  }

  // Set pBse pointer for encryption/decryption
  p->pBlockWrapper.pBse = ((SBTableMeta *)pReader->pTableMeta)->pBse;

  *pIter = p;
  if (taosArrayGetSize(pReader->pBlkHandle) == 0) {
    p->isOver = 1;
    return 0;
  }

  return 0;
}

int32_t tableMetaReaderIterNext(SBtableMetaReaderIter *pIter, SBlockWrapper *pDataWrapper, SBlkHandle *dstHandle) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pIter->blkIdx >= taosArrayGetSize(pIter->pReader->pBlkHandle)) {
    pIter->isOver = 1;
    return 0;
  }

  SBlkHandle *pHandle = taosArrayGet(pIter->pReader->pBlkHandle, pIter->blkIdx);
  if (pHandle == NULL) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  SBlockWrapper *pWrapper = &pIter->pBlockWrapper;
  code = blockWrapperResize(pWrapper, pHandle->size);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableLoadBlock(pIter->pReader->pFile, pHandle, pWrapper);
  TSDB_CHECK_CODE(code, lino, _error);

  pIter->blkIdx++;

  if (blockGetType(pWrapper->data) != BSE_TABLE_META_TYPE) {
    pIter->isOver = 1;
    return 0;
  }

  *pDataWrapper = *pWrapper;
  *dstHandle = *pHandle;

_error:
  if (code != 0) {
    bseError("failed to load table meta blk handle %s at line %d since %s", pIter->pReader->name, lino,
             tstrerror(code));
    pIter->pReader = NULL;
  }
  return code;
}

void tableMetaReaderIterClose(SBtableMetaReaderIter *p) {
  if (p == NULL) return;
  blockWrapperCleanup(&p->pBlockWrapper);
  taosMemoryFree(p);
}

int32_t bseMemTableCreate(STableMemTable **pMemTable, int32_t cap) {
  int32_t code = 0;
  int32_t lino = 0;

  STableMemTable *p = taosMemoryCalloc(1, sizeof(STableMemTable));
  if (p == NULL) {
    return terrno;
  }

  p->pMetaHandle = taosArrayInit(8, sizeof(SBlkHandle));
  if (p->pMetaHandle == NULL) {
    TAOS_CHECK_GOTO(terrno, &lino, _error);
  }

  code = blockWrapperInit(&p->pBlockWrapper, cap);
  TAOS_CHECK_GOTO(code, &lino, _error);

  taosInitRWLatch(&p->latch);

  seqRangeReset(&p->range);
  seqRangeReset(&p->tableRange);
  p->ref = 1;
  bseTrace("create mem table %p", p);

_error:
  if (code != 0) {
    bseMemTableDestroy(p);
  }
  *pMemTable = p;

  return code;
}

int32_t bseMemTableRef(STableMemTable *pMemTable) {
  int32_t code = 0;
  if (pMemTable == NULL) {
    return TSDB_CODE_INVALID_CFG;
  }

  SBse *pBse = (SBse *)pMemTable->pBse;
  bseTrace("ref mem table %p", pMemTable);

  int32_t nRef = atomic_fetch_add_32(&pMemTable->ref, 1);
  if (nRef <= 0) {
    bseError("vgId:%d, memtable ref count is invalid, ref:%d", BSE_VGID(pBse), nRef);
    return TSDB_CODE_INVALID_CFG;
  }
  return code;
}

void bseMemTableUnRef(STableMemTable *pMemTable) {
  int32_t code = 0;

  bseTrace("unref mem table %p", pMemTable);
  if (pMemTable == NULL) {
    return;
  }
  if (atomic_sub_fetch_32(&pMemTable->ref, 1) == 0) {
    bseMemTableDestroy(pMemTable);
    bseTrace("destroy mem table %p", pMemTable);
  }
}
void bseMemTableDestroy(STableMemTable *pMemTable) {
  if (pMemTable == NULL) return;
  taosArrayDestroy(pMemTable->pMetaHandle);
  blockWrapperCleanup(&pMemTable->pBlockWrapper);
  taosMemoryFree(pMemTable);
}
int32_t bseMemTablePush(STableMemTable *pMemTable, void *pHandle) {
  int32_t code = 0;
  if (pMemTable == NULL || pHandle == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    return code;
  }

  if (taosArrayPush(pMemTable->pMetaHandle, pHandle) == NULL) {
    code = terrno;
    bseError("Failed to push handle to memtable since %s", tstrerror(code));

    return code;
  }
  return code;
}
int32_t bseMemTablGetMetaBlock(STableMemTable *p, SArray **pMetaBlock) {
  int32_t inLock = 0;
  int32_t lino = 0;
  int32_t code = bseMemTableRef(p);
  if (code != 0) {
    bseError("Failed to ref memtable since %s", tstrerror(code));
    return code;
  }

  SArray *pBlock = taosArrayInit(8, sizeof(SMetaBlock));
  if (pBlock == NULL) {
    // taosArrayInit returns NULL without setting terrno on allocation failure
    TSDB_CHECK_CODE(code = (terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY), lino, _error);
  }
  taosRLockLatch(&p->latch);
  inLock = 1;

  for (int32_t i = 0; i < taosArrayGetSize(p->pMetaHandle); i++) {
    SBlkHandle *handle = taosArrayGet(p->pMetaHandle, i);
    SMetaBlock  block = {.type = BSE_TABLE_META_TYPE,
                         .version = BSE_DATA_VER,
                         .range = handle->range,
                         .offset = handle->offset,
                         .size = handle->size};
    if (taosArrayPush(pBlock, &block) == NULL) {
      TSDB_CHECK_CODE(code = terrno, lino, _error);
    }
  }
_error:
  if (inLock) taosRUnLockLatch(&p->latch);
  if (code != 0) {
    bseError("failed to get meta block from memtable since %s", tstrerror(code));
    taosArrayDestroy(pBlock);
    pBlock = NULL;
  }
  bseMemTableUnRef(p);

  *pMetaBlock = pBlock;

  return code;
}